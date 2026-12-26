# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 23:25:00
# @Author  : yangyuexiong
# @File    : test_stage5_retrieval_parity_and_fallbacks.py
"""PR #5 端到端 API 测试：OpenSearch/离线检索对等、450ms 超时与故障降级、现行版本历史门控及 Dify 对等。"""

import asyncio
import re
from copy import deepcopy
from pathlib import Path
from typing import Any

import httpx
from fastapi.testclient import TestClient

from app.core.config import BaseConfig
from app.core.enums import BBoxPrecision
from app.integrations.model_gateway import ModelGatewayClient
from app.integrations.opensearch import OpenSearchGateway
from app.pipelines.templates import DEFAULT_RELEASE_DEFINITION
from app.retrieval.index_backend import chunk_index_store
from tests.ingest_support import MemoryIndices, OpenSearchTestClient, create_ingest_app


def _headers(
    tenant_id: str,
    kb_id: str,
    *,
    authorized_kb_ids: str | None = None,
    allow_historical: bool = False,
) -> dict[str, str]:
    """构造多租户与历史权限测试请求头。"""
    hdrs: dict[str, str] = {
        "X-Tenant-ID": tenant_id,
        "X-KB-ID": kb_id,
    }
    if authorized_kb_ids is not None:
        hdrs["X-Authorized-KB-IDs"] = authorized_kb_ids
    if allow_historical:
        hdrs["X-Allow-Historical"] = "true"
    return hdrs


class _ParityAsyncOpenSearchClient(OpenSearchTestClient):
    """支持 OpenSearch 3.x DSL 全子句（含 terms/boost/phrase/knn）及分支故障注入的内存模拟客户端。"""

    def __init__(self) -> None:
        self.indices = MemoryIndices()
        self.bulk_calls = 0
        self.search_calls = 0
        self.recorded_queries: list[tuple[str, dict[str, Any]]] = []
        self.fail_all_searches: bool = False
        self.fail_dense_searches: bool = False

    async def ping(self) -> bool:
        """模拟集群连通性探测。"""
        return True

    async def close(self) -> None:
        """模拟客户端关闭。"""
        return None

    async def bulk(self, *, body: list[dict[str, Any]] | str, refresh: bool | str = False) -> dict[str, Any]:
        """执行批量写入与删除并返回标准 OpenSearch bulk items 结构。"""
        del refresh
        self.bulk_calls += 1
        items: list[dict[str, Any]] = []
        if not isinstance(body, list):
            return {"errors": False, "items": items}

        idx = 0
        while idx < len(body):
            action_obj = body[idx]
            idx += 1
            if not isinstance(action_obj, dict) or not action_obj:
                continue
            action_name, meta = next(iter(action_obj.items()))
            index_name = str(meta.get("_index") or "")
            doc_id = str(meta.get("_id") or "")
            bucket = self.indices.setdefault(index_name, {})

            if action_name == "index":
                source_doc = body[idx] if idx < len(body) else {}
                idx += 1
                bucket[doc_id] = dict(source_doc)
                items.append({"index": {"_index": index_name, "_id": doc_id, "status": 201}})
            elif action_name == "delete":
                existed = bucket.pop(doc_id, None) is not None
                items.append({"delete": {"_index": index_name, "_id": doc_id, "status": 200 if existed else 404}})

        return {"errors": False, "items": items}

    @staticmethod
    def _tokenize(text: str) -> set[str]:
        """切分中英文检索词元用于内存相关性评分。"""
        tokens: set[str] = set()
        for match in re.finditer(r"[A-Za-z0-9_./-]+", text.lower()):
            tokens.add(match.group(0))
        for match in re.finditer(r"[\u4e00-\u9fff]+", text):
            run = match.group(0)
            tokens.update(run)
            if len(run) >= 2:
                tokens.update(run[i : i + 2] for i in range(len(run) - 1))
        return tokens

    @staticmethod
    def _field_values(doc: dict[str, Any], field_name: str) -> list[str]:
        """提取文档字段的字符串值列表。"""
        base_field = field_name.split("^", 1)[0]
        raw = doc.get(base_field)
        if raw is None:
            return []
        if isinstance(raw, list):
            return [str(v) for v in raw]
        return [str(raw)]

    def _score_clause(self, doc: dict[str, Any], clause: dict[str, Any]) -> float:
        """按 OpenSearch 3.x DSL 子句计算单篇文档得分（0 表示未命中）。"""
        if "term" in clause:
            field_name, expected = next(iter(clause["term"].items()))
            if isinstance(expected, dict):
                expected_val = str(expected.get("value"))
                boost = float(expected.get("boost", 1.0))
            else:
                expected_val = str(expected)
                boost = 1.0
            values = self._field_values(doc, field_name)
            return boost if any(v == expected_val for v in values) else 0.0

        if "terms" in clause:
            field_name, expected_list = next(iter(clause["terms"].items()))
            expected_set = {str(item) for item in expected_list} if isinstance(expected_list, list) else {str(expected_list)}
            values = self._field_values(doc, field_name)
            return 1.0 if any(v in expected_set for v in values) else 0.0

        if "wildcard" in clause:
            field_name, pattern = next(iter(clause["wildcard"].items()))
            regex = "^" + re.escape(str(pattern)).replace(r"\*", ".*") + "$"
            values = self._field_values(doc, field_name)
            return 1.0 if any(re.match(regex, v) for v in values) else 0.0

        if "match_phrase" in clause:
            field_name, phrase = next(iter(clause["match_phrase"].items()))
            if isinstance(phrase, dict):
                phrase_str = str(phrase.get("query") or "").lower()
                boost = float(phrase.get("boost", 1.5))
            else:
                phrase_str = str(phrase).lower()
                boost = 1.5
            values = self._field_values(doc, field_name)
            return boost if phrase_str and any(phrase_str in v.lower() for v in values) else 0.0

        if "multi_match" in clause:
            mm = clause["multi_match"]
            query_str = str(mm.get("query") or "")
            fields = list(mm.get("fields") or ["chunk_text"])
            boost = float(mm.get("boost", 1.0))
            q_tokens = self._tokenize(query_str)
            if not q_tokens:
                return 0.0
            best = 0.0
            for f_spec in fields:
                f_parts = f_spec.split("^", 1)
                f_boost = float(f_parts[1]) if len(f_parts) == 2 else 1.0
                text_val = " ".join(self._field_values(doc, f_parts[0]))
                if not text_val:
                    continue
                d_tokens = self._tokenize(text_val)
                overlap = len(q_tokens & d_tokens)
                if overlap > 0:
                    ratio = overlap / len(q_tokens)
                    best = max(best, ratio * f_boost * boost)
            return best

        if "bool" in clause:
            sub = clause["bool"]
            boost = float(sub.get("boost", 1.0))
            for flt in sub.get("filter", []):
                if self._score_clause(doc, flt) <= 0.0:
                    return 0.0
            total = 0.0
            for must_c in sub.get("must", []):
                sc = self._score_clause(doc, must_c)
                if sc <= 0.0:
                    return 0.0
                total += sc
            should_list = sub.get("should", [])
            if should_list:
                matched_should = 0
                should_score = 0.0
                for sh_c in should_list:
                    sc = self._score_clause(doc, sh_c)
                    if sc > 0.0:
                        matched_should += 1
                        should_score += sc
                min_match = int(sub.get("minimum_should_match", 1 if not sub.get("must") else 0))
                if matched_should < min_match:
                    return 0.0
                total += should_score
            return (total if total > 0.0 else 1.0) * boost

        return 0.0

    @staticmethod
    def _is_dense_query(body: dict[str, Any]) -> bool:
        """判断当前 DSL 请求是否来自 recall.dense 语义分支。"""
        bool_q = body.get("query", {}).get("bool", {})
        for clause in bool_q.get("must", []):
            if "knn" in clause:
                return True
        return any(
            isinstance(clause, dict) and "multi_match" in clause and clause["multi_match"].get("type") == "most_fields" for clause in bool_q.get("should", [])
        )

    async def search(self, *, index: str, body: dict[str, Any]) -> dict[str, Any]:
        """执行 OpenSearch 3.x DSL 查询或按注入标志触发故障。"""
        self.search_calls += 1
        self.recorded_queries.append((index, body))
        if self.fail_all_searches:
            raise RuntimeError("simulated opensearch outage")
        if self.fail_dense_searches and self._is_dense_query(body):
            raise RuntimeError("simulated opensearch dense branch outage")

        size = int(body.get("size", 10))
        query = body.get("query", {})
        bucket = self.indices.get(index, {})

        scored_hits: list[tuple[float, str, dict[str, Any]]] = []
        for doc_id, source in bucket.items():
            score = self._score_clause(source, query)
            if score > 0.0:
                scored_hits.append((round(score, 6), doc_id, source))

        scored_hits.sort(key=lambda item: (-item[0], item[1]))
        top_hits = [
            {
                "_index": index,
                "_id": doc_id,
                "_score": score,
                "_source": dict(source),
            }
            for score, doc_id, source in scored_hits[:size]
        ]
        return {
            "hits": {
                "total": {"value": len(scored_hits)},
                "hits": top_hits,
            },
        }


def _ingest_parity_corpus(
    client: TestClient,
    fake_os: _ParityAsyncOpenSearchClient,
    *,
    tenant_id: str,
    kb_id: str,
) -> dict[str, str]:
    """入库完整多文档语料（蓝绿 v1->v2、2025现行、2018废止、AMENDS修订、CITES目标与跨租户干扰文档）。"""
    hdrs = _headers(tenant_id, kb_id, authorized_kb_ids=kb_id)

    # 1. 蓝绿更新文档 v1 -> v2（含表格参数表）
    v1_resp = client.post(
        "/v1/documents?wait_timeout_ms=10000",
        headers=hdrs,
        json={
            "title": "云平台服务可用性参数规范",
            "client_doc_id": "doc-sla-bluegreen",
            "mime_type": "text/markdown",
            "content": "# 1.0 旧版参数表\n旧版单机部署保留字 LEGACY_V1_MARKER99，最大响应时间 900ms。",
        },
    )
    assert v1_resp.status_code == 200, v1_resp.text
    bg_doc_uid = v1_resp.json()["data"]["doc_uid"]
    bg_v1_build = v1_resp.json()["data"]["build_uid"]

    v2_resp = client.post(
        "/v1/documents?wait_timeout_ms=10000",
        headers=hdrs,
        json={
            "title": "云平台服务可用性参数规范",
            "client_doc_id": "doc-sla-bluegreen",
            "mime_type": "text/markdown",
            "content": (
                "# 1.0 新版服务级别表格\n\n"
                "新版全链路双活部署标记 ACTIVE_V2_MARKER88，核心服务 SLA 表格如下：\n\n"
                "| 指标项 | 生产目标阈值 | 告警级别 |\n"
                "| --- | --- | --- |\n"
                "| 核心检索P99延迟 | 250ms | P1 |\n"
                "| 数据同步RPO | 5秒 | P1 |\n"
            ),
        },
    )
    assert v2_resp.status_code == 200, v2_resp.text
    assert v2_resp.json()["data"]["active_version"] == 2
    bg_v2_build = v2_resp.json()["data"]["build_uid"]

    # 人为在 fake_os 中回注残留的 v1 旧构建脏块，验证构建白名单下推 + PG 门控零泄露
    index_name = f"kb_chunks_{tenant_id}_{kb_id}"
    fake_os.indices.setdefault(index_name, {})["stale-v1-ghost-chunk"] = {
        "chunk_uid": "stale-v1-ghost-chunk",
        "tenant_id": tenant_id,
        "kb_id": kb_id,
        "doc_uid": bg_doc_uid,
        "doc_version": 1,
        "build_uid": bg_v1_build,
        "chunk_index": 0,
        "node_id": "n-stale-v1",
        "parent_node_id": None,
        "doc_title": "云平台服务可用性参数规范",
        "heading_path": "云平台服务可用性参数规范 > 1.0 旧版参数表",
        "chunk_text": "旧版参数表 LEGACY_V1_MARKER99 服务级别参数表 核心检索P99延迟 900ms",
        "raw_text": "旧版参数表 LEGACY_V1_MARKER99 服务级别参数表 核心检索P99延迟 900ms",
        "page_start": 1,
        "std_code": None,
        "doc_year": None,
        "tag_facets": [],
        "prov_boxes": [{"page_no": 1, "bbox": [0, 0, 1000, 1000], "precision": BBoxPrecision.EXACT_ELEMENT.value}],
        "token_count": 25,
    }

    # 2. CITES 引用目标文档（CORP-HSM-800，词面与 ISO/IEC 27001 问句无重叠，仅能经由 CITES 图扩展召回）
    cites_resp = client.post(
        "/v1/documents?wait_timeout_ms=10000",
        headers=hdrs,
        json={
            "title": "CORP-HSM-800-2024 硬件模块验签实施细则",
            "client_doc_id": "corp-hsm-800",
            "mime_type": "text/markdown",
            "content": (
                "# CORP-HSM-800-2024 硬件模块验签实施细则\n\n## 附录A 硬件安全模块验签\n特权操作必须结合硬件模块 HSM_ATTESTATION_REF 进行双向验签与离线归档。"
            ),
        },
    )
    assert cites_resp.status_code == 200, cites_resp.text
    cites_doc_uid = cites_resp.json()["data"]["doc_uid"]

    # 3. 现行 2025 标准文档（代替 2018 版，并引用 CORP-HSM-800-2024）
    active_2025_resp = client.post(
        "/v1/documents?wait_timeout_ms=10000",
        headers=hdrs,
        json={
            "title": "ISO/IEC 27001-2025 信息安全管理体系要求",
            "client_doc_id": "iso-27001-2025",
            "mime_type": "text/markdown",
            "content": (
                "# ISO/IEC 27001-2025 信息安全管理体系要求\n\n"
                "本规范代替 ISO/IEC 27001-2018。跨区域访问鉴权失败归因通常涉及令牌轮换延迟与密钥漂移。\n\n"
                "## 第4章 访问控制与密钥管理\n"
                "本章定义身份治理、最小权限与密钥生命周期基线要求。\n\n"
                "### 第4.2条 关键凭证轮换\n"
                "核心生产系统关键凭证轮换周期为90天，具体硬件验签细则参照 CORP-HSM-800-2024 执行。"
            ),
        },
    )
    assert active_2025_resp.status_code == 200, active_2025_resp.text
    doc_2025_uid = active_2025_resp.json()["data"]["doc_uid"]

    # 4. 迟到入库的 2018 版（被墓碑拦截为 ABOLISHED）
    abol_2018_resp = client.post(
        "/v1/documents?wait_timeout_ms=10000",
        headers=hdrs,
        json={
            "title": "ISO/IEC 27001-2018 信息安全管理体系要求",
            "client_doc_id": "iso-27001-2018",
            "mime_type": "text/markdown",
            "content": "# ISO/IEC 27001-2018\n旧版凭证策略 ABOLISHED_V2018_ONLY 关键凭证轮换周期为365天。",
        },
    )
    assert abol_2018_resp.status_code == 200, abol_2018_resp.text
    assert abol_2018_resp.json()["data"]["lifecycle_status"] == "ABOLISHED"
    doc_2018_uid = abol_2018_resp.json()["data"]["doc_uid"]

    # 5. 针对 2025 版的局部修订单（AMENDS）
    amend_resp = client.post(
        "/v1/documents?wait_timeout_ms=10000",
        headers=hdrs,
        json={
            "title": "CORP-PATCH-001-2025 局部修订通知",
            "client_doc_id": "corp-patch-001",
            "mime_type": "text/markdown",
            "content": ("# 局部修订通知\n\n本修订单修订 ISO/IEC 27001-2025 第4.2条：将高敏凭证轮换周期缩短至30天，并强制启用双人复核。"),
        },
    )
    assert amend_resp.status_code == 200, amend_resp.text
    amend_doc_uid = amend_resp.json()["data"]["doc_uid"]

    # 6. 其他租户同 KB 名称的隔离干扰文档
    other_resp = client.post(
        "/v1/documents?wait_timeout_ms=10000",
        headers=_headers("tenant-other-isolated", kb_id, authorized_kb_ids=kb_id),
        json={
            "title": "ISO/IEC 27001-2025 跨租户隔离测试文档",
            "client_doc_id": "other-tenant-doc",
            "mime_type": "text/markdown",
            "content": "# 跨租户机密\nOTHER_TENANT_SECRET77 ISO/IEC 27001 第4.2条 关键凭证轮换周期 ACTIVE_V2_MARKER88。",
        },
    )
    assert other_resp.status_code == 200, other_resp.text
    other_doc_uid = other_resp.json()["data"]["doc_uid"]

    return {
        "bg_doc_uid": bg_doc_uid,
        "bg_v1_build": bg_v1_build,
        "bg_v2_build": bg_v2_build,
        "cites_doc_uid": cites_doc_uid,
        "doc_2025_uid": doc_2025_uid,
        "doc_2018_uid": doc_2018_uid,
        "amend_doc_uid": amend_doc_uid,
        "other_doc_uid": other_doc_uid,
    }


# ---------------------------------------------------------------------------
# 3. OpenSearch & Offline Parity across 4 Intents & 3 Profiles
# ---------------------------------------------------------------------------


def test_opensearch_and_offline_retrieval_parity_across_intents_and_profiles(isolated_db: Path) -> None:
    """验证 OpenSearch（清零 RAM 后）与离线本地索引在 4 类意图与 3 套 Profile 下的结果、AMENDS 置顶与隔离对等。"""
    del isolated_db
    tenant_id = "tenant-parity"
    kb_id = "kb-parity"
    hdrs = _headers(tenant_id, kb_id, authorized_kb_ids=kb_id)

    app = create_ingest_app(BaseConfig(ENV="test", KB_OFFLINE_STRICT=True))
    fake_os = _ParityAsyncOpenSearchClient()

    with TestClient(app) as client:
        app.state.opensearch_gateway = OpenSearchGateway(client=fake_os)
        ids = _ingest_parity_corpus(client, fake_os, tenant_id=tenant_id, kb_id=kb_id)

        queries: list[tuple[str, str, str, bool]] = [
            ("ExactAnchor", "ISO/IEC 27001-2025 第4.2条 关键凭证轮换周期", ids["amend_doc_uid"], True),
            ("StandardHybrid", "核心生产系统关键凭证轮换周期 最小权限", ids["amend_doc_uid"], True),
            ("TabularQuery", "SLA 表格 ACTIVE_V2_MARKER88 P99 RPO", ids["bg_doc_uid"], False),
            ("DeepMultiHop", "为什么跨区域访问鉴权失败归因与密钥漂移有关", ids["amend_doc_uid"], True),
        ]

        for profile in ("default", "fast", "opensearch"):
            for expected_intent, query_text, expected_top_doc, expect_amend_pin in queries:
                # A. OpenSearch 在线路径（先清空本地 RAM 索引确保零内存命中）
                chunk_index_store.reset()
                app.state.opensearch_gateway = OpenSearchGateway(client=fake_os)
                os_resp = client.post(
                    "/v1/retrieve",
                    headers=hdrs,
                    json={
                        "query": query_text,
                        "profile": profile,
                        "top_k": 8,
                        "debug_trace": True,
                    },
                )
                assert os_resp.status_code == 200, f"profile={profile} intent={expected_intent}: {os_resp.text}"
                os_data = os_resp.json()["data"]
                assert os_data["profile"] == profile
                assert os_data["intent"] == expected_intent
                assert os_data["_meta"]["retrieval_backend"] == "opensearch"
                assert os_data["_meta"]["degraded"] is False
                # OpenSearch 在线路径未触发本地全量水化
                assert chunk_index_store.list_doc_chunks(tenant_id, kb_id, ids["doc_2025_uid"]) == []

                # B. 离线本地混合索引路径
                app.state.opensearch_gateway = None
                local_resp = client.post(
                    "/v1/retrieve",
                    headers=hdrs,
                    json={
                        "query": query_text,
                        "profile": profile,
                        "top_k": 8,
                        "debug_trace": True,
                    },
                )
                assert local_resp.status_code == 200, f"offline profile={profile} intent={expected_intent}: {local_resp.text}"
                local_data = local_resp.json()["data"]
                assert local_data["profile"] == profile
                assert local_data["intent"] == expected_intent
                assert local_data["_meta"]["retrieval_backend"] == "local_hybrid_store"
                assert local_data["_meta"]["degraded"] is False

                # C. 严格对等断言：Top 命中、AMENDS 置顶、零旧构建/跨租户/已废止泄露
                for label, data in (("opensearch", os_data), ("local", local_data)):
                    evidences = data["evidences"]
                    citations = data["_meta"]["citations"]
                    assert len(evidences) >= 1, f"{label} {profile} {expected_intent} returned empty"
                    assert len(citations) == len(evidences)
                    assert evidences[0]["doc_uid"] == expected_top_doc, (
                        f"{label} {profile} {expected_intent}: expected top {expected_top_doc}, got {evidences[0]['doc_uid']}"
                    )
                    if expect_amend_pin:
                        assert evidences[0]["is_amendment"] is True
                        assert evidences[0]["amendment_of_doc_uid"] == ids["doc_2025_uid"]
                        assert any(ev["doc_uid"] == ids["doc_2025_uid"] for ev in evidences)
                    else:
                        assert citations[0]["build_uid"] == ids["bg_v2_build"]
                        assert citations[0]["doc_version"] == 2

                    for ev, cit in zip(evidences, citations, strict=True):
                        assert ev["doc_uid"] != ids["doc_2018_uid"]
                        assert ev["doc_uid"] != ids["other_doc_uid"]
                        assert cit["build_uid"] != ids["bg_v1_build"]
                        assert "LEGACY_V1_MARKER99" not in ev["content"]
                        assert "ABOLISHED_V2018_ONLY" not in ev["content"]
                        assert "OTHER_TENANT_SECRET77" not in ev["content"]

                assert os_data["evidences"][0]["doc_uid"] == local_data["evidences"][0]["doc_uid"]
                assert os_data["evidences"][0]["is_amendment"] == local_data["evidences"][0]["is_amendment"]

                # 验证 graph.hierarchy_ref_walk 在 default 与 opensearch Profile 中带回 CITES 引用文档
                if expected_intent == "ExactAnchor" and profile in ("default", "opensearch"):
                    assert any(ev["doc_uid"] == ids["cites_doc_uid"] and ev["is_ref_walk"] is True for ev in os_data["evidences"])
                    assert any(ev["doc_uid"] == ids["cites_doc_uid"] and ev["is_ref_walk"] is True for ev in local_data["evidences"])

        # D. 直接检索旧构建、已废止与跨租户专有词条在两条路径均返回 0 命中
        for forbidden_query in ("LEGACY_V1_MARKER99", "ABOLISHED_V2018_ONLY", "OTHER_TENANT_SECRET77"):
            chunk_index_store.reset()
            app.state.opensearch_gateway = OpenSearchGateway(client=fake_os)
            res_os = client.post("/v1/retrieve", headers=hdrs, json={"query": forbidden_query})
            assert res_os.status_code == 200
            assert res_os.json()["data"]["evidences"] == []

            app.state.opensearch_gateway = None
            res_local = client.post("/v1/retrieve", headers=hdrs, json={"query": forbidden_query})
            assert res_local.status_code == 200
            assert res_local.json()["data"]["evidences"] == []


# ---------------------------------------------------------------------------
# 4. Timeout (>450ms Reranker) & Unavailable Branch Fallback
# ---------------------------------------------------------------------------


def test_slow_reranker_timeout_and_opensearch_branch_unavailable_fallbacks(isolated_db: Path) -> None:
    """验证 >450ms 慢精排网关触发 on_unavailable 回退及 OpenSearch/dense 分支不可用无缝降级。"""
    del isolated_db
    tenant_id = "tenant-fallback"
    kb_id = "kb-fallback"
    hdrs = _headers(tenant_id, kb_id, authorized_kb_ids=kb_id)

    app = create_ingest_app(BaseConfig(ENV="test", KB_OFFLINE_STRICT=True))
    fake_os = _ParityAsyncOpenSearchClient()

    class _SlowRerankerTransport(httpx.AsyncBaseTransport):
        """模拟响应时间超过 450ms 硬预算的远端精排网关。"""

        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            del request
            await asyncio.sleep(0.65)
            return httpx.Response(200, json={"results": []})

    with TestClient(app) as client:
        app.state.opensearch_gateway = OpenSearchGateway(client=fake_os)
        doc_resp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "企业分布式缓存运维规范",
                "client_doc_id": "doc-cache-ops",
                "mime_type": "text/markdown",
                "content": "# 缓存容灾\n核心缓存集群必须启用主从哨兵自动故障切换与热点限流保护。",
            },
        )
        assert doc_resp.status_code == 200
        doc_uid = doc_resp.json()["data"]["doc_uid"]

        # 1. 慢 Cross-Encoder (>450ms) -> 节点 reranked 触发 on_unavailable: {use: multihop}
        app.state.model_gateway = ModelGatewayClient(
            base_url="http://slow-rerank.internal",
            rerank_timeout_ms=1000,
            transport=_SlowRerankerTransport(),
        )
        slow_resp = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={
                "query": "核心缓存集群 主从哨兵 自动故障切换",
                "profile": "default",
                "debug_trace": True,
            },
        )
        assert slow_resp.status_code == 200, slow_resp.text
        slow_data = slow_resp.json()["data"]
        assert len(slow_data["evidences"]) >= 1
        assert slow_data["evidences"][0]["doc_uid"] == doc_uid
        assert slow_data["_meta"]["degraded"] is True
        stages = {st["node_id"]: st for st in slow_data["trace"]["stages"]}
        assert stages["reranked"]["status"] == "fallback"
        assert stages["reranked"]["detail"]["fallback_node"] == "amended"
        assert any("reranked" in r for r in slow_data["_meta"]["degradation_reasons"])

        # 2. OpenSearch 整体故障 -> 默认回退本地索引并标记 degraded=True
        app.state.model_gateway = None
        chunk_index_store.reset()
        fake_os.fail_all_searches = True
        os_down_resp = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={
                "query": "主从哨兵 自动故障切换",
                "profile": "opensearch",
                "debug_trace": True,
            },
        )
        assert os_down_resp.status_code == 200, os_down_resp.text
        os_down_data = os_down_resp.json()["data"]
        assert len(os_down_data["evidences"]) >= 1
        assert os_down_data["evidences"][0]["doc_uid"] == doc_uid
        assert os_down_data["_meta"]["degraded"] is True
        assert os_down_data["_meta"]["retrieval_backend"] == "local_hybrid_store_fallback"
        assert any("fallback_local" in r for r in os_down_data["_meta"]["degradation_reasons"])

        # 3. 仅 dense 分支故障且配置 fallback_to_local=False + on_unavailable='skip' -> semantic 阶段 status=='skipped'
        fake_os.fail_all_searches = False
        fake_os.fail_dense_searches = True
        custom_release = deepcopy(DEFAULT_RELEASE_DEFINITION)
        for node in custom_release["retrieve_profiles"]["default"]["nodes"]:
            if node["id"] == "semantic":
                node["with"]["fallback_to_local"] = False

        pub_resp = client.post(
            f"/v1/admin/kbs/{kb_id}/releases",
            headers=hdrs,
            json={
                "release_code": "dense-skip-release@1",
                "definition": custom_release,
                "expected_revision": 1,
                "creator": "stage5-test",
            },
        )
        assert pub_resp.status_code == 200, pub_resp.text

        dense_skip_resp = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={
                "query": "主从哨兵 自动故障切换",
                "profile": "default",
                "debug_trace": True,
            },
        )
        assert dense_skip_resp.status_code == 200, dense_skip_resp.text
        dense_skip_data = dense_skip_resp.json()["data"]
        assert len(dense_skip_data["evidences"]) >= 1
        assert dense_skip_data["evidences"][0]["doc_uid"] == doc_uid
        assert dense_skip_data["_meta"]["degraded"] is True
        skip_stages = {st["node_id"]: st for st in dense_skip_data["trace"]["stages"]}
        assert skip_stages["semantic"]["status"] == "skipped"


# ---------------------------------------------------------------------------
# 5. Current-Version Enforcement, SUPERSEDED_CASCADE, Historical Mode & Safety Net
# ---------------------------------------------------------------------------


def test_current_version_superseded_cascade_historical_and_custom_safety_net(isolated_db: Path) -> None:
    """验证 ABOLISHED/SUPERSEDED_CASCADE 默认清零、40302 鉴权、授权历史引用及无门控自定义图安全兜底网。"""
    del isolated_db
    tenant_id = "tenant-hist"
    kb_id = "kb-hist"
    hdrs = _headers(tenant_id, kb_id, authorized_kb_ids=kb_id)

    app = create_ingest_app(BaseConfig(ENV="test", KB_OFFLINE_STRICT=True))
    fake_os = _ParityAsyncOpenSearchClient()

    with TestClient(app) as client:
        app.state.opensearch_gateway = OpenSearchGateway(client=fake_os)

        # 1. 入库 2025 版与针对 2025 版的 AMENDS 修订单
        r25 = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "ISO/IEC 27017-2025 云服务安全控制",
                "mime_type": "text/markdown",
                "content": "# ISO/IEC 27017-2025\n云租户隔离旧版标识 CLOUD_V2025_ONLY。",
            },
        )
        assert r25.status_code == 200
        uid_2025 = r25.json()["data"]["doc_uid"]

        r_amend = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "CORP-CLOUD-001-2025 修订通知",
                "mime_type": "text/markdown",
                "content": "# 修订通知\n本修订单修订 ISO/IEC 27017-2025：补充标识 CASCADE_AMEND_ONLY。",
            },
        )
        assert r_amend.status_code == 200
        uid_amend = r_amend.json()["data"]["doc_uid"]

        # 2. 入库 2027 正式版代替 2025 版 -> 2025 变 ABOLISHED，修订单级联 SUPERSEDED_CASCADE
        r27 = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "ISO/IEC 27017-2027 云服务安全控制",
                "mime_type": "text/markdown",
                "content": "# ISO/IEC 27017-2027\n本规范正式代替 ISO/IEC 27017-2025。新版云隔离标识 CLOUD_V2027_ACTIVE。",
            },
        )
        assert r27.status_code == 200
        assert client.get(f"/v1/documents/{uid_2025}", headers=hdrs).json()["data"]["lifecycle_status"] == "ABOLISHED"
        assert client.get(f"/v1/documents/{uid_amend}", headers=hdrs).json()["data"]["lifecycle_status"] == "SUPERSEDED_CASCADE"

        # 3. 默认检索：ABOLISHED 与 SUPERSEDED_CASCADE 均返回 0 命中
        for hidden_marker in ("CLOUD_V2025_ONLY", "CASCADE_AMEND_ONLY"):
            res = client.post("/v1/retrieve", headers=hdrs, json={"query": hidden_marker})
            assert res.status_code == 200
            assert res.json()["data"]["evidences"] == []

        # 4. 未携带 X-Allow-Historical 请求 include_abolished=True -> 403 / 40302
        denied = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={"query": "CLOUD_V2025_ONLY", "include_abolished": True},
        )
        assert denied.status_code == 403
        assert denied.json()["code"] == 40302

        # 5. 携带 X-Allow-Historical: true -> 返回经校验的 ABOLISHED 引用，但 SUPERSEDED_CASCADE 仍不可见
        hist_hdrs = _headers(tenant_id, kb_id, authorized_kb_ids=kb_id, allow_historical=True)
        hist_ok = client.post(
            "/v1/retrieve",
            headers=hist_hdrs,
            json={"query": "CLOUD_V2025_ONLY", "include_abolished": True},
        )
        assert hist_ok.status_code == 200
        hist_data = hist_ok.json()["data"]
        assert len(hist_data["evidences"]) == 1
        assert hist_data["evidences"][0]["doc_uid"] == uid_2025
        assert hist_data["evidences"][0]["lifecycle_status"] == "ABOLISHED"
        assert hist_data["_meta"]["citations"][0]["doc_uid"] == uid_2025
        assert hist_data["_meta"]["citations"][0]["lifecycle_status"] == "ABOLISHED"

        cascade_hist = client.post(
            "/v1/retrieve",
            headers=hist_hdrs,
            json={"query": "CASCADE_AMEND_ONLY", "include_abolished": True},
        )
        assert cascade_hist.status_code == 200
        assert cascade_hist.json()["data"]["evidences"] == []

        # 6. 自定义发布故意省略 gate.pg_visibility@1.0.0 -> 服务层强制安全兜底网依然拦截废止文档
        no_gate_release = deepcopy(DEFAULT_RELEASE_DEFINITION)
        no_gate_release["retrieve_profiles"]["no_gate"] = {
            "kind": "retrieve",
            "name": "custom-no-gate",
            "version": 1,
            "input": "query/v1",
            "nodes": [
                {"id": "plan", "op": "query.analyze@1.0.0", "from": "input"},
                {"id": "bm25", "op": "recall.bm25@1.0.0", "from": "plan"},
                {"id": "evidence", "op": "evidence.pack@1.0.0", "from": "bm25"},
            ],
            "output": "evidence",
        }
        pub_no_gate = client.post(
            f"/v1/admin/kbs/{kb_id}/releases",
            headers=hdrs,
            json={
                "release_code": "custom-no-gate@1",
                "definition": no_gate_release,
                "expected_revision": 1,
                "creator": "stage5-test",
            },
        )
        assert pub_no_gate.status_code == 200, pub_no_gate.text

        safe_resp = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={"query": "CLOUD_V2025_ONLY", "profile": "no_gate", "debug_trace": True},
        )
        assert safe_resp.status_code == 200
        safe_data = safe_resp.json()["data"]
        assert safe_data["evidences"] == []
        assert any(st["node_id"] == "pg_visibility_gate" and st["detail"].get("safety_net") is True for st in safe_data["trace"]["stages"])


# ---------------------------------------------------------------------------
# 6. Dify Parity Across OpenSearch and Offline Backends
# ---------------------------------------------------------------------------


def test_dify_retrieval_parity_with_retrieve_across_opensearch_and_offline(isolated_db: Path) -> None:
    """验证 /v1/dify/retrieval 在 OpenSearch 与离线后端下与 /v1/retrieve 完全对等（含 AMENDS、阈值与 15 项引用元数据）。"""
    del isolated_db
    tenant_id = "tenant-dify-parity"
    kb_id = "kb-dify-parity"
    hdrs = _headers(tenant_id, kb_id, authorized_kb_ids=kb_id)

    app = create_ingest_app(BaseConfig(ENV="test", KB_OFFLINE_STRICT=True))
    fake_os = _ParityAsyncOpenSearchClient()

    expected_metadata_keys = {
        "doc_uid",
        "doc_version",
        "build_uid",
        "chunk_uid",
        "node_id",
        "page_start",
        "heading_path",
        "std_code",
        "doc_year",
        "lifecycle_status",
        "is_amendment",
        "amendment_of_doc_uid",
        "is_ref_walk",
        "prov_boxes",
        "ref_id",
    }

    with TestClient(app) as client:
        app.state.opensearch_gateway = OpenSearchGateway(client=fake_os)
        ids = _ingest_parity_corpus(client, fake_os, tenant_id=tenant_id, kb_id=kb_id)

        query_text = "ISO/IEC 27001-2025 第4.2条 关键凭证轮换周期"
        dify_by_backend: dict[str, list[dict[str, Any]]] = {}

        for backend_name in ("opensearch", "local"):
            if backend_name == "opensearch":
                chunk_index_store.reset()
                app.state.opensearch_gateway = OpenSearchGateway(client=fake_os)
            else:
                app.state.opensearch_gateway = None

            ret_resp = client.post(
                "/v1/retrieve",
                headers=hdrs,
                json={"query": query_text, "profile": "default", "top_k": 5},
            )
            assert ret_resp.status_code == 200, ret_resp.text
            ret_data = ret_resp.json()["data"]

            dify_resp = client.post(
                "/v1/dify/retrieval",
                headers=hdrs,
                json={
                    "knowledge_id": kb_id,
                    "query": query_text,
                    "retrieval_setting": {
                        "top_k": 5,
                        "score_threshold": 0.0,
                    },
                },
            )
            assert dify_resp.status_code == 200, dify_resp.text
            records = dify_resp.json()["records"]
            dify_by_backend[backend_name] = records

            # 与 /v1/retrieve 逐条严格对等
            assert len(records) == len(ret_data["evidences"])
            assert records[0]["metadata"]["doc_uid"] == ids["amend_doc_uid"]
            assert records[0]["metadata"]["is_amendment"] is True
            assert records[0]["metadata"]["amendment_of_doc_uid"] == ids["doc_2025_uid"]

            for rec, ev, cit in zip(records, ret_data["evidences"], ret_data["_meta"]["citations"], strict=True):
                meta = rec["metadata"]
                assert expected_metadata_keys.issubset(meta.keys())
                assert rec["content"] == ev["content"]
                assert meta["doc_uid"] == cit["doc_uid"]
                assert meta["doc_version"] == cit["doc_version"]
                assert meta["build_uid"] == cit["build_uid"]
                assert meta["chunk_uid"] == cit["chunk_uid"]
                assert meta["node_id"] == cit["node_id"]
                assert meta["page_start"] == cit["page_start"]
                assert meta["lifecycle_status"] == cit["lifecycle_status"] == "ACTIVE"
                assert meta["ref_id"] == cit["ref_id"]
                assert meta["prov_boxes"] == cit["prov_boxes"]
                assert meta["doc_uid"] not in {ids["doc_2018_uid"], ids["other_doc_uid"]}
                assert meta["build_uid"] != ids["bg_v1_build"]

            # 验证 score_threshold 过滤生效（高阈值过滤低分记录）
            min_score = min(float(r["score"]) for r in records)
            max_score = max(float(r["score"]) for r in records)
            if max_score > min_score:
                mid_threshold = min(round((min_score + max_score) / 2.0, 4), 1.0)
                thresh_resp = client.post(
                    "/v1/dify/retrieval",
                    headers=hdrs,
                    json={
                        "knowledge_id": kb_id,
                        "query": query_text,
                        "retrieval_setting": {
                            "top_k": 5,
                            "score_threshold": mid_threshold,
                        },
                    },
                )
                assert thresh_resp.status_code == 200
                filtered_records = thresh_resp.json()["records"]
                assert len(filtered_records) < len(records)
                assert all(float(r["score"]) >= mid_threshold for r in filtered_records)

        # OpenSearch 与离线后端的 Dify 置顶记录与核心文档集合一致
        assert dify_by_backend["opensearch"][0]["metadata"]["doc_uid"] == dify_by_backend["local"][0]["metadata"]["doc_uid"]
        assert dify_by_backend["opensearch"][0]["metadata"]["is_amendment"] is True

        # 未授权知识库访问返回 403 / 40301
        unauth_resp = client.post(
            "/v1/dify/retrieval",
            headers=_headers(tenant_id, "kb-other", authorized_kb_ids="kb-other"),
            json={"knowledge_id": kb_id, "query": query_text},
        )
        assert unauth_resp.status_code == 403
        assert unauth_resp.json()["code"] == 40301
