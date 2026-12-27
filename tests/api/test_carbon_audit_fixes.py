# -*- coding: utf-8 -*-
# @Time    : 2026-12-25 01:10:00
# @Author  : yangyuexiong
# @File    : test_carbon_audit_fixes.py
"""独立审计（Carbon Medium）全量修复回归测试：覆盖 P0-1/P0-2/P1-1/P1-2/P1-11/P1-12/P1-13/P2-5/P2-10。"""

import asyncio
import base64
import io
import json
import math
import re
import zipfile
from copy import deepcopy
from pathlib import Path
from typing import Any

import httpx
import yaml
from fastapi.testclient import TestClient

import app.db.session as db_session
from app.core.config import BaseConfig
from app.core.enums import AuthMode, BBoxPrecision, QoSPriority
from app.integrations.model_gateway import ModelGatewayClient
from app.integrations.opensearch import DENSE_VECTOR_FIELD, OpenSearchGateway, build_chunk_index_mapping
from app.integrations.qos import QoSGovernor
from app.pipelines.compiler import compile_pipeline
from app.pipelines.contracts import ChunkRecord, RecallHit
from app.pipelines.templates import (
    DEFAULT_HYBRID_RETRIEVE_PIPELINE,
    DEFAULT_OPENSEARCH_RETRIEVE_PIPELINE,
    DEFAULT_RELEASE_DEFINITION,
)
from app.retrieval.citations import validate_and_pack_evidence
from app.retrieval.index_backend import chunk_index_store
from app.services.publication.delivery import claim_pending_outbox_batch, dispatch_single_outbox_event
from tests.ingest_support import create_ingest_app

_PIPELINES_DIR = Path(__file__).resolve().parents[2] / "pipelines"


def _headers(
    tenant_id: str,
    kb_id: str,
    *,
    authorized_kb_ids: str | None = None,
    allow_historical: bool = False,
) -> dict[str, str]:
    """构造多租户测试请求头。"""
    hdrs: dict[str, str] = {
        "X-Tenant-ID": tenant_id,
        "X-KB-ID": kb_id,
    }
    if authorized_kb_ids is not None:
        hdrs["X-Authorized-KB-IDs"] = authorized_kb_ids
    if allow_historical:
        hdrs["X-Allow-Historical"] = "true"
    return hdrs


class _FakeIndicesAPI:
    """模拟 OpenSearch ``client.indices`` 的 exists/create 管理接口。"""

    def __init__(self) -> None:
        self.created_indices: dict[str, dict[str, Any]] = {}

    async def exists(self, *, index: str) -> bool:
        """检查索引是否已创建。"""
        return index in self.created_indices

    async def create(self, *, index: str, body: dict[str, Any]) -> dict[str, Any]:
        """记录创建的索引设置与映射。"""
        self.created_indices[index] = deepcopy(body)
        return {"acknowledged": True, "index": index}

    async def refresh(self, *, index: str) -> dict[str, Any]:
        """内存索引即时可见，返回标准 refresh 响应。"""
        return {"_shards": {"total": 1, "successful": 1, "failed": 0}}


class _FullFeatureFakeOpenSearchClient:
    """支持 indices 管理、dense_vec 余弦 kNN、词法/过滤子句与故障注入的内存 OpenSearch 客户端。"""

    def __init__(self) -> None:
        self.indices = _FakeIndicesAPI()
        self.docs_by_index: dict[str, dict[str, dict[str, Any]]] = {}
        self.recorded_queries: list[tuple[str, dict[str, Any]]] = []
        self.fail_bulk_with_503: bool = False

    async def info(self) -> dict[str, Any]:
        return {"version": {"number": "2.18.0"}}

    async def ping(self) -> bool:
        """模拟集群连通性探测。"""
        return True

    async def close(self) -> None:
        """模拟关闭连接。"""
        return None

    async def bulk(self, *, body: list[dict[str, Any]] | str, refresh: bool | str = False) -> dict[str, Any]:
        """执行批量写入/删除或按注入开关模拟 503 临时故障。"""
        del refresh
        items: list[dict[str, Any]] = []
        if not isinstance(body, list):
            return {"errors": False, "items": items}

        idx = 0
        has_errors = False
        while idx < len(body):
            action_obj = body[idx]
            idx += 1
            if not isinstance(action_obj, dict) or not action_obj:
                continue
            action_name, meta = next(iter(action_obj.items()))
            index_name = str(meta.get("_index") or "")
            doc_id = str(meta.get("_id") or "")
            bucket = self.docs_by_index.setdefault(index_name, {})

            if action_name == "index":
                source_doc = body[idx] if idx < len(body) else {}
                idx += 1
                if self.fail_bulk_with_503:
                    has_errors = True
                    items.append(
                        {
                            "index": {
                                "_index": index_name,
                                "_id": doc_id,
                                "status": 503,
                                "error": {
                                    "type": "unavailable_shards_exception",
                                    "reason": "simulated 503 outage",
                                },
                            },
                        },
                    )
                    continue
                bucket[doc_id] = deepcopy(source_doc)
                items.append({"index": {"_index": index_name, "_id": doc_id, "status": 201}})
            elif action_name == "delete":
                existed = bucket.pop(doc_id, None) is not None
                items.append({"delete": {"_index": index_name, "_id": doc_id, "status": 200 if existed else 404}})

        return {"errors": has_errors, "items": items}

    @staticmethod
    def _tokenize(text: str) -> set[str]:
        """切分中英文检索词元。"""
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
        """提取文档字段字符串列表。"""
        base_field = field_name.split("^", 1)[0]
        raw = doc.get(base_field)
        if raw is None:
            return []
        if isinstance(raw, list):
            return [str(v) for v in raw]
        return [str(raw)]

    @staticmethod
    def _cosine(vec_a: list[float], vec_b: list[float]) -> float:
        """计算两个浮点稠密向量的余弦相似度。"""
        if not vec_a or not vec_b or len(vec_a) != len(vec_b):
            return 0.0
        dot = sum(a * b for a, b in zip(vec_a, vec_b, strict=True))
        norm_a = math.sqrt(sum(a * a for a in vec_a))
        norm_b = math.sqrt(sum(b * b for b in vec_b))
        if norm_a <= 0.0 or norm_b <= 0.0:
            return 0.0
        return max(0.0, dot / (norm_a * norm_b))

    def _score_clause(self, doc: dict[str, Any], clause: dict[str, Any]) -> float:
        """评估 OpenSearch 3.x DSL 子句得分（含 dense_vec knn）。"""
        if "knn" in clause:
            field_name, knn_spec = next(iter(clause["knn"].items()))
            q_vec = knn_spec.get("vector")
            d_vec = doc.get(field_name)
            boost = float(knn_spec.get("boost", 1.0))
            if isinstance(q_vec, list) and isinstance(d_vec, list):
                sim = self._cosine([float(x) for x in q_vec], [float(x) for x in d_vec])
                return sim * boost if sim > 0.0 else 0.0
            return 0.0

        if "term" in clause:
            field_name, expected = next(iter(clause["term"].items()))
            if isinstance(expected, dict):
                expected_val = str(expected.get("value"))
                boost = float(expected.get("boost", 1.0))
            else:
                expected_val = str(expected)
                boost = 1.0
            return boost if any(v == expected_val for v in self._field_values(doc, field_name)) else 0.0

        if "terms" in clause:
            field_name, expected_list = next(iter(clause["terms"].items()))
            expected_set = {str(item) for item in expected_list} if isinstance(expected_list, list) else {str(expected_list)}
            return 1.0 if any(v in expected_set for v in self._field_values(doc, field_name)) else 0.0

        if "wildcard" in clause:
            field_name, pattern = next(iter(clause["wildcard"].items()))
            regex = "^" + re.escape(str(pattern)).replace(r"\*", ".*") + "$"
            return 1.0 if any(re.match(regex, v) for v in self._field_values(doc, field_name)) else 0.0

        if "match_phrase" in clause:
            field_name, phrase = next(iter(clause["match_phrase"].items()))
            if isinstance(phrase, dict):
                phrase_str = str(phrase.get("query") or "").lower()
                boost = float(phrase.get("boost", 1.5))
            else:
                phrase_str = str(phrase).lower()
                boost = 1.5
            return boost if phrase_str and any(phrase_str in v.lower() for v in self._field_values(doc, field_name)) else 0.0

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
                overlap = len(q_tokens & self._tokenize(text_val))
                if overlap > 0:
                    best = max(best, (overlap / len(q_tokens)) * f_boost * boost)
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

    async def search(self, *, index: str, body: dict[str, Any]) -> dict[str, Any]:
        """执行 OpenSearch 查询并返回命中结果。"""
        self.recorded_queries.append((index, deepcopy(body)))
        size = int(body.get("size", 10))
        query = body.get("query", {})
        bucket = self.docs_by_index.get(index, {})

        scored_hits: list[tuple[float, str, dict[str, Any]]] = []
        for doc_id, source in bucket.items():
            score = self._score_clause(source, query)
            if score > 0.0:
                scored_hits.append((round(score, 6), doc_id, source))

        scored_hits.sort(key=lambda item: (-item[0], item[1]))
        return {
            "hits": {
                "total": {"value": len(scored_hits)},
                "hits": [
                    {
                        "_index": index,
                        "_id": doc_id,
                        "_score": score,
                        "_source": deepcopy(source),
                    }
                    for score, doc_id, source in scored_hits[:size]
                ],
            },
        }


# ---------------------------------------------------------------------------
# P0-1: Admin auth enforcement & cross-KB release publish isolation
# ---------------------------------------------------------------------------


def test_p0_1_admin_routes_auth_and_cross_kb_release_isolation(isolated_db: Path) -> None:
    """[P0-1] 验证 service_token 模式下 /v1/admin/* 强制鉴权及跨 KB 发布拦截（40301）。"""
    del isolated_db
    creds = json.dumps(
        {
            "tok-admin-alpha": {
                "tenant_id": "tenant-sec",
                "kb_id": "kb-allowed",
                "authorized_kb_ids": ["kb-allowed"],
                "allow_historical": False,
            },
        },
    )
    app = create_ingest_app(
        BaseConfig(
            ENV="test",
            KB_OFFLINE_STRICT=True,
            AUTH_MODE=AuthMode.SERVICE_TOKEN,
            AUTH_SERVICE_CREDENTIALS_JSON=creds,
        ),
    )
    release_yaml = yaml.safe_load((_PIPELINES_DIR / "default-release.yaml").read_text(encoding="utf-8"))

    with TestClient(app) as client:
        # 1. 未携带令牌访问任意 /v1/admin/* 路由均返回 401
        assert client.get("/v1/admin/operators").status_code == 401
        assert client.get("/v1/admin/qos/metrics").status_code == 401
        assert client.get("/v1/admin/tags/pool").status_code == 401
        assert client.post("/v1/admin/releases/validate", json={"definition": "enterprise-hybrid@1"}).status_code == 401
        assert (
            client.post(
                "/v1/admin/kbs/kb-allowed/releases",
                json={"release_code": "unauth-rel@1", "definition": release_yaml},
            ).status_code
            == 401
        )

        # 2. 持有效令牌向未授权知识库发布 -> 403 / 40301
        auth_headers = {"Authorization": "Bearer tok-admin-alpha"}
        cross_kb = client.post(
            "/v1/admin/kbs/kb-forbidden/releases",
            headers=auth_headers,
            json={"release_code": "hijack-rel@1", "definition": release_yaml},
        )
        assert cross_kb.status_code == 403
        assert cross_kb.json()["code"] == 40301

        # 3. 持有效令牌访问已授权知识库发布 -> 200
        ok_pub = client.post(
            "/v1/admin/kbs/kb-allowed/releases",
            headers=auth_headers,
            json={"release_code": "authorized-rel@1", "definition": release_yaml},
        )
        assert ok_pub.status_code == 200, ok_pub.text
        assert ok_pub.json()["data"]["active_release_code"] == "authorized-rel@1"


# ---------------------------------------------------------------------------
# P0-2: ZIP-bomb & zip-slip OOM protection on OOXML ingestion
# ---------------------------------------------------------------------------


def test_p0_2_zip_bomb_and_zip_slip_ooxml_rejected_safely(isolated_db: Path) -> None:
    """[P0-2] 验证高压缩比 ZIP-Bomb 与路径穿越 ZIP-Slip 在预检阶段被安全拦截（42203）。"""
    del isolated_db
    tenant_id = "tenant-zipbomb"
    kb_id = "kb-zipbomb"
    hdrs = _headers(tenant_id, kb_id, authorized_kb_ids=kb_id)
    app = create_ingest_app(BaseConfig(ENV="test", KB_OFFLINE_STRICT=True))

    # 1. 构造 40MB 全零 XML 压缩包（高压缩比 > 100x，压缩后仅数 KB）
    bomb_buf = io.BytesIO()
    with zipfile.ZipFile(bomb_buf, mode="w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("word/document.xml", b"<w:document>" + (b"0" * (40 * 1024 * 1024)) + b"</w:document>")
    bomb_b64 = base64.b64encode(bomb_buf.getvalue()).decode("ascii")

    # 2. 构造路径穿越 ZIP-Slip 归档
    slip_buf = io.BytesIO()
    with zipfile.ZipFile(slip_buf, mode="w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("../escape.xml", b"<x/>")
    slip_b64 = base64.b64encode(slip_buf.getvalue()).decode("ascii")

    docx_mime = "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
    with TestClient(app) as client:
        bomb_resp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "恶意压缩包测试",
                "mime_type": docx_mime,
                "content_base64": bomb_b64,
            },
        )
        assert bomb_resp.status_code == 413, bomb_resp.text
        assert bomb_resp.json()["code"] == 41302

        slip_resp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "路径穿越压缩包测试",
                "mime_type": docx_mime,
                "content_base64": slip_b64,
            },
        )
        assert slip_resp.status_code == 422, slip_resp.text
        assert slip_resp.json()["code"] == 42203


# ---------------------------------------------------------------------------
# P1-1: Mandatory amends-co-recall safety net, DAG order, dst_clause & host protection
# ---------------------------------------------------------------------------


def test_p1_1_amends_safety_net_order_dst_clause_and_host_protection(isolated_db: Path) -> None:
    """[P1-1] 验证禁用节点仍触发修订安全网、图扩展后置顺序、dst_clause 精准选块与宿主条款双重保护。"""
    del isolated_db
    tenant_id = "tenant-p1-1"
    kb_id = "kb-p1-1"
    hdrs = _headers(tenant_id, kb_id, authorized_kb_ids=kb_id)

    # 1. 验证 YAML 与 Python 模板编译摘要一致且 amended 位于 expanded/multihop 之后
    for filename, py_tpl in (
        ("enterprise-hybrid.yaml", DEFAULT_HYBRID_RETRIEVE_PIPELINE),
        ("opensearch-hybrid.yaml", DEFAULT_OPENSEARCH_RETRIEVE_PIPELINE),
    ):
        yaml_text = (_PIPELINES_DIR / filename).read_text(encoding="utf-8")
        c_yaml = compile_pipeline(yaml_text)
        c_py = compile_pipeline(py_tpl)
        assert c_yaml.compiled_digest == c_py.compiled_digest
        flat_order = [node_id for layer in c_yaml.layers for node_id in layer]
        assert flat_order.index("expanded") < flat_order.index("amended")
        if "multihop" in flat_order:
            assert flat_order.index("multihop") < flat_order.index("amended")

    app = create_ingest_app(BaseConfig(ENV="test", KB_OFFLINE_STRICT=True))
    with TestClient(app) as client:
        # 2. 构造 CITES 目标文档 + 指向该 CITES 目标的 AMENDS 修订单 + 入口引用文档
        cites_target = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "CORP-REF-900-2025 引用目标规范",
                "mime_type": "text/markdown",
                "content": "# CORP-REF-900-2025\n\n## 第3.1条 归档加密\n远程归档目标正文 CITES_TARGET_BODY_Y2。",
            },
        )
        assert cites_target.status_code == 200
        cites_target_uid = cites_target.json()["data"]["doc_uid"]

        cites_amend = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "CORP-AMEND-900-2025 目标修订单",
                "mime_type": "text/markdown",
                "content": "# 修订说明\n本修订单修订 CORP-REF-900-2025 第3.1条：补充参数 CITES_AMEND_Z3。",
            },
        )
        assert cites_amend.status_code == 200
        cites_amend_uid = cites_amend.json()["data"]["doc_uid"]

        entry_doc = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "CORP-PROC-100-2025 入口业务流程规范",
                "mime_type": "text/markdown",
                "content": "# CORP-PROC-100-2025 入口流程\n触发标识 ENTRY_GRAPH_TRIGGER_X1 归档步骤须参照 CORP-REF-900-2025 执行。",
            },
        )
        assert entry_doc.status_code == 200

        # 验证 CITES 扩展后的目标文档依然会被后置的 policy.amends_co_recall 联带置顶其修订单
        for profile in ("default", "opensearch"):
            chain_resp = client.post(
                "/v1/retrieve",
                headers=hdrs,
                json={"query": "ENTRY_GRAPH_TRIGGER_X1", "profile": profile, "top_k": 8, "debug_trace": True},
            )
            assert chain_resp.status_code == 200, chain_resp.text
            chain_data = chain_resp.json()["data"]
            stage_ids = [st["node_id"] for st in chain_data["trace"]["stages"]]
            assert stage_ids.index("expanded") < stage_ids.index("amended")
            assert any(
                ev["doc_uid"] == cites_amend_uid and ev["is_amendment"] is True and ev["amendment_of_doc_uid"] == cites_target_uid
                for ev in chain_data["evidences"]
            ), f"profile={profile} evidences={chain_data['evidences']} stages={chain_data['trace']['stages']}"
            assert any(ev["doc_uid"] == cites_target_uid and ev["protected"] is True for ev in chain_data["evidences"])

        # 3. 构造多条款宿主文档 + 多切块修订单（块 0 为前言，块 1 精准对应第 4.2 条）+ 若干干扰文档
        host_doc = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "ISO/IEC 27001-2025 信息安全管理体系要求",
                "mime_type": "text/markdown",
                "content": (
                    "# ISO/IEC 27001-2025 信息安全管理体系要求\n\n"
                    "## 第1.1条 总则\n"
                    "通用条款总则说明。\n\n"
                    "## 第4.2条 关键凭证轮换\n"
                    "HOST_CLAUSE_4_2_MARKER 关键凭证轮换周期原始基线为90天。"
                ),
            },
        )
        assert host_doc.status_code == 200
        host_uid = host_doc.json()["data"]["doc_uid"]

        long_preamble = " ".join(f"前言背景说明词{i}" for i in range(420))
        multi_chunk_amend = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "CORP-PATCH-42-2025 局部修订通知",
                "mime_type": "text/markdown",
                "content": (
                    f"# 修订前言说明\n{long_preamble}\n\n"
                    "## 第4.2条 修订条款明细\n"
                    "本修订单修订 ISO/IEC 27001-2025 第4.2条：AMEND_CLAUSE_4_2_TARGET_MARKER 关键凭证轮换周期缩短至15天。"
                ),
            },
        )
        assert multi_chunk_amend.status_code == 200
        amend_uid = multi_chunk_amend.json()["data"]["doc_uid"]
        assert multi_chunk_amend.json()["data"]["chunk_count"] >= 2

        for idx in range(3):
            distractor = client.post(
                "/v1/documents?wait_timeout_ms=10000",
                headers=hdrs,
                json={
                    "title": f"辅助运维说明手册-{idx}",
                    "mime_type": "text/markdown",
                    "content": f"# 运维说明 {idx}\n关键凭证轮换周期与通用审计讨论 {idx}。",
                },
            )
            assert distractor.status_code == 200

        # top_k=2 极限裁剪下：修订单精准命中第 4.2 条切块 + 配对宿主第 4.2 条同样 protected=True 共同存活
        paired_resp = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={
                "query": "ISO/IEC 27001-2025 第4.2条 关键凭证轮换周期",
                "profile": "default",
                "top_k": 2,
                "debug_trace": True,
            },
        )
        assert paired_resp.status_code == 200, paired_resp.text
        paired_evs = paired_resp.json()["data"]["evidences"]
        assert len(paired_evs) == 2
        assert paired_evs[0]["doc_uid"] == amend_uid
        assert paired_evs[0]["is_amendment"] is True
        assert paired_evs[0]["protected"] is True
        assert "AMEND_CLAUSE_4_2_TARGET_MARKER" in paired_evs[0]["content"]
        assert paired_evs[1]["doc_uid"] == host_uid
        assert paired_evs[1]["protected"] is True
        assert "HOST_CLAUSE_4_2_MARKER" in paired_evs[1]["content"]

        # 4. 自定义发布在节点参数中禁用 policy.amends_co_recall (enabled=false)，但 release.policies 保留 amends-co-recall@1
        disabled_node_release = deepcopy(DEFAULT_RELEASE_DEFINITION)
        disabled_profile = deepcopy(DEFAULT_HYBRID_RETRIEVE_PIPELINE)
        for node in disabled_profile["nodes"]:
            if node["op"] == "policy.amends_co_recall@1.0.0":
                node["with"] = {"enabled": False}
        disabled_node_release["retrieve_profiles"]["disabled_amends"] = disabled_profile

        pub_resp = client.post(
            f"/v1/admin/kbs/{kb_id}/releases",
            headers=hdrs,
            json={
                "release_code": "disabled-amends-node@1",
                "definition": disabled_node_release,
                "expected_revision": 1,
                "creator": "audit-test",
            },
        )
        assert pub_resp.status_code == 200, pub_resp.text

        safety_resp = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={
                "query": "ISO/IEC 27001-2025 第4.2条 关键凭证轮换周期",
                "profile": "disabled_amends",
                "top_k": 3,
                "debug_trace": True,
            },
        )
        assert safety_resp.status_code == 200, safety_resp.text
        safety_data = safety_resp.json()["data"]
        assert safety_data["evidences"][0]["doc_uid"] == amend_uid
        assert safety_data["evidences"][0]["is_amendment"] is True
        assert any(ev["doc_uid"] == host_uid and ev["protected"] is True for ev in safety_data["evidences"])
        assert any(st["node_id"] == "amends_co_recall" and st["detail"].get("safety_net") is True for st in safety_data["trace"]["stages"])


# ---------------------------------------------------------------------------
# P1-2: Deferred blue-green promotion until OpenSearch Outbox ACK
# ---------------------------------------------------------------------------


def test_p1_2_blue_green_promotion_waits_for_outbox_ack_and_cleans_old_build(isolated_db: Path) -> None:
    """[P1-2] 验证 OpenSearch 写入 503 时不提前切 active_version，恢复并 ACK 后原子提升并清理旧构建。"""
    del isolated_db
    tenant_id = "tenant-p1-2"
    kb_id = "kb-p1-2"
    hdrs = _headers(tenant_id, kb_id, authorized_kb_ids=kb_id)

    app = create_ingest_app(BaseConfig(ENV="test", KB_OFFLINE_STRICT=True))
    fake_os = _FullFeatureFakeOpenSearchClient()

    with TestClient(app) as client:
        os_gw = OpenSearchGateway(client=fake_os)
        app.state.opensearch_gateway = os_gw

        v1 = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "蓝绿切换测试规范",
                "client_doc_id": "bg-doc-1",
                "mime_type": "text/markdown",
                "content": "# V1\nBG_V1_ACTIVE_MARKER 初版内容。",
            },
        )
        assert v1.status_code == 200
        doc_uid = v1.json()["data"]["doc_uid"]
        v1_build = v1.json()["data"]["build_uid"]
        assert v1.json()["data"]["active_version"] == 1
        v1_detail = client.get(f"/v1/documents/{doc_uid}", headers=hdrs).json()["data"]
        assert v1_detail["active_build_uid"] == v1_build

        # 注入 OpenSearch 503 临时故障后提交 v2
        fake_os.fail_bulk_with_503 = True
        v2 = client.post(
            "/v1/documents?wait_timeout_ms=100",
            headers=hdrs,
            json={
                "title": "蓝绿切换测试规范",
                "client_doc_id": "bg-doc-1",
                "mime_type": "text/markdown",
                "content": "# V2\nBG_V2_PENDING_MARKER 新版内容。",
            },
        )
        assert v2.status_code == 202
        v2_data = v2.json()["data"]
        assert v2_data["build_uid"] != v1_build
        assert v2_data["doc_version"] == 2
        assert v2_data["active_version"] == 1
        pending_detail = client.get(f"/v1/documents/{doc_uid}", headers=hdrs).json()["data"]
        assert pending_detail["active_version"] == 1
        assert pending_detail["active_build_uid"] == v1_build

        # 故障期间在线检索依然只返回 v1，零 v2 泄露
        chunk_index_store.reset()
        during_v1 = client.post("/v1/retrieve", headers=hdrs, json={"query": "BG_V1_ACTIVE_MARKER"})
        assert during_v1.status_code == 200
        assert len(during_v1.json()["data"]["evidences"]) == 1
        during_v2 = client.post("/v1/retrieve", headers=hdrs, json={"query": "BG_V2_PENDING_MARKER"})
        assert during_v2.status_code == 200
        assert during_v2.json()["data"]["evidences"] == []

        # PR07-AC08: OpenSearch 恢复后仅通过 Outbox ACK 补派发不得提升 active_version（仍保持 v1）
        fake_os.fail_bulk_with_503 = False

        async def _clear_locks_and_drain() -> None:
            from sqlalchemy import update

            from app.models.outbox import KbOutboxEvent

            async with db_session.AsyncSessionLocal() as session:
                await session.execute(update(KbOutboxEvent).values(locked_until=None, next_retry_at=None))
                await session.commit()
            for _ in range(3):
                async with db_session.AsyncSessionLocal() as session:
                    events = await claim_pending_outbox_batch(session, batch_size=20, lease_seconds=30)
                    if not events:
                        break
                    for ev in events:
                        await dispatch_single_outbox_event(
                            session,
                            ev,
                            opensearch_gateway=os_gw,
                            backoff_seconds=0,
                            retention_seconds=0,
                        )

        asyncio.run(_clear_locks_and_drain())

        detail_after_ack = client.get(f"/v1/documents/{doc_uid}", headers=hdrs)
        assert detail_after_ack.status_code == 200
        assert detail_after_ack.json()["data"]["active_version"] == 1
        assert detail_after_ack.json()["data"]["active_build_uid"] == v1_build

        # OpenSearch 恢复后完整提交新版 -> 正式切换生效版本并触发旧构建清理
        v3 = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "蓝绿切换测试规范",
                "client_doc_id": "bg-doc-1",
                "mime_type": "text/markdown",
                "content": "# V3\nBG_V3_ACTIVE_MARKER 恢复后完整生效内容。",
            },
        )
        assert v3.status_code == 200
        v3_build = v3.json()["data"]["build_uid"]
        assert v3.json()["data"]["active_version"] == 3
        detail = client.get(f"/v1/documents/{doc_uid}", headers=hdrs)
        assert detail.status_code == 200
        assert detail.json()["data"]["active_version"] == 3
        assert detail.json()["data"]["active_build_uid"] == v3_build


# ---------------------------------------------------------------------------
# P1-11: pipelines/default-release.yaml validate -> publish -> ingest -> retrieve
# ---------------------------------------------------------------------------


def test_p1_11_default_release_yaml_validate_publish_ingest_and_retrieve(isolated_db: Path) -> None:
    """[P1-11] 验证 pipelines/default-release.yaml 模板引用校验、发布、入库与全 Profile 检索闭环。"""
    del isolated_db
    tenant_id = "tenant-p1-11"
    kb_id = "kb-p1-11"
    hdrs = _headers(tenant_id, kb_id, authorized_kb_ids=kb_id)

    release_yaml_dict = yaml.safe_load((_PIPELINES_DIR / "default-release.yaml").read_text(encoding="utf-8"))
    assert release_yaml_dict["ingest_routes"]["application/pdf"] == "pdf-multimodal@1"
    assert release_yaml_dict["retrieve_profiles"]["default"] == "enterprise-hybrid@1"
    assert release_yaml_dict["retrieve_profiles"]["fast"] == "lexical-fast@1"
    assert release_yaml_dict["retrieve_profiles"]["opensearch"] == "opensearch-hybrid@1"

    app = create_ingest_app(BaseConfig(ENV="test", KB_OFFLINE_STRICT=True))
    with TestClient(app) as client:
        for ref_str, expected_kind in (("pdf-multimodal@1", "ingest"), ("enterprise-hybrid@1", "retrieve")):
            val_resp = client.post("/v1/admin/releases/validate", headers=hdrs, json={"definition": ref_str})
            assert val_resp.status_code == 200, val_resp.text
            assert val_resp.json()["data"]["valid"] is True
            assert val_resp.json()["data"]["kind"] == expected_kind

        pub_resp = client.post(
            f"/v1/admin/kbs/{kb_id}/releases",
            headers=hdrs,
            json={
                "release_code": "yaml-default-release@1",
                "definition": release_yaml_dict,
                "creator": "audit-test",
            },
        )
        assert pub_resp.status_code == 200, pub_resp.text
        assert pub_resp.json()["data"]["active_release_code"] == "yaml-default-release@1"

        ing_resp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "YAML 发布验证文档",
                "mime_type": "text/markdown",
                "content": "# YAML 发布验证\n模板引用字符串解析验证标识 TEMPLATE_REF_ROUNDTRIP_OK。",
            },
        )
        assert ing_resp.status_code == 200, ing_resp.text
        doc_uid = ing_resp.json()["data"]["doc_uid"]

        for profile in ("default", "fast", "opensearch"):
            ret_resp = client.post(
                "/v1/retrieve",
                headers=hdrs,
                json={"query": "TEMPLATE_REF_ROUNDTRIP_OK", "profile": profile, "top_k": 5},
            )
            assert ret_resp.status_code == 200, f"profile={profile}: {ret_resp.text}"
            data = ret_resp.json()["data"]
            assert data["release_code"] == "yaml-default-release@1"
            assert data["profile"] == profile
            assert len(data["evidences"]) == 1
            assert data["evidences"][0]["doc_uid"] == doc_uid


# ---------------------------------------------------------------------------
# P1-12: tag_filters AND semantics & prefixed/unprefixed parity
# ---------------------------------------------------------------------------


def test_p1_12_tag_filters_and_semantics_parity_opensearch_and_local(isolated_db: Path) -> None:
    """[P1-12] 验证本地索引、OpenSearch 与 PG 门控在 tag_filters 上的 AND 与前缀/后缀精确对等。"""
    del isolated_db
    tenant_id = "tenant-p1-12"
    kb_id = "kb-p1-12"
    hdrs = _headers(tenant_id, kb_id, authorized_kb_ids=kb_id)

    app = create_ingest_app(BaseConfig(ENV="test", KB_OFFLINE_STRICT=True))
    fake_os = _FullFeatureFakeOpenSearchClient()

    with TestClient(app) as client:
        app.state.opensearch_gateway = OpenSearchGateway(client=fake_os)

        doc_a = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "标签文档A",
                "mime_type": "text/markdown",
                "caller_tags": ["org_domain:sec", "spec_param:p1"],
                "content": "# 文档A\nTAG_PARITY_TOKEN_88 命中主体 A。",
            },
        ).json()["data"]["doc_uid"]
        doc_b = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "标签文档B",
                "mime_type": "text/markdown",
                "caller_tags": ["org_domain:sec", "spec_param:p2"],
                "content": "# 文档B\nTAG_PARITY_TOKEN_88 命中主体 B。",
            },
        ).json()["data"]["doc_uid"]
        _doc_c = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "标签文档C",
                "mime_type": "text/markdown",
                "caller_tags": ["subject:sec_extra", "spec_param:p1"],
                "content": "# 文档C\nTAG_PARITY_TOKEN_88 命中主体 C。",
            },
        ).json()["data"]["doc_uid"]

        cases: list[tuple[list[str], set[str]]] = [
            (["org_domain:sec", "spec_param:p1"], {doc_a}),
            (["sec", "p1"], {doc_a}),
            (["org_domain:sec"], {doc_a, doc_b}),
            (["subject:sec"], set()),
        ]

        for tag_filters, expected_uids in cases:
            # OpenSearch 路径
            chunk_index_store.reset()
            app.state.opensearch_gateway = OpenSearchGateway(client=fake_os)
            os_res = client.post(
                "/v1/retrieve",
                headers=hdrs,
                json={"query": "TAG_PARITY_TOKEN_88", "tag_filters": tag_filters, "top_k": 10},
            )
            assert os_res.status_code == 200
            os_uids = {ev["doc_uid"] for ev in os_res.json()["data"]["evidences"]}
            assert os_uids == expected_uids, f"opensearch filters={tag_filters}: got {os_uids}, expected {expected_uids}"

            # 离线本地索引路径
            app.state.opensearch_gateway = None
            local_res = client.post(
                "/v1/retrieve",
                headers=hdrs,
                json={"query": "TAG_PARITY_TOKEN_88", "tag_filters": tag_filters, "top_k": 10},
            )
            assert local_res.status_code == 200
            local_uids = {ev["doc_uid"] for ev in local_res.json()["data"]["evidences"]}
            assert local_uids == expected_uids, f"local filters={tag_filters}: got {local_uids}, expected {expected_uids}"


# ---------------------------------------------------------------------------
# P1-13: OpenSearch dense_vec mapping, Outbox indexing & P0_ONLINE query embedding
# ---------------------------------------------------------------------------


def test_p1_13_opensearch_dense_vec_mapping_outbox_and_online_embedding(isolated_db: Path) -> None:
    """[P1-13] 验证 dense_vec 索引映射、Outbox 离线/在线向量写入、P0_ONLINE 在线向量召回与超时降级。"""
    del isolated_db
    tenant_id = "tenant-p1-13"
    kb_id = "kb-p1-13"
    hdrs = _headers(tenant_id, kb_id, authorized_kb_ids=kb_id)

    app = create_ingest_app(BaseConfig(ENV="test", KB_OFFLINE_STRICT=True))
    fake_os = _FullFeatureFakeOpenSearchClient()
    index_name = f"kb_chunks_{tenant_id}_{kb_id}"

    with TestClient(app) as client:
        app.state.opensearch_gateway = OpenSearchGateway(client=fake_os)

        # 1. 离线无 model_gateway 时：Outbox 自动按 2.x 默认能力协商创建索引（knn + dense_vec innerproduct）并写入确定性本地稠密向量
        offline_doc = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "离线向量回退文档",
                "mime_type": "text/markdown",
                "content": "# 离线向量\nOFFLINE_DENSE_FALLBACK_DOC_11 词法与本地投影测试。",
            },
        )
        assert offline_doc.status_code == 200
        assert index_name in fake_os.indices.created_indices
        created_body = fake_os.indices.created_indices[index_name]
        assert created_body["settings"]["index"]["knn"] is True
        assert "codec" not in created_body["settings"]["index"]
        assert "knn.derived_source.enabled" not in created_body["settings"]["index"]
        assert created_body["mappings"]["properties"][DENSE_VECTOR_FIELD]["type"] == "knn_vector"
        assert created_body["mappings"]["properties"][DENSE_VECTOR_FIELD]["method"]["space_type"] == "innerproduct"

        # 显式验证 OpenSearch 3.x 映射分支仍输出 zstd_no_dict + derived_source + cosinesimil
        v3_mapping = build_chunk_index_mapping(server_major_version=3)
        assert v3_mapping["settings"]["index"]["codec"] == "zstd_no_dict"
        assert v3_mapping["settings"]["index"]["knn.derived_source.enabled"] is True
        assert v3_mapping["mappings"]["properties"][DENSE_VECTOR_FIELD]["space_type"] == "cosinesimil"
        assert v3_mapping["mappings"]["properties"][DENSE_VECTOR_FIELD]["mode"] == "on_disk"
        assert v3_mapping["mappings"]["properties"][DENSE_VECTOR_FIELD]["compression_level"] == "32x"

        indexed_docs = list(fake_os.docs_by_index[index_name].values())
        assert len(indexed_docs) >= 1
        assert isinstance(indexed_docs[0][DENSE_VECTOR_FIELD], list)
        assert len(indexed_docs[0][DENSE_VECTOR_FIELD]) == 1024

        # 2. 配置 ModelGatewayClient + QoSGovernor：入库通过 /v1/embeddings 写入 dense_vec，检索以 P0_ONLINE 查询 dense_vec kNN
        recorded_embed_calls: list[dict[str, Any]] = []
        recorded_priorities: list[QoSPriority | str] = []
        fail_embed_timeout = False

        class _EmbeddingTransport(httpx.AsyncBaseTransport):
            async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
                if request.url.path == "/v1/embeddings":
                    if fail_embed_timeout:
                        raise httpx.ReadTimeout("simulated embedding timeout")
                    payload = json.loads(request.content.decode("utf-8"))
                    recorded_embed_calls.append(payload)
                    inputs = payload.get("input", [])
                    data = [{"index": i, "embedding": [1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0]} for i in range(len(inputs))]
                    return httpx.Response(200, json={"data": data})
                if request.url.path == "/v1/rerank":
                    payload = json.loads(request.content.decode("utf-8"))
                    docs = payload.get("documents", [])
                    return httpx.Response(
                        200,
                        json={"results": [{"index": i, "relevance_score": 0.9 - i * 0.05} for i in range(len(docs))]},
                    )
                return httpx.Response(404, json={"detail": "not found"})

        gov = QoSGovernor.from_settings(BaseConfig(ENV="test"))
        orig_acquire = gov.acquire

        async def _recording_acquire(
            compartment: Any,
            priority: QoSPriority | str = QoSPriority.P0_ONLINE,
            weight: int = 1,
        ) -> Any:
            recorded_priorities.append(priority)
            return await orig_acquire(compartment=compartment, priority=priority, weight=weight)

        gov.acquire = _recording_acquire  # type: ignore[method-assign]
        app.state.model_gateway = ModelGatewayClient(
            base_url="http://embed-gw.internal",
            transport=_EmbeddingTransport(),
            qos_governor=gov,
        )

        vec_doc = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "纯语义向量命中文档",
                "mime_type": "text/markdown",
                "content": "# 语义目标\nALPHA_VECTOR_EXCLUSIVE_BODY_99。",
            },
        )
        assert vec_doc.status_code == 200
        vec_doc_uid = vec_doc.json()["data"]["doc_uid"]
        assert any(
            doc.get("doc_uid") == vec_doc_uid and doc.get(DENSE_VECTOR_FIELD) == [1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0]
            for doc in fake_os.docs_by_index[index_name].values()
        )
        assert QoSPriority.P2_BULK in recorded_priorities

        # 词面与 ALPHA_VECTOR_EXCLUSIVE_BODY_99 零重叠，仅能通过 dense_vec kNN 召回
        chunk_index_store.reset()
        recorded_priorities.clear()
        fake_os.recorded_queries.clear()
        knn_resp = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={"query": "completely unrelated lexical words", "profile": "default", "top_k": 5},
        )
        assert knn_resp.status_code == 200, knn_resp.text
        knn_data = knn_resp.json()["data"]
        assert QoSPriority.P0_ONLINE in recorded_priorities
        assert any(ev["doc_uid"] == vec_doc_uid for ev in knn_data["evidences"])
        # 验证发送给 OpenSearch 的 DSL 使用了 dense_vec 字段而非旧 embedding 字段
        knn_queries = [q for _, q in fake_os.recorded_queries if "dense_vec" in json.dumps(q)]
        assert len(knn_queries) >= 1
        assert all('"embedding"' not in json.dumps(q) for _, q in fake_os.recorded_queries)

        # 3. 向量服务超时时：平滑降级为词法召回，HTTP 200 且记录 query_embedding_fallback 降级原因
        fail_embed_timeout = True
        degraded_resp = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={"query": "ALPHA_VECTOR_EXCLUSIVE_BODY_99", "profile": "default", "top_k": 5},
        )
        assert degraded_resp.status_code == 200, degraded_resp.text
        degraded_data = degraded_resp.json()["data"]
        assert any(ev["doc_uid"] == vec_doc_uid for ev in degraded_data["evidences"])
        assert degraded_data["_meta"]["degraded"] is True
        assert any("query_embedding_fallback" in reason for reason in degraded_data["_meta"]["degradation_reasons"])


# ---------------------------------------------------------------------------
# P2-5: Dify metadata_condition & [0.0, 1.0] score normalization
# ---------------------------------------------------------------------------


def test_p2_5_dify_metadata_condition_and_score_normalization(isolated_db: Path) -> None:
    """[P2-5] 验证 /v1/dify/retrieval 支持 metadata_condition (and/or + 多比较算子) 与 [0.0, 1.0] 分值归一化。"""
    del isolated_db
    tenant_id = "tenant-p2-5"
    kb_id = "kb-p2-5"
    hdrs = _headers(tenant_id, kb_id, authorized_kb_ids=kb_id)

    app = create_ingest_app(BaseConfig(ENV="test", KB_OFFLINE_STRICT=True))
    with TestClient(app) as client:
        d1 = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "ISO/IEC 27001-2025 安全基线规范",
                "mime_type": "text/markdown",
                "caller_tags": ["org_domain:sec", "spec_param:core"],
                "content": "# ISO/IEC 27001-2025\nDIFY_COMMON_TOKEN_77 安全基线访问控制条款。",
            },
        ).json()["data"]["doc_uid"]
        d2 = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "ISO/IEC 27002-2025 运维操作指南",
                "mime_type": "text/markdown",
                "caller_tags": ["org_domain:ops", "spec_param:core"],
                "content": "# ISO/IEC 27002-2025\nDIFY_COMMON_TOKEN_77 运维操作审计指南。",
            },
        ).json()["data"]["doc_uid"]
        d3 = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "CORP-NET-100-2025 网络隔离手册",
                "mime_type": "text/markdown",
                "caller_tags": ["org_domain:net", "spec_param:edge"],
                "content": "# CORP-NET-100-2025\nDIFY_COMMON_TOKEN_77 网络边界隔离规范。",
            },
        ).json()["data"]["doc_uid"]

        # 1. 无过滤条件：所有返回分值均归一化至 [0.0, 1.0]
        base_resp = client.post(
            "/v1/dify/retrieval",
            headers=hdrs,
            json={
                "knowledge_id": kb_id,
                "query": "DIFY_COMMON_TOKEN_77",
                "retrieval_setting": {"top_k": 5, "score_threshold": 0.0},
            },
        )
        assert base_resp.status_code == 200, base_resp.text
        base_records = base_resp.json()["records"]
        assert len(base_records) == 3
        for rec in base_records:
            assert 0.0 <= float(rec["score"]) <= 1.0

        # 2. logical_operator = "and" + tags is + title contains
        and_resp = client.post(
            "/v1/dify/retrieval",
            headers=hdrs,
            json={
                "knowledge_id": kb_id,
                "query": "DIFY_COMMON_TOKEN_77",
                "retrieval_setting": {"top_k": 5, "score_threshold": 0.0},
                "metadata_condition": {
                    "logical_operator": "and",
                    "conditions": [
                        {"name": ["tags"], "comparison_operator": "is", "value": "org_domain:sec"},
                        {"name": ["title"], "comparison_operator": "contains", "value": "安全基线"},
                    ],
                },
            },
        )
        assert and_resp.status_code == 200
        assert [r["metadata"]["doc_uid"] for r in and_resp.json()["records"]] == [d1]

        # 3. logical_operator = "or" + doc_uid is + std_code contains
        or_resp = client.post(
            "/v1/dify/retrieval",
            headers=hdrs,
            json={
                "knowledge_id": kb_id,
                "query": "DIFY_COMMON_TOKEN_77",
                "retrieval_setting": {"top_k": 5, "score_threshold": 0.0},
                "metadata_condition": {
                    "logical_operator": "or",
                    "conditions": [
                        {"name": ["doc_uid"], "comparison_operator": "is", "value": d1},
                        {"name": ["std_code"], "comparison_operator": "contains", "value": "CORP-NET_100"},
                    ],
                },
            },
        )
        assert or_resp.status_code == 200
        assert {r["metadata"]["doc_uid"] for r in or_resp.json()["records"]} == {d1, d3}

        # 4. in / not contains / is not / lifecycle_status 算子组合
        combo_resp = client.post(
            "/v1/dify/retrieval",
            headers=hdrs,
            json={
                "knowledge_id": kb_id,
                "query": "DIFY_COMMON_TOKEN_77",
                "retrieval_setting": {"top_k": 5, "score_threshold": 0.0},
                "metadata_condition": {
                    "logical_operator": "and",
                    "conditions": [
                        {"name": ["doc_uid"], "comparison_operator": "in", "value": [d1, d2]},
                        {"name": ["tags"], "comparison_operator": "not contains", "value": "ops"},
                        {"name": ["lifecycle_status"], "comparison_operator": "is", "value": "ACTIVE"},
                        {"name": ["doc_uid"], "comparison_operator": "is not", "value": d3},
                    ],
                },
            },
        )
        assert combo_resp.status_code == 200
        assert [r["metadata"]["doc_uid"] for r in combo_resp.json()["records"]] == [d1]

        # 5. not in 排除全部命中 -> 返回空列表
        not_in_resp = client.post(
            "/v1/dify/retrieval",
            headers=hdrs,
            json={
                "knowledge_id": kb_id,
                "query": "DIFY_COMMON_TOKEN_77",
                "retrieval_setting": {"top_k": 5, "score_threshold": 0.0},
                "metadata_condition": {
                    "logical_operator": "and",
                    "conditions": [
                        {"name": ["doc_uid"], "comparison_operator": "not in", "value": [d1, d2, d3]},
                    ],
                },
            },
        )
        assert not_in_resp.status_code == 200
        assert not_in_resp.json()["records"] == []


# ---------------------------------------------------------------------------
# P2-10: Strict first-chunk max_tokens trimming & debug_trace fusion/multihop surfacing
# ---------------------------------------------------------------------------


def test_p2_10_strict_first_chunk_max_tokens_and_debug_trace_metrics(isolated_db: Path) -> None:
    """[P2-10] 验证超长首块严格按 max_tokens 截断并标记 truncated_by_budget=True，以及 debug_trace 透出融合与多跳诊断。"""
    del isolated_db

    # 1. 首块单块超出 3500 token 预算 -> 严格裁剪至 <= 3500 并置位 truncated_by_budget=True
    oversized_text = " ".join(f"token{i}" for i in range(4500))
    oversized_chunk = ChunkRecord(
        chunk_uid="chk-oversized-1",
        tenant_id="t1",
        kb_id="kb1",
        doc_uid="doc-oversized-1",
        doc_version=1,
        build_uid="build-1",
        chunk_index=0,
        node_id="n-1",
        parent_node_id=None,
        doc_title="超长单块规范",
        heading_path="第1章 超长正文",
        chunk_text=oversized_text,
        raw_text=oversized_text,
        page_start=1,
        std_code=None,
        doc_year=2025,
        tag_facets=[],
        prov_boxes=[{"page_no": 1, "bbox": [0, 0, 1000, 1000], "precision": BBoxPrecision.PAGE_ANCHOR.value}],
        token_count=4500,
    )
    packed = validate_and_pack_evidence(
        [RecallHit(chunk=oversized_chunk, score=1.0, channel="bm25", rank=1)],
        top_k=8,
        max_tokens=3500,
        visibility_map=None,
        enforce_current_version=False,
        enforce_source_required=True,
    )
    assert packed.truncated_by_budget is True
    assert packed.total_evidence_tokens <= 3500
    assert len(packed.evidences) == 1
    assert packed.evidences[0]["token_count"] <= 3500
    assert len(packed.evidences[0]["content"].split()) <= 3501  # [ref:c1] + <= 3500 tokens

    # 2. 端到端 API 验证 debug_trace=True 透出 fusion_metrics 与 multihop_terms
    tenant_id = "tenant-p2-10"
    kb_id = "kb-p2-10"
    hdrs = _headers(tenant_id, kb_id, authorized_kb_ids=kb_id)
    app = create_ingest_app(BaseConfig(ENV="test", KB_OFFLINE_STRICT=True))

    with TestClient(app) as client:
        # 发布自定义 release 使 stat_multihop force=True 以便稳定产出 multihop_terms
        force_hop_release = deepcopy(DEFAULT_RELEASE_DEFINITION)
        force_hop_profile = deepcopy(DEFAULT_HYBRID_RETRIEVE_PIPELINE)
        for node in force_hop_profile["nodes"]:
            if node["op"] == "recall.stat_multihop@1.0.0":
                node["with"]["force"] = True
        force_hop_release["retrieve_profiles"]["default"] = force_hop_profile

        pub = client.post(
            f"/v1/admin/kbs/{kb_id}/releases",
            headers=hdrs,
            json={"release_code": "debug-trace-metrics@1", "definition": force_hop_release, "creator": "audit-test"},
        )
        assert pub.status_code == 200, pub.text

        client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "分布式故障诊断手册",
                "mime_type": "text/markdown",
                "content": "# 故障归因\n跨区域访问鉴权失败归因通常涉及 QUORUM_LEASE_EXPIRED 与密钥轮换漂移。",
            },
        )
        client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "租约恢复实施细则",
                "mime_type": "text/markdown",
                "content": "# 租约恢复\n遇到 QUORUM_LEASE_EXPIRED 时应立即触发只读隔离并重新校准时钟。",
            },
        )

        resp = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={
                "query": "为什么跨区域访问鉴权失败归因与密钥轮换漂移有关",
                "profile": "default",
                "top_k": 5,
                "debug_trace": True,
            },
        )
        assert resp.status_code == 200, resp.text
        trace = resp.json()["data"]["trace"]
        assert isinstance(trace["fusion_metrics"], dict)
        assert trace["fusion_metrics"].get("method") in {"dbsf", "rrf"}
        assert isinstance(trace["multihop_terms"], list)
        assert len(trace["multihop_terms"]) >= 1
