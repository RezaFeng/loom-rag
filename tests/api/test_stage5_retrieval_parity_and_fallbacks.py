# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 23:25:00
# @Author  : yangyuexiong
# @File    : test_stage5_retrieval_parity_and_fallbacks.py
"""PR #5 端到端 API 测试：Qdrant 单引擎全意图/多 Profile 检索、精排超时与故障降级、现行版本历史门控及 MCP 对等。"""

import asyncio
import json
from copy import deepcopy
from pathlib import Path

import httpx
from fastapi.testclient import TestClient

from app.core.config import BaseConfig
from app.core.enums import BBoxPrecision
from app.db import session as db_session
from app.integrations.model_gateway import ModelGatewayClient
from app.pipelines.contracts import ChunkRecord
from app.pipelines.templates import DEFAULT_RELEASE_DEFINITION
from tests.fakes import DeterministicEmbeddingGateway, InMemoryHybridVectorStore, deterministic_unit_vector, index_test_chunks
from tests.ingest_support import create_ingest_app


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


def _ingest_parity_corpus(
    client: TestClient,
    fake_vs: InMemoryHybridVectorStore,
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

    # 人为在 fake_vs 与 PG kb_chunk_evidences 中回注残留的 v1 旧构建脏块，验证 O(K) PG 门控与 1 次排除重召回零泄露
    stale_text = "旧版参数表 LEGACY_V1_MARKER99 服务级别参数表 核心检索P99延迟 900ms"

    async def _inject_stale_v1() -> None:
        async with db_session.AsyncSessionLocal() as db:
            await index_test_chunks(
                fake_vs,
                tenant_id=tenant_id,
                kb_id=kb_id,
                generation=1,
                chunks=[
                    ChunkRecord(
                        chunk_uid="stale-v1-ghost-chunk",
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        doc_uid=bg_doc_uid,
                        doc_version=1,
                        build_uid=bg_v1_build,
                        chunk_index=0,
                        node_id="n-stale-v1",
                        parent_node_id=None,
                        doc_title="云平台服务可用性参数规范",
                        heading_path="云平台服务可用性参数规范 > 1.0 旧版参数表",
                        chunk_text=stale_text,
                        raw_text=stale_text,
                        page_start=1,
                        std_code=None,
                        doc_year=None,
                        tag_facets=[],
                        prov_boxes=[{"page_no": 1, "bbox": [0, 0, 1000, 1000], "precision": BBoxPrecision.EXACT_ELEMENT.value}],
                        token_count=25,
                    ),
                ],
                db=db,
            )
            await db.commit()

    asyncio.run(_inject_stale_v1())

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
# 3. Qdrant Single-Engine Parity across 4 Intents & 2 Built-in Profiles
# ---------------------------------------------------------------------------


def test_qdrant_single_track_retrieval_across_intents_and_profiles(isolated_db: Path) -> None:
    """验证 Qdrant 单引擎检索在 4 类意图与 2 套 Profile 下的结果一致性、AMENDS 置顶、CITES 扩展与零泄露隔离。"""
    del isolated_db
    tenant_id = "tenant-parity"
    kb_id = "kb-parity"
    hdrs = _headers(tenant_id, kb_id, authorized_kb_ids=kb_id)

    fake_vs = InMemoryHybridVectorStore()
    app = create_ingest_app(BaseConfig(ENV="test", KB_OFFLINE_STRICT=True), vector_store=fake_vs)

    with TestClient(app) as client:
        ids = _ingest_parity_corpus(client, fake_vs, tenant_id=tenant_id, kb_id=kb_id)
        fake_vs.search_history.clear()

        queries: list[tuple[str, str, str, bool]] = [
            ("StandardHybrid", "ISO/IEC 27001-2025 第4.2条 关键凭证轮换周期", ids["amend_doc_uid"], True),
            ("StandardHybrid", "核心生产系统关键凭证轮换周期 最小权限", ids["amend_doc_uid"], True),
            ("TabularQuery", "SLA 表格 ACTIVE_V2_MARKER88 P99 RPO", ids["bg_doc_uid"], False),
            ("DeepMultiHop", "为什么跨区域访问鉴权失败归因与密钥漂移有关", ids["amend_doc_uid"], True),
        ]

        for profile in ("default", "fast"):
            for expected_intent, query_text, expected_top_doc, expect_amend_pin in queries:
                ret_resp = client.post(
                    "/v1/retrieve",
                    headers=hdrs,
                    json={
                        "query": query_text,
                        "profile": profile,
                        "top_k": 8,
                        "debug_trace": True,
                    },
                )
                assert ret_resp.status_code == 200, f"profile={profile} intent={expected_intent}: {ret_resp.text}"
                ret_data = ret_resp.json()["data"]
                assert ret_data["profile"] == profile
                assert ret_data["intent"] == expected_intent
                assert ret_data["_meta"]["retrieval_backend"] == "qdrant"
                assert ret_data["_meta"]["degraded"] is False

                evidences = ret_data["evidences"]
                citations = ret_data["_meta"]["citations"]
                assert len(evidences) >= 1, f"{profile} {expected_intent} returned empty"
                assert len(citations) == len(evidences)
                if expect_amend_pin:
                    assert evidences[0]["doc_uid"] == expected_top_doc, (
                        f"{profile} {expected_intent}: expected top {expected_top_doc}, got {evidences[0]['doc_uid']}"
                    )
                    assert evidences[0]["is_amendment"] is True
                    assert evidences[0]["amendment_of_doc_uid"] == ids["doc_2025_uid"]
                    assert any(ev["doc_uid"] == ids["doc_2025_uid"] for ev in evidences)
                else:
                    # fast 词法轨直接置顶表格文档；default 混合轨中小语料稠密 kNN 会带回被修订主文档并触发
                    # 修订+宿主双保护置顶，故首条常规（非保护）证据必须为表格文档 v2
                    regular_pairs = [(ev, cit) for ev, cit in zip(evidences, citations, strict=True) if not ev.get("protected")]
                    assert regular_pairs, f"{profile} {expected_intent}: missing regular evidence"
                    top_regular_ev, top_regular_cit = regular_pairs[0]
                    assert top_regular_ev["doc_uid"] == expected_top_doc, (
                        f"{profile} {expected_intent}: expected top regular {expected_top_doc}, got {top_regular_ev['doc_uid']}"
                    )
                    assert top_regular_cit["build_uid"] == ids["bg_v2_build"]
                    assert top_regular_cit["doc_version"] == 2
                    if profile == "fast":
                        assert evidences[0]["doc_uid"] == expected_top_doc

                for ev, cit in zip(evidences, citations, strict=True):
                    assert ev["doc_uid"] != ids["doc_2018_uid"]
                    assert ev["doc_uid"] != ids["other_doc_uid"]
                    assert cit["build_uid"] != ids["bg_v1_build"]
                    assert "LEGACY_V1_MARKER99" not in ev["content"]
                    assert "ABOLISHED_V2018_ONLY" not in ev["content"]
                    assert "OTHER_TENANT_SECRET77" not in ev["content"]

                # 验证 default Profile 包含 CITES 引用目标文档（词面无重叠）
                if query_text.startswith("ISO/IEC 27001-2025") and profile == "default":
                    assert any(ev["doc_uid"] == ids["cites_doc_uid"] for ev in ret_data["evidences"])

        # 进一步在稀疏回退路径（零稠密直出）验证 graph.hierarchy_ref_walk 显式沿 CITES 边召回并标记 is_ref_walk=True
        orig_mg = app.state.model_gateway
        app.state.model_gateway = None
        try:
            ref_walk_resp = client.post(
                "/v1/retrieve",
                headers=hdrs,
                json={
                    "query": "ISO/IEC 27001-2025 第4.2条 关键凭证轮换周期",
                    "profile": "default",
                    "top_k": 8,
                },
            )
            assert ref_walk_resp.status_code == 200, ref_walk_resp.text
            assert any(ev["doc_uid"] == ids["cites_doc_uid"] and ev["is_ref_walk"] is True for ev in ref_walk_resp.json()["data"]["evidences"])
        finally:
            app.state.model_gateway = orig_mg

        # 直接检索旧构建、已废止与跨租户专有词条：无子词重叠的隔离金丝雀词法快轨严格 0 命中，混合轨与词法轨均严格零脏数据泄露
        for forbidden_query in ("LEGACY_V1_MARKER99", "ABOLISHED_V2018_ONLY", "OTHER_TENANT_SECRET77"):
            for prof in ("fast", "default"):
                res_prof = client.post("/v1/retrieve", headers=hdrs, json={"query": forbidden_query, "profile": prof})
                assert res_prof.status_code == 200
                p_data = res_prof.json()["data"]
                if prof == "fast" and forbidden_query == "OTHER_TENANT_SECRET77":
                    assert p_data["evidences"] == []
                for ev, cit in zip(p_data["evidences"], p_data["_meta"]["citations"], strict=True):
                    assert ev["doc_uid"] not in {ids["doc_2018_uid"], ids["other_doc_uid"]}
                    assert cit["build_uid"] != ids["bg_v1_build"]
                    assert forbidden_query not in ev["content"]

        # 验证 Qdrant 批查已记录（无全库正选 build_uid 白名单下推）
        assert fake_vs.search_history


# ---------------------------------------------------------------------------
# 4. Timeout (Slow Reranker) & Qdrant / Embedding Fallback vs Strict 503
# ---------------------------------------------------------------------------


def test_slow_reranker_timeout_and_qdrant_fallback_modes(isolated_db: Path) -> None:
    """验证慢精排超时回退、Qdrant 不可用 503、allow_lexical_fallback=True 稀疏降级及 allow_lexical_fallback=False 严格 503。"""
    del isolated_db
    tenant_id = "tenant-fallback"
    kb_id = "kb-fallback"
    hdrs = _headers(tenant_id, kb_id, authorized_kb_ids=kb_id)

    fake_vs = InMemoryHybridVectorStore()
    app = create_ingest_app(BaseConfig(ENV="test", KB_OFFLINE_STRICT=True), vector_store=fake_vs)

    class _SlowRerankerTransport(httpx.AsyncBaseTransport):
        """模拟 /v1/embeddings 正常返回但 /v1/rerank 超过配置超时预算的远端网关。"""

        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            if request.url.path.endswith("/embeddings"):
                payload = json.loads(request.content.decode("utf-8"))
                raw_in = payload.get("input", [])
                texts = [str(raw_in)] if isinstance(raw_in, str) else [str(x) for x in raw_in]
                data = [{"object": "embedding", "index": idx, "embedding": deterministic_unit_vector(txt, dim=1024)} for idx, txt in enumerate(texts)]
                return httpx.Response(200, json={"object": "list", "data": data})
            await asyncio.sleep(0.55)
            return httpx.Response(200, json={"results": []})

    class _FailingEmbeddingTransport(httpx.AsyncBaseTransport):
        """模拟 /v1/embeddings 不可用（503）的远端网关。"""

        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            del request
            return httpx.Response(503, json={"error": "embedding_unavailable"})

    with TestClient(app) as client:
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

        # 1. 慢 Cross-Encoder 超过配置的 rerank_timeout_ms -> 节点 reranked 触发 on_unavailable: {use: amended}
        app.state.model_gateway = ModelGatewayClient(
            base_url="http://slow-rerank.internal",
            rerank_timeout_ms=200,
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
        assert stages["reranked"]["detail"]["reason"] == "remote_timeout"
        assert any("reranked" in r and "remote_timeout" in r for r in slow_data["_meta"]["degradation_reasons"])

        # 2. Qdrant 整体故障（vector_store.healthy = False）-> 单轨 fail-closed 返回 503 (50310)
        app.state.model_gateway = DeterministicEmbeddingGateway()
        fake_vs.healthy = False
        vs_down_resp = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={
                "query": "主从哨兵 自动故障切换",
                "profile": "default",
                "debug_trace": True,
            },
        )
        assert vs_down_resp.status_code == 503, vs_down_resp.text
        assert vs_down_resp.json()["code"] == 50310
        fake_vs.healthy = True

        # 3. Embedding 不可用 + allow_lexical_fallback=True（默认）-> 稀疏词法兜底成功返回 200 且 degraded=True
        app.state.model_gateway = ModelGatewayClient(
            base_url="http://embed-down.internal",
            transport=_FailingEmbeddingTransport(),
        )
        sparse_fallback_resp = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={
                "query": "主从哨兵 自动故障切换",
                "profile": "default",
                "debug_trace": True,
            },
        )
        assert sparse_fallback_resp.status_code == 200, sparse_fallback_resp.text
        sparse_data = sparse_fallback_resp.json()["data"]
        assert len(sparse_data["evidences"]) >= 1
        assert sparse_data["evidences"][0]["doc_uid"] == doc_uid
        assert sparse_data["_meta"]["degraded"] is True

        # 4. Embedding 不可用 + allow_lexical_fallback=False -> 严格 fail-closed 返回 503 (50310)
        # 在独立空知识库上先发布严格方案（allow_lexical_fallback=False）并入库文档，再注入 Embedding 故障验证 fail-closed
        app.state.model_gateway = DeterministicEmbeddingGateway()
        strict_kb_id = "kb-strict-fallback"
        strict_hdrs = _headers(tenant_id, strict_kb_id, authorized_kb_ids=strict_kb_id)
        strict_release = deepcopy(DEFAULT_RELEASE_DEFINITION)
        strict_release["index_contract"]["allow_lexical_fallback"] = False
        pub_strict = client.post(
            f"/v1/admin/kbs/{strict_kb_id}/releases",
            headers=strict_hdrs,
            json={
                "release_code": "strict-no-lexical-fallback@1",
                "definition": strict_release,
                "creator": "stage5-test",
            },
        )
        assert pub_strict.status_code == 200, pub_strict.text

        strict_doc_resp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=strict_hdrs,
            json={
                "title": "严格语义模式规范",
                "client_doc_id": "doc-strict-sem",
                "mime_type": "text/markdown",
                "content": "# 缓存容灾\n核心缓存集群必须启用主从哨兵自动故障切换与热点限流保护。",
            },
        )
        assert strict_doc_resp.status_code == 200, strict_doc_resp.text

        app.state.model_gateway = ModelGatewayClient(
            base_url="http://embed-down.internal",
            transport=_FailingEmbeddingTransport(),
        )
        strict_fail_resp = client.post(
            "/v1/retrieve",
            headers=strict_hdrs,
            json={
                "query": "主从哨兵 自动故障切换",
                "profile": "default",
            },
        )
        assert strict_fail_resp.status_code == 503, strict_fail_resp.text
        assert strict_fail_resp.json()["code"] == 50310
        app.state.model_gateway = DeterministicEmbeddingGateway()


# ---------------------------------------------------------------------------
# 5. Current-Version Enforcement, SUPERSEDED_CASCADE, Historical Mode & Safety Net
# ---------------------------------------------------------------------------


def test_current_version_superseded_cascade_historical_and_custom_safety_net(isolated_db: Path) -> None:
    """验证 ABOLISHED/SUPERSEDED_CASCADE 默认清零、40302 鉴权、授权历史引用及无门控自定义图安全兜底网。"""
    del isolated_db
    tenant_id = "tenant-hist"
    kb_id = "kb-hist"
    hdrs = _headers(tenant_id, kb_id, authorized_kb_ids=kb_id)

    fake_vs = InMemoryHybridVectorStore()
    app = create_ingest_app(BaseConfig(ENV="test", KB_OFFLINE_STRICT=True), vector_store=fake_vs)

    with TestClient(app) as client:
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

        # 3. 默认检索：ABOLISHED 与 SUPERSEDED_CASCADE 在词法快轨与混合轨均严格零泄露
        for hidden_marker in ("CLOUD_V2025_ONLY", "CASCADE_AMEND_ONLY"):
            for prof in ("fast", "default"):
                res_prof = client.post("/v1/retrieve", headers=hdrs, json={"query": hidden_marker, "profile": prof})
                assert res_prof.status_code == 200
                for ev in res_prof.json()["data"]["evidences"]:
                    assert ev["doc_uid"] not in {uid_2025, uid_amend}
                    assert hidden_marker not in ev["content"]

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
            json={"query": "CLOUD_V2025_ONLY", "profile": "fast", "include_abolished": True},
        )
        assert hist_ok.status_code == 200
        hist_data = hist_ok.json()["data"]
        assert len(hist_data["evidences"]) >= 1
        assert all(ev["doc_uid"] != uid_amend for ev in hist_data["evidences"])
        assert hist_data["evidences"][0]["doc_uid"] == uid_2025
        assert hist_data["evidences"][0]["lifecycle_status"] == "ABOLISHED"
        assert hist_data["_meta"]["citations"][0]["doc_uid"] == uid_2025
        assert hist_data["_meta"]["citations"][0]["lifecycle_status"] == "ABOLISHED"

        cascade_hist = client.post(
            "/v1/retrieve",
            headers=hist_hdrs,
            json={"query": "CASCADE_AMEND_ONLY", "profile": "fast", "include_abolished": True},
        )
        assert cascade_hist.status_code == 200
        for ev in cascade_hist.json()["data"]["evidences"]:
            assert ev["doc_uid"] != uid_amend
            assert "CASCADE_AMEND_ONLY" not in ev["content"]

        cascade_hist_hybrid = client.post(
            "/v1/retrieve",
            headers=hist_hdrs,
            json={"query": "CASCADE_AMEND_ONLY", "profile": "default", "include_abolished": True},
        )
        assert cascade_hist_hybrid.status_code == 200
        assert all(ev["doc_uid"] != uid_amend for ev in cascade_hist_hybrid.json()["data"]["evidences"])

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
        for ev in safe_data["evidences"]:
            assert ev["doc_uid"] not in {uid_2025, uid_amend}
            assert "CLOUD_V2025_ONLY" not in ev["content"]
        assert any(st["node_id"] == "pg_visibility_gate" and st["detail"].get("safety_net") is True for st in safe_data["trace"]["stages"])


# ---------------------------------------------------------------------------
# 6. MCP Parity Over Qdrant Single-Engine Backend
# ---------------------------------------------------------------------------


def test_mcp_kb_search_parity_with_retrieve_over_qdrant(isolated_db: Path) -> None:
    """验证 MCP kb_search 在 Qdrant 单引擎下与 /v1/retrieve 完全对等（含 AMENDS、15 项引用元数据与跨库 403/40301）。"""
    del isolated_db
    tenant_id = "tenant-mcp-parity"
    kb_id = "kb-mcp-parity"
    hdrs = _headers(tenant_id, kb_id, authorized_kb_ids=kb_id)

    fake_vs = InMemoryHybridVectorStore()
    app = create_ingest_app(BaseConfig(ENV="test", KB_OFFLINE_STRICT=True), vector_store=fake_vs)

    expected_metadata_keys = {
        "doc_uid",
        "doc_version",
        "build_uid",
        "chunk_uid",
        "node_id",
        "page_start",
        "preview_url",
        "doc_title",
        "heading_path",
        "std_code",
        "doc_year",
        "lifecycle_status",
        "is_amendment",
        "amendment_of_doc_uid",
        "prov_boxes",
        "ref_id",
        "anchor",
    }

    with TestClient(app) as client:
        ids = _ingest_parity_corpus(client, fake_vs, tenant_id=tenant_id, kb_id=kb_id)

        query_text = "ISO/IEC 27001-2025 第4.2条 关键凭证轮换周期"
        ret_resp = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={"query": query_text, "profile": "default", "top_k": 5},
        )
        assert ret_resp.status_code == 200, ret_resp.text
        ret_data = ret_resp.json()["data"]

        mcp_resp = client.post(
            "/mcp",
            headers=hdrs,
            json={
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {
                    "name": "kb_search",
                    "arguments": {"query": query_text, "kb_ids": [kb_id], "top_k": 5},
                },
            },
        )
        assert mcp_resp.status_code == 200, mcp_resp.text
        mcp_sc = mcp_resp.json()["result"]["structuredContent"]
        hits = mcp_sc["hits"]
        mcp_citations = mcp_sc["citations"]

        # 与 /v1/retrieve 逐条严格对等
        assert len(hits) == len(ret_data["evidences"])
        assert len(mcp_citations) == len(ret_data["_meta"]["citations"])
        assert hits[0]["doc_uid"] == ids["amend_doc_uid"]
        assert hits[0]["is_amendment"] is True
        assert hits[0]["amendment_of_doc_uid"] == ids["doc_2025_uid"]

        for hit, mcp_cit, ev, cit in zip(hits, mcp_citations, ret_data["evidences"], ret_data["_meta"]["citations"], strict=True):
            assert expected_metadata_keys.issubset(mcp_cit.keys())
            assert "is_ref_walk" in ev
            assert hit["content"] == ev["content"]
            assert mcp_cit["doc_uid"] == cit["doc_uid"]
            assert mcp_cit["doc_version"] == cit["doc_version"]
            assert mcp_cit["build_uid"] == cit["build_uid"]
            assert mcp_cit["chunk_uid"] == cit["chunk_uid"]
            assert mcp_cit["node_id"] == cit["node_id"]
            assert mcp_cit["page_start"] == cit["page_start"]
            assert mcp_cit["lifecycle_status"] == cit["lifecycle_status"] == "ACTIVE"
            assert mcp_cit["ref_id"] == cit["ref_id"]
            assert mcp_cit["prov_boxes"] == cit["prov_boxes"]
            assert mcp_cit["doc_uid"] not in {ids["doc_2018_uid"], ids["other_doc_uid"]}
            assert mcp_cit["build_uid"] != ids["bg_v1_build"]

        # 未授权知识库访问：REST 返回 403 / 40301，MCP kb_search 明确拒绝
        unauth_rest = client.post(
            "/v1/retrieve",
            headers=_headers(tenant_id, kb_id, authorized_kb_ids="kb-other"),
            json={"query": query_text, "top_k": 5},
        )
        assert unauth_rest.status_code == 403
        assert unauth_rest.json()["code"] == 40301

        unauth_mcp = client.post(
            "/mcp",
            headers=_headers(tenant_id, "kb-other", authorized_kb_ids="kb-other"),
            json={
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {
                    "name": "kb_search",
                    "arguments": {"query": query_text, "kb_ids": [kb_id], "top_k": 5},
                },
            },
        )
        assert unauth_mcp.status_code == 200
        unauth_mcp_body = unauth_mcp.json()
        assert unauth_mcp_body.get("error") is not None or unauth_mcp_body.get("result", {}).get("isError") is True
