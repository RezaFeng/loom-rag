# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 23:20:00
# @Author  : yangyuexiong
# @File    : test_stage5_retrieval_operators.py
"""PR #5 单元测试：16 个检索算子注册元数据、编译器静态校验、YAML 摘要一致及逐算子隔离执行。"""

import asyncio
from pathlib import Path
from typing import Any

import httpx
import pytest
import yaml
from fastapi.testclient import TestClient

from app.components.builtin import ensure_builtin_operators_registered
from app.components.retrieval import RETRIEVAL_OPERATOR_SPECS, build_retrieve_handlers
from app.core.config import BaseConfig
from app.core.custom_exception import CustomException
from app.core.enums import BBoxPrecision, DocumentLifecycleStatus
from app.integrations.model_gateway import ModelGatewayClient
from app.integrations.opensearch import OpenSearchGateway
from app.main import create_app
from app.pipelines.compiler import compile_pipeline
from app.pipelines.contracts import (
    ChunkRecord,
    DocVisibilitySnapshot,
    EvidenceSet,
    QueryPlan,
    RecallHit,
)
from app.pipelines.executor import execute_pipeline
from app.pipelines.templates import (
    DEFAULT_HYBRID_RETRIEVE_PIPELINE,
    DEFAULT_LEXICAL_RETRIEVE_PIPELINE,
    DEFAULT_OPENSEARCH_RETRIEVE_PIPELINE,
    DEFAULT_RELEASE_DEFINITION,
    RETRIEVE_PIPELINE_TEMPLATES,
)
from app.profiles.policies import (
    POLICY_AMENDS_CO_RECALL,
    POLICY_CURRENT_VERSION,
    POLICY_SOURCE_REQUIRED,
)
from app.retrieval.index_backend import HybridChunkIndexStore, compute_sparse_vector

_PIPELINES_DIR = Path(__file__).resolve().parents[2] / "pipelines"

_EXPECTED_RETRIEVAL_OP_IDS: tuple[str, ...] = (
    "query.analyze@1.0.0",
    "query.route@1.0.0",
    "recall.bm25@1.0.0",
    "recall.dense@1.0.0",
    "recall.opensearch@1.0.0",
    "recall.anchor@1.0.0",
    "gate.pg_visibility@1.0.0",
    "fusion.rrf@1.0.0",
    "fusion.dbsf@1.0.0",
    "policy.amends_co_recall@1.0.0",
    "graph.hierarchy_ref_walk@1.0.0",
    "recall.stat_multihop@1.0.0",
    "rank.cross_encoder@1.0.0",
    "rank.dpp@1.0.0",
    "rank.mmr@1.0.0",
    "evidence.pack@1.0.0",
)


def _make_chunk(
    chunk_uid: str,
    *,
    tenant_id: str = "t-unit",
    kb_id: str = "kb-unit",
    doc_uid: str = "doc-1",
    doc_version: int = 1,
    build_uid: str = "build-1",
    chunk_index: int = 0,
    node_id: str = "n-1",
    parent_node_id: str | None = None,
    doc_title: str = "企业信息安全标准手册",
    heading_path: str = "第4章 访问控制 > 第4.2条",
    chunk_text: str = "第4.2条 所有生产服务必须启用多因素认证并记录审计日志。",
    page_start: int = 1,
    std_code: str | None = "ISO/IEC_27001",
    doc_year: int | None = 2025,
    tag_facets: list[str] | None = None,
    prov_boxes: list[dict[str, Any]] | None = None,
    token_count: int = 40,
) -> ChunkRecord:
    """构造用于单元测试的标准化 ChunkRecord 实例。"""
    boxes = (
        prov_boxes
        if prov_boxes is not None
        else [
            {
                "page_no": max(page_start, 1),
                "bbox": [10, 20, 900, 120],
                "precision": BBoxPrecision.EXACT_ELEMENT.value,
            },
        ]
    )
    return ChunkRecord(
        chunk_uid=chunk_uid,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=doc_uid,
        doc_version=doc_version,
        build_uid=build_uid,
        chunk_index=chunk_index,
        node_id=node_id,
        parent_node_id=parent_node_id,
        doc_title=doc_title,
        heading_path=heading_path,
        chunk_text=chunk_text,
        raw_text=chunk_text,
        page_start=page_start,
        std_code=std_code,
        doc_year=doc_year,
        tag_facets=list(tag_facets or ["org_domain:信息安全"]),
        prov_boxes=boxes,
        token_count=token_count,
        token_vector=compute_sparse_vector(f"{doc_title} {heading_path} {chunk_text}"),
    )


def _make_hit(
    chunk: ChunkRecord,
    *,
    score: float = 0.8,
    channel: str = "bm25",
    rank: int = 1,
    protected: bool = False,
    is_amendment: bool = False,
    amendment_of_doc_uid: str | None = None,
    is_ref_walk: bool = False,
) -> RecallHit:
    """构造带通道评分与标记的 RecallHit 测试对象。"""
    return RecallHit(
        chunk=chunk,
        score=score,
        channel=channel,
        rank=rank,
        protected=protected,
        is_amendment=is_amendment,
        amendment_of_doc_uid=amendment_of_doc_uid,
        is_ref_walk=is_ref_walk,
        channel_scores={channel: score},
    )


def _make_snapshot(
    doc_uid: str,
    *,
    active_version: int = 1,
    active_build_uid: str | None = "build-1",
    lifecycle_status: str = DocumentLifecycleStatus.ACTIVE.value,
    std_series_key: str | None = "ISO/IEC_27001",
    std_year: int | None = 2025,
) -> DocVisibilitySnapshot:
    """构造文档可见性快照对象。"""
    return DocVisibilitySnapshot(
        doc_uid=doc_uid,
        active_version=active_version,
        active_build_uid=active_build_uid,
        lifecycle_status=lifecycle_status,
        std_series_key=std_series_key,
        std_year=std_year,
    )


class _StubOpenSearchClient:
    """支持预设命中结果与模拟故障注入的轻量级异步 OpenSearch 客户端。"""

    def __init__(
        self,
        *,
        sources: list[dict[str, Any]] | None = None,
        fail_with: Exception | None = None,
    ) -> None:
        self.sources = list(sources or [])
        self.fail_with = fail_with
        self.recorded_bodies: list[dict[str, Any]] = []

    async def ping(self) -> bool:
        """模拟集群连通性探测。"""
        return True

    async def close(self) -> None:
        """模拟连接关闭。"""
        return None

    async def search(self, *, index: str, body: dict[str, Any]) -> dict[str, Any]:
        """记录 DSL 请求体并返回模拟命中或抛出预设异常。"""
        del index
        self.recorded_bodies.append(body)
        if self.fail_with is not None:
            raise self.fail_with
        hits = [
            {
                "_index": "kb_chunks_t-unit_kb-unit",
                "_id": src["chunk_uid"],
                "_score": float(src.get("_mock_score", 2.0 - idx * 0.1)),
                "_source": src,
            }
            for idx, src in enumerate(self.sources)
        ]
        return {"hits": {"total": {"value": len(hits)}, "hits": hits}}


# ---------------------------------------------------------------------------
# 1. Registry Metadata, Compiler Validation (40031/40032) & YAML Digest Parity
# ---------------------------------------------------------------------------


def test_admin_operators_endpoint_exposes_all_16_retrieval_operators(isolated_db: Path) -> None:
    """验证 GET /v1/admin/operators?kind=retrieve 完整返回 16 个检索算子及契约、预算与失败语义。"""
    del isolated_db
    assert len(RETRIEVAL_OPERATOR_SPECS) == 16
    assert {spec.op_id for spec in RETRIEVAL_OPERATOR_SPECS} == set(_EXPECTED_RETRIEVAL_OP_IDS)

    app = create_app(BaseConfig(ENV="test"))
    with TestClient(app) as client:
        resp = client.get("/v1/admin/operators?kind=retrieve")
        assert resp.status_code == 200
        payload = resp.json()["data"]

    assert len(payload) >= 16
    by_id = {item["op_id"]: item for item in payload}
    assert set(_EXPECTED_RETRIEVAL_OP_IDS).issubset(set(by_id.keys()))

    for op_id in _EXPECTED_RETRIEVAL_OP_IDS:
        meta = by_id[op_id]
        assert meta["kind"] == "retrieve"
        assert meta["is_write_op"] is False
        assert isinstance(meta["allowed_params"], list)
        assert isinstance(meta["param_schema"], dict)
        assert isinstance(meta["failure_semantics"], str)
        assert meta["failure_semantics"]
        assert isinstance(meta["resource_budget"], dict)
        assert meta["resource_budget"]["default_timeout_ms"] is not None
        assert meta["resource_budget"]["max_timeout_ms"] is not None

    assert by_id["gate.pg_visibility@1.0.0"]["failure_semantics"] == "fail_closed"
    assert by_id["rank.cross_encoder@1.0.0"]["input_types"] == ["query_plan/v1", "ranked_list/v1"]
    for rank_op in ("rank.cross_encoder@1.0.0", "rank.dpp@1.0.0", "rank.mmr@1.0.0"):
        assert by_id[rank_op]["resource_budget"]["default_timeout_ms"] == 450
        assert by_id[rank_op]["resource_budget"]["max_timeout_ms"] == 5000


def test_compiler_validation_40031_40032_and_yaml_digest_parity() -> None:
    """验证编译器精确拦截参数越界/未知参数（40031）与超时超预算（40032），并校验三套 YAML 摘要一致。"""
    registry = ensure_builtin_operators_registered()

    # 1. YAML 与 Python 模板编译摘要严格一致
    template_pairs = (
        ("enterprise-hybrid.yaml", DEFAULT_HYBRID_RETRIEVE_PIPELINE, 13),
        ("lexical-fast.yaml", DEFAULT_LEXICAL_RETRIEVE_PIPELINE, 8),
        ("opensearch-hybrid.yaml", DEFAULT_OPENSEARCH_RETRIEVE_PIPELINE, 10),
    )
    for filename, py_template, expected_nodes in template_pairs:
        yaml_text = (_PIPELINES_DIR / filename).read_text(encoding="utf-8")
        compiled_yaml = compile_pipeline(yaml_text, registry=registry)
        compiled_py = compile_pipeline(py_template, registry=registry)
        assert compiled_yaml.compiled_digest == compiled_py.compiled_digest
        assert len(compiled_yaml.nodes) == expected_nodes
        assert compiled_yaml.kind == "retrieve"
        assert compiled_yaml.output_node_id == "evidence"

    assert {
        "enterprise-hybrid",
        "lexical-fast",
        "opensearch-hybrid",
    }.issubset(RETRIEVE_PIPELINE_TEMPLATES.keys())

    release_yaml = yaml.safe_load((_PIPELINES_DIR / "default-release.yaml").read_text(encoding="utf-8"))
    assert set(release_yaml["retrieve_profiles"].keys()) == {"default", "fast", "opensearch"}
    assert set(DEFAULT_RELEASE_DEFINITION["retrieve_profiles"].keys()) == {"default", "fast", "opensearch"}

    # 2. 40031: 未允许参数
    bad_unknown_param: dict[str, Any] = {
        "kind": "retrieve",
        "name": "bad-unknown-param",
        "version": 1,
        "input": "query/v1",
        "nodes": [
            {"id": "plan", "op": "query.analyze@1.0.0", "from": "input"},
            {"id": "bm25", "op": "recall.bm25@1.0.0", "from": "plan", "with": {"unsupported_flag": True}},
        ],
        "output": "bm25",
    }
    with pytest.raises(CustomException) as exc_unknown:
        compile_pipeline(bad_unknown_param, registry=registry)
    assert exc_unknown.value.status_code == 400
    assert exc_unknown.value.custom_code == 40031

    # 3. 40031: 枚举值非法与范围越界
    bad_enum_and_range: list[dict[str, Any]] = [
        {
            "kind": "retrieve",
            "name": "bad-enum",
            "version": 1,
            "input": "query/v1",
            "nodes": [
                {"id": "plan", "op": "query.analyze@1.0.0", "from": "input"},
                {"id": "routed", "op": "query.route@1.0.0", "from": "plan", "with": {"override_intent": "NotAnIntent"}},
            ],
            "output": "routed",
        },
        {
            "kind": "retrieve",
            "name": "bad-max-hops",
            "version": 1,
            "input": "query/v1",
            "nodes": [
                {"id": "plan", "op": "query.analyze@1.0.0", "from": "input"},
                {"id": "bm25", "op": "recall.bm25@1.0.0", "from": "plan"},
                {"id": "walk", "op": "graph.hierarchy_ref_walk@1.0.0", "from": "bm25", "with": {"max_hops": 3}},
            ],
            "output": "walk",
        },
        {
            "kind": "retrieve",
            "name": "bad-max-tokens",
            "version": 1,
            "input": "query/v1",
            "nodes": [
                {"id": "plan", "op": "query.analyze@1.0.0", "from": "input"},
                {"id": "bm25", "op": "recall.bm25@1.0.0", "from": "plan"},
                {"id": "pack", "op": "evidence.pack@1.0.0", "from": "bm25", "with": {"max_tokens": 32}},
            ],
            "output": "pack",
        },
    ]
    for bad_def in bad_enum_and_range:
        with pytest.raises(CustomException) as exc_param:
            compile_pipeline(bad_def, registry=registry)
        assert exc_param.value.status_code == 400
        assert exc_param.value.custom_code == 40031

    # 4. 40032: timeout_ms 超过算子 max_timeout_ms 预算
    bad_timeout: dict[str, Any] = {
        "kind": "retrieve",
        "name": "bad-timeout-budget",
        "version": 1,
        "input": "query/v1",
        "nodes": [
            {"id": "plan", "op": "query.analyze@1.0.0", "from": "input"},
            {"id": "bm25", "op": "recall.bm25@1.0.0", "from": "plan"},
            {
                "id": "reranked",
                "op": "rank.cross_encoder@1.0.0",
                "from": ["plan", "bm25"],
                "timeout_ms": 9_000,
            },
        ],
        "output": "reranked",
    }
    with pytest.raises(CustomException) as exc_timeout:
        compile_pipeline(bad_timeout, registry=registry)
    assert exc_timeout.value.status_code == 400
    assert exc_timeout.value.custom_code == 40032


# ---------------------------------------------------------------------------
# 2. Isolated Handler Tests for All 16 Retrieval Operators
# ---------------------------------------------------------------------------


def test_query_analyze_and_query_route_operators() -> None:
    """验证 query.analyze@1.0.0 与 query.route@1.0.0 的文号/条款/同义词解析、四级路由及显式覆写。"""
    handlers = build_retrieve_handlers(HybridChunkIndexStore())
    analyze = handlers["query.analyze@1.0.0"]
    route = handlers["query.route@1.0.0"]

    ctx: dict[str, Any] = {
        "synonyms": {"认证": ["双因素鉴权"]},
        "legacy_subtokens": {"审计日志": ("审计", "日志")},
        "allowed_build_uids": ("build-active-1",),
    }
    plan = analyze("ISO/IEC 27001-2025 第4.2条 认证与审计日志要求", {}, ctx)
    assert isinstance(plan, QueryPlan)
    assert plan.std_code == "ISO/IEC_27001"
    assert plan.clause_no == "4.2"
    assert plan.year == 2025
    assert "双因素鉴权" in plan.expanded_terms
    assert ("审计", "日志") in plan.legacy_phrase_pairs
    assert plan.allowed_build_uids == ("build-active-1",)
    assert ctx["_query_plan"] is plan

    routed_exact = route(plan, {}, ctx)
    assert routed_exact.intent == "ExactAnchor"

    routed_override = route(plan, {"override_intent": "DeepMultiHop"}, ctx)
    assert routed_override.intent == "DeepMultiHop"

    tab_plan = route(analyze("请提供SLA服务级别参数表与对照表汇总", {}, {}), {}, {})
    assert tab_plan.intent == "TabularQuery"

    mh_plan = route(analyze("为什么跨区域容灾切换会导致读写延迟差异", {}, {}), {}, {})
    assert mh_plan.intent == "DeepMultiHop"

    std_plan = route(analyze("企业云平台数据加密存储规范", {}, {}), {}, {})
    assert std_plan.intent == "StandardHybrid"


def test_recall_bm25_dense_opensearch_and_anchor_handlers() -> None:
    """验证 recall.bm25、recall.dense、recall.opensearch 与 recall.anchor 的构建下推与故障回退。"""
    store = HybridChunkIndexStore()
    c_active_title = _make_chunk(
        "chk-title",
        doc_uid="doc-a",
        build_uid="build-v2",
        doc_title="数据容灾切换演练规范",
        heading_path="第1章 总则",
        chunk_text="本规范适用于核心业务系统演练。",
        std_code="CORP_101",
        doc_year=2025,
    )
    c_active_body = _make_chunk(
        "chk-body",
        doc_uid="doc-b",
        build_uid="build-v2",
        doc_title="日常办公制度",
        heading_path="第4.2条 补充说明",
        chunk_text="ISO/IEC 27001 第4.2条 涉及数据容灾切换演练与硬件令牌校验。",
        std_code="ISO/IEC_27001",
        doc_year=2025,
    )
    c_stale_v1 = _make_chunk(
        "chk-stale",
        doc_uid="doc-a",
        build_uid="build-v1-stale",
        doc_title="数据容灾切换演练规范 旧版",
        heading_path="第1章 旧版",
        chunk_text="旧版数据容灾切换演练 STALE_ONLY_99。",
        std_code="CORP_101",
        doc_year=2020,
    )
    store.upsert_build("t-unit", "kb-unit", "doc-a", "build-v2", [c_active_title])
    store.upsert_build("t-unit", "kb-unit", "doc-b", "build-v2", [c_active_body])
    store.upsert_build("t-unit", "kb-unit", "doc-a", "build-v1-stale", [c_stale_v1])

    # 1. 本地 BM25 / Dense / Anchor + allowed_build_uids 下推
    local_handlers = build_retrieve_handlers(store)
    ctx_base: dict[str, Any] = {
        "tenant_id": "t-unit",
        "kb_id": "kb-unit",
        "allowed_build_uids": ("build-v2",),
    }

    plan_lex = local_handlers["query.analyze@1.0.0"]("数据容灾切换演练", {}, ctx_base)
    bm25_hits = asyncio.run(local_handlers["recall.bm25@1.0.0"](plan_lex, {"limit": 10}, ctx_base))
    assert len(bm25_hits) == 2
    assert bm25_hits[0].chunk.chunk_uid == "chk-title"  # doc_title^3.0 权重高于正文
    assert all(h.chunk.build_uid == "build-v2" for h in bm25_hits)

    # 空 allowed_build_uids 白名单必须返回空列表
    ctx_empty_builds = {**ctx_base, "allowed_build_uids": ()}
    assert asyncio.run(local_handlers["recall.bm25@1.0.0"](plan_lex, {"limit": 10}, ctx_empty_builds)) == []
    assert asyncio.run(local_handlers["recall.dense@1.0.0"](plan_lex, {"limit": 10}, ctx_empty_builds)) == []

    dense_hits = asyncio.run(local_handlers["recall.dense@1.0.0"](plan_lex, {"limit": 10}, ctx_base))
    assert dense_hits
    assert all(h.chunk.build_uid == "build-v2" for h in dense_hits)

    plan_anchor = local_handlers["query.analyze@1.0.0"]("ISO/IEC 27001-2025 第4.2条", {}, ctx_base)
    anchor_hits = asyncio.run(local_handlers["recall.anchor@1.0.0"](plan_anchor, {"limit": 10}, ctx_base))
    assert len(anchor_hits) == 1
    assert anchor_hits[0].chunk.chunk_uid == "chk-body"
    assert anchor_hits[0].protected is True

    # recall.opensearch 无网关且 fallback_to_local=False 时抛 50312
    with pytest.raises(CustomException) as exc_no_os:
        asyncio.run(local_handlers["recall.opensearch@1.0.0"](plan_anchor, {"limit": 10, "fallback_to_local": False}, ctx_base))
    assert exc_no_os.value.status_code == 503
    assert exc_no_os.value.custom_code == 50312

    # 2. OpenSearch 正常路径（验证 build_uid terms 下推与 protected 锚点）
    stub_os_ok = _StubOpenSearchClient(
        sources=[
            {
                "chunk_uid": "chk-body",
                "tenant_id": "t-unit",
                "kb_id": "kb-unit",
                "doc_uid": "doc-b",
                "doc_version": 1,
                "build_uid": "build-v2",
                "chunk_index": 0,
                "node_id": "n-1",
                "doc_title": "日常办公制度",
                "heading_path": "第4.2条 补充说明",
                "chunk_text": "ISO/IEC 27001 第4.2条 涉及数据容灾切换演练与硬件令牌校验。",
                "page_start": 1,
                "std_code": "ISO/IEC_27001",
                "doc_year": 2025,
                "tag_facets": ["org_domain:信息安全"],
                "prov_boxes": [],
                "token_count": 30,
                "_mock_score": 2.4,
            },
            {
                "chunk_uid": "chk-stale",
                "tenant_id": "t-unit",
                "kb_id": "kb-unit",
                "doc_uid": "doc-a",
                "doc_version": 1,
                "build_uid": "build-v1-stale",
                "chunk_index": 0,
                "node_id": "n-0",
                "doc_title": "旧版",
                "heading_path": "旧版",
                "chunk_text": "ISO/IEC 27001 第4.2条 旧版脏块",
                "page_start": 1,
                "std_code": "ISO/IEC_27001",
                "doc_year": 2020,
                "tag_facets": [],
                "prov_boxes": [],
                "token_count": 20,
                "_mock_score": 5.0,
            },
        ],
    )
    os_handlers = build_retrieve_handlers(store, opensearch_gateway=OpenSearchGateway(client=stub_os_ok))
    os_ctx: dict[str, Any] = {
        "tenant_id": "t-unit",
        "kb_id": "kb-unit",
        "allowed_build_uids": ("build-v2",),
    }
    os_hits = asyncio.run(os_handlers["recall.opensearch@1.0.0"](plan_anchor, {"limit": 10}, os_ctx))
    assert len(os_hits) == 1
    assert os_hits[0].chunk.chunk_uid == "chk-body"
    assert os_hits[0].protected is True
    assert os_ctx["_retrieval_backend"] == "opensearch"
    filters_sent = stub_os_ok.recorded_bodies[0]["query"]["bool"]["filter"]
    assert {"terms": {"build_uid": ["build-v2"]}} in filters_sent

    # 3. OpenSearch 故障时 fallback_to_local=True 触发单次回填与降级记录；False 时向上抛异常
    hydrated_calls = 0

    async def _hydrate_cb() -> int:
        nonlocal hydrated_calls
        hydrated_calls += 1
        return 2

    stub_os_fail = _StubOpenSearchClient(fail_with=RuntimeError("opensearch cluster unreachable"))
    fail_handlers = build_retrieve_handlers(
        store,
        opensearch_gateway=OpenSearchGateway(client=stub_os_fail),
        local_hydration_callback=_hydrate_cb,
    )
    fb_ctx = dict(ctx_base)
    fb_hits = asyncio.run(fail_handlers["recall.opensearch@1.0.0"](plan_lex, {"limit": 10, "fallback_to_local": True}, fb_ctx))
    assert len(fb_hits) == 2
    assert hydrated_calls == 1
    assert fb_ctx["_retrieval_backend"] == "local_hybrid_store_fallback"
    assert any("recall.opensearch_fallback_local" in r for r in fb_ctx["_degradation_reasons"])

    with pytest.raises(RuntimeError, match="opensearch cluster unreachable"):
        asyncio.run(fail_handlers["recall.dense@1.0.0"](plan_lex, {"limit": 10, "fallback_to_local": False}, dict(ctx_base)))


def test_gate_pg_visibility_fail_closed_and_filtering() -> None:
    """验证 gate.pg_visibility@1.0.0 回调缺失/异常时 fail-closed 抛 50311，以及版本/构建/状态过滤。"""
    c_valid = _make_chunk("chk-ok", doc_uid="doc-ok", doc_version=2, build_uid="b-2")
    c_stale = _make_chunk("chk-stale", doc_uid="doc-ok", doc_version=1, build_uid="b-1")
    c_abolished = _make_chunk("chk-abol", doc_uid="doc-abol", doc_version=1, build_uid="b-abol")
    raw_hits = [
        _make_hit(c_valid, score=0.9, channel="bm25"),
        _make_hit(c_valid, score=0.95, channel="dense", protected=True),
        _make_hit(c_stale, score=0.8),
        _make_hit(c_abolished, score=0.7),
    ]

    # 1. 未注入回调 -> 50311 fail-closed
    handlers_no_cb = build_retrieve_handlers(HybridChunkIndexStore())
    with pytest.raises(CustomException) as exc_missing:
        asyncio.run(handlers_no_cb["gate.pg_visibility@1.0.0"](raw_hits, {}, {}))
    assert exc_missing.value.status_code == 503
    assert exc_missing.value.custom_code == 50311

    # 2. 回调抛异常 -> 50311 fail-closed
    async def _broken_gate(_hits: list[RecallHit]) -> tuple[list[RecallHit], dict[str, DocVisibilitySnapshot]]:
        raise RuntimeError("postgres connection refused")

    handlers_err = build_retrieve_handlers(HybridChunkIndexStore(), visibility_gate_callback=_broken_gate)
    with pytest.raises(CustomException) as exc_broken:
        asyncio.run(handlers_err["gate.pg_visibility@1.0.0"](raw_hits, {}, {}))
    assert exc_broken.value.status_code == 503
    assert exc_broken.value.custom_code == 50311

    # 3. 正常过滤 + 去重 + 写入 _pg_gate_applied 与 _visibility_map
    async def _strict_gate(hits: list[RecallHit]) -> tuple[list[RecallHit], dict[str, DocVisibilitySnapshot]]:
        snap_ok = _make_snapshot("doc-ok", active_version=2, active_build_uid="b-2")
        verified = [h for h in hits if h.chunk.doc_uid == "doc-ok" and h.chunk.doc_version == 2 and h.chunk.build_uid == "b-2"]
        return (verified, {"doc-ok": snap_ok})

    handlers_ok = build_retrieve_handlers(HybridChunkIndexStore(), visibility_gate_callback=_strict_gate)
    ctx: dict[str, Any] = {}
    verified = asyncio.run(handlers_ok["gate.pg_visibility@1.0.0"](raw_hits, {"deduplicate": True}, ctx))
    assert len(verified) == 1
    assert verified[0].chunk.chunk_uid == "chk-ok"
    assert verified[0].protected is True
    assert ctx["_pg_gate_applied"] is True
    assert ctx["_visibility_map"]["doc-ok"].active_build_uid == "b-2"


def test_fusion_rrf_dbsf_amends_and_hierarchy_ref_walk_operators() -> None:
    """验证 fusion.rrf、fusion.dbsf、policy.amends_co_recall 与 graph.hierarchy_ref_walk（父前导 + 2跳 CITES）。"""
    c1 = _make_chunk("chk-1", doc_uid="doc-1", node_id="n-1-2", parent_node_id="n-1", chunk_text="条款正文一")
    c2 = _make_chunk("chk-2", doc_uid="doc-2", node_id="n-2-1", chunk_text="条款正文二")
    c_amend = _make_chunk("chk-amend", doc_uid="doc-amend", chunk_text="修订通知正文")
    c_parent = _make_chunk("chk-parent", doc_uid="doc-1", node_id="n-1", chunk_text="第一章总则前导说明")
    c_cite_hop1 = _make_chunk("chk-cite-1", doc_uid="doc-cite-1", chunk_text="一跳引用目标条款")
    c_cite_hop2 = _make_chunk("chk-cite-2", doc_uid="doc-cite-2", chunk_text="二跳引用目标条款")

    branch_bm25 = [_make_hit(c1, score=2.1, channel="bm25"), _make_hit(c2, score=1.5, channel="bm25")]
    branch_dense = [_make_hit(c2, score=0.92, channel="dense"), _make_hit(c1, score=0.65, channel="dense")]

    async def _amends_cb(
        hits: list[RecallHit],
        vis_map: dict[str, DocVisibilitySnapshot],
    ) -> list[RecallHit]:
        del hits
        vis_map["doc-amend"] = _make_snapshot("doc-amend")
        return [
            _make_hit(
                c_amend,
                score=2.5,
                channel="amends_pin",
                protected=True,
                is_amendment=True,
                amendment_of_doc_uid="doc-1",
            ),
        ]

    observed_walk_args: list[tuple[int, int, bool]] = []

    async def _walk_cb(
        hits: list[RecallHit],
        vis_map: dict[str, DocVisibilitySnapshot],
        max_hops: int,
        max_extra: int,
        expand_parent: bool,
    ) -> list[RecallHit]:
        del hits
        observed_walk_args.append((max_hops, max_extra, expand_parent))
        vis_map["doc-cite-1"] = _make_snapshot("doc-cite-1")
        vis_map["doc-cite-2"] = _make_snapshot("doc-cite-2")
        extras = [
            _make_hit(c_parent, score=0.40, channel="hierarchy_parent", is_ref_walk=True),
            _make_hit(c_cite_hop1, score=0.25, channel="ref_walk", is_ref_walk=True),
        ]
        if max_hops >= 2:
            extras.append(_make_hit(c_cite_hop2, score=0.125, channel="ref_walk", is_ref_walk=True))
        return extras[:max_extra]

    handlers = build_retrieve_handlers(
        HybridChunkIndexStore(),
        amends_callback=_amends_cb,
        hierarchy_ref_walk_callback=_walk_cb,
        active_policies=(POLICY_CURRENT_VERSION, POLICY_SOURCE_REQUIRED, POLICY_AMENDS_CO_RECALL),
    )

    ctx: dict[str, Any] = {"_query_plan": QueryPlan(raw_query="条款正文", expanded_terms=[], detected_tags=["信息安全"])}
    rrf_hits = handlers["fusion.rrf@1.0.0"]([branch_bm25, branch_dense], {"k": 60}, ctx)
    assert len(rrf_hits) == 2
    assert ctx["_fusion_metrics"]["method"] == "rrf"

    dbsf_hits = handlers["fusion.dbsf@1.0.0"]([branch_bm25, branch_dense], {"k": 60}, ctx)
    assert len(dbsf_hits) == 2
    assert "_fusion_metrics" in ctx

    # AMENDS 启用时强制置顶 index 0 且无重复
    amended_hits = asyncio.run(handlers["policy.amends_co_recall@1.0.0"](dbsf_hits, {"enabled": True}, ctx))
    assert amended_hits[0].chunk.chunk_uid == "chk-amend"
    assert amended_hits[0].is_amendment is True
    assert amended_hits[0].protected is True
    assert ctx["_amends_applied"] is True

    # AMENDS 关闭（enabled=False）时不置顶，且不写入 _amends_applied 以便服务层安全兜底网继续执行
    disabled_ctx = {k: v for k, v in ctx.items() if k != "_amends_applied"}
    skipped_amends = asyncio.run(handlers["policy.amends_co_recall@1.0.0"](dbsf_hits, {"enabled": False}, disabled_ctx))
    assert all(not h.is_amendment for h in skipped_amends)
    assert disabled_ctx.get("_amends_applied") is not True

    # 层级父前导 + 2 跳 CITES 引用扩展
    walked_hits = asyncio.run(
        handlers["graph.hierarchy_ref_walk@1.0.0"](
            amended_hits,
            {"max_hops": 2, "max_extra": 4, "expand_parent": True},
            ctx,
        ),
    )
    assert observed_walk_args == [(2, 4, True)]
    walked_uids = [h.chunk.chunk_uid for h in walked_hits]
    assert "chk-parent" in walked_uids
    assert "chk-cite-1" in walked_uids
    assert "chk-cite-2" in walked_uids
    assert all(h.is_ref_walk for h in walked_hits if h.chunk.chunk_uid in {"chk-parent", "chk-cite-1", "chk-cite-2"})


def test_recall_stat_multihop_operator() -> None:
    """验证 recall.stat_multihop@1.0.0 高 IDF 二跳补召回、二次可见性门控及非 DeepMultiHop 跳过逻辑。"""
    store = HybridChunkIndexStore()
    c_seed = _make_chunk(
        "chk-seed",
        doc_uid="doc-seed",
        build_uid="b-seed",
        doc_title="故障归因分析手册",
        heading_path="第2章 级联故障",
        chunk_text="跨区延迟升高通常关联 QUORUM_LEASE_EXPIRED 租约失效机制。",
    )
    c_hop2 = _make_chunk(
        "chk-hop2",
        doc_uid="doc-hop2",
        build_uid="b-hop2",
        doc_title="一致性协议运维规范",
        heading_path="第5章 租约恢复",
        chunk_text="发生 QUORUM_LEASE_EXPIRED 时应立即触发只读降级并重置心跳窗口。",
    )
    c_hop2_hidden = _make_chunk(
        "chk-hop2-hidden",
        doc_uid="doc-hidden",
        build_uid="b-hidden",
        doc_title="已废止文档",
        heading_path="旧版",
        chunk_text="QUORUM_LEASE_EXPIRED 历史废止条款。",
    )
    store.upsert_build("t-unit", "kb-unit", "doc-seed", "b-seed", [c_seed])
    store.upsert_build("t-unit", "kb-unit", "doc-hop2", "b-hop2", [c_hop2])
    store.upsert_build("t-unit", "kb-unit", "doc-hidden", "b-hidden", [c_hop2_hidden])

    async def _gate_cb(hits: list[RecallHit]) -> tuple[list[RecallHit], dict[str, DocVisibilitySnapshot]]:
        verified = [h for h in hits if h.chunk.doc_uid != "doc-hidden"]
        snaps = {h.chunk.doc_uid: _make_snapshot(h.chunk.doc_uid, active_build_uid=h.chunk.build_uid) for h in verified}
        return (verified, snaps)

    handlers = build_retrieve_handlers(store, visibility_gate_callback=_gate_cb)
    seed_hits = [_make_hit(c_seed, score=0.35, channel="bm25")]

    # 1. StandardHybrid 且 force=False 不触发二跳
    ctx_std: dict[str, Any] = {
        "tenant_id": "t-unit",
        "kb_id": "kb-unit",
        "_query_plan": QueryPlan(raw_query="跨区延迟", expanded_terms=[], intent="StandardHybrid"),
    }
    no_hop = asyncio.run(
        handlers["recall.stat_multihop@1.0.0"](seed_hits, {"max_terms": 4, "limit": 10, "confidence_threshold": 0.55}, ctx_std),
    )
    assert [h.chunk.chunk_uid for h in no_hop] == ["chk-seed"]

    # 2. DeepMultiHop 低置信触发二跳并经 gate 过滤 doc-hidden
    ctx_mh: dict[str, Any] = {
        "tenant_id": "t-unit",
        "kb_id": "kb-unit",
        "_query_plan": QueryPlan(raw_query="为什么跨区延迟升高", expanded_terms=[], intent="DeepMultiHop"),
        "_visibility_map": {"doc-seed": _make_snapshot("doc-seed", active_build_uid="b-seed")},
    }
    expanded = asyncio.run(
        handlers["recall.stat_multihop@1.0.0"](seed_hits, {"max_terms": 4, "limit": 10, "confidence_threshold": 0.55}, ctx_mh),
    )
    expanded_uids = [h.chunk.chunk_uid for h in expanded]
    assert "chk-seed" in expanded_uids
    assert "chk-hop2" in expanded_uids
    assert "chk-hop2-hidden" not in expanded_uids
    assert "doc-hop2" in ctx_mh["_visibility_map"]


def test_rank_cross_encoder_remote_timeout_fallback_dpp_and_mmr() -> None:
    """验证 rank.cross_encoder（本地交互、远端 /v1/rerank、450ms 超时降级）、rank.dpp 与 rank.mmr。"""
    c_amend = _make_chunk("chk-amend", doc_uid="doc-amend", chunk_text="局部修订硬件密钥")
    c_exact = _make_chunk(
        "chk-exact",
        doc_uid="doc-exact",
        heading_path="第4.2条 密钥轮换策略",
        chunk_text="系统关键凭证密钥轮换策略要求每30天执行一次自动轮换。",
    )
    c_dup = _make_chunk(
        "chk-dup",
        doc_uid="doc-dup",
        heading_path="第4.2条 密钥轮换策略副本",
        chunk_text="系统关键凭证密钥轮换策略要求每30天执行一次自动轮换。",
    )
    c_diverse = _make_chunk(
        "chk-div",
        doc_uid="doc-div",
        heading_path="第7章 审计留存",
        chunk_text="安全审计日志需采用防篡改归档并异地保存不少于三年。",
    )

    plan = QueryPlan(raw_query="密钥轮换策略", expanded_terms=[], intent="StandardHybrid")
    hits = [
        _make_hit(c_dup, score=0.85),
        _make_hit(c_diverse, score=0.80),
        _make_hit(c_exact, score=0.78),
        _make_hit(c_amend, score=0.50, protected=True, is_amendment=True, amendment_of_doc_uid="doc-exact"),
    ]

    # 1. 远端 ModelGatewayClient /v1/rerank 传输验证（保持 is_amendment 置顶，其余按远端打分排序）
    rerank_requests: list[dict[str, Any]] = []

    def _fast_rerank_handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/v1/rerank"
        import json

        body = json.loads(request.content.decode("utf-8"))
        rerank_requests.append(body)
        return httpx.Response(
            200,
            json={
                "results": [
                    {"index": 0, "relevance_score": 0.21},
                    {"index": 1, "relevance_score": 0.96},
                    {"index": 2, "relevance_score": 0.72},
                    {"index": 3, "relevance_score": 0.10},
                ],
            },
        )

    fast_gw = ModelGatewayClient(
        base_url="http://mock-reranker.internal",
        transport=httpx.MockTransport(_fast_rerank_handler),
    )
    remote_handlers = build_retrieve_handlers(HybridChunkIndexStore(), model_gateway=fast_gw, reranker_model="bge-reranker-v2")
    reranked = asyncio.run(remote_handlers["rank.cross_encoder@1.0.0"]([plan, hits], {"limit": 10}, {}))
    assert len(rerank_requests) == 1
    assert rerank_requests[0]["model"] == "bge-reranker-v2"
    assert reranked[0].chunk.chunk_uid == "chk-amend"  # AMENDS 保护优先
    assert reranked[1].chunk.chunk_uid == "chk-div"  # 远端最高分 0.96
    assert reranked[2].chunk.chunk_uid == "chk-exact"

    # 2. 450ms 超时经 DAG on_unavailable: {use: ...} 平滑回退
    class _SlowAsyncTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            del request
            await asyncio.sleep(0.75)
            return httpx.Response(200, json={"results": []})

    slow_gw = ModelGatewayClient(
        base_url="http://slow-reranker.internal",
        rerank_timeout_ms=1000,
        transport=_SlowAsyncTransport(),
    )
    registry = ensure_builtin_operators_registered()
    mini_dag: dict[str, Any] = {
        "kind": "retrieve",
        "name": "rerank-timeout-test",
        "version": 1,
        "input": "query/v1",
        "nodes": [
            {"id": "plan", "op": "query.analyze@1.0.0", "from": "input"},
            {"id": "seed", "op": "recall.bm25@1.0.0", "from": "plan"},
            {
                "id": "reranked",
                "op": "rank.cross_encoder@1.0.0",
                "from": ["plan", "seed"],
                "timeout_ms": 450,
                "on_unavailable": {"use": "seed"},
            },
        ],
        "output": "reranked",
    }
    store = HybridChunkIndexStore()
    store.upsert_build("t-unit", "kb-unit", "doc-exact", "build-1", [c_exact])
    compiled_mini = compile_pipeline(mini_dag, registry=registry)
    slow_handlers = build_retrieve_handlers(store, model_gateway=slow_gw, reranker_model="bge-reranker-v2")
    out_hits, traces = asyncio.run(
        execute_pipeline(
            compiled=compiled_mini,
            initial_input="密钥轮换策略",
            handlers=slow_handlers,
            context={"tenant_id": "t-unit", "kb_id": "kb-unit"},
        ),
    )
    assert len(out_hits) == 1
    assert out_hits[0].chunk.chunk_uid == "chk-exact"
    rerank_trace = next(t for t in traces if t.node_id == "reranked")
    assert rerank_trace.status == "fallback"
    assert rerank_trace.detail["fallback_node"] == "seed"
    assert rerank_trace.detail["error_type"] in {"TimeoutError", "ModelGatewayTimeoutError"}

    # 3. rank.dpp 与 rank.mmr 多样性重排（惩罚重复块并保护 AMENDS）
    c_tail = _make_chunk(
        "chk-tail",
        doc_uid="doc-tail",
        heading_path="第9章 附录",
        chunk_text="其他低相关常规说明条目。",
    )
    div_input = [
        _make_hit(c_amend, score=0.40, protected=True, is_amendment=True),
        _make_hit(c_exact, score=0.95),
        _make_hit(c_dup, score=0.94),
        _make_hit(c_diverse, score=0.90),
        _make_hit(c_tail, score=0.30),
    ]
    dpp_out = remote_handlers["rank.dpp@1.0.0"](div_input, {"top_k": 3, "relevance_weight": 0.65}, {})
    assert dpp_out[0].chunk.chunk_uid == "chk-amend"
    assert len(dpp_out) == 3
    assert "chk-div" in {h.chunk.chunk_uid for h in dpp_out}

    mmr_out = remote_handlers["rank.mmr@1.0.0"](div_input, {"top_k": 3, "lambda_mult": 0.70}, {})
    assert mmr_out[0].chunk.chunk_uid == "chk-amend"
    assert len(mmr_out) == 3
    assert "chk-div" in {h.chunk.chunk_uid for h in mmr_out}
    assert {h.chunk.chunk_uid for h in mmr_out} == {"chk-amend", "chk-exact", "chk-div"}


def test_evidence_pack_policies_source_required_and_token_budget() -> None:
    """验证 evidence.pack@1.0.0 执行 current-version@1、source-required@1 与保留 AMENDS 的 Token 预算裁剪。"""
    c_amend = _make_chunk(
        "chk-amend",
        doc_uid="doc-amend",
        build_uid="b-amend",
        chunk_text="修订置顶关键内容",
        prov_boxes=[],
        token_count=120,
        tag_facets=["doc_type:修订单"],
    )
    c_active_1 = _make_chunk(
        "chk-act-1",
        doc_uid="doc-act",
        build_uid="b-act",
        chunk_text="现行标准主条款内容",
        token_count=100,
        tag_facets=["org_domain:信息安全"],
    )
    c_active_2 = _make_chunk(
        "chk-act-2",
        doc_uid="doc-act",
        build_uid="b-act",
        chunk_text="超出预算的次要补充条款",
        token_count=150,
        tag_facets=["org_domain:次要分面"],
    )
    c_abolished = _make_chunk(
        "chk-abol",
        doc_uid="doc-abol",
        build_uid="b-abol",
        chunk_text="已废止历史版本条款",
        token_count=60,
    )
    c_bad_source = _make_chunk(
        "chk-bad-src",
        doc_uid="doc-act",
        build_uid="b-act",
        page_start=0,
        chunk_text="页码非法缺少出处",
        token_count=30,
    )

    visibility_map: dict[str, DocVisibilitySnapshot] = {
        "doc-amend": _make_snapshot("doc-amend", active_build_uid="b-amend"),
        "doc-act": _make_snapshot("doc-act", active_build_uid="b-act"),
        "doc-abol": _make_snapshot("doc-abol", active_build_uid="b-abol", lifecycle_status=DocumentLifecycleStatus.ABOLISHED.value),
    }
    hits = [
        _make_hit(c_active_1, score=0.95),
        _make_hit(c_active_2, score=0.90),
        _make_hit(c_abolished, score=0.88),
        _make_hit(c_bad_source, score=0.87),
        _make_hit(c_amend, score=0.60, protected=True, is_amendment=True, amendment_of_doc_uid="doc-act"),
    ]

    handlers = build_retrieve_handlers(
        HybridChunkIndexStore(),
        active_policies=(POLICY_CURRENT_VERSION, POLICY_SOURCE_REQUIRED, POLICY_AMENDS_CO_RECALL),
    )
    ctx: dict[str, Any] = {
        "top_k": 5,
        "max_tokens": 250,
        "_visibility_map": visibility_map,
        "include_abolished": False,
        "allow_historical": False,
    }
    evidence_set = handlers["evidence.pack@1.0.0"](hits, {"top_k": 8, "max_tokens": 3500}, ctx)
    assert isinstance(evidence_set, EvidenceSet)

    # AMENDS 优先保留（120 tokens）+ active_1（100 tokens）= 220 <= 250；active_2（+150=370）被预算裁剪
    assert [ev["chunk_uid"] for ev in evidence_set.evidences] == ["chk-amend", "chk-act-1"]
    assert evidence_set.total_evidence_tokens == 220
    assert evidence_set.truncated_by_budget is True
    assert evidence_set.evidences[0]["content"].startswith("[ref:c1]")
    assert evidence_set.evidences[1]["content"].startswith("[ref:c2]")
    assert len(evidence_set.citations) == 2
    assert evidence_set.citations[0]["prov_boxes"][0]["precision"] == BBoxPrecision.PAGE_ANCHOR.value
    assert evidence_set.validation_summary["dropped_lifecycle_status"] == 1
    assert evidence_set.validation_summary["dropped_missing_source"] == 1
    assert evidence_set.validation_summary["dropped_by_budget"] == 1
    assert "org_domain:次要分面" not in evidence_set.facets
    assert evidence_set.facets["doc_type:修订单"] == 1
    assert evidence_set.facets["org_domain:信息安全"] == 1

    # 字典兼容视图校验
    as_dict = evidence_set.to_dict()
    assert "_meta" in evidence_set
    assert as_dict["_meta"]["citations"] == evidence_set.citations
    assert evidence_set["_meta"]["validation"]["selected_count"] == 2
