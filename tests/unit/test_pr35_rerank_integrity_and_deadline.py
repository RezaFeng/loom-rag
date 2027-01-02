# -*- coding: utf-8 -*-
"""PR35 回归与对抗反例测试：A-05 精排响应完整性、查询锚定选窗、拔除 450ms 硬编码、RequestDeadline 与方案 B 事前准入。"""

from __future__ import annotations

import asyncio
import json
import math
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient

from app.components.builtin import build_retrieve_handlers, ensure_builtin_operators_registered
from app.core.config import BaseConfig
from app.core.custom_exception import QoSDeferred
from app.core.enums import CircuitCompartment, CircuitState, QoSPriority
from app.integrations.model_gateway import (
    ModelGatewayClient,
    ModelGatewayHTTPError,
    ModelGatewayQoSRejectedError,
    ModelGatewayTimeoutError,
)
from app.integrations.qos import (
    CompartmentCircuitBreaker,
    QoSGovernor,
    WeightedLeaseSemaphore,
    WindowedMinRttAimd,
    compute_rerank_workload,
)
from app.pipelines.compiler import compile_pipeline
from app.pipelines.contracts import ChunkRecord, QueryPlan, RecallHit
from app.pipelines.executor import execute_pipeline
from app.retrieval.rerank_multihop import (
    RerankInvalidResponseError,
    _parse_remote_rerank_scores,
    estimate_rerank_tokens,
    rerank_cross_encoder,
    select_query_anchored_rerank_window,
)
from app.services.evidence.search import _resolve_online_query_dense_vector
from app.services.publication.indexer import build_chunk_doc_id
from app.utils.deadline import RequestDeadline
from tests.fakes import InMemoryHybridVectorStore
from tests.fakes.docpack_helper import index_test_chunks
from tests.fakes.embedding_fake import deterministic_unit_vector
from tests.ingest_support import create_ingest_app


def _make_chunk(
    chunk_uid: str,
    *,
    doc_uid: str = "doc-pr35",
    build_uid: str = "build-pr35",
    chunk_index: int = 0,
    doc_title: str = "企业安全基线规范",
    heading_path: str = "第4章 访问控制",
    raw_text: str = "核心系统必须启用双因素认证与审计日志留存。",
    chunk_text: str | None = None,
) -> ChunkRecord:
    effective_chunk_text = chunk_text if chunk_text is not None else f"{heading_path}\n{raw_text}"
    return ChunkRecord(
        chunk_uid=chunk_uid,
        tenant_id="tenant-pr35",
        kb_id="kb-pr35",
        doc_uid=doc_uid,
        doc_version=1,
        build_uid=build_uid,
        chunk_index=chunk_index,
        node_id=f"node-{chunk_uid}",
        parent_node_id=None,
        doc_title=doc_title,
        heading_path=heading_path,
        chunk_text=effective_chunk_text,
        raw_text=raw_text,
        page_start=1,
        std_code=None,
        doc_year=None,
        tag_facets=[],
        prov_boxes=[],
        token_count=max(1, len(effective_chunk_text) // 2),
    )


def _make_hit(
    chunk: ChunkRecord,
    *,
    score: float,
    channel: str = "dbsf",
    protected: bool = False,
    is_amendment: bool = False,
) -> RecallHit:
    return RecallHit(
        chunk=chunk,
        score=score,
        channel=channel,
        rank=0,
        protected=protected,
        is_amendment=is_amendment,
        channel_scores={channel: score},
    )


def _build_governor(*, clock: Any = None, total_capacity: int = 8, redis_client: Any = None) -> QoSGovernor:
    return QoSGovernor(
        semaphore=WeightedLeaseSemaphore(total_capacity=total_capacity, reserved_p0=2, reserved_p1=2, clock=clock or (lambda: 0.0)),
        aimd=WindowedMinRttAimd(initial_window=4, max_window=4, clock=clock or (lambda: 0.0)),
        circuit_breaker=CompartmentCircuitBreaker(failure_threshold=2, recovery_timeout_seconds=10.0, clock=clock or (lambda: 0.0)),
        redis_client=redis_client,
        clock=clock,
    )


# ---------------------------------------------------------------------------
# PR35-AC01: A-05 Strict Response Integrity Gate & Atomic Batch Fallback
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("bad_response", "expected_fragment"),
    [
        ({"results": [{"index": 0, "relevance_score": 0.9}, {"index": 1, "relevance_score": 0.8}]}, "incomplete_indices"),
        (
            {"results": [{"index": 0, "relevance_score": 0.9}, {"index": 0, "relevance_score": 0.8}, {"index": 2, "relevance_score": 0.7}]},
            "duplicate_index",
        ),
        (
            {"results": [{"index": 0, "relevance_score": 0.9}, {"index": 1, "relevance_score": 0.8}, {"index": 3, "relevance_score": 0.7}]},
            "out_of_range_index",
        ),
        (
            {"results": [{"index": -1, "relevance_score": 0.9}, {"index": 1, "relevance_score": 0.8}, {"index": 2, "relevance_score": 0.7}]},
            "out_of_range_index",
        ),
        (
            {"results": [{"index": 0, "relevance_score": float("nan")}, {"index": 1, "relevance_score": 0.8}, {"index": 2, "relevance_score": 0.7}]},
            "non_finite_score",
        ),
        (
            {"results": [{"index": 0, "relevance_score": float("inf")}, {"index": 1, "relevance_score": 0.8}, {"index": 2, "relevance_score": 0.7}]},
            "non_finite_score",
        ),
        (
            {"results": [{"index": 0, "relevance_score": True}, {"index": 1, "relevance_score": 0.8}, {"index": 2, "relevance_score": 0.7}]},
            "non_numeric_score",
        ),
        ({"results": [{"relevance_score": 0.9}, {"index": 1, "relevance_score": 0.8}, {"index": 2, "relevance_score": 0.7}]}, "missing_index"),
        ({"scores": [0.9, 0.8]}, "scores_length_mismatch"),
        ({"scores": [0.9, float("-inf"), 0.7]}, "non_finite_score"),
        ({}, "missing_results_and_scores"),
    ],
)
def test_pr35_ac01_parse_remote_rerank_scores_rejects_all_malformed_payloads(
    bad_response: dict[str, Any],
    expected_fragment: str,
) -> None:
    """PR35-AC01: 缺失索引、重复索引、越界索引、NaN/Inf/布尔值与空载荷均必须抛出 RerankInvalidResponseError。"""
    with pytest.raises(RerankInvalidResponseError) as exc_info:
        _parse_remote_rerank_scores(bad_response, candidate_count=3)
    assert exc_info.value.reason == "invalid_response"
    assert expected_fragment in str(exc_info.value)


def test_pr35_ac01_pipeline_atomic_fallback_zero_score_mixing_and_top_n_bijection() -> None:
    """PR35-AC01: 远端响应违例触发整批原子回退至上游召回序，严禁混排 DBSF 与精排分；合法全量响应保留高精度单调排序与 top_n=W。"""
    c0 = _make_chunk("chk-0", doc_uid="doc-0", build_uid="b-0", chunk_index=0, raw_text="核心配置条款零")
    c1 = _make_chunk("chk-1", doc_uid="doc-1", build_uid="b-1", chunk_index=1, raw_text="核心配置条款一")
    c2 = _make_chunk("chk-2", doc_uid="doc-2", build_uid="b-2", chunk_index=2, raw_text="核心配置条款二")
    hits = [
        _make_hit(c0, score=0.92, channel="dbsf"),
        _make_hit(c1, score=0.81, channel="dbsf"),
        _make_hit(c2, score=0.65, channel="dbsf"),
    ]
    plan = QueryPlan(raw_query="核心配置条款", expanded_terms=[])

    # 1. 缺失索引 2：若退回旧逻辑会将 0.99 与 hit.score=0.65 混排；新门禁必须直接抛出并整批原子回退
    def _incomplete_handler(request: httpx.Request) -> httpx.Response:
        del request
        return httpx.Response(
            200,
            json={
                "results": [
                    {"index": 1, "relevance_score": 0.99},
                    {"index": 0, "relevance_score": 0.12},
                ],
            },
        )

    bad_gw = ModelGatewayClient(base_url="http://rerank-bad.local", transport=httpx.MockTransport(_incomplete_handler))
    diagnostics: dict[str, Any] = {}
    with pytest.raises(RerankInvalidResponseError):
        asyncio.run(
            rerank_cross_encoder(
                plan,
                hits,
                limit=3,
                model_gateway=bad_gw,
                diagnostics_sink=diagnostics,
            ),
        )
    assert diagnostics["skip_reason"] == "invalid_response"

    # 通过完整 DAG 验证整批原子回退：输出必须严格等于上游召回序与原 DBSF 分数，零 cross_encoder 分数混入
    registry = ensure_builtin_operators_registered()
    dag: dict[str, Any] = {
        "kind": "retrieve",
        "name": "ac01-atomic-fallback",
        "version": 1,
        "input": "query/v1",
        "nodes": [
            {"id": "plan", "op": "query.analyze@1.0.0", "from": "input"},
            {"id": "seed", "op": "recall.bm25@1.0.0", "from": "plan"},
            {
                "id": "reranked",
                "op": "rank.cross_encoder@1.0.0",
                "from": ["plan", "seed"],
                "on_unavailable": {"use": "seed"},
            },
        ],
        "output": "reranked",
    }
    compiled = compile_pipeline(dag, registry=registry)
    fake_vs = InMemoryHybridVectorStore()
    asyncio.run(index_test_chunks(fake_vs, tenant_id="tenant-pr35", kb_id="kb-pr35", chunks=[c0, c1, c2]))

    async def _hydrate(point_ids: list[str]) -> dict[str, ChunkRecord]:
        by_point = {build_chunk_doc_id(c.build_uid, c.chunk_index): c for c in (c0, c1, c2)}
        return {pid: by_point[pid] for pid in point_ids if pid in by_point}

    handlers = build_retrieve_handlers(
        vector_store=fake_vs,
        model_gateway=bad_gw,
        evidence_hydrate_callback=_hydrate,
    )
    ctx: dict[str, Any] = {"tenant_id": "tenant-pr35", "kb_id": "kb-pr35"}
    out_hits, traces = asyncio.run(execute_pipeline(compiled, "核心配置条款", handlers=handlers, context=ctx))
    assert len(out_hits) == 3
    assert all("cross_encoder" not in h.channel_scores for h in out_hits)
    rerank_trace = next(t for t in traces if t.node_id == "reranked")
    assert rerank_trace.status == "fallback"
    assert rerank_trace.detail["reason"] == "invalid_response"
    assert ctx["_rerank_diagnostics"]["skip_reason"] == "invalid_response"

    # 2. 合法响应：limit < window_size 时载荷 top_n 仍等于 W，且内部保留完整浮点精度排序（仅最终输出舍入）
    seen_payloads: list[dict[str, Any]] = []

    def _precise_handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        seen_payloads.append(body)
        return httpx.Response(
            200,
            json={
                "results": [
                    {"index": 0, "relevance_score": 0.9000001},
                    {"index": 1, "relevance_score": 0.9000004},
                    {"index": 2, "relevance_score": 0.9000002},
                ],
            },
        )

    good_gw = ModelGatewayClient(base_url="http://rerank-good.local", transport=httpx.MockTransport(_precise_handler))
    out_precise = asyncio.run(
        rerank_cross_encoder(
            plan,
            hits,
            limit=2,
            window_size=3,
            model_gateway=good_gw,
        ),
    )
    assert seen_payloads[0]["top_n"] == 3
    assert [h.chunk.chunk_uid for h in out_precise] == ["chk-1", "chk-2"]
    assert out_precise[0].score == pytest.approx(0.9)


# ---------------------------------------------------------------------------
# PR35-AC02: Query-Anchored Window Selection & Joint Token Budget
# ---------------------------------------------------------------------------


def test_pr35_ac02_tail_identifier_window_overlong_query_and_slash_paths() -> None:
    """PR35-AC02: 尾部 2000+ 字符精确编号选窗、超长查询只截精排副本、零命中退化前缀及斜杠长路径严格不超预算。"""
    filler = "常规背景介绍与通用管理流程说明内容不包含目标标准号。" * 100  # > 2400 chars
    tail_clause = "依据 GB/T 50016-2014 第5.5.12条，高层仓库每个防火分区最大允许占地面积不得超过 1500 平方米。"
    full_body = f"{filler}{tail_clause}"
    assert len(filler) > 2000

    chunk = _make_chunk(
        "chk-long",
        doc_title="建筑防火规范",
        heading_path="建筑防火规范 > 第5章 防火分区",
        raw_text=full_body,
    )
    original_raw_text = chunk.raw_text
    original_chunk_text = chunk.chunk_text

    # 构造 > 160 Token 超长查询，尾部带精确标准号
    long_query = ("请详细核对企业园区仓库建筑消防安全管理制度与历史修订背景说明 " * 12) + "GB/T 50016-2014 第5.5.12条"
    assert estimate_rerank_tokens(long_query) > 160
    plan = QueryPlan(raw_query=long_query, expanded_terms=[])

    captured_payloads: list[dict[str, Any]] = []

    def _capture_handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        captured_payloads.append(body)
        return httpx.Response(200, json={"results": [{"index": idx, "relevance_score": 0.9 - idx * 0.1} for idx in range(len(body["documents"]))]})

    gw = ModelGatewayClient(base_url="http://rerank-window.local", transport=httpx.MockTransport(_capture_handler))
    diag: dict[str, Any] = {}
    asyncio.run(
        rerank_cross_encoder(
            plan,
            [_make_hit(chunk, score=0.8)],
            limit=4,
            model_gateway=gw,
            max_pair_tokens=512,
            max_query_tokens=128,
            diagnostics_sink=diag,
        ),
    )

    assert len(captured_payloads) == 1
    sent_query = captured_payloads[0]["query"]
    sent_doc = captured_payloads[0]["documents"][0]

    # 原始查询与原始切块严格只读不变
    assert plan.raw_query == long_query
    assert chunk.raw_text == original_raw_text
    assert chunk.chunk_text == original_chunk_text

    # 联合 Token 预算严格成立
    q_toks = estimate_rerank_tokens(sent_query)
    d_toks = estimate_rerank_tokens(sent_doc)
    assert q_toks <= 128
    assert q_toks + d_toks + 4 <= 512

    # 尾部精确标准号与紧随条款正文必须被锚定选中，并记录精确偏移
    assert "GB/T 50016-2014" in sent_doc
    assert "1500 平方米" in sent_doc
    win_meta = diag["windows"][0]
    assert win_meta["rerank_window_start"] > 1500
    assert win_meta["rerank_window_end"] <= len(full_body)
    assert full_body[win_meta["rerank_window_start"] : win_meta["rerank_window_end"]] in sent_doc

    # 零命中查询退化为确定性前缀 [0, c_end)
    zero_plan = QueryPlan(raw_query="zephyr nebula pulsar", expanded_terms=[])
    zero_sel = select_query_anchored_rerank_window(chunk, zero_plan, {}, 1, doc_token_budget=200)
    assert zero_sel.window_start == 0
    assert zero_sel.window_end > 0
    assert zero_sel.matched_weight == 0.0
    assert estimate_rerank_tokens(zero_sel.text) <= 200

    # 同分确定性破平：更紧凑窗口胜出；跨度相同时更早 c_start 胜出
    dispersed_then_tight = "alpha " + ("padding " * 20) + "beta " + ("padding " * 40) + "alpha beta " + ("padding " * 40) + "alpha beta"
    tie_chunk = _make_chunk("chk-tie", doc_title="", heading_path="", raw_text=dispersed_then_tight)
    tie_sel = select_query_anchored_rerank_window(
        tie_chunk,
        QueryPlan(raw_query="alpha beta", expanded_terms=[]),
        {},
        1,
        doc_token_budget=80,
    )
    first_tight_pos = dispersed_then_tight.index("alpha beta")
    second_tight_pos = dispersed_then_tight.rindex("alpha beta")
    assert tie_sel.window_start <= first_tight_pos
    assert tie_sel.window_end >= first_tight_pos + len("alpha beta")
    assert tie_sel.window_end <= second_tight_pos
    assert estimate_rerank_tokens(tie_sel.text) <= 80

    # 斜杠长路径 / URL 堆栈对抗反例：无论查询还是正文均严格遵守 Token 上限，绝不超窗
    for adversarial_path in ("a/b/c/" * 300, "/".join(f"p{i}" for i in range(120))):
        adv_chunk = _make_chunk(
            "chk-slash",
            doc_title="a/b/c/" * 40,
            heading_path="/".join(f"h{i}" for i in range(80)),
            raw_text=adversarial_path,
        )
        adv_plan = QueryPlan(raw_query=adversarial_path, expanded_terms=[])
        captured_payloads.clear()
        asyncio.run(
            rerank_cross_encoder(
                adv_plan,
                [_make_hit(adv_chunk, score=0.7)],
                limit=1,
                model_gateway=gw,
                max_pair_tokens=256,
                max_query_tokens=64,
            ),
        )
        adv_q = captured_payloads[0]["query"]
        adv_d = captured_payloads[0]["documents"][0]
        assert estimate_rerank_tokens(adv_q) <= 64
        assert estimate_rerank_tokens(adv_q) + estimate_rerank_tokens(adv_d) + 4 <= 256
        assert adv_plan.raw_query == adversarial_path


# ---------------------------------------------------------------------------
# PR35-AC03: 450ms Removal & Monotonic RequestDeadline Propagation
# ---------------------------------------------------------------------------


def test_pr35_ac03_request_deadline_bounds_and_700ms_rerank_succeeds(isolated_db: Path) -> None:
    """PR35-AC03: 700ms 模拟精排在 MODEL_RERANK_TIMEOUT_MS=1200 下成功；调用方可收紧不可放大；多阶段共享单调剩余预算。"""
    del isolated_db

    # 1. RequestDeadline 单调时钟与上下界契约
    now = [100.0]
    tight = RequestDeadline.from_budgets(
        service_budget_ms=2500,
        profile_budget_ms=2000,
        caller_timeout_ms=600,
        clock=lambda: now[0],
    )
    assert tight.budget_ms == pytest.approx(600.0)
    assert tight.remaining_seconds(reserve_ms=120.0) == pytest.approx(0.48)
    assert tight.stage_timeout_seconds(operator_cap_ms=1200, reserve_ms=120.0) == pytest.approx(0.48)

    clamped = RequestDeadline.from_budgets(
        service_budget_ms=2500,
        caller_timeout_ms=99_999,
        clock=lambda: now[0],
    )
    assert clamped.budget_ms == pytest.approx(2500.0)

    # 模拟 embedding 消耗 1.8s 后，rerank 仅拿到扣除 reserve_delivery_ms 后的真实剩余时间（580ms）
    now[0] += 1.8
    assert clamped.remaining_seconds(reserve_ms=120.0) == pytest.approx(0.58)
    assert clamped.stage_timeout_seconds(operator_cap_ms=1200, reserve_ms=120.0) == pytest.approx(0.58)

    # 2. _resolve_online_query_dense_vector 移除 1.5s 硬封顶并遵循 RequestDeadline
    seen_embed_timeouts: list[float] = []

    def _embed_handler(request: httpx.Request) -> httpx.Response:
        timeout_ext = request.extensions.get("timeout", {})
        if isinstance(timeout_ext, dict) and "read" in timeout_ext:
            seen_embed_timeouts.append(float(timeout_ext["read"]))
        return httpx.Response(200, json={"data": [{"index": 0, "embedding": [0.1] * 8}]})

    embed_gw = ModelGatewayClient(
        base_url="http://embed.local",
        read_timeout_seconds=10.0,
        transport=httpx.MockTransport(_embed_handler),
    )
    d_long = RequestDeadline.from_budgets(service_budget_ms=3000, clock=lambda: now[0])
    vec, err = asyncio.run(
        _resolve_online_query_dense_vector(
            query="测试查询",
            model_gateway=embed_gw,
            embedding_model="bge-m3",
            expected_dim=8,
            request_deadline=d_long,
            reserve_delivery_ms=120.0,
        ),
    )
    assert err is None
    assert vec is not None
    assert seen_embed_timeouts[-1] == pytest.approx(2.88)

    # 耗尽时零 HTTP 直接跳过
    now[0] += 3.0
    vec_exhausted, err_exhausted = asyncio.run(
        _resolve_online_query_dense_vector(
            query="测试查询",
            model_gateway=embed_gw,
            embedding_model="bge-m3",
            expected_dim=8,
            request_deadline=d_long,
            reserve_delivery_ms=120.0,
        ),
    )
    assert vec_exhausted is None
    assert err_exhausted == "query_embedding_skipped:deadline_exhausted"
    assert len(seen_embed_timeouts) == 1

    # 3. QoSGovernor.acquire_for_request 收敛等待时间且获租后二次复核释放防泄漏
    qos_now = [50.0]
    governor = _build_governor(clock=lambda: qos_now[0], total_capacity=4)

    class _AdvancingSemaphore(WeightedLeaseSemaphore):
        async def acquire(self, *args: Any, **kwargs: Any) -> Any:
            token = await super().acquire(*args, **kwargs)
            qos_now[0] += 0.20  # 模拟获租过程消耗 200ms 导致剩余预算耗尽
            return token

    governor.semaphore = _AdvancingSemaphore(total_capacity=4, reserved_p0=2, reserved_p1=1, clock=lambda: qos_now[0])
    d_short = RequestDeadline.from_budgets(service_budget_ms=250, clock=lambda: qos_now[0])
    with pytest.raises(QoSDeferred) as defer_exc:
        asyncio.run(
            governor.acquire_for_request(
                CircuitCompartment.RERANKER,
                QoSPriority.P0_ONLINE,
                1,
                max_wait_seconds=0.13,
                request_deadline=d_short,
                reserve_ms=120.0,
            ),
        )
    assert defer_exc.value.reason == "deadline_exhausted"
    assert governor.semaphore.snapshot()["active_leases"] == 0

    # 4. 端到端 700ms 精排在 MODEL_RERANK_TIMEOUT_MS=1200 & RETRIEVE_REQUEST_BUDGET_MS=2500 下真实成功（证明 450ms 彻底拔除）
    class _SlowButWithinBudgetTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            payload = json.loads(request.content.decode("utf-8"))
            if request.url.path.endswith("/embeddings"):
                texts = [str(x) for x in payload.get("input", [])]
                return httpx.Response(
                    200,
                    json={"data": [{"index": i, "embedding": deterministic_unit_vector(t, dim=1024)} for i, t in enumerate(texts)]},
                )
            await asyncio.sleep(0.70)
            docs = payload.get("documents", [])
            return httpx.Response(
                200,
                json={"results": [{"index": i, "relevance_score": 0.95 - i * 0.05} for i in range(len(docs))]},
            )

    fake_vs = InMemoryHybridVectorStore()
    cfg = BaseConfig(
        ENV="test",
        KB_OFFLINE_STRICT=True,
        MODEL_RERANK_TIMEOUT_MS=1200,
        RETRIEVE_REQUEST_BUDGET_MS=2500,
        RETRIEVE_DELIVERY_RESERVE_MS=120,
    )
    app = create_ingest_app(cfg, vector_store=fake_vs)
    hdrs = {"X-Tenant-ID": "t-ac03", "X-KB-ID": "kb-ac03", "X-Authorized-KB-IDs": "kb-ac03"}
    with TestClient(app) as client:
        doc_resp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=hdrs,
            json={
                "title": "700ms 精排 SLA 验收文档",
                "client_doc_id": "doc-700ms",
                "mime_type": "text/markdown",
                "content": "# 容灾切换\n核心网关跨区容灾切换必须在 1200ms 精排预算内完成校验。",
            },
        )
        assert doc_resp.status_code == 200

        app.state.model_gateway = ModelGatewayClient(
            base_url="http://rerank-700ms.internal",
            rerank_timeout_ms=1200,
            transport=_SlowButWithinBudgetTransport(),
        )
        ok_resp = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={"query": "跨区容灾切换 1200ms", "profile": "default", "timeout_ms": 99_999, "debug_trace": True},
        )
        assert ok_resp.status_code == 200, ok_resp.text
        ok_data = ok_resp.json()["data"]
        assert ok_data["_meta"]["degraded"] is False
        assert ok_data["_meta"]["request_budget_ms"] == pytest.approx(2500.0)
        stages = {st["node_id"]: st for st in ok_data["trace"]["stages"]}
        assert stages["reranked"]["status"] == "ok"
        assert ok_data["_meta"]["rerank"]["actual_ms"] >= 650.0

        # 同一 700ms 远端在调用方收紧至 timeout_ms=400 时应超时回退（remote_timeout）
        tight_resp = client.post(
            "/v1/retrieve",
            headers=hdrs,
            json={"query": "跨区容灾切换 1200ms", "profile": "default", "timeout_ms": 400, "debug_trace": True},
        )
        assert tight_resp.status_code == 200, tight_resp.text
        tight_data = tight_resp.json()["data"]
        assert tight_data["_meta"]["request_budget_ms"] == pytest.approx(400.0)
        assert tight_data["_meta"]["degraded"] is True
        tight_stages = {st["node_id"]: st for st in tight_data["trace"]["stages"]}
        assert tight_stages["reranked"]["status"] == "fallback"
        assert tight_stages["reranked"]["detail"]["reason"] == "remote_timeout"


# ---------------------------------------------------------------------------
# PR35-AC04: Scheme B Workload Pre-Admission, Right-Censored Timeouts & Reasons
# ---------------------------------------------------------------------------


def test_pr35_ac04_workload_preadmission_right_censored_cold_start_and_reasons() -> None:
    """PR35-AC04: 右删失超时抬高分桶 P90 后零 HTTP 快拒 capacity_rejected；冷启动可探测；精准区分全部 5 类原因。"""
    now = [200.0]

    class _FakeAsyncRedis:
        """最小内存异步 Redis 替身，忠实模拟 LPUSH/LTRIM/DEL/EXPIRE/LRANGE/PTTL/SCAN_ITER。"""

        def __init__(self, clock: Any) -> None:
            self._clock = clock
            self.lists: dict[str, list[str]] = {}
            self.expires_at: dict[str, float] = {}

        def _is_expired(self, key: str) -> bool:
            exp = self.expires_at.get(key)
            if exp is not None and float(self._clock()) >= exp:
                self.lists.pop(key, None)
                self.expires_at.pop(key, None)
                return True
            return False

        async def eval(self, script: str, numkeys: int, *args: Any) -> Any:
            assert numkeys == 1
            key = str(args[0])
            if "PTTL" in script:
                max_len = int(args[1])
                if self._is_expired(key) or key not in self.lists:
                    return [-2, []]
                exp = self.expires_at.get(key)
                pttl_ms = -1 if exp is None else max(1, int((exp - float(self._clock())) * 1000.0))
                return [pttl_ms, list(self.lists[key][:max_len])]
            sample = str(args[1])
            max_len = int(args[2])
            ttl_seconds = float(args[3])
            reset_bucket = str(args[4]) if len(args) > 4 else "0"
            if reset_bucket == "1":
                self.lists.pop(key, None)
            bucket = self.lists.setdefault(key, [])
            bucket.insert(0, sample)
            del bucket[max_len:]
            self.expires_at[key] = float(self._clock()) + ttl_seconds
            return list(bucket)

        async def scan_iter(self, match: str = "*") -> Any:
            prefix = match[:-1] if match.endswith("*") else match
            for key in list(self.lists.keys()):
                if not self._is_expired(key) and key.startswith(prefix):
                    yield key

    fake_redis = _FakeAsyncRedis(clock=lambda: now[0])
    governor = QoSGovernor(
        semaphore=WeightedLeaseSemaphore(total_capacity=8, reserved_p0=2, reserved_p1=2, clock=lambda: now[0]),
        aimd=WindowedMinRttAimd(initial_window=4, max_window=4, clock=lambda: now[0]),
        circuit_breaker=CompartmentCircuitBreaker(failure_threshold=5, recovery_timeout_seconds=10.0, clock=lambda: now[0]),
        redis_client=fake_redis,
        clock=lambda: now[0],
    )
    # 避免测试中的 FakeRedis 干扰信号量 Lua 脚本，仅对 rerank_admission 注入共享 Redis
    governor.semaphore._redis = None
    governor.aimd._redis = None

    # 1. 工作量计量公式 W = sum_b n_b * (alpha * L_b + beta * L_b^2)
    bucket, workload = compute_rerank_workload("bge-reranker-v2", [256, 256, 256, 256])
    assert bucket == ("bge-reranker-v2", "c8", "l256")
    expected_w = 4 * (256.0 + (256.0 * 256.0) / 512.0)
    assert workload == pytest.approx(expected_w)

    http_calls = 0
    mode = ["ok"]

    class _ControllableRerankTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            nonlocal http_calls
            http_calls += 1
            body = json.loads(request.content.decode("utf-8"))
            if mode[0] == "timeout":
                await asyncio.sleep(0.35)
                return httpx.Response(200, json={"results": []})
            return httpx.Response(
                200,
                json={"results": [{"index": i, "relevance_score": 0.9 - i * 0.1} for i in range(len(body["documents"]))]},
            )

    gw = ModelGatewayClient(
        base_url="http://rerank-ac04.internal",
        rerank_timeout_ms=1500,
        transport=_ControllableRerankTransport(),
        qos_governor=governor,
    )
    hits = [_make_hit(_make_chunk(f"c-{i}", raw_text=f"候选正文片段 {i}"), score=0.9 - i * 0.1) for i in range(3)]
    plan = QueryPlan(raw_query="候选正文片段", expanded_terms=[])

    # 2. 冷启动空桶在预算 >= probe_min_budget_ms 时允许探测并写入真实样本（不死锁）
    d_cold = RequestDeadline.from_budgets(service_budget_ms=1000, clock=lambda: now[0])
    diag_cold: dict[str, Any] = {}
    out_cold = asyncio.run(
        rerank_cross_encoder(
            plan,
            hits,
            limit=3,
            model_gateway=gw,
            reranker_model="bge-reranker-v2",
            request_deadline=d_cold,
            reserve_delivery_ms=120.0,
            diagnostics_sink=diag_cold,
        ),
    )
    assert len(out_cold) == 3
    assert http_calls == 1
    assert diag_cold["window_size"] == 3
    assert diag_cold["workload_score"] > 0
    assert diag_cold["actual_ms"] >= 0.0
    assert "skip_reason" not in diag_cold

    # 3. 触发真实超时 -> 右删失观测 max(elapsed_ms, budget_ms) 记入该分桶（同时写入 Redis 与本地）
    mode[0] = "timeout"
    d_timeout = RequestDeadline.from_budgets(service_budget_ms=320, clock=lambda: now[0])
    diag_timeout: dict[str, Any] = {}
    with pytest.raises(ModelGatewayTimeoutError) as timeout_exc:
        asyncio.run(
            rerank_cross_encoder(
                plan,
                hits,
                limit=3,
                model_gateway=gw,
                reranker_model="bge-reranker-v2",
                request_deadline=d_timeout,
                reserve_delivery_ms=120.0,
                diagnostics_sink=diag_timeout,
            ),
        )
    assert timeout_exc.value.reason == "remote_timeout"
    assert diag_timeout["skip_reason"] == "remote_timeout"
    assert http_calls == 2

    # 再灌入右删失超时样本抬高该分桶 P90 至 800ms
    bucket_keys = list(governor.rerank_admission._local_samples.keys())
    assert len(bucket_keys) == 1
    recorded = asyncio.run(
        governor.record_rerank_observation_async(
            bucket_keys[0],
            latency_ms=120.0,
            is_timeout=True,
            timeout_budget_ms=800.0,
        ),
    )
    assert recorded == pytest.approx(800.0)
    assert fake_redis.lists  # Redis 共享桶已落盘

    # 4. 下一请求剩余精排预算 400ms < 预测 P90 (800ms) -> 必须零远端 HTTP 请求快拒 capacity_rejected
    http_before = http_calls
    d_cap = RequestDeadline.from_budgets(service_budget_ms=520, clock=lambda: now[0])
    diag_cap: dict[str, Any] = {}
    with pytest.raises(ModelGatewayQoSRejectedError) as cap_exc:
        asyncio.run(
            rerank_cross_encoder(
                plan,
                hits,
                limit=3,
                model_gateway=gw,
                reranker_model="bge-reranker-v2",
                request_deadline=d_cap,
                reserve_delivery_ms=120.0,
                diagnostics_sink=diag_cap,
            ),
        )
    assert cap_exc.value.reason == "capacity_rejected"
    assert http_calls == http_before
    assert diag_cap["skip_reason"] == "capacity_rejected"
    assert diag_cap["predicted_ms"] >= 800.0
    assert diag_cap["remaining_budget_ms"] == pytest.approx(400.0)
    assert diag_cap["actual_ms"] == 0.0

    # 5. 剩余预算耗尽 -> 零远端 HTTP 快拒 deadline_exhausted
    d_done = RequestDeadline.from_budgets(service_budget_ms=100, clock=lambda: now[0])
    diag_done: dict[str, Any] = {}
    with pytest.raises(ModelGatewayQoSRejectedError) as done_exc:
        asyncio.run(
            rerank_cross_encoder(
                plan,
                hits,
                limit=3,
                model_gateway=gw,
                reranker_model="bge-reranker-v2",
                request_deadline=d_done,
                reserve_delivery_ms=120.0,
                diagnostics_sink=diag_done,
            ),
        )
    assert done_exc.value.reason == "deadline_exhausted"
    assert http_calls == http_before
    assert diag_done["skip_reason"] == "deadline_exhausted"

    # 6. RERANKER 舱熔断打开 -> 零远端 HTTP 快拒 circuit_open
    for _ in range(5):
        governor.circuit_breaker.record_failure(CircuitCompartment.RERANKER)
    d_cb = RequestDeadline.from_budgets(service_budget_ms=2000, clock=lambda: now[0])
    diag_cb: dict[str, Any] = {}
    with pytest.raises(ModelGatewayQoSRejectedError) as cb_exc:
        asyncio.run(
            rerank_cross_encoder(
                plan,
                hits,
                limit=3,
                model_gateway=gw,
                reranker_model="bge-reranker-v2",
                request_deadline=d_cb,
                reserve_delivery_ms=120.0,
                diagnostics_sink=diag_cb,
            ),
        )
    assert cb_exc.value.reason == "circuit_open"
    assert http_calls == http_before
    assert diag_cb["skip_reason"] == "circuit_open"

    # 7. 冷却到期恢复后，过时高延迟分桶在超过 stale_recovery_seconds 后允许一次有界探测自愈
    governor.circuit_breaker.record_success(CircuitCompartment.RERANKER)
    mode[0] = "ok"
    now[0] += 35.0
    d_heal = RequestDeadline.from_budgets(service_budget_ms=520, clock=lambda: now[0])
    healed = asyncio.run(
        rerank_cross_encoder(
            plan,
            hits,
            limit=3,
            model_gateway=gw,
            reranker_model="bge-reranker-v2",
            request_deadline=d_heal,
            reserve_delivery_ms=120.0,
        ),
    )
    assert len(healed) == 3
    assert http_calls == http_before + 1
    assert math.isfinite(healed[0].score)


# ---------------------------------------------------------------------------
# Audit Remediation Adversarial Tests (P0-01, P1-01, P1-02, P1-03)
# ---------------------------------------------------------------------------


def test_pr35_p0_01_half_open_probe_slot_never_leaks_on_cancel_503_or_400() -> None:
    """P0-01: HALF_OPEN 下外层取消 embeddings、/v1/rerank 返回 503 与返回 400 均不泄漏半开探测槽位，隔离舱可正常恢复。"""
    now = [100.0]
    governor = QoSGovernor(
        semaphore=WeightedLeaseSemaphore(total_capacity=8, reserved_p0=2, reserved_p1=2, clock=lambda: now[0]),
        aimd=WindowedMinRttAimd(initial_window=4, max_window=4, clock=lambda: now[0]),
        circuit_breaker=CompartmentCircuitBreaker(failure_threshold=2, recovery_timeout_seconds=10.0, clock=lambda: now[0]),
        clock=lambda: now[0],
    )

    embed_mode = ["slow"]
    rerank_mode = ["503"]

    class _HalfOpenTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            if request.url.path.endswith("/embeddings"):
                if embed_mode[0] == "slow":
                    await asyncio.sleep(0.5)
                return httpx.Response(200, json={"data": [{"index": 0, "embedding": [0.1] * 8}]})
            if rerank_mode[0] == "503":
                return httpx.Response(503, json={"detail": "overloaded"})
            if rerank_mode[0] == "400":
                return httpx.Response(400, json={"detail": "bad request"})
            body = json.loads(request.content.decode("utf-8"))
            return httpx.Response(
                200,
                json={"results": [{"index": i, "relevance_score": 0.9 - i * 0.1} for i in range(len(body["documents"]))]},
            )

    gw = ModelGatewayClient(
        base_url="http://half-open-audit.internal",
        read_timeout_seconds=5.0,
        rerank_timeout_ms=1500,
        transport=_HalfOpenTransport(),
        qos_governor=governor,
    )

    # 1. EMBEDDING 进入 HALF_OPEN 后被外层 wait_for 取消 -> 槽位必须立即归还，下一次成功探测即可恢复 CLOSED
    governor.circuit_breaker.record_failure(CircuitCompartment.EMBEDDING)
    governor.circuit_breaker.record_failure(CircuitCompartment.EMBEDDING)
    assert governor.circuit_breaker.get_state(CircuitCompartment.EMBEDDING) == CircuitState.OPEN
    now[0] += 11.0
    assert governor.circuit_breaker.get_state(CircuitCompartment.EMBEDDING) == CircuitState.HALF_OPEN

    d_cancel = RequestDeadline.from_budgets(service_budget_ms=80, clock=lambda: now[0])
    vec_cancelled, err_cancelled = asyncio.run(
        _resolve_online_query_dense_vector(
            query="取消半开探测",
            model_gateway=gw,
            embedding_model="bge-m3",
            expected_dim=8,
            request_deadline=d_cancel,
            reserve_delivery_ms=0.0,
        ),
    )
    assert vec_cancelled is None
    assert err_cancelled == "query_embedding_fallback:TimeoutError"
    assert governor.circuit_breaker.get_state(CircuitCompartment.EMBEDDING) == CircuitState.HALF_OPEN
    assert governor.semaphore.snapshot()["active_leases"] == 0

    # 紧接着的新探测必须能拿到半开槽位并成功恢复 CLOSED（证明无死锁）
    embed_mode[0] = "ok"
    d_recover = RequestDeadline.from_budgets(service_budget_ms=1000, clock=lambda: now[0])
    vec_ok, err_ok = asyncio.run(
        _resolve_online_query_dense_vector(
            query="恢复半开探测",
            model_gateway=gw,
            embedding_model="bge-m3",
            expected_dim=8,
            request_deadline=d_recover,
            reserve_delivery_ms=0.0,
        ),
    )
    assert err_ok is None
    assert vec_ok is not None
    assert governor.circuit_breaker.get_state(CircuitCompartment.EMBEDDING) == CircuitState.CLOSED

    # 2. RERANKER 进入 HALF_OPEN 后返回 503 -> 必须立刻切回 OPEN 冷却（不挂死 HALF_OPEN），冷却后再次探测成功恢复 CLOSED
    governor.circuit_breaker.record_failure(CircuitCompartment.RERANKER)
    governor.circuit_breaker.record_failure(CircuitCompartment.RERANKER)
    now[0] += 11.0
    assert governor.circuit_breaker.get_state(CircuitCompartment.RERANKER) == CircuitState.HALF_OPEN

    rerank_mode[0] = "503"
    with pytest.raises(ModelGatewayHTTPError) as exc_503:
        asyncio.run(gw.rerank({"model": "bge", "query": "q", "documents": ["d"]}))
    assert exc_503.value.status_code == 503
    assert governor.circuit_breaker.get_state(CircuitCompartment.RERANKER) == CircuitState.OPEN
    assert governor.semaphore.snapshot()["active_leases"] == 0

    # 冷却期满再次进入 HALF_OPEN，返回 400 -> 不应泄漏 half_open_in_flight，随后的成功探测应能直接恢复 CLOSED
    now[0] += 11.0
    assert governor.circuit_breaker.get_state(CircuitCompartment.RERANKER) == CircuitState.HALF_OPEN
    rerank_mode[0] = "400"
    with pytest.raises(ModelGatewayHTTPError) as exc_400:
        asyncio.run(gw.rerank({"model": "bge", "query": "q", "documents": ["d"]}))
    assert exc_400.value.status_code == 400
    assert governor.circuit_breaker.get_state(CircuitCompartment.RERANKER) == CircuitState.HALF_OPEN
    assert governor.semaphore.snapshot()["active_leases"] == 0

    rerank_mode[0] = "ok"
    recovered = asyncio.run(gw.rerank({"model": "bge", "query": "q", "documents": ["d"]}))
    assert recovered["results"][0]["index"] == 0
    assert governor.circuit_breaker.get_state(CircuitCompartment.RERANKER) == CircuitState.CLOSED


def test_pr35_p1_01_outer_wait_for_never_preempts_inner_rerank_timeout_accounting() -> None:
    """P1-01: node.timeout_ms=150 与 reserve_delivery_ms=0.0 下内层先捕获超时，完整登记右删失样本、熔断计数与 remote_timeout。"""
    c0 = _make_chunk("chk-p101", doc_uid="doc-p101", build_uid="b-p101", chunk_index=0, raw_text="慢精排抢跑压测文档")
    fake_vs = InMemoryHybridVectorStore()
    asyncio.run(index_test_chunks(fake_vs, tenant_id="tenant-pr35", kb_id="kb-pr35", chunks=[c0]))

    async def _hydrate(point_ids: list[str]) -> dict[str, ChunkRecord]:
        by_point = {build_chunk_doc_id(c0.build_uid, c0.chunk_index): c0}
        return {pid: by_point[pid] for pid in point_ids if pid in by_point}

    class _Slow500msTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            del request
            await asyncio.sleep(0.50)
            return httpx.Response(200, json={"results": [{"index": 0, "relevance_score": 0.9}]})

    registry = ensure_builtin_operators_registered()

    # 场景 1: 直接调用 execute_pipeline，节点声明 timeout_ms=150（无 request_deadline），慢网关 500ms
    gov_node = _build_governor(total_capacity=8)
    gw_node = ModelGatewayClient(
        base_url="http://slow-node.internal",
        rerank_timeout_ms=1500,
        transport=_Slow500msTransport(),
        qos_governor=gov_node,
    )
    dag_node: dict[str, Any] = {
        "kind": "retrieve",
        "name": "p101-node-timeout",
        "version": 1,
        "input": "query/v1",
        "nodes": [
            {"id": "plan", "op": "query.analyze@1.0.0", "from": "input"},
            {"id": "seed", "op": "recall.bm25@1.0.0", "from": "plan"},
            {
                "id": "reranked",
                "op": "rank.cross_encoder@1.0.0",
                "from": ["plan", "seed"],
                "timeout_ms": 150,
                "on_unavailable": {"use": "seed"},
            },
        ],
        "output": "reranked",
    }
    compiled_node = compile_pipeline(dag_node, registry=registry)
    handlers_node = build_retrieve_handlers(
        vector_store=fake_vs,
        model_gateway=gw_node,
        reranker_model="bge-reranker-v2",
        evidence_hydrate_callback=_hydrate,
    )
    ctx_node: dict[str, Any] = {"tenant_id": "tenant-pr35", "kb_id": "kb-pr35"}
    out_node, traces_node = asyncio.run(execute_pipeline(compiled_node, "慢精排抢跑压测", handlers=handlers_node, context=ctx_node))
    assert len(out_node) == 1
    trace_node = next(t for t in traces_node if t.node_id == "reranked")
    assert trace_node.status == "fallback"
    assert trace_node.detail["reason"] == "remote_timeout"
    assert ctx_node["_rerank_diagnostics"]["skip_reason"] == "remote_timeout"
    assert sum(len(s) for s in gov_node.rerank_admission._local_samples.values()) >= 1
    assert gov_node.circuit_breaker.snapshot()[CircuitCompartment.RERANKER.value]["failure_count"] >= 1

    # 场景 2: reserve_delivery_ms=0.0 + RequestDeadline(150ms) 下，外层不得抢跑取消内层记账
    gov_zero = _build_governor(total_capacity=8)
    gw_zero = ModelGatewayClient(
        base_url="http://slow-zero-reserve.internal",
        rerank_timeout_ms=1500,
        transport=_Slow500msTransport(),
        qos_governor=gov_zero,
    )
    dag_zero: dict[str, Any] = {
        "kind": "retrieve",
        "name": "p101-zero-reserve",
        "version": 1,
        "input": "query/v1",
        "nodes": [
            {"id": "plan", "op": "query.analyze@1.0.0", "from": "input"},
            {"id": "seed", "op": "recall.bm25@1.0.0", "from": "plan"},
            {
                "id": "reranked",
                "op": "rank.cross_encoder@1.0.0",
                "from": ["plan", "seed"],
                "on_unavailable": {"use": "seed"},
            },
        ],
        "output": "reranked",
    }
    compiled_zero = compile_pipeline(dag_zero, registry=registry)
    handlers_zero = build_retrieve_handlers(
        vector_store=fake_vs,
        model_gateway=gw_zero,
        reranker_model="bge-reranker-v2",
        evidence_hydrate_callback=_hydrate,
    )
    ctx_zero: dict[str, Any] = {
        "tenant_id": "tenant-pr35",
        "kb_id": "kb-pr35",
        "request_deadline": RequestDeadline.from_budgets(service_budget_ms=150),
        "retrieve_delivery_reserve_ms": 0.0,
    }
    out_zero, traces_zero = asyncio.run(execute_pipeline(compiled_zero, "慢精排抢跑压测", handlers=handlers_zero, context=ctx_zero))
    assert len(out_zero) == 1
    trace_zero = next(t for t in traces_zero if t.node_id == "reranked")
    assert trace_zero.status == "fallback"
    assert trace_zero.detail["reason"] == "remote_timeout"
    assert ctx_zero["_rerank_diagnostics"]["skip_reason"] == "remote_timeout"
    assert sum(len(s) for s in gov_zero.rerank_admission._local_samples.values()) >= 1
    assert gov_zero.circuit_breaker.snapshot()[CircuitCompartment.RERANKER.value]["failure_count"] >= 1


def test_pr35_p1_02_fast_recovery_and_cross_worker_redis_pttl_age_and_snapshot() -> None:
    """P1-02: 陈旧恢复探测成功后立即收敛放行；跨 Worker 首次读 Redis 由 PTTL 反推真实桶龄且快照可见共享桶。"""
    now = [500.0]

    class _SharedRedis:
        def __init__(self) -> None:
            self.lists: dict[str, list[str]] = {}
            self.expires_at: dict[str, float] = {}

        async def eval(self, script: str, numkeys: int, *args: Any) -> Any:
            assert numkeys == 1
            key = str(args[0])
            if "PTTL" in script:
                max_len = int(args[1])
                if key not in self.lists:
                    return [-2, []]
                exp = self.expires_at[key]
                pttl_ms = max(1, int((exp - now[0]) * 1000.0))
                return [pttl_ms, list(self.lists[key][:max_len])]
            sample = str(args[1])
            max_len = int(args[2])
            ttl_seconds = float(args[3])
            reset_bucket = str(args[4]) if len(args) > 4 else "0"
            if reset_bucket == "1":
                self.lists.pop(key, None)
            bucket = self.lists.setdefault(key, [])
            bucket.insert(0, sample)
            del bucket[max_len:]
            self.expires_at[key] = now[0] + ttl_seconds
            return list(bucket)

        async def scan_iter(self, match: str = "*") -> Any:
            prefix = match[:-1] if match.endswith("*") else match
            for key in list(self.lists.keys()):
                if key.startswith(prefix):
                    yield key

        async def time(self) -> tuple[int, int]:
            return (int(now[0]), 0)

    shared_redis = _SharedRedis()

    def _new_worker_governor() -> QoSGovernor:
        gov = QoSGovernor(
            semaphore=WeightedLeaseSemaphore(total_capacity=8, reserved_p0=2, reserved_p1=2, clock=lambda: now[0]),
            aimd=WindowedMinRttAimd(initial_window=4, max_window=4, clock=lambda: now[0]),
            circuit_breaker=CompartmentCircuitBreaker(failure_threshold=10, recovery_timeout_seconds=10.0, clock=lambda: now[0]),
            redis_client=shared_redis,
            clock=lambda: now[0],
        )
        gov.semaphore._redis = None
        gov.aimd._redis = None
        return gov

    # 1. Worker A 写入 5 条 1501.2ms 超时样本
    worker_a = _new_worker_governor()
    bucket = ("bge-reranker-v2", "c8", "l256")
    for _ in range(5):
        asyncio.run(worker_a.record_rerank_observation_async(bucket, latency_ms=1501.2, is_timeout=True, timeout_budget_ms=1501.2))

    # 推进 60s（> stale_recovery_seconds=30s），模拟全新进程 Worker B 首次读取共享 Redis
    now[0] += 60.0
    worker_b = _new_worker_governor()

    # Worker B 首次调用 snapshot_metrics_async 即可看见 Worker A 写入的共享分桶
    async_snap = asyncio.run(worker_b.snapshot_metrics_async())
    assert "bge-reranker-v2|c8|l256" in async_snap["rerank_admission"]["buckets"]
    assert async_snap["rerank_admission"]["buckets"]["bge-reranker-v2|c8|l256"]["p90_ms"] == pytest.approx(1501.2)
    assert "bge-reranker-v2|c8|l256" in worker_b.snapshot_metrics()["rerank_admission"]["buckets"]

    # Worker B 通过 PTTL 反推真实桶龄为 60s >= 30s，必须立即放行 1 次恢复探测（而非误刷为 now 再封 30s）
    http_calls = 0

    class _Fast40msTransport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            nonlocal http_calls
            http_calls += 1
            now[0] += 0.04  # 模拟 40ms 健康响应
            body = json.loads(request.content.decode("utf-8"))
            return httpx.Response(
                200,
                json={"results": [{"index": i, "relevance_score": 0.9 - i * 0.1} for i in range(len(body["documents"]))]},
            )

    gw_b = ModelGatewayClient(
        base_url="http://rerank-fast-recovery.internal",
        rerank_timeout_ms=1500,
        transport=_Fast40msTransport(),
        qos_governor=worker_b,
    )
    probe_deadline = RequestDeadline.from_budgets(service_budget_ms=620, clock=lambda: now[0])
    probe_res = asyncio.run(
        gw_b.rerank(
            {"model": "bge-reranker-v2", "query": "q", "documents": ["d"]},
            request_deadline=probe_deadline,
            reserve_delivery_ms=120.0,
            workload_bucket=bucket,
            workload_score=100.0,
        ),
    )
    assert probe_res["results"][0]["index"] == 0
    assert http_calls == 1

    # 恢复探测成功后，陈旧超时样本已重置，紧接着的请求（无需再等 30s）必须立即放行
    follow_deadline = RequestDeadline.from_budgets(service_budget_ms=620, clock=lambda: now[0])
    follow_res = asyncio.run(
        gw_b.rerank(
            {"model": "bge-reranker-v2", "query": "q", "documents": ["d"]},
            request_deadline=follow_deadline,
            reserve_delivery_ms=120.0,
            workload_bucket=bucket,
            workload_score=100.0,
        ),
    )
    assert follow_res["results"][0]["index"] == 0
    assert http_calls == 2
    assert worker_b.rerank_admission.snapshot()["buckets"]["bge-reranker-v2|c8|l256"]["p90_ms"] == pytest.approx(40.0)


def test_pr35_p1_03_http_200_truncated_json_classified_as_invalid_response() -> None:
    """P1-03: HTTP 200 返回截断非法 JSON 时抛 RerankInvalidResponseError、记录 invalid_response 并整批原子降级。"""

    def _truncated_handler(request: httpx.Request) -> httpx.Response:
        del request
        return httpx.Response(200, content=b'{"results": [{"index": 0', headers={"content-type": "application/json"})

    gw = ModelGatewayClient(base_url="http://rerank-truncated.internal", transport=httpx.MockTransport(_truncated_handler))
    c0 = _make_chunk("chk-trunc-0", doc_uid="doc-t0", build_uid="b-t0", chunk_index=0, raw_text="截断测试条款零")
    c1 = _make_chunk("chk-trunc-1", doc_uid="doc-t1", build_uid="b-t1", chunk_index=1, raw_text="截断测试条款一")
    hits = [_make_hit(c0, score=0.9), _make_hit(c1, score=0.7)]
    plan = QueryPlan(raw_query="截断测试条款", expanded_terms=[])

    diag: dict[str, Any] = {}
    with pytest.raises(RerankInvalidResponseError) as exc_info:
        asyncio.run(rerank_cross_encoder(plan, hits, limit=2, model_gateway=gw, diagnostics_sink=diag))
    assert exc_info.value.reason == "invalid_response"
    assert diag["skip_reason"] == "invalid_response"
    assert diag["actual_ms"] >= 0.0

    # DAG 端到端整批降级验证
    registry = ensure_builtin_operators_registered()
    dag: dict[str, Any] = {
        "kind": "retrieve",
        "name": "p103-truncated-json-fallback",
        "version": 1,
        "input": "query/v1",
        "nodes": [
            {"id": "plan", "op": "query.analyze@1.0.0", "from": "input"},
            {"id": "seed", "op": "recall.bm25@1.0.0", "from": "plan"},
            {
                "id": "reranked",
                "op": "rank.cross_encoder@1.0.0",
                "from": ["plan", "seed"],
                "on_unavailable": {"use": "seed"},
            },
        ],
        "output": "reranked",
    }
    compiled = compile_pipeline(dag, registry=registry)
    fake_vs = InMemoryHybridVectorStore()
    asyncio.run(index_test_chunks(fake_vs, tenant_id="tenant-pr35", kb_id="kb-pr35", chunks=[c0, c1]))

    async def _hydrate(point_ids: list[str]) -> dict[str, ChunkRecord]:
        by_point = {build_chunk_doc_id(c.build_uid, c.chunk_index): c for c in (c0, c1)}
        return {pid: by_point[pid] for pid in point_ids if pid in by_point}

    handlers = build_retrieve_handlers(vector_store=fake_vs, model_gateway=gw, evidence_hydrate_callback=_hydrate)
    ctx: dict[str, Any] = {"tenant_id": "tenant-pr35", "kb_id": "kb-pr35"}
    out_hits, traces = asyncio.run(execute_pipeline(compiled, "截断测试条款", handlers=handlers, context=ctx))
    assert len(out_hits) == 2
    assert all("cross_encoder" not in h.channel_scores for h in out_hits)
    rerank_trace = next(t for t in traces if t.node_id == "reranked")
    assert rerank_trace.status == "fallback"
    assert rerank_trace.detail["reason"] == "invalid_response"
    assert ctx["_rerank_diagnostics"]["skip_reason"] == "invalid_response"
