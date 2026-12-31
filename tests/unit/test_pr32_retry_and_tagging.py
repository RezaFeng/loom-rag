# -*- coding: utf-8 -*-
"""PR32 Stage 1A & 1B 单元测试：异常链保留与 6 级路由、LLM 打标配置/缓存隔离/降级策略与检查点指标持久化。"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import httpx
import pytest
from sqlalchemy import select

from app.components.parsing.context import IngestRuntimeDeps
from app.components.parsing.tagging import make_tag_skeleton_handler
from app.core.config import BaseConfig
from app.core.custom_exception import CustomException, QoSDeferred, QoSWeightError
from app.core.enums import IngestRunStatus, QoSPriority
from app.db import session as db_session
from app.documents.tagging import (
    InMemorySkeletonTagCache,
    TaxonomyTagSpec,
    tag_document_with_llm_skeleton,
)
from app.documents.window_runner import RunCancelledError
from app.integrations.model_gateway import ModelGatewayClient, ModelGatewayHTTPError
from app.integrations.storage import RustFSClient
from app.models.document import KbIngestRun
from app.pipelines.compiler import compile_pipeline
from app.pipelines.contracts import ChunkRecord, DOMNode, UnifiedDOM
from app.pipelines.executor import execute_pipeline
from app.services.ingestion.worker_runner import (
    PermanentIngestError,
    TransientIngestError,
    WorkerFencedError,
    classify_worker_exception,
    extract_checkpoint_tagging_metrics,
    merge_checkpoint_vision_metrics,
    resolve_llm_tagging_model_name,
    run_ingest_worker_job,
)
from tests.fakes import InMemoryHybridVectorStore, deterministic_unit_vector
from tests.ingest_support import submit_with_test_worker


def _sample_pool() -> list[TaxonomyTagSpec]:
    return [
        TaxonomyTagSpec(dimension="doc_type", canonical_name="操作手册", match_hints=("操作手册",)),
        TaxonomyTagSpec(dimension="doc_type", canonical_name="管理制度", match_hints=("管理制度",)),
        TaxonomyTagSpec(dimension="org_domain", canonical_name="信息安全", match_hints=("信息安全", "安全审计")),
        TaxonomyTagSpec(dimension="org_domain", canonical_name="运维管理", match_hints=("运维管理", "容灾")),
    ]


def _make_gateway(handler: Any, *, base_url: str = "http://gateway-a.internal") -> ModelGatewayClient:
    return ModelGatewayClient(
        base_url=base_url,
        transport=httpx.MockTransport(handler),
    )


def _ok_llm_response(domain: str = "信息安全", doc_type: str = "管理制度") -> httpx.Response:
    return httpx.Response(
        200,
        json={
            "choices": [
                {
                    "message": {
                        "content": json.dumps(
                            {"doc_type": [doc_type], "org_domain": [domain]},
                            ensure_ascii=False,
                        ),
                    },
                },
            ],
        },
    )


# ---------------------------------------------------------------------------
# Stage 1A: Executor __cause__ preservation & 6-tier strict routing
# ---------------------------------------------------------------------------


def test_executor_preserves_cause_chain_when_unwrapping_pipeline_runtime_error() -> None:
    """execute_pipeline 解包 PipelineRuntimeError 时必须保留原始 __cause__ 链。"""
    from app.components.builtin import ensure_builtin_operators_registered
    from app.pipelines.templates import DEFAULT_TEXT_INGEST_PIPELINE

    ensure_builtin_operators_registered()
    compiled = compile_pipeline(DEFAULT_TEXT_INGEST_PIPELINE)
    first_op = compiled.nodes[compiled.layers[0][0]].op
    root_qos = QoSDeferred("bulk_paused", 37)

    async def _failing_handler(_node_input: Any, _params: dict[str, Any], _ctx: dict[str, Any]) -> Any:
        raise root_qos

    async def _run() -> None:
        with pytest.raises(CustomException) as exc_info:
            await execute_pipeline(
                compiled=compiled,
                initial_input="dummy",
                handlers={first_op: _failing_handler},
            )
        caught = exc_info.value
        assert caught.__cause__ is root_qos
        route = classify_worker_exception(caught)
        assert route.kind == "qos_deferred"
        assert route.reason == "bulk_paused"
        assert route.error_code == "QOS_BULK_PAUSED"
        assert route.retry_delay_seconds == 37

    asyncio.run(_run())


def test_classify_worker_exception_strict_six_tier_priority_and_cycle_guard() -> None:
    """验证 6 级严格优先级、环路保护、全部 8 种 QoSDeferred reason 与 HTTP 4xx/5xx 分类。"""
    # Cycle guard: self-referential / mutual __cause__ must terminate cleanly
    cyc_a = RuntimeError("cycle-a")
    cyc_b = RuntimeError("cycle-b")
    cyc_a.__cause__ = cyc_b
    cyc_b.__cause__ = cyc_a
    assert classify_worker_exception(cyc_a).kind == "unhandled"

    # Tier 1 > Tier 2 > Tier 3 > Tier 4 > Tier 5 > Tier 6
    cancel_wrapped = TransientIngestError("TMP", "wrapped")
    cancel_wrapped.__cause__ = WorkerFencedError("stale")
    cancel_wrapped.__cause__.__cause__ = RunCancelledError("user cancelled")
    assert classify_worker_exception(cancel_wrapped).kind == "cancelled"

    async_cancel_wrapped = CustomException(status_code=500, detail="node failed")
    async_cancel_wrapped.__cause__ = asyncio.CancelledError("task cancelled")
    assert classify_worker_exception(async_cancel_wrapped).kind == "coro_cancelled"

    fenced_wrapped = TransientIngestError("TMP", "wrapped")
    fenced_wrapped.__cause__ = QoSDeferred("pool_capacity", 10)
    fenced_wrapped.__cause__.__cause__ = WorkerFencedError("epoch_mismatch")
    fenced_route = classify_worker_exception(fenced_wrapped)
    assert fenced_route.kind == "fenced"
    assert fenced_route.reason == "epoch_mismatch"

    weight_wrapped = CustomException(status_code=500, detail="node failed")
    weight_wrapped.__cause__ = QoSDeferred("pool_capacity", 5)
    weight_wrapped.__cause__.__cause__ = QoSWeightError("weight=10 > max=8")
    weight_route = classify_worker_exception(weight_wrapped)
    assert weight_route.kind == "qos_weight"
    assert weight_route.error_code == "QOS_WEIGHT_EXCEEDS_CAPACITY"

    # All 8 QoSDeferred reasons preserved with exact retry_after_seconds
    all_8_reasons = [
        ("pool_capacity", 7),
        ("upstream_throttle", 12),
        ("pool_cooldown", 19),
        ("pool_circuit_open", 30),
        ("bulk_paused", 15),
        ("bulk_schedule", 25),
        ("redis_unavailable", 5),
        ("pool_recovery", 44),
    ]
    for reason, retry_after in all_8_reasons:
        wrapped = CustomException(status_code=500, detail="pipeline failed", custom_code=50022)
        wrapped.__cause__ = QoSDeferred(reason, retry_after)
        route = classify_worker_exception(wrapped)
        assert route.kind == "qos_deferred", reason
        assert route.reason == reason
        assert route.error_code == f"QOS_{reason.upper()}"
        assert route.retry_delay_seconds == retry_after

    # Tier 5: transient errors
    for transient_exc in [
        TransientIngestError("VECTOR_STORE_UNAVAILABLE", "down", retry_delay_seconds=18),
        TimeoutError("timed out"),
        httpx.ReadTimeout("read timeout"),
        httpx.ConnectError("conn refused"),
        ConnectionResetError("reset by peer"),
    ]:
        wrapped = CustomException(status_code=500, detail="node failed")
        wrapped.__cause__ = transient_exc
        route = classify_worker_exception(wrapped)
        assert route.kind == "transient", type(transient_exc).__name__

    req = httpx.Request("POST", "http://gateway.internal/v1/chat/completions")
    for status in (408, 429, 500, 502, 503, 504):
        for upstream_exc in (
            ModelGatewayHTTPError(status, f"status {status}"),
            httpx.HTTPStatusError(f"http {status}", request=req, response=httpx.Response(status, request=req)),
        ):
            wrapped = CustomException(status_code=500, detail="node failed", custom_code=50022)
            wrapped.__cause__ = upstream_exc
            route = classify_worker_exception(wrapped)
            assert route.kind == "transient", (status, type(upstream_exc).__name__)
            assert route.error_code == f"UPSTREAM_HTTP_{status}"

    # Tier 6: permanent upstream HTTP 400, 401, 403, 404, 422 -> permanent_http (FAILED, never RETRY_WAIT)
    for status in (400, 401, 403, 404, 422):
        for upstream_exc in (
            ModelGatewayHTTPError(status, f"status {status}"),
            httpx.HTTPStatusError(f"http {status}", request=req, response=httpx.Response(status, request=req)),
        ):
            wrapped = CustomException(status_code=500, detail="node failed", custom_code=50022)
            wrapped.__cause__ = upstream_exc
            route = classify_worker_exception(wrapped)
            assert route.kind == "permanent_http", (status, type(upstream_exc).__name__)
            assert route.error_code == f"UPSTREAM_HTTP_{status}"

    # PermanentIngestError -> permanent
    assert classify_worker_exception(PermanentIngestError("BAD_DOC", "corrupt")).kind == "permanent"


# ---------------------------------------------------------------------------
# Stage 1B: Config resolution, cache isolation, model_name, fallback policy
# ---------------------------------------------------------------------------


def test_model_llm_tagging_name_resolution_no_fake_sentinel() -> None:
    """MODEL_LLM_TAGGING_NAME 优先于 MODEL_LLM_NAME，两者皆空时返回空串且不产生虚假占位名。"""
    cfg_both = BaseConfig(MODEL_LLM_TAGGING_NAME="qwen-tagger", MODEL_LLM_NAME="qwen-base")
    assert resolve_llm_tagging_model_name(cfg_both) == "qwen-tagger"

    cfg_fallback = BaseConfig(MODEL_LLM_TAGGING_NAME="", MODEL_LLM_NAME="qwen-base")
    assert resolve_llm_tagging_model_name(cfg_fallback) == "qwen-base"

    cfg_empty = BaseConfig(MODEL_LLM_TAGGING_NAME="  ", MODEL_LLM_NAME="  ")
    assert resolve_llm_tagging_model_name(cfg_empty) == ""


def test_skeleton_cache_isolation_across_all_dimensions_and_bypass_when_disabled() -> None:
    """缓存按 (tenant_id, kb_id, gateway_base_url, effective_model_name, pool_digest, template_hash) 隔离，且禁用/未配置时绕过缓存。"""
    pool_a = _sample_pool()
    pool_b = [*pool_a, TaxonomyTagSpec(dimension="org_domain", canonical_name="数据合规", match_hints=("数据合规",))]
    shared_cache = InMemorySkeletonTagCache(max_entries=32)
    call_counter = 0

    def _handler(request: httpx.Request) -> httpx.Response:
        nonlocal call_counter
        call_counter += 1
        body = json.loads(request.content.decode("utf-8"))
        # Echo model choice via org_domain so we can distinguish calls
        domain = "信息安全" if call_counter % 2 == 1 else "运维管理"
        assert body["model"] != ""
        return _ok_llm_response(domain=domain)

    async def _run() -> None:
        gw_a = _make_gateway(_handler, base_url="http://gw-a.internal")
        gw_b = _make_gateway(_handler, base_url="http://gw-b.internal")
        try:
            headings = ["1. 适用范围", "2. 权限审计"]
            # Base call populates cache
            r1 = await tag_document_with_llm_skeleton(
                title="安全规范",
                headings=headings,
                tenant_id="t1",
                kb_id="kb1",
                taxonomy_pool=pool_a,
                model_gateway=gw_a,
                model_name="qwen-tag-v1",
                cache=shared_cache,
            )
            assert r1.source == "llm_skeleton"
            assert r1.cache_hit is False
            assert r1.model_name == "qwen-tag-v1"
            assert call_counter == 1

            # Exact same 6-tuple -> cache hit with model_name populated
            r1_hit = await tag_document_with_llm_skeleton(
                title="安全规范修订版",
                headings=headings,
                tenant_id="t1",
                kb_id="kb1",
                taxonomy_pool=pool_a,
                model_gateway=gw_a,
                model_name="qwen-tag-v1",
                cache=shared_cache,
            )
            assert r1_hit.source == "llm_skeleton_cache"
            assert r1_hit.cache_hit is True
            assert r1_hit.model_name == "qwen-tag-v1"
            assert call_counter == 1

            # Disabled/unconfigured (gateway=None) MUST bypass cache and return rule_fallback with model_name=None
            r_no_gw = await tag_document_with_llm_skeleton(
                title="安全规范",
                headings=headings,
                tenant_id="t1",
                kb_id="kb1",
                taxonomy_pool=pool_a,
                model_gateway=None,
                model_name="qwen-tag-v1",
                cache=shared_cache,
            )
            assert r_no_gw.source == "rule_fallback"
            assert r_no_gw.cache_hit is False
            assert r_no_gw.model_name is None
            assert r_no_gw.fallback_reason == "model_gateway_unconfigured"

            # Empty model_name MUST bypass cache and return rule_fallback with model_name=None
            r_no_model = await tag_document_with_llm_skeleton(
                title="安全规范",
                headings=headings,
                tenant_id="t1",
                kb_id="kb1",
                taxonomy_pool=pool_a,
                model_gateway=gw_a,
                model_name="",
                cache=shared_cache,
            )
            assert r_no_model.source == "rule_fallback"
            assert r_no_model.cache_hit is False
            assert r_no_model.model_name is None
            assert r_no_model.fallback_reason == "model_name_unconfigured"
            assert call_counter == 1

            # Vary each of the 6 isolation dimensions -> each MUST miss cache and invoke LLM
            # 1. tenant_id
            r_tenant = await tag_document_with_llm_skeleton(
                title="安全规范",
                headings=headings,
                tenant_id="t2",
                kb_id="kb1",
                taxonomy_pool=pool_a,
                model_gateway=gw_a,
                model_name="qwen-tag-v1",
                cache=shared_cache,
            )
            assert r_tenant.cache_hit is False
            assert call_counter == 2

            # 2. kb_id
            r_kb = await tag_document_with_llm_skeleton(
                title="安全规范",
                headings=headings,
                tenant_id="t1",
                kb_id="kb2",
                taxonomy_pool=pool_a,
                model_gateway=gw_a,
                model_name="qwen-tag-v1",
                cache=shared_cache,
            )
            assert r_kb.cache_hit is False
            assert call_counter == 3

            # 3. gateway_base_url
            r_gw = await tag_document_with_llm_skeleton(
                title="安全规范",
                headings=headings,
                tenant_id="t1",
                kb_id="kb1",
                taxonomy_pool=pool_a,
                model_gateway=gw_b,
                model_name="qwen-tag-v1",
                cache=shared_cache,
            )
            assert r_gw.cache_hit is False
            assert call_counter == 4

            # 4. effective_model_name
            r_model = await tag_document_with_llm_skeleton(
                title="安全规范",
                headings=headings,
                tenant_id="t1",
                kb_id="kb1",
                taxonomy_pool=pool_a,
                model_gateway=gw_a,
                model_name="qwen-tag-v2",
                cache=shared_cache,
            )
            assert r_model.cache_hit is False
            assert r_model.model_name == "qwen-tag-v2"
            assert call_counter == 5

            # 5. pool_digest
            r_pool = await tag_document_with_llm_skeleton(
                title="安全规范",
                headings=headings,
                tenant_id="t1",
                kb_id="kb1",
                taxonomy_pool=pool_b,
                model_gateway=gw_a,
                model_name="qwen-tag-v1",
                cache=shared_cache,
            )
            assert r_pool.cache_hit is False
            assert call_counter == 6

            # 6. template_hash
            r_tpl = await tag_document_with_llm_skeleton(
                title="安全规范",
                headings=["1. 架构总览", "2. 灾备演练"],
                tenant_id="t1",
                kb_id="kb1",
                taxonomy_pool=pool_a,
                model_gateway=gw_a,
                model_name="qwen-tag-v1",
                cache=shared_cache,
            )
            assert r_tpl.cache_hit is False
            assert call_counter == 7
        finally:
            await gw_a.close()
            await gw_b.close()

    asyncio.run(_run())


def test_optional_tagging_fallback_vs_reraise_policy() -> None:
    """可选打标仅在 4 种短暂 QoSDeferred/超时/传输/临时HTTP/解析异常时回退规则；治理冻结/权重/取消/围栏/永久4xx 必须重抛。"""
    pool = _sample_pool()

    class _ErrorGateway:
        base_url = "http://gateway.internal"

        def __init__(self, exc: BaseException | None = None, response: dict[str, Any] | None = None) -> None:
            self._exc = exc
            self._response = response

        async def chat_completions(
            self,
            payload: dict[str, Any],
            priority: QoSPriority | str = QoSPriority.P2_BULK,
            timeout_seconds: float | None = None,
        ) -> dict[str, Any]:
            del payload, priority, timeout_seconds
            if self._exc is not None:
                raise self._exc
            return self._response or {}

    async def _run() -> None:
        # 1) 4 transient QoSDeferred reasons -> fallback to rules
        for reason in ("pool_capacity", "upstream_throttle", "pool_cooldown", "pool_circuit_open"):
            gw = _ErrorGateway(QoSDeferred(reason, 9))
            res = await tag_document_with_llm_skeleton(
                title="信息安全操作手册",
                headings=["1. 安全审计"],
                taxonomy_pool=pool,
                model_gateway=gw,
                model_name="qwen-tag",
                cache=InMemorySkeletonTagCache(),
            )
            assert res.source == "rule_fallback", reason
            assert res.degraded is True
            assert res.model_name is None
            assert res.fallback_reason == f"qos_deferred:{reason}"
            assert "信息安全" in res.document_tags["org_domain"]

        # 2) Timeout / transport / connection / transient HTTP / bad JSON -> fallback to rules
        req = httpx.Request("POST", "http://gateway.internal/v1/chat/completions")
        transient_errors: list[BaseException] = [
            TimeoutError("timeout"),
            httpx.ReadTimeout("read timeout"),
            httpx.ConnectError("connect error"),
            ConnectionError("conn broken"),
            ModelGatewayHTTPError(408, "timeout"),
            ModelGatewayHTTPError(429, "rate limit"),
            ModelGatewayHTTPError(500, "ise"),
            ModelGatewayHTTPError(502, "bad gw"),
            ModelGatewayHTTPError(503, "unavail"),
            ModelGatewayHTTPError(504, "gw timeout"),
            httpx.HTTPStatusError("503", request=req, response=httpx.Response(503, request=req)),
        ]
        for err in transient_errors:
            gw = _ErrorGateway(err)
            res = await tag_document_with_llm_skeleton(
                title="信息安全操作手册",
                headings=["1. 安全审计"],
                taxonomy_pool=pool,
                model_gateway=gw,
                model_name="qwen-tag",
                cache=InMemorySkeletonTagCache(),
            )
            assert res.source == "rule_fallback", type(err).__name__
            assert res.degraded is True
            assert res.model_name is None

        # Bad JSON from LLM -> fallback to rules
        bad_json_gw = _ErrorGateway(response={"choices": [{"message": {"content": "NOT_JSON!!!"}}]})
        res_bad_json = await tag_document_with_llm_skeleton(
            title="信息安全操作手册",
            headings=["1. 安全审计"],
            taxonomy_pool=pool,
            model_gateway=bad_json_gw,
            model_name="qwen-tag",
            cache=InMemorySkeletonTagCache(),
        )
        assert res_bad_json.source == "rule_fallback"
        assert res_bad_json.degraded is True
        assert res_bad_json.model_name is None

        # 3) 4 governance/freeze QoSDeferred reasons + unknown QoSDeferred -> MUST RE-RAISE
        for reason in ("bulk_paused", "bulk_schedule", "redis_unavailable", "pool_recovery", "unknown_freeze"):
            gw = _ErrorGateway(QoSDeferred(reason, 15))
            with pytest.raises(QoSDeferred) as exc_info:
                await tag_document_with_llm_skeleton(
                    title="信息安全操作手册",
                    headings=["1. 安全审计"],
                    taxonomy_pool=pool,
                    model_gateway=gw,
                    model_name="qwen-tag",
                    cache=InMemorySkeletonTagCache(),
                )
            assert exc_info.value.reason == reason

        # 4) QoSWeightError, RunCancelledError, asyncio.CancelledError, WorkerFencedError -> MUST RE-RAISE
        for must_raise in (
            QoSWeightError("weight exceeds pool"),
            RunCancelledError("cancelled"),
            asyncio.CancelledError("async cancelled"),
            WorkerFencedError("fenced"),
        ):
            gw = _ErrorGateway(must_raise)
            with pytest.raises(type(must_raise)):
                await tag_document_with_llm_skeleton(
                    title="信息安全操作手册",
                    headings=["1. 安全审计"],
                    taxonomy_pool=pool,
                    model_gateway=gw,
                    model_name="qwen-tag",
                    cache=InMemorySkeletonTagCache(),
                )

        # 5) Permanent HTTP 400, 401, 403, 404, 422 -> MUST RE-RAISE
        for status in (400, 401, 403, 404, 422):
            gw_mg = _ErrorGateway(ModelGatewayHTTPError(status, f"http {status}"))
            with pytest.raises(ModelGatewayHTTPError) as exc_mg:
                await tag_document_with_llm_skeleton(
                    title="信息安全操作手册",
                    headings=["1. 安全审计"],
                    taxonomy_pool=pool,
                    model_gateway=gw_mg,
                    model_name="qwen-tag",
                    cache=InMemorySkeletonTagCache(),
                )
            assert exc_mg.value.status_code == status

            gw_httpx = _ErrorGateway(httpx.HTTPStatusError(f"http {status}", request=req, response=httpx.Response(status, request=req)))
            with pytest.raises(httpx.HTTPStatusError) as exc_httpx:
                await tag_document_with_llm_skeleton(
                    title="信息安全操作手册",
                    headings=["1. 安全审计"],
                    taxonomy_pool=pool,
                    model_gateway=gw_httpx,
                    model_name="qwen-tag",
                    cache=InMemorySkeletonTagCache(),
                )
            assert exc_httpx.value.response.status_code == status

    asyncio.run(_run())


def test_tag_skeleton_operator_records_model_name_and_ignores_fake_default() -> None:
    """tag.skeleton 算子写入 dom.metrics['tagging']['model_name']，且屏蔽 specs 中的 llm-tagging-default 占位符。"""
    pool = _sample_pool()

    def _make_dom_and_chunks() -> tuple[UnifiedDOM, list[ChunkRecord]]:
        dom = UnifiedDOM(
            doc_title="企业信息安全管理制度",
            std_series_key=None,
            std_year=None,
            is_draft=False,
            root_nodes=[
                DOMNode(node_id="h1", parent_id=None, kind="heading", level=1, title="1. 安全审计", text="安全审计员核查日志"),
            ],
        )
        chunks = [
            ChunkRecord(
                chunk_uid="c1",
                tenant_id="t1",
                kb_id="kb1",
                doc_uid="d1",
                doc_version=1,
                build_uid="b1",
                chunk_index=0,
                node_id="h1",
                parent_node_id=None,
                doc_title="企业信息安全管理制度",
                heading_path="1. 安全审计",
                chunk_text="安全审计员核查日志",
                raw_text="安全审计员核查日志",
                page_start=1,
                std_code=None,
                doc_year=None,
                tag_facets=[],
                prov_boxes=[],
                token_count=10,
            ),
        ]
        return dom, chunks

    async def _run() -> None:
        gw = _make_gateway(lambda _req: _ok_llm_response())
        try:
            # Case A: specs default "llm-tagging-default" + empty ctx_model_name -> rule-only, model_name=None
            dom_a, chunks_a = _make_dom_and_chunks()
            deps_a = IngestRuntimeDeps(
                tenant_id="t1",
                kb_id="kb1",
                doc_uid="d1",
                doc_version=1,
                build_uid="b1",
                doc_title="企业信息安全管理制度",
                taxonomy_pool_port=lambda _ctx: pool,
                tag_gateway=gw,
            )
            handler_a = make_tag_skeleton_handler(deps_a)
            ctx_a: dict[str, Any] = {"llm_tagging_enabled": True, "llm_tagging_model_name": ""}
            await handler_a([dom_a, chunks_a], {"enable_llm": True, "model_name": "llm-tagging-default"}, ctx_a)
            assert dom_a.metrics["tagging"]["llm_used"] is False
            assert dom_a.metrics["tagging"]["model_name"] is None
            assert ctx_a["_tagging_metrics"]["model_name"] is None

            # Case B: real model_name in context -> live LLM call records model_name in dom.metrics["tagging"]
            dom_b, chunks_b = _make_dom_and_chunks()
            ctx_b: dict[str, Any] = {"llm_tagging_enabled": True, "llm_tagging_model_name": "qwen-tagger-prod"}
            await handler_a([dom_b, chunks_b], {"enable_llm": True, "model_name": "llm-tagging-default"}, ctx_b)
            assert dom_b.metrics["tagging"]["llm_used"] is True
            assert dom_b.metrics["tagging"]["model_name"] == "qwen-tagger-prod"
            assert ctx_b["_tagging_metrics"]["model_name"] == "qwen-tagger-prod"
        finally:
            await gw.close()

    asyncio.run(_run())


def test_checkpoint_metrics_merge_vision_figure_and_extract_tagging() -> None:
    """vision_figure 指标（含 WMF/图表字段）合并入 checkpoint_json['vision_metrics'] 且保留 vision_page 字段。"""
    dom = UnifiedDOM(
        doc_title="测试文档",
        std_series_key=None,
        std_year=None,
        is_draft=False,
        root_nodes=[],
        metrics={
            "vision_page": {"vision_pages_total": 4, "resolved_pages": 4},
            "vision_figure": {
                "element_candidates_total": 5,
                "element_resolved_total": 3,
                "element_filtered_decorative": 2,
                "wmf_converted_total": 1,
            },
            "tagging": {
                "applied": True,
                "llm_used": True,
                "model_name": "qwen-tag-prod",
                "document_tag_count": 3,
                "tagged_sections": 2,
            },
        },
    )
    exec_ctx = {
        "_vision_metrics": {"vision_pages_total": 4, "resolved_pages": 4, "provider_calls": 2},
    }
    merged_vision = merge_checkpoint_vision_metrics(dom, exec_ctx)
    assert merged_vision["vision_pages_total"] == 4
    assert merged_vision["resolved_pages"] == 4
    assert merged_vision["provider_calls"] == 2
    assert merged_vision["element_candidates_total"] == 5
    assert merged_vision["element_resolved_total"] == 3
    assert merged_vision["element_filtered_decorative"] == 2
    assert merged_vision["wmf_converted_total"] == 1

    tagging_metrics = extract_checkpoint_tagging_metrics(dom, exec_ctx)
    assert tagging_metrics["model_name"] == "qwen-tag-prod"
    assert tagging_metrics["llm_used"] is True


def test_worker_runner_persists_tagging_and_vision_figure_metrics_and_routes_wrapped_errors(
    isolated_db: Path,
    isolated_rustfs_local_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """端到端验证 worker_runner 将 tagging_metrics 与合并后的 vision_metrics 落盘到 checkpoint_json，并正确路由包装异常。"""
    del isolated_db
    settings = BaseConfig(
        ENV="test",
        QDRANT_ENABLED=False,
        REDIS_ENABLED=False,
        RUSTFS_ENABLED=False,
        RUSTFS_LOCAL_DIR=str(isolated_rustfs_local_dir),
        MODEL_GATEWAY_BASE_URL="",
        KB_LLM_TAGGING_ENABLED=False,
    )
    storage = RustFSClient.from_settings(settings)
    vector_store = InMemoryHybridVectorStore()

    # 1) Normal run with injected vision_figure + tagging metrics persisted into checkpoint_json
    tenant_id = "t-pr32"
    kb_id = "kb-pr32"

    def _embed_handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        raw_inputs = body.get("input", [])
        inputs = [raw_inputs] if isinstance(raw_inputs, str) else list(raw_inputs)
        return httpx.Response(
            200,
            json={
                "data": [{"index": idx, "embedding": deterministic_unit_vector(str(text), dim=1024)} for idx, text in enumerate(inputs)],
            },
        )

    embed_gw = ModelGatewayClient(
        base_url="http://embed-gw.internal",
        transport=httpx.MockTransport(_embed_handler),
    )

    async def _run_scenarios() -> None:
        async with db_session.AsyncSessionLocal() as db:
            intake = await submit_with_test_worker(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                title="操作手册",
                content="# 1. Intro\nHello PR32 metrics.\n",
                mime_type="text/markdown",
                wait_timeout_ms=0,
                settings=settings,
                storage_client=storage,
            )

        orig_execute = execute_pipeline

        async def _patched_execute(compiled: Any, initial_input: Any, handlers: Any, context: Any = None) -> Any:
            bundle, traces = await orig_execute(compiled, initial_input, handlers, context=context)
            dom: UnifiedDOM = bundle["dom"]
            dom.metrics["vision_figure"] = {
                "element_candidates_total": 3,
                "element_resolved_total": 2,
                "wmf_fallback_total": 1,
            }
            dom.metrics["tagging"] = {
                "applied": True,
                "llm_used": True,
                "model_name": "qwen-tag-e2e",
                "document_tag_count": 2,
                "tagged_sections": 1,
            }
            if context is not None:
                context["_vision_metrics"] = {"vision_pages_total": 2, "resolved_pages": 2}
            return bundle, traces

        monkeypatch.setattr("app.services.ingestion.worker_runner.execute_pipeline", _patched_execute)
        res = await run_ingest_worker_job(
            db_session.AsyncSessionLocal,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=intake["doc_uid"],
            run_uid=intake["run_uid"],
            storage_client=storage,
            vector_store=vector_store,
            model_gateway=embed_gw,
            settings=settings,
        )
        assert res["status"] == "completed", res

        async with db_session.AsyncSessionLocal() as db:
            run_row = (await db.execute(select(KbIngestRun).where(KbIngestRun.run_uid == intake["run_uid"]))).scalar_one()
            cp = dict(run_row.checkpoint_json or {})
            assert cp["tagging_metrics"]["model_name"] == "qwen-tag-e2e"
            assert cp["tagging_metrics"]["llm_used"] is True
            assert cp["vision_metrics"]["vision_pages_total"] == 2
            assert cp["vision_metrics"]["element_candidates_total"] == 3
            assert cp["vision_metrics"]["wmf_fallback_total"] == 1

        # 2) Wrapped QoSDeferred("bulk_paused", 42) -> RETRY_WAIT preserving reason & delay
        async with db_session.AsyncSessionLocal() as db:
            intake_qos = await submit_with_test_worker(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                title="QoS测试",
                content="# 1. QoS\nContent.\n",
                mime_type="text/markdown",
                wait_timeout_ms=0,
                settings=settings,
                storage_client=storage,
            )

        async def _raise_wrapped_qos(*_args: Any, **_kwargs: Any) -> Any:
            err = CustomException(status_code=500, detail="node failed", custom_code=50022)
            raise err from QoSDeferred("bulk_paused", 42)

        monkeypatch.setattr("app.services.ingestion.worker_runner.execute_pipeline", _raise_wrapped_qos)
        res_qos = await run_ingest_worker_job(
            db_session.AsyncSessionLocal,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=intake_qos["doc_uid"],
            run_uid=intake_qos["run_uid"],
            storage_client=storage,
            vector_store=vector_store,
            settings=settings,
        )
        assert res_qos["status"] == "retry_wait"
        assert res_qos["run_status"] == IngestRunStatus.RETRY_WAIT.value
        assert res_qos["error_code"] == "QOS_BULK_PAUSED"
        assert res_qos["retry_delay_seconds"] == 42

        # 3) Wrapped permanent HTTP 401 -> FAILED (NOT RETRY_WAIT)
        async with db_session.AsyncSessionLocal() as db:
            intake_401 = await submit_with_test_worker(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                title="Auth测试",
                content="# 1. Auth\nContent.\n",
                mime_type="text/markdown",
                wait_timeout_ms=0,
                settings=settings,
                storage_client=storage,
            )

        async def _raise_wrapped_401(*_args: Any, **_kwargs: Any) -> Any:
            err = CustomException(status_code=500, detail="node failed", custom_code=50022)
            raise err from ModelGatewayHTTPError(401, "invalid api key")

        monkeypatch.setattr("app.services.ingestion.worker_runner.execute_pipeline", _raise_wrapped_401)
        res_401 = await run_ingest_worker_job(
            db_session.AsyncSessionLocal,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=intake_401["doc_uid"],
            run_uid=intake_401["run_uid"],
            storage_client=storage,
            vector_store=vector_store,
            settings=settings,
        )
        assert res_401["status"] == "failed"
        assert res_401["run_status"] == IngestRunStatus.FAILED.value
        assert res_401["error_code"] == "UPSTREAM_HTTP_401"

        await embed_gw.close()
        await storage.close()

    asyncio.run(_run_scenarios())


# ---------------------------------------------------------------------------
# PR32-R01 / PR32-R09: Real wait_for timeout, outer cancel, permanent > transient, CAS check
# ---------------------------------------------------------------------------


def test_real_wait_for_and_haystack_node_timeout_classified_as_transient_and_tagging_fallback() -> None:
    """真实 asyncio.wait_for 与 Haystack 节点超时（TimeoutError.__context__ 为 CancelledError）不得误判为取消。"""
    from app.components.builtin import ensure_builtin_operators_registered
    from app.pipelines.templates import DEFAULT_TEXT_INGEST_PIPELINE

    async def _run() -> None:
        # 1. Real asyncio.wait_for TimeoutError -> __context__ is CancelledError
        with pytest.raises(TimeoutError) as wf_exc_info:
            await asyncio.wait_for(asyncio.sleep(1.0), timeout=0.01)
        real_timeout = wf_exc_info.value
        assert isinstance(real_timeout.__context__, asyncio.CancelledError)
        route_wf = classify_worker_exception(real_timeout)
        assert route_wf.kind == "transient"
        assert route_wf.error_code == "UPSTREAM_TIMEOUT"

        # 2. Real Haystack execute_pipeline node timeout (504 / 50401)
        ensure_builtin_operators_registered()
        pipeline_def = json.loads(json.dumps(DEFAULT_TEXT_INGEST_PIPELINE))
        pipeline_def["nodes"][0]["timeout_ms"] = 20
        compiled = compile_pipeline(pipeline_def)
        first_op = compiled.nodes[compiled.layers[0][0]].op

        async def _slow_handler(_node_input: Any, _params: dict[str, Any], _ctx: dict[str, Any]) -> Any:
            await asyncio.sleep(1.0)
            return _node_input

        with pytest.raises(CustomException) as hs_exc_info:
            await execute_pipeline(
                compiled=compiled,
                initial_input="dummy",
                handlers={first_op: _slow_handler},
            )
        hs_caught = hs_exc_info.value
        assert hs_caught.status_code == 504 or hs_caught.custom_code == 50401
        route_hs = classify_worker_exception(hs_caught)
        assert route_hs.kind == "transient"
        assert route_hs.error_code == "UPSTREAM_TIMEOUT"

        # 3. tag_document_with_llm_skeleton with real asyncio.wait_for timeout -> falls back to rules
        class _TimeoutGateway:
            base_url = "http://gateway-timeout.internal"

            async def chat_completions(
                self,
                payload: dict[str, Any],
                priority: QoSPriority | str = QoSPriority.P2_BULK,
                timeout_seconds: float | None = None,
            ) -> dict[str, Any]:
                del payload, priority, timeout_seconds
                await asyncio.wait_for(asyncio.sleep(1.0), timeout=0.01)
                return {}

        res_tag = await tag_document_with_llm_skeleton(
            title="信息安全操作手册",
            headings=["1. 安全审计"],
            taxonomy_pool=_sample_pool(),
            model_gateway=_TimeoutGateway(),
            model_name="qwen-tag",
            cache=InMemorySkeletonTagCache(),
        )
        assert res_tag.source == "rule_fallback"
        assert res_tag.degraded is True
        assert res_tag.fallback_reason == "llm_error:TimeoutError"
        assert "信息安全" in res_tag.document_tags["org_domain"]

    asyncio.run(_run())


def test_classify_permanent_http_beats_transient_ingest_error_wrapper() -> None:
    """TransientIngestError 包装 ModelGatewayHTTPError(401) 时必须路由为 permanent_http（FAILED）。"""
    wrapped = TransientIngestError("EMBEDDING_UNAVAILABLE", "wrapped 401")
    wrapped.__cause__ = ModelGatewayHTTPError(401, "invalid api key")
    route = classify_worker_exception(wrapped)
    assert route.kind == "permanent_http"
    assert route.error_code == "UPSTREAM_HTTP_401"


def test_worker_runner_real_timeout_retry_wait_outer_cancel_reraises_and_cas_fenced(
    isolated_db: Path,
    isolated_rustfs_local_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """端到端验证：真实 wait_for 超时写 RETRY_WAIT、外部 task.cancel 重抛、401 包装走 FAILED、CAS 拒绝返回 fenced。"""
    del isolated_db
    settings = BaseConfig(
        ENV="test",
        QDRANT_ENABLED=False,
        REDIS_ENABLED=False,
        RUSTFS_ENABLED=False,
        RUSTFS_LOCAL_DIR=str(isolated_rustfs_local_dir),
        MODEL_GATEWAY_BASE_URL="",
        KB_LLM_TAGGING_ENABLED=False,
    )
    storage = RustFSClient.from_settings(settings)
    vector_store = InMemoryHybridVectorStore()
    tenant_id = "t-pr32-r01"
    kb_id = "kb-pr32-r01"

    async def _run_all() -> None:
        # 1) Real asyncio.wait_for timeout inside execute_pipeline -> RETRY_WAIT in DB (never cancelled)
        async with db_session.AsyncSessionLocal() as db:
            intake_timeout = await submit_with_test_worker(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                title="超时测试",
                content="# 1. Timeout\nBody.\n",
                mime_type="text/markdown",
                wait_timeout_ms=0,
                settings=settings,
                storage_client=storage,
            )

        async def _raise_real_wait_for_timeout(*_args: Any, **_kwargs: Any) -> Any:
            await asyncio.wait_for(asyncio.sleep(1.0), timeout=0.01)

        monkeypatch.setattr("app.services.ingestion.worker_runner.execute_pipeline", _raise_real_wait_for_timeout)
        res_timeout = await run_ingest_worker_job(
            db_session.AsyncSessionLocal,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=intake_timeout["doc_uid"],
            run_uid=intake_timeout["run_uid"],
            storage_client=storage,
            vector_store=vector_store,
            settings=settings,
        )
        assert res_timeout["status"] == "retry_wait"
        assert res_timeout["run_status"] == IngestRunStatus.RETRY_WAIT.value
        assert res_timeout["error_code"] == "UPSTREAM_TIMEOUT"
        async with db_session.AsyncSessionLocal() as db:
            row_timeout = (await db.execute(select(KbIngestRun).where(KbIngestRun.run_uid == intake_timeout["run_uid"]))).scalar_one()
            assert row_timeout.run_status == IngestRunStatus.RETRY_WAIT.value

        # 2) Outer task.cancel() while DB is still RUNNING -> cleans up and re-raises CancelledError
        async with db_session.AsyncSessionLocal() as db:
            intake_cancel = await submit_with_test_worker(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                title="外部取消测试",
                content="# 1. Cancel\nBody.\n",
                mime_type="text/markdown",
                wait_timeout_ms=0,
                settings=settings,
                storage_client=storage,
            )

        entered_pipeline = asyncio.Event()

        async def _blocking_pipeline(*_args: Any, **_kwargs: Any) -> Any:
            entered_pipeline.set()
            await asyncio.sleep(10.0)

        monkeypatch.setattr("app.services.ingestion.worker_runner.execute_pipeline", _blocking_pipeline)
        worker_task = asyncio.create_task(
            run_ingest_worker_job(
                db_session.AsyncSessionLocal,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=intake_cancel["doc_uid"],
                run_uid=intake_cancel["run_uid"],
                storage_client=storage,
                vector_store=vector_store,
                settings=settings,
            ),
        )
        await asyncio.wait_for(entered_pipeline.wait(), timeout=2.0)
        worker_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await worker_task

        async with db_session.AsyncSessionLocal() as db:
            row_cancel = (await db.execute(select(KbIngestRun).where(KbIngestRun.run_uid == intake_cancel["run_uid"]))).scalar_one()
            assert row_cancel.run_status == IngestRunStatus.RUNNING.value

        # 3) TransientIngestError wrapping ModelGatewayHTTPError(401) -> FAILED (not RETRY_WAIT)
        async with db_session.AsyncSessionLocal() as db:
            intake_401 = await submit_with_test_worker(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                title="401包装测试",
                content="# 1. Auth401\nBody.\n",
                mime_type="text/markdown",
                wait_timeout_ms=0,
                settings=settings,
                storage_client=storage,
            )

        async def _raise_transient_wrapping_401(*_args: Any, **_kwargs: Any) -> Any:
            raise TransientIngestError("TMP", "wrapped 401") from ModelGatewayHTTPError(401, "unauthorized")

        monkeypatch.setattr("app.services.ingestion.worker_runner.execute_pipeline", _raise_transient_wrapping_401)
        res_401 = await run_ingest_worker_job(
            db_session.AsyncSessionLocal,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=intake_401["doc_uid"],
            run_uid=intake_401["run_uid"],
            storage_client=storage,
            vector_store=vector_store,
            settings=settings,
        )
        assert res_401["status"] == "failed"
        assert res_401["run_status"] == IngestRunStatus.FAILED.value
        assert res_401["error_code"] == "UPSTREAM_HTTP_401"

        # 4) report_transient_failure returning applied=False (STALE_EPOCH_FENCED) -> "fenced" (not "retry_wait")
        async with db_session.AsyncSessionLocal() as db:
            intake_fenced = await submit_with_test_worker(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                title="CAS围栏测试",
                content="# 1. Fenced\nBody.\n",
                mime_type="text/markdown",
                wait_timeout_ms=0,
                settings=settings,
                storage_client=storage,
            )

        async def _raise_transient(*_args: Any, **_kwargs: Any) -> Any:
            raise TransientIngestError("UPSTREAM_TIMEOUT", "timeout")

        class _FencedResult:
            applied = False
            reason = "STALE_EPOCH_FENCED"

        async def _fake_report_transient(*_args: Any, **_kwargs: Any) -> Any:
            return _FencedResult()

        monkeypatch.setattr("app.services.ingestion.worker_runner.execute_pipeline", _raise_transient)
        monkeypatch.setattr("app.services.ingestion.worker_runner.report_transient_failure", _fake_report_transient)
        res_fenced = await run_ingest_worker_job(
            db_session.AsyncSessionLocal,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=intake_fenced["doc_uid"],
            run_uid=intake_fenced["run_uid"],
            storage_client=storage,
            vector_store=vector_store,
            settings=settings,
        )
        assert res_fenced["status"] == "fenced"
        assert res_fenced["reason"] == "STALE_EPOCH_FENCED"

        # 验证多容器默认 worker_id 包含 hostname 与 pid，防止跨容器 PID 碰撞
        import os
        import socket

        captured_workers: list[str] = []
        orig_claim = __import__("app.services.ingestion.worker_runner", fromlist=["claim_run"]).claim_run

        async def _spy_claim(*args: Any, **kwargs: Any) -> Any:
            captured_workers.append(str(kwargs.get("worker_owner") or ""))
            return await orig_claim(*args, **kwargs)

        monkeypatch.setattr("app.services.ingestion.worker_runner.claim_run", _spy_claim)
        await run_ingest_worker_job(
            db_session.AsyncSessionLocal,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=intake_fenced["doc_uid"],
            run_uid=intake_fenced["run_uid"],
            storage_client=storage,
            vector_store=vector_store,
            settings=settings,
        )
        assert captured_workers == [f"celery-worker-{socket.gethostname()}-{os.getpid()}"]

        await storage.close()

    asyncio.run(_run_all())
