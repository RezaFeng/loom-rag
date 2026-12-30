# -*- coding: utf-8 -*-
# @Time    : 2026-12-25 11:15:00
# @Author  : yangyuexiong
# @File    : test_stage10_haystack_otel.py
"""Stage 10 Slice 1 单元测试：Haystack 2.x 真实流水线运行时与 OpenTelemetry 进程内链路追踪。"""

import asyncio
import os
import subprocess
import sys
import threading
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from haystack import AsyncPipeline, Document, Pipeline
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import SpanKind, StatusCode

from app.components.builtin import ensure_builtin_operators_registered
from app.core.custom_exception import CustomException
from app.core.middleware import RequestContextMiddleware
from app.core.telemetry import (
    get_current_trace_id,
    get_tracer,
    init_telemetry,
    register_span_exporter,
    start_span,
)
from app.pipelines.compiler import CompiledNode, CompiledPipeline, compile_pipeline
from app.pipelines.contracts import ChunkRecord
from app.pipelines.executor import execute_pipeline
from app.pipelines.haystack_runtime import (
    FALLBACK_INPUT_SLOT,
    PIPELINE_INPUT_NODE_ID,
    build_haystack_async_pipeline,
    build_haystack_pipeline,
    chunk_record_to_haystack_document,
    haystack_document_to_chunk_record,
    unwrap_stage_payload,
)
from app.pipelines.registry import OperatorRegistry, OperatorResourceBudget, OperatorSpec
from app.pipelines.templates import DEFAULT_HYBRID_RETRIEVE_PIPELINE

REPO_ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture(scope="module")
def _module_span_exporter() -> InMemorySpanExporter:
    """模块级共享内存 Span 导出器，避免重复注册与关闭处理器产生噪音告警。"""
    exporter = InMemorySpanExporter()
    processor = register_span_exporter(exporter)
    assert processor is not None
    return exporter


@pytest.fixture
def span_exporter(_module_span_exporter: InMemorySpanExporter) -> Iterator[InMemorySpanExporter]:
    """每个测试用例前后清空内存 Span 导出器，保障用例间隔离。"""
    _module_span_exporter.clear()
    try:
        yield _module_span_exporter
    finally:
        _module_span_exporter.clear()


def test_build_haystack_async_and_sync_pipelines_wire_all_nodes_and_edges() -> None:
    """验证 build_haystack_async_pipeline 与 build_haystack_pipeline 产出真实 Haystack 2.x 图且完整连线。"""
    registry = ensure_builtin_operators_registered()
    compiled_hybrid = compile_pipeline(DEFAULT_HYBRID_RETRIEVE_PIPELINE, registry=registry)

    handlers: dict[str, Any] = {}
    async_pipe = build_haystack_async_pipeline(compiled_hybrid, handlers, {})
    sync_pipe = build_haystack_pipeline(compiled_hybrid, handlers, {})

    assert isinstance(async_pipe, AsyncPipeline)
    assert isinstance(sync_pipe, Pipeline)

    expected_nodes = {PIPELINE_INPUT_NODE_ID, *compiled_hybrid.nodes.keys()}
    assert set(async_pipe.graph.nodes) == expected_nodes
    assert set(sync_pipe.graph.nodes) == expected_nodes

    # 验证所有数据边与 on_unavailable={use: target} 降级边都已连入 Haystack MultiDiGraph
    expected_edges: set[tuple[str, str, str]] = set()
    for node_id, node in compiled_hybrid.nodes.items():
        for idx, src in enumerate(node.upstream_ids):
            src_comp = PIPELINE_INPUT_NODE_ID if src == "input" else src
            expected_edges.add((src_comp, node_id, f"in_{idx}"))
        if isinstance(node.on_unavailable, dict):
            fb_target = node.on_unavailable["use"]
            fb_src = PIPELINE_INPUT_NODE_ID if fb_target == "input" else fb_target
            expected_edges.add((fb_src, node_id, FALLBACK_INPUT_SLOT))

    actual_async_edges = {(src, dst, edge_data["to_socket"].name) for src, dst, edge_data in async_pipe.graph.edges(data=True)}
    actual_sync_edges = {(src, dst, edge_data["to_socket"].name) for src, dst, edge_data in sync_pipe.graph.edges(data=True)}
    assert actual_async_edges == expected_edges
    assert actual_sync_edges == expected_edges

    # 验证同步 Pipeline.run 可直接端到端执行真实 Haystack 流水线
    simple_def: dict[str, Any] = {
        "kind": "retrieve",
        "name": "sync-pipe-smoke",
        "version": 1,
        "input": "query/v1",
        "nodes": [
            {"id": "plan", "op": "query.analyze@1.0.0", "from": "input"},
            {"id": "lexical", "op": "recall.bm25@1.0.0", "from": "plan"},
        ],
        "output": "lexical",
    }
    simple_compiled = compile_pipeline(simple_def, registry=registry)
    sync_handlers: dict[str, Any] = {
        "query.analyze@1.0.0": lambda q, params, ctx: f"plan:{q}",
        "recall.bm25@1.0.0": lambda p, params, ctx: [f"hit:{p}"],
    }
    runnable_sync = build_haystack_pipeline(simple_compiled, sync_handlers, {})
    sync_result = runnable_sync.run(
        data={PIPELINE_INPUT_NODE_ID: {"payload": "archive-search"}},
        include_outputs_from={"lexical"},
    )
    assert unwrap_stage_payload(sync_result["lexical"]["payload"]) == ["hit:plan:archive-search"]


def test_chunk_record_haystack_document_round_trip_preserves_all_fields() -> None:
    """验证 ChunkRecord <-> haystack.Document 双向转换 100% 无损保留全部字段与溯源信息。"""
    original = ChunkRecord(
        chunk_uid="chunk-0194b1a0-0001",
        tenant_id="tenant-alpha",
        kb_id="kb-enterprise",
        doc_uid="doc-0194b1a0-0001",
        doc_version=3,
        build_uid="build-0194b1a0-0009",
        chunk_index=7,
        node_id="n-4-2",
        parent_node_id="n-4",
        doc_title="企业通用运营手册",
        heading_path="企业通用运营手册 > 第4章 > 4.2 审计流程",
        chunk_text="企业通用运营手册 > 第4章 > 4.2 审计流程\n所有发布必须保留不可变快照与审签记录。",
        raw_text="所有发布必须保留不可变快照与审签记录。",
        page_start=12,
        std_code="ISO/IEC 27001-2022",
        doc_year=2022,
        tag_facets=["doc_type:manual", "org_domain:governance"],
        prov_boxes=[
            {"page": 12, "bbox": [100, 120, 900, 340], "precision": "EXACT_ELEMENT"},
            {"page": 13, "bbox": [100, 50, 900, 180], "precision": "REGION_BAND"},
        ],
        token_count=42,
        concept_uids=["concept-audit-01"],
        entity_uids=["entity-release-02"],
        assertions=[{"predicate": "requires", "object": "immutable_snapshot"}],
    )

    hs_doc = chunk_record_to_haystack_document(original)
    assert isinstance(hs_doc, Document)
    assert hs_doc.id == original.chunk_uid
    assert hs_doc.content == original.chunk_text
    assert hs_doc.meta["prov_boxes"] == original.prov_boxes
    assert hs_doc.meta["heading_path"] == original.heading_path
    assert hs_doc.meta["std_code"] == original.std_code

    restored = haystack_document_to_chunk_record(hs_doc)
    assert restored == original

    # 防御性拷贝检查：修改 Document.meta 不得污染原始 ChunkRecord
    hs_doc.meta["prov_boxes"][0]["page"] = 999
    hs_doc.meta["tag_facets"].append("mutated")
    assert original.prov_boxes[0]["page"] == 12
    assert "mutated" not in original.tag_facets


def test_execute_pipeline_uses_async_pipeline_and_enforces_resilience_and_fail_closed(
    monkeypatch: pytest.MonkeyPatch,
    span_exporter: InMemorySpanExporter,
) -> None:
    """验证 execute_pipeline 真实调用 AsyncPipeline.run_async、执行超时/并发/降级，并强制拦截 fail_closed/50311。"""
    run_async_calls: list[dict[str, Any]] = []
    original_run_async = AsyncPipeline.run_async

    async def _spied_run_async(
        self: AsyncPipeline,
        data: dict[str, Any],
        include_outputs_from: set[str] | None = None,
        concurrency_limit: int = 4,
    ) -> dict[str, Any]:
        run_async_calls.append(
            {
                "pipeline_type": type(self).__name__,
                "include_outputs_from": include_outputs_from,
                "concurrency_limit": concurrency_limit,
            },
        )
        return await original_run_async(
            self,
            data=data,
            include_outputs_from=include_outputs_from,
            concurrency_limit=concurrency_limit,
        )

    monkeypatch.setattr(AsyncPipeline, "run_async", _spied_run_async)

    registry = ensure_builtin_operators_registered()
    degrade_def: dict[str, Any] = {
        "kind": "retrieve",
        "name": "stage10-haystack-degrade",
        "version": 1,
        "input": "query/v1",
        "nodes": [
            {"id": "plan", "op": "query.analyze@1.0.0", "from": "input"},
            {"id": "lexical", "op": "recall.bm25@1.0.0", "from": "plan"},
            {
                "id": "semantic",
                "op": "recall.dense@1.0.0",
                "from": "plan",
                "timeout_ms": 25,
                "on_unavailable": "skip",
            },
            {"id": "fused", "op": "fusion.rrf@1.0.0", "from": ["lexical", "semantic"]},
            {
                "id": "ranked",
                "op": "rank.dpp@1.0.0",
                "from": "fused",
                "on_unavailable": {"use": "fused"},
            },
        ],
        "output": "ranked",
    }
    compiled = compile_pipeline(degrade_def, registry=registry)

    async def _timeout_semantic(node_input: Any, params: dict[str, Any], ctx: dict[str, Any]) -> list[str]:
        del node_input, params, ctx
        await asyncio.sleep(0.2)
        return ["late-semantic"]

    def _failing_rank(node_input: Any, params: dict[str, Any], ctx: dict[str, Any]) -> list[str]:
        del node_input, params, ctx
        raise RuntimeError("rerank service unavailable")

    def _plan_handler(node_input: Any, params: dict[str, Any], ctx: dict[str, Any]) -> str:
        del params
        ctx["_plan_seen"] = True
        return str(node_input)

    handlers: dict[str, Any] = {
        "query.analyze@1.0.0": _plan_handler,
        "recall.bm25@1.0.0": lambda q, p, c: [f"bm25:{q}"],
        "recall.dense@1.0.0": _timeout_semantic,
        "fusion.rrf@1.0.0": lambda branches, p, c: [item for branch in branches for item in branch],
        "rank.dpp@1.0.0": _failing_rank,
    }
    caller_ctx: dict[str, Any] = {"tenant_id": "t-10"}

    output, traces = asyncio.run(
        execute_pipeline(
            compiled=compiled,
            initial_input="合规审计条款",
            handlers=handlers,
            context=caller_ctx,
        ),
    )

    # 1. 确认真实经过 Haystack AsyncPipeline.run_async
    assert len(run_async_calls) == 1
    assert run_async_calls[0]["pipeline_type"] == "AsyncPipeline"
    assert run_async_calls[0]["include_outputs_from"] == {"ranked"}

    # 2. 验证降级结果、_ 前缀指标回写与拓扑顺序追踪
    assert output == ["bm25:合规审计条款"]
    assert caller_ctx["_plan_seen"] is True
    expected_order = [node_id for layer in compiled.layers for node_id in layer]
    assert [t.node_id for t in traces] == expected_order

    trace_map = {t.node_id: t for t in traces}
    assert trace_map["semantic"].status == "skipped"
    assert trace_map["ranked"].status == "fallback"
    assert trace_map["ranked"].detail["fallback_node"] == "fused"

    # 3. 验证 OpenTelemetry 产出 pipeline.execute 父 Span 与 5 个 pipeline.operator 子 Span
    finished_spans = span_exporter.get_finished_spans()
    exec_spans = [s for s in finished_spans if s.name == "pipeline.execute"]
    op_spans = [s for s in finished_spans if s.name == "pipeline.operator"]
    assert len(exec_spans) == 1
    assert len(op_spans) == 5

    parent_span = exec_spans[0]
    assert parent_span.attributes is not None
    assert parent_span.attributes["pipeline.name"] == "stage10-haystack-degrade"
    assert parent_span.status.status_code == StatusCode.OK

    op_spans_by_node = {str(s.attributes["node_id"]): s for s in op_spans if s.attributes is not None}
    assert set(op_spans_by_node.keys()) == {"plan", "lexical", "semantic", "fused", "ranked"}
    assert op_spans_by_node["semantic"].attributes is not None
    assert op_spans_by_node["semantic"].attributes["status"] == "skipped"
    assert op_spans_by_node["ranked"].attributes is not None
    assert op_spans_by_node["ranked"].attributes["status"] == "fallback"
    assert op_spans_by_node["lexical"].attributes is not None
    assert op_spans_by_node["lexical"].attributes["op"] == "recall.bm25@1.0.0"
    assert op_spans_by_node["lexical"].attributes["status"] == "ok"
    for child in op_spans:
        assert child.context.trace_id == parent_span.context.trace_id
        assert child.parent is not None
        assert child.parent.span_id == parent_span.context.span_id

    # 4. CRITICAL: fail_closed / 50311 绝对禁止被 on_unavailable 绕过或降级
    synthetic_50311_compiled = CompiledPipeline(
        kind="retrieve",
        name="fail-closed-50311-guard",
        version=1,
        input_type="query/v1",
        output_node_id="guarded",
        nodes={
            "seed": CompiledNode(
                node_id="seed",
                op="recall.bm25@1.0.0",
                upstream_ids=("input",),
                params={},
                timeout_ms=None,
                on_unavailable=None,
                output_type="ranked_list/v1",
            ),
            "guarded": CompiledNode(
                node_id="guarded",
                op="rank.dpp@1.0.0",
                upstream_ids=("seed",),
                params={},
                timeout_ms=None,
                on_unavailable={"use": "seed"},
                output_type="ranked_list/v1",
            ),
        },
        layers=(("seed",), ("guarded",)),
        compiled_digest="0" * 64,
        normalized_definition={},
    )

    def _raise_50311(node_input: Any, params: dict[str, Any], ctx: dict[str, Any]) -> Any:
        del node_input, params, ctx
        raise CustomException(status_code=503, detail="PG visibility gate unavailable", custom_code=50311)

    with pytest.raises(CustomException) as exc_50311:
        asyncio.run(
            execute_pipeline(
                compiled=synthetic_50311_compiled,
                initial_input="q",
                handlers={
                    "recall.bm25@1.0.0": lambda q, p, c: ["raw"],
                    "rank.dpp@1.0.0": _raise_50311,
                },
            ),
        )
    assert exc_50311.value.status_code == 503
    assert exc_50311.value.custom_code == 50311

    # 5. 注册表声明 failure_semantics="fail_closed" 的算子（如 gate.pg_visibility@1.0.0）即使抛出普通异常也绝不降级
    synthetic_fail_closed_op = CompiledPipeline(
        kind="retrieve",
        name="fail-closed-op-guard",
        version=1,
        input_type="query/v1",
        output_node_id="gate",
        nodes={
            "seed": CompiledNode(
                node_id="seed",
                op="recall.bm25@1.0.0",
                upstream_ids=("input",),
                params={},
                timeout_ms=None,
                on_unavailable=None,
                output_type="ranked_list/v1",
            ),
            "gate": CompiledNode(
                node_id="gate",
                op="gate.pg_visibility@1.0.0",
                upstream_ids=("seed",),
                params={},
                timeout_ms=None,
                on_unavailable="skip",
                output_type="ranked_list/v1",
            ),
        },
        layers=(("seed",), ("gate",)),
        compiled_digest="1" * 64,
        normalized_definition={},
    )

    with pytest.raises(CustomException) as exc_gate:
        asyncio.run(
            execute_pipeline(
                compiled=synthetic_fail_closed_op,
                initial_input="q",
                handlers={
                    "recall.bm25@1.0.0": lambda q, p, c: ["raw"],
                    "gate.pg_visibility@1.0.0": lambda x, p, c: (_ for _ in ()).throw(RuntimeError("db connection lost")),
                },
            ),
        )
    assert exc_gate.value.status_code == 500
    assert exc_gate.value.custom_code == 50022


def test_haystack_executor_enforces_max_concurrency_and_sync_timeout() -> None:
    """验证 Haystack 运行时严格执行单算子 max_concurrency 并发上限与同步算子线程卸载超时。"""
    local_registry = OperatorRegistry()
    local_registry.register(
        OperatorSpec(
            op_id="stage10.bounded_sync@1.0.0",
            kind="retrieve",
            input_types=("query/v1",),
            output_type="ranked_list/v1",
            description="并发受限同步测试算子",
            resource_budget=OperatorResourceBudget(
                default_timeout_ms=5_000,
                max_timeout_ms=10_000,
                max_concurrency=2,
            ),
        ),
    )

    compiled = compile_pipeline(
        {
            "kind": "retrieve",
            "name": "stage10-concurrency-check",
            "version": 1,
            "input": "query/v1",
            "nodes": [
                {"id": "work", "op": "stage10.bounded_sync@1.0.0", "from": "input", "timeout_ms": 5_000},
            ],
            "output": "work",
        },
        registry=local_registry,
    )

    lock = threading.Lock()
    active = 0
    peak = 0
    worker_threads: set[int] = set()
    main_tid = threading.get_ident()

    def _sync_work(node_input: Any, params: dict[str, Any], ctx: dict[str, Any]) -> list[str]:
        nonlocal active, peak
        del params, ctx
        worker_threads.add(threading.get_ident())
        with lock:
            active += 1
            peak = max(peak, active)
        try:
            time.sleep(0.05)
            return [str(node_input)]
        finally:
            with lock:
                active -= 1

    async def _run_batch() -> list[tuple[Any, list[Any]]]:
        return list(
            await asyncio.gather(
                *[
                    execute_pipeline(
                        compiled=compiled,
                        initial_input=f"req-{i}",
                        handlers={"stage10.bounded_sync@1.0.0": _sync_work},
                    )
                    for i in range(6)
                ],
            ),
        )

    results = asyncio.run(_run_batch())
    assert len(results) == 6
    assert peak == 2
    assert all(tid != main_tid for tid in worker_threads)


def test_opentelemetry_idempotent_init_and_http_middleware_server_span(
    span_exporter: InMemorySpanExporter,
) -> None:
    """验证 OpenTelemetry 幂等初始化不覆盖现有提供方、trace_id 获取正常，且 HTTP 中间件产出 SERVER Span。"""
    # 1. init_telemetry 多次调用返回同一个既有 TracerProvider，不会覆盖已有提供方
    provider_a = init_telemetry("loom-rag-test")
    provider_b = init_telemetry("loom-rag-other")
    assert provider_a is provider_b
    assert isinstance(provider_a, TracerProvider)
    assert get_tracer("stage10.test") is not None

    # 2. 验证 get_current_trace_id 在 Span 外返回 None、在 Span 内返回 32 位小写十六进制 ID
    assert get_current_trace_id() is None
    with start_span("stage10.unit.span", attributes={"custom.key": "ok"}) as span:
        active_trace_id = get_current_trace_id()
        assert active_trace_id is not None
        assert len(active_trace_id) == 32
        assert active_trace_id == f"{span.get_span_context().trace_id:032x}"

    span_exporter.clear()

    # 3. 验证 RequestContextMiddleware 为 HTTP 请求创建 OpenTelemetry SERVER Span 并记录核心属性
    app = FastAPI()
    app.add_middleware(RequestContextMiddleware)

    @app.get("/v1/items/{item_id}")
    async def _get_item(item_id: str) -> dict[str, Any]:
        return {"item_id": item_id, "otel_trace_id": get_current_trace_id()}

    with TestClient(app) as client:
        resp = client.get("/v1/items/abc-123", headers={"X-Trace-ID": "loom-trace-fixed-01"})

    assert resp.status_code == 200
    assert resp.headers["X-Trace-ID"] == "loom-trace-fixed-01"
    body = resp.json()
    assert body["item_id"] == "abc-123"
    assert isinstance(body["otel_trace_id"], str)
    assert len(body["otel_trace_id"]) == 32

    server_spans = [s for s in span_exporter.get_finished_spans() if s.kind == SpanKind.SERVER and s.attributes is not None and "loom.trace_id" in s.attributes]
    assert len(server_spans) == 1
    http_span = server_spans[0]
    assert http_span.attributes is not None
    assert http_span.attributes["http.method"] == "GET"
    assert http_span.attributes["http.route"] == "/v1/items/{item_id}"
    assert http_span.attributes["http.status_code"] == 200
    assert http_span.attributes["loom.trace_id"] == "loom-trace-fixed-01"
    assert http_span.status.status_code == StatusCode.OK

    # 4. 验证已初始化的全局 TracerProvider 保持稳定不被二次覆盖
    assert trace.get_tracer_provider() is provider_a
    span_exporter.clear()
    with start_span("stage10.extra.check"):
        pass
    assert any(s.name == "stage10.extra.check" for s in span_exporter.get_finished_spans())


def test_adr_0001_haystack_v2_runtime_supersedes_native_dag_adr() -> None:
    """验证 ADR-0001 已更新为 Haystack 2.x 运行时决策并移除旧版原生 DAG 决策文档。"""
    old_adr = REPO_ROOT / "docs" / "ADR-0001-native-dag-engine.md"
    new_adr = REPO_ROOT / "docs" / "ADR-0001-haystack-v2-runtime.md"
    assert not old_adr.exists()
    assert new_adr.is_file()
    content = new_adr.read_text(encoding="utf-8")
    assert "Haystack 2.x" in content
    assert "AsyncPipeline.run_async" in content
    assert "OpenTelemetry" in content
    assert "fail-closed" in content.lower()
    assert "compiled_digest" in content
    assert "import-linter" in content


def test_fresh_subprocess_import_app_main_and_execute_pipeline_zero_posthog_calls() -> None:
    """验证全新子进程在未预置环境变量下导入 app.main 并运行 execute_pipeline 时零次调用 posthog.capture。"""
    script = """
import asyncio
import posthog

capture_calls = []

def _spy_capture(*args, **kwargs):
    capture_calls.append((args, kwargs))

posthog.capture = _spy_capture

import app.main  # noqa: F401
import haystack.telemetry._telemetry as hs_tel
from app.components.builtin import ensure_builtin_operators_registered
from app.pipelines.compiler import compile_pipeline
from app.pipelines.executor import execute_pipeline

assert hs_tel.telemetry is None, f"expected Haystack telemetry disabled, got {hs_tel.telemetry!r}"

registry = ensure_builtin_operators_registered()
compiled = compile_pipeline(
    {
        "kind": "retrieve",
        "name": "offline-telemetry-guard",
        "version": 1,
        "input": "query/v1",
        "nodes": [
            {"id": "plan", "op": "query.analyze@1.0.0", "from": "input"},
            {"id": "lexical", "op": "recall.bm25@1.0.0", "from": "plan"},
        ],
        "output": "lexical",
    },
    registry=registry,
)
handlers = {
    "query.analyze@1.0.0": lambda q, params, ctx: f"plan:{q}",
    "recall.bm25@1.0.0": lambda p, params, ctx: [f"hit:{p}"],
}
output, traces = asyncio.run(execute_pipeline(compiled, "offline-query", handlers))
assert output == ["hit:plan:offline-query"]
assert len(traces) == 2
assert len(capture_calls) == 0, f"unexpected posthog.capture calls: {capture_calls!r}"
"""
    env = dict(os.environ)
    env.pop("HAYSTACK_TELEMETRY_ENABLED", None)
    completed = subprocess.run(  # noqa: S603
        [sys.executable, "-c", script],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert completed.returncode == 0, f"subprocess failed:\nSTDOUT:\n{completed.stdout}\nSTDERR:\n{completed.stderr}"
