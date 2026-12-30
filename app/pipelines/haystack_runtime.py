# -*- coding: utf-8 -*-
# @Time    : 2026-12-25 11:05:00
# @Author  : yangyuexiong
# @File    : haystack_runtime.py
"""基于 Haystack 2.x (@component / AsyncPipeline / Pipeline / Document) 的声明式流水线运行时。"""

from __future__ import annotations

import asyncio
import copy
import functools
import inspect
import os
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any
from weakref import WeakKeyDictionary

# 在导入 Haystack 前默认关闭外部遥测上报，确保离线内网环境零外网请求。
os.environ.setdefault("HAYSTACK_TELEMETRY_ENABLED", "False")

import haystack.telemetry._telemetry as _hs_tel
from haystack import AsyncPipeline, Document, Pipeline, component
from haystack.core.errors import PipelineRuntimeError

if os.environ.get("HAYSTACK_TELEMETRY_ENABLED", "False").strip().lower() not in {"1", "true", "yes"}:
    _hs_tel.telemetry = None

from app.core.custom_exception import CustomException
from app.core.telemetry import SpanKind, Status, StatusCode, start_span
from app.pipelines.compiler import CompiledNode, CompiledPipeline
from app.pipelines.contracts import (
    ChunkRecord,
    EvidenceSet,
    IndexBundle,
    PipelineStageTrace,
    QueryPlan,
    RecallHit,
    UnifiedDOM,
)
from app.pipelines.registry import global_operator_registry

PIPELINE_INPUT_NODE_ID = "__pipeline_input__"
FALLBACK_INPUT_SLOT = "fallback_payload"

_OPERATOR_SEMAPHORES: WeakKeyDictionary[asyncio.AbstractEventLoop, dict[tuple[str, int], asyncio.Semaphore]] = WeakKeyDictionary()

_RECOVERABLE_NODE_ERRORS = (
    TimeoutError,
    CustomException,
    RuntimeError,
    OSError,
    ValueError,
    LookupError,
)


@dataclass(frozen=True, slots=True)
class _StagePayloadRef:
    """不可变流水线阶段载荷引用句柄：屏蔽 Haystack 边级全量 deepcopy，仅在多消费者扇出时浅拷贝隔离。"""

    value: Any
    shared_fanout: bool = False

    def __deepcopy__(self, memo: dict[int, Any]) -> _StagePayloadRef:
        """返回自身句柄以避免跨阶段传递大载荷时触发 O(N) 深拷贝。"""
        del memo
        return self


def wrap_stage_payload(payload: Any, *, shared_fanout: bool = False) -> _StagePayloadRef:
    """将阶段输出封装为防深拷贝引用句柄（若已封装则解包内层值避免嵌套）。"""
    inner = payload.value if isinstance(payload, _StagePayloadRef) else payload
    return _StagePayloadRef(value=inner, shared_fanout=shared_fanout)


def unwrap_stage_payload(payload: Any, *, copy_if_shared: bool = False) -> Any:
    """解包阶段引用句柄；当且仅当多消费者扇出且请求隔离时执行浅拷贝。"""
    if isinstance(payload, _StagePayloadRef):
        if copy_if_shared and payload.shared_fanout:
            return copy.copy(payload.value)
        return payload.value
    return payload


def chunk_record_to_haystack_document(chunk: ChunkRecord) -> Document:
    """将平台 ``ChunkRecord`` 转换为承载切块文本与完整来源引用的 Haystack 2.x ``Document``。

    Args:
        chunk: 平台标准化检索块记录。

    Returns:
        等价的 ``haystack.Document`` 对象。
    """
    return Document(
        id=chunk.chunk_uid,
        content=chunk.chunk_text,
        meta={
            "chunk_uid": chunk.chunk_uid,
            "tenant_id": chunk.tenant_id,
            "kb_id": chunk.kb_id,
            "doc_uid": chunk.doc_uid,
            "doc_version": chunk.doc_version,
            "build_uid": chunk.build_uid,
            "chunk_index": chunk.chunk_index,
            "node_id": chunk.node_id,
            "parent_node_id": chunk.parent_node_id,
            "doc_title": chunk.doc_title,
            "heading_path": chunk.heading_path,
            "raw_text": chunk.raw_text,
            "page_start": chunk.page_start,
            "std_code": chunk.std_code,
            "doc_year": chunk.doc_year,
            "tag_facets": list(chunk.tag_facets),
            "prov_boxes": [dict(box) for box in chunk.prov_boxes],
            "token_count": chunk.token_count,
            "concept_uids": list(chunk.concept_uids),
            "entity_uids": list(chunk.entity_uids),
            "assertions": [dict(assertion) for assertion in chunk.assertions],
        },
    )


def haystack_document_to_chunk_record(doc: Document) -> ChunkRecord:
    """将 Haystack 2.x ``Document`` 无损还原为平台 ``ChunkRecord``。

    Args:
        doc: 携带切块文本与溯源元数据的 ``haystack.Document`` 对象。

    Returns:
        还原后的平台 ``ChunkRecord`` 实例。
    """
    meta = dict(doc.meta or {})
    chunk_text = doc.content if doc.content is not None else ""
    raw_text_val = meta.get("raw_text")
    raw_text = str(raw_text_val) if raw_text_val is not None else chunk_text

    doc_year_raw = meta.get("doc_year")
    doc_year = int(doc_year_raw) if doc_year_raw is not None else None
    std_code_raw = meta.get("std_code")
    std_code = str(std_code_raw) if std_code_raw is not None else None
    parent_node_raw = meta.get("parent_node_id")
    parent_node_id = str(parent_node_raw) if parent_node_raw is not None else None

    raw_prov_boxes = meta.get("prov_boxes")
    prov_boxes: list[dict[str, Any]] = [dict(box) for box in raw_prov_boxes] if isinstance(raw_prov_boxes, list) else []
    raw_assertions = meta.get("assertions")
    assertions: list[dict[str, Any]] = [dict(item) for item in raw_assertions] if isinstance(raw_assertions, list) else []

    return ChunkRecord(
        chunk_uid=str(meta.get("chunk_uid") or doc.id),
        tenant_id=str(meta.get("tenant_id") or ""),
        kb_id=str(meta.get("kb_id") or ""),
        doc_uid=str(meta.get("doc_uid") or ""),
        doc_version=int(meta.get("doc_version") or 0),
        build_uid=str(meta.get("build_uid") or ""),
        chunk_index=int(meta.get("chunk_index") or 0),
        node_id=str(meta.get("node_id") or ""),
        parent_node_id=parent_node_id,
        doc_title=str(meta.get("doc_title") or ""),
        heading_path=str(meta.get("heading_path") or ""),
        chunk_text=chunk_text,
        raw_text=raw_text,
        page_start=int(meta.get("page_start") or 1),
        std_code=std_code,
        doc_year=doc_year,
        tag_facets=[str(item) for item in (meta.get("tag_facets") or [])],
        prov_boxes=prov_boxes,
        token_count=int(meta.get("token_count") or 0),
        concept_uids=[str(item) for item in (meta.get("concept_uids") or [])],
        entity_uids=[str(item) for item in (meta.get("entity_uids") or [])],
        assertions=assertions,
    )


def summarize_stage_output(output: Any) -> dict[str, Any]:
    """提取节点输出摘要用于阶段追踪诊断。"""
    if isinstance(output, UnifiedDOM):
        summary: dict[str, Any] = {
            "schema_version": output.schema_version,
            "input_family": output.input_family,
            "doc_format": output.doc_format,
            "page_count": len(output.pages),
            "probed": output.probed,
            "vision_resolved": output.vision_resolved,
            "root_node_count": len(output.root_nodes),
            "page_probe_count": len(output.page_probes),
            "relation_count": len(output.relations),
            "warning_count": len(output.warnings),
            "total_tokens": output.total_tokens,
        }
        if output.metrics:
            summary["metrics"] = dict(output.metrics)
        return summary
    if isinstance(output, IndexBundle):
        return {
            "schema_version": output.schema_version,
            "chunk_count": output.chunk_count,
            "total_tokens": output.total_tokens,
            "bundle_sha256": output.bundle_sha256,
            "write_prepared": output.write_prepared,
        }
    if isinstance(output, QueryPlan):
        return {
            "intent": output.intent,
            "std_code": output.std_code,
            "clause_no": output.clause_no,
            "year": output.year,
            "expanded_term_count": len(output.expanded_terms),
            "detected_tags": list(output.detected_tags),
        }
    if isinstance(output, EvidenceSet):
        return {
            "schema_version": output.schema_version,
            "evidence_count": len(output.evidences),
            "citation_count": len(output.citations),
            "total_evidence_tokens": output.total_evidence_tokens,
            "truncated_by_budget": output.truncated_by_budget,
            "degraded": output.degraded,
        }
    if isinstance(output, list):
        if output and all(isinstance(item, ChunkRecord) for item in output):
            return {
                "count": len(output),
                "total_tokens": sum(item.token_count for item in output),
                "table_chunk_count": sum(1 for item in output if "| ---" in item.raw_text),
            }
        if output and all(isinstance(item, Document) for item in output):
            return {
                "count": len(output),
                "document_type": "haystack.Document",
            }
        if output and all(isinstance(item, RecallHit) for item in output):
            return {
                "count": len(output),
                "protected_count": sum(1 for item in output if item.protected),
                "amendment_count": sum(1 for item in output if item.is_amendment),
                "ref_walk_count": sum(1 for item in output if item.is_ref_walk),
            }
        return {
            "count": len(output),
        }
    if isinstance(output, dict) and isinstance(output.get("evidences"), list):
        return {
            "evidence_count": len(output["evidences"]),
        }
    return {}


def _is_async_handler(handler: Callable[..., Any]) -> bool:
    """判断算子处理函数本身是否为协程函数（含 functools.partial 与异步可调用对象）。"""
    target: Any = handler
    while isinstance(target, functools.partial):
        target = target.func
    if inspect.iscoroutinefunction(target):
        return True
    if not isinstance(target, type) and callable(target):
        return inspect.iscoroutinefunction(type(target).__call__)
    return False


def _resolve_node_max_concurrency(node: CompiledNode) -> int | None:
    """解析节点的单算子并发上限，优先取编译计划快照，缺省回退至全局注册表。"""
    if node.max_concurrency is not None:
        return max(1, int(node.max_concurrency))
    try:
        spec = global_operator_registry.get(node.op)
    except CustomException:
        return None
    budget_limit = spec.resource_budget.max_concurrency
    return max(1, int(budget_limit)) if budget_limit is not None else None


def _get_operator_semaphore(op_id: str, max_concurrency: int | None) -> asyncio.Semaphore | None:
    """按当前事件循环与算子标识获取共享并发控制信号量。"""
    if max_concurrency is None or max_concurrency < 1:
        return None
    loop = asyncio.get_running_loop()
    per_loop = _OPERATOR_SEMAPHORES.setdefault(loop, {})
    key = (op_id, max_concurrency)
    semaphore = per_loop.get(key)
    if semaphore is None:
        semaphore = asyncio.Semaphore(max_concurrency)
        per_loop[key] = semaphore
    return semaphore


def _is_fail_closed_node(node: CompiledNode, exc: BaseException | None = None) -> bool:
    """判断节点或异常是否属于不可降级、不可绕过的 fail_closed 安全语义。"""
    if isinstance(exc, CustomException):
        if exc.custom_code == 50311:
            return True
        if isinstance(exc.data, dict) and bool(exc.data.get("fail_closed")):
            return True
    if bool(node.params.get("fail_closed", False)):
        return True
    try:
        spec = global_operator_registry.get(node.op)
    except CustomException:
        return False
    return bool(getattr(spec, "fail_closed", False) or getattr(spec, "failure_semantics", "") == "fail_closed")


def _resolve_fallback_from_kwargs(
    node: CompiledNode,
    kwargs: dict[str, Any],
    *,
    reason: str,
    error_type: str,
    duration_ms: float,
) -> tuple[Any, PipelineStageTrace] | None:
    """按节点 ``on_unavailable`` 策略计算降级输出（回退输入直接取自 Haystack 连线槽位）。"""
    if node.on_unavailable == "skip":
        return (
            [],
            PipelineStageTrace(
                node_id=node.node_id,
                op=node.op,
                duration_ms=duration_ms,
                status="skipped",
                detail={
                    "degraded": True,
                    "error_type": error_type,
                    "reason": reason,
                },
            ),
        )

    if isinstance(node.on_unavailable, dict):
        fallback_target = node.on_unavailable["use"]
        fallback_output = unwrap_stage_payload(kwargs[FALLBACK_INPUT_SLOT], copy_if_shared=True)
        return (
            fallback_output,
            PipelineStageTrace(
                node_id=node.node_id,
                op=node.op,
                duration_ms=duration_ms,
                status="fallback",
                detail={
                    "degraded": True,
                    "error_type": error_type,
                    "fallback_node": fallback_target,
                    "reason": reason,
                },
            ),
        )

    return None


def _extract_node_input(node: CompiledNode, kwargs: dict[str, Any]) -> Any:
    """按节点声明的上游顺序从 Haystack 输入槽位组装算子入参。"""
    upstream_count = len(node.upstream_ids)
    if upstream_count == 0:
        return None
    if upstream_count == 1:
        return unwrap_stage_payload(kwargs["in_0"], copy_if_shared=True)
    return [unwrap_stage_payload(kwargs[f"in_{idx}"], copy_if_shared=True) for idx in range(upstream_count)]


def _build_node_input_slots(node: CompiledNode) -> list[str]:
    """生成单个 ``CompiledNode`` 在 Haystack 图上的全部数据与降级输入槽位名。"""
    slots = [f"in_{idx}" for idx in range(len(node.upstream_ids))]
    if isinstance(node.on_unavailable, dict):
        slots.append(FALLBACK_INPUT_SLOT)
    return slots


def _run_awaitable_sync(awaitable: Awaitable[Any], timeout_ms: int | None) -> Any:
    """在同步 Haystack ``Pipeline.run`` 上下文中驱动异步可等待对象并强制超时。"""

    async def _driver() -> Any:
        if timeout_ms is not None:
            return await asyncio.wait_for(awaitable, timeout=timeout_ms / 1000.0)
        return await awaitable

    return asyncio.run(_driver())


def _raise_node_failure(node: CompiledNode, exc: Exception) -> None:
    """按既有错误码协议重抛或包装不可恢复节点异常。"""
    if isinstance(exc, CustomException):
        raise exc
    if isinstance(exc, TimeoutError):
        raise CustomException(
            status_code=504,
            detail=f"流水线节点 {node.node_id}({node.op}) 执行超时",
            custom_code=50401,
        ) from exc
    raise CustomException(
        status_code=500,
        detail=f"流水线节点 {node.node_id}({node.op}) 执行失败: {exc}",
        custom_code=50022,
    ) from exc


@component
class PipelineInputEmitter:
    """将流水线初始输入载荷作为 Haystack 2.x 入口节点广播至各直连下游算子。"""

    def __init__(self, *, fanout: bool = False) -> None:
        """初始化入口广播器并记录下游是否存在多消费者扇出。"""
        self._fanout = fanout

    @component.output_types(payload=Any)
    def run(self, payload: Any) -> dict[str, Any]:
        """同步透传初始输入载荷（封装为防深拷贝引用）。"""
        return {"payload": wrap_stage_payload(payload, shared_fanout=self._fanout)}

    @component.output_types(payload=Any)
    async def run_async(self, payload: Any) -> dict[str, Any]:
        """异步透传初始输入载荷（封装为防深拷贝引用）。"""
        return {"payload": wrap_stage_payload(payload, shared_fanout=self._fanout)}


@component
class CompiledOperatorComponent:
    """面向单个 ``CompiledNode`` 的真实 Haystack 2.x ``@component`` 包装器。"""

    def __init__(
        self,
        node: CompiledNode,
        handler: Callable[..., Any] | None,
        exec_context: dict[str, Any],
        trace_sink: dict[str, PipelineStageTrace] | None = None,
        *,
        fanout: bool = False,
    ) -> None:
        """初始化 Haystack 节点组件并按上游与降级边动态声明输入输出端口。"""
        self._node = node
        self._handler = handler
        self._exec_context = exec_context
        self._trace_sink = trace_sink
        self._fanout = fanout

        input_slot_types: dict[str, Any] = dict.fromkeys(_build_node_input_slots(node), Any)
        component.set_input_types(self, **input_slot_types)
        component.set_output_types(self, payload=Any)

    def _record_trace(self, stage_trace: PipelineStageTrace) -> None:
        """将当前节点的阶段追踪记录写入运行级收集容器。"""
        if self._trace_sink is not None:
            self._trace_sink[self._node.node_id] = stage_trace

    def _handle_missing_handler(self, kwargs: dict[str, Any], started_at: float, span: Any) -> dict[str, Any]:
        """处理算子未注册处理函数的降级或快速失败逻辑。"""
        duration_ms = round((time.perf_counter() - started_at) * 1000.0, 3)
        fallback = (
            None
            if _is_fail_closed_node(self._node)
            else _resolve_fallback_from_kwargs(
                node=self._node,
                kwargs=kwargs,
                reason=f"算子执行器未注册处理函数: {self._node.op}",
                error_type="MissingHandler",
                duration_ms=duration_ms,
            )
        )
        if fallback is not None:
            fallback_output, stage_trace = fallback
            span.set_attribute("status", stage_trace.status)
            span.set_attribute("degraded", True)
            span.set_status(Status(StatusCode.OK))
            self._record_trace(stage_trace)
            return {"payload": wrap_stage_payload(fallback_output, shared_fanout=self._fanout)}

        span.set_attribute("status", "error")
        exc = CustomException(
            status_code=500,
            detail=f"算子执行器未注册处理函数: {self._node.op}（节点 {self._node.node_id}）",
            custom_code=50021,
        )
        span.set_status(Status(StatusCode.ERROR, exc.detail))
        raise exc

    def _handle_recoverable_error(
        self,
        exc: Exception,
        kwargs: dict[str, Any],
        started_at: float,
        span: Any,
    ) -> dict[str, Any]:
        """在遵守 fail_closed 不可绕过前提下执行降级回退或抛出标准异常。"""
        duration_ms = round((time.perf_counter() - started_at) * 1000.0, 3)
        is_fail_closed = _is_fail_closed_node(self._node, exc)
        fallback = (
            None
            if is_fail_closed
            else _resolve_fallback_from_kwargs(
                node=self._node,
                kwargs=kwargs,
                reason=str(exc) or type(exc).__name__,
                error_type=type(exc).__name__,
                duration_ms=duration_ms,
            )
        )
        if fallback is not None:
            fallback_output, stage_trace = fallback
            span.set_attribute("status", stage_trace.status)
            span.set_attribute("degraded", True)
            span.set_status(Status(StatusCode.OK))
            self._record_trace(stage_trace)
            return {"payload": wrap_stage_payload(fallback_output, shared_fanout=self._fanout)}

        span.set_attribute("status", "error")
        span.set_attribute("fail_closed", is_fail_closed)
        span.record_exception(exc)
        span.set_status(Status(StatusCode.ERROR, str(exc) or type(exc).__name__))
        _raise_node_failure(self._node, exc)
        return {"payload": None}

    def run(self, **kwargs: Any) -> dict[str, Any]:
        """同步执行节点逻辑，供离线批处理 ``haystack.Pipeline.run`` 调用。"""
        started_at = time.perf_counter()
        with start_span(
            "pipeline.operator",
            tracer_name="app.pipelines.haystack_runtime",
            kind=SpanKind.INTERNAL,
            attributes={
                "node_id": self._node.node_id,
                "op": self._node.op,
                "status": "running",
            },
        ) as span:
            if self._handler is None:
                return self._handle_missing_handler(kwargs, started_at, span)

            node_input = _extract_node_input(self._node, kwargs)
            handler = self._handler
            is_async = _is_async_handler(handler)

            try:
                if is_async:
                    coro = handler(node_input, self._node.params, self._exec_context)
                    output = _run_awaitable_sync(coro, self._node.timeout_ms)
                else:
                    output = handler(node_input, self._node.params, self._exec_context)
                    if inspect.isawaitable(output):
                        output = _run_awaitable_sync(output, self._node.timeout_ms)
            except _RECOVERABLE_NODE_ERRORS as exc:
                return self._handle_recoverable_error(exc, kwargs, started_at, span)

            duration_ms = round((time.perf_counter() - started_at) * 1000.0, 3)
            stage_trace = PipelineStageTrace(
                node_id=self._node.node_id,
                op=self._node.op,
                duration_ms=duration_ms,
                status="ok",
                detail=summarize_stage_output(output),
            )
            span.set_attribute("status", "ok")
            span.set_status(Status(StatusCode.OK))
            self._record_trace(stage_trace)
            return {"payload": wrap_stage_payload(output, shared_fanout=self._fanout)}

    async def run_async(self, **kwargs: Any) -> dict[str, Any]:
        """异步执行节点逻辑，供在线并发 ``haystack.AsyncPipeline.run_async`` 调用。"""
        started_at = time.perf_counter()
        with start_span(
            "pipeline.operator",
            tracer_name="app.pipelines.haystack_runtime",
            kind=SpanKind.INTERNAL,
            attributes={
                "node_id": self._node.node_id,
                "op": self._node.op,
                "status": "running",
            },
        ) as span:
            if self._handler is None:
                return self._handle_missing_handler(kwargs, started_at, span)

            node_input = _extract_node_input(self._node, kwargs)
            handler = self._handler
            semaphore = _get_operator_semaphore(self._node.op, _resolve_node_max_concurrency(self._node))
            is_async = _is_async_handler(handler)

            async def _invoke_handler() -> Any:
                if is_async:
                    return await handler(node_input, self._node.params, self._exec_context)
                raw_result = await asyncio.to_thread(handler, node_input, self._node.params, self._exec_context)
                if inspect.isawaitable(raw_result):
                    return await raw_result
                return raw_result

            async def _invoke_guarded() -> Any:
                if semaphore is None:
                    return await _invoke_handler()
                async with semaphore:
                    return await _invoke_handler()

            try:
                if self._node.timeout_ms is not None:
                    output = await asyncio.wait_for(_invoke_guarded(), timeout=self._node.timeout_ms / 1000.0)
                else:
                    output = await _invoke_guarded()
            except _RECOVERABLE_NODE_ERRORS as exc:
                return self._handle_recoverable_error(exc, kwargs, started_at, span)

            duration_ms = round((time.perf_counter() - started_at) * 1000.0, 3)
            stage_trace = PipelineStageTrace(
                node_id=self._node.node_id,
                op=self._node.op,
                duration_ms=duration_ms,
                status="ok",
                detail=summarize_stage_output(output),
            )
            span.set_attribute("status", "ok")
            span.set_status(Status(StatusCode.OK))
            self._record_trace(stage_trace)
            return {"payload": wrap_stage_payload(output, shared_fanout=self._fanout)}


def create_haystack_operator_component(
    node: CompiledNode,
    handlers: dict[str, Callable[..., Any]],
    exec_context: dict[str, Any],
    *,
    trace_sink: dict[str, PipelineStageTrace] | None = None,
    fanout: bool = False,
) -> CompiledOperatorComponent:
    """为指定 ``CompiledNode`` 构造可加入 Haystack 2.x 流水线的 ``@component`` 实例。

    Args:
        node: 编译后的单节点计划。
        handlers: 算子标识到处理函数的映射表。
        exec_context: 请求级或任务级执行上下文。
        trace_sink: 可选阶段追踪收集字典。
        fanout: 该节点输出是否被多个下游消费者共享扇出。

    Returns:
        配置好动态输入输出端口的 ``CompiledOperatorComponent`` 实例。
    """
    return CompiledOperatorComponent(
        node=node,
        handler=handlers.get(node.op),
        exec_context=exec_context,
        trace_sink=trace_sink,
        fanout=fanout,
    )


def _wire_haystack_pipeline(
    pipeline: AsyncPipeline | Pipeline,
    compiled: CompiledPipeline,
    handlers: dict[str, Callable[..., Any]],
    exec_context: dict[str, Any],
    *,
    trace_sink: dict[str, PipelineStageTrace] | None = None,
) -> None:
    """将 ``CompiledPipeline`` 的全部节点、数据边与降级边装配至 Haystack 2.x 流水线图。"""
    consumer_counts: dict[str, int] = {}
    for layer in compiled.layers:
        for node_id in layer:
            node = compiled.nodes[node_id]
            for src in node.upstream_ids:
                src_comp = PIPELINE_INPUT_NODE_ID if src == "input" else src
                consumer_counts[src_comp] = consumer_counts.get(src_comp, 0) + 1
            if isinstance(node.on_unavailable, dict):
                fallback_target = node.on_unavailable["use"]
                fallback_src = PIPELINE_INPUT_NODE_ID if fallback_target == "input" else fallback_target
                consumer_counts[fallback_src] = consumer_counts.get(fallback_src, 0) + 1

    pipeline.add_component(
        PIPELINE_INPUT_NODE_ID,
        PipelineInputEmitter(fanout=consumer_counts.get(PIPELINE_INPUT_NODE_ID, 0) > 1),
    )

    for layer in compiled.layers:
        for node_id in layer:
            node = compiled.nodes[node_id]
            comp = create_haystack_operator_component(
                node=node,
                handlers=handlers,
                exec_context=exec_context,
                trace_sink=trace_sink,
                fanout=consumer_counts.get(node_id, 0) > 1,
            )
            pipeline.add_component(node_id, comp)

    for layer in compiled.layers:
        for node_id in layer:
            node = compiled.nodes[node_id]
            for idx, src in enumerate(node.upstream_ids):
                src_comp = PIPELINE_INPUT_NODE_ID if src == "input" else src
                pipeline.connect(f"{src_comp}.payload", f"{node_id}.in_{idx}")
            if isinstance(node.on_unavailable, dict):
                fallback_target = node.on_unavailable["use"]
                fallback_src = PIPELINE_INPUT_NODE_ID if fallback_target == "input" else fallback_target
                pipeline.connect(f"{fallback_src}.payload", f"{node_id}.{FALLBACK_INPUT_SLOT}")


def build_haystack_async_pipeline(
    compiled: CompiledPipeline,
    handlers: dict[str, Callable[..., Any]],
    exec_context: dict[str, Any] | None = None,
    *,
    trace_sink: dict[str, PipelineStageTrace] | None = None,
) -> AsyncPipeline:
    """将已编译 DAG 装配为真实 Haystack 2.x ``AsyncPipeline`` 实例。

    Args:
        compiled: 经 ``compile_pipeline`` 校验生成的不可变流水线计划。
        handlers: 算子标识到同步/异步处理函数的映射表。
        exec_context: 可选执行上下文字典。
        trace_sink: 可选节点追踪收集字典。

    Returns:
        已完成组件注册与全部数据/降级连线的 ``haystack.AsyncPipeline``。
    """
    active_context = exec_context if exec_context is not None else {}
    pipeline = AsyncPipeline()
    _wire_haystack_pipeline(
        pipeline=pipeline,
        compiled=compiled,
        handlers=handlers,
        exec_context=active_context,
        trace_sink=trace_sink,
    )
    return pipeline


def build_haystack_pipeline(
    compiled: CompiledPipeline,
    handlers: dict[str, Callable[..., Any]],
    exec_context: dict[str, Any] | None = None,
    *,
    trace_sink: dict[str, PipelineStageTrace] | None = None,
) -> Pipeline:
    """将已编译 DAG 装配为真实 Haystack 2.x 同步 ``Pipeline`` 实例（用于批处理场景）。

    Args:
        compiled: 经 ``compile_pipeline`` 校验生成的不可变流水线计划。
        handlers: 算子标识到处理函数的映射表。
        exec_context: 可选执行上下文字典。
        trace_sink: 可选节点追踪收集字典。

    Returns:
        已完成组件注册与全部数据/降级连线的 ``haystack.Pipeline``。
    """
    active_context = exec_context if exec_context is not None else {}
    pipeline = Pipeline()
    _wire_haystack_pipeline(
        pipeline=pipeline,
        compiled=compiled,
        handlers=handlers,
        exec_context=active_context,
        trace_sink=trace_sink,
    )
    return pipeline


def collect_topological_traces(
    compiled: CompiledPipeline,
    trace_sink: dict[str, PipelineStageTrace],
) -> list[PipelineStageTrace]:
    """按编译后的拓扑分层顺序整理并返回所有已执行节点的阶段追踪列表。"""
    return [trace_sink[node_id] for layer in compiled.layers for node_id in layer if node_id in trace_sink]


def unwrap_haystack_runtime_error(exc: PipelineRuntimeError) -> Exception:
    """从 Haystack ``PipelineRuntimeError`` 中解包组件抛出的原始业务异常。"""
    cause = exc.__cause__
    if isinstance(cause, Exception):
        return cause
    return exc


__all__ = [
    "FALLBACK_INPUT_SLOT",
    "PIPELINE_INPUT_NODE_ID",
    "CompiledOperatorComponent",
    "PipelineInputEmitter",
    "PipelineRuntimeError",
    "build_haystack_async_pipeline",
    "build_haystack_pipeline",
    "chunk_record_to_haystack_document",
    "collect_topological_traces",
    "create_haystack_operator_component",
    "haystack_document_to_chunk_record",
    "summarize_stage_output",
    "unwrap_haystack_runtime_error",
    "unwrap_stage_payload",
    "wrap_stage_payload",
]
