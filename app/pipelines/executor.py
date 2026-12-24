# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:25:00
# @Author  : yangyuexiong
# @File    : executor.py
"""基于拓扑分层的异步流水线并发执行器。"""

import asyncio
import functools
import inspect
import time
from collections.abc import Callable
from typing import Any
from weakref import WeakKeyDictionary

from app.core.custom_exception import CustomException
from app.pipelines.compiler import CompiledNode, CompiledPipeline
from app.pipelines.contracts import (
    ChunkRecord,
    EvidenceSet,
    IndexBundle,
    PipelineStageTrace,
    QueryPlan,
    RecallHit,
    UnifiedDOM,
    UnitStream,
)
from app.pipelines.registry import global_operator_registry

_OPERATOR_SEMAPHORES: WeakKeyDictionary[asyncio.AbstractEventLoop, dict[tuple[str, int], asyncio.Semaphore]] = WeakKeyDictionary()

_RECOVERABLE_NODE_ERRORS = (
    TimeoutError,
    CustomException,
    RuntimeError,
    OSError,
    ValueError,
    LookupError,
)


def _summarize_output(output: Any) -> dict[str, Any]:
    """提取节点输出摘要用于阶段追踪诊断。"""
    if isinstance(output, UnitStream):
        summary: dict[str, Any] = {
            "schema_version": output.schema_version,
            "input_family": output.input_family,
            "doc_format": output.doc_format,
            "page_count": len(output.pages),
            "probed": output.probed,
            "vision_resolved": output.vision_resolved,
            "warning_count": len(output.warnings),
        }
        if output.metrics:
            summary["metrics"] = dict(output.metrics)
        return summary
    if isinstance(output, UnifiedDOM):
        return {
            "schema_version": "dom_ref/v1",
            "root_node_count": len(output.root_nodes),
            "page_probe_count": len(output.page_probes),
            "relation_count": len(output.relations),
            "warning_count": len(output.warnings),
            "total_tokens": output.total_tokens,
        }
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


def _resolve_fallback(
    node: CompiledNode,
    initial_input: Any,
    outputs: dict[str, Any],
    reason: str,
    error_type: str,
    duration_ms: float,
) -> tuple[Any, PipelineStageTrace] | None:
    """按节点 ``on_unavailable`` 策略计算降级输出与追踪信息。"""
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
        fallback_output = initial_input if fallback_target == "input" else outputs[fallback_target]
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


async def _execute_node(
    node: CompiledNode,
    initial_input: Any,
    outputs: dict[str, Any],
    handlers: dict[str, Callable[..., Any]],
    exec_context: dict[str, Any],
) -> tuple[str, Any, PipelineStageTrace]:
    """执行单个流水线节点，统一执行同步线程卸载、单算子并发信号量、超时与降级回退。"""
    started_at = time.perf_counter()
    handler = handlers.get(node.op)
    if handler is None:
        duration_ms = round((time.perf_counter() - started_at) * 1000.0, 3)
        fallback = _resolve_fallback(
            node=node,
            initial_input=initial_input,
            outputs=outputs,
            reason=f"算子执行器未注册处理函数: {node.op}",
            error_type="MissingHandler",
            duration_ms=duration_ms,
        )
        if fallback is not None:
            return (node.node_id, fallback[0], fallback[1])
        raise CustomException(
            status_code=500,
            detail=f"算子执行器未注册处理函数: {node.op}（节点 {node.node_id}）",
            custom_code=50021,
        )

    upstream_values = [initial_input if src == "input" else outputs[src] for src in node.upstream_ids]
    node_input: Any = upstream_values[0] if len(upstream_values) == 1 else upstream_values
    semaphore = _get_operator_semaphore(node.op, _resolve_node_max_concurrency(node))
    is_async = _is_async_handler(handler)

    async def _invoke_handler() -> Any:
        if is_async:
            return await handler(node_input, node.params, exec_context)
        raw_result = await asyncio.to_thread(handler, node_input, node.params, exec_context)
        if inspect.isawaitable(raw_result):
            return await raw_result
        return raw_result

    async def _invoke_guarded() -> Any:
        if semaphore is None:
            return await _invoke_handler()
        async with semaphore:
            return await _invoke_handler()

    try:
        if node.timeout_ms is not None:
            output = await asyncio.wait_for(_invoke_guarded(), timeout=node.timeout_ms / 1000.0)
        else:
            output = await _invoke_guarded()
    except _RECOVERABLE_NODE_ERRORS as exc:
        duration_ms = round((time.perf_counter() - started_at) * 1000.0, 3)
        is_fail_closed = False
        if isinstance(exc, CustomException) and exc.custom_code == 50311:
            is_fail_closed = True
        else:
            try:
                spec = global_operator_registry.get(node.op)
                if getattr(spec, "fail_closed", False) or getattr(spec, "failure_semantics", "") == "fail_closed":
                    is_fail_closed = True
            except CustomException:
                pass
        fallback = (
            None
            if is_fail_closed
            else _resolve_fallback(
                node=node,
                initial_input=initial_input,
                outputs=outputs,
                reason=str(exc) or type(exc).__name__,
                error_type=type(exc).__name__,
                duration_ms=duration_ms,
            )
        )
        if fallback is not None:
            return (node.node_id, fallback[0], fallback[1])
        if isinstance(exc, CustomException):
            raise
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

    duration_ms = round((time.perf_counter() - started_at) * 1000.0, 3)
    trace = PipelineStageTrace(
        node_id=node.node_id,
        op=node.op,
        duration_ms=duration_ms,
        status="ok",
        detail=_summarize_output(output),
    )
    return (node.node_id, output, trace)


async def execute_pipeline(
    compiled: CompiledPipeline,
    initial_input: Any,
    handlers: dict[str, Callable[..., Any]],
    context: dict[str, Any] | None = None,
) -> tuple[Any, list[PipelineStageTrace]]:
    """按编译后的拓扑分层并发执行整条流水线。

    Args:
        compiled: 经 ``compile_pipeline`` 校验生成的不可变流水线执行计划。
        initial_input: 传入入口 ``input`` 的初始载荷（如 ``SourceRef`` 或原始查询文本）。
        handlers: 算子标识 ``op_id`` 到同步/异步处理函数的映射表，签名为
            ``handler(node_input, params, context)``。
        context: 可选的请求级或任务级只读上下文参数。

    Returns:
        由出口节点结果与所有节点 ``PipelineStageTrace`` 列表组成的二元组。

    Raises:
        CustomException: 当未配置降级的必需节点缺失处理函数、超时或失败时抛出。
    """
    exec_context: dict[str, Any] = dict(context) if context is not None else {}
    outputs: dict[str, Any] = {}
    traces: list[PipelineStageTrace] = []

    try:
        for layer in compiled.layers:
            layer_results = await asyncio.gather(
                *[
                    _execute_node(
                        node=compiled.nodes[node_id],
                        initial_input=initial_input,
                        outputs=outputs,
                        handlers=handlers,
                        exec_context=exec_context,
                    )
                    for node_id in layer
                ]
            )
            for node_id, output, trace in layer_results:
                outputs[node_id] = output
                traces.append(trace)
    finally:
        if context is not None:
            for key, value in exec_context.items():
                if key.startswith("_"):
                    context[key] = value

    return (outputs[compiled.output_node_id], traces)
