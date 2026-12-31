# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:25:00
# @Author  : yangyuexiong
# @File    : executor.py
"""基于 Haystack 2.x AsyncPipeline 与 OpenTelemetry 追踪的异步流水线并发执行器。"""

import os
from collections.abc import Callable
from typing import Any

# 在导入 Haystack 运行时前默认关闭外部 PostHog 遥测上报，确保离线内网环境零外网请求。
os.environ.setdefault("HAYSTACK_TELEMETRY_ENABLED", "False")

from app.core.telemetry import SpanKind, Status, StatusCode, start_span
from app.pipelines.compiler import CompiledPipeline
from app.pipelines.contracts import PipelineStageTrace
from app.pipelines.haystack_runtime import (
    PIPELINE_INPUT_NODE_ID,
    PipelineRuntimeError,
    build_haystack_async_pipeline,
    collect_topological_traces,
    unwrap_haystack_runtime_error,
    unwrap_stage_payload,
    wrap_stage_payload,
)


async def execute_pipeline(
    compiled: CompiledPipeline,
    initial_input: Any,
    handlers: dict[str, Callable[..., Any]],
    context: dict[str, Any] | None = None,
) -> tuple[Any, list[PipelineStageTrace]]:
    """通过 Haystack 2.x ``AsyncPipeline.run_async`` 并发执行已编译的流水线 DAG。

    Args:
        compiled: 经 ``compile_pipeline`` 校验生成的不可变流水线执行计划。
        initial_input: 传入入口 ``input`` 的初始载荷（如 ``SourceRef`` 或原始查询文本）。
        handlers: 算子标识 ``op_id`` 到同步/异步处理函数的映射表，签名为
            ``handler(node_input, params, context)``。
        context: 可选的请求级或任务级只读上下文参数；执行期间写入的 ``_`` 前缀诊断键会回写。

    Returns:
        由出口节点结果与按拓扑序排列的 ``PipelineStageTrace`` 列表组成的二元组。

    Raises:
        CustomException: 当未配置降级的必需节点或 fail_closed 节点缺失处理函数、超时或失败时抛出。
    """
    exec_context: dict[str, Any] = dict(context) if context is not None else {}
    trace_sink: dict[str, PipelineStageTrace] = {}
    concurrency_limit = max(4, max((len(layer) for layer in compiled.layers), default=1))

    with start_span(
        "pipeline.execute",
        tracer_name="app.pipelines.executor",
        kind=SpanKind.INTERNAL,
        attributes={
            "pipeline.kind": compiled.kind,
            "pipeline.name": compiled.name,
            "pipeline.version": compiled.version,
            "pipeline.compiled_digest": compiled.compiled_digest,
            "pipeline.output_node": compiled.output_node_id,
            "pipeline.node_count": len(compiled.nodes),
        },
    ) as span:
        hs_pipeline = build_haystack_async_pipeline(
            compiled=compiled,
            handlers=handlers,
            exec_context=exec_context,
            trace_sink=trace_sink,
        )
        try:
            raw_results = await hs_pipeline.run_async(
                data={PIPELINE_INPUT_NODE_ID: {"payload": wrap_stage_payload(initial_input)}},
                include_outputs_from={compiled.output_node_id},
                concurrency_limit=concurrency_limit,
            )
        except PipelineRuntimeError as exc:
            original_exc = unwrap_haystack_runtime_error(exc)
            span.set_status(Status(StatusCode.ERROR, str(original_exc) or type(original_exc).__name__))
            preserved_cause: BaseException | None = original_exc.__cause__
            if preserved_cause is None and original_exc.__context__ is not exc:
                preserved_cause = original_exc.__context__
            if preserved_cause is original_exc:
                preserved_cause = None
            raise original_exc from preserved_cause
        finally:
            if context is not None:
                for key, value in exec_context.items():
                    if key.startswith("_"):
                        context[key] = value

        traces = collect_topological_traces(compiled, trace_sink)
        span.set_attribute("pipeline.stage_count", len(traces))
        span.set_status(Status(StatusCode.OK))
        final_output = unwrap_stage_payload(raw_results[compiled.output_node_id]["payload"], copy_if_shared=False)
        return (final_output, traces)
