# -*- coding: utf-8 -*-
# @Time    : 2026-12-25 11:00:00
# @Author  : yangyuexiong
# @File    : telemetry.py
"""进程内离线 OpenTelemetry 链路追踪初始化与 Span 工具封装。"""

import threading
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from typing import Any

from opentelemetry import trace
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor, SpanExporter, SpanProcessor
from opentelemetry.trace import ProxyTracerProvider, Span, SpanKind, Status, StatusCode, Tracer
from opentelemetry.util.types import AttributeValue

DEFAULT_SERVICE_NAME = "loom-rag"
_INIT_LOCK = threading.Lock()


def _coerce_attribute_value(value: Any) -> AttributeValue:
    """将任意属性值规范化为 OpenTelemetry 支持的基础类型。"""
    if isinstance(value, (bool, str, bytes, int, float)):
        return value
    if isinstance(value, (list, tuple)):
        if all(isinstance(item, bool) for item in value):
            return list(value)
        if all(isinstance(item, int) and not isinstance(item, bool) for item in value):
            return list(value)
        if all(isinstance(item, float) for item in value):
            return list(value)
        if all(isinstance(item, str) for item in value):
            return list(value)
        return [str(item) for item in value]
    return str(value)


def _normalize_attributes(attributes: Mapping[str, Any] | None) -> dict[str, AttributeValue]:
    """过滤空值并将属性映射转换为 OpenTelemetry 合法属性字典。"""
    if not attributes:
        return {}
    normalized: dict[str, AttributeValue] = {}
    for key, value in attributes.items():
        if value is None:
            continue
        normalized[str(key)] = _coerce_attribute_value(value)
    return normalized


def init_telemetry(service_name: str = DEFAULT_SERVICE_NAME) -> trace.TracerProvider:
    """幂等初始化进程内离线 TracerProvider，严禁覆盖已存在的测试或生产提供方。

    Args:
        service_name: 上报至 OpenTelemetry Resource 的服务名称。

    Returns:
        当前全局生效的 ``TracerProvider`` 实例。
    """
    current = trace.get_tracer_provider()
    if not isinstance(current, ProxyTracerProvider):
        return current

    with _INIT_LOCK:
        current = trace.get_tracer_provider()
        if not isinstance(current, ProxyTracerProvider):
            return current
        # 默认采用纯进程内 SDK TracerProvider，不挂载外网导出器以保证 100% 离线安全。
        provider = TracerProvider(resource=Resource.create({"service.name": service_name}))
        trace.set_tracer_provider(provider)
        return provider


def get_tracer(name: str = DEFAULT_SERVICE_NAME) -> Tracer:
    """获取命名 OpenTelemetry Tracer，并在首次调用时按需完成离线幂等初始化。

    Args:
        name: 模块或组件对应的 Tracer 名称。

    Returns:
        OpenTelemetry ``Tracer`` 实例。
    """
    init_telemetry()
    return trace.get_tracer(name)


def add_span_processor(processor: SpanProcessor) -> bool:
    """向当前进程内 SDK ``TracerProvider`` 追加 Span 处理器。

    Args:
        processor: 待挂载的 OpenTelemetry ``SpanProcessor``。

    Returns:
        若当前提供方为 SDK ``TracerProvider`` 且成功注册返回 ``True``，否则返回 ``False``。
    """
    provider = init_telemetry()
    if isinstance(provider, TracerProvider):
        provider.add_span_processor(processor)
        return True
    return False


def register_span_exporter(exporter: SpanExporter) -> SimpleSpanProcessor | None:
    """以同步内存方式挂载 Span 导出器（常用于本地诊断与单元测试）。

    Args:
        exporter: 待挂载的 OpenTelemetry ``SpanExporter``。

    Returns:
        挂载成功时返回创建的 ``SimpleSpanProcessor``，否则返回 ``None``。
    """
    processor = SimpleSpanProcessor(exporter)
    if add_span_processor(processor):
        return processor
    return None


def set_span_attributes(span: Span, attributes: Mapping[str, Any] | None) -> None:
    """向指定 Span 批量写入经过类型安全规范化的属性。

    Args:
        span: 目标 OpenTelemetry Span。
        attributes: 待写入的属性键值对映射。
    """
    for key, value in _normalize_attributes(attributes).items():
        span.set_attribute(key, value)


def get_current_span() -> Span:
    """返回当前上下文中活跃的 OpenTelemetry Span。"""
    return trace.get_current_span()


def get_current_trace_id() -> str | None:
    """返回当前活跃 Span 的 32 位小写十六进制 Trace ID；无有效 Span 时返回 ``None``。"""
    span_context = trace.get_current_span().get_span_context()
    if not span_context.is_valid:
        return None
    return f"{span_context.trace_id:032x}"


@contextmanager
def start_span(
    name: str,
    *,
    tracer_name: str = DEFAULT_SERVICE_NAME,
    kind: SpanKind = SpanKind.INTERNAL,
    attributes: Mapping[str, Any] | None = None,
    record_exception: bool = True,
) -> Iterator[Span]:
    """创建并激活一个受管理的 OpenTelemetry Span 上下文。

    Args:
        name: Span 名称。
        tracer_name: 创建该 Span 的 Tracer 名称。
        kind: Span 类型（默认 ``SpanKind.INTERNAL``）。
        attributes: 可选初始属性字典。
        record_exception: 发生未捕获异常时是否自动记录异常事件并标记错误状态。

    Yields:
        当前激活的 ``Span`` 实例。
    """
    tracer = get_tracer(tracer_name)
    safe_attributes = _normalize_attributes(attributes)
    with tracer.start_as_current_span(
        name,
        kind=kind,
        attributes=safe_attributes,
        record_exception=record_exception,
        set_status_on_exception=record_exception,
    ) as span:
        yield span


__all__ = [
    "DEFAULT_SERVICE_NAME",
    "Span",
    "SpanKind",
    "Status",
    "StatusCode",
    "Tracer",
    "add_span_processor",
    "get_current_span",
    "get_current_trace_id",
    "get_tracer",
    "init_telemetry",
    "register_span_exporter",
    "set_span_attributes",
    "start_span",
]
