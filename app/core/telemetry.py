# -*- coding: utf-8 -*-
# @Time    : 2026-12-25 11:00:00
# @Author  : yangyuexiong
# @File    : telemetry.py
"""进程内离线 OpenTelemetry 链路追踪初始化与 Span 工具封装。"""

import re
import threading
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar, Token
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from opentelemetry import trace
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor, SpanExporter, SpanProcessor
from opentelemetry.trace import INVALID_SPAN, ProxyTracerProvider, Span, SpanKind, Status, StatusCode, Tracer
from opentelemetry.util.types import AttributeValue

DEFAULT_SERVICE_NAME = "loom-rag"
_INIT_LOCK = threading.Lock()
_BOUND_TRACE_ID: ContextVar[str | None] = ContextVar("loom_trace_id", default=None)
_BOUND_REQUEST_ID: ContextVar[str | None] = ContextVar("loom_request_id", default=None)
_KEY_SEPARATOR_PATTERN = re.compile(r"[\s\-]+")

SENSITIVE_KEYWORDS = (
    "password",
    "passwd",
    "secret",
    "token",
    "x_api_key",
    "api_key",
    "apikey",
    "access_key",
    "secret_key",
    "credential",
    "authorization",
    "cookie",
    "signature",
    "x_amz_signature",
    "x_amz_credential",
    "x_amz_security_token",
    "presigned_url",
    "presigned",
)

SENSITIVE_EXACT_KEYS = frozenset(
    {
        "query",
        "content",
        "content_base64",
        "raw_text",
        "file_bytes",
        "prompt",
        "messages",
    },
)

PRESIGNED_QUERY_MARKERS = (
    "x-amz-signature",
    "x-amz-credential",
    "x-amz-security-token",
    "signature",
)


def _normalize_key_name(key: str) -> str:
    """将键名归一化为小写下划线形式，消除连字符与空白差异。"""
    return _KEY_SEPARATOR_PATTERN.sub("_", key.strip().lower())


def is_sensitive_key(key: str, extra_headers: set[str] | None = None) -> bool:
    """判断键名是否属于需要脱敏的敏感或用户内容字段。"""
    normalized = _normalize_key_name(key)
    if normalized in SENSITIVE_EXACT_KEYS:
        return True
    if extra_headers:
        normalized_extras = {_normalize_key_name(item) for item in extra_headers if item and item.strip()}
        if normalized in normalized_extras:
            return True
    return any(keyword in normalized for keyword in SENSITIVE_KEYWORDS)


def mask_presigned_url(value: str) -> str:
    """对包含对象存储预签名参数的 URL 字符串进行脱敏处理。"""
    lowered = value.lower()
    if "?" not in value or not any(marker in lowered for marker in PRESIGNED_QUERY_MARKERS):
        return value

    parsed = urlsplit(value)
    if not parsed.query:
        return value

    masked_pairs: list[tuple[str, str]] = []
    for query_key, query_val in parse_qsl(parsed.query, keep_blank_values=True):
        if is_sensitive_key(query_key):
            masked_pairs.append((query_key, "***"))
        else:
            masked_pairs.append((query_key, query_val))

    return urlunsplit(
        (
            parsed.scheme,
            parsed.netloc,
            parsed.path,
            urlencode(masked_pairs),
            parsed.fragment,
        ),
    )


def mask_mapping(payload: Any, sensitive_keys: set[str] | None = None) -> Any:
    """递归脱敏字典、列表及预签名 URL 字符串中的敏感信息。"""
    extra_keys = {_normalize_key_name(item) for item in sensitive_keys if item and item.strip()} if sensitive_keys else set()
    if isinstance(payload, dict):
        masked: dict[str, Any] = {}
        for key, value in payload.items():
            if is_sensitive_key(str(key), extra_keys):
                masked[str(key)] = "***"
            else:
                masked[str(key)] = mask_mapping(value, extra_keys)
        return masked
    if isinstance(payload, list):
        return [mask_mapping(item, extra_keys) for item in payload]
    if isinstance(payload, str):
        return mask_presigned_url(payload)
    return payload


def bind_trace_context(
    *,
    trace_id: str | None,
    request_id: str | None,
) -> tuple[Token[str | None], Token[str | None]]:
    """将当前请求或任务的链路追踪标识绑定到 ContextVar 上下文。

    Args:
        trace_id: 链路追踪标识，空字符串规范化为 ``None``。
        request_id: 请求标识，空字符串规范化为 ``None``。

    Returns:
        用于 ``reset_trace_context`` 恢复上下文的二元组 Token。
    """
    normalized_trace_id = trace_id.strip() if isinstance(trace_id, str) and trace_id.strip() else None
    normalized_request_id = request_id.strip() if isinstance(request_id, str) and request_id.strip() else None
    return (_BOUND_TRACE_ID.set(normalized_trace_id), _BOUND_REQUEST_ID.set(normalized_request_id))


def reset_trace_context(tokens: tuple[Token[str | None], Token[str | None]]) -> None:
    """使用绑定阶段返回的 Token 恢复 ContextVar 链路追踪上下文。"""
    trace_token, request_token = tokens
    _BOUND_TRACE_ID.reset(trace_token)
    _BOUND_REQUEST_ID.reset(request_token)


def get_bound_trace_id() -> str | None:
    """返回当前上下文绑定的链路追踪标识。"""
    return _BOUND_TRACE_ID.get()


def get_bound_request_id() -> str | None:
    """返回当前上下文绑定的请求标识。"""
    return _BOUND_REQUEST_ID.get()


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


def has_active_span_processor() -> bool:
    """判断当前全局 TracerProvider 是否已挂载活动的 SpanProcessor（无处理器时跳过 Span 分配）。"""
    provider = trace.get_tracer_provider()
    if isinstance(provider, ProxyTracerProvider):
        return False
    if isinstance(provider, TracerProvider):
        active_processor = getattr(provider, "_active_span_processor", None)
        span_processors = getattr(active_processor, "_span_processors", ())
        return bool(span_processors)
    return True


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
    if not has_active_span_processor():
        yield INVALID_SPAN
        return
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
    "PRESIGNED_QUERY_MARKERS",
    "SENSITIVE_EXACT_KEYS",
    "SENSITIVE_KEYWORDS",
    "Span",
    "SpanKind",
    "Status",
    "StatusCode",
    "Tracer",
    "add_span_processor",
    "bind_trace_context",
    "get_bound_request_id",
    "get_bound_trace_id",
    "get_current_span",
    "get_current_trace_id",
    "get_tracer",
    "has_active_span_processor",
    "init_telemetry",
    "is_sensitive_key",
    "mask_mapping",
    "mask_presigned_url",
    "register_span_exporter",
    "reset_trace_context",
    "start_span",
]
