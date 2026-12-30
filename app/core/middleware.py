# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:40:00
# @Author  : yangyuexiong
# @File    : middleware.py
"""请求上下文、链路追踪标识透传与敏感信息脱敏中间件（纯 ASGI 实现）。"""

import json
import time
import uuid
from typing import Any
from urllib.parse import parse_qsl

from loguru import logger
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from app.core.config import get_config
from app.core.response import api_response
from app.core.telemetry import (
    PRESIGNED_QUERY_MARKERS,
    SENSITIVE_EXACT_KEYS,
    SENSITIVE_KEYWORDS,
    SpanKind,
    Status,
    StatusCode,
    bind_trace_context,
    has_active_span_processor,
    mask_mapping,
    mask_presigned_url,
    reset_trace_context,
    start_span,
)

MAX_LOG_BODY_BYTES = 4096

SKIPPED_BODY_CONTENT_TYPE_PREFIXES = (
    "multipart/",
    "image/",
    "audio/",
    "video/",
    "application/octet-stream",
    "application/pdf",
    "application/zip",
    "application/gzip",
    "application/x-tar",
    "application/vnd.",
    "application/msword",
)


def _is_skipped_body_content_type(content_type: str) -> bool:
    """判断请求 Content-Type 是否属于应跳过记录的二进制或表单上传类型。"""
    media_type = content_type.split(";", 1)[0].strip().lower()
    if not media_type:
        return False
    return media_type.startswith(SKIPPED_BODY_CONTENT_TYPE_PREFIXES)


def _compile_exclude_paths(patterns: list[str] | None) -> tuple[frozenset[str], tuple[str, ...]]:
    """将排除路径列表预编译为精确匹配集合与前缀元组，消除每请求 fnmatch 扫描开销。"""
    exact: set[str] = set()
    prefixes: list[str] = []
    for raw_pattern in patterns or ():
        pattern = raw_pattern.strip()
        if not pattern:
            continue
        if pattern.endswith("*"):
            prefix = pattern.rstrip("*")
            if prefix:
                prefixes.append(prefix)
        else:
            exact.add(pattern)
    return frozenset(exact), tuple(dict.fromkeys(prefixes))


class RequestContextMiddleware:
    """纯 ASGI 请求上下文中间件：注入追踪标识、按需产出 Span 并在调试模式下脱敏记录日志。"""

    def __init__(
        self,
        app: ASGIApp,
        log_headers: bool = False,
        log_body: bool = False,
        exclude_paths: list[str] | None = None,
        sensitive_headers: str = "authorization,cookie,set-cookie,x-api-key",
        mask_sensitive_headers: bool = True,
        max_log_body_bytes: int = MAX_LOG_BODY_BYTES,
        log_requests: bool | None = None,
    ) -> None:
        """初始化中间件日志脱敏、请求体字节上限与路径忽略规则。"""
        self.app = app
        self.log_headers = bool(log_headers)
        self.log_body = bool(log_body)
        self.log_requests = bool(self.log_headers or self.log_body) if log_requests is None else bool(log_requests)
        self.exclude_paths = list(exclude_paths or ())
        self._exclude_exact, self._exclude_prefixes = _compile_exclude_paths(self.exclude_paths)
        self.sensitive_headers = {item.strip().lower() for item in sensitive_headers.split(",") if item.strip()}
        self.mask_sensitive_headers = bool(mask_sensitive_headers)
        self.max_log_body_bytes = min(MAX_LOG_BODY_BYTES, max(0, int(max_log_body_bytes)))

    def _is_excluded(self, path: str) -> bool:
        """检查当前路径是否跳过详细请求日志（O(1) 集合匹配 + 前缀元组匹配）。"""
        return path in self._exclude_exact or (bool(self._exclude_prefixes) and path.startswith(self._exclude_prefixes))

    async def _read_bounded_body_for_log(
        self,
        receive: Receive,
        *,
        content_type: str,
        content_length_raw: str | None,
        log_payload: dict[str, Any],
    ) -> Receive:
        """在不缓存超大或二进制上传体的前提下读取上限 4096 字节并构造下游重放 receive。"""
        if self.max_log_body_bytes <= 0:
            return receive
        if _is_skipped_body_content_type(content_type):
            log_payload["body_skipped"] = "binary_or_multipart"
            return receive
        if content_length_raw is None:
            log_payload["body_skipped"] = "missing_content_length"
            return receive
        try:
            content_length = int(content_length_raw)
        except ValueError:
            log_payload["body_skipped"] = "invalid_content_length"
            return receive
        if content_length <= 0:
            return receive
        if content_length > self.max_log_body_bytes:
            log_payload["body_truncated"] = True
            log_payload["body_size"] = content_length
            return receive

        buffered_messages: list[Message] = []
        chunks: list[bytes] = []
        total_read = 0
        while True:
            message = await receive()
            buffered_messages.append(message)
            if message.get("type") != "http.request":
                break
            chunk = message.get("body") or b""
            if chunk:
                chunks.append(chunk)
                total_read += len(chunk)
            if not message.get("more_body", False) or total_read > self.max_log_body_bytes:
                break

        body_bytes = b"".join(chunks)
        if body_bytes:
            if len(body_bytes) > self.max_log_body_bytes:
                log_payload["body_truncated"] = True
                log_payload["body_size"] = len(body_bytes)
            else:
                try:
                    parsed_body = json.loads(body_bytes.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError):
                    log_payload["body_size"] = len(body_bytes)
                else:
                    extra_keys = self.sensitive_headers if self.mask_sensitive_headers else set()
                    log_payload["body"] = mask_mapping(parsed_body, extra_keys)

        msg_iter = iter(buffered_messages)

        async def _replay_receive() -> Message:
            next_msg = next(msg_iter, None)
            if next_msg is not None:
                return next_msg
            return await receive()

        return _replay_receive

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        """执行纯 ASGI 请求上下文透传、条件追踪与脱敏日志记录。"""
        if scope.get("type") != "http":
            await self.app(scope, receive, send)
            return

        raw_headers = scope.get("headers") or ()
        request_id: str | None = None
        trace_id: str | None = None
        content_type = ""
        content_length_raw: str | None = None
        for raw_key, raw_val in raw_headers:
            key_lower = raw_key.lower()
            if key_lower == b"x-request-id":
                decoded = raw_val.decode("latin-1").strip()
                if decoded:
                    request_id = decoded
            elif key_lower == b"x-trace-id":
                decoded = raw_val.decode("latin-1").strip()
                if decoded:
                    trace_id = decoded
            elif key_lower == b"content-type":
                content_type = raw_val.decode("latin-1")
            elif key_lower == b"content-length":
                content_length_raw = raw_val.decode("latin-1").strip()

        if request_id is None:
            request_id = uuid.uuid4().hex
        if trace_id is None:
            trace_id = uuid.uuid4().hex

        state = scope.setdefault("state", {})
        state["request_id"] = request_id
        state["trace_id"] = trace_id

        method = str(scope.get("method") or "GET")
        path = str(scope.get("path") or "/")
        should_log = self.log_requests and not self._is_excluded(path)
        start_time = time.perf_counter() if should_log else 0.0
        bound_logger = logger.bind(request_id=request_id, trace_id=trace_id) if should_log else None

        req_id_header = (b"x-request-id", request_id.encode("latin-1"))
        trace_id_header = (b"x-trace-id", trace_id.encode("latin-1"))
        status_code = 500

        async def _send_wrapper(message: Message) -> None:
            nonlocal status_code
            if message["type"] == "http.response.start":
                status_code = int(message["status"])
                existing_headers = list(message.get("headers") or ())
                filtered = [pair for pair in existing_headers if pair[0].lower() not in (b"x-request-id", b"x-trace-id")]
                filtered.append(req_id_header)
                filtered.append(trace_id_header)
                message = {**message, "headers": filtered}
            await send(message)

        tokens = bind_trace_context(trace_id=trace_id, request_id=request_id)
        try:
            effective_receive = receive
            if should_log and bound_logger is not None:
                log_payload: dict[str, Any] = {
                    "method": method,
                    "path": path,
                }
                query_bytes = scope.get("query_string") or b""
                if query_bytes:
                    query_str = query_bytes.decode("latin-1")
                    query_dict = dict(parse_qsl(query_str, keep_blank_values=True))
                    log_payload["query"] = mask_mapping(query_dict, self.sensitive_headers) if self.mask_sensitive_headers else query_dict
                if self.log_headers:
                    headers_dict = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in raw_headers}
                    log_payload["headers"] = mask_mapping(headers_dict, self.sensitive_headers) if self.mask_sensitive_headers else headers_dict
                if self.log_body and method in ("POST", "PUT", "PATCH"):
                    effective_receive = await self._read_bounded_body_for_log(
                        receive,
                        content_type=content_type,
                        content_length_raw=content_length_raw,
                        log_payload=log_payload,
                    )
                bound_logger.info(f"HTTP 请求开始: {json.dumps(log_payload, ensure_ascii=False)}")

            if has_active_span_processor():
                with start_span(
                    f"HTTP {method} {path}",
                    tracer_name="app.core.middleware",
                    kind=SpanKind.SERVER,
                    attributes={
                        "http.method": method,
                        "http.route": path,
                        "loom.trace_id": trace_id,
                        "loom.request_id": request_id,
                    },
                ) as span:
                    await self.app(scope, effective_receive, _send_wrapper)
                    matched_route = scope.get("route")
                    matched_route_path = getattr(matched_route, "path", None)
                    if isinstance(matched_route_path, str) and matched_route_path:
                        span.set_attribute("http.route", matched_route_path)
                        span.update_name(f"HTTP {method} {matched_route_path}")
                    span.set_attribute("http.status_code", status_code)
                    if status_code >= 500:
                        span.set_status(Status(StatusCode.ERROR, f"HTTP {status_code}"))
                    else:
                        span.set_status(Status(StatusCode.OK))
            else:
                await self.app(scope, effective_receive, _send_wrapper)

            if should_log and bound_logger is not None:
                elapsed_ms = round((time.perf_counter() - start_time) * 1000, 2)
                bound_logger.info(
                    f"HTTP 请求完成: method={method} path={path} status={status_code} elapsed_ms={elapsed_ms}",
                )
        finally:
            reset_trace_context(tokens)


class _BodyBudgetExceededError(Exception):
    """内部控制流异常：用于流式接收体超限时立即中止并输出 413 响应。"""

    def __init__(self, *, limit_bytes: int, detail: str) -> None:
        super().__init__(detail)
        self.limit_bytes = limit_bytes
        self.detail = detail


class RequestBodyBudgetMiddleware:
    """纯 ASGI 请求体预算中间件：在解析表单或 JSON 前强制拦截超大上传与内联载荷（支持无 Content-Length 流式分块）。"""

    def __init__(self, app: Any) -> None:
        """保存下游 ASGI 应用实例。"""
        self.app = app

    @staticmethod
    def _resolve_budget(scope: dict[str, Any]) -> tuple[int, str] | None:
        """按请求路径与当前动态配置计算请求体总字节预算。"""
        if scope.get("method") != "POST":
            return None
        path = str(scope.get("path") or "").rstrip("/")
        app_obj = scope.get("app")
        app_state = getattr(app_obj, "state", None)
        settings = getattr(app_state, "settings", None)
        if settings is None:
            settings = get_config()

        if path == "/v1/documents/upload":
            max_upload = max(1, int(getattr(settings, "KB_MAX_UPLOAD_BYTES", 104_857_600)))
            overhead = max(0, int(getattr(settings, "KB_MULTIPART_OVERHEAD_BYTES", 2_097_152)))
            limit = max_upload + overhead
            return limit, f"上传请求体总大小超过上限 {limit} 字节（文件上限 {max_upload} + 表单开销 {overhead}）"
        if path == "/v1/documents":
            limit = max(1, int(getattr(settings, "KB_MAX_INLINE_JSON_BYTES", 10_485_760)))
            return limit, f"内联 JSON 请求体超过上限 {limit} 字节，大文件请改用 POST /v1/documents/upload 流式上传"
        return None

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        """执行 Content-Length 预检与流式分块增量计数，超限时立即返回 413/41301。"""
        if scope.get("type") != "http":
            await self.app(scope, receive, send)
            return

        budget_info = self._resolve_budget(scope)
        if budget_info is None:
            await self.app(scope, receive, send)
            return

        limit_bytes, detail = budget_info
        for raw_key, raw_val in scope.get("headers") or ():
            if raw_key.lower() == b"content-length":
                try:
                    content_length = int(raw_val.decode("ascii").strip())
                except (UnicodeDecodeError, ValueError):
                    break
                if content_length > limit_bytes:
                    await self._send_413(scope, receive, send, detail=detail)
                    return
                break

        received_bytes = 0
        budget_exceeded = False
        response_started = False

        async def _bounded_receive() -> dict[str, Any]:
            nonlocal received_bytes, budget_exceeded
            message: dict[str, Any] = await receive()
            if message.get("type") == "http.request":
                body = message.get("body") or b""
                received_bytes += len(body)
                if received_bytes > limit_bytes:
                    budget_exceeded = True
                    raise _BodyBudgetExceededError(limit_bytes=limit_bytes, detail=detail)
            return message

        async def _tracking_send(message: dict[str, Any]) -> None:
            nonlocal response_started
            if budget_exceeded:
                return
            if message.get("type") == "http.response.start":
                response_started = True
            await send(message)

        try:
            await self.app(scope, _bounded_receive, _tracking_send)
        except _BodyBudgetExceededError:
            budget_exceeded = True

        if budget_exceeded and not response_started:
            await self._send_413(scope, receive, send, detail=detail)

    @staticmethod
    async def _send_413(scope: dict[str, Any], receive: Any, send: Any, *, detail: str) -> None:
        """输出统一格式的 413/41301 JSON 错误响应。"""
        response = api_response(
            http_code=413,
            code=41301,
            message=detail,
            data={"error_code": "PAYLOAD_TOO_LARGE", "limit_exceeded": True},
        )
        await response(scope, receive, send)


__all__ = [
    "MAX_LOG_BODY_BYTES",
    "PRESIGNED_QUERY_MARKERS",
    "SENSITIVE_EXACT_KEYS",
    "SENSITIVE_KEYWORDS",
    "RequestBodyBudgetMiddleware",
    "RequestContextMiddleware",
    "mask_mapping",
    "mask_presigned_url",
]
