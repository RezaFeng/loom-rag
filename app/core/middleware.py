# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:40:00
# @Author  : yangyuexiong
# @File    : middleware.py
"""请求上下文、链路追踪标识透传与敏感信息脱敏中间件。"""

import fnmatch
import json
import time
import uuid
from typing import Any
from urllib.parse import parse_qsl

from fastapi import Request, Response
from loguru import logger
from starlette.middleware.base import BaseHTTPMiddleware, RequestResponseEndpoint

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


class RequestContextMiddleware(BaseHTTPMiddleware):
    """注入请求与链路追踪标识并在日志中对敏感头、查询与请求体脱敏。"""

    def __init__(
        self,
        app: Any,
        log_headers: bool = False,
        log_body: bool = False,
        exclude_paths: list[str] | None = None,
        sensitive_headers: str = "authorization,cookie,set-cookie,x-api-key",
        mask_sensitive_headers: bool = True,
        max_log_body_bytes: int = MAX_LOG_BODY_BYTES,
    ) -> None:
        """初始化中间件日志脱敏、请求体字节上限与路径忽略规则。"""
        super().__init__(app)
        self.log_headers = log_headers
        self.log_body = log_body
        self.exclude_paths = exclude_paths or []
        self.sensitive_headers = {item.strip().lower() for item in sensitive_headers.split(",") if item.strip()}
        self.mask_sensitive_headers = mask_sensitive_headers
        self.max_log_body_bytes = min(MAX_LOG_BODY_BYTES, max(0, int(max_log_body_bytes)))

    def _is_excluded(self, path: str) -> bool:
        """检查当前路径是否跳过详细请求日志。"""
        return any(fnmatch.fnmatch(path, pattern) for pattern in self.exclude_paths)

    async def _attach_bounded_body_log(self, request: Request, log_payload: dict[str, Any]) -> None:
        """在不缓存超大或二进制上传体的前提下，记录上限 4096 字节的脱敏请求体摘要。"""
        if self.max_log_body_bytes <= 0:
            return
        if _is_skipped_body_content_type(request.headers.get("content-type", "")):
            log_payload["body_skipped"] = "binary_or_multipart"
            return

        content_length_raw = request.headers.get("content-length")
        transfer_encoding = request.headers.get("transfer-encoding", "").lower()
        if content_length_raw is None and "chunked" in transfer_encoding:
            log_payload["body_skipped"] = "chunked_stream"
            return

        if content_length_raw is not None:
            try:
                content_length = int(content_length_raw)
            except ValueError:
                log_payload["body_skipped"] = "invalid_content_length"
                return
            if content_length <= 0:
                return
            if content_length > self.max_log_body_bytes:
                log_payload["body_truncated"] = True
                log_payload["body_size"] = content_length
                return

        body_bytes = await request.body()
        if not body_bytes:
            return
        if len(body_bytes) > self.max_log_body_bytes:
            log_payload["body_truncated"] = True
            log_payload["body_size"] = len(body_bytes)
            return

        try:
            parsed_body = json.loads(body_bytes.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            log_payload["body_size"] = len(body_bytes)
            return

        extra_keys = self.sensitive_headers if self.mask_sensitive_headers else set()
        log_payload["body"] = mask_mapping(parsed_body, extra_keys)

    async def dispatch(self, request: Request, call_next: RequestResponseEndpoint) -> Response:
        """记录请求耗时、透传 X-Request-ID 与 X-Trace-ID 并按配置输出脱敏日志。"""
        request_id = request.headers.get("x-request-id") or uuid.uuid4().hex
        trace_id = request.headers.get("x-trace-id") or uuid.uuid4().hex
        request.state.request_id = request_id
        request.state.trace_id = trace_id
        start_time = time.perf_counter()

        bound_logger = logger.bind(request_id=request_id, trace_id=trace_id)
        path = request.url.path
        span_name = f"HTTP {request.method} {path}"
        tokens = bind_trace_context(trace_id=trace_id, request_id=request_id)
        try:
            with start_span(
                span_name,
                tracer_name="app.core.middleware",
                kind=SpanKind.SERVER,
                attributes={
                    "http.method": request.method,
                    "http.route": path,
                    "loom.trace_id": trace_id,
                    "loom.request_id": request_id,
                },
            ) as span:
                if not self._is_excluded(path):
                    log_payload: dict[str, Any] = {
                        "method": request.method,
                        "path": path,
                    }
                    if request.url.query:
                        query_dict = dict(parse_qsl(request.url.query, keep_blank_values=True))
                        log_payload["query"] = mask_mapping(query_dict, self.sensitive_headers) if self.mask_sensitive_headers else query_dict
                    if self.log_headers:
                        raw_headers = dict(request.headers.items())
                        log_payload["headers"] = mask_mapping(raw_headers, self.sensitive_headers) if self.mask_sensitive_headers else raw_headers
                    if self.log_body and request.method in ("POST", "PUT", "PATCH"):
                        await self._attach_bounded_body_log(request, log_payload)
                    bound_logger.info(f"HTTP 请求开始: {json.dumps(log_payload, ensure_ascii=False)}")

                response = await call_next(request)
                matched_route = request.scope.get("route")
                matched_route_path = getattr(matched_route, "path", None)
                if isinstance(matched_route_path, str) and matched_route_path:
                    span.set_attribute("http.route", matched_route_path)
                    span.update_name(f"HTTP {request.method} {matched_route_path}")
                span.set_attribute("http.status_code", response.status_code)
                if response.status_code >= 500:
                    span.set_status(Status(StatusCode.ERROR, f"HTTP {response.status_code}"))
                else:
                    span.set_status(Status(StatusCode.OK))

                elapsed_ms = round((time.perf_counter() - start_time) * 1000, 2)
                response.headers["X-Request-ID"] = request_id
                response.headers["X-Trace-ID"] = trace_id

                if not self._is_excluded(path):
                    bound_logger.info(
                        f"HTTP 请求完成: method={request.method} path={path} status={response.status_code} elapsed_ms={elapsed_ms}",
                    )
                return response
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
