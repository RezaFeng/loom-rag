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
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from fastapi import Request, Response
from loguru import logger
from starlette.middleware.base import BaseHTTPMiddleware, RequestResponseEndpoint

from app.core.telemetry import SpanKind, Status, StatusCode, start_span

MAX_LOG_BODY_BYTES = 4096

SENSITIVE_KEYWORDS = (
    "password",
    "passwd",
    "secret",
    "token",
    "api_key",
    "apikey",
    "access_key",
    "secret_key",
    "credential",
    "authorization",
    "cookie",
    "signature",
    "x-amz-signature",
    "x-amz-credential",
    "x-amz-security-token",
    "presigned_url",
    "presigned",
)

SENSITIVE_EXACT_KEYS = frozenset(
    {
        "query",
        "content",
    },
)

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

PRESIGNED_QUERY_MARKERS = (
    "x-amz-signature",
    "x-amz-credential",
    "x-amz-security-token",
    "signature",
)


def _is_sensitive_key(key: str, extra_headers: set[str]) -> bool:
    """判断键名是否属于需要脱敏的敏感或用户内容字段。"""
    lowered = key.strip().lower()
    if lowered in extra_headers or lowered in SENSITIVE_EXACT_KEYS:
        return True
    return any(keyword in lowered for keyword in SENSITIVE_KEYWORDS)


def _is_skipped_body_content_type(content_type: str) -> bool:
    """判断请求 Content-Type 是否属于应跳过记录的二进制或表单上传类型。"""
    media_type = content_type.split(";", 1)[0].strip().lower()
    if not media_type:
        return False
    return media_type.startswith(SKIPPED_BODY_CONTENT_TYPE_PREFIXES)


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
        if _is_sensitive_key(query_key, set()):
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


def mask_mapping(payload: Any, sensitive_keys: set[str]) -> Any:
    """递归脱敏字典、列表及预签名 URL 字符串中的敏感信息。"""
    if isinstance(payload, dict):
        masked: dict[str, Any] = {}
        for key, value in payload.items():
            if _is_sensitive_key(str(key), sensitive_keys):
                masked[str(key)] = "***"
            else:
                masked[str(key)] = mask_mapping(value, sensitive_keys)
        return masked
    if isinstance(payload, list):
        return [mask_mapping(item, sensitive_keys) for item in payload]
    if isinstance(payload, str):
        return mask_presigned_url(payload)
    return payload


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
