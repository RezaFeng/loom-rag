# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:06:00
# @Author  : yangyuexiong
# @File    : middleware.py
"""请求上下文、耗时记录与敏感信息脱敏中间件。"""

import fnmatch
import json
import time
import uuid
from typing import Any
from urllib.parse import parse_qsl

from fastapi import Request, Response
from loguru import logger
from starlette.middleware.base import BaseHTTPMiddleware, RequestResponseEndpoint

SENSITIVE_KEYWORDS = (
    "password",
    "passwd",
    "secret",
    "token",
    "api_key",
    "apikey",
    "authorization",
    "cookie",
)


def _is_sensitive_key(key: str, extra_headers: set[str]) -> bool:
    """判断键名是否属于需要脱敏的敏感字段。"""
    lowered = key.strip().lower()
    if lowered in extra_headers:
        return True
    return any(keyword in lowered for keyword in SENSITIVE_KEYWORDS)


def mask_mapping(payload: Any, sensitive_keys: set[str]) -> Any:
    """递归脱敏字典或列表中的敏感键值。"""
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
    return payload


class RequestContextMiddleware(BaseHTTPMiddleware):
    """注入请求追踪标识并在日志中对敏感头、查询与请求体脱敏。"""

    def __init__(
        self,
        app: Any,
        log_headers: bool = False,
        log_body: bool = False,
        exclude_paths: list[str] | None = None,
        sensitive_headers: str = "authorization,cookie,set-cookie,x-api-key",
        mask_sensitive_headers: bool = True,
    ) -> None:
        """初始化中间件日志脱敏与路径忽略规则。"""
        super().__init__(app)
        self.log_headers = log_headers
        self.log_body = log_body
        self.exclude_paths = exclude_paths or []
        self.sensitive_headers = {item.strip().lower() for item in sensitive_headers.split(",") if item.strip()}
        self.mask_sensitive_headers = mask_sensitive_headers

    def _is_excluded(self, path: str) -> bool:
        """检查当前路径是否跳过详细请求日志。"""
        return any(fnmatch.fnmatch(path, pattern) for pattern in self.exclude_paths)

    async def dispatch(self, request: Request, call_next: RequestResponseEndpoint) -> Response:
        """记录请求耗时、透传 X-Request-ID 并按配置输出脱敏日志。"""
        request_id = request.headers.get("x-request-id") or uuid.uuid4().hex
        request.state.request_id = request_id
        start_time = time.perf_counter()

        path = request.url.path
        if not self._is_excluded(path):
            log_payload: dict[str, Any] = {
                "method": request.method,
                "path": path,
            }
            if request.url.query:
                query_dict = {key: value for key, value in parse_qsl(request.url.query, keep_blank_values=True)}
                log_payload["query"] = mask_mapping(query_dict, self.sensitive_headers) if self.mask_sensitive_headers else query_dict
            if self.log_headers:
                raw_headers = {key: value for key, value in request.headers.items()}
                log_payload["headers"] = mask_mapping(raw_headers, self.sensitive_headers) if self.mask_sensitive_headers else raw_headers
            if self.log_body and request.method in ("POST", "PUT", "PATCH"):
                body_bytes = await request.body()
                if body_bytes:
                    try:
                        parsed_body = json.loads(body_bytes.decode("utf-8"))
                        log_payload["body"] = mask_mapping(parsed_body, self.sensitive_headers) if self.mask_sensitive_headers else parsed_body
                    except (UnicodeDecodeError, json.JSONDecodeError):
                        log_payload["body_size"] = len(body_bytes)
            logger.bind(request_id=request_id).info(f"HTTP 请求开始: {json.dumps(log_payload, ensure_ascii=False)}")

        response = await call_next(request)
        elapsed_ms = round((time.perf_counter() - start_time) * 1000, 2)
        response.headers["X-Request-ID"] = request_id

        if not self._is_excluded(path):
            logger.bind(request_id=request_id).info(
                f"HTTP 请求完成: method={request.method} path={path} status={response.status_code} elapsed_ms={elapsed_ms}",
            )
        return response
