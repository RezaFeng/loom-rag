# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:06:00
# @Author  : yangyuexiong
# @File    : exception_handlers.py
"""全局异常处理器注册。"""

from typing import Any

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from loguru import logger
from starlette.exceptions import HTTPException as StarletteHTTPException

from app.core.custom_exception import CustomException
from app.core.telemetry import get_bound_trace_id


def _get_request_id(request: Request) -> str | None:
    """从请求状态或请求头提取关联请求标识。"""
    return getattr(request.state, "request_id", None) or request.headers.get("x-request-id")


def _get_trace_id(request: Request) -> str | None:
    """从请求状态、遥测上下文或请求头提取链路追踪标识。"""
    return getattr(request.state, "trace_id", None) or get_bound_trace_id() or request.headers.get("x-trace-id") or _get_request_id(request)


def _build_error_response(
    code: int,
    message: str,
    http_status: int,
    data: Any = None,
    request_id: str | None = None,
    trace_id: str | None = None,
) -> JSONResponse:
    """组装统一结构的错误 JSON 响应。"""
    content: dict[str, Any] = {
        "code": code,
        "message": message,
    }
    if data is not None:
        content["data"] = data
    if request_id:
        content["request_id"] = request_id
    if trace_id:
        content["trace_id"] = trace_id
    headers: dict[str, str] = {}
    if request_id:
        headers["X-Request-ID"] = request_id
    if trace_id:
        headers["X-Trace-ID"] = trace_id
    return JSONResponse(status_code=http_status, content=content, headers=headers or None)


def register_exception_handlers(app: FastAPI, debug: bool) -> None:
    """向 FastAPI 应用注册全局异常处理器。"""

    @app.exception_handler(CustomException)
    async def custom_exception_handler(request: Request, exc: CustomException) -> JSONResponse:
        """处理业务自定义异常并返回统一结构。"""
        request_id = _get_request_id(request)
        trace_id = _get_trace_id(request)
        response = _build_error_response(
            code=exc.custom_code,
            message=str(exc.detail),
            http_status=exc.status_code,
            data=exc.data,
            request_id=request_id,
            trace_id=trace_id,
        )

        if exc.retry_after_seconds is not None:
            response.headers["Retry-After"] = str(exc.retry_after_seconds)
        return response

    @app.exception_handler(StarletteHTTPException)
    async def http_exception_handler(request: Request, exc: StarletteHTTPException) -> JSONResponse:
        """处理标准 HTTP 异常并保留原状态码。"""
        request_id = _get_request_id(request)
        trace_id = _get_trace_id(request)
        return _build_error_response(
            code=exc.status_code,
            message=str(exc.detail),
            http_status=exc.status_code,
            request_id=request_id,
            trace_id=trace_id,
        )

    @app.exception_handler(RequestValidationError)
    async def validation_exception_handler(request: Request, exc: RequestValidationError) -> JSONResponse:
        """将请求参数校验失败转换为统一错误响应。"""
        request_id = _get_request_id(request)
        error_messages: list[dict[str, Any]] = (
            [
                {
                    "type": "validation_error",
                    "msg": error.get("msg"),
                    "loc": list(error.get("loc", ())),
                    "error_type": error.get("type"),
                }
                for error in exc.errors()
            ]
            if debug
            else []
        )
        return _build_error_response(
            code=400,
            message="缺少必要的参数或参数类型错误",
            http_status=400,
            data=error_messages if debug else None,
            request_id=request_id,
        )

    @app.exception_handler(Exception)
    async def base_exception_handler(request: Request, exc: Exception) -> JSONResponse:
        """记录未捕获异常并按调试开关控制错误明细暴露。"""
        request_id = _get_request_id(request)
        logger.bind(request_id=request_id).exception("未处理的服务器异常")
        data = [str(exc)] if debug else None
        return _build_error_response(
            code=500,
            message="服务器内部错误",
            http_status=500,
            data=data,
            request_id=request_id,
        )
