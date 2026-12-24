# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:08:00
# @Author  : yangyuexiong
# @File    : health.py
"""提供 API 进程健康检查路由。"""

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from app.core.config import BaseConfig, get_config
from app.core.enums import ServiceStatus
from app.core.response import api_response
from app.schemas.common import ApiResponseOut
from app.schemas.system import HealthStatusOut

router = APIRouter(tags=["系统健康"])


@router.get("/health", response_model=ApiResponseOut[HealthStatusOut], summary="检查 API 进程存活状态")
async def health_check(request: Request) -> JSONResponse:
    """返回当前 API 进程的健康状态与运行环境信息。"""
    settings: BaseConfig = getattr(request.app.state, "settings", None) or get_config()
    payload = HealthStatusOut(
        status=ServiceStatus.OK,
        app_name=settings.APP_NAME,
        env=settings.ENV_NAME,
    )
    return api_response(data=payload.model_dump())
