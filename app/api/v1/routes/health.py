# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:40:00
# @Author  : yangyuexiong
# @File    : health.py
"""提供 API 进程与基础设施组件健康检查路由。"""

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from app.core.config import BaseConfig, get_config
from app.core.enums import ServiceStatus
from app.core.response import api_response
from app.schemas.common import ApiResponseOut
from app.schemas.system import ComponentHealthOut, HealthStatusOut

router = APIRouter(tags=["系统健康"])


@router.get("/health", response_model=ApiResponseOut[HealthStatusOut], summary="检查 API 进程存活状态")
async def health_check(request: Request) -> JSONResponse:
    """返回当前 API 进程的健康状态、运行环境及基础设施组件状态。"""
    settings: BaseConfig = getattr(request.app.state, "settings", None) or get_config()
    raw_components = getattr(request.app.state, "component_health", None) or {}
    components: dict[str, ComponentHealthOut] = {}
    for name, item in raw_components.items():
        if isinstance(item, ComponentHealthOut):
            components[str(name)] = item
        elif isinstance(item, dict):
            components[str(name)] = ComponentHealthOut.model_validate(item)

    overall_status = ServiceStatus.OK
    if any(comp.enabled and comp.status == ServiceStatus.UNAVAILABLE for comp in components.values()):
        overall_status = ServiceStatus.UNAVAILABLE
    elif any(comp.enabled and comp.status == ServiceStatus.DEGRADED for comp in components.values()):
        overall_status = ServiceStatus.DEGRADED

    payload = HealthStatusOut(
        status=overall_status,
        app_name=settings.APP_NAME,
        env=settings.ENV_NAME,
        components=components,
    )
    return api_response(data=payload.model_dump())
