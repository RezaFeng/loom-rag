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
from app.schemas.system import HealthStatusOut, LivenessStatusOut
from app.services.health_service import (
    HEALTH_SNAPSHOT_TTL_SECONDS,
    evaluate_liveness,
    evaluate_runtime_health,
)

router = APIRouter(tags=["系统健康"])


async def _evaluate_from_request(request: Request, *, cache_ttl_seconds: float = 0.0) -> HealthStatusOut:
    """从应用状态提取依赖引用并执行单飞健康探测（可选短 TTL 快照复用），同时刷新健康缓存。"""
    settings: BaseConfig = getattr(request.app.state, "settings", None) or get_config()
    payload = await evaluate_runtime_health(
        settings=settings,
        sync_executor=getattr(request.app.state, "sync_executor", None),
        redis_client=getattr(request.app.state, "redis_client", None),
        vector_store=getattr(request.app.state, "vector_store", None),
        rustfs_client=getattr(request.app.state, "rustfs_client", None),
        model_gateway=getattr(request.app.state, "model_gateway", None),
        cache_ttl_seconds=cache_ttl_seconds,
    )
    request.app.state.component_health = payload.components
    return payload


@router.get("/health", response_model=ApiResponseOut[HealthStatusOut], summary="检查 API 运行态与基础设施组件健康状态")
async def health_check(request: Request) -> JSONResponse:
    """返回当前 API 进程的整体运行状态、就绪标志、受损能力与组件探测结果（3 秒单飞快照缓存）。"""
    payload = await _evaluate_from_request(request, cache_ttl_seconds=HEALTH_SNAPSHOT_TTL_SECONDS)
    return api_response(data=payload.model_dump())


@router.get("/health/live", response_model=ApiResponseOut[LivenessStatusOut], summary="检查 API 进程存活探针")
async def health_liveness(request: Request) -> JSONResponse:
    """仅检测 API 进程自身是否存活，不访问外部依赖。"""
    settings: BaseConfig = getattr(request.app.state, "settings", None) or get_config()
    liveness = evaluate_liveness(settings)
    return api_response(data=liveness.model_dump())


@router.get("/health/ready", response_model=ApiResponseOut[HealthStatusOut], summary="检查 API 核心依赖就绪探针")
async def health_readiness(request: Request) -> JSONResponse:
    """主动探测全部核心外部依赖，任一必需依赖不可用时返回 HTTP 503 与受损能力清单。"""
    payload = await _evaluate_from_request(request)
    if payload.ready:
        return api_response(data=payload.model_dump())

    failed_names = [name for name, comp in payload.components.items() if comp.required and comp.status == ServiceStatus.UNAVAILABLE]
    return api_response(
        http_code=503,
        code=50310,
        message=f"核心依赖未就绪: {', '.join(failed_names)}",
        data=payload.model_dump(),
    )
