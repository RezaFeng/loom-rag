# -*- coding: utf-8 -*-
# @Time    : 2026-12-27 01:00:00
# @Author  : yangyuexiong
# @File    : releases.py
"""PR09 不可变方案预览、双代际回填、CAS 切换与安全回滚 REST 路由。"""

from typing import Annotated

from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import TenantScope, get_db_session, get_tenant_scope, require_admin_scope
from app.core.config import BaseConfig, get_config
from app.core.custom_exception import CustomException
from app.core.response import api_response
from app.core.telemetry import get_bound_trace_id
from app.schemas.common import ApiResponseOut
from app.schemas.pipeline import (
    ReleaseBackfillIn,
    ReleasePreviewIn,
    ReleaseRollbackIn,
    ReleaseSwitchIn,
)
from app.services.releases import (
    get_backfill_progress,
    rollback_binding_generation,
    start_generation_backfill,
    switch_binding_generation,
    validate_and_preview_release,
)

router = APIRouter(
    prefix="/releases",
    tags=["方案演进与代际切换"],
    dependencies=[Depends(get_tenant_scope)],
)


def _assert_kb_authorized(scope: TenantScope, kb_id: str) -> None:
    """校验调用方是否具备目标知识库访问授权。"""
    if "*" not in scope.authorized_kb_ids and kb_id not in scope.authorized_kb_ids:
        raise CustomException(
            status_code=403,
            detail="当前请求未获目标知识库访问授权",
            custom_code=40301,
        )


@router.post(
    "/preview",
    response_model=ApiResponseOut[dict],
    summary="严格只读预演候选发布方案，返回节点级编译诊断与五层依赖影响分析",
)
async def preview_release_evolution(
    payload: ReleasePreviewIn,
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """隔离校验候选发布定义的端口兼容性、向量维度与重建范围，严禁修改任何线上绑定或索引。"""
    target_kb_id = payload.kb_id or scope.kb_id
    _assert_kb_authorized(scope, target_kb_id)
    result = await validate_and_preview_release(
        db,
        tenant_id=scope.tenant_id,
        kb_id=target_kb_id,
        candidate_definition=payload.definition,
        release_code=payload.release_code,
    )
    return api_response(data=result)


@router.get("/backfill", response_model=ApiResponseOut[dict], summary="查询代际回填进度与失败项")
async def release_backfill_progress(
    scope: Annotated[TenantScope, Depends(require_admin_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
    kb_id: str | None = None,
) -> JSONResponse:
    """按管理权限与知识库范围查询后台工作。"""
    target = kb_id or scope.kb_id
    _assert_kb_authorized(scope, target)
    return api_response(data=await get_backfill_progress(db, tenant_id=scope.tenant_id, kb_id=target))


@router.post(
    "/backfill",
    response_model=ApiResponseOut[dict],
    summary="启动新代际后台回填并登记增量水位（CAS）",
)
async def start_release_backfill(
    payload: ReleaseBackfillIn,
    scope: Annotated[TenantScope, Depends(require_admin_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """基于 expected_revision CAS 设置 backfill_generation 与 target_release_code 并登记后台工作（需管理员或运维角色）。"""
    target_kb_id = payload.kb_id or scope.kb_id
    _assert_kb_authorized(scope, target_kb_id)
    result = await start_generation_backfill(
        db,
        tenant_id=scope.tenant_id,
        kb_id=target_kb_id,
        target_release_code=payload.target_release_code,
        target_generation=payload.target_generation,
        expected_revision=payload.expected_revision,
        actor=scope.principal_id,
        trace_id=get_bound_trace_id(),
    )
    return api_response(data=result)


@router.post(
    "/switch",
    response_model=ApiResponseOut[dict],
    summary="核验目标代际完整性与积压清零后执行 CAS 原子切流",
)
async def switch_release_generation(
    payload: ReleaseSwitchIn,
    request: Request,
    scope: Annotated[TenantScope, Depends(require_admin_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """核验目标代际切块与增量水位后，通过 expected_revision CAS 一次性切换方案与代际（需管理员或运维角色）。"""
    target_kb_id = payload.kb_id or scope.kb_id
    _assert_kb_authorized(scope, target_kb_id)
    settings: BaseConfig = getattr(request.app.state, "settings", None) or get_config()
    result = await switch_binding_generation(
        db,
        opensearch_gateway=getattr(request.app.state, "opensearch_gateway", None),
        tenant_id=scope.tenant_id,
        kb_id=target_kb_id,
        target_release_code=payload.target_release_code,
        target_generation=payload.target_generation,
        expected_revision=payload.expected_revision,
        actor=scope.principal_id,
        trace_id=get_bound_trace_id(),
        settings=settings,
    )
    return api_response(data=result)


@router.post(
    "/rollback",
    response_model=ApiResponseOut[dict],
    summary="核验目标回滚代际已追平切换后增量变更后执行 CAS 安全回切",
)
async def rollback_release_generation(
    payload: ReleaseRollbackIn,
    request: Request,
    scope: Annotated[TenantScope, Depends(require_admin_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """拒绝未追平增量的过早回切；追平后通过 expected_revision CAS 安全恢复兼容方案与代际（需管理员或运维角色）。"""
    target_kb_id = payload.kb_id or scope.kb_id
    _assert_kb_authorized(scope, target_kb_id)
    settings: BaseConfig = getattr(request.app.state, "settings", None) or get_config()
    result = await rollback_binding_generation(
        db,
        opensearch_gateway=getattr(request.app.state, "opensearch_gateway", None),
        tenant_id=scope.tenant_id,
        kb_id=target_kb_id,
        target_release_code=payload.target_release_code,
        target_generation=payload.target_generation,
        expected_revision=payload.expected_revision,
        actor=scope.principal_id,
        trace_id=get_bound_trace_id(),
        settings=settings,
    )
    return api_response(data=result)
