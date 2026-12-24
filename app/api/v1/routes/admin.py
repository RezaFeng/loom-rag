# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:32:00
# @Author  : yangyuexiong
# @File    : admin.py
"""算子目录、流水线静态校验、不可变发布切换、QoS 水位与标签池管理路由。"""

from typing import Annotated, Any

from fastapi import APIRouter, Depends, Path, Query, Request
from fastapi.responses import JSONResponse
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import TenantScope, get_db_session, get_tenant_scope
from app.core.config import BaseConfig, get_config
from app.core.custom_exception import CustomException
from app.core.response import api_response
from app.schemas.common import ApiResponseOut
from app.schemas.pipeline import (
    OperatorSpecOut,
    PipelineValidateIn,
    PipelineValidateOut,
    ReleasePreviewIn,
    ReleasePreviewOut,
    ReleasePublishIn,
    ReleasePublishOut,
    TagPoolOut,
)
from app.services.document_service import list_canonical_tags
from app.services.release_service import (
    get_qos_metrics_snapshot,
    list_registered_operators,
    preview_kb_release,
    publish_kb_release,
    validate_single_pipeline,
)

router = APIRouter(
    prefix="/admin",
    tags=["管理与诊断"],
    dependencies=[Depends(get_tenant_scope)],
)


@router.get(
    "/operators",
    response_model=ApiResponseOut[list[OperatorSpecOut]],
    summary="查询已注册的版本化算子目录",
)
async def list_operators(
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    kind: Annotated[
        str | None,
        Query(min_length=1, max_length=32, description="按算子类型过滤（ingest/retrieve）"),
    ] = None,
) -> JSONResponse:
    """确保内置算子已注册并返回版本化算子规格元数据列表。"""
    del scope
    specs = list_registered_operators(kind=kind)
    return api_response(data=specs)


@router.post(
    "/releases/validate",
    response_model=ApiResponseOut[PipelineValidateOut],
    summary="静态编译并校验单条流水线定义",
)
async def validate_pipeline_release(
    payload: PipelineValidateIn,
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
) -> JSONResponse:
    """执行 YAML/JSON 流水线静态类型、环路、端口兼容性与在线写算子校验。"""
    del scope
    compiled = validate_single_pipeline(payload.definition)
    result = PipelineValidateOut(
        valid=True,
        kind=compiled.kind,
        name=compiled.name,
        version=compiled.version,
        compiled_digest=compiled.compiled_digest,
        node_count=len(compiled.nodes),
        layers=[list(layer) for layer in compiled.layers],
    )
    return api_response(data=result.model_dump())


@router.post(
    "/releases/preview",
    response_model=ApiResponseOut[ReleasePreviewOut],
    summary="隔离预演编译候选发布定义并对比当前生效绑定（零落库）",
)
async def preview_release(
    payload: ReleasePreviewIn,
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """静态编译候选发布中的全部入库路由与检索 Profile，校验策略并输出与当前生效绑定的差异，不写库不切流。"""
    target_kb_id = payload.kb_id or scope.kb_id
    if "*" not in scope.authorized_kb_ids and target_kb_id not in scope.authorized_kb_ids:
        raise CustomException(
            status_code=403,
            detail="当前请求未获目标知识库访问授权",
            custom_code=40301,
        )
    result = await preview_kb_release(
        db,
        tenant_id=scope.tenant_id,
        kb_id=target_kb_id,
        definition=payload.definition,
        release_code=payload.release_code,
    )
    return api_response(data=result)


@router.post(
    "/kbs/{kb_id}/releases",
    response_model=ApiResponseOut[ReleasePublishOut],
    summary="校验并发布知识库不可变版本及 CAS 切换绑定",
)
async def publish_release(
    payload: ReleasePublishIn,
    kb_id: Annotated[str, Path(min_length=1, max_length=64, description="目标知识库标识")],
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """静态校验发布定义中的全部入库与检索图，登记不可变快照并原子切换知识库绑定。"""
    if "*" not in scope.authorized_kb_ids and kb_id not in scope.authorized_kb_ids:
        raise CustomException(
            status_code=403,
            detail="当前请求未获目标知识库访问授权",
            custom_code=40301,
        )
    result = await publish_kb_release(
        db,
        tenant_id=scope.tenant_id,
        kb_id=kb_id,
        release_code=payload.release_code,
        definition=payload.definition,
        expected_revision=payload.expected_revision,
        creator=payload.creator,
    )
    return api_response(data=result)


@router.get(
    "/qos/metrics",
    response_model=ApiResponseOut[dict[str, Any]],
    summary="查询共享算力池 QoS 水位、AIMD 与五舱熔断指标",
)
async def read_qos_metrics(
    request: Request,
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
) -> JSONResponse:
    """输出当前实例或集群级 QoS 信号量、Min-RTT AIMD 与熔断隔离舱实时快照。"""
    del scope
    settings: BaseConfig = getattr(request.app.state, "settings", None) or get_config()
    metrics = await get_qos_metrics_snapshot(
        governor=getattr(request.app.state, "qos_governor", None),
        settings=settings,
    )
    return api_response(data=metrics)


@router.get(
    "/tags/pool",
    response_model=ApiResponseOut[TagPoolOut],
    summary="查询标准标签池与待决废止墓碑列表",
)
async def read_tags_pool(
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """按租户与知识库范围返回动态标准标签池与待决废止墓碑记录。"""
    pool_data = await list_canonical_tags(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
    )
    return api_response(data=pool_data)
