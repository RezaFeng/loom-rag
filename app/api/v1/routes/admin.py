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
from app.core.enums import AuthMode
from app.core.response import api_response
from app.schemas.common import ApiResponseOut
from app.schemas.pipeline import (
    ApiCredentialCreateIn,
    CanonicalTagUpdateIn,
    KbDirectoriesSaveIn,
    KbReleaseListOut,
    KnowledgeBaseCreateIn,
    KnowledgeBaseSummaryOut,
    OperatorSpecOut,
    PipelineValidateIn,
    PipelineValidateOut,
    QosPolicyUpdateIn,
    ReleasePreviewIn,
    ReleasePreviewOut,
    ReleasePublishIn,
    ReleasePublishOut,
    TagPoolOut,
    TombstoneCreateIn,
)
from app.services.document_service import (
    create_lineage_tombstone,
    delete_canonical_tag,
    delete_lineage_tombstone,
    get_kb_lineage,
    list_canonical_tags,
    update_canonical_tag,
)
from app.services.release_service import (
    activate_kb_release,
    create_api_credential,
    create_knowledge_base,
    get_kb_directories,
    get_monitor_overview,
    get_qos_metrics_snapshot,
    list_api_credentials,
    list_kb_releases,
    list_knowledge_bases,
    list_registered_operators,
    preview_kb_release,
    publish_kb_release,
    revoke_api_credential,
    save_kb_directories,
    update_qos_policy,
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
        summary=payload.summary,
    )
    return api_response(data=result)


@router.get(
    "/kbs",
    response_model=ApiResponseOut[list[KnowledgeBaseSummaryOut]],
    summary="查询租户下所有真实知识库工作空间概览",
)
async def read_knowledge_bases(
    request: Request,
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """发现并聚合租户授权范围内的全部知识库文档、切块、表格与配置绑定统计。"""
    settings: BaseConfig = getattr(request.app.state, "settings", None) or get_config()
    effective_kb_ids = {"*"} if settings.AUTH_MODE == AuthMode.DEV_PASSTHROUGH.value else scope.authorized_kb_ids
    items = await list_knowledge_bases(
        db,
        tenant_id=scope.tenant_id,
        authorized_kb_ids=effective_kb_ids,
    )
    return api_response(data=items)


@router.post(
    "/kbs",
    response_model=ApiResponseOut[KnowledgeBaseSummaryOut],
    summary="创建并初始化新的知识库工作空间",
)
async def create_kb_workspace(
    payload: KnowledgeBaseCreateIn,
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """持久化新的知识库初始不可变发布版本与绑定。"""
    item = await create_knowledge_base(
        db,
        tenant_id=scope.tenant_id,
        name=payload.name,
        kb_id=payload.kb_id,
        template_name=payload.template_name,
        embedding_model=payload.embedding_model,
        ontology_enabled=payload.ontology_enabled,
    )
    return api_response(http_code=201, code=201, data=item)


@router.get(
    "/kbs/{kb_id}/releases",
    response_model=ApiResponseOut[KbReleaseListOut],
    summary="查询知识库配置发布历史与当前生效绑定",
)
async def read_kb_releases(
    kb_id: Annotated[str, Path(min_length=1, max_length=64, description="目标知识库标识")],
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """返回指定知识库的当前绑定与所有不可变发布版本历史记录。"""
    if "*" not in scope.authorized_kb_ids and kb_id not in scope.authorized_kb_ids:
        raise CustomException(status_code=403, detail="当前请求未获目标知识库访问授权", custom_code=40301)
    result = await list_kb_releases(db, tenant_id=scope.tenant_id, kb_id=kb_id)
    return api_response(data=result)


@router.post(
    "/kbs/{kb_id}/releases/{release_code}/activate",
    response_model=ApiResponseOut[ReleasePublishOut],
    summary="原子回滚或切换知识库至指定已有发布版本",
)
async def activate_release(
    kb_id: Annotated[str, Path(min_length=1, max_length=64, description="目标知识库标识")],
    release_code: Annotated[str, Path(min_length=1, max_length=128, description="目标发布版本编码")],
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """通过 CAS 原子切换知识库当前生效的不可变发布版本。"""
    if "*" not in scope.authorized_kb_ids and kb_id not in scope.authorized_kb_ids:
        raise CustomException(status_code=403, detail="当前请求未获目标知识库访问授权", custom_code=40301)
    result = await activate_kb_release(db, tenant_id=scope.tenant_id, kb_id=kb_id, release_code=release_code)
    return api_response(data=result)


@router.get(
    "/kbs/{kb_id}/directories",
    response_model=ApiResponseOut[list[dict[str, Any]]],
    summary="读取知识库持久化的控制台目录树",
)
async def read_kb_directories(
    request: Request,
    kb_id: Annotated[str, Path(min_length=1, max_length=64, description="目标知识库标识")],
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
) -> JSONResponse:
    """从对象存储读取指定知识库的目录树配置。"""
    if "*" not in scope.authorized_kb_ids and kb_id not in scope.authorized_kb_ids:
        raise CustomException(status_code=403, detail="当前请求未获目标知识库访问授权", custom_code=40301)
    settings: BaseConfig = getattr(request.app.state, "settings", None) or get_config()
    storage_client = getattr(request.app.state, "rustfs_client", None)
    dirs = await get_kb_directories(
        tenant_id=scope.tenant_id,
        kb_id=kb_id,
        storage_client=storage_client,
        settings=settings,
    )
    return api_response(data=dirs)


@router.put(
    "/kbs/{kb_id}/directories",
    response_model=ApiResponseOut[list[dict[str, Any]]],
    summary="保存知识库控制台目录树",
)
async def write_kb_directories(
    request: Request,
    payload: KbDirectoriesSaveIn,
    kb_id: Annotated[str, Path(min_length=1, max_length=64, description="目标知识库标识")],
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
) -> JSONResponse:
    """持久化指定知识库的目录树配置。"""
    if "*" not in scope.authorized_kb_ids and kb_id not in scope.authorized_kb_ids:
        raise CustomException(status_code=403, detail="当前请求未获目标知识库访问授权", custom_code=40301)
    settings: BaseConfig = getattr(request.app.state, "settings", None) or get_config()
    storage_client = getattr(request.app.state, "rustfs_client", None)
    dirs = await save_kb_directories(
        tenant_id=scope.tenant_id,
        kb_id=kb_id,
        directories=payload.directories,
        storage_client=storage_client,
        settings=settings,
    )
    return api_response(data=dirs)


@router.get(
    "/monitor/overview",
    response_model=ApiResponseOut[dict[str, Any]],
    summary="查询系统监控总览（引擎状态、实时任务事件与异常文档）",
)
async def read_monitor_overview(
    request: Request,
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """聚合实时解析引擎状态、QoS 水位、最近入库执行/发件箱事件及异常隔离文档。"""
    settings: BaseConfig = getattr(request.app.state, "settings", None) or get_config()
    effective_kb_ids = {"*"} if settings.AUTH_MODE == AuthMode.DEV_PASSTHROUGH.value else scope.authorized_kb_ids
    overview = await get_monitor_overview(
        db,
        tenant_id=scope.tenant_id,
        authorized_kb_ids=effective_kb_ids,
        settings=settings,
        governor=getattr(request.app.state, "qos_governor", None),
        vision_registry=getattr(request.app.state, "vision_registry", None),
        model_gateway=getattr(request.app.state, "model_gateway", None),
    )
    return api_response(data=overview)


@router.post(
    "/qos/policy",
    response_model=ApiResponseOut[dict[str, Any]],
    summary="动态更新运行时 QoS 分时段批量配额与暂停策略",
)
async def apply_qos_policy(
    request: Request,
    payload: QosPolicyUpdateIn,
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
) -> JSONResponse:
    """即时更新运行中 QoS 治理器的批量并发上限与暂停标志。"""
    del scope
    settings: BaseConfig = getattr(request.app.state, "settings", None) or get_config()
    metrics = await update_qos_policy(
        governor=getattr(request.app.state, "qos_governor", None),
        settings=settings,
        day_bulk_quota=payload.day_bulk_quota,
        night_bulk_quota=payload.night_bulk_quota,
        pause_bulk=payload.pause_bulk,
    )
    return api_response(data=metrics)


@router.get(
    "/credentials",
    response_model=ApiResponseOut[list[dict[str, Any]]],
    summary="查询租户持久化的开放接入凭证列表",
)
async def read_credentials(
    request: Request,
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
) -> JSONResponse:
    """列出当前租户已创建的开放接入凭证元数据。"""
    settings: BaseConfig = getattr(request.app.state, "settings", None) or get_config()
    storage_client = getattr(request.app.state, "rustfs_client", None)
    items = await list_api_credentials(
        tenant_id=scope.tenant_id,
        storage_client=storage_client,
        settings=settings,
    )
    return api_response(data=items)


@router.post(
    "/credentials",
    response_model=ApiResponseOut[dict[str, Any]],
    summary="生成并持久化新的开放接入凭证",
)
async def create_credential(
    request: Request,
    payload: ApiCredentialCreateIn,
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
) -> JSONResponse:
    """生成新的开放接入凭证元数据并持久化。"""
    settings: BaseConfig = getattr(request.app.state, "settings", None) or get_config()
    storage_client = getattr(request.app.state, "rustfs_client", None)
    created = await create_api_credential(
        tenant_id=scope.tenant_id,
        name=payload.name,
        scope=payload.scope,
        storage_client=storage_client,
        settings=settings,
    )
    return api_response(http_code=201, code=201, data=created)


@router.delete(
    "/credentials/{cred_id}",
    response_model=ApiResponseOut[dict[str, Any]],
    summary="吊销指定的开放接入凭证",
)
async def remove_credential(
    request: Request,
    cred_id: Annotated[str, Path(min_length=1, max_length=64, description="凭证唯一标识")],
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
) -> JSONResponse:
    """将指定凭证标记为已吊销并持久化。"""
    settings: BaseConfig = getattr(request.app.state, "settings", None) or get_config()
    storage_client = getattr(request.app.state, "rustfs_client", None)
    revoked = await revoke_api_credential(
        tenant_id=scope.tenant_id,
        cred_id=cred_id,
        storage_client=storage_client,
        settings=settings,
    )
    return api_response(data=revoked)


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


@router.patch(
    "/tags/{tag_id}",
    response_model=ApiResponseOut[dict[str, Any]],
    summary="更新标准标签名称、维度与同义别名",
)
async def edit_canonical_tag(
    tag_id: Annotated[int, Path(ge=1, description="标准标签主键 ID")],
    payload: CanonicalTagUpdateIn,
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """持久化修改标准标签池记录。"""
    updated = await update_canonical_tag(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        tag_id=tag_id,
        canonical_name=payload.canonical_name,
        dimension=payload.dimension,
        aliases=payload.aliases,
    )
    return api_response(data=updated)


@router.delete(
    "/tags/{tag_id}",
    response_model=ApiResponseOut[dict[str, Any]],
    summary="删除标准标签池记录",
)
async def remove_canonical_tag(
    tag_id: Annotated[int, Path(ge=1, description="标准标签主键 ID")],
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """删除当前知识库中的指定标准标签记录。"""
    removed = await delete_canonical_tag(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        tag_id=tag_id,
    )
    return api_response(data=removed)


@router.get(
    "/lineage",
    response_model=ApiResponseOut[dict[str, Any]],
    summary="查询知识库真实标准版本血缘关系与废止拦截名单",
)
async def read_lineage(
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """返回文档版本系列、跨文档引用/修订/替代关系及待决废止墓碑列表。"""
    data = await get_kb_lineage(db, tenant_id=scope.tenant_id, kb_id=scope.kb_id)
    return api_response(data=data)


@router.post(
    "/tombstones",
    response_model=ApiResponseOut[dict[str, Any]],
    summary="人工登记标准替代或局部修订拦截记录",
)
async def register_tombstone(
    payload: TombstoneCreateIn,
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """持久化待决废止墓碑并在需要时同步废止库内匹配的旧版文档。"""
    created = await create_lineage_tombstone(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        target_std_key=payload.target_std_key,
        declared_by_doc_uid=payload.declared_by_doc_uid,
        rel_type=payload.rel_type,
        effective_date=payload.effective_date,
        abolish_matching_docs=payload.abolish_matching_docs,
    )
    return api_response(http_code=201, code=201, data=created)


@router.delete(
    "/tombstones/{tombstone_id}",
    response_model=ApiResponseOut[dict[str, Any]],
    summary="解除并删除待决废止拦截记录",
)
async def remove_tombstone(
    tombstone_id: Annotated[int, Path(ge=1, description="拦截墓碑主键 ID")],
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """删除当前知识库中的指定待决废止拦截记录。"""
    removed = await delete_lineage_tombstone(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        tombstone_id=tombstone_id,
    )
    return api_response(data=removed)
