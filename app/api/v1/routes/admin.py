# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:32:00
# @Author  : yangyuexiong
# @File    : admin.py
"""算子目录、流水线静态校验、不可变发布切换、QoS 水位与标签池管理路由。"""

from typing import Annotated, Any

from fastapi import APIRouter, Depends, Header, Path, Query, Request
from fastapi.responses import JSONResponse
from loguru import logger
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import (
    TenantScope,
    ensure_kb_authorized,
    get_db_session,
    get_tenant_scope,
    require_admin_scope,
)
from app.core.config import BaseConfig, get_config
from app.core.custom_exception import CustomException
from app.core.enums import AuthMode
from app.core.response import api_response
from app.core.telemetry import get_bound_trace_id
from app.schemas.common import ApiResponseOut
from app.schemas.pipeline import (
    ApiCredentialCreateIn,
    CanonicalTagUpdateIn,
    KbDirectoriesSaveIn,
    KbReleaseListOut,
    KnowledgeBaseCreateIn,
    KnowledgeBaseSummaryOut,
    OperatorSpecOut,
    OutboxReplayIn,
    PipelineValidateIn,
    PipelineValidateOut,
    QosPolicyUpdateIn,
    ReleasePreviewIn,
    ReleasePreviewOut,
    ReleasePublishIn,
    ReleasePublishOut,
    RunRetryIn,
    TagPoolOut,
    TombstoneCreateIn,
)
from app.services.access import (
    create_api_credential,
    evict_credential_cache,
    list_api_credentials,
    revoke_api_credential,
)
from app.services.catalog import (
    create_knowledge_base,
    get_kb_directories,
    list_knowledge_bases,
    save_kb_directories,
)
from app.services.document_service import (
    get_kb_lineage,
    list_canonical_tags,
)
from app.services.documents.mutations import (
    create_lineage_tombstone,
    delete_lineage_tombstone,
)
from app.services.operations import (
    get_monitor_overview,
    get_qos_metrics_snapshot,
    replay_outbox_event_by_operator,
    retry_ingest_run_by_operator,
    update_qos_policy,
)
from app.services.publication.delivery import dispatch_single_outbox_event
from app.services.publication.mutations import replace_tag_facet_across_active_builds_in_tx
from app.services.releases import (
    activate_kb_release,
    list_kb_releases,
    list_registered_operators,
    preview_kb_release,
    publish_kb_release,
    validate_single_pipeline,
)
from app.services.vocabulary import delete_canonical_tag_row, update_canonical_tag_row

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
    request: Request,
    kb_id: Annotated[str, Path(min_length=1, max_length=64, description="目标知识库标识")],
    scope: Annotated[TenantScope, Depends(require_admin_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """静态校验发布定义中的全部入库与检索图，登记不可变快照并原子切换知识库绑定。"""
    if "*" not in scope.authorized_kb_ids and kb_id not in scope.authorized_kb_ids:
        raise CustomException(
            status_code=403,
            detail="当前请求未获目标知识库访问授权",
            custom_code=40301,
        )
    settings: BaseConfig = getattr(request.app.state, "settings", None) or get_config()
    result = await publish_kb_release(
        db,
        activate=payload.activate,
        tenant_id=scope.tenant_id,
        kb_id=kb_id,
        release_code=payload.release_code,
        definition=payload.definition,
        expected_revision=payload.expected_revision,
        creator=scope.principal_id,
        summary=payload.summary,
        model_gateway=getattr(request.app.state, "model_gateway", None),
        settings=settings,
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
    scope: Annotated[TenantScope, Depends(require_admin_scope)],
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
    request: Request,
    kb_id: Annotated[str, Path(min_length=1, max_length=64, description="目标知识库标识")],
    release_code: Annotated[str, Path(min_length=1, max_length=128, description="目标发布版本编码")],
    scope: Annotated[TenantScope, Depends(require_admin_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """通过 CAS 原子切换知识库当前生效的不可变发布版本。"""
    if "*" not in scope.authorized_kb_ids and kb_id not in scope.authorized_kb_ids:
        raise CustomException(status_code=403, detail="当前请求未获目标知识库访问授权", custom_code=40301)
    settings: BaseConfig = getattr(request.app.state, "settings", None) or get_config()
    result = await activate_kb_release(
        db,
        tenant_id=scope.tenant_id,
        kb_id=kb_id,
        release_code=release_code,
        model_gateway=getattr(request.app.state, "model_gateway", None),
        settings=settings,
    )
    return api_response(data=result)


@router.get(
    "/kbs/{kb_id}/directories",
    response_model=ApiResponseOut[list[dict[str, Any]]],
    summary="读取知识库持久化的控制台目录树",
)
async def read_kb_directories(
    kb_id: Annotated[str, Path(min_length=1, max_length=64, description="目标知识库标识")],
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """从数据库读取指定知识库的受控目录树配置。"""
    if "*" not in scope.authorized_kb_ids and kb_id not in scope.authorized_kb_ids:
        raise CustomException(status_code=403, detail="当前请求未获目标知识库访问授权", custom_code=40301)
    dirs = await get_kb_directories(
        db,
        tenant_id=scope.tenant_id,
        kb_id=kb_id,
    )
    return api_response(data=dirs)


@router.put(
    "/kbs/{kb_id}/directories",
    response_model=ApiResponseOut[list[dict[str, Any]]],
    summary="保存知识库控制台目录树",
)
async def write_kb_directories(
    payload: KbDirectoriesSaveIn,
    kb_id: Annotated[str, Path(min_length=1, max_length=64, description="目标知识库标识")],
    scope: Annotated[TenantScope, Depends(require_admin_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """将指定知识库的受控目录树持久化至数据库。"""
    if "*" not in scope.authorized_kb_ids and kb_id not in scope.authorized_kb_ids:
        raise CustomException(status_code=403, detail="当前请求未获目标知识库访问授权", custom_code=40301)
    dirs = await save_kb_directories(
        db,
        tenant_id=scope.tenant_id,
        kb_id=kb_id,
        directories=payload.directories,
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
    scope: Annotated[TenantScope, Depends(require_admin_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """持久化并即时更新运行中 QoS 治理器的批量并发上限与暂停标志（需管理员或运维角色）。"""
    settings: BaseConfig = getattr(request.app.state, "settings", None) or get_config()
    metrics = await update_qos_policy(
        db,
        tenant_id=scope.tenant_id,
        governor=getattr(request.app.state, "qos_governor", None),
        settings=settings,
        day_bulk_quota=payload.day_bulk_quota,
        night_bulk_quota=payload.night_bulk_quota,
        pause_bulk=payload.pause_bulk,
        updated_by=scope.principal_id,
        expected_revision=payload.expected_revision,
        trace_id=getattr(request.state, "trace_id", None),
    )
    return api_response(data=metrics)


@router.get(
    "/credentials",
    response_model=ApiResponseOut[list[dict[str, Any]]],
    summary="查询租户持久化的开放接入凭证列表",
)
async def read_credentials(
    scope: Annotated[TenantScope, Depends(require_admin_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """列出当前租户已创建的开放接入凭证元数据（需管理员或运维角色）。"""
    items = await list_api_credentials(
        db,
        tenant_id=scope.tenant_id,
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
    scope: Annotated[TenantScope, Depends(require_admin_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """生成新的开放接入凭证元数据并持久化至数据库（需管理员或运维角色，禁止 operator 签发 admin 级凭证）。"""
    if payload.scope == "admin" and scope.role.strip().lower() != "admin":
        raise CustomException(
            status_code=403,
            detail="仅 admin 角色可签发 admin 级开放接入凭证，operator 禁止提权签发",
            custom_code=40302,
        )
    if payload.authorized_kb_ids:
        requested_kbs = [item.strip() for item in payload.authorized_kb_ids if item.strip()]
        if "*" not in scope.authorized_kb_ids:
            for item in requested_kbs:
                if item not in scope.authorized_kb_ids:
                    raise CustomException(
                        status_code=403,
                        detail=f"当前管理员未获目标知识库授权: kb_id={item}",
                        custom_code=40301,
                    )
        target_kbs = requested_kbs
        target_kb_id = requested_kbs[0] if requested_kbs else scope.kb_id
    else:
        target_kbs = sorted(scope.authorized_kb_ids)
        target_kb_id = scope.kb_id

    created = await create_api_credential(
        db,
        tenant_id=scope.tenant_id,
        name=payload.name,
        scope=payload.scope,
        kb_id=target_kb_id,
        authorized_kb_ids=target_kbs,
        allow_historical=payload.allow_historical,
        creator=scope.principal_id,
        trace_id=getattr(request.state, "trace_id", None),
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
    scope: Annotated[TenantScope, Depends(require_admin_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """将指定凭证在数据库中标记为已吊销并立即阻断后续请求（需管理员或运维角色）。"""
    revoked = await revoke_api_credential(
        db,
        tenant_id=scope.tenant_id,
        cred_id=cred_id,
        actor=scope.principal_id,
        trace_id=getattr(request.state, "trace_id", None),
    )
    evict_credential_cache(cred_id=cred_id)
    return api_response(data=revoked)


@router.post(
    "/runs/{run_uid}/retry",
    response_model=ApiResponseOut[dict[str, Any]],
    summary="受审计重试失败/隔离/取消入库任务（创建关联新 run_uid）",
)
async def retry_ingest_run(
    request: Request,
    run_uid: Annotated[str, Path(min_length=1, max_length=36, description="待重试的原入库任务唯一标识")],
    payload: RunRetryIn,
    scope: Annotated[TenantScope, Depends(require_admin_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
    idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key", max_length=128)] = None,
) -> JSONResponse:
    """按管理员/运维权限幂等重试终态失败任务，不覆盖原终态并写入操作审计日志。"""
    effective_key = (payload.idempotency_key or idempotency_key or f"retry:{run_uid}").strip()
    result = await retry_ingest_run_by_operator(
        db,
        tenant_id=scope.tenant_id,
        authorized_kb_ids=scope.authorized_kb_ids,
        run_uid=run_uid,
        actor=scope.principal_id,
        is_admin=scope.is_admin,
        reason=payload.reason,
        idempotency_key=effective_key,
        trace_id=getattr(request.state, "trace_id", None),
    )
    return api_response(data=result)


@router.post(
    "/outbox/{event_id}/replay",
    response_model=ApiResponseOut[dict[str, Any]],
    summary="受审计重放死信发件箱事件（DEAD -> PENDING）",
)
async def replay_outbox_event(
    request: Request,
    event_id: Annotated[int, Path(ge=1, description="待重放的死信发件箱事件 ID")],
    payload: OutboxReplayIn,
    scope: Annotated[TenantScope, Depends(require_admin_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
    idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key", max_length=128)] = None,
) -> JSONResponse:
    """按管理员/运维权限幂等重放 DEAD 态发件箱目标并记录完整审计链。"""
    effective_key = (payload.idempotency_key or idempotency_key or f"replay:{event_id}").strip()
    result = await replay_outbox_event_by_operator(
        db,
        tenant_id=scope.tenant_id,
        authorized_kb_ids=scope.authorized_kb_ids,
        event_id=event_id,
        actor=scope.principal_id,
        is_admin=scope.is_admin,
        reason=payload.reason,
        idempotency_key=effective_key,
        trace_id=getattr(request.state, "trace_id", None),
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
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """从数据库同步最新策略版本并输出当前实例或集群级 QoS 信号量、Min-RTT AIMD 与熔断隔离舱实时快照。"""
    settings: BaseConfig = getattr(request.app.state, "settings", None) or get_config()
    metrics = await get_qos_metrics_snapshot(
        db,
        tenant_id=scope.tenant_id,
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
    request: Request,
    tag_id: Annotated[int, Path(ge=1, description="标准标签主键 ID")],
    payload: CanonicalTagUpdateIn,
    scope: Annotated[TenantScope, Depends(require_admin_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """持久化修改标准标签池记录；规范名、维度变更或别名归并时同步刷新活跃构建标签分面（免重解析）。"""
    await ensure_kb_authorized(db, request=request, scope=scope, target_kb_id=scope.kb_id)
    trace_id = get_bound_trace_id() or getattr(request.state, "trace_id", None)
    updated = await update_canonical_tag_row(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        tag_id=tag_id,
        canonical_name=payload.canonical_name,
        dimension=payload.dimension,
        aliases=payload.aliases,
        actor=scope.principal_id,
        trace_id=trace_id,
    )

    old_facet = str(updated.get("old_facet") or "").strip()
    new_facet = str(updated.get("new_facet") or "").strip()
    new_dim = str(updated.get("dimension") or "").strip().lower()
    new_name = str(updated.get("canonical_name") or "").strip()

    outbox_events = []
    if old_facet and new_facet and old_facet != new_facet:
        outbox_events.extend(
            await replace_tag_facet_across_active_builds_in_tx(
                db,
                tenant_id=scope.tenant_id,
                kb_id=scope.kb_id,
                old_facet=old_facet,
                new_facet=new_facet,
                auto_commit=True,
            ),
        )
    if new_dim and new_name and payload.aliases:
        for raw_alias in payload.aliases:
            alias_clean = str(raw_alias).strip()
            if not alias_clean or alias_clean == new_name:
                continue
            alias_facet = f"{new_dim}:{alias_clean}"
            if alias_facet != new_facet:
                outbox_events.extend(
                    await replace_tag_facet_across_active_builds_in_tx(
                        db,
                        tenant_id=scope.tenant_id,
                        kb_id=scope.kb_id,
                        old_facet=alias_facet,
                        new_facet=new_facet,
                        auto_commit=True,
                    ),
                )

    if outbox_events:
        settings: BaseConfig = getattr(request.app.state, "settings", None) or get_config()
        vector_store = getattr(request.app.state, "vector_store", None)
        if vector_store is not None or getattr(settings, "QDRANT_ENABLED", False) or str(getattr(settings, "QDRANT_URL", "")).strip():
            for outbox_event in outbox_events:
                try:
                    await dispatch_single_outbox_event(
                        db,
                        outbox_event,
                        vector_store=vector_store,
                        settings=settings,
                    )
                except Exception as exc:  # noqa: BLE001
                    logger.warning(
                        f"标准标签归并 Outbox 立即同步 Qdrant 失败，将由后台重试保障一致: tag_id={tag_id}, event_id={outbox_event.id}, err={exc}",
                    )

    return api_response(data=updated)


@router.delete(
    "/tags/{tag_id}",
    response_model=ApiResponseOut[dict[str, Any]],
    summary="删除标准标签池记录",
)
async def remove_canonical_tag(
    request: Request,
    tag_id: Annotated[int, Path(ge=1, description="标准标签主键 ID")],
    scope: Annotated[TenantScope, Depends(require_admin_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """删除当前知识库中的指定标准标签记录。"""
    await ensure_kb_authorized(db, request=request, scope=scope, target_kb_id=scope.kb_id)
    trace_id = get_bound_trace_id() or getattr(request.state, "trace_id", None)
    removed = await delete_canonical_tag_row(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        tag_id=tag_id,
        actor=scope.principal_id,
        trace_id=trace_id,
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
    scope: Annotated[TenantScope, Depends(require_admin_scope)],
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
    scope: Annotated[TenantScope, Depends(require_admin_scope)],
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
