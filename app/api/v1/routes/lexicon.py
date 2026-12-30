# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:42:00
# @Author  : yangyuexiong
# @File    : lexicon.py
"""受控词库冷启动、YAML/CSV 词包导入导出、馆藏标签地图、模板继承与候选同义词审核路由。"""

from typing import Annotated

from fastapi import APIRouter, Body, Depends, Path, Query, Request
from fastapi.responses import JSONResponse
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import (
    TenantScope,
    ensure_kb_authorized,
    get_db_session,
    get_tenant_scope,
    require_admin_scope,
)
from app.core.config import BaseConfig, get_config
from app.core.enums import AuthMode
from app.core.response import api_response
from app.core.telemetry import get_bound_trace_id
from app.schemas.common import ApiResponseOut
from app.schemas.lexicon import (
    LexiconBootstrapIn,
    LexiconBootstrapOut,
    LexiconCandidateListOut,
    LexiconCandidateReviewIn,
    LexiconCandidateReviewOut,
    LexiconPackageExportOut,
    LexiconPackageImportIn,
    LexiconPackageImportOut,
    SynonymListOut,
    TaxonomyInheritanceIn,
    TaxonomyInheritanceOut,
    TaxonomySummaryOut,
)
from app.services.vocabulary import (
    bootstrap_corpus_lexicon,
    build_kb_taxonomy_summary,
    export_lexicon_package,
    import_lexicon_package,
    list_kb_synonyms,
    list_lexicon_candidates,
    review_lexicon_candidate,
    set_kb_inherited_ids,
)

router = APIRouter(
    prefix="/lexicon",
    tags=["词库与同义词"],
    dependencies=[Depends(get_tenant_scope)],
)


async def _verify_inherited_kbs_if_scoped(
    db: AsyncSession,
    *,
    request: Request,
    scope: TenantScope,
    inherited_kb_ids: list[str] | None,
) -> None:
    """在显式授权边界或非开发透传模式下，校验每个声明继承的模板知识库均在当前主体授权集合内。"""
    if not inherited_kb_ids:
        return
    settings: BaseConfig = getattr(request.app.state, "settings", None) or get_config()
    has_explicit_auth_header = request.headers.get("x-authorized-kb-ids") is not None
    if settings.AUTH_MODE == AuthMode.DEV_PASSTHROUGH and not has_explicit_auth_header:
        return
    for raw_kid in inherited_kb_ids:
        cleaned = str(raw_kid).strip()
        if cleaned:
            await ensure_kb_authorized(
                db,
                request=request,
                scope=scope,
                target_kb_id=cleaned,
                detail=f"当前请求未获目标模板知识库访问授权: kb_id={cleaned}",
            )


@router.post(
    "/bootstrap",
    response_model=ApiResponseOut[LexiconBootstrapOut],
    summary="触发语料词库冷启动扫描与幂等入库",
)
async def trigger_lexicon_bootstrap(
    request: Request,
    scope: Annotated[TenantScope, Depends(require_admin_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
    payload: Annotated[LexiconBootstrapIn | None, Body()] = None,
) -> JSONResponse:
    """扫描当前知识库活跃切块语料并幂等提取高频领域词条与同义词。"""
    target_kb_id = await ensure_kb_authorized(db, request=request, scope=scope, target_kb_id=scope.kb_id)
    opts = payload or LexiconBootstrapIn()
    result = await bootstrap_corpus_lexicon(
        db,
        scope.tenant_id,
        target_kb_id,
        min_freq=opts.min_freq,
        max_terms=opts.max_terms,
        min_term_len=opts.min_term_len,
        max_term_len=opts.max_term_len,
        storage_client=getattr(request.app.state, "rustfs_client", None),
        settings=getattr(request.app.state, "settings", None),
    )
    return api_response(data=result)


@router.get(
    "/synonyms",
    response_model=ApiResponseOut[SynonymListOut],
    summary="查询当前知识库有效同义词列表",
)
async def read_kb_synonyms(
    request: Request,
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
    include_advisory: Annotated[bool, Query(description="是否包含待审 ADVISORY 同义词（默认仅已转正）")] = False,
    kb_id: Annotated[str | None, Query(min_length=1, max_length=64, description="可选目标知识库标识")] = None,
) -> JSONResponse:
    """列出当前租户与知识库下全部有效同义词明细与检索扩展映射表。"""
    target_kb_id = await ensure_kb_authorized(db, request=request, scope=scope, target_kb_id=kb_id or scope.kb_id)
    result = await list_kb_synonyms(
        db,
        scope.tenant_id,
        target_kb_id,
        include_advisory=include_advisory,
    )
    return api_response(data=result)


@router.post(
    "/packages/import",
    response_model=ApiResponseOut[LexiconPackageImportOut],
    summary="幂等原子导入 YAML 或 CSV 分类标签与同义词词包",
)
async def import_kb_lexicon_package(
    request: Request,
    payload: LexiconPackageImportIn,
    scope: Annotated[TenantScope, Depends(require_admin_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
    kb_id: Annotated[str | None, Query(min_length=1, max_length=64, description="可选目标知识库标识")] = None,
) -> JSONResponse:
    """校验并原子导入 YAML/CSV 分类标签树与受控同义词包；任意行失败或触碰 Spec-Diff Veto 整批回滚。"""
    target_kb_id = await ensure_kb_authorized(db, request=request, scope=scope, target_kb_id=kb_id or scope.kb_id)
    await _verify_inherited_kbs_if_scoped(
        db,
        request=request,
        scope=scope,
        inherited_kb_ids=payload.inherited_kb_ids,
    )
    trace_id = get_bound_trace_id() or getattr(request.state, "trace_id", None)
    result = await import_lexicon_package(
        db,
        tenant_id=scope.tenant_id,
        kb_id=target_kb_id,
        fmt=payload.format,
        content=payload.content,
        inherited_kb_ids=payload.inherited_kb_ids,
        actor=scope.principal_id,
        trace_id=trace_id,
    )
    return api_response(data=result)


@router.get(
    "/packages/export",
    response_model=ApiResponseOut[LexiconPackageExportOut],
    summary="确定性导出知识库分类标签与同义词词包（YAML/CSV）",
)
async def export_kb_lexicon_package(
    request: Request,
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
    fmt: Annotated[str, Query(alias="format", min_length=1, max_length=16, description="导出格式（yaml / csv）")] = "yaml",
    include_inherited: Annotated[bool, Query(description="是否包含只读继承的公共模板库定义")] = False,
    kb_id: Annotated[str | None, Query(min_length=1, max_length=64, description="可选目标知识库标识")] = None,
) -> JSONResponse:
    """导出目标知识库已生效（ENFORCED/APPROVED）分类标签与受控同义词包。"""
    target_kb_id = await ensure_kb_authorized(db, request=request, scope=scope, target_kb_id=kb_id or scope.kb_id)
    result = await export_lexicon_package(
        db,
        tenant_id=scope.tenant_id,
        kb_id=target_kb_id,
        fmt=fmt,
        include_inherited=include_inherited,
    )
    return api_response(data=result)


@router.get(
    "/taxonomy",
    response_model=ApiResponseOut[TaxonomySummaryOut],
    summary="查询知识库有界馆藏标签地图（Taxonomy Summary）",
)
async def read_kb_taxonomy_summary(
    request: Request,
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
    kb_id: Annotated[str | None, Query(min_length=1, max_length=64, description="可选目标知识库标识")] = None,
    top_values_per_dim: Annotated[int, Query(ge=1, le=50, description="每个维度返回的 Top-N 标签值数量上限")] = 10,
    max_dimensions: Annotated[int, Query(ge=1, le=50, description="返回的标签维度数量上限")] = 12,
) -> JSONResponse:
    """返回目标知识库当前生效可见文档的有界分类标签分布与溢出计数。"""
    target_kb_id = await ensure_kb_authorized(db, request=request, scope=scope, target_kb_id=kb_id or scope.kb_id)
    result = await build_kb_taxonomy_summary(
        db,
        tenant_id=scope.tenant_id,
        kb_id=target_kb_id,
        top_values_per_dim=top_values_per_dim,
        max_dimensions=max_dimensions,
    )
    return api_response(data=result)


@router.put(
    "/inheritance",
    response_model=ApiResponseOut[TaxonomyInheritanceOut],
    summary="配置知识库只读继承的同租户公共基础模板库列表",
)
async def update_kb_taxonomy_inheritance(
    request: Request,
    payload: TaxonomyInheritanceIn,
    scope: Annotated[TenantScope, Depends(require_admin_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
    kb_id: Annotated[str | None, Query(min_length=1, max_length=64, description="可选目标知识库标识")] = None,
) -> JSONResponse:
    """配置目标知识库的同租户只读模板库继承链（禁止自继承、环继承与跨租户引用）。"""
    target_kb_id = await ensure_kb_authorized(db, request=request, scope=scope, target_kb_id=kb_id or scope.kb_id)
    await _verify_inherited_kbs_if_scoped(
        db,
        request=request,
        scope=scope,
        inherited_kb_ids=payload.inherited_kb_ids,
    )
    trace_id = get_bound_trace_id() or getattr(request.state, "trace_id", None)
    result = await set_kb_inherited_ids(
        db,
        tenant_id=scope.tenant_id,
        kb_id=target_kb_id,
        inherited_kb_ids=payload.inherited_kb_ids,
        actor=scope.principal_id,
        trace_id=trace_id,
    )
    return api_response(data=result)


@router.get(
    "/candidates",
    response_model=ApiResponseOut[LexiconCandidateListOut],
    summary="查询待审或指定审核状态的候选同义词与标签词条列表",
)
async def read_lexicon_candidates(
    request: Request,
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
    review_status: Annotated[str, Query(min_length=1, max_length=32, description="审核状态过滤（默认 ADVISORY）")] = "ADVISORY",
    kb_id: Annotated[str | None, Query(min_length=1, max_length=64, description="可选目标知识库标识")] = None,
) -> JSONResponse:
    """按租户与知识库隔离范围返回后台自动抽取的候选同义词列表。"""
    target_kb_id = await ensure_kb_authorized(db, request=request, scope=scope, target_kb_id=kb_id or scope.kb_id)
    result = await list_lexicon_candidates(
        db,
        tenant_id=scope.tenant_id,
        kb_id=target_kb_id,
        review_status=review_status,
    )
    return api_response(data=result)


@router.post(
    "/candidates/{concept_uid}/review",
    response_model=ApiResponseOut[LexiconCandidateReviewOut],
    summary="人工审核候选同义词（APPROVE 转正 ENFORCED 或 REJECT 写入负例指纹）",
)
async def review_kb_lexicon_candidate(
    request: Request,
    concept_uid: Annotated[str, Path(min_length=1, max_length=64, description="候选概念全局唯一标识")],
    payload: LexiconCandidateReviewIn,
    scope: Annotated[TenantScope, Depends(require_admin_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
    kb_id: Annotated[str | None, Query(min_length=1, max_length=64, description="可选目标知识库标识")] = None,
) -> JSONResponse:
    """对候选同义词执行人工审核：转正立即生效于查询期稀疏路与释义下发，驳回写入负例指纹防复发。"""
    target_kb_id = await ensure_kb_authorized(db, request=request, scope=scope, target_kb_id=kb_id or scope.kb_id)
    trace_id = get_bound_trace_id() or getattr(request.state, "trace_id", None)
    result = await review_lexicon_candidate(
        db,
        tenant_id=scope.tenant_id,
        kb_id=target_kb_id,
        concept_uid=concept_uid,
        action=payload.action,
        canonical_name=payload.canonical_name,
        aliases=payload.aliases,
        description=payload.description,
        actor=scope.principal_id,
        trace_id=trace_id,
    )
    return api_response(data=result)
