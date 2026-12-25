# -*- coding: utf-8 -*-
# @Time    : 2026-12-25 03:24:00
# @Author  : yangyuexiong
# @File    : ontology.py
"""领域本体受控概念、资产实体、双时态断言治理、适用性评估与影响分析 REST API 路由。"""

from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, Depends, Path, Query
from fastapi.responses import JSONResponse
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import TenantScope, get_db_session, get_tenant_scope
from app.core.response import api_response
from app.schemas.common import ApiResponseOut
from app.schemas.ontology import (
    ApplicabilityEvaluateIn,
    ApplicabilityEvaluateOut,
    AssertionCreateIn,
    AssertionListOut,
    AssertionOut,
    AssertionReviewIn,
    AssertionReviewOut,
    ConceptCreateIn,
    ConceptExpandModeLiteral,
    ConceptListOut,
    ConceptOut,
    ConceptUpdateIn,
    DocumentImpactOut,
    EntityCreateIn,
    EntityListOut,
    EntityOut,
    OntologyExtractIn,
    OntologyExtractOut,
)
from app.services.ontology_service import (
    analyze_document_ontology_impact,
    create_assertion,
    create_concept,
    create_entity,
    evaluate_applicability,
    extract_candidate_assertions_from_kb,
    list_assertions,
    list_concepts,
    list_entities,
    review_assertion,
    update_concept,
)

router = APIRouter(
    prefix="/ontology",
    tags=["本体与治理"],
    dependencies=[Depends(get_tenant_scope)],
)


@router.post(
    "/concepts",
    response_model=ApiResponseOut[ConceptOut],
    summary="创建受控本体概念并校验层级无环约束",
)
async def create_ontology_concept(
    payload: ConceptCreateIn,
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """在当前租户与知识库内创建受控本体概念并校验父概念归属与 DAG 无环性。"""
    result = await create_concept(
        db,
        scope.tenant_id,
        scope.kb_id,
        concept_code=payload.concept_code,
        canonical_label=payload.canonical_label,
        parent_concept_uid=payload.parent_concept_uid,
        relation_kind=payload.relation_kind,
        attributes_schema_json=payload.attributes_schema_json,
        review_status=payload.review_status,
        concept_uid=payload.concept_uid,
    )
    return api_response(http_code=201, code=201, data=result)


@router.patch(
    "/concepts/{concept_uid}",
    response_model=ApiResponseOut[ConceptOut],
    summary="更新受控本体概念层级或属性约束",
)
async def update_ontology_concept(
    concept_uid: Annotated[str, Path(min_length=1, max_length=36, description="待更新受控概念唯一标识")],
    payload: ConceptUpdateIn,
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """更新受控本体概念并在调整父概念时强制执行无环校验。"""
    result = await update_concept(
        db,
        scope.tenant_id,
        scope.kb_id,
        concept_uid,
        canonical_label=payload.canonical_label,
        parent_concept_uid=payload.parent_concept_uid,
        clear_parent=payload.clear_parent,
        relation_kind=payload.relation_kind,
        attributes_schema_json=payload.attributes_schema_json,
        review_status=payload.review_status,
    )
    return api_response(data=result)


@router.get(
    "/concepts",
    response_model=ApiResponseOut[ConceptListOut],
    summary="查询受控本体概念列表及层级闭包",
)
async def get_ontology_concepts(
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
    parent_concept_uid: Annotated[str | None, Query(max_length=36, description="可选父概念标识过滤")] = None,
    concept_uid: Annotated[str | None, Query(max_length=36, description="可选种子概念标识过滤")] = None,
    expand: Annotated[ConceptExpandModeLiteral, Query(description="层级扩展模式（none/ancestors/descendants/both）")] = "none",
    review_status: Annotated[str | None, Query(max_length=32, description="可选审核状态过滤")] = None,
) -> JSONResponse:
    """查询当前知识库受控概念列表，支持按父概念或种子概念展开祖先与后代闭包。"""
    result = await list_concepts(
        db,
        scope.tenant_id,
        scope.kb_id,
        parent_concept_uid=parent_concept_uid,
        concept_uid=concept_uid,
        expand=expand,
        review_status=review_status,
    )
    return api_response(data=result)


@router.post(
    "/entities",
    response_model=ApiResponseOut[EntityOut],
    summary="创建受控概念下的资产实体与别称",
)
async def create_ontology_entity(
    payload: EntityCreateIn,
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """在当前租户与知识库内创建资产实体并持久化规范化别称列表。"""
    result = await create_entity(
        db,
        scope.tenant_id,
        scope.kb_id,
        concept_uid=payload.concept_uid,
        external_asset_code=payload.external_asset_code,
        entity_name=payload.entity_name,
        namespace=payload.namespace,
        site_code=payload.site_code,
        aliases=payload.aliases,
        attributes_json=payload.attributes_json,
    )
    return api_response(http_code=201, code=201, data=result)


@router.get(
    "/entities",
    response_model=ApiResponseOut[EntityListOut],
    summary="查询资产实体及别称列表",
)
async def get_ontology_entities(
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
    concept_uid: Annotated[str | None, Query(max_length=36, description="可选按所属概念过滤")] = None,
    include_descendants: Annotated[bool, Query(description="是否包含所属概念的全部后代概念实体")] = False,
    namespace: Annotated[str | None, Query(max_length=128, description="可选按命名空间过滤")] = None,
    site_code: Annotated[str | None, Query(max_length=64, description="可选按站点编码过滤")] = None,
    keyword: Annotated[str | None, Query(max_length=128, description="可选按实体名称、资产编码或别称模糊匹配")] = None,
) -> JSONResponse:
    """列出当前知识库下的受控资产实体及别称。"""
    result = await list_entities(
        db,
        scope.tenant_id,
        scope.kb_id,
        concept_uid=concept_uid,
        include_descendants=include_descendants,
        namespace=namespace,
        site_code=site_code,
        keyword=keyword,
    )
    return api_response(data=result)


@router.post(
    "/assertions",
    response_model=ApiResponseOut[AssertionOut],
    summary="创建双时态条件适用性断言",
)
async def create_ontology_assertion(
    payload: AssertionCreateIn,
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """校验实体、概念、来源文档与属性约束后创建双时态条件适用性断言。"""
    result = await create_assertion(
        db,
        scope.tenant_id,
        scope.kb_id,
        predicate=payload.predicate,
        subject_ref=payload.subject_ref,
        subject_entity_uid=payload.subject_entity_uid,
        target_concept_uid=payload.target_concept_uid,
        doc_uid=payload.doc_uid,
        source_doc_uid=payload.source_doc_uid,
        doc_version=payload.doc_version,
        build_uid=payload.build_uid,
        node_id=payload.node_id,
        all_of=payload.all_of,
        any_of=payload.any_of,
        except_if=payload.except_if,
        conclusion=payload.conclusion,
        value_json=payload.value_json,
        evidence_refs=payload.evidence_refs,
        review_status=payload.review_status,
        valid_from=payload.valid_from,
        valid_to=payload.valid_to,
        system_from=payload.system_from,
    )
    return api_response(http_code=201, code=201, data=result)


@router.get(
    "/assertions",
    response_model=ApiResponseOut[AssertionListOut],
    summary="查询双时态断言（支持 valid_at 与 system_at 时间点回放）",
)
async def get_ontology_assertions(
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
    status: Annotated[str | None, Query(max_length=32, description="可选审核状态过滤")] = None,
    subject_ref: Annotated[str | None, Query(max_length=256, description="可选主语引用过滤")] = None,
    subject_entity_uid: Annotated[str | None, Query(max_length=36, description="可选主语实体标识过滤")] = None,
    predicate: Annotated[str | None, Query(max_length=64, description="可选谓词过滤")] = None,
    target_concept_uid: Annotated[str | None, Query(max_length=36, description="可选目标概念过滤")] = None,
    doc_uid: Annotated[str | None, Query(max_length=36, description="可选来源文档标识过滤")] = None,
    source_doc_uid: Annotated[str | None, Query(max_length=36, description="来源文档标识兼容别名")] = None,
    valid_at: Annotated[datetime | None, Query(description="可选业务有效时间点（ISO-8601）")] = None,
    system_at: Annotated[datetime | None, Query(description="可选系统记录时间点（ISO-8601）")] = None,
) -> JSONResponse:
    """按多租户隔离、筛选条件与可选双时态时间点查询断言记录。"""
    result = await list_assertions(
        db,
        scope.tenant_id,
        scope.kb_id,
        status=status,
        subject_ref=subject_ref,
        subject_entity_uid=subject_entity_uid,
        predicate=predicate,
        target_concept_uid=target_concept_uid,
        doc_uid=doc_uid,
        source_doc_uid=source_doc_uid,
        valid_at=valid_at,
        system_at=system_at,
    )
    return api_response(data=result)


@router.post(
    "/assertions/{assertion_uid}/review",
    response_model=ApiResponseOut[AssertionReviewOut],
    summary="审核候选断言并执行原子双时态替代闭合",
)
async def review_ontology_assertion(
    assertion_uid: Annotated[str, Path(min_length=1, max_length=36, description="待审核断言唯一标识")],
    payload: AssertionReviewIn,
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """将 CANDIDATE 断言流转为 APPROVED 或 REJECTED，批准时原子闭合旧版 APPROVED 断言。"""
    result = await review_assertion(
        db,
        scope.tenant_id,
        scope.kb_id,
        assertion_uid,
        action=payload.action,
        valid_from=payload.valid_from,
        valid_to=payload.valid_to,
        reviewed_at=payload.reviewed_at,
    )
    return api_response(data=result)


@router.post(
    "/applicability/evaluate",
    response_model=ApiResponseOut[ApplicabilityEvaluateOut],
    summary="执行开放世界多条款隔离适用性评估",
)
async def evaluate_ontology_applicability(
    payload: ApplicabilityEvaluateIn,
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """针对给定事实槽位评估显式规则或知识库生效 APPROVED 断言的适用性、缺失条件与冲突。"""
    explicit_rules = [rule.model_dump() for rule in payload.rules] if payload.rules is not None else None
    result = await evaluate_applicability(
        db,
        scope.tenant_id,
        scope.kb_id,
        facts=payload.facts,
        rules=explicit_rules,
        doc_uid=payload.doc_uid,
        target_concept_uid=payload.target_concept_uid,
        valid_at=payload.valid_at,
        system_at=payload.system_at,
    )
    return api_response(data=result)


@router.get(
    "/impact/{doc_uid}",
    response_model=ApiResponseOut[DocumentImpactOut],
    summary="分析文档的本体概念闭包、实体、断言与下游受影响文档",
)
async def get_document_ontology_impact(
    doc_uid: Annotated[str, Path(min_length=1, max_length=36, description="目标文档唯一标识")],
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """基于文档关联的本体概念闭包、实体与显式跨文档引用边返回完整影响分析报告。"""
    result = await analyze_document_ontology_impact(
        db,
        scope.tenant_id,
        scope.kb_id,
        doc_uid,
    )
    return api_response(data=result)


@router.post(
    "/extract",
    response_model=ApiResponseOut[OntologyExtractOut],
    summary="从知识库生效文档自动抽取候选本体概念与待审核规则断言",
)
async def extract_ontology_rules(
    payload: OntologyExtractIn,
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """扫描当前知识库生效文档切块中的规范性条款并批量入队待审核本体断言。"""
    result = await extract_candidate_assertions_from_kb(
        db,
        scope.tenant_id,
        scope.kb_id,
        max_rules=payload.max_rules,
    )
    return api_response(data=result)
