# -*- coding: utf-8 -*-
# @Time    : 2026-12-25 03:24:00
# @Author  : yangyuexiong
# @File    : ontology.py
"""领域本体受控概念、资产实体、双时态断言治理、适用性评估与影响分析 REST API 路由。"""

from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, Depends, Path, Query, Request
from fastapi.responses import JSONResponse
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import (
    TenantScope,
    get_db_session,
    get_tenant_scope,
    require_admin_scope,
    require_write_scope,
)
from app.core.custom_exception import CustomException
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
    AuditDisputeIn,
    AuditPatchPreviewIn,
    AuditPatchPublishIn,
    ConceptCreateIn,
    ConceptExpandModeLiteral,
    ConceptListOut,
    ConceptOut,
    ConceptUpdateIn,
    DocumentImpactOut,
    EntityCreateIn,
    EntityListOut,
    EntityOut,
    ExecutableRuleCreateIn,
    GoldenCaseCreateIn,
    OntologyBootstrapIn,
    OntologyExtractIn,
    OntologyExtractOut,
    OntologyLinkUpsertIn,
    OntologyModuleUpsertIn,
    OntologyProcessUpsertIn,
    OntologyVerifyIn,
)
from app.services.vocabulary import (
    analyze_document_ontology_impact,
    bootstrap_document_ontology_advisory,
    create_assertion,
    create_concept,
    create_entity,
    create_executable_rule,
    create_golden_case,
    dispute_ontology_audit,
    evaluate_applicability,
    extract_candidate_assertions_from_kb,
    list_assertions,
    list_concepts,
    list_entities,
    list_executable_rules,
    list_golden_cases,
    list_ontology_audits,
    list_ontology_links,
    list_ontology_modules,
    list_ontology_processes,
    propose_and_test_ontology_patch,
    publish_ontology_patch,
    review_assertion,
    rollback_ontology_snapshot,
    update_concept,
    upsert_ontology_link,
    upsert_ontology_module,
    upsert_ontology_process,
    verify_process,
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
    scope: Annotated[TenantScope, Depends(require_write_scope)],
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
    scope: Annotated[TenantScope, Depends(require_write_scope)],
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
    scope: Annotated[TenantScope, Depends(require_write_scope)],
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
    scope: Annotated[TenantScope, Depends(require_write_scope)],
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
    scope: Annotated[TenantScope, Depends(require_admin_scope)],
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
    request: Request,
    payload: OntologyExtractIn,
    scope: Annotated[TenantScope, Depends(require_write_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """扫描当前知识库生效文档切块中的规范性条款并批量入队待审核本体断言。"""
    result = await extract_candidate_assertions_from_kb(
        db,
        scope.tenant_id,
        scope.kb_id,
        max_rules=payload.max_rules,
        storage_client=getattr(request.app.state, "rustfs_client", None),
        settings=getattr(request.app.state, "settings", None),
    )
    return api_response(data=result)


@router.post("/modules", summary="创建或更新可执行本体业务模块及只读继承配置")
async def post_ontology_module(
    payload: OntologyModuleUpsertIn,
    scope: Annotated[TenantScope, Depends(require_write_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """在当前知识库作用域内登记或更新本体业务模块及公共基础库只读继承清单。"""
    result = await upsert_ontology_module(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        module_code=payload.module_code,
        name=payload.name,
        description=payload.description,
        inherited_kb_ids=payload.inherited_kb_ids,
        review_status=payload.review_status,
    )
    return api_response(http_code=201, code=201, data=result)


@router.get("/modules", summary="查询当前知识库可执行本体业务模块列表")
async def get_ontology_modules(
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """列出当前知识库下全部可执行本体业务模块。"""
    result = await list_ontology_modules(db, tenant_id=scope.tenant_id, kb_id=scope.kb_id)
    return api_response(data=result)


@router.post("/links", summary="登记强类型业务关联边与合法跨表连接键")
async def post_ontology_link(
    payload: OntologyLinkUpsertIn,
    scope: Annotated[TenantScope, Depends(require_write_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """登记强类型业务关联边及允许的跨表连接键（用于 kb_query_table 口径与连接校验）。"""
    result = await upsert_ontology_link(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        module_code=payload.module_code,
        source_type=payload.source_type,
        relation=payload.relation,
        target_type=payload.target_type,
        cardinality=payload.cardinality,
        join_keys=payload.join_keys,
        source_doc_uid=payload.source_doc_uid,
        review_status=payload.review_status,
    )
    return api_response(http_code=201, code=201, data=result)


@router.get("/links", summary="查询授权可见本体强类型关联边")
async def get_ontology_links(
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """按授权库交集列出本体强类型关联边与连接键。"""
    result = await list_ontology_links(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        authorized_kb_ids=scope.authorized_kb_ids,
    )
    return api_response(data=result)


@router.post("/processes", summary="创建或更新可执行业务流程定义")
async def post_ontology_process(
    payload: OntologyProcessUpsertIn,
    scope: Annotated[TenantScope, Depends(require_write_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """创建或更新支持多部门并行会签与跨文档子流程挂接的可执行业务流程（仅管理员/运维可确认发布 ENFORCED）。"""
    if (payload.admin_confirmed or payload.review_status == "ENFORCED") and not scope.is_admin:
        raise CustomException(
            status_code=403,
            detail="仅管理员或运维角色（admin/operator）可确认或发布 ENFORCED 可执行流程",
            custom_code=40302,
        )
    result = await upsert_ontology_process(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        module_code=payload.module_code,
        process_code=payload.process_code,
        name=payload.name,
        stages=payload.stages,
        transitions=payload.transitions,
        actor_roles=payload.actor_roles,
        required_slots=payload.required_slots,
        sub_process_refs=payload.sub_process_refs,
        source_doc_uid=payload.source_doc_uid,
        source_doc_version=payload.source_doc_version,
        source_clause_fingerprint=payload.source_clause_fingerprint,
        evidence_refs=payload.evidence_refs,
        review_status=payload.review_status,
        admin_confirmed=bool(payload.admin_confirmed and scope.is_admin),
    )
    return api_response(http_code=201, code=201, data=result)


@router.get("/processes", summary="查询授权可见的可执行业务流程列表")
async def get_ontology_processes(
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
    review_status: Annotated[str | None, Query(max_length=32)] = None,
) -> JSONResponse:
    """按授权库交集列出当前可见的可执行业务流程定义。"""
    result = await list_ontology_processes(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        authorized_kb_ids=scope.authorized_kb_ids,
        review_status=review_status,
    )
    return api_response(data=result)


@router.post("/rules", summary="创建可执行 AST 本体规则")
async def post_executable_rule(
    payload: ExecutableRuleCreateIn,
    scope: Annotated[TenantScope, Depends(require_write_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """校验安全 AST 白名单并创建可执行本体规则（未审核或非管理员禁止直接 ENFORCED 生效）。"""
    if (payload.admin_confirmed or payload.review_status == "ENFORCED") and not scope.is_admin:
        raise CustomException(
            status_code=403,
            detail="仅管理员或运维角色（admin/operator）可确认或发布 ENFORCED 可执行规则",
            custom_code=40302,
        )
    result = await create_executable_rule(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        module_code=payload.module_code,
        process_code=payload.process_code,
        rule_code=payload.rule_code,
        doc_uid=payload.doc_uid,
        doc_version=payload.doc_version,
        build_uid=payload.build_uid,
        node_id=payload.node_id,
        subject_ref=payload.subject_ref,
        predicate=payload.predicate,
        target_concept_uid=payload.target_concept_uid,
        expression=payload.expression,
        action_scope=payload.action_scope,
        stage_scope=payload.stage_scope,
        required_approval_roles=payload.required_approval_roles,
        all_of=payload.all_of,
        except_if=payload.except_if,
        evidence_refs=payload.evidence_refs,
        precedence=payload.precedence,
        overrides_rule_uid=payload.overrides_rule_uid,
        verdict_on_violation=payload.verdict_on_violation,
        source_clause_fingerprint=payload.source_clause_fingerprint,
        source_clause_text=payload.source_clause_text,
        review_status=payload.review_status,
        admin_confirmed=bool(payload.admin_confirmed and scope.is_admin),
    )
    return api_response(http_code=201, code=201, data=result)


@router.get("/rules", summary="查询授权可见的可执行本体规则列表")
async def get_executable_rules(
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
    process_code: Annotated[str | None, Query(max_length=128)] = None,
    doc_uid: Annotated[str | None, Query(max_length=36)] = None,
    review_status: Annotated[str | None, Query(max_length=32)] = None,
) -> JSONResponse:
    """列出当前知识库及授权只读继承基础库下的可执行本体规则。"""
    result = await list_executable_rules(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        authorized_kb_ids=scope.authorized_kb_ids,
        process_code=process_code,
        doc_uid=doc_uid,
        review_status=review_status,
    )
    return api_response(data=result)


@router.post("/verify", summary="执行纯代码确定性业务流程与本体规则校验（零 LLM）")
async def post_ontology_verify(
    payload: OntologyVerifyIn,
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """毫秒级纯 Python AST 确定性流程与规则校验，返回裁决码、explain 轨迹、引用与 audit_id。"""
    result = await verify_process(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        process_code=payload.process_code,
        current_stage=payload.current_stage,
        proposed_action=payload.proposed_action,
        actor_role=payload.actor_role,
        facts=payload.facts,
        kb_ids=payload.kb_ids,
        authorized_kb_ids=scope.authorized_kb_ids,
    )
    return api_response(data=result)


@router.post("/bootstrap", summary="触发文档 P2 ADVISORY 本体冷启动与质量门禁校验")
async def post_ontology_bootstrap(
    request: Request,
    payload: OntologyBootstrapIn,
    scope: Annotated[TenantScope, Depends(require_write_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """对已发布文档执行结构预筛与 OntologyQualityGate，自动生成 ADVISORY 初版本体。"""
    result = await bootstrap_document_ontology_advisory(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        doc_uid=payload.doc_uid,
        doc_version=payload.doc_version,
        build_uid=payload.build_uid,
        storage_client=getattr(request.app.state, "rustfs_client", None),
        settings=getattr(request.app.state, "settings", None),
    )
    return api_response(data=result)


@router.get("/audits", summary="查询确定性校验审计轨迹列表")
async def get_ontology_audits(
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
    dispute_status: Annotated[str | None, Query(max_length=32)] = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
) -> JSONResponse:
    """列出当前知识库下的确定性校验审计轨迹与待纠偏异议单。"""
    result = await list_ontology_audits(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        dispute_status=dispute_status,
        limit=limit,
    )
    return api_response(data=result)


@router.post("/audits/{audit_id}/dispute", summary="基于 audit_id 上报审计异议单（严禁直接改写线上本体）")
async def post_ontology_audit_dispute(
    audit_id: Annotated[str, Path(min_length=1, max_length=36)],
    payload: AuditDisputeIn,
    scope: Annotated[TenantScope, Depends(require_write_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """记录审计异议单进入控制台待纠偏队列，绝不直接修改线上本体规则。"""
    result = await dispute_ontology_audit(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        audit_uid=audit_id,
        reason=payload.reason,
        expected_verdict=payload.expected_verdict,
        suggested_patch=payload.suggested_patch,
    )
    return api_response(data=result)


@router.post("/audits/{audit_id}/patch/preview", summary="在沙箱中预览补丁并重跑全部 Golden 回归用例")
async def post_ontology_patch_preview(
    audit_id: Annotated[str, Path(min_length=1, max_length=36)],
    payload: AuditPatchPreviewIn,
    scope: Annotated[TenantScope, Depends(require_admin_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """纯代码沙箱试跑补丁与历史 Golden 回归用例，返回回归报告。"""
    result = await propose_and_test_ontology_patch(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        audit_uid=audit_id,
        patch_ops=payload.patch_ops,
        expected_verdict=payload.expected_verdict,
        expected_missing_slots=payload.expected_missing_slots,
    )
    return api_response(data=result)


@router.post("/audits/{audit_id}/patch/publish", summary="Golden 回归 100% 全绿后原子发布 ENFORCED 补丁")
async def post_ontology_patch_publish(
    audit_id: Annotated[str, Path(min_length=1, max_length=36)],
    payload: AuditPatchPublishIn,
    scope: Annotated[TenantScope, Depends(require_admin_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """校验 100% 历史 Golden 回归通过并由管理员确认后，原子发布 ENFORCED 补丁并生成快照（以服务端鉴权主体为准）。"""
    result = await publish_ontology_patch(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        audit_uid=audit_id,
        patch_ops=payload.patch_ops,
        expected_verdict=payload.expected_verdict,
        expected_missing_slots=payload.expected_missing_slots,
        admin_confirmed=bool(payload.admin_confirmed and scope.is_admin),
        actor_id=scope.principal_id,
    )
    return api_response(data=result)


@router.post("/snapshots/{snapshot_id}/rollback", summary="一键回滚本体快照并同步恢复 Golden 回归基线")
async def post_ontology_snapshot_rollback(
    snapshot_id: Annotated[str, Path(min_length=1, max_length=36)],
    scope: Annotated[TenantScope, Depends(require_admin_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """原子回滚至发布前本体快照与对应 Golden 回归基线（需管理员或运维角色）。"""
    result = await rollback_ontology_snapshot(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        snapshot_id=snapshot_id,
    )
    return api_response(data=result)


@router.get("/golden-cases", summary="查询知识库 Golden 回归测试用例列表")
async def get_ontology_golden_cases(
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
    process_code: Annotated[str | None, Query(max_length=128)] = None,
) -> JSONResponse:
    """列出当前知识库下启用的全部 Golden 回归测试用例。"""
    result = await list_golden_cases(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        process_code=process_code,
    )
    return api_response(data=result)


@router.post("/golden-cases", summary="登记 Golden 回归测试用例")
async def post_ontology_golden_case(
    payload: GoldenCaseCreateIn,
    scope: Annotated[TenantScope, Depends(require_write_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """登记新的永久 Golden 回归测试用例用于后续补丁发布防退化门禁。"""
    result = await create_golden_case(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        module_code=payload.module_code,
        process_code=payload.process_code,
        proposed_action=payload.proposed_action,
        current_stage=payload.current_stage,
        actor_role=payload.actor_role,
        input_facts=payload.input_facts,
        expected_verdict=payload.expected_verdict,
        expected_missing_slots=payload.expected_missing_slots,
        expected_rule_uids=payload.expected_rule_uids,
    )
    return api_response(http_code=201, code=201, data=result)
