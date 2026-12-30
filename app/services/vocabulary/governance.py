# -*- coding: utf-8 -*-
# @Time    : 2026-12-27 02:35:00
# @Author  : yangyuexiong
# @File    : governance.py
"""vocabulary 域可执行本体治理、确定性流程校验、P2 冷启动、审计纠偏与 Golden 回归门禁发布服务。"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Mapping, Sequence
from typing import Any

from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import BaseConfig, get_config
from app.core.custom_exception import CustomException
from app.core.enums import (
    ConceptRelationType,
    DocumentLifecycleStatus,
    OntologyReviewStatus,
    OntologyVerifyVerdict,
)
from app.documents.precheck import spec_diff_veto
from app.integrations.storage import RustFSClient
from app.models.access import KbAuditLog
from app.models.base import shanghai_now
from app.models.document import KbActivePointer, KbDocument
from app.models.ontology import (
    KbConcept,
    KbOntologyAudit,
    KbOntologyGoldenCase,
    KbOntologyLink,
    KbOntologyModule,
    KbOntologyProcess,
    KbOntologyRule,
)
from app.models.taxonomy import KbTableMeta
from app.ontology.ast_evaluator import validate_ast_expression
from app.ontology.process_engine import (
    ExecutableRuleSpec,
    ProcessSpec,
    evaluate_process_verification,
)
from app.ontology.quality_gate import (
    OntologyQualityGate,
    compute_clause_fingerprint,
    compute_negative_fingerprint,
    should_extract_ontology_from_content,
)
from app.services.access.service import record_audit_log
from app.services.publication.chunk_loader import load_build_chunks
from app.utils.uuid_tools import generate_uuid7

_ACTIVE_ONTOLOGY_STATUSES = (
    OntologyReviewStatus.ENFORCED.value,
    OntologyReviewStatus.APPROVED.value,
    OntologyReviewStatus.ADVISORY.value,
)

_INLINE_TERM_PATTERN = re.compile(
    r"(?P<label>[\u4e00-\u9fff]{2,16})\s*[（(]\s*(?:简称|又称|即|英文|缩写)?[:：]?\s*(?P<alias>[A-Za-z0-9/_-]{2,20}|[\u4e00-\u9fff]{2,12})\s*[）)]",
)
_CLAUSE_RULE_PATTERN = re.compile(r"(?:应当|必须|不得|严禁|须经|审批|复核)")


def _check_kb_authorized(kb_id: str, authorized_kb_ids: frozenset[str] | None) -> bool:
    """检查目标知识库是否落在调用方授权范围内。"""
    if authorized_kb_ids is None or "*" in authorized_kb_ids:
        return True
    return kb_id in authorized_kb_ids


async def resolve_visible_ontology_kb_ids(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    authorized_kb_ids: frozenset[str] | None = None,
) -> tuple[str, list[str]]:
    """解析当前主库及经授权裁剪后的只读继承公共基础库列表（严格零越权泄露）。"""
    if not _check_kb_authorized(kb_id, authorized_kb_ids):
        raise CustomException(
            status_code=403,
            detail=f"当前凭证无权访问知识库本体: kb_id={kb_id}",
            custom_code=40301,
        )

    modules = list(
        (
            await db.execute(
                select(KbOntologyModule).where(
                    KbOntologyModule.tenant_id == tenant_id,
                    KbOntologyModule.kb_id == kb_id,
                    or_(KbOntologyModule.is_deleted.is_(None), KbOntologyModule.is_deleted == 0),
                ),
            )
        )
        .scalars()
        .all(),
    )
    inherited: list[str] = []
    for mod in modules:
        for base_kb in mod.inherited_kb_ids_json or []:
            cleaned = str(base_kb).strip()
            if not cleaned or cleaned == kb_id or cleaned in inherited:
                continue
            if _check_kb_authorized(cleaned, authorized_kb_ids):
                inherited.append(cleaned)
    return (kb_id, inherited)


def _serialize_module(row: KbOntologyModule) -> dict[str, Any]:
    """序列化本体业务模块记录。"""
    return {
        "module_uid": row.module_uid,
        "tenant_id": row.tenant_id,
        "kb_id": row.kb_id,
        "module_code": row.module_code,
        "name": row.name,
        "description": row.description,
        "inherited_kb_ids": list(row.inherited_kb_ids_json or []),
        "yaml_digest": row.yaml_digest,
        "review_status": row.review_status,
        "revision": int(row.revision or 1),
    }


def _serialize_link(row: KbOntologyLink) -> dict[str, Any]:
    """序列化本体强类型关联边记录。"""
    return {
        "link_uid": row.link_uid,
        "tenant_id": row.tenant_id,
        "kb_id": row.kb_id,
        "module_code": row.module_code,
        "source_type": row.source_type,
        "relation": row.relation,
        "target_type": row.target_type,
        "cardinality": row.cardinality,
        "join_keys": list(row.join_keys_json or []),
        "source_doc_uid": row.source_doc_uid,
        "review_status": row.review_status,
    }


def _serialize_process(row: KbOntologyProcess) -> dict[str, Any]:
    """序列化可执行本体业务流程记录。"""
    return {
        "process_uid": row.process_uid,
        "tenant_id": row.tenant_id,
        "kb_id": row.kb_id,
        "module_code": row.module_code,
        "process_code": row.process_code,
        "name": row.name,
        "stages": list(row.stages_json or []),
        "transitions": list(row.transitions_json or []),
        "actor_roles": list(row.actor_roles_json or []),
        "required_slots": list(row.required_slots_json or []),
        "sub_process_refs": list(row.sub_process_refs_json or []),
        "source_doc_uid": row.source_doc_uid,
        "source_doc_version": row.source_doc_version,
        "source_clause_fingerprint": row.source_clause_fingerprint,
        "evidence_refs": list(row.evidence_refs_json or []),
        "review_status": row.review_status,
        "revision": int(row.revision or 1),
    }


def _serialize_executable_rule(row: KbOntologyRule) -> dict[str, Any]:
    """序列化可执行本体规则记录。"""
    ast_payload = dict(row.expression_ast_json) if isinstance(row.expression_ast_json, dict) else {}
    return {
        "rule_uid": row.rule_uid,
        "tenant_id": row.tenant_id,
        "kb_id": row.kb_id,
        "module_code": row.module_code,
        "process_code": row.process_code,
        "rule_code": row.rule_code,
        "doc_uid": row.doc_uid,
        "doc_version": int(row.doc_version or 1),
        "build_uid": row.build_uid,
        "node_id": row.node_id,
        "subject_ref": row.subject_ref,
        "predicate": row.predicate,
        "target_concept_uid": row.target_concept_uid,
        "expression": ast_payload.get("expr"),
        "expression_ast_json": ast_payload,
        "all_of": list(row.all_of_json or []),
        "except_if": list(row.except_if_json or []),
        "evidence_refs": list(row.evidence_refs_json or []),
        "precedence": int(row.precedence or 0),
        "overrides_rule_uid": row.overrides_rule_uid,
        "verdict_on_violation": row.verdict_on_violation,
        "source_clause_fingerprint": row.source_clause_fingerprint,
        "review_status": row.review_status,
    }


def _serialize_audit(row: KbOntologyAudit) -> dict[str, Any]:
    """序列化确定性校验审计记录。"""
    return {
        "audit_id": row.audit_uid,
        "audit_uid": row.audit_uid,
        "tenant_id": row.tenant_id,
        "kb_id": row.kb_id,
        "process_code": row.process_code,
        "proposed_action": row.proposed_action,
        "actor_role": row.actor_role,
        "facts": dict(row.facts_json or {}),
        "verdict": row.verdict,
        "explain": list(row.explain_json or []),
        "advisory_warnings": list(row.advisory_warnings_json or []),
        "dispute_status": row.dispute_status,
        "dispute_reason": row.dispute_reason,
        "trace_id": row.trace_id,
    }


def _serialize_golden_case(row: KbOntologyGoldenCase) -> dict[str, Any]:
    """序列化 Golden 回归测试用例记录。"""
    return {
        "case_uid": row.case_uid,
        "tenant_id": row.tenant_id,
        "kb_id": row.kb_id,
        "module_code": row.module_code,
        "process_code": row.process_code,
        "source_audit_uid": row.source_audit_uid,
        "input_facts": dict(row.input_facts_json or {}),
        "expected_verdict": row.expected_verdict,
        "expected_missing_slots": list(row.expected_missing_slots_json or []),
        "expected_rule_uids": list(row.expected_rule_uids_json or []),
        "enabled": bool(row.enabled),
    }


# ---------------------------------------------------------------------------
# 1. 模块、关联边、流程与可执行规则 CRUD（严格按 (tenant_id, kb_id) 写隔离）
# ---------------------------------------------------------------------------


async def upsert_ontology_module(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    module_code: str,
    name: str,
    description: str | None = None,
    inherited_kb_ids: Sequence[str] = (),
    review_status: str = OntologyReviewStatus.ADVISORY.value,
    auto_commit: bool = True,
) -> dict[str, Any]:
    """在当前 `(tenant_id, kb_id)` 创建或更新本体业务模块及只读继承声明。"""
    cleaned_code = module_code.strip()
    cleaned_inherited = list(dict.fromkeys(str(k).strip() for k in inherited_kb_ids if str(k).strip() and str(k).strip() != kb_id))

    existing: KbOntologyModule | None = (
        await db.execute(
            select(KbOntologyModule).where(
                KbOntologyModule.tenant_id == tenant_id,
                KbOntologyModule.kb_id == kb_id,
                KbOntologyModule.module_code == cleaned_code,
            ),
        )
    ).scalar_one_or_none()
    if existing is not None:
        existing.name = name.strip() or existing.name
        existing.description = description
        existing.inherited_kb_ids_json = cleaned_inherited
        existing.review_status = review_status
        existing.revision = int(existing.revision or 1) + 1
        existing.is_deleted = 0
        existing.touch()
        row = existing
    else:
        row = KbOntologyModule(
            module_uid=generate_uuid7(),
            tenant_id=tenant_id,
            kb_id=kb_id,
            module_code=cleaned_code,
            name=name.strip(),
            description=description,
            inherited_kb_ids_json=cleaned_inherited,
            review_status=review_status,
            revision=1,
            is_deleted=0,
            status=1,
        )
        db.add(row)
    await db.flush()
    if auto_commit:
        await db.commit()
        await db.refresh(row)
    return _serialize_module(row)


async def list_ontology_modules(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
) -> dict[str, Any]:
    """列出当前知识库下的全部本体业务模块。"""
    rows = list(
        (
            await db.execute(
                select(KbOntologyModule)
                .where(
                    KbOntologyModule.tenant_id == tenant_id,
                    KbOntologyModule.kb_id == kb_id,
                    or_(KbOntologyModule.is_deleted.is_(None), KbOntologyModule.is_deleted == 0),
                )
                .order_by(KbOntologyModule.id.asc()),
            )
        )
        .scalars()
        .all(),
    )
    items = [_serialize_module(row) for row in rows]
    return {"total": len(items), "items": items}


async def upsert_ontology_link(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    source_type: str,
    relation: str,
    target_type: str,
    module_code: str = "default",
    cardinality: str = "many_to_one",
    join_keys: Sequence[str] = (),
    source_doc_uid: str | None = None,
    review_status: str = OntologyReviewStatus.ADVISORY.value,
    auto_commit: bool = True,
) -> dict[str, Any]:
    """在当前知识库登记强类型业务关联边与合法跨表连接键。"""
    cleaned_keys = list(dict.fromkeys(str(k).strip() for k in join_keys if str(k).strip()))
    existing = (
        await db.execute(
            select(KbOntologyLink).where(
                KbOntologyLink.tenant_id == tenant_id,
                KbOntologyLink.kb_id == kb_id,
                KbOntologyLink.module_code == module_code.strip(),
                KbOntologyLink.source_type == source_type.strip(),
                KbOntologyLink.relation == relation.strip(),
                KbOntologyLink.target_type == target_type.strip(),
                or_(KbOntologyLink.is_deleted.is_(None), KbOntologyLink.is_deleted == 0),
            ),
        )
    ).scalar_one_or_none()
    if existing is not None:
        existing.cardinality = cardinality
        existing.join_keys_json = cleaned_keys
        existing.source_doc_uid = source_doc_uid
        existing.review_status = review_status
        existing.touch()
        row = existing
    else:
        row = KbOntologyLink(
            link_uid=generate_uuid7(),
            tenant_id=tenant_id,
            kb_id=kb_id,
            module_code=module_code.strip(),
            source_type=source_type.strip(),
            relation=relation.strip(),
            target_type=target_type.strip(),
            cardinality=cardinality,
            join_keys_json=cleaned_keys,
            source_doc_uid=source_doc_uid,
            review_status=review_status,
            is_deleted=0,
            status=1,
        )
        db.add(row)
    await db.flush()
    if auto_commit:
        await db.commit()
        await db.refresh(row)
    return _serialize_link(row)


async def list_ontology_links(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    authorized_kb_ids: frozenset[str] | None = None,
) -> dict[str, Any]:
    """列出当前知识库及授权只读继承基础库下的本体关联边。"""
    primary_kb, inherited_kbs = await resolve_visible_ontology_kb_ids(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        authorized_kb_ids=authorized_kb_ids,
    )
    visible_kbs = [primary_kb, *inherited_kbs]
    rows = list(
        (
            await db.execute(
                select(KbOntologyLink)
                .where(
                    KbOntologyLink.tenant_id == tenant_id,
                    KbOntologyLink.kb_id.in_(visible_kbs),
                    or_(KbOntologyLink.is_deleted.is_(None), KbOntologyLink.is_deleted == 0),
                )
                .order_by(KbOntologyLink.id.asc()),
            )
        )
        .scalars()
        .all(),
    )
    items = [_serialize_link(row) for row in rows]
    return {"total": len(items), "items": items}


async def upsert_ontology_process(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    process_code: str,
    name: str,
    module_code: str = "default",
    stages: Sequence[dict[str, Any]] = (),
    transitions: Sequence[dict[str, Any]] = (),
    actor_roles: Sequence[str] = (),
    required_slots: Sequence[str] = (),
    sub_process_refs: Sequence[str] = (),
    source_doc_uid: str | None = None,
    source_doc_version: int | None = None,
    source_clause_fingerprint: str | None = None,
    evidence_refs: Sequence[str] = (),
    review_status: str = OntologyReviewStatus.ADVISORY.value,
    admin_confirmed: bool = False,
    auto_commit: bool = True,
) -> dict[str, Any]:
    """在当前 `(tenant_id, kb_id)` 创建或更新可执行业务流程定义（禁止未审核直写 ENFORCED）。"""
    effective_status = review_status
    if effective_status == OntologyReviewStatus.ENFORCED.value and not admin_confirmed:
        raise CustomException(
            status_code=403,
            detail="未审核流程禁止直接以 ENFORCED 生效，须先以 ADVISORY/CANDIDATE 登记并经管理员确认发布",
            custom_code=40341,
        )

    cleaned_code = process_code.strip()
    existing: KbOntologyProcess | None = (
        await db.execute(
            select(KbOntologyProcess).where(
                KbOntologyProcess.tenant_id == tenant_id,
                KbOntologyProcess.kb_id == kb_id,
                KbOntologyProcess.process_code == cleaned_code,
            ),
        )
    ).scalar_one_or_none()

    if existing is not None:
        existing.name = name.strip()
        existing.module_code = module_code.strip()
        existing.stages_json = [dict(s) for s in stages]
        existing.transitions_json = [dict(t) for t in transitions]
        existing.actor_roles_json = [str(r).strip() for r in actor_roles if str(r).strip()]
        existing.required_slots_json = [str(s).strip() for s in required_slots if str(s).strip()]
        existing.sub_process_refs_json = [str(r).strip() for r in sub_process_refs if str(r).strip()]
        existing.source_doc_uid = source_doc_uid
        existing.source_doc_version = source_doc_version
        existing.source_clause_fingerprint = source_clause_fingerprint
        existing.evidence_refs_json = [str(e).strip() for e in evidence_refs if str(e).strip()]
        existing.review_status = effective_status
        existing.revision = int(existing.revision or 1) + 1
        existing.is_deleted = 0
        existing.touch()
        row = existing
    else:
        row = KbOntologyProcess(
            process_uid=generate_uuid7(),
            tenant_id=tenant_id,
            kb_id=kb_id,
            module_code=module_code.strip(),
            process_code=cleaned_code,
            name=name.strip(),
            stages_json=[dict(s) for s in stages],
            transitions_json=[dict(t) for t in transitions],
            actor_roles_json=[str(r).strip() for r in actor_roles if str(r).strip()],
            required_slots_json=[str(s).strip() for s in required_slots if str(s).strip()],
            sub_process_refs_json=[str(r).strip() for r in sub_process_refs if str(r).strip()],
            source_doc_uid=source_doc_uid,
            source_doc_version=source_doc_version,
            source_clause_fingerprint=source_clause_fingerprint,
            evidence_refs_json=[str(e).strip() for e in evidence_refs if str(e).strip()],
            review_status=effective_status,
            revision=1,
            is_deleted=0,
            status=1,
        )
        db.add(row)
    await db.flush()
    if auto_commit:
        await db.commit()
        await db.refresh(row)
    return _serialize_process(row)


async def list_ontology_processes(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    authorized_kb_ids: frozenset[str] | None = None,
    review_status: str | None = None,
) -> dict[str, Any]:
    """列出当前知识库及授权只读继承基础库下的可执行业务流程。"""
    primary_kb, inherited_kbs = await resolve_visible_ontology_kb_ids(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        authorized_kb_ids=authorized_kb_ids,
    )
    visible_kbs = [primary_kb, *inherited_kbs]
    stmt = select(KbOntologyProcess).where(
        KbOntologyProcess.tenant_id == tenant_id,
        KbOntologyProcess.kb_id.in_(visible_kbs),
        or_(KbOntologyProcess.is_deleted.is_(None), KbOntologyProcess.is_deleted == 0),
    )
    if review_status:
        stmt = stmt.where(KbOntologyProcess.review_status == review_status)
    rows = list((await db.execute(stmt.order_by(KbOntologyProcess.id.asc()))).scalars().all())
    items = [_serialize_process(row) for row in rows]
    return {"total": len(items), "items": items}


async def create_executable_rule(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    subject_ref: str,
    target_concept_uid: str,
    process_code: str | None = None,
    rule_code: str | None = None,
    module_code: str = "default",
    doc_version: int = 1,
    build_uid: str = "manual",
    node_id: str | None = None,
    predicate: str = "REQUIRES",
    expression: str | None = None,
    action_scope: str | None = None,
    stage_scope: str | None = None,
    required_approval_roles: Sequence[str] = (),
    all_of: Sequence[dict[str, Any]] = (),
    except_if: Sequence[dict[str, Any]] = (),
    evidence_refs: Sequence[str] = (),
    precedence: int = 0,
    overrides_rule_uid: str | None = None,
    verdict_on_violation: str = OntologyVerifyVerdict.BLOCKED.value,
    source_clause_fingerprint: str | None = None,
    source_clause_text: str | None = None,
    review_status: str = OntologyReviewStatus.ADVISORY.value,
    admin_confirmed: bool = False,
    auto_commit: bool = True,
) -> dict[str, Any]:
    """创建可执行 AST 本体规则（强校验安全 AST 白名单；未审核禁止直接以 ENFORCED 生效）。"""
    if review_status == OntologyReviewStatus.ENFORCED.value and not admin_confirmed:
        raise CustomException(
            status_code=403,
            detail="未审核规则严禁直接以 ENFORCED 生效，请先登记为 CANDIDATE 或 ADVISORY 并走治理审核发布",
            custom_code=40342,
        )

    expr_clean = (expression or "").strip()
    if expr_clean:
        ok, err = validate_ast_expression(expr_clean)
        if not ok:
            raise CustomException(status_code=422, detail=f"规则表达式未通过安全 AST 校验: {err}", custom_code=42242)

    ast_json: dict[str, Any] = {}
    if expr_clean:
        ast_json["expr"] = expr_clean
    if action_scope:
        ast_json["action_scope"] = action_scope.strip()
    if stage_scope:
        ast_json["stage_scope"] = stage_scope.strip()
    if required_approval_roles:
        ast_json["required_approval_roles"] = [str(r).strip() for r in required_approval_roles if str(r).strip()]

    effective_fp = source_clause_fingerprint or (compute_clause_fingerprint(source_clause_text) if source_clause_text else None)
    now_dt = shanghai_now(naive=True)
    row = KbOntologyRule(
        rule_uid=generate_uuid7(),
        tenant_id=tenant_id,
        kb_id=kb_id,
        module_code=module_code.strip(),
        process_code=process_code.strip() if process_code else None,
        rule_code=(rule_code or subject_ref).strip()[:128],
        doc_uid=doc_uid.strip(),
        doc_version=int(doc_version),
        build_uid=build_uid.strip(),
        node_id=node_id,
        subject_ref=subject_ref.strip(),
        predicate=predicate.strip(),
        target_concept_uid=target_concept_uid.strip(),
        expression_ast_json=ast_json or None,
        all_of_json=[dict(c) for c in all_of],
        except_if_json=[dict(e) for e in except_if],
        evidence_refs_json=[str(ref).strip() for ref in evidence_refs if str(ref).strip()],
        precedence=int(precedence),
        overrides_rule_uid=overrides_rule_uid,
        verdict_on_violation=verdict_on_violation,
        source_clause_fingerprint=effective_fp,
        review_status=review_status,
        system_from=now_dt,
        system_to=None,
        is_deleted=0,
        status=1,
    )
    db.add(row)
    await db.flush()
    if auto_commit:
        await db.commit()
        await db.refresh(row)
    return _serialize_executable_rule(row)


async def list_executable_rules(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    authorized_kb_ids: frozenset[str] | None = None,
    process_code: str | None = None,
    doc_uid: str | None = None,
    review_status: str | None = None,
) -> dict[str, Any]:
    """列出当前知识库及授权继承基础库下的可执行本体规则。"""
    primary_kb, inherited_kbs = await resolve_visible_ontology_kb_ids(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        authorized_kb_ids=authorized_kb_ids,
    )
    visible_kbs = [primary_kb, *inherited_kbs]
    stmt = select(KbOntologyRule).where(
        KbOntologyRule.tenant_id == tenant_id,
        KbOntologyRule.kb_id.in_(visible_kbs),
        KbOntologyRule.system_to.is_(None),
        or_(KbOntologyRule.is_deleted.is_(None), KbOntologyRule.is_deleted == 0),
    )
    if process_code:
        stmt = stmt.where(KbOntologyRule.process_code == process_code.strip())
    if doc_uid:
        stmt = stmt.where(KbOntologyRule.doc_uid == doc_uid.strip())
    if review_status:
        stmt = stmt.where(KbOntologyRule.review_status == review_status)
    rows = list((await db.execute(stmt.order_by(KbOntologyRule.precedence.desc(), KbOntologyRule.id.asc()))).scalars().all())
    items = [_serialize_executable_rule(row) for row in rows]
    return {"total": len(items), "items": items}


# ---------------------------------------------------------------------------
# 2. kb_search 术语与流程契约卡下发（PR11-AC02）
# ---------------------------------------------------------------------------


async def _resolve_non_active_source_doc_uids(
    db: AsyncSession,
    *,
    tenant_id: str,
    visible_kbs: Sequence[str],
    candidate_doc_uids: set[str],
) -> set[str]:
    """查询来源文档集合中在库内存在但已非生效（已删/已废止/级联失活/未到生效日）的文档标识。"""
    cleaned_uids = sorted({uid.strip() for uid in candidate_doc_uids if uid and uid.strip()})
    if not cleaned_uids or not visible_kbs:
        return set()
    today = shanghai_now().date()
    doc_rows = list(
        (
            await db.execute(
                select(KbDocument).where(
                    KbDocument.tenant_id == tenant_id,
                    KbDocument.kb_id.in_(list(visible_kbs)),
                    KbDocument.doc_uid.in_(cleaned_uids),
                ),
            )
        )
        .scalars()
        .all(),
    )
    blocked: set[str] = set()
    for doc in doc_rows:
        if doc.lifecycle_status != DocumentLifecycleStatus.ACTIVE.value or (doc.effective_date is not None and doc.effective_date > today):
            blocked.add(str(doc.doc_uid))
    return blocked


async def load_certified_terms_and_matched_processes(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_ids: Sequence[str],
    authorized_kb_ids: frozenset[str] | None,
    query: str,
    hit_doc_uids: Sequence[str] = (),
    hit_texts: Sequence[str] = (),
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """按授权库交集加载命中的已认证术语（certified_terms）与流程契约卡（matched_processes）。"""
    visible_kbs: list[str] = []
    for raw_kb in kb_ids:
        cleaned_kb = str(raw_kb).strip()
        if not cleaned_kb or not _check_kb_authorized(cleaned_kb, authorized_kb_ids):
            continue
        primary, inherited = await resolve_visible_ontology_kb_ids(
            db,
            tenant_id=tenant_id,
            kb_id=cleaned_kb,
            authorized_kb_ids=authorized_kb_ids,
        )
        for kid in (primary, *inherited):
            if kid not in visible_kbs:
                visible_kbs.append(kid)

    if not visible_kbs:
        return ([], [])

    haystack = " ".join([query or "", *(t or "" for t in hit_texts)]).lower()
    hit_doc_set = {str(d).strip() for d in hit_doc_uids if str(d).strip()}

    # 1. 加载已认证/已上线术语，并过滤已废止/已删除/未生效来源文档的幽灵术语
    concept_rows = list(
        (
            await db.execute(
                select(KbConcept).where(
                    KbConcept.tenant_id == tenant_id,
                    KbConcept.kb_id.in_(visible_kbs),
                    KbConcept.review_status.in_(_ACTIVE_ONTOLOGY_STATUSES),
                    or_(KbConcept.is_deleted.is_(None), KbConcept.is_deleted == 0),
                ),
            )
        )
        .scalars()
        .all(),
    )
    # 2. 加载匹配的流程契约卡
    proc_rows = list(
        (
            await db.execute(
                select(KbOntologyProcess).where(
                    KbOntologyProcess.tenant_id == tenant_id,
                    KbOntologyProcess.kb_id.in_(visible_kbs),
                    KbOntologyProcess.review_status.in_(_ACTIVE_ONTOLOGY_STATUSES),
                    or_(KbOntologyProcess.is_deleted.is_(None), KbOntologyProcess.is_deleted == 0),
                ),
            )
        )
        .scalars()
        .all(),
    )
    source_doc_candidates = {str(c.source_doc_uid) for c in concept_rows if c.source_doc_uid} | {str(p.source_doc_uid) for p in proc_rows if p.source_doc_uid}
    blocked_source_docs = await _resolve_non_active_source_doc_uids(
        db,
        tenant_id=tenant_id,
        visible_kbs=visible_kbs,
        candidate_doc_uids=source_doc_candidates,
    )

    certified_terms: list[dict[str, Any]] = []
    seen_codes: set[str] = set()
    for c in concept_rows:
        if c.source_doc_uid and str(c.source_doc_uid) in blocked_source_docs:
            continue
        if c.concept_code in seen_codes:
            continue
        terms_to_check = [c.canonical_label, c.concept_code, *(str(a) for a in (c.aliases_json or []))]
        matched = any(t and t.lower() in haystack for t in terms_to_check) or (c.source_doc_uid and c.source_doc_uid in hit_doc_set)
        if not matched:
            continue
        seen_codes.add(c.concept_code)
        schema_dict = dict(c.attributes_schema_json or {}) if isinstance(c.attributes_schema_json, dict) else {}
        certified_terms.append(
            {
                "concept_code": c.concept_code,
                "pref_label": c.canonical_label,
                "aliases": [str(a) for a in (c.aliases_json or [])],
                "definition": str(schema_dict.get("definition") or ""),
                "status": c.review_status,
                "kb_id": c.kb_id,
            },
        )

    matched_processes: list[dict[str, Any]] = []
    seen_procs: set[str] = set()
    for p in proc_rows:
        if p.source_doc_uid and str(p.source_doc_uid) in blocked_source_docs:
            continue
        if p.process_code in seen_procs:
            continue
        stage_names = [str(s.get("code") or s.get("name") or s) if isinstance(s, dict) else str(s) for s in (p.stages_json or [])]
        action_names = list(
            dict.fromkeys(str(t.get("action") or "").strip() for t in (p.transitions_json or []) if isinstance(t, dict) and str(t.get("action") or "").strip()),
        )
        doc_matched = bool(p.source_doc_uid and p.source_doc_uid in hit_doc_set)
        text_matched = bool(
            (p.name and p.name.lower() in haystack)
            or (p.process_code and p.process_code.lower() in haystack)
            or any(token and len(token) >= 2 and token in haystack for token in re.findall(r"[\u4e00-\u9fff]{2,6}|[a-zA-Z_]{3,}", p.name.lower())),
        )
        if not doc_matched and not text_matched:
            continue
        seen_procs.add(p.process_code)
        matched_processes.append(
            {
                "process_code": p.process_code,
                "title": p.name,
                "stages": stage_names,
                "actions": action_names,
                "required_slots": [str(s) for s in (p.required_slots_json or [])],
                "review_status": p.review_status,
                "kb_id": p.kb_id,
            },
        )

    return (certified_terms[:20], matched_processes[:5])


# ---------------------------------------------------------------------------
# 3. 确定性流程校验与审计落库（PR11-AC02 / AC03 / AC08）
# ---------------------------------------------------------------------------


def _orm_process_to_spec(row: KbOntologyProcess) -> ProcessSpec:
    """将 ORM 流程行转换为纯内存 ProcessSpec。"""
    return ProcessSpec(
        process_uid=row.process_uid,
        process_code=row.process_code,
        name=row.name,
        kb_id=row.kb_id,
        review_status=row.review_status,
        stages=tuple(dict(s) if isinstance(s, dict) else {"code": str(s)} for s in (row.stages_json or [])),
        transitions=tuple(dict(t) for t in (row.transitions_json or []) if isinstance(t, dict)),
        actor_roles=tuple(str(r) for r in (row.actor_roles_json or [])),
        required_slots=tuple(str(s) for s in (row.required_slots_json or [])),
        sub_process_refs=tuple(str(r) for r in (row.sub_process_refs_json or [])),
        source_doc_uid=row.source_doc_uid,
        source_doc_version=row.source_doc_version,
        evidence_refs=tuple(str(e) for e in (row.evidence_refs_json or [])),
    )


def _orm_rule_to_spec(row: KbOntologyRule, *, is_inherited: bool) -> ExecutableRuleSpec:
    """将 ORM 规则行转换为纯内存 ExecutableRuleSpec。"""
    ast_payload = dict(row.expression_ast_json) if isinstance(row.expression_ast_json, dict) else {}
    expr = str(ast_payload.get("expr") or "").strip() or None
    action_scope = str(ast_payload.get("action_scope") or "").strip() or None
    stage_scope = str(ast_payload.get("stage_scope") or "").strip() or None
    approval_roles = tuple(str(r).strip() for r in (ast_payload.get("required_approval_roles") or []) if str(r).strip())
    return ExecutableRuleSpec(
        rule_uid=row.rule_uid,
        rule_code=str(row.rule_code or row.rule_uid),
        kb_id=row.kb_id,
        process_code=row.process_code,
        doc_uid=row.doc_uid,
        doc_version=int(row.doc_version or 1),
        node_id=row.node_id,
        subject_ref=row.subject_ref,
        review_status=row.review_status,
        precedence=int(row.precedence or 0),
        overrides_rule_uid=row.overrides_rule_uid,
        verdict_on_violation=row.verdict_on_violation,
        expression=expr,
        required_approval_roles=approval_roles,
        all_of=tuple(dict(c) for c in (row.all_of_json or []) if isinstance(c, dict)),
        except_if=tuple(dict(e) for e in (row.except_if_json or []) if isinstance(e, dict)),
        evidence_refs=tuple(str(ref) for ref in (row.evidence_refs_json or [])),
        is_inherited=is_inherited,
        action_scope=action_scope,
        stage_scope=stage_scope,
        heading_path=row.subject_ref,
        page_start=1,
    )


async def _load_process_and_rules_for_eval(
    db: AsyncSession,
    *,
    tenant_id: str,
    primary_kb: str,
    inherited_kbs: Sequence[str],
    process_code: str,
) -> tuple[ProcessSpec, dict[str, ProcessSpec], list[ExecutableRuleSpec]]:
    """按可见库范围加载目标流程、挂接子流程及关联规则（零跨租户/未授权泄露）。"""
    visible_kbs = [primary_kb, *inherited_kbs]
    proc_rows = list(
        (
            await db.execute(
                select(KbOntologyProcess).where(
                    KbOntologyProcess.tenant_id == tenant_id,
                    KbOntologyProcess.kb_id.in_(visible_kbs),
                    KbOntologyProcess.review_status.in_(_ACTIVE_ONTOLOGY_STATUSES),
                    or_(KbOntologyProcess.is_deleted.is_(None), KbOntologyProcess.is_deleted == 0),
                ),
            )
        )
        .scalars()
        .all(),
    )
    proc_source_docs = {str(row.source_doc_uid) for row in proc_rows if row.source_doc_uid}
    blocked_proc_docs = await _resolve_non_active_source_doc_uids(
        db,
        tenant_id=tenant_id,
        visible_kbs=visible_kbs,
        candidate_doc_uids=proc_source_docs,
    )
    proc_rows = [row for row in proc_rows if not (row.source_doc_uid and str(row.source_doc_uid) in blocked_proc_docs)]

    # 主库优先覆盖继承库同名流程
    proc_by_code: dict[str, KbOntologyProcess] = {}
    for row in proc_rows:
        if row.kb_id != primary_kb and row.process_code not in proc_by_code:
            proc_by_code[row.process_code] = row
    for row in proc_rows:
        if row.kb_id == primary_kb:
            proc_by_code[row.process_code] = row

    target_row = proc_by_code.get(process_code.strip())
    if target_row is None:
        raise CustomException(
            status_code=404,
            detail=f"未找到可见业务流程: process_code={process_code}",
            custom_code=40445,
        )

    target_spec = _orm_process_to_spec(target_row)
    sub_codes: set[str] = set(target_spec.sub_process_refs)
    for edge in target_spec.transitions:
        if edge.get("sub_process_ref"):
            sub_codes.add(str(edge["sub_process_ref"]).strip())
        for sr in edge.get("sub_process_refs") or []:
            sub_codes.add(str(sr).strip())

    sub_specs = {code: _orm_process_to_spec(proc_by_code[code]) for code in sub_codes if code in proc_by_code}
    all_proc_codes = [target_spec.process_code, *sorted(sub_specs.keys())]

    rule_rows = list(
        (
            await db.execute(
                select(KbOntologyRule).where(
                    KbOntologyRule.tenant_id == tenant_id,
                    KbOntologyRule.kb_id.in_(visible_kbs),
                    KbOntologyRule.process_code.in_(all_proc_codes),
                    KbOntologyRule.review_status.in_(_ACTIVE_ONTOLOGY_STATUSES),
                    KbOntologyRule.system_to.is_(None),
                    or_(KbOntologyRule.is_deleted.is_(None), KbOntologyRule.is_deleted == 0),
                ),
            )
        )
        .scalars()
        .all(),
    )
    rule_source_docs = {str(r.doc_uid) for r in rule_rows if r.doc_uid}
    blocked_rule_docs = await _resolve_non_active_source_doc_uids(
        db,
        tenant_id=tenant_id,
        visible_kbs=visible_kbs,
        candidate_doc_uids=rule_source_docs,
    )
    rule_specs = [_orm_rule_to_spec(r, is_inherited=(r.kb_id != primary_kb)) for r in rule_rows if not (r.doc_uid and str(r.doc_uid) in blocked_rule_docs)]
    return (target_spec, sub_specs, rule_specs)


async def verify_process(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    process_code: str,
    proposed_action: str,
    facts: Mapping[str, Any],
    current_stage: str | None = None,
    actor_role: str | None = None,
    kb_ids: Sequence[str] | None = None,
    authorized_kb_ids: frozenset[str] | None = None,
    trace_id: str | None = None,
    record_audit: bool = True,
) -> dict[str, Any]:
    """纯 Python 确定性流程与规则校验入口（配对 MCP kb_verify_process 与 REST /v1/ontology/verify）。"""
    effective_primary = kb_id
    if kb_ids:
        cleaned_kbs = [str(k).strip() for k in kb_ids if str(k).strip()]
        for kid in cleaned_kbs:
            if not _check_kb_authorized(kid, authorized_kb_ids):
                raise CustomException(
                    status_code=403,
                    detail=f"当前凭证无权访问目标知识库本体: kb_id={kid}",
                    custom_code=40301,
                )
        if cleaned_kbs:
            effective_primary = cleaned_kbs[0]

    primary_kb, inherited_kbs = await resolve_visible_ontology_kb_ids(
        db,
        tenant_id=tenant_id,
        kb_id=effective_primary,
        authorized_kb_ids=authorized_kb_ids,
    )
    if kb_ids:
        for extra_kb in kb_ids[1:]:
            cleaned_extra = str(extra_kb).strip()
            if cleaned_extra and cleaned_extra != primary_kb and cleaned_extra not in inherited_kbs and _check_kb_authorized(cleaned_extra, authorized_kb_ids):
                inherited_kbs.append(cleaned_extra)

    target_spec, sub_specs, rule_specs = await _load_process_and_rules_for_eval(
        db,
        tenant_id=tenant_id,
        primary_kb=primary_kb,
        inherited_kbs=inherited_kbs,
        process_code=process_code,
    )

    result = evaluate_process_verification(
        process=target_spec,
        rules=rule_specs,
        current_stage=current_stage,
        proposed_action=proposed_action,
        actor_role=actor_role,
        facts=facts,
        sub_processes=sub_specs,
    )

    audit_uid = generate_uuid7()
    if record_audit:
        audit_row = KbOntologyAudit(
            audit_uid=audit_uid,
            tenant_id=tenant_id,
            kb_id=primary_kb,
            process_code=target_spec.process_code,
            proposed_action=proposed_action.strip(),
            actor_role=actor_role,
            facts_json=dict(facts),
            verdict=result.verdict,
            explain_json=list(result.explain),
            advisory_warnings_json=list(result.advisory_warnings),
            dispute_status="NONE",
            dispute_reason=None,
            trace_id=trace_id,
            is_deleted=0,
            status=1,
        )
        db.add(audit_row)
        await db.commit()

    return {
        "verdict": result.verdict,
        "enforcement_mode": result.enforcement_mode,
        "process_code": result.process_code,
        "next_stage": result.next_stage,
        "required_approval_roles": result.required_approval_roles,
        "missing_slots": result.missing_slots,
        "advisory_warnings": result.advisory_warnings,
        "conflicts": result.conflicts,
        "explain": result.explain,
        "citations": result.citations,
        "matched_rule_uids": result.matched_rule_uids,
        "latency_ms": result.latency_ms,
        "audit_id": audit_uid,
    }


# ---------------------------------------------------------------------------
# 4. 结构化台账本体口径与连接键校验（PR11-AC07）
# ---------------------------------------------------------------------------


async def validate_table_query_against_ontology(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    authorized_kb_ids: frozenset[str] | None,
    table_columns: Sequence[str],
    query_spec: Mapping[str, Any],
) -> dict[str, Any]:
    """按当前授权可见本体校验台账查询的列名映射、单位与跨表连接键，拒绝非法跨表连接。"""
    primary_kb, inherited_kbs = await resolve_visible_ontology_kb_ids(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        authorized_kb_ids=authorized_kb_ids,
    )
    visible_kbs = [primary_kb, *inherited_kbs]

    # 1. 校验跨表连接（若 query_spec 声明了 join）
    join_spec = query_spec.get("join")
    if isinstance(join_spec, Mapping):
        src_type = str(join_spec.get("source_type") or "").strip()
        dst_type = str(join_spec.get("target_type") or "").strip()
        req_keys = [str(k).strip() for k in (join_spec.get("join_keys") or []) if str(k).strip()]
        link_rows = list(
            (
                await db.execute(
                    select(KbOntologyLink).where(
                        KbOntologyLink.tenant_id == tenant_id,
                        KbOntologyLink.kb_id.in_(visible_kbs),
                        KbOntologyLink.review_status.in_(_ACTIVE_ONTOLOGY_STATUSES),
                        or_(KbOntologyLink.is_deleted.is_(None), KbOntologyLink.is_deleted == 0),
                    ),
                )
            )
            .scalars()
            .all(),
        )
        matched_link: KbOntologyLink | None = None
        for lnk in link_rows:
            if (lnk.source_type == src_type and lnk.target_type == dst_type) or (lnk.source_type == dst_type and lnk.target_type == src_type):
                allowed_keys = {str(k).strip() for k in (lnk.join_keys_json or [])}
                if req_keys and set(req_keys).issubset(allowed_keys):
                    matched_link = lnk
                    break
        if matched_link is None:
            raise CustomException(
                status_code=422,
                detail=f"本体校验拒绝非法跨表连接: {src_type} -> {dst_type}, join_keys={req_keys}",
                custom_code=42240,
            )

    # 2. 校验概念口径映射与单位约束（若 query_spec 携带 expected_units 或 column_aliases）
    concept_rows = list(
        (
            await db.execute(
                select(KbConcept).where(
                    KbConcept.tenant_id == tenant_id,
                    KbConcept.kb_id.in_(visible_kbs),
                    KbConcept.review_status.in_(_ACTIVE_ONTOLOGY_STATUSES),
                    or_(KbConcept.is_deleted.is_(None), KbConcept.is_deleted == 0),
                ),
            )
        )
        .scalars()
        .all(),
    )
    unit_by_col: dict[str, str] = {}
    alias_to_col: dict[str, str] = {}
    table_col_set = {str(c).strip() for c in table_columns}
    for concept in concept_rows:
        schema = concept.attributes_schema_json if isinstance(concept.attributes_schema_json, dict) else {}
        mapped_col = str(schema.get("table_column") or concept.canonical_label).strip()
        expected_unit = str(schema.get("unit") or "").strip()
        if mapped_col and expected_unit:
            unit_by_col[mapped_col] = expected_unit
        if mapped_col in table_col_set:
            for alias in concept.aliases_json or []:
                alias_str = str(alias).strip()
                if alias_str:
                    alias_to_col[alias_str] = mapped_col

    requested_units = query_spec.get("expected_units")
    if isinstance(requested_units, Mapping):
        for col_name, req_unit in requested_units.items():
            expected = unit_by_col.get(str(col_name).strip())
            if expected and str(req_unit).strip().lower() != expected.lower():
                raise CustomException(
                    status_code=422,
                    detail=f"台账列 {col_name} 计量单位与本体口径冲突: expected={expected}, got={req_unit}",
                    custom_code=42241,
                )

    return {
        "validated": True,
        "resolved_column_aliases": alias_to_col,
        "validated_units": unit_by_col,
    }


# ---------------------------------------------------------------------------
# 5. P2 后台异步 ADVISORY 冷启动（PR11-AC01）
# ---------------------------------------------------------------------------


async def _load_blacklisted_fingerprints(db: AsyncSession, *, tenant_id: str, kb_id: str) -> frozenset[str]:
    """加载已驳回（REJECTED）本体项的负例黑名单指纹，用于重抽抑制。"""
    fps: set[str] = set()
    rejected_rules = list(
        (
            await db.execute(
                select(KbOntologyRule).where(
                    KbOntologyRule.tenant_id == tenant_id,
                    KbOntologyRule.kb_id == kb_id,
                    KbOntologyRule.review_status == OntologyReviewStatus.REJECTED.value,
                ),
            )
        )
        .scalars()
        .all(),
    )
    for r in rejected_rules:
        if r.source_clause_fingerprint:
            fps.add(str(r.source_clause_fingerprint))
        expr = str((r.expression_ast_json or {}).get("expr") or "") if isinstance(r.expression_ast_json, dict) else ""
        fps.add(compute_negative_fingerprint("rule", f"{r.rule_code or r.subject_ref}:{expr or r.source_clause_fingerprint or ''}"))

    rejected_concepts = list(
        (
            await db.execute(
                select(KbConcept).where(
                    KbConcept.tenant_id == tenant_id,
                    KbConcept.kb_id == kb_id,
                    KbConcept.review_status == OntologyReviewStatus.REJECTED.value,
                ),
            )
        )
        .scalars()
        .all(),
    )
    for c in rejected_concepts:
        fps.add(compute_negative_fingerprint("concept", f"{c.concept_code}:{c.canonical_label}"))
        if c.source_clause_fingerprint:
            fps.add(str(c.source_clause_fingerprint))
    return frozenset(fps)


async def bootstrap_document_ontology_advisory(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    doc_version: int | None = None,
    build_uid: str | None = None,
    extra_candidates: Mapping[str, list[dict[str, Any]]] | None = None,
    storage_client: RustFSClient | None = None,
    settings: BaseConfig | None = None,
    auto_commit: bool = True,
) -> dict[str, Any]:
    """P2 后台异步本体冷启动：结构预筛跳过普通通知 -> 候选抽取 -> QualityGate -> 默认 ADVISORY 落库。"""
    doc = (
        await db.execute(
            select(KbDocument).where(
                KbDocument.tenant_id == tenant_id,
                KbDocument.kb_id == kb_id,
                KbDocument.doc_uid == doc_uid,
            ),
        )
    ).scalar_one_or_none()
    if doc is None or doc.lifecycle_status == DocumentLifecycleStatus.DELETED.value:
        return {"status": "SKIPPED", "reason": "document_not_found_or_deleted", "model_calls": 0}

    eff_build_uid = build_uid
    if not eff_build_uid:
        ptr = (
            await db.execute(
                select(KbActivePointer.active_build_uid)
                .where(
                    KbActivePointer.tenant_id == tenant_id,
                    KbActivePointer.kb_id == kb_id,
                    KbActivePointer.doc_uid == doc_uid,
                )
                .order_by(KbActivePointer.generation.desc(), KbActivePointer.id.desc())
                .limit(1),
            )
        ).scalar_one_or_none()
        eff_build_uid = str(ptr or doc.active_build_uid or "")
    eff_version = int(doc_version or doc.active_version or doc.latest_version or 1)

    owns_storage = storage_client is None
    storage = storage_client or RustFSClient.from_settings(settings or get_config())
    try:
        chunks = (
            await load_build_chunks(
                db,
                storage=storage,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_uid,
                build_uid=eff_build_uid,
            )
            if eff_build_uid
            else []
        )
    finally:
        if owns_storage:
            await storage.close()

    tables = list(
        (
            await db.execute(
                select(KbTableMeta).where(
                    KbTableMeta.tenant_id == tenant_id,
                    KbTableMeta.kb_id == kb_id,
                    KbTableMeta.doc_uid == doc_uid,
                    KbTableMeta.build_uid == eff_build_uid,
                ),
            )
        )
        .scalars()
        .all(),
    )

    chunk_texts = [str(c.chunk_text or "") for c in chunks]
    table_headers: list[list[str]] = []
    for tbl in tables:
        schema = tbl.schema_json if isinstance(tbl.schema_json, dict) else {}
        cols = schema.get("column_names") or []
        if isinstance(cols, list) and cols:
            table_headers.append([str(col) for col in cols])

    should_extract, filter_reason = should_extract_ontology_from_content(
        title=doc.title,
        chunk_texts=chunk_texts,
        table_headers=table_headers,
    )
    if not should_extract:
        return {
            "status": "SKIPPED",
            "reason": filter_reason,
            "doc_uid": doc_uid,
            "model_calls": 0,
            "accepted_count": 0,
            "rejected_count": 0,
        }

    # 确定性结构化候选抽取（100% 附带原文坐标/表头出处）
    cand_concepts: list[dict[str, Any]] = list((extra_candidates or {}).get("concepts") or [])
    cand_links: list[dict[str, Any]] = list((extra_candidates or {}).get("links") or [])
    cand_processes: list[dict[str, Any]] = list((extra_candidates or {}).get("processes") or [])
    cand_rules: list[dict[str, Any]] = list((extra_candidates or {}).get("rules") or [])

    seen_concept_codes: set[str] = set()
    for chunk in chunks:
        text = str(chunk.chunk_text or "")
        ref_id = f"{doc_uid}:v{eff_version}:{chunk.chunk_uid}"
        clause_fp = compute_clause_fingerprint(text)
        for match in _INLINE_TERM_PATTERN.finditer(text):
            label = match.group("label").strip()
            alias = match.group("alias").strip()
            code = f"term_{hashlib.sha256(label.encode('utf-8')).hexdigest()[:10]}"
            if code in seen_concept_codes:
                continue
            seen_concept_codes.add(code)
            cand_concepts.append(
                {
                    "concept_code": code,
                    "canonical_label": label,
                    "aliases": [alias] if alias != label else [],
                    "source_doc_uid": doc_uid,
                    "source_clause_fingerprint": clause_fp,
                    "evidence_refs": [ref_id],
                },
            )

        if _CLAUSE_RULE_PATTERN.search(text):
            rule_code = f"rule_{chunk.node_id or chunk.chunk_index}"[:64]
            cand_rules.append(
                {
                    "rule_code": rule_code,
                    "doc_uid": doc_uid,
                    "doc_version": eff_version,
                    "build_uid": eff_build_uid or "bootstrap",
                    "node_id": chunk.node_id,
                    "subject_ref": chunk.heading_path or f"{doc.title}#{chunk.chunk_index}",
                    "predicate": "REQUIRES",
                    "expression_ast_json": {"expr": "compliance_checked == True"},
                    "evidence_refs_json": [ref_id],
                    "source_clause_fingerprint": clause_fp,
                },
            )

    for tbl in tables:
        schema = tbl.schema_json if isinstance(tbl.schema_json, dict) else {}
        cols = [str(c).strip() for c in (schema.get("column_names") or []) if str(c).strip()]
        tbl_ref = f"{doc_uid}:table:{tbl.table_uid}"
        for col in cols[:20]:
            code = f"col_{hashlib.sha256(col.encode('utf-8')).hexdigest()[:10]}"
            if code in seen_concept_codes:
                continue
            seen_concept_codes.add(code)
            cand_concepts.append(
                {
                    "concept_code": code,
                    "canonical_label": col,
                    "aliases": [],
                    "attributes_schema_json": {"table_column": col, "table_uid": tbl.table_uid},
                    "source_doc_uid": doc_uid,
                    "source_clause_fingerprint": compute_clause_fingerprint(f"{tbl.table_uid}:{col}"),
                    "evidence_refs": [tbl_ref],
                },
            )

    blacklisted = await _load_blacklisted_fingerprints(db, tenant_id=tenant_id, kb_id=kb_id)
    gate = OntologyQualityGate()
    report = gate.validate(
        concepts=cand_concepts,
        links=cand_links,
        processes=cand_processes,
        rules=cand_rules,
        valid_doc_uids=frozenset({doc_uid}),
        blacklisted_fingerprints=blacklisted,
    )

    # 批量预加载已存在概念编码，避免逐条 SELECT
    fallback_code = f"doc_scope_{doc_uid[:8]}"
    candidate_codes = {str(c_item["concept_code"]) for c_item in report.accepted_concepts if c_item.get("concept_code")}
    if report.accepted_rules:
        candidate_codes.add(fallback_code)

    existing_concepts_by_code: dict[str, KbConcept] = {}
    if candidate_codes:
        existing_rows = list(
            (
                await db.execute(
                    select(KbConcept).where(
                        KbConcept.tenant_id == tenant_id,
                        KbConcept.kb_id == kb_id,
                        KbConcept.concept_code.in_(sorted(candidate_codes)),
                    ),
                )
            )
            .scalars()
            .all(),
        )
        existing_concepts_by_code = {str(row.concept_code): row for row in existing_rows}

    # 持久化通过 QualityGate 的 ADVISORY 条目（批量追加，单次 flush）
    default_concept_uid: str | None = None
    persisted_concepts = 0
    new_concepts: list[KbConcept] = []
    for c_item in report.accepted_concepts:
        code_key = str(c_item["concept_code"])
        existing_c = existing_concepts_by_code.get(code_key)
        if existing_c is None:
            c_uid = generate_uuid7()
            new_row = KbConcept(
                concept_uid=c_uid,
                tenant_id=tenant_id,
                kb_id=kb_id,
                concept_code=code_key,
                canonical_label=c_item["canonical_label"],
                aliases_json=list(c_item.get("aliases") or []),
                module_code="bootstrap",
                source_doc_uid=doc_uid,
                source_clause_fingerprint=c_item.get("source_clause_fingerprint"),
                relation_kind=ConceptRelationType.IS_A.value,
                attributes_schema_json=dict(c_item.get("attributes_schema_json") or {}),
                review_status=OntologyReviewStatus.ADVISORY.value,
                is_deleted=0,
                status=1,
            )
            new_concepts.append(new_row)
            existing_concepts_by_code[code_key] = new_row
            persisted_concepts += 1
            if default_concept_uid is None:
                default_concept_uid = c_uid
        elif default_concept_uid is None:
            default_concept_uid = existing_c.concept_uid

    if default_concept_uid is None and report.accepted_rules:
        existing_fb = existing_concepts_by_code.get(fallback_code)
        if existing_fb is not None:
            default_concept_uid = existing_fb.concept_uid
        else:
            default_concept_uid = generate_uuid7()
            new_concepts.append(
                KbConcept(
                    concept_uid=default_concept_uid,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    concept_code=fallback_code,
                    canonical_label=doc.title[:128],
                    module_code="bootstrap",
                    source_doc_uid=doc_uid,
                    relation_kind=ConceptRelationType.IS_A.value,
                    attributes_schema_json={},
                    review_status=OntologyReviewStatus.ADVISORY.value,
                    is_deleted=0,
                    status=1,
                ),
            )

    if new_concepts:
        db.add_all(new_concepts)

    new_rules: list[KbOntologyRule] = []
    now_dt = shanghai_now(naive=True)
    for r_item in report.accepted_rules:
        if not default_concept_uid:
            continue
        new_rules.append(
            KbOntologyRule(
                rule_uid=generate_uuid7(),
                tenant_id=tenant_id,
                kb_id=kb_id,
                module_code="bootstrap",
                process_code=r_item.get("process_code"),
                rule_code=str(r_item.get("rule_code") or "")[:128] or None,
                doc_uid=doc_uid,
                doc_version=eff_version,
                build_uid=eff_build_uid or "bootstrap",
                node_id=r_item.get("node_id"),
                subject_ref=str(r_item.get("subject_ref") or doc.title)[:256],
                predicate=str(r_item.get("predicate") or "REQUIRES"),
                target_concept_uid=str(r_item.get("target_concept_uid") or default_concept_uid),
                expression_ast_json=r_item.get("expression_ast_json"),
                all_of_json=list(r_item.get("all_of_json") or []),
                except_if_json=list(r_item.get("except_if_json") or []),
                evidence_refs_json=list(r_item.get("evidence_refs_json") or []),
                precedence=int(r_item.get("precedence") or 0),
                verdict_on_violation=str(r_item.get("verdict_on_violation") or OntologyVerifyVerdict.BLOCKED.value),
                source_clause_fingerprint=r_item.get("source_clause_fingerprint"),
                review_status=OntologyReviewStatus.ADVISORY.value,
                system_from=now_dt,
                system_to=None,
                is_deleted=0,
                status=1,
            ),
        )
    if new_rules:
        db.add_all(new_rules)
    persisted_rules = len(new_rules)

    await db.flush()
    if auto_commit:
        await db.commit()

    return {
        "status": "COMPLETED",
        "reason": filter_reason,
        "doc_uid": doc_uid,
        "doc_version": eff_version,
        "build_uid": eff_build_uid,
        "default_review_status": OntologyReviewStatus.ADVISORY.value,
        "accepted_count": report.accepted_count,
        "rejected_count": report.rejected_count,
        "persisted_concepts": persisted_concepts,
        "persisted_rules": persisted_rules,
        "rejections": [{"item_kind": r.item_kind, "item_code": r.item_code, "reason": r.reason} for r in report.rejections],
    }


# ---------------------------------------------------------------------------
# 6. 审计异议 -> 补丁拟定 -> Golden 100% 回归门禁 -> ENFORCED 原子发布 & 一键回滚（PR11-AC04）
# ---------------------------------------------------------------------------


async def list_ontology_audits(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    dispute_status: str | None = None,
    limit: int = 50,
) -> dict[str, Any]:
    """查询知识库可执行本体校验审计列表。"""
    stmt = select(KbOntologyAudit).where(
        KbOntologyAudit.tenant_id == tenant_id,
        KbOntologyAudit.kb_id == kb_id,
        or_(KbOntologyAudit.is_deleted.is_(None), KbOntologyAudit.is_deleted == 0),
    )
    if dispute_status:
        stmt = stmt.where(KbOntologyAudit.dispute_status == dispute_status)
    rows = list((await db.execute(stmt.order_by(KbOntologyAudit.id.desc()).limit(max(1, min(limit, 200))))).scalars().all())
    items = [_serialize_audit(r) for r in rows]
    return {"total": len(items), "items": items}


async def dispute_ontology_audit(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    audit_uid: str,
    reason: str,
    expected_verdict: str | None = None,
    suggested_patch: list[dict[str, Any]] | None = None,
    auto_commit: bool = True,
) -> dict[str, Any]:
    """上报审计异议单（严禁直接改写线上本体，仅登记待纠偏队列与补丁建议）。"""
    audit_row = (
        await db.execute(
            select(KbOntologyAudit).where(
                KbOntologyAudit.tenant_id == tenant_id,
                KbOntologyAudit.kb_id == kb_id,
                KbOntologyAudit.audit_uid == audit_uid,
            ),
        )
    ).scalar_one_or_none()
    if audit_row is None:
        raise CustomException(status_code=404, detail=f"审计记录不存在: audit_id={audit_uid}", custom_code=40446)

    audit_row.dispute_status = "OPEN"
    audit_row.dispute_reason = reason.strip()
    audit_row.touch()
    await db.flush()
    if auto_commit:
        await db.commit()
        await db.refresh(audit_row)

    return {
        "audit": _serialize_audit(audit_row),
        "live_ontology_mutated": False,
        "proposed_patch_ops": list(suggested_patch or []),
        "expected_verdict": expected_verdict,
    }


async def list_golden_cases(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    process_code: str | None = None,
) -> dict[str, Any]:
    """查询知识库 Golden 回归测试用例列表。"""
    stmt = select(KbOntologyGoldenCase).where(
        KbOntologyGoldenCase.tenant_id == tenant_id,
        KbOntologyGoldenCase.kb_id == kb_id,
        KbOntologyGoldenCase.enabled.is_(True),
        or_(KbOntologyGoldenCase.is_deleted.is_(None), KbOntologyGoldenCase.is_deleted == 0),
    )
    if process_code:
        stmt = stmt.where(KbOntologyGoldenCase.process_code == process_code.strip())
    rows = list((await db.execute(stmt.order_by(KbOntologyGoldenCase.id.asc()))).scalars().all())
    items = [_serialize_golden_case(r) for r in rows]
    return {"total": len(items), "items": items}


async def create_golden_case(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    process_code: str,
    input_facts: Mapping[str, Any],
    expected_verdict: str,
    proposed_action: str = "approve",
    current_stage: str | None = None,
    actor_role: str | None = None,
    module_code: str = "default",
    source_audit_uid: str | None = None,
    expected_missing_slots: Sequence[str] = (),
    expected_rule_uids: Sequence[str] = (),
    auto_commit: bool = True,
) -> dict[str, Any]:
    """登记永久 Golden 回归测试用例（用于补丁发布前 100% 回归门禁）。"""
    stored_facts = dict(input_facts)
    stored_facts["__golden_meta__"] = {
        "proposed_action": proposed_action,
        "current_stage": current_stage,
        "actor_role": actor_role,
    }
    row = KbOntologyGoldenCase(
        case_uid=generate_uuid7(),
        tenant_id=tenant_id,
        kb_id=kb_id,
        module_code=module_code.strip(),
        process_code=process_code.strip(),
        source_audit_uid=source_audit_uid,
        input_facts_json=stored_facts,
        expected_verdict=expected_verdict.strip(),
        expected_missing_slots_json=[str(s) for s in expected_missing_slots],
        expected_rule_uids_json=[str(r) for r in expected_rule_uids],
        enabled=True,
        is_deleted=0,
        status=1,
    )
    db.add(row)
    await db.flush()
    if auto_commit:
        await db.commit()
        await db.refresh(row)
    return _serialize_golden_case(row)


def _apply_patch_ops_in_memory(
    *,
    proc_specs: dict[str, ProcessSpec],
    rule_specs: list[ExecutableRuleSpec],
    patch_ops: Sequence[Mapping[str, Any]],
) -> tuple[dict[str, ProcessSpec], list[ExecutableRuleSpec]]:
    """在纯内存沙箱中模拟应用补丁操作集合（不触碰数据库）。"""
    sim_procs = dict(proc_specs)
    sim_rules = list(rule_specs)

    for op in patch_ops:
        op_type = str(op.get("op") or "").strip()
        if op_type == "promote_rule_enforced":
            target_uid = str(op.get("rule_uid") or "").strip()
            sim_rules = [
                ExecutableRuleSpec(
                    rule_uid=r.rule_uid,
                    rule_code=r.rule_code,
                    kb_id=r.kb_id,
                    process_code=r.process_code,
                    doc_uid=r.doc_uid,
                    doc_version=r.doc_version,
                    node_id=r.node_id,
                    subject_ref=r.subject_ref,
                    review_status=OntologyReviewStatus.ENFORCED.value if r.rule_uid == target_uid else r.review_status,
                    precedence=r.precedence,
                    overrides_rule_uid=r.overrides_rule_uid,
                    verdict_on_violation=r.verdict_on_violation,
                    expression=r.expression,
                    required_approval_roles=r.required_approval_roles,
                    all_of=r.all_of,
                    except_if=r.except_if,
                    evidence_refs=r.evidence_refs,
                    is_inherited=r.is_inherited,
                    action_scope=r.action_scope,
                    stage_scope=r.stage_scope,
                    heading_path=r.heading_path,
                    page_start=r.page_start,
                )
                for r in sim_rules
            ]
        elif op_type in {"update_rule", "add_rule_exception"}:
            target_uid = str(op.get("rule_uid") or "").strip()
            new_expr = op.get("expression")
            new_status = str(op.get("review_status") or OntologyReviewStatus.ENFORCED.value)
            extra_except = op.get("except_if")
            updated: list[ExecutableRuleSpec] = []
            for r in sim_rules:
                if r.rule_uid != target_uid:
                    updated.append(r)
                    continue
                next_except = list(r.except_if)
                if isinstance(extra_except, dict):
                    next_except.append(extra_except)
                elif isinstance(extra_except, list):
                    next_except.extend(e for e in extra_except if isinstance(e, dict))
                updated.append(
                    ExecutableRuleSpec(
                        rule_uid=r.rule_uid,
                        rule_code=r.rule_code,
                        kb_id=r.kb_id,
                        process_code=r.process_code,
                        doc_uid=r.doc_uid,
                        doc_version=r.doc_version,
                        node_id=r.node_id,
                        subject_ref=r.subject_ref,
                        review_status=new_status,
                        precedence=int(op.get("precedence", r.precedence)),
                        overrides_rule_uid=r.overrides_rule_uid,
                        verdict_on_violation=str(op.get("verdict_on_violation") or r.verdict_on_violation),
                        expression=str(new_expr) if new_expr is not None else r.expression,
                        required_approval_roles=r.required_approval_roles,
                        all_of=r.all_of,
                        except_if=tuple(next_except),
                        evidence_refs=r.evidence_refs,
                        is_inherited=r.is_inherited,
                        action_scope=r.action_scope,
                        stage_scope=r.stage_scope,
                        heading_path=r.heading_path,
                        page_start=r.page_start,
                    ),
                )
            sim_rules = updated
        elif op_type == "reject_and_blacklist":
            target_uid = str(op.get("rule_uid") or "").strip()
            sim_rules = [r for r in sim_rules if r.rule_uid != target_uid]
        elif op_type == "update_process_transition":
            p_code = str(op.get("process_code") or "").strip()
            if p_code in sim_procs:
                p = sim_procs[p_code]
                next_transitions = list(op.get("transitions") or p.transitions)
                sim_procs[p_code] = ProcessSpec(
                    process_uid=p.process_uid,
                    process_code=p.process_code,
                    name=p.name,
                    kb_id=p.kb_id,
                    review_status=str(op.get("review_status") or OntologyReviewStatus.ENFORCED.value),
                    stages=p.stages,
                    transitions=tuple(next_transitions),
                    actor_roles=p.actor_roles,
                    required_slots=p.required_slots,
                    sub_process_refs=p.sub_process_refs,
                    source_doc_uid=p.source_doc_uid,
                    source_doc_version=p.source_doc_version,
                    evidence_refs=p.evidence_refs,
                )
    return (sim_procs, sim_rules)


async def _run_golden_regression_sandbox(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    patch_ops: Sequence[Mapping[str, Any]],
    extra_case: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """在纯代码沙箱中重跑知识库全部启用 Golden 回归用例（返回全绿判定与失败明细）。"""
    primary_kb, inherited_kbs = await resolve_visible_ontology_kb_ids(db, tenant_id=tenant_id, kb_id=kb_id)
    visible_kbs = [primary_kb, *inherited_kbs]

    proc_rows = list(
        (
            await db.execute(
                select(KbOntologyProcess).where(
                    KbOntologyProcess.tenant_id == tenant_id,
                    KbOntologyProcess.kb_id.in_(visible_kbs),
                    or_(KbOntologyProcess.is_deleted.is_(None), KbOntologyProcess.is_deleted == 0),
                ),
            )
        )
        .scalars()
        .all(),
    )
    proc_specs: dict[str, ProcessSpec] = {}
    for row in proc_rows:
        if row.kb_id != primary_kb and row.process_code not in proc_specs:
            proc_specs[row.process_code] = _orm_process_to_spec(row)
    for row in proc_rows:
        if row.kb_id == primary_kb:
            proc_specs[row.process_code] = _orm_process_to_spec(row)

    rule_rows = list(
        (
            await db.execute(
                select(KbOntologyRule).where(
                    KbOntologyRule.tenant_id == tenant_id,
                    KbOntologyRule.kb_id.in_(visible_kbs),
                    KbOntologyRule.system_to.is_(None),
                    or_(KbOntologyRule.is_deleted.is_(None), KbOntologyRule.is_deleted == 0),
                ),
            )
        )
        .scalars()
        .all(),
    )
    rule_specs = [_orm_rule_to_spec(r, is_inherited=(r.kb_id != primary_kb)) for r in rule_rows]
    sim_procs, sim_rules = _apply_patch_ops_in_memory(proc_specs=proc_specs, rule_specs=rule_specs, patch_ops=patch_ops)

    golden_rows = list(
        (
            await db.execute(
                select(KbOntologyGoldenCase)
                .where(
                    KbOntologyGoldenCase.tenant_id == tenant_id,
                    KbOntologyGoldenCase.kb_id == kb_id,
                    KbOntologyGoldenCase.enabled.is_(True),
                    or_(KbOntologyGoldenCase.is_deleted.is_(None), KbOntologyGoldenCase.is_deleted == 0),
                )
                .order_by(KbOntologyGoldenCase.id.asc()),
            )
        )
        .scalars()
        .all(),
    )

    cases_to_run: list[dict[str, Any]] = []
    for g_row in golden_rows:
        raw_facts = dict(g_row.input_facts_json or {})
        meta = raw_facts.pop("__golden_meta__", {}) if isinstance(raw_facts.get("__golden_meta__"), dict) else {}
        cases_to_run.append(
            {
                "case_uid": g_row.case_uid,
                "process_code": g_row.process_code,
                "facts": raw_facts,
                "proposed_action": str(meta.get("proposed_action") or "approve"),
                "current_stage": meta.get("current_stage"),
                "actor_role": meta.get("actor_role"),
                "expected_verdict": g_row.expected_verdict,
                "expected_missing_slots": list(g_row.expected_missing_slots_json or []),
            },
        )
    if extra_case is not None:
        cases_to_run.append(dict(extra_case))

    passed = 0
    failures: list[dict[str, Any]] = []
    for case in cases_to_run:
        p_code = str(case["process_code"])
        proc = sim_procs.get(p_code)
        if proc is None:
            failures.append({"case_uid": case["case_uid"], "reason": f"process_not_found:{p_code}"})
            continue
        p_rules = [r for r in sim_rules if r.process_code == p_code]
        res = evaluate_process_verification(
            process=proc,
            rules=p_rules,
            current_stage=case.get("current_stage"),
            proposed_action=str(case.get("proposed_action") or "approve"),
            actor_role=case.get("actor_role"),
            facts=case.get("facts") or {},
            sub_processes=sim_procs,
        )
        verdict_ok = res.verdict == case["expected_verdict"]
        exp_missing = list(case.get("expected_missing_slots") or [])
        missing_ok = (not exp_missing) or set(exp_missing).issubset(set(res.missing_slots))
        if verdict_ok and missing_ok:
            passed += 1
        else:
            failures.append(
                {
                    "case_uid": case["case_uid"],
                    "process_code": p_code,
                    "expected_verdict": case["expected_verdict"],
                    "actual_verdict": res.verdict,
                    "expected_missing_slots": exp_missing,
                    "actual_missing_slots": res.missing_slots,
                },
            )

    total = len(cases_to_run)
    return {
        "total": total,
        "passed": passed,
        "failed": len(failures),
        "all_passed": len(failures) == 0,
        "failures": failures,
    }


async def propose_and_test_ontology_patch(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    audit_uid: str,
    patch_ops: Sequence[Mapping[str, Any]],
    expected_verdict: str | None = None,
    expected_missing_slots: Sequence[str] = (),
) -> dict[str, Any]:
    """基于审计异议单预览补丁并在纯代码沙箱中跑通全部 Golden 回归用例（不写库）。"""
    audit_row = (
        await db.execute(
            select(KbOntologyAudit).where(
                KbOntologyAudit.tenant_id == tenant_id,
                KbOntologyAudit.kb_id == kb_id,
                KbOntologyAudit.audit_uid == audit_uid,
            ),
        )
    ).scalar_one_or_none()
    if audit_row is None:
        raise CustomException(status_code=404, detail=f"审计记录不存在: audit_id={audit_uid}", custom_code=40446)

    extra_case: dict[str, Any] | None = None
    if expected_verdict:
        extra_case = {
            "case_uid": f"preview:{audit_uid}",
            "process_code": audit_row.process_code,
            "facts": dict(audit_row.facts_json or {}),
            "proposed_action": audit_row.proposed_action,
            "current_stage": None,
            "actor_role": audit_row.actor_role,
            "expected_verdict": expected_verdict,
            "expected_missing_slots": list(expected_missing_slots),
        }

    report = await _run_golden_regression_sandbox(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        patch_ops=patch_ops,
        extra_case=extra_case,
    )
    return {
        "audit_id": audit_uid,
        "patch_ops": [dict(op) for op in patch_ops],
        "golden_report": report,
        "can_publish": bool(report["all_passed"]),
    }


async def publish_ontology_patch(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    audit_uid: str,
    patch_ops: Sequence[Mapping[str, Any]],
    expected_verdict: str | None = None,
    expected_missing_slots: Sequence[str] = (),
    admin_confirmed: bool = True,
    actor_id: str = "admin",
) -> dict[str, Any]:
    """100% Golden 回归全绿且管理员确认后，原子发布 ENFORCED 补丁并生成可一键回退快照。"""
    if not admin_confirmed:
        raise CustomException(status_code=403, detail="发布本体补丁必须经管理员显式确认", custom_code=40340)

    audit_row = (
        await db.execute(
            select(KbOntologyAudit).where(
                KbOntologyAudit.tenant_id == tenant_id,
                KbOntologyAudit.kb_id == kb_id,
                KbOntologyAudit.audit_uid == audit_uid,
            ),
        )
    ).scalar_one_or_none()
    if audit_row is None:
        raise CustomException(status_code=404, detail=f"审计记录不存在: audit_id={audit_uid}", custom_code=40446)

    extra_case: dict[str, Any] | None = None
    if expected_verdict:
        extra_case = {
            "case_uid": f"new:{audit_uid}",
            "process_code": audit_row.process_code,
            "facts": dict(audit_row.facts_json or {}),
            "proposed_action": audit_row.proposed_action,
            "current_stage": None,
            "actor_role": audit_row.actor_role,
            "expected_verdict": expected_verdict,
            "expected_missing_slots": list(expected_missing_slots),
        }

    report = await _run_golden_regression_sandbox(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        patch_ops=patch_ops,
        extra_case=extra_case,
    )
    if not report["all_passed"]:
        raise CustomException(
            status_code=409,
            detail=f"Golden 回归门禁未通过（失败 {report['failed']}/{report['total']}），已阻断发布",
            custom_code=40940,
        )

    # 0. PG 环境下加行锁串行化同知识库补丁发布，防止快照捕获与模块修订号并发竞争（PR11-DOM-003）
    conn = await db.connection()
    is_pg = conn.dialect.name == "postgresql"
    mod_lock_stmt = (
        select(KbOntologyModule)
        .where(
            KbOntologyModule.tenant_id == tenant_id,
            KbOntologyModule.kb_id == kb_id,
        )
        .order_by(KbOntologyModule.id.asc())
    )
    if is_pg:
        mod_lock_stmt = mod_lock_stmt.with_for_update()
    locked_modules = list((await db.execute(mod_lock_stmt)).scalars().all())

    # 1. 捕获发布前完整快照（含规则、流程、受控概念与 Golden 回归基线），支持一键回退（PR11-DOM-002）
    prev_rules = list(
        (
            await db.execute(
                select(KbOntologyRule).where(
                    KbOntologyRule.tenant_id == tenant_id,
                    KbOntologyRule.kb_id == kb_id,
                    KbOntologyRule.system_to.is_(None),
                ),
            )
        )
        .scalars()
        .all(),
    )
    prev_procs = list(
        (
            await db.execute(
                select(KbOntologyProcess).where(
                    KbOntologyProcess.tenant_id == tenant_id,
                    KbOntologyProcess.kb_id == kb_id,
                ),
            )
        )
        .scalars()
        .all(),
    )
    prev_concepts = list(
        (
            await db.execute(
                select(KbConcept).where(
                    KbConcept.tenant_id == tenant_id,
                    KbConcept.kb_id == kb_id,
                ),
            )
        )
        .scalars()
        .all(),
    )
    prev_golden = list(
        (
            await db.execute(
                select(KbOntologyGoldenCase).where(
                    KbOntologyGoldenCase.tenant_id == tenant_id,
                    KbOntologyGoldenCase.kb_id == kb_id,
                ),
            )
        )
        .scalars()
        .all(),
    )

    snapshot_id = generate_uuid7()
    snapshot_payload = {
        "snapshot_id": snapshot_id,
        "audit_uid": audit_uid,
        "rules": [
            {
                "rule_uid": r.rule_uid,
                "review_status": r.review_status,
                "expression_ast_json": r.expression_ast_json,
                "except_if_json": list(r.except_if_json or []),
                "precedence": int(r.precedence or 0),
                "verdict_on_violation": r.verdict_on_violation,
            }
            for r in prev_rules
        ],
        "processes": [
            {
                "process_uid": p.process_uid,
                "review_status": p.review_status,
                "transitions_json": list(p.transitions_json or []),
                "revision": int(p.revision or 1),
            }
            for p in prev_procs
        ],
        "concepts": [
            {
                "concept_uid": c.concept_uid,
                "aliases_json": list(c.aliases_json or []),
                "review_status": c.review_status,
            }
            for c in prev_concepts
        ],
        "golden_case_uids": [g.case_uid for g in prev_golden if g.enabled],
    }

    await record_audit_log(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        domain="vocabulary",
        command="ONTOLOGY_SNAPSHOT",
        actor=actor_id,
        resource_type="ontology_snapshot",
        resource_uid=snapshot_id,
        before_state=snapshot_payload,
        auto_commit=False,
    )

    # 2. 原子应用补丁操作
    rules_by_uid = {r.rule_uid: r for r in prev_rules}
    procs_by_code = {p.process_code: p for p in prev_procs}
    concepts_by_label = {c.canonical_label: c for c in prev_concepts}
    enforced_rule_uids: list[str] = []
    blacklisted_fingerprints: list[str] = []

    for op in patch_ops:
        op_type = str(op.get("op") or "").strip()
        if op_type == "promote_rule_enforced":
            rule = rules_by_uid.get(str(op.get("rule_uid") or "").strip())
            if rule is not None:
                rule.review_status = OntologyReviewStatus.ENFORCED.value
                rule.touch()
                enforced_rule_uids.append(rule.rule_uid)
        elif op_type in {"update_rule", "add_rule_exception"}:
            rule = rules_by_uid.get(str(op.get("rule_uid") or "").strip())
            if rule is not None:
                if op.get("expression") is not None:
                    expr_str = str(op["expression"]).strip()
                    ok, err = validate_ast_expression(expr_str)
                    if not ok:
                        raise CustomException(status_code=422, detail=f"补丁表达式非法: {err}", custom_code=42242)
                    ast_dict = dict(rule.expression_ast_json) if isinstance(rule.expression_ast_json, dict) else {}
                    ast_dict["expr"] = expr_str
                    rule.expression_ast_json = ast_dict
                extra_exc = op.get("except_if")
                if isinstance(extra_exc, dict):
                    rule.except_if_json = [*list(rule.except_if_json or []), extra_exc]
                elif isinstance(extra_exc, list):
                    rule.except_if_json = [*list(rule.except_if_json or []), *(e for e in extra_exc if isinstance(e, dict))]
                if op.get("precedence") is not None:
                    rule.precedence = int(op["precedence"])
                if op.get("verdict_on_violation") is not None:
                    rule.verdict_on_violation = str(op["verdict_on_violation"])
                rule.review_status = str(op.get("review_status") or OntologyReviewStatus.ENFORCED.value)
                rule.touch()
                if rule.review_status == OntologyReviewStatus.ENFORCED.value:
                    enforced_rule_uids.append(rule.rule_uid)
        elif op_type == "reject_and_blacklist":
            rule = rules_by_uid.get(str(op.get("rule_uid") or "").strip())
            if rule is not None:
                rule.review_status = OntologyReviewStatus.REJECTED.value
                if not rule.source_clause_fingerprint:
                    rule.source_clause_fingerprint = compute_negative_fingerprint("rule", f"{rule.rule_code or rule.subject_ref}:rejected")
                blacklisted_fingerprints.append(str(rule.source_clause_fingerprint))
                rule.touch()
        elif op_type == "merge_synonym":
            canonical = str(op.get("canonical_label") or "").strip()
            raw_aliases = [str(a).strip() for a in (op.get("aliases") or []) if str(a).strip()]
            safe_aliases = [a for a in raw_aliases if a != canonical and not spec_diff_veto(canonical, a)]
            if canonical:
                existing_c: KbConcept | None = concepts_by_label.get(canonical)
                if existing_c is not None:
                    existing_c.aliases_json = list(dict.fromkeys([*(existing_c.aliases_json or []), *safe_aliases]))
                    existing_c.review_status = OntologyReviewStatus.ENFORCED.value
                    existing_c.touch()
        elif op_type == "update_process_transition":
            proc: KbOntologyProcess | None = procs_by_code.get(str(op.get("process_code") or "").strip())
            if proc is not None:
                if op.get("transitions") is not None:
                    proc.transitions_json = list(op["transitions"])
                proc.review_status = str(op.get("review_status") or OntologyReviewStatus.ENFORCED.value)
                proc.revision = int(proc.revision or 1) + 1
                proc.touch()

    # 3. 沉淀本次审计单为永久 Golden 回归用例
    new_case_uid: str | None = None
    if expected_verdict:
        created_case = await create_golden_case(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            process_code=audit_row.process_code,
            input_facts=dict(audit_row.facts_json or {}),
            expected_verdict=expected_verdict,
            proposed_action=audit_row.proposed_action,
            actor_role=audit_row.actor_role,
            source_audit_uid=audit_uid,
            expected_missing_slots=expected_missing_slots,
            auto_commit=False,
        )
        new_case_uid = str(created_case["case_uid"])

    # 4. 递增模块修订号并关闭异议单
    mod_row: KbOntologyModule | None = locked_modules[0] if locked_modules else None
    next_rev = 1
    if mod_row is not None:
        mod_row.revision = int(mod_row.revision or 1) + 1
        mod_row.review_status = OntologyReviewStatus.ENFORCED.value
        mod_row.touch()
        next_rev = int(mod_row.revision)

    audit_row.dispute_status = "RESOLVED"
    audit_row.touch()

    await db.commit()
    return {
        "published": True,
        "snapshot_id": snapshot_id,
        "module_revision": next_rev,
        "enforced_rule_uids": enforced_rule_uids,
        "blacklisted_fingerprints": blacklisted_fingerprints,
        "created_golden_case_uid": new_case_uid,
        "golden_report": report,
    }


async def rollback_ontology_snapshot(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    snapshot_id: str,
    actor_id: str = "admin",
) -> dict[str, Any]:
    """一键回滚至指定本体版本快照并同步恢复受控概念与 Golden 回归基线。"""
    conn = await db.connection()
    if conn.dialect.name == "postgresql":
        await db.execute(
            select(KbOntologyModule)
            .where(
                KbOntologyModule.tenant_id == tenant_id,
                KbOntologyModule.kb_id == kb_id,
            )
            .order_by(KbOntologyModule.id.asc())
            .with_for_update(),
        )

    snap_log = (
        await db.execute(
            select(KbAuditLog).where(
                KbAuditLog.tenant_id == tenant_id,
                KbAuditLog.kb_id == kb_id,
                KbAuditLog.command == "ONTOLOGY_SNAPSHOT",
                KbAuditLog.resource_uid == snapshot_id,
            ),
        )
    ).scalar_one_or_none()
    if snap_log is None or not isinstance(snap_log.before_state_json, dict):
        raise CustomException(status_code=404, detail=f"本体快照不存在: snapshot_id={snapshot_id}", custom_code=40447)

    detail = snap_log.before_state_json
    rule_snaps = list(detail.get("rules") or [])
    proc_snaps = list(detail.get("processes") or [])
    concept_snaps = list(detail.get("concepts") or [])

    rule_uids = [str(r["rule_uid"]) for r in rule_snaps if r.get("rule_uid")]
    rules_by_uid: dict[str, KbOntologyRule] = {}
    if rule_uids:
        rules_by_uid = {
            str(row.rule_uid): row
            for row in (
                await db.execute(
                    select(KbOntologyRule).where(
                        KbOntologyRule.tenant_id == tenant_id,
                        KbOntologyRule.kb_id == kb_id,
                        KbOntologyRule.rule_uid.in_(rule_uids),
                    ),
                )
            )
            .scalars()
            .all()
        }

    restored_rules = 0
    for r_snap in rule_snaps:
        rule_row = rules_by_uid.get(str(r_snap.get("rule_uid") or ""))
        if rule_row is None:
            continue
        target_status = r_snap["review_status"]
        target_ast = r_snap["expression_ast_json"]
        target_except = list(r_snap.get("except_if_json") or [])
        target_prec = int(r_snap.get("precedence") or 0)
        target_verdict = r_snap.get("verdict_on_violation") or OntologyVerifyVerdict.BLOCKED.value
        dirty = (
            rule_row.review_status != target_status
            or rule_row.expression_ast_json != target_ast
            or list(rule_row.except_if_json or []) != target_except
            or int(rule_row.precedence or 0) != target_prec
            or rule_row.verdict_on_violation != target_verdict
        )
        if dirty:
            rule_row.review_status = target_status
            rule_row.expression_ast_json = target_ast
            rule_row.except_if_json = target_except
            rule_row.precedence = target_prec
            rule_row.verdict_on_violation = target_verdict
            rule_row.touch()
            restored_rules += 1

    proc_uids = [str(p["process_uid"]) for p in proc_snaps if p.get("process_uid")]
    procs_by_uid: dict[str, KbOntologyProcess] = {}
    if proc_uids:
        procs_by_uid = {
            str(row.process_uid): row
            for row in (
                await db.execute(
                    select(KbOntologyProcess).where(
                        KbOntologyProcess.tenant_id == tenant_id,
                        KbOntologyProcess.kb_id == kb_id,
                        KbOntologyProcess.process_uid.in_(proc_uids),
                    ),
                )
            )
            .scalars()
            .all()
        }

    restored_procs = 0
    for p_snap in proc_snaps:
        proc_row: KbOntologyProcess | None = procs_by_uid.get(str(p_snap.get("process_uid") or ""))
        if proc_row is None:
            continue
        target_status = p_snap["review_status"]
        target_transitions = list(p_snap.get("transitions_json") or [])
        target_rev = int(p_snap.get("revision") or 1)
        dirty = (
            proc_row.review_status != target_status or list(proc_row.transitions_json or []) != target_transitions or int(proc_row.revision or 1) != target_rev
        )
        if dirty:
            proc_row.review_status = target_status
            proc_row.transitions_json = target_transitions
            proc_row.revision = target_rev
            proc_row.touch()
            restored_procs += 1

    concept_uids = [str(c["concept_uid"]) for c in concept_snaps if c.get("concept_uid")]
    concepts_by_uid: dict[str, KbConcept] = {}
    if concept_uids:
        concepts_by_uid = {
            str(row.concept_uid): row
            for row in (
                await db.execute(
                    select(KbConcept).where(
                        KbConcept.tenant_id == tenant_id,
                        KbConcept.kb_id == kb_id,
                        KbConcept.concept_uid.in_(concept_uids),
                    ),
                )
            )
            .scalars()
            .all()
        }

    restored_concepts = 0
    for c_snap in concept_snaps:
        concept_row = concepts_by_uid.get(str(c_snap.get("concept_uid") or ""))
        if concept_row is None:
            continue
        target_aliases = list(c_snap.get("aliases_json") or [])
        target_status = c_snap["review_status"]
        dirty = list(concept_row.aliases_json or []) != target_aliases or concept_row.review_status != target_status
        if dirty:
            concept_row.aliases_json = target_aliases
            concept_row.review_status = target_status
            concept_row.touch()
            restored_concepts += 1

    # 恢复 Golden 回归基线（仅保留快照时刻启用的 Golden 用例）
    baseline_golden_uids = set(detail.get("golden_case_uids") or [])
    all_golden = list(
        (
            await db.execute(
                select(KbOntologyGoldenCase).where(
                    KbOntologyGoldenCase.tenant_id == tenant_id,
                    KbOntologyGoldenCase.kb_id == kb_id,
                ),
            )
        )
        .scalars()
        .all(),
    )
    restored_golden = 0
    disabled_golden = 0
    for g in all_golden:
        should_enable = g.case_uid in baseline_golden_uids
        if g.enabled != should_enable:
            g.enabled = should_enable
            g.touch()
            if should_enable:
                restored_golden += 1
            else:
                disabled_golden += 1

    await record_audit_log(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        domain="vocabulary",
        command="ONTOLOGY_ROLLBACK",
        actor=actor_id,
        resource_type="ontology_snapshot",
        resource_uid=snapshot_id,
        after_state={
            "snapshot_id": snapshot_id,
            "restored_rules": restored_rules,
            "restored_processes": restored_procs,
            "restored_concepts": restored_concepts,
            "disabled_golden_cases": disabled_golden,
        },
        auto_commit=False,
    )
    await db.commit()
    return {
        "rolled_back": True,
        "snapshot_id": snapshot_id,
        "restored_rules": restored_rules,
        "restored_processes": restored_procs,
        "restored_concepts": restored_concepts,
        "restored_golden_cases": restored_golden,
        "disabled_golden_cases": disabled_golden,
    }


__all__ = [
    "bootstrap_document_ontology_advisory",
    "create_executable_rule",
    "create_golden_case",
    "dispute_ontology_audit",
    "list_executable_rules",
    "list_golden_cases",
    "list_ontology_audits",
    "list_ontology_links",
    "list_ontology_modules",
    "list_ontology_processes",
    "load_certified_terms_and_matched_processes",
    "propose_and_test_ontology_patch",
    "publish_ontology_patch",
    "resolve_visible_ontology_kb_ids",
    "rollback_ontology_snapshot",
    "upsert_ontology_link",
    "upsert_ontology_module",
    "upsert_ontology_process",
    "validate_table_query_against_ontology",
    "verify_process",
]
