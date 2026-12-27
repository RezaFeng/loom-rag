# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 18:35:00
# @Author  : yangyuexiong
# @File    : rules.py
"""可执行本体规则持久化与双时态闭合服务（vocabulary 域独占写 kb_ontology_rules）。"""

from datetime import datetime
from typing import Any, cast

from sqlalchemy import or_, select, update
from sqlalchemy.engine import CursorResult
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums import OntologyReviewStatus
from app.models.document import KbDocChunk
from app.models.ontology import KbOntologyProcess, KbOntologyRule
from app.ontology.quality_gate import compute_clause_fingerprint
from app.utils.uuid_tools import generate_uuid7


async def create_ontology_rule(
    db: AsyncSession,
    *,
    rule_uid: str,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    doc_version: int,
    build_uid: str,
    node_id: str | None,
    subject_ref: str,
    predicate: str,
    target_concept_uid: str,
    all_of_json: list[dict[str, Any]],
    except_if_json: list[dict[str, Any]],
    evidence_refs_json: list[str],
    review_status: str,
    valid_from: datetime | None,
    valid_to: datetime | None,
    system_from: datetime,
    system_to: datetime | None = None,
    module_code: str = "default",
    auto_commit: bool = False,
) -> KbOntologyRule:
    """在 vocabulary 域内创建并持久化单条可执行本体规则记录。"""
    rule = KbOntologyRule(
        rule_uid=rule_uid,
        tenant_id=tenant_id,
        kb_id=kb_id,
        module_code=module_code,
        doc_uid=doc_uid,
        doc_version=doc_version,
        build_uid=build_uid,
        node_id=node_id,
        subject_ref=subject_ref,
        predicate=predicate,
        target_concept_uid=target_concept_uid,
        all_of_json=all_of_json,
        except_if_json=except_if_json,
        evidence_refs_json=evidence_refs_json,
        review_status=review_status,
        valid_from=valid_from,
        valid_to=valid_to,
        system_from=system_from,
        system_to=system_to,
    )
    db.add(rule)
    await db.flush()
    if auto_commit:
        await db.commit()
        await db.refresh(rule)
    return rule


async def close_open_approved_rules(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    subject_ref: str,
    predicate: str,
    close_system_time: datetime,
    now_audit: datetime,
    now_epoch_ts: int,
    exclude_rule_uid: str | None = None,
) -> int:
    """按双时态闭合旧版已审核规则，置为 SUPERSEDED 并写入 system_to。"""
    stmt = (
        update(KbOntologyRule)
        .where(
            KbOntologyRule.tenant_id == tenant_id,
            KbOntologyRule.kb_id == kb_id,
            KbOntologyRule.subject_ref == subject_ref,
            KbOntologyRule.predicate == predicate,
            KbOntologyRule.review_status.in_(
                (
                    OntologyReviewStatus.APPROVED.value,
                    OntologyReviewStatus.ENFORCED.value,
                ),
            ),
            KbOntologyRule.system_to.is_(None),
            or_(KbOntologyRule.is_deleted.is_(None), KbOntologyRule.is_deleted == 0),
        )
        .values(
            review_status=OntologyReviewStatus.SUPERSEDED.value,
            system_to=close_system_time,
            update_time=now_audit,
            update_timestamp=now_epoch_ts,
        )
        .execution_options(synchronize_session="fetch")
    )
    if exclude_rule_uid is not None:
        stmt = stmt.where(KbOntologyRule.rule_uid != exclude_rule_uid)
    result = cast(CursorResult[Any], await db.execute(stmt))
    return int(result.rowcount or 0)


async def transition_rule_review_status(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    rule_uid: str,
    from_status: str,
    to_status: str,
    now_audit: datetime,
    now_epoch_ts: int,
    valid_from: datetime | None = None,
    valid_to: datetime | None = None,
    update_valid_window: bool = False,
    system_from: datetime | None = None,
    system_to: datetime | None = None,
) -> int:
    """CAS 原子推进本体规则审核状态及双时态时间窗口，返回影响行数。"""
    base_stmt = update(KbOntologyRule).where(
        KbOntologyRule.tenant_id == tenant_id,
        KbOntologyRule.kb_id == kb_id,
        KbOntologyRule.rule_uid == rule_uid,
        KbOntologyRule.review_status == from_status,
        or_(KbOntologyRule.is_deleted.is_(None), KbOntologyRule.is_deleted == 0),
    )
    if update_valid_window and system_from is not None:
        stmt = base_stmt.values(
            valid_from=valid_from,
            valid_to=valid_to,
            review_status=to_status,
            system_from=system_from,
            system_to=system_to,
            update_time=now_audit,
            update_timestamp=now_epoch_ts,
        ).execution_options(synchronize_session="fetch")
    else:
        stmt = base_stmt.values(
            review_status=to_status,
            system_to=system_to,
            update_time=now_audit,
            update_timestamp=now_epoch_ts,
        ).execution_options(synchronize_session="fetch")
    result = cast(CursorResult[Any], await db.execute(stmt))
    return int(result.rowcount or 0)


async def deactivate_rules_for_document(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    now_audit: datetime,
    now_epoch_ts: int,
    auto_commit: bool = False,
) -> int:
    """在文档删除或废止事务内按双时态闭合该文档衍生的全部有效本体规则与流程。"""
    active_statuses = (
        OntologyReviewStatus.ADVISORY.value,
        OntologyReviewStatus.ENFORCED.value,
        OntologyReviewStatus.CANDIDATE.value,
        OntologyReviewStatus.APPROVED.value,
    )
    stmt = (
        update(KbOntologyRule)
        .where(
            KbOntologyRule.tenant_id == tenant_id,
            KbOntologyRule.kb_id == kb_id,
            KbOntologyRule.doc_uid == doc_uid,
            KbOntologyRule.review_status.in_(active_statuses),
            KbOntologyRule.system_to.is_(None),
            or_(KbOntologyRule.is_deleted.is_(None), KbOntologyRule.is_deleted == 0),
        )
        .values(
            review_status=OntologyReviewStatus.SUPERSEDED.value,
            system_to=now_audit,
            update_time=now_audit,
            update_timestamp=now_epoch_ts,
        )
        .execution_options(synchronize_session="fetch")
    )
    result = cast(CursorResult[Any], await db.execute(stmt))

    proc_stmt = (
        update(KbOntologyProcess)
        .where(
            KbOntologyProcess.tenant_id == tenant_id,
            KbOntologyProcess.kb_id == kb_id,
            KbOntologyProcess.source_doc_uid == doc_uid,
            KbOntologyProcess.review_status.in_(active_statuses),
            or_(KbOntologyProcess.is_deleted.is_(None), KbOntologyProcess.is_deleted == 0),
        )
        .values(
            review_status=OntologyReviewStatus.SUPERSEDED.value,
            update_time=now_audit,
            update_timestamp=now_epoch_ts,
        )
        .execution_options(synchronize_session="fetch")
    )
    await db.execute(proc_stmt)

    await db.flush()
    if auto_commit:
        await db.commit()
    return int(result.rowcount or 0)


async def reconcile_rules_on_document_version_publish(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    new_doc_version: int,
    new_build_uid: str,
    now_audit: datetime,
    now_epoch_ts: int,
    clause_fingerprints: dict[str, str] | None = None,
) -> dict[str, Any]:
    """文档换版（v1 -> v2）时按条款正文指纹联动处理 ENFORCED 本体规则。

    - 未改动条款：自动继承 ENFORCED 规则至新版本与新构建；
    - 已改动条款：旧 ENFORCED 规则自动降级为 ADVISORY（打标 source_changed_pending_review）并生成 v2 ADVISORY 新草案。
    """
    existing_rules = list(
        (
            await db.execute(
                select(KbOntologyRule).where(
                    KbOntologyRule.tenant_id == tenant_id,
                    KbOntologyRule.kb_id == kb_id,
                    KbOntologyRule.doc_uid == doc_uid,
                    KbOntologyRule.doc_version < int(new_doc_version),
                    KbOntologyRule.review_status.in_(
                        (
                            OntologyReviewStatus.ENFORCED.value,
                            OntologyReviewStatus.APPROVED.value,
                        ),
                    ),
                    KbOntologyRule.system_to.is_(None),
                    or_(KbOntologyRule.is_deleted.is_(None), KbOntologyRule.is_deleted == 0),
                ),
            )
        )
        .scalars()
        .all(),
    )
    if not existing_rules:
        return {"inherited_rule_uids": [], "downgraded_rule_uids": [], "v2_draft_rule_uids": []}

    # 从新构建的切块中计算各条款指纹映射（支持按 node_id / heading_path / 内容指纹匹配）
    fp_by_key: dict[str, str] = dict(clause_fingerprints or {})
    all_new_fps: set[str] = set(fp_by_key.values())
    new_chunks = list(
        (
            await db.execute(
                select(KbDocChunk).where(
                    KbDocChunk.tenant_id == tenant_id,
                    KbDocChunk.kb_id == kb_id,
                    KbDocChunk.doc_uid == doc_uid,
                    KbDocChunk.build_uid == new_build_uid,
                ),
            )
        )
        .scalars()
        .all(),
    )
    for chunk in new_chunks:
        chunk_text = chunk.content_text or ""
        chunk_fp = compute_clause_fingerprint(chunk_text)
        all_new_fps.add(chunk_fp)
        for line in chunk_text.splitlines():
            cleaned_line = line.strip()
            if len(cleaned_line) >= 8:
                all_new_fps.add(compute_clause_fingerprint(cleaned_line))
        if chunk.node_id:
            fp_by_key.setdefault(str(chunk.node_id), chunk_fp)
        if chunk.heading_path:
            fp_by_key.setdefault(str(chunk.heading_path), chunk_fp)

    inherited: list[str] = []
    downgraded: list[str] = []
    v2_drafts: list[str] = []

    for rule in existing_rules:
        old_fp = str(rule.source_clause_fingerprint or "").strip()
        # 传统 APPROVED 适用性断言未登记条款指纹时绑定原版本，不盲目跨版本自动继承
        if rule.review_status == OntologyReviewStatus.APPROVED.value and not old_fp:
            continue
        matched_new_fp: str | None = None
        if rule.node_id and str(rule.node_id) in fp_by_key:
            matched_new_fp = fp_by_key[str(rule.node_id)]
        elif rule.subject_ref and str(rule.subject_ref) in fp_by_key:
            matched_new_fp = fp_by_key[str(rule.subject_ref)]

        # 未记录指纹的历史规则在无法检测差异时保守继承
        clause_unchanged = (matched_new_fp == old_fp if matched_new_fp is not None else old_fp in all_new_fps) if old_fp else True

        if clause_unchanged:
            rule.doc_version = int(new_doc_version)
            rule.build_uid = new_build_uid
            rule.update_time = now_audit
            rule.update_timestamp = now_epoch_ts
            inherited.append(rule.rule_uid)
        else:
            # 条款已发生实质变更：旧 ENFORCED 自动降级为 ADVISORY 待复核，并生成 v2 ADVISORY 新草案
            ast_meta = dict(rule.expression_ast_json) if isinstance(rule.expression_ast_json, dict) else {}
            ast_meta["source_changed_pending_review"] = True
            ast_meta["superseded_by_doc_version"] = int(new_doc_version)
            rule.review_status = OntologyReviewStatus.ADVISORY.value
            rule.expression_ast_json = ast_meta
            rule.update_time = now_audit
            rule.update_timestamp = now_epoch_ts
            downgraded.append(rule.rule_uid)

            draft_uid = generate_uuid7()
            draft_ast = dict(rule.expression_ast_json) if isinstance(rule.expression_ast_json, dict) else {}
            draft_ast.pop("source_changed_pending_review", None)
            draft_ast["draft_from_rule_uid"] = rule.rule_uid
            draft_ast["source_version_change"] = f"v{int(rule.doc_version)}->v{int(new_doc_version)}"
            draft_rule = KbOntologyRule(
                rule_uid=draft_uid,
                tenant_id=rule.tenant_id,
                kb_id=rule.kb_id,
                module_code=rule.module_code,
                process_code=rule.process_code,
                rule_code=f"{rule.rule_code or rule.rule_uid}_v{int(new_doc_version)}_draft"[:128],
                doc_uid=rule.doc_uid,
                doc_version=int(new_doc_version),
                build_uid=new_build_uid,
                node_id=rule.node_id,
                subject_ref=rule.subject_ref,
                predicate=rule.predicate,
                target_concept_uid=rule.target_concept_uid,
                expression_ast_json=draft_ast,
                all_of_json=list(rule.all_of_json or []),
                except_if_json=list(rule.except_if_json or []),
                evidence_refs_json=list(rule.evidence_refs_json or []),
                precedence=int(rule.precedence or 0),
                overrides_rule_uid=rule.overrides_rule_uid,
                verdict_on_violation=rule.verdict_on_violation,
                source_clause_fingerprint=matched_new_fp,
                review_status=OntologyReviewStatus.ADVISORY.value,
                valid_from=rule.valid_from,
                valid_to=rule.valid_to,
                system_from=now_audit,
                system_to=None,
                is_deleted=0,
                status=1,
            )
            db.add(draft_rule)
            v2_drafts.append(draft_uid)

    await db.flush()
    return {
        "inherited_rule_uids": inherited,
        "downgraded_rule_uids": downgraded,
        "v2_draft_rule_uids": v2_drafts,
    }
