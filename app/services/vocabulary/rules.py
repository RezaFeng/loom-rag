# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 18:35:00
# @Author  : yangyuexiong
# @File    : rules.py
"""可执行本体规则持久化与双时态闭合服务（vocabulary 域独占写 kb_ontology_rules）。"""

from datetime import datetime
from typing import Any, cast

from sqlalchemy import or_, update
from sqlalchemy.engine import CursorResult
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums import OntologyReviewStatus
from app.models.ontology import KbOntologyRule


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
            KbOntologyRule.review_status == OntologyReviewStatus.APPROVED.value,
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
    """在文档删除或废止事务内按双时态闭合该文档衍生的全部有效本体规则。"""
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
    await db.flush()
    if auto_commit:
        await db.commit()
    return int(result.rowcount or 0)
