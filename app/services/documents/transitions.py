# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 19:28:00
# @Author  : yangyuexiong
# @File    : transitions.py
"""文档与版本域核心状态转换命令（documents 域协调 publication、vocabulary 与 access 单事务提交）。"""

from dataclasses import dataclass
from datetime import date
from typing import Any, cast

from sqlalchemy import select, update
from sqlalchemy.engine import CursorResult
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.domain_contracts import STATE_MACHINES
from app.core.enums import (
    DocumentLifecycleStatus,
    OutboxEventType,
    TransitionConflictKind,
)
from app.core.transitions import (
    Clock,
    TransitionConflictError,
    TransitionResult,
    default_clock,
    normalize_clock_time,
)
from app.models.document import KbDocument
from app.services.access.service import record_audit_log
from app.services.documents.mutations import (
    LineageEvaluation,
    SourceVersionRegistration,
    apply_lifecycle_transition,
    evaluate_supersession_and_lineage,
    record_supersession_and_cascade_amends_in_tx,
    register_source_version,
)
from app.services.publication.mutations import (
    enqueue_outbox_event_in_tx,
    revoke_active_pointers_for_document,
)
from app.services.vocabulary.rules import deactivate_rules_for_document


async def _is_postgresql(db: AsyncSession) -> bool:
    """判断当前会话底层方言是否为 PostgreSQL。"""
    connection = await db.connection()
    return connection.dialect.name == "postgresql"


@dataclass(frozen=True, slots=True)
class DeleteOrAbolishResult:
    """文档删除或废止命令执行结果快照。"""

    doc_uid: str
    previous_lifecycle_status: str
    lifecycle_status: str
    revision: int
    revoked_build_uids: tuple[str, ...]
    cascaded_doc_uids: tuple[str, ...]
    deactivated_rule_count: int
    cleanup_outbox_dedup_key: str | None


async def delete_or_abolish_document(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    target_status: DocumentLifecycleStatus,
    actor: str,
    is_admin: bool,
    reason: str,
    expected_revision: int | None = None,
    superseded_by_doc_uid: str | None = None,
    effective_date: date | None = None,
    idempotency_key: str | None = None,
    trace_id: str | None = None,
    clock: Clock = default_clock,
    auto_commit: bool = True,
) -> TransitionResult[DeleteOrAbolishResult]:
    """受审计地删除或废止文档：同事务撤销全代际生效指针、级联修订单、停用本体规则、登记清理事件与审计日志。"""
    cleaned_actor = actor.strip()
    cleaned_reason = reason.strip()
    if not is_admin or not cleaned_actor:
        raise TransitionConflictError(
            detail="执行文档删除或废止命令需要管理员权限与有效操作人标识",
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            status_code=403,
            custom_code=40301,
            error_code="ADMIN_PERMISSION_REQUIRED",
            stage="delete_or_abolish_document",
            retryable=False,
            trace_id=trace_id,
        )
    if not cleaned_reason:
        raise TransitionConflictError(
            detail="执行文档删除或废止命令必须提供非空审计理由",
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            status_code=400,
            custom_code=40011,
            error_code="AUDIT_REASON_REQUIRED",
            stage="delete_or_abolish_document",
            retryable=False,
            trace_id=trace_id,
        )
    if target_status not in {DocumentLifecycleStatus.DELETED, DocumentLifecycleStatus.ABOLISHED}:
        raise TransitionConflictError(
            detail=f"delete_or_abolish_document 仅支持目标状态 DELETED 或 ABOLISHED，当前: {target_status.value}",
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            status_code=400,
            custom_code=40012,
            error_code="INVALID_DELETE_ABOLISH_TARGET",
            stage="delete_or_abolish_document",
            retryable=False,
            trace_id=trace_id,
        )

    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())
    is_pg = await _is_postgresql(db)

    stmt = select(KbDocument).where(
        KbDocument.tenant_id == tenant_id,
        KbDocument.kb_id == kb_id,
        KbDocument.doc_uid == doc_uid,
    )
    if is_pg:
        stmt = stmt.with_for_update()
    doc = (await db.execute(stmt)).scalar_one_or_none()
    if doc is None:
        raise TransitionConflictError(
            detail=f"文档不存在: doc_uid={doc_uid}",
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            status_code=404,
            custom_code=40401,
            error_code="DOC_NOT_FOUND",
            stage="delete_or_abolish_document",
            retryable=False,
            trace_id=trace_id,
        )

    current_status = str(doc.lifecycle_status)
    current_revision = int(doc.revision)
    target_value = target_status.value

    if current_status == target_value and (expected_revision is None or current_revision == int(expected_revision)):
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.REPLAY_IDEMPOTENT,
            reason="already_deleted_or_abolished",
            trace_id=trace_id,
            data=DeleteOrAbolishResult(
                doc_uid=doc.doc_uid,
                previous_lifecycle_status=current_status,
                lifecycle_status=current_status,
                revision=current_revision,
                revoked_build_uids=(),
                cascaded_doc_uids=(),
                deactivated_rule_count=0,
                cleanup_outbox_dedup_key=None,
            ),
        )

    if expected_revision is not None and current_revision != int(expected_revision):
        raise TransitionConflictError(
            detail=f"文档修订号冲突: doc_uid={doc_uid}, expected={expected_revision}, actual={current_revision}",
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            status_code=409,
            custom_code=40912,
            error_code="DOC_REVISION_CONFLICT",
            stage="delete_or_abolish_document",
            retryable=True,
            trace_id=trace_id,
        )

    machine = STATE_MACHINES["document_lifecycle"]
    if not machine.is_valid_transition(current_status, target_value):
        raise TransitionConflictError(
            detail=f"文档生命周期禁止转换: {current_status} -> {target_value}",
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            status_code=409,
            custom_code=40913,
            error_code="DOC_LIFECYCLE_FORBIDDEN",
            stage="delete_or_abolish_document",
            retryable=False,
            trace_id=trace_id,
        )

    next_revision = current_revision + 1
    next_active_version = 0 if target_status == DocumentLifecycleStatus.DELETED else int(doc.active_version)
    next_superseded_by = superseded_by_doc_uid if superseded_by_doc_uid is not None else doc.superseded_by_doc_uid

    cas_stmt = (
        update(KbDocument)
        .where(
            KbDocument.tenant_id == tenant_id,
            KbDocument.kb_id == kb_id,
            KbDocument.doc_uid == doc_uid,
            KbDocument.lifecycle_status == current_status,
            KbDocument.revision == current_revision,
        )
        .values(
            lifecycle_status=target_value,
            active_version=next_active_version,
            superseded_by_doc_uid=next_superseded_by,
            revision=next_revision,
            update_time=now,
            update_timestamp=now_ts,
        )
        .execution_options(synchronize_session="fetch")
    )
    cas_result = cast(CursorResult[Any], await db.execute(cas_stmt))
    if (cas_result.rowcount or 0) != 1:
        if auto_commit:
            await db.rollback()
        raise TransitionConflictError(
            detail=f"文档删除或废止 CAS 竞争失败: doc_uid={doc_uid}",
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            status_code=409,
            custom_code=40912,
            error_code="DOC_LIFECYCLE_CAS_CONFLICT",
            stage="delete_or_abolish_document",
            retryable=True,
            trace_id=trace_id,
        )

    cascaded_doc_uids = await record_supersession_and_cascade_amends_in_tx(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=doc_uid,
        superseded_by_doc_uid=superseded_by_doc_uid if target_status == DocumentLifecycleStatus.ABOLISHED else None,
        effective_date=effective_date,
        deactivate_rules=False,
        clock=clock,
    )

    revoked_builds = await revoke_active_pointers_for_document(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=doc_uid,
        clock=clock,
        auto_commit=False,
    )
    for cascaded_uid in cascaded_doc_uids:
        await revoke_active_pointers_for_document(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=cascaded_uid,
            clock=clock,
            auto_commit=False,
        )

    deactivated_rules = await deactivate_rules_for_document(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=doc_uid,
        now_audit=now,
        now_epoch_ts=now_ts,
        auto_commit=False,
    )
    for cascaded_uid in cascaded_doc_uids:
        deactivated_rules += await deactivate_rules_for_document(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=cascaded_uid,
            now_audit=now,
            now_epoch_ts=now_ts,
            auto_commit=False,
        )

    cleanup_dedup_key = f"cleanup:{tenant_id}:{kb_id}:{doc_uid}:{target_value}:rev:{next_revision}"
    event_type = OutboxEventType.DELETE_VERSION if target_status == DocumentLifecycleStatus.DELETED else OutboxEventType.STATUS_SWITCH
    await enqueue_outbox_event_in_tx(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=doc_uid,
        doc_version=int(doc.latest_version),
        build_uid=revoked_builds[0] if revoked_builds else None,
        event_type=event_type,
        dedup_key=cleanup_dedup_key,
        payload_json={
            "action": "delete_or_abolish_document",
            "doc_uid": doc_uid,
            "target_status": target_value,
            "superseded_by_doc_uid": next_superseded_by,
            "revoked_build_uids": revoked_builds,
            "cascaded_doc_uids": cascaded_doc_uids,
            "trace_id": trace_id,
        },
        clock=clock,
        auto_commit=False,
    )

    await record_audit_log(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        domain="documents",
        command="delete_or_abolish_document",
        actor=cleaned_actor,
        resource_type="document",
        resource_uid=doc_uid,
        idempotency_key=idempotency_key,
        before_state={
            "lifecycle_status": current_status,
            "active_version": int(doc.active_version),
            "revision": current_revision,
        },
        after_state={
            "lifecycle_status": target_value,
            "active_version": next_active_version,
            "superseded_by_doc_uid": next_superseded_by,
            "revision": next_revision,
            "revoked_build_uids": revoked_builds,
            "cascaded_doc_uids": cascaded_doc_uids,
            "deactivated_rule_count": deactivated_rules,
        },
        reason=cleaned_reason,
        trace_id=trace_id,
        auto_commit=False,
    )

    if auto_commit:
        await db.commit()

    return TransitionResult(
        applied=True,
        reason="document_deleted_or_abolished",
        trace_id=trace_id,
        data=DeleteOrAbolishResult(
            doc_uid=doc_uid,
            previous_lifecycle_status=current_status,
            lifecycle_status=target_value,
            revision=next_revision,
            revoked_build_uids=tuple(revoked_builds),
            cascaded_doc_uids=tuple(cascaded_doc_uids),
            deactivated_rule_count=deactivated_rules,
            cleanup_outbox_dedup_key=cleanup_dedup_key,
        ),
    )


__all__ = [
    "DeleteOrAbolishResult",
    "LineageEvaluation",
    "SourceVersionRegistration",
    "apply_lifecycle_transition",
    "delete_or_abolish_document",
    "evaluate_supersession_and_lineage",
    "register_source_version",
]
