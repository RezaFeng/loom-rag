# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 19:30:00
# @Author  : yangyuexiong
# @File    : transitions.py
"""运行治理域受审计重放命令（operations 域协调 publication 与 access 单事务提交）。"""

from collections.abc import Collection
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums import OutboxTargetStatus, TransitionConflictKind
from app.core.transitions import (
    Clock,
    TransitionConflictError,
    TransitionResult,
    default_clock,
)
from app.models.access import KbAuditLog
from app.models.document import KbIngestRun
from app.models.outbox import KbOutboxEvent
from app.services.access.service import record_audit_log
from app.services.ingestion.transitions import create_manual_retry_run
from app.services.publication.mutations import reopen_dead_outbox_target_in_tx


async def replay_dead_outbox_target(
    db: AsyncSession,
    *,
    tenant_id: str,
    actor: str,
    is_admin: bool,
    reason: str,
    idempotency_key: str,
    event_id: int | None = None,
    dedup_key: str | None = None,
    trace_id: str | None = None,
    clock: Clock = default_clock,
    auto_commit: bool = True,
) -> TransitionResult[KbOutboxEvent]:
    """受审计地将 DEAD 态发件箱目标重开为 PENDING，DELIVERED 终态严禁重开。"""
    cleaned_actor = actor.strip()
    cleaned_reason = reason.strip()
    cleaned_key = idempotency_key.strip()

    if not is_admin or not cleaned_actor:
        raise TransitionConflictError(
            detail="重放死信发件箱目标需要管理员权限与有效操作人标识",
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            status_code=403,
            custom_code=40302,
            error_code="ADMIN_PERMISSION_REQUIRED",
            stage="replay_dead_outbox_target",
            retryable=False,
            trace_id=trace_id,
        )
    if not cleaned_reason:
        raise TransitionConflictError(
            detail="重放死信发件箱目标必须提供非空审计理由",
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            status_code=400,
            custom_code=40021,
            error_code="AUDIT_REASON_REQUIRED",
            stage="replay_dead_outbox_target",
            retryable=False,
            trace_id=trace_id,
        )
    if not cleaned_key:
        raise TransitionConflictError(
            detail="重放死信发件箱目标必须提供非空幂等键 idempotency_key",
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            status_code=400,
            custom_code=40022,
            error_code="IDEMPOTENCY_KEY_REQUIRED",
            stage="replay_dead_outbox_target",
            retryable=False,
            trace_id=trace_id,
        )

    reopen_result = await reopen_dead_outbox_target_in_tx(
        db,
        tenant_id=tenant_id,
        event_id=event_id,
        dedup_key=dedup_key,
        actor=cleaned_actor,
        reason=cleaned_reason,
        idempotency_key=cleaned_key,
        trace_id=trace_id,
        clock=clock,
        auto_commit=False,
    )
    if reopen_result.conflict_kind == TransitionConflictKind.REPLAY_IDEMPOTENT:
        return reopen_result
    if not reopen_result.applied or reopen_result.data is None:
        if auto_commit:
            await db.rollback()
        raise TransitionConflictError(
            detail=f"发件箱目标不允许重放: reason={reopen_result.reason}",
            conflict_kind=reopen_result.conflict_kind or TransitionConflictKind.STATE_CONFLICT,
            status_code=409,
            custom_code=40940,
            error_code=reopen_result.error_code or "OUTBOX_REPLAY_CONFLICT",
            stage="replay_dead_outbox_target",
            retryable=reopen_result.retryable,
            trace_id=trace_id,
        )

    event = reopen_result.data
    await record_audit_log(
        db,
        tenant_id=tenant_id,
        kb_id=event.kb_id,
        domain="operations",
        command="replay_dead_outbox_target",
        actor=cleaned_actor,
        resource_type="outbox_event",
        resource_uid=str(event.id),
        idempotency_key=cleaned_key,
        before_state={
            "target_status": OutboxTargetStatus.DEAD.value,
            "dedup_key": event.dedup_key,
        },
        after_state={
            "target_status": OutboxTargetStatus.PENDING.value,
            "dedup_key": event.dedup_key,
            "retry_count": int(event.retry_count),
        },
        reason=cleaned_reason,
        trace_id=trace_id,
        auto_commit=False,
    )

    if auto_commit:
        await db.commit()
    return reopen_result


async def _find_latest_audit_uid(
    db: AsyncSession,
    *,
    tenant_id: str,
    command: str,
    resource_uid: str,
    idempotency_key: str | None = None,
) -> str | None:
    """查询对应受审计运维命令最近写入的审计日志 audit_uid。"""
    stmt = (
        select(KbAuditLog.audit_uid)
        .where(
            KbAuditLog.tenant_id == tenant_id,
            KbAuditLog.command == command,
            KbAuditLog.resource_uid == resource_uid,
        )
        .order_by(KbAuditLog.id.desc())
        .limit(1)
    )
    if idempotency_key:
        stmt = (
            select(KbAuditLog.audit_uid)
            .where(
                KbAuditLog.tenant_id == tenant_id,
                KbAuditLog.command == command,
                KbAuditLog.resource_uid == resource_uid,
                KbAuditLog.idempotency_key == idempotency_key,
            )
            .order_by(KbAuditLog.id.desc())
            .limit(1)
        )
    return (await db.execute(stmt)).scalar_one_or_none()


async def replay_outbox_event_by_operator(
    db: AsyncSession,
    *,
    tenant_id: str,
    authorized_kb_ids: Collection[str],
    event_id: int,
    actor: str,
    is_admin: bool,
    reason: str,
    idempotency_key: str,
    trace_id: str | None = None,
    clock: Clock = default_clock,
) -> dict[str, Any]:
    """运维角色受审计重放指定死信发件箱事件，返回幂等标志与审计追踪标识。"""
    if not is_admin:
        raise CustomException(
            status_code=403,
            detail="重放死信发件箱事件需要管理员或运维角色（admin/operator）",
            custom_code=40302,
        )
    existing = (
        await db.execute(
            select(KbOutboxEvent).where(
                KbOutboxEvent.tenant_id == tenant_id,
                KbOutboxEvent.id == int(event_id),
            ),
        )
    ).scalar_one_or_none()
    if existing is None:
        raise CustomException(
            status_code=404,
            detail=f"发件箱事件不存在: event_id={event_id}",
            custom_code=40425,
        )
    if "*" not in authorized_kb_ids and existing.kb_id not in authorized_kb_ids:
        raise CustomException(
            status_code=403,
            detail="当前凭证未获该发件箱事件所属知识库的运维授权",
            custom_code=40301,
        )

    result = await replay_dead_outbox_target(
        db,
        tenant_id=tenant_id,
        actor=actor,
        is_admin=is_admin,
        reason=reason,
        idempotency_key=idempotency_key,
        event_id=int(event_id),
        trace_id=trace_id,
        clock=clock,
        auto_commit=True,
    )
    event = result.data or existing
    idempotent_hit = result.conflict_kind == TransitionConflictKind.REPLAY_IDEMPOTENT
    audit_uid = await _find_latest_audit_uid(
        db,
        tenant_id=tenant_id,
        command="replay_dead_outbox_target",
        resource_uid=str(event.id),
        idempotency_key=idempotency_key.strip(),
    )
    return {
        "event_id": int(event.id),
        "kb_id": event.kb_id,
        "doc_uid": event.doc_uid,
        "dedup_key": event.dedup_key,
        "target_status": str(event.target_status),
        "idempotent_hit": idempotent_hit,
        "operator": actor.strip(),
        "reason": reason.strip(),
        "audit_id": audit_uid,
    }


async def retry_ingest_run_by_operator(
    db: AsyncSession,
    *,
    tenant_id: str,
    authorized_kb_ids: Collection[str],
    run_uid: str,
    actor: str,
    is_admin: bool,
    reason: str,
    idempotency_key: str,
    trace_id: str | None = None,
    clock: Clock = default_clock,
) -> dict[str, Any]:
    """运维角色受审计重试失败/隔离/取消入库任务，创建关联新 run_uid 并返回审计追踪标识。"""
    cleaned_actor = actor.strip()
    cleaned_reason = reason.strip()
    cleaned_key = idempotency_key.strip()
    if not is_admin or not cleaned_actor:
        raise CustomException(
            status_code=403,
            detail="重试入库任务需要管理员或运维角色（admin/operator）",
            custom_code=40302,
        )
    if not cleaned_reason:
        raise CustomException(
            status_code=400,
            detail="重试入库任务必须提供非空审计理由",
            custom_code=40021,
        )
    if not cleaned_key:
        raise CustomException(
            status_code=400,
            detail="重试入库任务必须提供非空幂等键 idempotency_key",
            custom_code=40022,
        )

    orig_run = (
        await db.execute(
            select(KbIngestRun).where(
                KbIngestRun.tenant_id == tenant_id,
                KbIngestRun.run_uid == run_uid,
            ),
        )
    ).scalar_one_or_none()
    if orig_run is None:
        raise CustomException(
            status_code=404,
            detail=f"原入库任务不存在: run_uid={run_uid}",
            custom_code=40420,
        )
    if "*" not in authorized_kb_ids and orig_run.kb_id not in authorized_kb_ids:
        raise CustomException(
            status_code=403,
            detail="当前凭证未获该任务所属知识库的运维授权",
            custom_code=40301,
        )

    result = await create_manual_retry_run(
        db,
        tenant_id=tenant_id,
        kb_id=orig_run.kb_id,
        parent_run_uid=orig_run.run_uid,
        actor=cleaned_actor,
        reason=cleaned_reason,
        idempotency_key=cleaned_key,
        trace_id=trace_id,
        clock=clock,
        auto_commit=True,
    )
    new_run = result.data
    if new_run is None:
        raise CustomException(
            status_code=409,
            detail=f"任务重试失败: run_uid={run_uid}",
            custom_code=40923,
        )
    idempotent_hit = result.conflict_kind == TransitionConflictKind.REPLAY_IDEMPOTENT
    audit_uid = await _find_latest_audit_uid(
        db,
        tenant_id=tenant_id,
        command="create_manual_retry_run",
        resource_uid=new_run.run_uid,
        idempotency_key=cleaned_key,
    )
    return {
        "original_run_uid": orig_run.run_uid,
        "new_run_uid": new_run.run_uid,
        "doc_uid": new_run.doc_uid,
        "doc_version": int(new_run.doc_version),
        "kb_id": new_run.kb_id,
        "run_status": str(new_run.run_status),
        "idempotent_hit": idempotent_hit,
        "operator": cleaned_actor,
        "reason": cleaned_reason,
        "audit_id": audit_uid,
    }


__all__ = [
    "replay_dead_outbox_target",
    "replay_outbox_event_by_operator",
    "retry_ingest_run_by_operator",
]
