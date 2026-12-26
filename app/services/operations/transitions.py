# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 19:30:00
# @Author  : yangyuexiong
# @File    : transitions.py
"""运行治理域受审计重放命令（operations 域协调 publication 与 access 单事务提交）。"""

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums import OutboxTargetStatus, TransitionConflictKind
from app.core.transitions import (
    Clock,
    TransitionConflictError,
    TransitionResult,
    default_clock,
)
from app.models.outbox import KbOutboxEvent
from app.services.access.service import record_audit_log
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


__all__ = [
    "replay_dead_outbox_target",
]
