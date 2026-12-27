# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 19:22:00
# @Author  : yangyuexiong
# @File    : mutations.py
"""构建与发布域原子单域写原语（publication 域独占写 kb_doc_builds、kb_active_pointers 与 kb_outbox_events）。"""

import hashlib
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, cast

from sqlalchemy import delete, or_, select, update
from sqlalchemy.engine import CursorResult
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.domain_contracts import STATE_MACHINES, UNRELEASED_BUILD_STATES
from app.core.enums import (
    BuildStatus,
    OutboxEventType,
    OutboxTargetStatus,
    TransitionConflictKind,
)
from app.core.transitions import (
    Clock,
    TransitionResult,
    default_clock,
    normalize_clock_time,
)
from app.models.document import (
    KbActivePointer,
    KbDocBuild,
    KbDocChunk,
    KbDocTree,
)
from app.models.outbox import KbOutboxEvent
from app.models.taxonomy import KbTableMeta
from app.utils.uuid_tools import deterministic_uuid5, generate_uuid7


async def _is_postgresql(db: AsyncSession) -> bool:
    """判断当前会话底层方言是否为 PostgreSQL。"""
    connection = await db.connection()
    return connection.dialect.name == "postgresql"


async def allocate_staging_build(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    doc_version: int,
    generation: int,
    run_uid: str,
    run_epoch: int,
    release_code: str,
    raw_object_key: str,
    build_uid: str | None = None,
    clock: Clock = default_clock,
    auto_commit: bool = False,
) -> KbDocBuild:
    """在 Worker 认领任务时分配全新的 STAGING 隔离构建记录。"""
    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())
    build = KbDocBuild(
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=doc_uid,
        doc_version=doc_version,
        generation=generation,
        build_uid=build_uid or generate_uuid7(),
        run_uid=run_uid,
        run_epoch=run_epoch,
        release_code=release_code,
        build_status=BuildStatus.STAGING.value,
        raw_object_key=raw_object_key,
        docpack_object_key=None,
        chunk_count=0,
        manifest_json={},
        create_time=now,
        update_time=now,
        create_timestamp=now_ts,
        update_timestamp=now_ts,
        is_deleted=0,
        status=1,
    )
    db.add(build)
    await db.flush()
    if auto_commit:
        await db.commit()
    return build


async def mark_build_indexing(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    build_uid: str,
    run_uid: str,
    run_epoch: int,
    chunk_count: int = 0,
    manifest_json: dict[str, Any] | None = None,
    docpack_object_key: str | None = None,
    trace_id: str | None = None,
    clock: Clock = default_clock,
    auto_commit: bool = False,
) -> TransitionResult[KbDocBuild]:
    """将 STAGING 状态的隔离构建通过 CAS 推进为 INDEXING 状态。"""
    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())
    cas_stmt = (
        update(KbDocBuild)
        .where(
            KbDocBuild.tenant_id == tenant_id,
            KbDocBuild.kb_id == kb_id,
            KbDocBuild.build_uid == build_uid,
            KbDocBuild.run_uid == run_uid,
            KbDocBuild.run_epoch == run_epoch,
            KbDocBuild.build_status == BuildStatus.STAGING.value,
        )
        .values(
            build_status=BuildStatus.INDEXING.value,
            chunk_count=chunk_count,
            manifest_json=dict(manifest_json or {}),
            docpack_object_key=docpack_object_key,
            update_time=now,
            update_timestamp=now_ts,
        )
        .execution_options(synchronize_session="fetch")
    )
    result = cast(CursorResult[Any], await db.execute(cas_stmt))
    if (result.rowcount or 0) != 1:
        existing = (
            await db.execute(
                select(KbDocBuild).where(
                    KbDocBuild.tenant_id == tenant_id,
                    KbDocBuild.kb_id == kb_id,
                    KbDocBuild.build_uid == build_uid,
                ),
            )
        ).scalar_one_or_none()
        if (
            existing is not None
            and existing.build_status == BuildStatus.INDEXING.value
            and existing.run_uid == run_uid
            and int(existing.run_epoch) == run_epoch
        ):
            return TransitionResult(
                applied=False,
                conflict_kind=TransitionConflictKind.REPLAY_IDEMPOTENT,
                reason="already_indexing",
                trace_id=trace_id,
                data=existing,
            )
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason="build_not_staging",
            error_code="BUILD_NOT_STAGING",
            stage="indexing",
            retryable=False,
            trace_id=trace_id,
            data=existing,
        )

    await db.flush()
    if auto_commit:
        await db.commit()
    updated = (
        await db.execute(
            select(KbDocBuild).where(
                KbDocBuild.tenant_id == tenant_id,
                KbDocBuild.kb_id == kb_id,
                KbDocBuild.build_uid == build_uid,
            ),
        )
    ).scalar_one()
    return TransitionResult(
        applied=True,
        reason="build_indexing",
        trace_id=trace_id,
        data=updated,
    )


async def discard_unreleased_build(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    build_uid: str,
    clock: Clock = default_clock,
    auto_commit: bool = False,
) -> bool:
    """将尚未发布的隔离构建（STAGING/INDEXING/VERIFIED）置为 DISCARDED；绝不影响 PUBLISHED 或 RETIRED 构建。"""
    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())
    cas_stmt = (
        update(KbDocBuild)
        .where(
            KbDocBuild.tenant_id == tenant_id,
            KbDocBuild.kb_id == kb_id,
            KbDocBuild.build_uid == build_uid,
            KbDocBuild.build_status.in_(tuple(UNRELEASED_BUILD_STATES)),
        )
        .values(
            build_status=BuildStatus.DISCARDED.value,
            update_time=now,
            update_timestamp=now_ts,
        )
        .execution_options(synchronize_session="fetch")
    )
    result = cast(CursorResult[Any], await db.execute(cas_stmt))
    await db.flush()
    if auto_commit:
        await db.commit()
    return (result.rowcount or 0) == 1


async def enqueue_outbox_event_in_tx(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    doc_version: int,
    event_type: OutboxEventType | str,
    dedup_key: str,
    payload_json: dict[str, Any],
    build_uid: str | None = None,
    target_mask: int = 1,
    clock: Clock = default_clock,
    auto_commit: bool = False,
) -> tuple[KbOutboxEvent, bool]:
    """在当前业务事务内按 dedup_key 幂等登记发件箱事件，返回 (事件记录, 是否新建)。"""
    existing = (
        await db.execute(
            select(KbOutboxEvent).where(KbOutboxEvent.dedup_key == dedup_key),
        )
    ).scalar_one_or_none()
    if existing is not None:
        return existing, False

    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())
    event_type_value = event_type.value if isinstance(event_type, OutboxEventType) else str(event_type)
    event = KbOutboxEvent(
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=doc_uid,
        doc_version=doc_version,
        build_uid=build_uid,
        dedup_key=dedup_key,
        event_type=event_type_value,
        payload_json=dict(payload_json),
        target_mask=target_mask,
        done_mask=0,
        target_status=OutboxTargetStatus.PENDING.value,
        locked_until=None,
        next_retry_at=None,
        retry_count=0,
        last_error=None,
        create_time=now,
        update_time=now,
        create_timestamp=now_ts,
        update_timestamp=now_ts,
        is_deleted=0,
        status=1,
    )
    try:
        async with db.begin_nested():
            db.add(event)
            await db.flush()
    except IntegrityError:
        existing_after = (
            await db.execute(
                select(KbOutboxEvent).where(KbOutboxEvent.dedup_key == dedup_key),
            )
        ).scalar_one()
        return existing_after, False

    if auto_commit:
        await db.commit()
    return event, True


async def revoke_active_pointers_for_document(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    clock: Clock = default_clock,
    auto_commit: bool = False,
) -> list[str]:
    """撤销指定文档在全部代际上的生效指针，并将对应 PUBLISHED 构建退场为 RETIRED。"""
    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())
    is_pg = await _is_postgresql(db)

    pointer_stmt = select(KbActivePointer).where(
        KbActivePointer.tenant_id == tenant_id,
        KbActivePointer.kb_id == kb_id,
        KbActivePointer.doc_uid == doc_uid,
    )
    if is_pg:
        pointer_stmt = pointer_stmt.with_for_update()
    pointers = list((await db.execute(pointer_stmt)).scalars().all())
    revoked_builds = [str(ptr.active_build_uid) for ptr in pointers if ptr.active_build_uid]

    if revoked_builds:
        await db.execute(
            update(KbDocBuild)
            .where(
                KbDocBuild.tenant_id == tenant_id,
                KbDocBuild.kb_id == kb_id,
                KbDocBuild.build_uid.in_(revoked_builds),
                KbDocBuild.build_status == BuildStatus.PUBLISHED.value,
            )
            .values(
                build_status=BuildStatus.RETIRED.value,
                update_time=now,
                update_timestamp=now_ts,
            )
            .execution_options(synchronize_session="fetch"),
        )

    await db.execute(
        delete(KbActivePointer).where(
            KbActivePointer.tenant_id == tenant_id,
            KbActivePointer.kb_id == kb_id,
            KbActivePointer.doc_uid == doc_uid,
        ),
    )
    await db.flush()
    if auto_commit:
        await db.commit()
    return revoked_builds


async def advance_outbox_target_delivery(
    db: AsyncSession,
    *,
    event_id: int,
    target_status: OutboxTargetStatus,
    done_mask: int | None = None,
    next_retry_at: datetime | None = None,
    last_error: str | None = None,
    trace_id: str | None = None,
    clock: Clock = default_clock,
    auto_commit: bool = True,
) -> TransitionResult[KbOutboxEvent]:
    """按 outbox_target 状态机推进单目标投递状态（仅写发件箱表，严禁触碰生效指针）。"""
    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())
    is_pg = await _is_postgresql(db)

    stmt = select(KbOutboxEvent).where(KbOutboxEvent.id == event_id)
    if is_pg:
        stmt = stmt.with_for_update()
    event = (await db.execute(stmt)).scalar_one_or_none()
    if event is None:
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason="outbox_event_not_found",
            error_code="OUTBOX_NOT_FOUND",
            stage="outbox_delivery",
            retryable=False,
            trace_id=trace_id,
        )

    current_status = str(event.target_status)
    target_value = target_status.value
    if current_status == target_value:
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.REPLAY_IDEMPOTENT,
            reason="already_in_target_status",
            trace_id=trace_id,
            data=event,
        )

    machine = STATE_MACHINES["outbox_target"]
    if not machine.is_valid_transition(current_status, target_value, allow_audited=False):
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason=f"forbidden_outbox_transition:{current_status}->{target_value}",
            error_code="OUTBOX_TRANSITION_FORBIDDEN",
            stage="outbox_delivery",
            retryable=False,
            trace_id=trace_id,
            data=event,
        )

    next_done_mask = int(event.done_mask) if done_mask is None else int(done_mask)
    if target_status == OutboxTargetStatus.DELIVERED and done_mask is None:
        next_done_mask = int(event.target_mask)
    next_retry_count = int(event.retry_count) + (1 if target_status in {OutboxTargetStatus.RETRY_WAIT, OutboxTargetStatus.DEAD} else 0)
    cas_stmt = (
        update(KbOutboxEvent)
        .where(
            KbOutboxEvent.id == event_id,
            KbOutboxEvent.target_status == current_status,
        )
        .values(
            target_status=target_value,
            done_mask=next_done_mask,
            retry_count=next_retry_count,
            next_retry_at=normalize_clock_time(next_retry_at) if next_retry_at is not None else None,
            locked_until=None,
            last_error=last_error if last_error is not None else event.last_error,
            update_time=now,
            update_timestamp=now_ts,
        )
        .execution_options(synchronize_session="fetch")
    )
    res = cast(CursorResult[Any], await db.execute(cas_stmt))
    if (res.rowcount or 0) != 1:
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason="outbox_cas_zero_rows",
            error_code="OUTBOX_CAS_CONFLICT",
            stage="outbox_delivery",
            retryable=True,
            trace_id=trace_id,
        )

    await db.flush()
    if auto_commit:
        await db.commit()
    updated = (await db.execute(select(KbOutboxEvent).where(KbOutboxEvent.id == event_id))).scalar_one()
    return TransitionResult(
        applied=True,
        reason="outbox_advanced",
        trace_id=trace_id,
        data=updated,
    )


async def reopen_dead_outbox_target_in_tx(
    db: AsyncSession,
    *,
    tenant_id: str,
    event_id: int | None = None,
    dedup_key: str | None = None,
    actor: str,
    reason: str,
    idempotency_key: str,
    trace_id: str | None = None,
    clock: Clock = default_clock,
    auto_commit: bool = False,
) -> TransitionResult[KbOutboxEvent]:
    """在 publication 域内执行受审计的 DEAD -> PENDING 发件箱重开 CAS（由 operations 命令编排）。"""
    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())
    is_pg = await _is_postgresql(db)

    stmt = select(KbOutboxEvent).where(KbOutboxEvent.tenant_id == tenant_id)
    if event_id is not None:
        stmt = stmt.where(KbOutboxEvent.id == event_id)
    elif dedup_key is not None:
        stmt = stmt.where(KbOutboxEvent.dedup_key == dedup_key)
    else:
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason="missing_outbox_selector",
            error_code="OUTBOX_SELECTOR_REQUIRED",
            stage="replay_dead_outbox_target",
            retryable=False,
            trace_id=trace_id,
        )

    if is_pg:
        stmt = stmt.with_for_update()
    event = (await db.execute(stmt)).scalar_one_or_none()
    if event is None:
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason="outbox_event_not_found",
            error_code="OUTBOX_NOT_FOUND",
            stage="replay_dead_outbox_target",
            retryable=False,
            trace_id=trace_id,
        )

    payload = dict(event.payload_json or {})
    if payload.get("last_replay_idempotency_key") == idempotency_key:
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.REPLAY_IDEMPOTENT,
            reason="replay_idempotent_hit",
            trace_id=trace_id,
            data=event,
        )

    current_status = str(event.target_status)
    if current_status == OutboxTargetStatus.DELIVERED.value:
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason="delivered_cannot_reopen",
            error_code="OUTBOX_DELIVERED_TERMINAL",
            stage="replay_dead_outbox_target",
            retryable=False,
            trace_id=trace_id,
            data=event,
        )

    machine = STATE_MACHINES["outbox_target"]
    if not machine.is_valid_transition(current_status, OutboxTargetStatus.PENDING.value, allow_audited=True):
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason=f"target_not_dead:{current_status}",
            error_code="OUTBOX_NOT_DEAD",
            stage="replay_dead_outbox_target",
            retryable=False,
            trace_id=trace_id,
            data=event,
        )

    payload["last_replay_idempotency_key"] = idempotency_key
    payload["last_replay_actor"] = actor
    payload["last_replay_reason"] = reason
    payload["last_replay_at"] = now.isoformat()

    cas_stmt = (
        update(KbOutboxEvent)
        .where(
            KbOutboxEvent.id == event.id,
            KbOutboxEvent.tenant_id == tenant_id,
            KbOutboxEvent.target_status == OutboxTargetStatus.DEAD.value,
        )
        .values(
            target_status=OutboxTargetStatus.PENDING.value,
            retry_count=0,
            next_retry_at=None,
            locked_until=None,
            payload_json=payload,
            update_time=now,
            update_timestamp=now_ts,
        )
        .execution_options(synchronize_session="fetch")
    )
    res = cast(CursorResult[Any], await db.execute(cas_stmt))
    if (res.rowcount or 0) != 1:
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason="outbox_reopen_cas_zero_rows",
            error_code="OUTBOX_REOPEN_CAS_CONFLICT",
            stage="replay_dead_outbox_target",
            retryable=True,
            trace_id=trace_id,
        )

    await db.flush()
    if auto_commit:
        await db.commit()
    updated = (await db.execute(select(KbOutboxEvent).where(KbOutboxEvent.id == event.id))).scalar_one()
    return TransitionResult(
        applied=True,
        reason="dead_outbox_reopened",
        trace_id=trace_id,
        data=updated,
    )


@dataclass(frozen=True, slots=True)
class ClaimedDispatchEvent:
    """已认领短租约的 DISPATCH_INGEST 发件箱轻量 DTO（严禁跨事务传递 ORM 对象）。"""

    event_id: int
    tenant_id: str
    kb_id: str
    doc_uid: str
    doc_version: int
    dedup_key: str
    payload_json: dict[str, Any]
    retry_count: int


async def claim_pending_dispatch_ingest_outbox_batch(
    db: AsyncSession,
    *,
    batch_size: int = 50,
    lease_seconds: int = 15,
    max_retries: int = 5,
    clock: Clock = default_clock,
) -> list[ClaimedDispatchEvent]:
    """按短租约批量认领待投递或租约过期的 DISPATCH_INGEST 发件箱事件并返回轻量 DTO。"""
    if batch_size < 1:
        raise ValueError("batch_size 必须大于等于 1")
    if lease_seconds < 1:
        raise ValueError("lease_seconds 必须大于等于 1")
    if max_retries < 1:
        raise ValueError("max_retries 必须大于等于 1")

    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())
    lease_deadline = now + timedelta(seconds=lease_seconds)

    stmt = (
        select(KbOutboxEvent)
        .where(
            KbOutboxEvent.event_type == OutboxEventType.DISPATCH_INGEST.value,
            KbOutboxEvent.done_mask.bitwise_and(KbOutboxEvent.target_mask) != KbOutboxEvent.target_mask,
            KbOutboxEvent.target_status.in_(
                (
                    OutboxTargetStatus.PENDING.value,
                    OutboxTargetStatus.RETRY_WAIT.value,
                    OutboxTargetStatus.IN_FLIGHT.value,
                ),
            ),
            KbOutboxEvent.retry_count < max_retries,
            or_(
                KbOutboxEvent.locked_until.is_(None),
                KbOutboxEvent.locked_until <= now,
            ),
            or_(
                KbOutboxEvent.next_retry_at.is_(None),
                KbOutboxEvent.next_retry_at <= now,
            ),
        )
        .order_by(KbOutboxEvent.id.asc())
        .limit(batch_size)
    )
    if await _is_postgresql(db):
        stmt = stmt.with_for_update(skip_locked=True)

    rows = list((await db.execute(stmt)).scalars().all())
    claimed: list[ClaimedDispatchEvent] = []
    for row in rows:
        row.target_status = OutboxTargetStatus.IN_FLIGHT.value
        row.locked_until = lease_deadline
        row.update_time = now
        row.update_timestamp = now_ts
        claimed.append(
            ClaimedDispatchEvent(
                event_id=int(row.id),
                tenant_id=str(row.tenant_id),
                kb_id=str(row.kb_id),
                doc_uid=str(row.doc_uid),
                doc_version=int(row.doc_version),
                dedup_key=str(row.dedup_key),
                payload_json=dict(row.payload_json or {}),
                retry_count=int(row.retry_count or 0),
            ),
        )

    await db.commit()
    return claimed


async def mark_dispatch_ingest_outbox_delivered(
    db: AsyncSession,
    *,
    event_id: int,
    trace_id: str | None = None,
    clock: Clock = default_clock,
    auto_commit: bool = True,
) -> TransitionResult[KbOutboxEvent]:
    """将已成功投递到 Celery Broker 的 DISPATCH_INGEST 发件箱事件标记为 DELIVERED。"""
    return await advance_outbox_target_delivery(
        db,
        event_id=event_id,
        target_status=OutboxTargetStatus.DELIVERED,
        trace_id=trace_id,
        clock=clock,
        auto_commit=auto_commit,
    )


async def mark_dispatch_ingest_outbox_failed(
    db: AsyncSession,
    *,
    event_id: int,
    error_message: str,
    retry_delay_seconds: int = 5,
    max_retries: int = 5,
    trace_id: str | None = None,
    clock: Clock = default_clock,
    auto_commit: bool = True,
) -> TransitionResult[KbOutboxEvent]:
    """将投递 Broker 失败的 DISPATCH_INGEST 发件箱事件转入 RETRY_WAIT 或超过上限转 DEAD。"""
    now = normalize_clock_time(clock())
    existing = (await db.execute(select(KbOutboxEvent).where(KbOutboxEvent.id == event_id))).scalar_one_or_none()
    if existing is None:
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason="outbox_event_not_found",
            error_code="OUTBOX_NOT_FOUND",
            stage="dispatch_ingest_outbox",
            retryable=False,
            trace_id=trace_id,
        )

    next_retry_count = int(existing.retry_count or 0) + 1
    if next_retry_count >= max(1, int(max_retries)):
        return await advance_outbox_target_delivery(
            db,
            event_id=event_id,
            target_status=OutboxTargetStatus.DEAD,
            last_error=error_message[:1000],
            trace_id=trace_id,
            clock=clock,
            auto_commit=auto_commit,
        )

    return await advance_outbox_target_delivery(
        db,
        event_id=event_id,
        target_status=OutboxTargetStatus.RETRY_WAIT,
        next_retry_at=now + timedelta(seconds=max(1, int(retry_delay_seconds))),
        last_error=error_message[:1000],
        trace_id=trace_id,
        clock=clock,
        auto_commit=auto_commit,
    )


async def stage_build_artifacts_in_tx(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    doc_version: int,
    generation: int,
    build_uid: str,
    run_uid: str,
    run_epoch: int,
    docpack_object_key: str,
    manifest_json: dict[str, Any],
    tree_json: dict[str, Any],
    total_tokens: int,
    warnings_json: list[dict[str, Any]],
    chunk_payloads: list[dict[str, Any]],
    table_payloads: list[dict[str, Any]] | None = None,
    enqueue_upsert_outbox: bool = True,
    outbox_payload: dict[str, Any] | None = None,
    trace_id: str | None = None,
    clock: Clock = default_clock,
    auto_commit: bool = False,
) -> TransitionResult[KbDocBuild]:
    """在 publication 域原子落盘隔离构建的切块、结构树、表元数据与 INDEXING 清单（带 STAGING+epoch CAS 围栏）。"""
    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())

    build_res = await mark_build_indexing(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        build_uid=build_uid,
        run_uid=run_uid,
        run_epoch=run_epoch,
        chunk_count=len(chunk_payloads),
        manifest_json=manifest_json,
        docpack_object_key=docpack_object_key,
        trace_id=trace_id,
        clock=clock,
        auto_commit=False,
    )
    if not build_res.applied and build_res.conflict_kind != TransitionConflictKind.REPLAY_IDEMPOTENT:
        return build_res

    await db.execute(
        delete(KbDocChunk).where(
            KbDocChunk.tenant_id == tenant_id,
            KbDocChunk.kb_id == kb_id,
            KbDocChunk.doc_uid == doc_uid,
            KbDocChunk.build_uid == build_uid,
        ),
    )
    for item in chunk_payloads:
        db.add(
            KbDocChunk(
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_uid,
                doc_version=doc_version,
                build_uid=build_uid,
                chunk_uid=str(item["chunk_uid"]),
                chunk_index=int(item["chunk_index"]),
                node_id=str(item["node_id"]),
                parent_node_id=item.get("parent_node_id"),
                doc_title=str(item["doc_title"]),
                doc_series=item.get("doc_series"),
                doc_year=item.get("doc_year"),
                heading_path=list(item.get("heading_path") or []),
                page_no=int(item.get("page_no") or 1),
                bbox_precision=str(item["bbox_precision"]),
                bbox_json=list(item.get("bbox_json") or []),
                content_layer=str(item["content_layer"]),
                content_text=str(item["content_text"]),
                raw_text=str(item["raw_text"]),
                kv_header=item.get("kv_header"),
                tags_json=list(item.get("tags_json") or []),
                token_count=int(item.get("token_count") or 0),
                token_vector_json=dict(item.get("token_vector_json") or {}),
                content_hash=str(item["content_hash"]),
            ),
        )

    existing_tree = (
        await db.execute(
            select(KbDocTree).where(
                KbDocTree.doc_uid == doc_uid,
                KbDocTree.doc_version == doc_version,
                KbDocTree.build_uid == build_uid,
            ),
        )
    ).scalar_one_or_none()
    if existing_tree is not None:
        existing_tree.tree_json = dict(tree_json)
        existing_tree.total_tokens = int(total_tokens)
        existing_tree.warnings_json = list(warnings_json)
        existing_tree.update_time = now
        existing_tree.update_timestamp = now_ts
    else:
        db.add(
            KbDocTree(
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_uid,
                doc_version=doc_version,
                build_uid=build_uid,
                tree_json=dict(tree_json),
                total_tokens=int(total_tokens),
                warnings_json=list(warnings_json),
                create_time=now,
                update_time=now,
                create_timestamp=now_ts,
                update_timestamp=now_ts,
                is_deleted=0,
                status=1,
            ),
        )

    if table_payloads:
        await db.execute(
            delete(KbTableMeta).where(
                KbTableMeta.tenant_id == tenant_id,
                KbTableMeta.kb_id == kb_id,
                KbTableMeta.doc_uid == doc_uid,
                KbTableMeta.build_uid == build_uid,
            ),
        )
        for tbl in table_payloads:
            db.add(
                KbTableMeta(
                    table_uid=str(tbl["table_uid"]),
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=doc_uid,
                    doc_version=doc_version,
                    build_uid=build_uid,
                    table_title=str(tbl["table_title"]),
                    kv_context_json=dict(tbl.get("kv_context_json") or {}),
                    schema_json=dict(tbl.get("schema_json") or {}),
                    row_count=int(tbl.get("row_count") or 0),
                    parquet_object_key=str(tbl["parquet_object_key"]),
                ),
            )

    if enqueue_upsert_outbox:
        dedup_key = deterministic_uuid5(
            "outbox",
            tenant_id,
            kb_id,
            doc_uid,
            doc_version,
            build_uid,
            OutboxEventType.UPSERT_INDEX.value,
        )
        payload = dict(outbox_payload or {})
        payload.setdefault("doc_uid", doc_uid)
        payload.setdefault("doc_version", doc_version)
        payload.setdefault("generation", generation)
        payload.setdefault("build_uid", build_uid)
        payload.setdefault("target_version", doc_version)
        payload.setdefault("target_build_uid", build_uid)
        payload.setdefault("chunk_count", len(chunk_payloads))
        payload.setdefault("docpack_object_key", docpack_object_key)
        await enqueue_outbox_event_in_tx(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=doc_uid,
            doc_version=doc_version,
            build_uid=build_uid,
            event_type=OutboxEventType.UPSERT_INDEX,
            dedup_key=dedup_key,
            payload_json=payload,
            clock=clock,
            auto_commit=False,
        )

    await db.flush()
    if auto_commit:
        await db.commit()
    return build_res


async def update_build_metadata_in_tx(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    build_uid: str,
    tags: list[str] | None = None,
    directory_id: str | None = None,
    normalized_facets: list[str] | None = None,
) -> list[KbDocChunk]:
    """在 publication 域内原子更新指定构建清单的目录/标签元数据及关联切块的标签分面。"""
    build = (
        await db.execute(
            select(KbDocBuild).where(
                KbDocBuild.tenant_id == tenant_id,
                KbDocBuild.kb_id == kb_id,
                KbDocBuild.build_uid == build_uid,
            ),
        )
    ).scalar_one_or_none()
    if build is not None:
        manifest = dict(build.manifest_json or {})
        if tags is not None:
            manifest["caller_tags"] = [t.strip() for t in tags if t.strip()]
        if directory_id is not None:
            manifest["directory_id"] = directory_id
        build.manifest_json = manifest

    updated_chunks: list[KbDocChunk] = []
    if normalized_facets is not None:
        updated_chunks = list(
            (
                await db.execute(
                    select(KbDocChunk).where(
                        KbDocChunk.tenant_id == tenant_id,
                        KbDocChunk.kb_id == kb_id,
                        KbDocChunk.build_uid == build_uid,
                    ),
                )
            )
            .scalars()
            .all(),
        )
        for chunk in updated_chunks:
            chunk.tags_json = list(normalized_facets)

    await db.flush()
    return updated_chunks


async def register_backfill_published_build_in_tx(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    doc_version: int,
    generation: int,
    release_code: str,
    raw_object_key: str,
    docpack_object_key: str | None,
    chunk_count: int,
    manifest_json: dict[str, Any] | None = None,
    build_uid: str | None = None,
    clock: Clock = default_clock,
) -> KbDocBuild:
    """在 publication 域内登记跨代际回填已核验的 PUBLISHED 构建记录（run_uid 置空避免占旧运行记录）。"""
    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())
    build = KbDocBuild(
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=doc_uid,
        doc_version=int(doc_version),
        generation=int(generation),
        build_uid=build_uid or generate_uuid7(),
        run_uid=None,
        run_epoch=1,
        release_code=release_code,
        build_status=BuildStatus.PUBLISHED.value,
        raw_object_key=raw_object_key,
        docpack_object_key=docpack_object_key,
        chunk_count=int(chunk_count),
        manifest_json=dict(manifest_json or {}),
        create_time=now,
        update_time=now,
        create_timestamp=now_ts,
        update_timestamp=now_ts,
        is_deleted=0,
        status=1,
    )
    db.add(build)
    await db.flush()
    return build


async def upsert_active_pointer_for_generation_in_tx(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    generation: int,
    active_build_uid: str,
    active_doc_version: int,
    release_code: str,
    clock: Clock = default_clock,
) -> tuple[KbActivePointer, str | None]:
    """在 publication 域内原子写入或更新指定代际的文档生效指针，返回 (指针, 被替换的旧 build_uid)。"""
    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())
    existing = (
        await db.execute(
            select(KbActivePointer).where(
                KbActivePointer.tenant_id == tenant_id,
                KbActivePointer.kb_id == kb_id,
                KbActivePointer.doc_uid == doc_uid,
                KbActivePointer.generation == int(generation),
            ),
        )
    ).scalar_one_or_none()
    if existing is None:
        pointer = KbActivePointer(
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=doc_uid,
            generation=int(generation),
            active_build_uid=active_build_uid,
            active_doc_version=int(active_doc_version),
            expected_doc_version=int(active_doc_version),
            release_code=release_code,
            published_at=now,
            revision=1,
            create_time=now,
            update_time=now,
            create_timestamp=now_ts,
            update_timestamp=now_ts,
            is_deleted=0,
            status=1,
        )
        db.add(pointer)
        await db.flush()
        return pointer, None

    previous_build_uid = str(existing.active_build_uid) if existing.active_build_uid != active_build_uid else None
    existing.active_build_uid = active_build_uid
    existing.active_doc_version = int(active_doc_version)
    existing.expected_doc_version = int(active_doc_version)
    existing.release_code = release_code
    existing.published_at = now
    existing.revision = int(existing.revision) + 1
    existing.update_time = now
    existing.update_timestamp = now_ts
    if previous_build_uid is not None:
        await db.execute(
            update(KbDocBuild)
            .where(
                KbDocBuild.tenant_id == tenant_id,
                KbDocBuild.kb_id == kb_id,
                KbDocBuild.build_uid == previous_build_uid,
                KbDocBuild.build_status == BuildStatus.PUBLISHED.value,
            )
            .values(
                build_status=BuildStatus.RETIRED.value,
                update_time=now,
                update_timestamp=now_ts,
            ),
        )
    await db.flush()
    return existing, previous_build_uid


async def delete_active_pointer_for_generation_in_tx(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    generation: int,
    clock: Clock = default_clock,
) -> str | None:
    """在 publication 域内删除指定代际的已删除/废止文档生效指针，返回被回收的旧 build_uid。"""
    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())
    existing = (
        await db.execute(
            select(KbActivePointer).where(
                KbActivePointer.tenant_id == tenant_id,
                KbActivePointer.kb_id == kb_id,
                KbActivePointer.doc_uid == doc_uid,
                KbActivePointer.generation == int(generation),
            ),
        )
    ).scalar_one_or_none()
    if existing is None:
        return None
    old_build_uid = str(existing.active_build_uid)
    await db.execute(
        delete(KbActivePointer).where(
            KbActivePointer.tenant_id == tenant_id,
            KbActivePointer.kb_id == kb_id,
            KbActivePointer.doc_uid == doc_uid,
            KbActivePointer.generation == int(generation),
        ),
    )
    await db.execute(
        update(KbDocBuild)
        .where(
            KbDocBuild.tenant_id == tenant_id,
            KbDocBuild.kb_id == kb_id,
            KbDocBuild.build_uid == old_build_uid,
            KbDocBuild.build_status == BuildStatus.PUBLISHED.value,
        )
        .values(
            build_status=BuildStatus.RETIRED.value,
            update_time=now,
            update_timestamp=now_ts,
        ),
    )
    await db.flush()
    return old_build_uid


async def persist_backfill_artifacts_in_tx(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    doc_version: int,
    source_build_uid: str,
    target_build_uid: str,
    chunks: list[Any],
    clock: Clock = default_clock,
) -> dict[str, int]:
    """在双代际回填短事务内为目标构建落盘 KbDocChunk、克隆 KbDocTree 与 KbTableMeta，保障切换后精读/表格零断链。"""
    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())

    # 1. 幂等写入目标构建切块
    await db.execute(
        delete(KbDocChunk).where(
            KbDocChunk.tenant_id == tenant_id,
            KbDocChunk.kb_id == kb_id,
            KbDocChunk.doc_uid == doc_uid,
            KbDocChunk.build_uid == target_build_uid,
        ),
    )
    for rec in chunks:
        heading_list = [seg.strip() for seg in str(getattr(rec, "heading_path", "") or "").split(">") if seg.strip()]
        prov_boxes = list(getattr(rec, "prov_boxes", None) or [])
        precision = "bbox" if any(isinstance(b, dict) and b.get("bbox") for b in prov_boxes) else "page"
        content_text = str(getattr(rec, "chunk_text", "") or "")
        raw_text = str(getattr(rec, "raw_text", "") or content_text)
        content_hash = hashlib.sha256(content_text.encode("utf-8")).hexdigest()
        db.add(
            KbDocChunk(
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_uid,
                doc_version=int(doc_version),
                build_uid=target_build_uid,
                chunk_uid=str(rec.chunk_uid),
                chunk_index=int(rec.chunk_index),
                node_id=str(getattr(rec, "node_id", "") or f"n-{int(rec.chunk_index)}"),
                parent_node_id=getattr(rec, "parent_node_id", None),
                doc_title=str(getattr(rec, "doc_title", "") or ""),
                doc_series=getattr(rec, "std_code", None),
                doc_year=getattr(rec, "doc_year", None),
                heading_path=heading_list,
                page_no=int(getattr(rec, "page_start", 1) or 1),
                bbox_precision=precision,
                bbox_json=prov_boxes,
                content_layer="body",
                content_text=content_text,
                raw_text=raw_text,
                kv_header=None,
                tags_json=list(getattr(rec, "tag_facets", None) or []),
                token_count=int(getattr(rec, "token_count", 0) or 0),
                token_vector_json=dict(getattr(rec, "token_vector", None) or {}),
                content_hash=content_hash,
            ),
        )

    # 2. 克隆来源构建的 KbDocTree 至目标构建
    tree_copied = 0
    src_tree = (
        await db.execute(
            select(KbDocTree).where(
                KbDocTree.tenant_id == tenant_id,
                KbDocTree.kb_id == kb_id,
                KbDocTree.doc_uid == doc_uid,
                KbDocTree.build_uid == source_build_uid,
            ),
        )
    ).scalar_one_or_none()
    if src_tree is not None:
        await db.execute(
            delete(KbDocTree).where(
                KbDocTree.doc_uid == doc_uid,
                KbDocTree.doc_version == int(doc_version),
                KbDocTree.build_uid == target_build_uid,
            ),
        )
        db.add(
            KbDocTree(
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_uid,
                doc_version=int(doc_version),
                build_uid=target_build_uid,
                tree_json=dict(src_tree.tree_json or {}),
                total_tokens=int(src_tree.total_tokens or 0),
                warnings_json=list(src_tree.warnings_json or []),
                create_time=now,
                update_time=now,
                create_timestamp=now_ts,
                update_timestamp=now_ts,
                is_deleted=0,
                status=1,
            ),
        )
        tree_copied = 1

    # 3. 克隆来源构建的 KbTableMeta（复用不可变 parquet_object_key，生成目标构建独立 table_uid）
    src_tables = list(
        (
            await db.execute(
                select(KbTableMeta)
                .where(
                    KbTableMeta.tenant_id == tenant_id,
                    KbTableMeta.kb_id == kb_id,
                    KbTableMeta.doc_uid == doc_uid,
                    KbTableMeta.build_uid == source_build_uid,
                )
                .order_by(KbTableMeta.id.asc()),
            )
        )
        .scalars()
        .all(),
    )
    tables_copied = 0
    if src_tables:
        await db.execute(
            delete(KbTableMeta).where(
                KbTableMeta.tenant_id == tenant_id,
                KbTableMeta.kb_id == kb_id,
                KbTableMeta.doc_uid == doc_uid,
                KbTableMeta.build_uid == target_build_uid,
            ),
        )
        for src_tbl in src_tables:
            new_table_uid = deterministic_uuid5(
                "table_backfill",
                tenant_id,
                kb_id,
                doc_uid,
                target_build_uid,
                str(src_tbl.table_uid),
            )
            db.add(
                KbTableMeta(
                    table_uid=new_table_uid,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=doc_uid,
                    doc_version=int(doc_version),
                    build_uid=target_build_uid,
                    table_title=str(src_tbl.table_title),
                    kv_context_json=dict(src_tbl.kv_context_json or {}),
                    schema_json=dict(src_tbl.schema_json or {}),
                    row_count=int(src_tbl.row_count or 0),
                    parquet_object_key=str(src_tbl.parquet_object_key),
                    create_time=now,
                    update_time=now,
                    create_timestamp=now_ts,
                    update_timestamp=now_ts,
                    is_deleted=0,
                    status=1,
                ),
            )
            tables_copied += 1

    await db.flush()
    return {
        "chunks_persisted": len(chunks),
        "tree_copied": tree_copied,
        "tables_copied": tables_copied,
    }


__all__ = [
    "ClaimedDispatchEvent",
    "advance_outbox_target_delivery",
    "allocate_staging_build",
    "claim_pending_dispatch_ingest_outbox_batch",
    "delete_active_pointer_for_generation_in_tx",
    "discard_unreleased_build",
    "enqueue_outbox_event_in_tx",
    "mark_build_indexing",
    "mark_dispatch_ingest_outbox_delivered",
    "mark_dispatch_ingest_outbox_failed",
    "persist_backfill_artifacts_in_tx",
    "register_backfill_published_build_in_tx",
    "reopen_dead_outbox_target_in_tx",
    "revoke_active_pointers_for_document",
    "stage_build_artifacts_in_tx",
    "update_build_metadata_in_tx",
    "upsert_active_pointer_for_generation_in_tx",
]
