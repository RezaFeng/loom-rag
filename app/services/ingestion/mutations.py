# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 19:25:00
# @Author  : yangyuexiong
# @File    : mutations.py
"""入库任务域原子单域写原语（ingestion 域独占写 kb_ingest_runs）。"""

from typing import Any, cast

from sqlalchemy import select, update
from sqlalchemy.engine import CursorResult
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums import IngestOutcome, IngestRunStatus
from app.core.transitions import Clock, default_clock, normalize_clock_time
from app.models.document import KbIngestRun
from app.services.publication.mutations import notify_ingest_slot_freed_in_tx
from app.utils.uuid_tools import generate_uuid7


async def complete_run_in_tx(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    run_uid: str,
    worker_owner: str,
    expected_epoch: int,
    build_uid: str,
    outcome: IngestOutcome = IngestOutcome.NORMAL,
    warnings: list[dict[str, Any]] | None = None,
    clock: Clock = default_clock,
    auto_commit: bool = False,
) -> bool:
    """在发布事务内通过严格租约与围栏 CAS 将 RUNNING 入库任务终结为 SUCCEEDED 并记录独立质量结果。"""
    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())
    cas_stmt = (
        update(KbIngestRun)
        .where(
            KbIngestRun.tenant_id == tenant_id,
            KbIngestRun.kb_id == kb_id,
            KbIngestRun.run_uid == run_uid,
            KbIngestRun.run_status == IngestRunStatus.RUNNING.value,
            KbIngestRun.worker_owner == worker_owner,
            KbIngestRun.run_epoch == expected_epoch,
            KbIngestRun.build_uid == build_uid,
            KbIngestRun.lease_expires_at.is_not(None),
            KbIngestRun.lease_expires_at > now,
        )
        .values(
            run_status=IngestRunStatus.SUCCEEDED.value,
            outcome=outcome.value,
            warnings_json=list(warnings) if warnings is not None else [],
            current_stage="completed",
            worker_owner=None,
            lease_expires_at=None,
            next_retry_at=None,
            error_code=None,
            error_detail=None,
            revision=KbIngestRun.revision + 1,
            update_time=now,
            update_timestamp=now_ts,
        )
        .execution_options(synchronize_session="fetch")
    )
    result = cast(CursorResult[Any], await db.execute(cas_stmt))
    await db.flush()
    applied = (result.rowcount or 0) == 1
    if applied:
        await notify_ingest_slot_freed_in_tx(db, run_uid)
    if auto_commit:
        await db.commit()
    return applied


async def reschedule_stale_generation_runs_in_tx(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    target_generation: int,
    target_release_code: str,
    limit: int,
    clock: Clock = default_clock,
) -> list[tuple[str, str]]:
    """将指向旧代际的 QUEUED/RETRY_WAIT 入库任务标记为 SUPERSEDED 并按目标代际重建待执行任务。"""
    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())
    stale_runs = list(
        (
            await db.execute(
                select(KbIngestRun)
                .where(
                    KbIngestRun.tenant_id == tenant_id,
                    KbIngestRun.kb_id == kb_id,
                    KbIngestRun.generation != int(target_generation),
                    KbIngestRun.run_status.in_(
                        (
                            IngestRunStatus.QUEUED.value,
                            IngestRunStatus.RETRY_WAIT.value,
                        ),
                    ),
                )
                .order_by(KbIngestRun.id.asc())
                .limit(limit),
            )
        )
        .scalars()
        .all(),
    )

    rescheduled: list[tuple[str, str]] = []
    for stale in stale_runs:
        was_queued = stale.run_status == IngestRunStatus.QUEUED.value
        new_run_uid = generate_uuid7()
        cas_res = cast(
            CursorResult[Any],
            await db.execute(
                update(KbIngestRun)
                .where(
                    KbIngestRun.tenant_id == tenant_id,
                    KbIngestRun.kb_id == kb_id,
                    KbIngestRun.run_uid == stale.run_uid,
                    KbIngestRun.revision == stale.revision,
                    KbIngestRun.run_status.in_(
                        (
                            IngestRunStatus.QUEUED.value,
                            IngestRunStatus.RETRY_WAIT.value,
                        ),
                    ),
                )
                .values(
                    run_status=IngestRunStatus.SUPERSEDED.value,
                    superseded_by_run_uid=new_run_uid,
                    revision=KbIngestRun.revision + 1,
                    update_time=now,
                    update_timestamp=now_ts,
                )
                .execution_options(synchronize_session=False),
            ),
        )
        if (cas_res.rowcount or 0) != 1:
            continue
        if was_queued:
            await notify_ingest_slot_freed_in_tx(db, stale.run_uid)

        existing_target = (
            await db.execute(
                select(KbIngestRun).where(
                    KbIngestRun.tenant_id == tenant_id,
                    KbIngestRun.kb_id == kb_id,
                    KbIngestRun.doc_uid == stale.doc_uid,
                    KbIngestRun.doc_version == stale.doc_version,
                    KbIngestRun.generation == int(target_generation),
                    KbIngestRun.plan_digest == stale.plan_digest,
                    KbIngestRun.run_status.in_(
                        (
                            IngestRunStatus.QUEUED.value,
                            IngestRunStatus.RUNNING.value,
                            IngestRunStatus.RETRY_WAIT.value,
                        ),
                    ),
                ),
            )
        ).scalar_one_or_none()
        if existing_target is not None:
            rescheduled.append((stale.run_uid, existing_target.run_uid))
            continue

        replacement = KbIngestRun(
            run_uid=new_run_uid,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=stale.doc_uid,
            doc_version=int(stale.doc_version),
            generation=int(target_generation),
            release_code=target_release_code,
            build_uid=None,
            plan_digest=stale.plan_digest,
            run_epoch=0,
            run_status=IngestRunStatus.QUEUED.value,
            current_stage="queued",
            parent_run_uid=stale.run_uid,
            priority=stale.priority,
            batch_uid=stale.batch_uid,
            revision=1,
            create_time=now,
            update_time=now,
            create_timestamp=now_ts,
            update_timestamp=now_ts,
            is_deleted=0,
            status=1,
        )
        db.add(replacement)
        rescheduled.append((stale.run_uid, new_run_uid))

    await db.flush()
    return rescheduled


__all__ = [
    "complete_run_in_tx",
    "reschedule_stale_generation_runs_in_tx",
]
