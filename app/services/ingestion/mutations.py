# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 19:25:00
# @Author  : yangyuexiong
# @File    : mutations.py
"""入库任务域原子单域写原语（ingestion 域独占写 kb_ingest_runs）。"""

from typing import Any, cast

from sqlalchemy import update
from sqlalchemy.engine import CursorResult
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums import IngestOutcome, IngestRunStatus
from app.core.transitions import Clock, default_clock, normalize_clock_time
from app.models.document import KbIngestRun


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
            revision=KbIngestRun.revision + 1,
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


__all__ = [
    "complete_run_in_tx",
]
