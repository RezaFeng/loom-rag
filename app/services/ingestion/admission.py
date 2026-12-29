# -*- coding: utf-8 -*-
"""PostgreSQL 批量提交受理限制。"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import timedelta
from uuid import UUID

from sqlalchemy import delete, func, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import BaseConfig
from app.core.custom_exception import CustomException
from app.core.enums import IngestRunStatus, QoSPriority
from app.core.transitions import default_clock
from app.models.document import KbBulkAdmission, KbIngestRun
from app.utils.uuid_tools import generate_uuid7


async def _lock_admission_budget(db: AsyncSession, tenant_id: str) -> None:
    if db.get_bind().dialect.name == "postgresql":
        await db.execute(text("SELECT pg_advisory_xact_lock(1801, hashtext(:tenant))"), {"tenant": tenant_id})
    else:
        await db.execute(text("BEGIN IMMEDIATE"))


@asynccontextmanager
async def reserve_bulk_admission(
    db: AsyncSession,
    *,
    tenant_id: str,
    batch_uid: UUID | None,
    byte_size: int,
    settings: BaseConfig,
) -> AsyncIterator[str | None]:
    """Reserve a tenant slot before touching object storage, after replay detection."""
    if batch_uid is None:
        yield None
        return

    admission_uid = generate_uuid7()
    async with db.begin():
        await _lock_admission_budget(db, tenant_id)
        now = default_clock()
        await db.execute(delete(KbBulkAdmission).where(KbBulkAdmission.tenant_id == tenant_id, KbBulkAdmission.expires_at <= now))
        reservations, reserved_bytes = (
            await db.execute(select(func.count(), func.coalesce(func.sum(KbBulkAdmission.byte_size), 0)).where(KbBulkAdmission.tenant_id == tenant_id))
        ).one()
        queued = (
            await db.scalar(
                select(func.count())
                .select_from(KbIngestRun)
                .where(
                    KbIngestRun.priority == QoSPriority.P2_BULK.value,
                    KbIngestRun.tenant_id == tenant_id,
                    KbIngestRun.run_status.in_((IngestRunStatus.QUEUED.value, IngestRunStatus.RUNNING.value, IngestRunStatus.RETRY_WAIT.value)),
                )
            )
            or 0
        )
        if (
            queued + reservations >= max(1, settings.KB_BULK_MAX_PENDING_PER_TENANT)
            or reservations >= max(1, settings.KB_MAX_CONCURRENT_UPLOADS)
            or reserved_bytes + byte_size > settings.KB_TEMP_DISK_BUDGET_BYTES
        ):
            retry_after = max(1, settings.KB_BULK_ADMISSION_RETRY_SECONDS)
            raise CustomException(
                status_code=429,
                custom_code=42918,
                detail="租户批量上传容量已满，请稍后重试",
                data={"retry_after_seconds": retry_after},
                retry_after_seconds=retry_after,
            )
        db.add(
            KbBulkAdmission(
                admission_uid=admission_uid,
                tenant_id=tenant_id,
                byte_size=byte_size,
                expires_at=now + timedelta(seconds=max(1, settings.KB_BULK_ADMISSION_LEASE_SECONDS)),
            )
        )

    try:
        yield admission_uid
    except BaseException:
        async with db.begin():
            await db.execute(delete(KbBulkAdmission).where(KbBulkAdmission.admission_uid == admission_uid))
        raise


async def consume_bulk_admission_in_tx(db: AsyncSession, admission_uid: str | None) -> None:
    """Replace a reservation with the accepted run in the same transaction."""
    if admission_uid is None:
        return
    claimed = await db.scalar(
        delete(KbBulkAdmission)
        .where(
            KbBulkAdmission.admission_uid == admission_uid,
            KbBulkAdmission.expires_at > default_clock(),
        )
        .returning(KbBulkAdmission.admission_uid)
    )
    if claimed is None:
        raise CustomException(status_code=503, custom_code=50318, detail="批量受理名额已过期，请重试", retry_after_seconds=1)
