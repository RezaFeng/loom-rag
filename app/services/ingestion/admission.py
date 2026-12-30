# -*- coding: utf-8 -*-
"""PostgreSQL 批量提交受理限制。"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import Any
from uuid import UUID

from sqlalchemy import delete, false, func, insert, literal, select, text, true
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import BaseConfig
from app.core.custom_exception import CustomException
from app.core.enums import IngestRunStatus, QoSPriority
from app.core.transitions import default_clock
from app.models.base import ShanghaiDateTime
from app.models.document import KbBulkAdmission, KbIngestRun
from app.utils.uuid_tools import generate_uuid7


def _build_pg_reserve_bulk_admission_stmt(
    *,
    admission_uid: str,
    tenant_id: str,
    byte_size: int,
    now: Any,
    expires_at: Any,
    settings: BaseConfig,
) -> Any:
    """Build a single SQLAlchemy Core PG CTE for advisory lock, expiry prune, budget check, and insert."""
    lock_cte = select(func.pg_advisory_xact_lock(1801, func.hashtext(tenant_id)).label("locked")).cte("_lock")
    pruned_cte = (
        delete(KbBulkAdmission).where(KbBulkAdmission.tenant_id == tenant_id, KbBulkAdmission.expires_at <= now).returning(KbBulkAdmission.id).cte("pruned")
    )
    active_res_cte = (
        select(
            func.count().label("cnt"),
            func.coalesce(func.sum(KbBulkAdmission.byte_size), 0).label("total_bytes"),
        )
        .select_from(KbBulkAdmission)
        .where(KbBulkAdmission.tenant_id == tenant_id, KbBulkAdmission.expires_at > now)
        .cte("active_res")
    )
    queued_cte = (
        select(func.count().label("cnt"))
        .select_from(KbIngestRun)
        .where(
            KbIngestRun.priority == QoSPriority.P2_BULK.value,
            KbIngestRun.tenant_id == tenant_id,
            KbIngestRun.run_status.in_(
                (IngestRunStatus.QUEUED.value, IngestRunStatus.RUNNING.value, IngestRunStatus.RETRY_WAIT.value),
            ),
        )
        .cte("queued")
    )
    select_values = (
        select(
            literal(admission_uid),
            literal(tenant_id),
            literal(int(byte_size)),
            literal(expires_at, type_=ShanghaiDateTime()),
        )
        .select_from(lock_cte.join(active_res_cte, true()).join(queued_cte, true()).outerjoin(pruned_cte, false()))
        .where(
            (queued_cte.c.cnt + active_res_cte.c.cnt) < max(1, settings.KB_BULK_MAX_PENDING_PER_TENANT),
            active_res_cte.c.cnt < max(1, settings.KB_MAX_CONCURRENT_UPLOADS),
            (active_res_cte.c.total_bytes + int(byte_size)) <= int(settings.KB_TEMP_DISK_BUDGET_BYTES),
        )
        .limit(1)
    )
    return (
        insert(KbBulkAdmission)
        .from_select(
            [
                KbBulkAdmission.admission_uid,
                KbBulkAdmission.tenant_id,
                KbBulkAdmission.byte_size,
                KbBulkAdmission.expires_at,
            ],
            select_values,
        )
        .returning(KbBulkAdmission.admission_uid)
    )


async def _reserve_bulk_admission_pg(
    db: AsyncSession,
    *,
    admission_uid: str,
    tenant_id: str,
    byte_size: int,
    settings: BaseConfig,
) -> bool:
    """Execute advisory lock, expiry prune, capacity check, and insert as one PG Core CTE."""
    now = default_clock()
    expires_at = now + timedelta(seconds=max(1, settings.KB_BULK_ADMISSION_LEASE_SECONDS))
    stmt = _build_pg_reserve_bulk_admission_stmt(
        admission_uid=admission_uid,
        tenant_id=tenant_id,
        byte_size=byte_size,
        now=now,
        expires_at=expires_at,
        settings=settings,
    )
    inserted_uid = await db.scalar(stmt)
    return inserted_uid is not None


async def _reserve_bulk_admission_sqlite(
    db: AsyncSession,
    *,
    admission_uid: str,
    tenant_id: str,
    byte_size: int,
    settings: BaseConfig,
) -> bool:
    """SQLite-safe reservation path using BEGIN IMMEDIATE."""
    await db.execute(text("BEGIN IMMEDIATE"))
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
        return False
    db.add(
        KbBulkAdmission(
            admission_uid=admission_uid,
            tenant_id=tenant_id,
            byte_size=byte_size,
            expires_at=now + timedelta(seconds=max(1, settings.KB_BULK_ADMISSION_LEASE_SECONDS)),
        )
    )
    return True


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
        if db.get_bind().dialect.name == "postgresql":
            reserved = await _reserve_bulk_admission_pg(
                db,
                admission_uid=admission_uid,
                tenant_id=tenant_id,
                byte_size=byte_size,
                settings=settings,
            )
        else:
            reserved = await _reserve_bulk_admission_sqlite(
                db,
                admission_uid=admission_uid,
                tenant_id=tenant_id,
                byte_size=byte_size,
                settings=settings,
            )
        if not reserved:
            retry_after = max(1, settings.KB_BULK_ADMISSION_RETRY_SECONDS)
            raise CustomException(
                status_code=429,
                custom_code=42918,
                detail="租户批量上传容量已满，请稍后重试",
                data={"retry_after_seconds": retry_after},
                retry_after_seconds=retry_after,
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
