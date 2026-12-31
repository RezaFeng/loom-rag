# -*- coding: utf-8 -*-
"""PostgreSQL 批量提交受理限制。"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from typing import Any
from uuid import UUID
from zoneinfo import ZoneInfo

from sqlalchemy import and_, delete, false, func, insert, literal, or_, select, text, true, union_all
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased

from app.core.config import BaseConfig
from app.core.custom_exception import CustomException
from app.core.enums import IngestRunStatus, OutboxEventType, OutboxTargetStatus, QoSPriority
from app.core.transitions import Clock, default_clock, normalize_clock_time
from app.models.base import ShanghaiDateTime
from app.models.document import KbBulkAdmission, KbIngestRun
from app.models.operations import KbQosPolicy
from app.models.outbox import KbOutboxEvent
from app.models.release import KbBinding
from app.utils.uuid_tools import generate_uuid7

_SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")


def shanghai_naive_to_epoch(dt: datetime) -> float:
    """将无时区上海本地时间转为真实 Unix UTC 秒，避免 TZ=UTC 容器产生 +8 小时偏移。"""
    if dt.tzinfo is None:
        return dt.replace(tzinfo=_SHANGHAI_TZ).timestamp()
    return dt.timestamp()


def epoch_to_shanghai_naive(epoch_seconds: float) -> datetime:
    """将真实 Unix UTC 秒转为无时区上海本地时间。"""
    return datetime.fromtimestamp(float(epoch_seconds), tz=_SHANGHAI_TZ).replace(tzinfo=None)


def is_postgresql_session(db: AsyncSession) -> bool:
    """判断当前异步数据库会话是否绑定 PostgreSQL 方言。"""
    try:
        bind = db.get_bind()
    except Exception:  # noqa: BLE001
        bind = None
    return str(getattr(getattr(bind, "dialect", None), "name", "") or "").lower() == "postgresql"


async def read_pg_clock_after_lock(
    db: AsyncSession,
    *,
    clock: Clock = default_clock,
) -> tuple[datetime, float, bool]:
    """在已持锁上下文中读取权威时钟，返回 (上海无时区时间, UTC 纪元秒, 是否 PostgreSQL)。"""
    is_pg = is_postgresql_session(db)
    if is_pg and clock is default_clock:
        pg_now = await db.scalar(select(func.clock_timestamp()))
        if isinstance(pg_now, datetime):
            now_epoch = pg_now.timestamp() if pg_now.tzinfo is not None else shanghai_naive_to_epoch(pg_now)
            now_sh = pg_now.astimezone(_SHANGHAI_TZ).replace(tzinfo=None) if pg_now.tzinfo is not None else pg_now
            return now_sh, float(now_epoch), True
    now_sh = normalize_clock_time(clock())
    return now_sh, float(shanghai_naive_to_epoch(now_sh)), is_pg


async def acquire_heavy_capacity_lock_and_clock(
    db: AsyncSession,
    *,
    clock: Clock = default_clock,
) -> tuple[datetime, float, bool]:
    """获取重任务全局唯一容量协调锁 `(1802, 1)` 后读取单次 PG 时钟。"""
    if is_postgresql_session(db):
        await db.execute(text("SELECT pg_advisory_xact_lock(1802, 1)"))
    return await read_pg_clock_after_lock(db, clock=clock)


def compute_heavy_slot_budgets(
    *,
    total_slots: int,
    reserved_p1_slots: int,
    active_p1: int,
    active_p2: int,
    allow_bulk: bool = True,
) -> tuple[int, int, int, int]:
    """计算重任务 Guard-Channel 容量参数 `(C, R, F, F2)`，保证 `R <= C - 1` 与 `N2 <= C - R`。"""
    effective_total = max(1, int(total_slots))
    effective_reserved_p1 = min(max(0, int(reserved_p1_slots)), effective_total - 1)
    max_p2_slots = effective_total - effective_reserved_p1
    free_total = max(0, effective_total - int(active_p1) - int(active_p2))
    free_p2 = min(free_total, max(0, max_p2_slots - int(active_p2))) if allow_bulk else 0
    return effective_total, effective_reserved_p1, free_total, free_p2


def build_claimable_backfill_conditions(now_epoch: float) -> tuple[Any, ...]:
    """构建控制面探测、老化让行与 Worker 认领共用的统一回填可认领 SQL 谓词（含异常空租约恢复）。"""
    bf_state = KbBinding.backfill_watermark_json
    paused_tenant = (
        select(KbQosPolicy.id)
        .where(
            KbQosPolicy.tenant_id == KbBinding.tenant_id,
            KbQosPolicy.policy_scope == "default",
            KbQosPolicy.pause_bulk.is_(True),
        )
        .exists()
    )
    return (
        KbBinding.is_deleted == 0,
        KbBinding.backfill_generation.is_not(None),
        ~paused_tenant,
        or_(
            and_(
                bf_state["status"].as_string() == "queued",
                func.coalesce(bf_state["retry_at"].as_float(), 0.0) <= float(now_epoch),
            ),
            and_(
                bf_state["status"].as_string() == "running",
                or_(
                    bf_state["lease_until"].as_float().is_(None),
                    bf_state["lease_until"].as_float() <= float(now_epoch),
                ),
            ),
        ),
    )


async def get_earliest_claimable_backfill_update_time(
    db: AsyncSession,
    *,
    now_epoch: float,
    allow_bulk: bool = True,
) -> datetime | None:
    """只读查询最早可认领回填绑定的 `update_time`；全局退避或无目标时返回 `None`。"""
    if not allow_bulk:
        return None
    earliest = await db.scalar(
        select(func.min(KbBinding.update_time)).where(*build_claimable_backfill_conditions(now_epoch)),
    )
    return earliest if isinstance(earliest, datetime) else None


async def get_heavy_slot_occupancy(
    db: AsyncSession,
    *,
    now_sh: datetime | None = None,
    now_epoch: float | None = None,
    clock: Clock = default_clock,
) -> tuple[int, int]:
    """以单条 SQL `UNION ALL` 快照统计当前重任务有效占槽 `(active_p1, active_p2)`（入库 + 运行中回填）。"""
    if now_sh is None or now_epoch is None:
        resolved_sh, resolved_epoch, _ = await read_pg_clock_after_lock(db, clock=clock)
        eff_sh = resolved_sh if now_sh is None else normalize_clock_time(now_sh)
        eff_epoch = resolved_epoch if now_epoch is None else float(now_epoch)
    else:
        eff_sh = normalize_clock_time(now_sh)
        eff_epoch = float(now_epoch)

    newer = aliased(KbOutboxEvent)
    latest = (
        ~select(newer.id)
        .where(
            newer.dispatch_run_uid == KbOutboxEvent.dispatch_run_uid,
            newer.event_type == OutboxEventType.DISPATCH_INGEST.value,
            newer.id > KbOutboxEvent.id,
        )
        .exists()
    )
    dispatched_queued = (
        select(KbOutboxEvent.id)
        .where(
            KbOutboxEvent.dispatch_run_uid == KbIngestRun.run_uid,
            KbOutboxEvent.event_type == OutboxEventType.DISPATCH_INGEST.value,
            latest,
            or_(
                KbOutboxEvent.target_status == OutboxTargetStatus.DELIVERED.value,
                and_(
                    KbOutboxEvent.target_status == OutboxTargetStatus.IN_FLIGHT.value,
                    KbOutboxEvent.locked_until.is_not(None),
                    KbOutboxEvent.locked_until > eff_sh,
                ),
            ),
        )
        .exists()
    )
    run_slots = select(
        KbIngestRun.priority.label("priority"),
        literal(1).label("slot_unit"),
    ).where(
        KbIngestRun.is_deleted == 0,
        or_(
            and_(
                KbIngestRun.run_status == IngestRunStatus.RUNNING.value,
                KbIngestRun.lease_expires_at.is_not(None),
                KbIngestRun.lease_expires_at > eff_sh,
            ),
            and_(
                KbIngestRun.run_status == IngestRunStatus.QUEUED.value,
                dispatched_queued,
            ),
        ),
    )

    bf_state = KbBinding.backfill_watermark_json
    backfill_slots = select(
        literal(QoSPriority.P2_BULK.value).label("priority"),
        literal(1).label("slot_unit"),
    ).where(
        KbBinding.is_deleted == 0,
        KbBinding.backfill_generation.is_not(None),
        bf_state["status"].as_string() == "running",
        bf_state["lease_until"].as_float().is_not(None),
        bf_state["lease_until"].as_float() > eff_epoch,
    )

    combined = union_all(run_slots, backfill_slots).subquery("active_heavy_slots")
    rows = (
        await db.execute(
            select(combined.c.priority, func.count()).group_by(combined.c.priority),
        )
    ).all()

    counts: dict[str, int] = {
        QoSPriority.P1_FASTTRACK.value: 0,
        QoSPriority.P2_BULK.value: 0,
    }
    for priority_val, cnt in rows:
        key = str(priority_val or "")
        if key in counts:
            counts[key] += int(cnt or 0)
    return counts[QoSPriority.P1_FASTTRACK.value], counts[QoSPriority.P2_BULK.value]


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
