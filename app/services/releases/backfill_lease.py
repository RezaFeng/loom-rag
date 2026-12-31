# -*- coding: utf-8 -*-
# @Time    : 2026-12-31 13:30:00
# @Author  : yangyuexiong
# @File    : backfill_lease.py
"""releases 域轻量回填派发槽位预留与释放写原语（零解析/向量栈依赖，供控制面周期调度使用）。"""

from __future__ import annotations

from time import time

from sqlalchemy import and_, func, or_, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.transitions import Clock, default_clock
from app.models.release import KbBinding
from app.services.publication.mutations import (
    claim_periodic_cadence_in_tx,
    get_ingest_slot_occupancy,
    is_periodic_cadence_due_in_pg,
    is_urgent_orphan_gc_pending,
    notify_ingest_slot_freed_in_tx,
    release_periodic_cadence_in_tx,
)
from app.utils.uuid_tools import generate_uuid7


def _is_pg(db: AsyncSession) -> bool:
    try:
        bind = db.get_bind()
    except Exception:  # noqa: BLE001
        bind = None
    return str(getattr(getattr(bind, "dialect", None), "name", "") or "").lower() == "postgresql"


async def reserve_backfill_dispatch_slot(
    db: AsyncSession,
    *,
    total_slots: int = 4,
    reserved_p1_slots: int = 1,
    dispatch_lease_seconds: float = 15.0,
    now_epoch: float | None = None,
    clock: Clock = default_clock,
) -> tuple[tuple[int, str] | None, int, int]:
    """在全局单锁 `(1802, 1)` 下按共享 P2 预算预留 1 条可认领回填绑定并写入短期派发租约。"""
    is_pg = _is_pg(db)
    if is_pg:
        await db.execute(text("SELECT pg_advisory_xact_lock(1802, 1)"))

    current_ts = time() if now_epoch is None else float(now_epoch)
    effective_total = max(1, int(total_slots))
    effective_reserved_p1 = min(max(0, int(reserved_p1_slots)), max(0, effective_total - 1))
    max_p2_slots = effective_total - effective_reserved_p1

    active_p1, active_p2 = await get_ingest_slot_occupancy(db, clock=clock)
    urgent_orphan_pending = await is_urgent_orphan_gc_pending(db)
    free_total = max(0, effective_total - (active_p1 + active_p2) - (1 if urgent_orphan_pending else 0))
    free_p2 = max(0, max_p2_slots - active_p2 - (1 if urgent_orphan_pending else 0))
    if free_total <= 0 or free_p2 <= 0:
        await db.commit()
        return None, active_p1, active_p2

    state = KbBinding.backfill_watermark_json
    stmt = (
        select(KbBinding)
        .where(
            KbBinding.is_deleted == 0,
            KbBinding.backfill_generation.is_not(None),
            func.coalesce(state["dispatch_until"].as_float(), 0.0) <= current_ts,
            or_(
                and_(state["status"].as_string() == "queued", func.coalesce(state["retry_at"].as_float(), 0) <= current_ts),
                and_(state["status"].as_string() == "running", state["lease_until"].as_float() <= current_ts),
            ),
        )
        .order_by(KbBinding.update_time, KbBinding.id)
        .limit(1)
    )
    if is_pg:
        stmt = stmt.with_for_update(skip_locked=True)

    binding = await db.scalar(stmt)
    if binding is None:
        await db.commit()
        return None, active_p1, active_p2

    token = generate_uuid7()
    progress = dict(binding.backfill_watermark_json or {})
    progress["dispatch_token"] = token
    progress["dispatch_until"] = current_ts + max(5.0, float(dispatch_lease_seconds))
    binding.backfill_watermark_json = progress
    await db.commit()
    return (int(binding.id), token), active_p1, active_p2 + 1


async def claim_backfill_periodic_dispatch_in_pg(
    db: AsyncSession,
    *,
    send_lease_seconds: float,
    total_slots: int = 4,
    reserved_p1_slots: int = 1,
    dispatch_lease_seconds: float = 15.0,
    now_epoch: float | None = None,
    clock: Clock = default_clock,
) -> tuple[str | None, tuple[int, str] | None, int, int, str]:
    """在单事务（固定锁序 1802,1 -> 1802,2）内原子完成回填周期短租约与绑定槽位预留，消除跨事务空窗。"""
    is_pg = _is_pg(db)
    if is_pg:
        await db.execute(text("SELECT pg_advisory_xact_lock(1802, 1)"))
        await db.execute(text("SELECT pg_advisory_xact_lock(1802, 2)"))

    current_ts = time() if now_epoch is None else float(now_epoch)
    effective_total = max(1, int(total_slots))
    effective_reserved_p1 = min(max(0, int(reserved_p1_slots)), max(0, effective_total - 1))
    max_p2_slots = effective_total - effective_reserved_p1

    active_p1, active_p2 = await get_ingest_slot_occupancy(db, clock=clock)
    if not await is_periodic_cadence_due_in_pg(db, cadence_key="generation-backfill-10s", now_epoch=now_epoch, clock=clock):
        await db.commit()
        return None, None, active_p1, active_p2, "cooldown"

    urgent_orphan_pending = await is_urgent_orphan_gc_pending(db)
    free_total = max(0, effective_total - (active_p1 + active_p2) - (1 if urgent_orphan_pending else 0))
    free_p2 = max(0, max_p2_slots - active_p2 - (1 if urgent_orphan_pending else 0))
    if free_total <= 0 or free_p2 <= 0:
        await db.commit()
        return None, None, active_p1, active_p2, "deferred_pool_busy"

    state = KbBinding.backfill_watermark_json
    stmt = (
        select(KbBinding)
        .where(
            KbBinding.is_deleted == 0,
            KbBinding.backfill_generation.is_not(None),
            func.coalesce(state["dispatch_until"].as_float(), 0.0) <= current_ts,
            or_(
                and_(state["status"].as_string() == "queued", func.coalesce(state["retry_at"].as_float(), 0) <= current_ts),
                and_(state["status"].as_string() == "running", state["lease_until"].as_float() <= current_ts),
            ),
        )
        .order_by(KbBinding.update_time, KbBinding.id)
        .limit(1)
    )
    if is_pg:
        stmt = stmt.with_for_update(skip_locked=True)

    binding = await db.scalar(stmt)
    if binding is None:
        await db.commit()
        return None, None, active_p1, active_p2, "idle_no_binding"

    cadence_token = await claim_periodic_cadence_in_tx(
        db,
        cadence_key="generation-backfill-10s",
        send_lease_seconds=send_lease_seconds,
        now_epoch=now_epoch,
        clock=clock,
    )
    if cadence_token is None:
        await db.commit()
        return None, None, active_p1, active_p2, "cooldown"

    binding_token = generate_uuid7()
    progress = dict(binding.backfill_watermark_json or {})
    progress["dispatch_token"] = binding_token
    progress["dispatch_until"] = current_ts + max(5.0, float(dispatch_lease_seconds))
    binding.backfill_watermark_json = progress
    await db.commit()
    return cadence_token, (int(binding.id), binding_token), active_p1, active_p2 + 1, "claimed"


async def rollback_backfill_periodic_dispatch_in_pg(
    db: AsyncSession,
    *,
    binding_id: int,
    binding_token: str,
    cadence_token: str,
    now_epoch: float | None = None,
    clock: Clock = default_clock,
) -> None:
    """在单事务（固定锁序 1802,1 -> 1802,2）内原子撤销回填槽位预留与周期发送短租约，避免跨会话部分回滚。"""
    is_pg = _is_pg(db)
    if is_pg:
        await db.execute(text("SELECT pg_advisory_xact_lock(1802, 1)"))

    stmt = select(KbBinding).where(KbBinding.id == int(binding_id))
    if is_pg:
        stmt = stmt.with_for_update()
    binding = await db.scalar(stmt)
    if binding is not None:
        progress = dict(binding.backfill_watermark_json or {})
        if progress.get("dispatch_token") == binding_token:
            progress.pop("dispatch_token", None)
            progress.pop("dispatch_until", None)
            binding.backfill_watermark_json = progress
            await notify_ingest_slot_freed_in_tx(db, f"backfill:{binding_id}")

    if str(cadence_token or "").strip():
        await release_periodic_cadence_in_tx(
            db,
            cadence_key="generation-backfill-10s",
            token=str(cadence_token).strip(),
            now_epoch=now_epoch,
            clock=clock,
        )

    await db.commit()


__all__ = [
    "claim_backfill_periodic_dispatch_in_pg",
    "reserve_backfill_dispatch_slot",
    "rollback_backfill_periodic_dispatch_in_pg",
]
