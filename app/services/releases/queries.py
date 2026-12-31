# -*- coding: utf-8 -*-
# @Time    : 2026-12-31 12:00:00
# @Author  : yangyuexiong
# @File    : queries.py
"""releases 域纯 SQL 轻量查询与回填槽位预留（零解析/向量栈依赖，供控制面周期调度使用）。"""

from __future__ import annotations

from time import time

from sqlalchemy import and_, func, or_, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.transitions import Clock, default_clock
from app.models.release import KbBinding
from app.services.publication.mutations import (
    get_ingest_slot_occupancy,
    notify_ingest_slot_freed_in_tx,
)
from app.utils.uuid_tools import generate_uuid7


def _is_pg(db: AsyncSession) -> bool:
    try:
        bind = db.get_bind()
    except Exception:  # noqa: BLE001
        bind = None
    return str(getattr(getattr(bind, "dialect", None), "name", "") or "").lower() == "postgresql"


async def has_claimable_backfill_binding(
    db: AsyncSession,
    *,
    now_epoch: float | None = None,
) -> bool:
    """判断是否存在可认领且未被在途派发预留的代际回填绑定，无工作时返回 False。"""
    current_ts = time() if now_epoch is None else float(now_epoch)
    state = KbBinding.backfill_watermark_json
    binding_id = await db.scalar(
        select(KbBinding.id)
        .where(
            KbBinding.is_deleted == 0,
            KbBinding.backfill_generation.is_not(None),
            func.coalesce(state["dispatch_until"].as_float(), 0.0) <= current_ts,
            or_(
                and_(state["status"].as_string() == "queued", func.coalesce(state["retry_at"].as_float(), 0) <= current_ts),
                and_(state["status"].as_string() == "running", state["lease_until"].as_float() <= current_ts),
            ),
        )
        .limit(1),
    )
    return binding_id is not None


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
    if active_p1 + active_p2 >= effective_total or active_p2 >= max_p2_slots:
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


async def release_backfill_dispatch_slot(
    db: AsyncSession,
    *,
    binding_id: int,
    dispatch_token: str,
) -> bool:
    """派发回填失败或被取消时，按 token 原子撤销短期派发租约并唤醒派发器。"""
    is_pg = _is_pg(db)
    if is_pg:
        await db.execute(text("SELECT pg_advisory_xact_lock(1802, 1)"))

    stmt = select(KbBinding).where(KbBinding.id == int(binding_id))
    if is_pg:
        stmt = stmt.with_for_update()
    binding = await db.scalar(stmt)
    if binding is None:
        await db.commit()
        return False

    progress = dict(binding.backfill_watermark_json or {})
    if progress.get("dispatch_token") != dispatch_token:
        await db.commit()
        return False

    progress.pop("dispatch_token", None)
    progress.pop("dispatch_until", None)
    binding.backfill_watermark_json = progress
    await notify_ingest_slot_freed_in_tx(db, f"backfill:{binding_id}")
    await db.commit()
    return True


__all__ = [
    "has_claimable_backfill_binding",
    "release_backfill_dispatch_slot",
    "reserve_backfill_dispatch_slot",
]
