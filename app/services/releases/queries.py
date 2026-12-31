# -*- coding: utf-8 -*-
# @Time    : 2026-12-31 12:00:00
# @Author  : yangyuexiong
# @File    : queries.py
"""releases 域纯 SQL 轻量只读查询（零解析/向量栈依赖，供控制面周期提示探测待回填目标）。"""

from __future__ import annotations

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.transitions import Clock, default_clock
from app.services.ingestion.admission import (
    get_earliest_claimable_backfill_update_time,
    read_pg_clock_after_lock,
)


async def has_claimable_backfill_binding(
    db: AsyncSession,
    *,
    allow_bulk: bool = True,
    clock: Clock = default_clock,
) -> bool:
    """只读判断是否存在可认领代际回填绑定（复用 admission 统一可认领谓词与 PG 时钟），无工作时返回 False。"""
    if not allow_bulk:
        return False
    _, now_epoch, _ = await read_pg_clock_after_lock(db, clock=clock)
    earliest = await get_earliest_claimable_backfill_update_time(
        db,
        now_epoch=now_epoch,
        allow_bulk=allow_bulk,
    )
    return earliest is not None


__all__ = [
    "has_claimable_backfill_binding",
]
