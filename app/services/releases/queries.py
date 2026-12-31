# -*- coding: utf-8 -*-
# @Time    : 2026-12-31 12:00:00
# @Author  : yangyuexiong
# @File    : queries.py
"""releases 域纯 SQL 轻量只读查询（供控制面周期调度探测待回填目标，零解析/向量栈依赖）。"""

from __future__ import annotations

from time import time

from sqlalchemy import and_, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.release import KbBinding


async def has_claimable_backfill_binding(
    db: AsyncSession,
    *,
    now_epoch: float | None = None,
) -> bool:
    """判断是否存在可认领的代际回填绑定（queued 到期或 running 租约过期），无工作时返回 False。"""
    current_ts = time() if now_epoch is None else float(now_epoch)
    state = KbBinding.backfill_watermark_json
    binding_id = await db.scalar(
        select(KbBinding.id)
        .where(
            KbBinding.backfill_generation.is_not(None),
            or_(
                and_(state["status"].as_string() == "queued", func.coalesce(state["retry_at"].as_float(), 0) <= current_ts),
                and_(state["status"].as_string() == "running", state["lease_until"].as_float() <= current_ts),
            ),
        )
        .limit(1),
    )
    return binding_id is not None


__all__ = ["has_claimable_backfill_binding"]
