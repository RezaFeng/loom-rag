# -*- coding: utf-8 -*-
"""在数据库事务中按构建或代际解析不可变的混合向量目标。"""

from __future__ import annotations

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.integrations.vector_store import (
    VectorCollectionTarget,
    resolve_vector_target,
    try_resolve_vector_target,
)
from app.models.document import KbDocBuild
from app.models.release import KbBinding, KbRelease


async def build_vector_target(db: AsyncSession, build: KbDocBuild) -> VectorCollectionTarget:
    """按构建冻结的发布方案严格解析 Qdrant 混合向量目标。"""
    contract = await db.scalar(
        select(KbRelease.index_contract_json).where(
            KbRelease.tenant_id == build.tenant_id,
            KbRelease.kb_id == build.kb_id,
            KbRelease.release_code == build.release_code,
        ),
    )
    if contract is None:
        raise RuntimeError("构建发布方案缺失")
    return resolve_vector_target(
        contract,
        tenant_id=build.tenant_id,
        kb_id=build.kb_id,
        generation=int(build.generation),
    )


async def try_build_vector_target(db: AsyncSession, build: KbDocBuild) -> VectorCollectionTarget | None:
    """宽容解析构建向量目标，仅在回收已退役历史方案构建时返回 None。"""
    contract = await db.scalar(
        select(KbRelease.index_contract_json).where(
            KbRelease.tenant_id == build.tenant_id,
            KbRelease.kb_id == build.kb_id,
            KbRelease.release_code == build.release_code,
        ),
    )
    if contract is None:
        return None
    return try_resolve_vector_target(
        contract,
        tenant_id=build.tenant_id,
        kb_id=build.kb_id,
        generation=int(build.generation),
    )


async def generation_vector_target(
    db: AsyncSession,
    tenant_id: str,
    kb_id: str,
    generation: int,
) -> VectorCollectionTarget:
    """从指定代际绑定读取冻结的向量目标，防止部署默认值影响已有代际。"""
    binding = (
        await db.execute(
            select(KbBinding).where(
                KbBinding.tenant_id == tenant_id,
                KbBinding.kb_id == kb_id,
            ),
        )
    ).scalar_one()
    code: str | None
    if binding.active_generation == generation:
        code = binding.active_release_code
    elif binding.backfill_generation == generation:
        code = binding.target_release_code
    elif binding.previous_generation == generation:
        code = binding.previous_release_code
    else:
        raise ValueError("未登记的目标代际")
    contract = (
        await db.execute(
            select(KbRelease.index_contract_json).where(
                KbRelease.tenant_id == tenant_id,
                KbRelease.kb_id == kb_id,
                KbRelease.release_code == code,
            ),
        )
    ).scalar_one()
    return resolve_vector_target(
        contract,
        tenant_id=tenant_id,
        kb_id=kb_id,
        generation=int(generation),
    )


__all__ = [
    "build_vector_target",
    "generation_vector_target",
    "try_build_vector_target",
]
