# -*- coding: utf-8 -*-
"""在数据库事务中按构建或代际解析不可变的向量目标。"""

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.integrations.qdrant import QdrantTarget
from app.models.document import KbDocBuild
from app.models.release import KbBinding, KbRelease


async def build_vector_target(db: AsyncSession, build: KbDocBuild) -> QdrantTarget | None:
    """清理与重放必须使用构建时的发布版本。"""
    contract = await db.scalar(
        select(KbRelease.index_contract_json).where(
            KbRelease.tenant_id == build.tenant_id, KbRelease.kb_id == build.kb_id, KbRelease.release_code == build.release_code
        )
    )
    if contract is None:
        raise RuntimeError("构建发布方案缺失")
    return QdrantTarget.resolve(contract, build.tenant_id, build.kb_id, build.generation)


async def generation_vector_target(db: AsyncSession, tenant_id: str, kb_id: str, generation: int) -> QdrantTarget | None:
    """从指定代际的绑定读取目标，防止部署默认值影响旧代际。"""
    binding = (await db.execute(select(KbBinding).where(KbBinding.tenant_id == tenant_id, KbBinding.kb_id == kb_id))).scalar_one()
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
            select(KbRelease.index_contract_json).where(KbRelease.tenant_id == tenant_id, KbRelease.kb_id == kb_id, KbRelease.release_code == code)
        )
    ).scalar_one()
    return QdrantTarget.resolve(contract, tenant_id, kb_id, generation)
