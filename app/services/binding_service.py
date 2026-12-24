# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:08:00
# @Author  : yangyuexiong
# @File    : binding_service.py
"""不可变发布版本登记与知识库绑定 CAS 原子切换服务。"""

from typing import Any, cast

from sqlalchemy import select, update
from sqlalchemy.engine import CursorResult
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums import ReleaseStatus
from app.models.release import KbBinding, KbRelease


async def register_immutable_release(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    release_code: str,
    release_version: int,
    compiled_digest: str,
    definition_json: dict[str, Any],
    index_contract_json: dict[str, Any],
    dependency_lock_json: dict[str, Any] | None = None,
    creator: str | None = None,
    auto_commit: bool = True,
) -> KbRelease:
    """登记不可变知识库发布快照，严禁覆写既有 release_code。

    Args:
        db: 异步数据库会话。
        tenant_id: 租户标识。
        kb_id: 知识库标识。
        release_code: 知识库范围内唯一的发布编码。
        release_version: 单调递增的发布序号。
        compiled_digest: 编译后的配置与模型摘要。
        definition_json: 发布时刻的完整算子与流程定义快照。
        index_contract_json: 索引映射与向量空间契约快照。
        dependency_lock_json: 外部依赖与模型版本锁快照。
        creator: 发布创建人标识。
        auto_commit: 是否自动提交事务；为 False 时仅 flush，由外层事务统一提交或回滚。

    Returns:
        持久化后的不可变 KbRelease 记录。

    Raises:
        CustomException: 当同租户、同知识库下 release_code 已存在时抛出 409 冲突异常。
    """
    existing = (
        await db.execute(
            select(KbRelease).where(
                KbRelease.tenant_id == tenant_id,
                KbRelease.kb_id == kb_id,
                KbRelease.release_code == release_code,
            ),
        )
    ).scalar_one_or_none()
    if existing is not None:
        raise CustomException(
            status_code=409,
            detail=f"发布版本已存在且不可覆写: tenant_id={tenant_id}, kb_id={kb_id}, release_code={release_code}",
            custom_code=40910,
        )

    release = KbRelease(
        tenant_id=tenant_id,
        kb_id=kb_id,
        release_code=release_code,
        release_version=release_version,
        release_status=ReleaseStatus.PUBLISHED.value,
        compiled_digest=compiled_digest,
        dependency_lock_json=dependency_lock_json or {},
        definition_json=definition_json,
        index_contract_json=index_contract_json,
        creator=creator,
    )
    db.add(release)
    await db.flush()
    if auto_commit:
        await db.commit()
    await db.refresh(release)
    return release


async def switch_binding_cas(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    target_release_code: str,
    target_generation: int | None = None,
    expected_revision: int | None = None,
    auto_commit: bool = True,
) -> KbBinding:
    """基于乐观锁版本号 CAS 原子切换知识库当前生效发布版本与索引代际。

    Args:
        db: 异步数据库会话。
        tenant_id: 租户标识。
        kb_id: 知识库标识。
        target_release_code: 目标切换的已发布 release_code。
        target_generation: 可选的目标索引代际；为空时首次绑定默认为 1，后续切换沿用当前代际。
        expected_revision: 期望的当前绑定版本号；首次绑定允许 None 或 0，已有绑定必须显式提供。
        auto_commit: 是否自动提交事务；为 False 时仅 flush，由外层事务统一提交或回滚。

    Returns:
        切换并刷新后的 KbBinding 记录。

    Raises:
        CustomException: 当目标发布不存在（404）、目标发布非 PUBLISHED 状态（409）或 CAS 版本冲突（409）时抛出。
    """
    target_release = (
        await db.execute(
            select(KbRelease).where(
                KbRelease.tenant_id == tenant_id,
                KbRelease.kb_id == kb_id,
                KbRelease.release_code == target_release_code,
            ),
        )
    ).scalar_one_or_none()
    if target_release is None:
        raise CustomException(
            status_code=404,
            detail=f"目标发布版本不存在: tenant_id={tenant_id}, kb_id={kb_id}, release_code={target_release_code}",
            custom_code=40411,
        )
    if target_release.release_status != ReleaseStatus.PUBLISHED.value:
        raise CustomException(
            status_code=409,
            detail=f"目标发布版本未处于可切换状态: release_code={target_release_code}, status={target_release.release_status}",
            custom_code=40912,
        )

    existing_binding = (
        await db.execute(
            select(KbBinding).where(
                KbBinding.tenant_id == tenant_id,
                KbBinding.kb_id == kb_id,
            ),
        )
    ).scalar_one_or_none()

    if existing_binding is None:
        if expected_revision not in (None, 0):
            raise CustomException(
                status_code=409,
                detail=f"知识库尚无绑定记录，期望版本号不匹配: expected_revision={expected_revision}",
                custom_code=40911,
            )
        binding = KbBinding(
            tenant_id=tenant_id,
            kb_id=kb_id,
            active_release_code=target_release_code,
            active_generation=target_generation or 1,
            revision=1,
            previous_release_code=None,
        )
        db.add(binding)
        await db.flush()
        if auto_commit:
            await db.commit()
        await db.refresh(binding)
        return binding

    if expected_revision is None:
        raise CustomException(
            status_code=409,
            detail=f"已有绑定切换必须显式提供 expected_revision: tenant_id={tenant_id}, kb_id={kb_id}",
            custom_code=40911,
        )

    stmt = (
        update(KbBinding)
        .where(
            KbBinding.tenant_id == tenant_id,
            KbBinding.kb_id == kb_id,
            KbBinding.revision == expected_revision,
        )
        .values(
            previous_release_code=KbBinding.active_release_code,
            active_release_code=target_release_code,
            active_generation=target_generation if target_generation is not None else KbBinding.active_generation,
            revision=KbBinding.revision + 1,
        )
        .execution_options(synchronize_session="fetch")
    )
    result = cast(CursorResult[Any], await db.execute(stmt))
    if (result.rowcount or 0) == 0:
        raise CustomException(
            status_code=409,
            detail=f"知识库绑定 CAS 切换冲突: tenant_id={tenant_id}, kb_id={kb_id}, expected_revision={expected_revision}",
            custom_code=40911,
        )

    if auto_commit:
        await db.commit()
    else:
        await db.flush()
    updated_binding = (
        await db.execute(
            select(KbBinding).where(
                KbBinding.tenant_id == tenant_id,
                KbBinding.kb_id == kb_id,
            ),
        )
    ).scalar_one()
    await db.refresh(updated_binding)
    return updated_binding
