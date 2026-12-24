# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:08:00
# @Author  : yangyuexiong
# @File    : outbox_service.py
"""多实例事务发件箱（Outbox）幂等入队、租约认领与位掩码确认服务。"""

from datetime import timedelta
from typing import Any

from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums import OutboxEventType
from app.models.base import shanghai_now
from app.models.outbox import KbOutboxEvent


def is_outbox_target_completed(done_mask: int, target_mask: int) -> bool:
    """按位判定发件箱事件的所有目标位是否均已确认完成。"""
    return (done_mask & target_mask) == target_mask


def has_outbox_target_bit(target_mask: int, target_bit: int) -> bool:
    """按位判定指定目标位掩码是否命中事件的目标位集合。"""
    return target_bit > 0 and (target_mask & target_bit) != 0


async def enqueue_outbox_event(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    doc_version: int,
    build_uid: str | None,
    dedup_key: str,
    event_type: OutboxEventType,
    payload: dict[str, Any],
    target_mask: int = 1,
) -> KbOutboxEvent:
    """按 dedup_key 幂等写入事务发件箱事件。

    Args:
        db: 异步数据库会话。
        tenant_id: 租户标识。
        kb_id: 知识库标识。
        doc_uid: 文档唯一标识。
        doc_version: 文档源版本号。
        build_uid: 关联构建标识，可为空。
        dedup_key: 全局幂等去重键。
        event_type: 发件箱事件类型枚举。
        payload: 事件载荷字典。
        target_mask: 目标消费位掩码，所有目标位确认后事件完成。

    Returns:
        已存在或新创建的 KbOutboxEvent 记录。

    Raises:
        ValueError: 当 target_mask 小于 1 时抛出。
    """
    if target_mask < 1:
        raise ValueError("target_mask 必须大于等于 1")

    existing = (
        await db.execute(
            select(KbOutboxEvent).where(KbOutboxEvent.dedup_key == dedup_key),
        )
    ).scalar_one_or_none()
    if existing is not None:
        return existing

    event = KbOutboxEvent(
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=doc_uid,
        doc_version=doc_version,
        build_uid=build_uid,
        dedup_key=dedup_key,
        event_type=event_type.value,
        payload_json=payload,
        target_mask=target_mask,
        done_mask=0,
        locked_until=None,
        retry_count=0,
    )
    db.add(event)
    await db.flush()
    await db.commit()
    await db.refresh(event)
    return event


async def claim_pending_outbox_batch(
    db: AsyncSession,
    *,
    batch_size: int = 50,
    lease_seconds: int = 30,
) -> list[KbOutboxEvent]:
    """按租约机制批量认领待消费或租约过期的发件箱事件。

    Args:
        db: 异步数据库会话。
        batch_size: 单批次最大认领条数。
        lease_seconds: 租约锁定时长（秒）。

    Returns:
        本次成功认领并写入租约截止时间的 KbOutboxEvent 列表。

    Raises:
        ValueError: 当 batch_size 或 lease_seconds 小于 1 时抛出。
    """
    if batch_size < 1:
        raise ValueError("batch_size 必须大于等于 1")
    if lease_seconds < 1:
        raise ValueError("lease_seconds 必须大于等于 1")

    now = shanghai_now(naive=True)
    lease_deadline = now + timedelta(seconds=lease_seconds)
    stmt = (
        select(KbOutboxEvent)
        .where(
            KbOutboxEvent.done_mask.bitwise_and(KbOutboxEvent.target_mask) != KbOutboxEvent.target_mask,
            or_(
                KbOutboxEvent.locked_until.is_(None),
                KbOutboxEvent.locked_until <= now,
            ),
        )
        .order_by(KbOutboxEvent.id.asc())
        .limit(batch_size)
    )
    connection = await db.connection()
    if connection.dialect.name == "postgresql":
        stmt = stmt.with_for_update(skip_locked=True)

    events = list((await db.execute(stmt)).scalars().all())
    for event in events:
        event.locked_until = lease_deadline

    await db.commit()
    return events


async def ack_outbox_target(
    db: AsyncSession,
    *,
    event_id: int,
    completed_bit: int,
) -> int:
    """确认发件箱事件的指定目标位，全部目标完成后释放租约锁。

    Args:
        db: 异步数据库会话。
        event_id: 发件箱事件主键 ID。
        completed_bit: 已完成的目标位掩码值。

    Returns:
        按位或更新后的 done_mask 值。

    Raises:
        ValueError: 当 completed_bit 小于等于 0 或未命中 target_mask 时抛出。
        CustomException: 当指定 event_id 不存在时抛出 404 异常。
    """
    if completed_bit <= 0:
        raise ValueError("completed_bit 必须为正整数位掩码")

    event = (
        await db.execute(
            select(KbOutboxEvent).where(KbOutboxEvent.id == event_id),
        )
    ).scalar_one_or_none()
    if event is None:
        raise CustomException(
            status_code=404,
            detail=f"Outbox 事件不存在: event_id={event_id}",
            custom_code=40410,
        )

    target_mask = int(event.target_mask)
    if not has_outbox_target_bit(target_mask, completed_bit):
        raise ValueError(f"completed_bit={completed_bit} 未命中事件目标位掩码 target_mask={target_mask}")

    updated_mask = int(event.done_mask) | (completed_bit & target_mask)
    event.done_mask = updated_mask
    if is_outbox_target_completed(updated_mask, target_mask):
        event.locked_until = None
    await db.commit()
    return updated_mask


async def fail_outbox_attempt(
    db: AsyncSession,
    *,
    event_id: int,
    backoff_seconds: int = 15,
) -> int:
    """记录发件箱事件消费失败并设置退避重试时间。

    Args:
        db: 异步数据库会话。
        event_id: 发件箱事件主键 ID。
        backoff_seconds: 失败后的退避等待秒数。

    Returns:
        递增后的 retry_count 值。

    Raises:
        ValueError: 当 backoff_seconds 小于 0 时抛出。
        CustomException: 当指定 event_id 不存在时抛出 404 异常。
    """
    if backoff_seconds < 0:
        raise ValueError("backoff_seconds 不能为负数")

    event = (
        await db.execute(
            select(KbOutboxEvent).where(KbOutboxEvent.id == event_id),
        )
    ).scalar_one_or_none()
    if event is None:
        raise CustomException(
            status_code=404,
            detail=f"Outbox 事件不存在: event_id={event_id}",
            custom_code=40410,
        )

    updated_retry = int(event.retry_count) + 1
    event.retry_count = updated_retry
    event.locked_until = shanghai_now(naive=True) + timedelta(seconds=backoff_seconds)
    await db.commit()
    return updated_retry
