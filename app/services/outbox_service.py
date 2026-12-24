# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:08:00
# @Author  : yangyuexiong
# @File    : outbox_service.py
"""多实例事务发件箱（Outbox）幂等入队、租约认领与位掩码确认服务。"""

import re
from datetime import timedelta
from typing import Any

from loguru import logger
from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import BaseConfig, get_config
from app.core.custom_exception import CustomException
from app.core.enums import OutboxEventType
from app.integrations.opensearch import BulkClassification, OpenSearchGateway, classify_bulk_items
from app.models.base import shanghai_now
from app.models.document import KbDocChunk
from app.models.outbox import KbOutboxEvent
from app.retrieval.index_backend import HybridChunkIndexStore, chunk_index_store, chunk_record_from_orm

_INDEX_SEGMENT_SANITIZE_PATTERN = re.compile(r"[^a-z0-9_-]+")


def _build_opensearch_index_name(tenant_id: str, kb_id: str) -> str:
    """按租户与知识库生成规范化的 OpenSearch 索引名。"""
    tenant_part = _INDEX_SEGMENT_SANITIZE_PATTERN.sub("_", tenant_id.strip().lower()).strip("_") or "default"
    kb_part = _INDEX_SEGMENT_SANITIZE_PATTERN.sub("_", kb_id.strip().lower()).strip("_") or "default"
    return f"kb_chunks_{tenant_part}_{kb_part}"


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
    auto_commit: bool = True,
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
        auto_commit: 是否在写入后自动提交事务；为 ``False`` 时由外层事务统一原子提交。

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
    if auto_commit:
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


def _coerce_bulk_classification(raw_result: Any) -> BulkClassification:
    """将 OpenSearch bulk 原始响应或分类对象统一规整为 BulkClassification。"""
    if isinstance(raw_result, BulkClassification):
        return raw_result
    if isinstance(raw_result, dict):
        return classify_bulk_items(raw_result)
    return BulkClassification()


async def dispatch_single_outbox_event(
    session: AsyncSession,
    event: KbOutboxEvent,
    *,
    opensearch_gateway: OpenSearchGateway | None = None,
    index_store: HybridChunkIndexStore | None = None,
    settings: BaseConfig | None = None,
    backoff_seconds: int = 15,
) -> dict[str, Any]:
    """派发单条事务发件箱事件到内存索引与 OpenSearch，仅在全部目标成功时确认位掩码。

    Args:
        session: 异步数据库会话。
        event: 已认领或刚入队的 KbOutboxEvent 实例。
        opensearch_gateway: 可选注入的 OpenSearch 异步网关；为空且配置启用时自动按配置构造。
        index_store: 可选混合切块索引存储实例；为空时使用全局单例。
        settings: 可选应用配置实例。
        backoff_seconds: 派发失败时的退避重试秒数。

    Returns:
        包含事件 ID、类型、确认状态及批量错误明细的派发结果字典。
    """
    cfg = settings or get_config()
    store = index_store or chunk_index_store
    owns_gateway = False
    gateway: OpenSearchGateway | None = opensearch_gateway
    if gateway is None and cfg.OPENSEARCH_ENABLED:
        gateway = OpenSearchGateway.from_settings(cfg)
        owns_gateway = True

    index_name = _build_opensearch_index_name(event.tenant_id, event.kb_id)
    event_id = int(event.id)
    target_mask = int(event.target_mask)

    try:
        if event.event_type == OutboxEventType.UPSERT_INDEX.value:
            stmt = select(KbDocChunk).where(
                KbDocChunk.tenant_id == event.tenant_id,
                KbDocChunk.kb_id == event.kb_id,
                KbDocChunk.doc_uid == event.doc_uid,
            )
            if event.build_uid is not None:
                stmt = stmt.where(KbDocChunk.build_uid == event.build_uid)
            stmt = stmt.order_by(KbDocChunk.chunk_index.asc())
            chunk_rows = list((await session.execute(stmt)).scalars().all())
            chunks = [chunk_record_from_orm(row) for row in chunk_rows]

            store.delete_document_builds(event.tenant_id, event.kb_id, event.doc_uid)
            if chunks and event.build_uid is not None:
                store.upsert_build(event.tenant_id, event.kb_id, event.doc_uid, event.build_uid, chunks)

            if gateway is not None and chunks:
                bulk_body: list[dict[str, Any]] = []
                for chunk in chunks:
                    bulk_body.append(
                        {
                            "index": {
                                "_index": index_name,
                                "_id": chunk.chunk_uid,
                            },
                        },
                    )
                    bulk_body.append(
                        {
                            "chunk_uid": chunk.chunk_uid,
                            "tenant_id": chunk.tenant_id,
                            "kb_id": chunk.kb_id,
                            "doc_uid": chunk.doc_uid,
                            "doc_version": chunk.doc_version,
                            "build_uid": chunk.build_uid,
                            "chunk_index": chunk.chunk_index,
                            "node_id": chunk.node_id,
                            "parent_node_id": chunk.parent_node_id,
                            "doc_title": chunk.doc_title,
                            "heading_path": chunk.heading_path,
                            "chunk_text": chunk.chunk_text,
                            "raw_text": chunk.raw_text,
                            "page_start": chunk.page_start,
                            "std_code": chunk.std_code,
                            "doc_year": chunk.doc_year,
                            "tag_facets": list(chunk.tag_facets),
                            "prov_boxes": list(chunk.prov_boxes),
                            "token_count": chunk.token_count,
                        },
                    )
                try:
                    raw_bulk = await gateway.bulk_write(bulk_body)
                except Exception as exc:  # noqa: BLE001
                    logger.warning(f"Outbox UPSERT_INDEX OpenSearch 派发异常: event_id={event_id}, err={exc}")
                    retry_count = await fail_outbox_attempt(
                        session,
                        event_id=event_id,
                        backoff_seconds=backoff_seconds,
                    )
                    return {
                        "event_id": event_id,
                        "event_type": event.event_type,
                        "acked": False,
                        "retry_count": retry_count,
                        "error": str(exc),
                    }

                classification = _coerce_bulk_classification(raw_bulk)
                if classification.has_errors:
                    logger.warning(
                        f"Outbox UPSERT_INDEX OpenSearch 存在批量项失败: event_id={event_id}, "
                        f"retryable={classification.retryable_ids}, permanent={classification.permanent_ids}",
                    )
                    retry_count = await fail_outbox_attempt(
                        session,
                        event_id=event_id,
                        backoff_seconds=backoff_seconds,
                    )
                    return {
                        "event_id": event_id,
                        "event_type": event.event_type,
                        "acked": False,
                        "retry_count": retry_count,
                        "retryable_ids": classification.retryable_ids,
                        "permanent_ids": classification.permanent_ids,
                    }

            done_mask = await ack_outbox_target(
                session,
                event_id=event_id,
                completed_bit=target_mask,
            )
            return {
                "event_id": event_id,
                "event_type": event.event_type,
                "acked": True,
                "done_mask": done_mask,
                "chunk_count": len(chunks),
            }

        if event.event_type == OutboxEventType.DELETE_VERSION.value:
            store.delete_document_builds(event.tenant_id, event.kb_id, event.doc_uid)

            if gateway is not None:
                del_stmt = select(KbDocChunk.chunk_uid).where(
                    KbDocChunk.tenant_id == event.tenant_id,
                    KbDocChunk.kb_id == event.kb_id,
                    KbDocChunk.doc_uid == event.doc_uid,
                )
                if event.build_uid is not None:
                    del_stmt = del_stmt.where(KbDocChunk.build_uid == event.build_uid)
                chunk_uids = [str(uid) for uid in (await session.execute(del_stmt)).scalars().all()]

                if chunk_uids:
                    delete_body: list[dict[str, Any]] = [
                        {
                            "delete": {
                                "_index": index_name,
                                "_id": chunk_uid,
                            },
                        }
                        for chunk_uid in chunk_uids
                    ]
                    try:
                        raw_del = await gateway.bulk_write(delete_body)
                    except Exception as exc:  # noqa: BLE001
                        logger.warning(f"Outbox DELETE_VERSION OpenSearch 派发异常: event_id={event_id}, err={exc}")
                        retry_count = await fail_outbox_attempt(
                            session,
                            event_id=event_id,
                            backoff_seconds=backoff_seconds,
                        )
                        return {
                            "event_id": event_id,
                            "event_type": event.event_type,
                            "acked": False,
                            "retry_count": retry_count,
                            "error": str(exc),
                        }

                    classification = _coerce_bulk_classification(raw_del)
                    real_failures = [
                        item
                        for item in (*classification.retryable_failures, *classification.permanent_failures)
                        if not (item.action == "delete" and item.status == 404 and not item.error_type)
                    ]
                    if real_failures:
                        logger.warning(
                            f"Outbox DELETE_VERSION OpenSearch 存在删除失败项: event_id={event_id}, "
                            f"retryable={classification.retryable_ids}, permanent={classification.permanent_ids}",
                        )
                        retry_count = await fail_outbox_attempt(
                            session,
                            event_id=event_id,
                            backoff_seconds=backoff_seconds,
                        )
                        return {
                            "event_id": event_id,
                            "event_type": event.event_type,
                            "acked": False,
                            "retry_count": retry_count,
                            "retryable_ids": classification.retryable_ids,
                            "permanent_ids": classification.permanent_ids,
                        }

            done_mask = await ack_outbox_target(
                session,
                event_id=event_id,
                completed_bit=target_mask,
            )
            return {
                "event_id": event_id,
                "event_type": event.event_type,
                "acked": True,
                "done_mask": done_mask,
            }

        if event.event_type in {
            OutboxEventType.STATUS_SWITCH.value,
            OutboxEventType.WEBHOOK_NOTIFY.value,
        }:
            logger.info(
                f"Outbox 事件已处理: event_id={event_id}, event_type={event.event_type}, doc_uid={event.doc_uid}",
            )
            done_mask = await ack_outbox_target(
                session,
                event_id=event_id,
                completed_bit=target_mask,
            )
            return {
                "event_id": event_id,
                "event_type": event.event_type,
                "acked": True,
                "done_mask": done_mask,
            }

        logger.warning(f"未知 Outbox 事件类型: event_id={event_id}, event_type={event.event_type}")
        retry_count = await fail_outbox_attempt(
            session,
            event_id=event_id,
            backoff_seconds=backoff_seconds,
        )
        return {
            "event_id": event_id,
            "event_type": event.event_type,
            "acked": False,
            "retry_count": retry_count,
            "error": f"unsupported_event_type:{event.event_type}",
        }
    finally:
        if owns_gateway and gateway is not None:
            await gateway.close()
