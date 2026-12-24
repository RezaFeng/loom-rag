# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:08:00
# @Author  : yangyuexiong
# @File    : fencing_service.py
"""多实例防脑裂围栏令牌、Poison Pill 熔断与自愈 Reconciler 服务。"""

import time
from datetime import timedelta
from typing import Any, cast

from sqlalchemy import ColumnElement, or_, select, text, update
from sqlalchemy.engine import CursorResult
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums import DocumentIngestStatus
from app.models.base import shanghai_datetime, shanghai_now
from app.models.document import KbDocument


async def claim_document_execution(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    poison_threshold: int = 4,
    stale_timeout_seconds: int = 60,
) -> int | None:
    """原子互斥 CAS 认领文档解析执行权并递增防脑裂围栏代数。

    仅当文档处于 ``QUEUED`` / ``FAILED`` 状态，或处于 ``PROCESSING`` 状态且心跳为空或已超过
    ``stale_timeout_seconds`` 超时阈值时允许认领；处于终态、已熔断或持有新鲜心跳的文档直接返回 ``None``。

    Args:
        db: 异步数据库会话。
        tenant_id: 租户标识。
        kb_id: 知识库标识。
        doc_uid: 文档唯一标识。
        poison_threshold: 连续崩溃触发毒文档熔断的阈值。
        stale_timeout_seconds: 判定执行中心跳僵死可接管的超时秒数阈值。

    Returns:
        认领成功时返回新的 processing_epoch；文档不存在、已有存活节点持有新鲜心跳、处于终态、已熔断或 CAS 竞争失败时返回 None。

    Raises:
        ValueError: 当 poison_threshold 小于 1 或 stale_timeout_seconds 小于 0 时抛出。
    """
    if poison_threshold < 1:
        raise ValueError("poison_threshold 必须大于等于 1")
    if stale_timeout_seconds < 0:
        raise ValueError("stale_timeout_seconds 不能为负数")

    row = (
        await db.execute(
            select(
                KbDocument.processing_epoch,
                KbDocument.ingest_status,
                KbDocument.crash_count,
                KbDocument.heartbeat_time,
            ).where(
                KbDocument.tenant_id == tenant_id,
                KbDocument.kb_id == kb_id,
                KbDocument.doc_uid == doc_uid,
            ),
        )
    ).one_or_none()
    if row is None:
        return None

    observed_epoch = int(row.processing_epoch or 0)
    observed_status = str(row.ingest_status)
    crash_count = int(row.crash_count or 0)
    observed_heartbeat = shanghai_datetime(row.heartbeat_time, naive=True)

    if observed_status == DocumentIngestStatus.POISONED.value or crash_count >= poison_threshold:
        return None

    now = shanghai_now(naive=True)
    stale_cutoff = now - timedelta(seconds=stale_timeout_seconds)
    is_queued_or_failed = observed_status in {
        DocumentIngestStatus.QUEUED.value,
        DocumentIngestStatus.FAILED.value,
    }
    is_stale_processing = observed_status == DocumentIngestStatus.PROCESSING.value and (observed_heartbeat is None or observed_heartbeat <= stale_cutoff)
    if not (is_queued_or_failed or is_stale_processing):
        return None

    next_epoch = observed_epoch + 1
    now_ts = int(time.time())
    where_clauses: list[ColumnElement[bool]] = [
        KbDocument.tenant_id == tenant_id,
        KbDocument.kb_id == kb_id,
        KbDocument.doc_uid == doc_uid,
        KbDocument.processing_epoch == observed_epoch,
        KbDocument.ingest_status == observed_status,
        KbDocument.ingest_status != DocumentIngestStatus.POISONED.value,
        KbDocument.crash_count < poison_threshold,
    ]
    if observed_status == DocumentIngestStatus.PROCESSING.value:
        # 在 SQL WHERE 中复核心跳超时条件，防止并发心跳续约后发生脑裂误接管。
        where_clauses.append(
            or_(
                KbDocument.heartbeat_time.is_(None),
                KbDocument.heartbeat_time <= stale_cutoff,
            ),
        )

    stmt = (
        update(KbDocument)
        .where(*where_clauses)
        .values(
            processing_epoch=next_epoch,
            ingest_status=DocumentIngestStatus.PROCESSING.value,
            heartbeat_time=now,
            update_time=now,
            update_timestamp=now_ts,
        )
        .execution_options(synchronize_session="fetch")
    )
    result = cast(CursorResult[Any], await db.execute(stmt))
    if (result.rowcount or 0) != 1:
        return None

    await db.commit()
    return next_epoch


async def renew_document_heartbeat(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    expected_epoch: int,
) -> bool:
    """按预期围栏代数续约文档处理心跳，用于检测脑裂陈旧 Worker。

    Args:
        db: 异步数据库会话。
        tenant_id: 租户标识。
        kb_id: 知识库标识。
        doc_uid: 文档唯一标识。
        expected_epoch: 当前 Worker 持有的围栏代数。

    Returns:
        续约成功返回 True；若返回 False 表示围栏已易主，调用方应立即中止写入。
    """
    stmt = (
        update(KbDocument)
        .where(
            KbDocument.tenant_id == tenant_id,
            KbDocument.kb_id == kb_id,
            KbDocument.doc_uid == doc_uid,
            KbDocument.processing_epoch == expected_epoch,
            KbDocument.ingest_status == DocumentIngestStatus.PROCESSING.value,
        )
        .values(heartbeat_time=shanghai_now(naive=True))
    )
    result = cast(CursorResult[Any], await db.execute(stmt))
    await db.commit()
    return (result.rowcount or 0) > 0


async def record_worker_crash(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    expected_epoch: int,
    poison_threshold: int = 4,
) -> DocumentIngestStatus | None:
    """记录指定围栏代数下的 Worker 崩溃，并按阈值触发 Poison Pill 隔离或重入队。

    Args:
        db: 异步数据库会话。
        tenant_id: 租户标识。
        kb_id: 知识库标识。
        doc_uid: 文档唯一标识。
        expected_epoch: 崩溃 Worker 持有的围栏代数。
        poison_threshold: 触发 POISONED 终态的连续崩溃阈值。

    Returns:
        更新后的文档入库状态枚举；若围栏代数不匹配或记录不存在则返回 None。

    Raises:
        ValueError: 当 poison_threshold 小于 1 时抛出。
    """
    if poison_threshold < 1:
        raise ValueError("poison_threshold 必须大于等于 1")

    stmt = select(KbDocument).where(
        KbDocument.tenant_id == tenant_id,
        KbDocument.kb_id == kb_id,
        KbDocument.doc_uid == doc_uid,
        KbDocument.processing_epoch == expected_epoch,
    )
    doc = (await db.execute(stmt)).scalar_one_or_none()
    if doc is None:
        return None

    doc.crash_count = int(doc.crash_count or 0) + 1
    next_status = DocumentIngestStatus.POISONED if doc.crash_count >= poison_threshold else DocumentIngestStatus.QUEUED
    doc.ingest_status = next_status.value
    doc.heartbeat_time = None
    await db.commit()
    return next_status


async def reconcile_stale_documents(
    db: AsyncSession,
    *,
    stale_timeout_seconds: int = 60,
    poison_threshold: int = 4,
    advisory_lock_id: int = 942001,
) -> list[str]:
    """扫描心跳超时僵死文档并执行多实例 Leader 选主自愈与毒文档隔离。

    Args:
        db: 异步数据库会话。
        stale_timeout_seconds: 判定心跳超时的秒数阈值。
        poison_threshold: 触发 POISONED 终态的连续崩溃阈值。
        advisory_lock_id: PostgreSQL 事务级咨询锁 ID，用于多实例互斥巡检。

    Returns:
        本次巡检完成自愈或隔离的文档 doc_uid 列表；未抢到锁时返回空列表。

    Raises:
        ValueError: 当 stale_timeout_seconds 小于 0 或 poison_threshold 小于 1 时抛出。
    """
    if stale_timeout_seconds < 0:
        raise ValueError("stale_timeout_seconds 不能为负数")
    if poison_threshold < 1:
        raise ValueError("poison_threshold 必须大于等于 1")

    connection = await db.connection()
    if connection.dialect.name == "postgresql":
        lock_acquired = (
            await db.execute(
                text("SELECT pg_try_advisory_xact_lock(:lock_id)"),
                {
                    "lock_id": advisory_lock_id,
                },
            )
        ).scalar()
        if not lock_acquired:
            return []

    cutoff = shanghai_now(naive=True) - timedelta(seconds=stale_timeout_seconds)
    stmt = select(KbDocument).where(
        KbDocument.ingest_status.in_(
            [
                DocumentIngestStatus.QUEUED.value,
                DocumentIngestStatus.PROCESSING.value,
            ]
        ),
        KbDocument.heartbeat_time.is_not(None),
        KbDocument.heartbeat_time <= cutoff,
    )
    stale_docs = list((await db.execute(stmt)).scalars().all())
    reconciled_uids: list[str] = []
    for doc in stale_docs:
        if doc.ingest_status == DocumentIngestStatus.PROCESSING.value:
            doc.crash_count = int(doc.crash_count or 0) + 1
        if int(doc.crash_count or 0) >= poison_threshold:
            doc.ingest_status = DocumentIngestStatus.POISONED.value
        else:
            doc.ingest_status = DocumentIngestStatus.QUEUED.value
        doc.heartbeat_time = None
        reconciled_uids.append(doc.doc_uid)

    await db.commit()
    return reconciled_uids
