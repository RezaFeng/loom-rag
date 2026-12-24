# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:25:00
# @Author  : yangyuexiong
# @File    : ingest_tasks.py
"""文档异步入库、陈旧心跳自愈与发件箱批量派发 Celery 任务入口。"""

import asyncio
from typing import Any

from loguru import logger
from sqlalchemy import select

from app.core.enums import DocumentIngestStatus, IngestRunStatus
from app.db import session as db_session
from app.models.document import KbDocument, KbIngestRun
from app.services.fencing_service import (
    claim_document_execution,
    reconcile_stale_documents,
    record_worker_crash,
)
from app.services.outbox_service import (
    ack_outbox_target,
    claim_pending_outbox_batch,
    fail_outbox_attempt,
)
from app.tasks.celery_app import QUEUE_P1_FASTTRACK, QUEUE_P2_BULK, celery_app


def _run_async(coro: Any) -> Any:
    """在 Celery 同步任务上下文中执行异步协程并返回结果。"""
    return asyncio.run(coro)


async def _execute_ingest_job(
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    run_uid: str,
) -> dict[str, Any]:
    """按仅传 ID 契约在数据库会话中认领围栏并推进异步入库任务状态。"""
    async with db_session.AsyncSessionLocal() as db:
        epoch = await claim_document_execution(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=doc_uid,
        )
        if epoch is None:
            logger.warning(
                f"异步入库任务无法认领执行权（文档不存在或已熔断）: tenant_id={tenant_id}, kb_id={kb_id}, doc_uid={doc_uid}",
            )
            return {
                "status": "skipped",
                "doc_uid": doc_uid,
                "run_uid": run_uid,
            }

        try:
            run = (
                await db.execute(
                    select(KbIngestRun).where(
                        KbIngestRun.tenant_id == tenant_id,
                        KbIngestRun.kb_id == kb_id,
                        KbIngestRun.run_uid == run_uid,
                    ),
                )
            ).scalar_one_or_none()
            doc = (
                await db.execute(
                    select(KbDocument).where(
                        KbDocument.tenant_id == tenant_id,
                        KbDocument.kb_id == kb_id,
                        KbDocument.doc_uid == doc_uid,
                    ),
                )
            ).scalar_one_or_none()

            if run is not None:
                run.run_epoch = epoch
                run.run_status = IngestRunStatus.RUNNING.value
                run.current_stage = "worker_claimed"
            if doc is not None and doc.ingest_status == DocumentIngestStatus.PROCESSING.value:
                doc.processing_epoch = epoch
            await db.commit()
            return {
                "status": "claimed",
                "doc_uid": doc_uid,
                "run_uid": run_uid,
                "epoch": epoch,
            }
        except RuntimeError:
            await record_worker_crash(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_uid,
                expected_epoch=epoch,
            )
            raise


@celery_app.task(
    name="loom_rag.ingest.run_document",
    queue=QUEUE_P1_FASTTRACK,
)
def run_ingest_task(
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    run_uid: str,
) -> dict[str, Any]:
    """执行文档异步入库任务（严格遵循 ID-only 契约，不经消息队列传输正文）。

    Args:
        tenant_id: 租户标识。
        kb_id: 知识库标识。
        doc_uid: 文档全局唯一标识。
        run_uid: 入库执行唯一标识。

    Returns:
        包含任务执行状态与围栏代数的结果字典。
    """
    return _run_async(_execute_ingest_job(tenant_id, kb_id, doc_uid, run_uid))


def dispatch_ingest_task(
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    run_uid: str,
    is_bulk: bool = False,
) -> str:
    """按文档优先级将 ID-only 入库任务投递到 P1 快车道或 P2 离线批量队列。

    Args:
        tenant_id: 租户标识。
        kb_id: 知识库标识。
        doc_uid: 文档全局唯一标识。
        run_uid: 入库执行唯一标识。
        is_bulk: 是否路由至 P2 离线批量队列。

    Returns:
        Celery 异步任务标识字符串。
    """
    target_queue = QUEUE_P2_BULK if is_bulk else QUEUE_P1_FASTTRACK
    async_result = run_ingest_task.apply_async(
        args=(
            tenant_id,
            kb_id,
            doc_uid,
            run_uid,
        ),
        queue=target_queue,
    )
    return str(async_result.id)


async def _reconcile_stale_job(
    stale_timeout_seconds: int = 60,
    poison_threshold: int = 4,
) -> dict[str, Any]:
    """异步执行陈旧心跳文档巡检与毒丸隔离。"""
    async with db_session.AsyncSessionLocal() as db:
        reconciled_uids = await reconcile_stale_documents(
            db,
            stale_timeout_seconds=stale_timeout_seconds,
            poison_threshold=poison_threshold,
        )
        return {
            "reconciled_count": len(reconciled_uids),
            "doc_uids": reconciled_uids,
        }


@celery_app.task(
    name="loom_rag.ingest.reconcile_stale_documents",
    queue=QUEUE_P2_BULK,
)
def reconcile_stale_documents_task(
    stale_timeout_seconds: int = 60,
    poison_threshold: int = 4,
) -> dict[str, Any]:
    """定时巡检心跳超时僵死文档并执行自愈或毒丸隔离。

    Args:
        stale_timeout_seconds: 心跳超时秒数阈值。
        poison_threshold: 连续崩溃触发毒文档隔离的阈值。

    Returns:
        本次巡检自愈数量及文档标识列表字典。
    """
    return _run_async(_reconcile_stale_job(stale_timeout_seconds, poison_threshold))


async def _dispatch_outbox_batch_job(
    batch_size: int = 50,
    lease_seconds: int = 30,
) -> dict[str, Any]:
    """异步批量认领并确认待派发的事务发件箱事件。"""
    async with db_session.AsyncSessionLocal() as db:
        events = await claim_pending_outbox_batch(
            db,
            batch_size=batch_size,
            lease_seconds=lease_seconds,
        )
        acked = 0
        failed = 0
        for event in events:
            try:
                await ack_outbox_target(
                    db,
                    event_id=event.id,
                    completed_bit=int(event.target_mask),
                )
                acked += 1
            except RuntimeError:
                await fail_outbox_attempt(db, event_id=event.id)
                failed += 1
        return {
            "claimed": len(events),
            "acked": acked,
            "failed": failed,
        }


@celery_app.task(
    name="loom_rag.outbox.dispatch_batch",
    queue=QUEUE_P2_BULK,
)
def dispatch_outbox_batch_task(
    batch_size: int = 50,
    lease_seconds: int = 30,
) -> dict[str, Any]:
    """批量认领并派发事务发件箱事件的 Celery 周期任务。

    Args:
        batch_size: 单批次最大处理条数。
        lease_seconds: 事件租约锁定时长（秒）。

    Returns:
        包含认领数、确认数与失败数的执行摘要字典。
    """
    return _run_async(_dispatch_outbox_batch_job(batch_size, lease_seconds))
