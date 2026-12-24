# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:25:00
# @Author  : yangyuexiong
# @File    : ingest_tasks.py
"""文档异步入库、陈旧心跳自愈与发件箱批量派发 Celery 任务入口。"""

import asyncio
import os
from typing import Any

from celery.app.task import Task as CeleryTask
from loguru import logger

from app.core.config import BaseConfig, get_config
from app.db import session as db_session
from app.integrations.opensearch import OpenSearchGateway
from app.integrations.storage import RustFSClient
from app.integrations.vision_spi import VisionProviderRegistry
from app.retrieval.index_backend import HybridChunkIndexStore
from app.services.document_service import execute_claimed_ingest_run
from app.services.fencing_service import reconcile_stale_documents
from app.services.outbox_service import (
    claim_pending_outbox_batch,
    dispatch_single_outbox_event,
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
    *,
    worker_id: str | None = None,
    storage_client: RustFSClient | None = None,
    opensearch_gateway: OpenSearchGateway | None = None,
    vision_registry: VisionProviderRegistry | None = None,
    settings: BaseConfig | None = None,
    store: HybridChunkIndexStore | None = None,
) -> dict[str, Any]:
    """按仅传 ID 契约完整执行已认领的文档入库流水线与发件箱派发。"""
    resolved_worker_id = worker_id or f"celery-worker-{os.getpid()}"
    cfg = settings or get_config()
    storage = storage_client if storage_client is not None else RustFSClient.from_settings(cfg)
    active_vision = vision_registry if vision_registry is not None else VisionProviderRegistry.from_settings(cfg, storage=storage)
    async with db_session.AsyncSessionLocal() as db:
        result = await execute_claimed_ingest_run(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=doc_uid,
            run_uid=run_uid,
            worker_id=resolved_worker_id,
            storage_client=storage,
            opensearch_gateway=opensearch_gateway,
            vision_registry=active_vision,
            settings=cfg,
            store=store,
        )
        if result is None:
            logger.warning(
                f"异步入库任务无法认领执行权（已有存活节点持有或已熔断）: tenant_id={tenant_id}, kb_id={kb_id}, doc_uid={doc_uid}",
            )
            return {
                "status": "skipped",
                "doc_uid": doc_uid,
                "run_uid": run_uid,
            }

        return {
            "status": "completed",
            "doc_uid": doc_uid,
            "run_uid": run_uid,
            "build_uid": result["build_uid"],
            "chunk_count": result["chunk_count"],
            "ingest_status": result["ingest_status"],
            "run_status": result["run_status"],
            "docpack_object_key": result.get("docpack_object_key"),
        }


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
    settings = get_config()
    apply_async_fn = run_ingest_task.apply_async
    is_default_apply_async = getattr(apply_async_fn, "__func__", None) is CeleryTask.apply_async
    if not settings.REDIS_ENABLED and not settings.CELERY_BROKER_URL and not celery_app.conf.task_always_eager and is_default_apply_async:
        logger.warning(
            f"离线单机模式未启用 Celery Broker，任务保留在 QUEUED 状态等待执行: run_uid={run_uid}",
        )
        return f"local-queued:{run_uid}"

    try:
        async_result = apply_async_fn(
            args=(
                tenant_id,
                kb_id,
                doc_uid,
                run_uid,
            ),
            queue=target_queue,
            retry=False,
        )
        return str(async_result.id)
    except Exception as exc:
        if not settings.REDIS_ENABLED and not settings.CELERY_BROKER_URL:
            logger.warning(
                f"离线单机模式未连接 Celery Broker，任务保留在 QUEUED 状态等待执行: run_uid={run_uid}, err={exc}",
            )
            return f"local-queued:{run_uid}"
        raise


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
    *,
    opensearch_gateway: OpenSearchGateway | None = None,
    index_store: HybridChunkIndexStore | None = None,
    settings: BaseConfig | None = None,
) -> dict[str, Any]:
    """异步批量认领并真实派发事务发件箱事件，仅在全部目标成功时确认。"""
    async with db_session.AsyncSessionLocal() as db:
        events = await claim_pending_outbox_batch(
            db,
            batch_size=batch_size,
            lease_seconds=lease_seconds,
        )
        acked = 0
        failed = 0
        for event in events:
            result = await dispatch_single_outbox_event(
                db,
                event,
                opensearch_gateway=opensearch_gateway,
                index_store=index_store,
                settings=settings,
            )
            if result.get("acked"):
                acked += 1
            else:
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
