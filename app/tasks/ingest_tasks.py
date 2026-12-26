# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:25:00
# @Author  : yangyuexiong
# @File    : ingest_tasks.py
"""文档异步入库、陈旧心跳自愈与发件箱批量派发 Celery 任务入口。"""

import asyncio
import math
import os
import weakref
from typing import Any

from celery.app.task import Task as CeleryTask
from loguru import logger
from sqlalchemy import select

from app.core.config import BaseConfig, get_config
from app.core.enums import DocumentIngestStatus, DocumentLifecycleStatus, IngestRunStatus
from app.db import redis_client as db_redis
from app.db import session as db_session
from app.integrations.opensearch import OpenSearchGateway
from app.integrations.qos import QoSGovernor
from app.integrations.storage import RustFSClient
from app.integrations.task_dispatch import register_ingest_task_dispatcher
from app.integrations.vision_spi import VisionProviderRegistry
from app.models.document import KbDocument, KbIngestRun
from app.retrieval.index_backend import HybridChunkIndexStore
from app.services.document_service import execute_claimed_ingest_run, reconcile_orphan_objects
from app.services.fencing_service import reconcile_stale_documents, record_worker_crash
from app.services.outbox_service import (
    claim_pending_outbox_batch,
    dispatch_single_outbox_event,
)
from app.services.release_service import ensure_default_binding
from app.tasks.celery_app import (
    BEAT_TASK_DISPATCH_OUTBOX_BATCH,
    BEAT_TASK_RECONCILE_ORPHAN_OBJECTS,
    BEAT_TASK_RECONCILE_STALE_DOCUMENTS,
    QUEUE_P1_FASTTRACK,
    QUEUE_P2_BULK,
    celery_app,
    run_in_worker_loop,
)
from app.utils.uuid_tools import generate_uuid7

_LOCAL_INGEST_TASKS: set[asyncio.Task[Any]] = set()
_LOCAL_SEMAPHORES: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Semaphore] = weakref.WeakKeyDictionary()
_LOCAL_INGEST_CONCURRENCY = 2


def _get_local_ingest_semaphore(loop: asyncio.AbstractEventLoop) -> asyncio.Semaphore:
    """获取当前事件循环绑定的单机后台入库并发信号量。"""
    sem = _LOCAL_SEMAPHORES.get(loop)
    if sem is None:
        sem = asyncio.Semaphore(_LOCAL_INGEST_CONCURRENCY)
        _LOCAL_SEMAPHORES[loop] = sem
    return sem


def schedule_local_ingest_job(
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    run_uid: str,
    is_bulk: bool = False,
    settings: BaseConfig | None = None,
) -> str:
    """在单机无 Celery Broker 模式下于当前事件循环内调度有界异步入库任务。

    Args:
        tenant_id: 租户标识。
        kb_id: 知识库标识。
        doc_uid: 文档全局唯一标识。
        run_uid: 入库执行唯一标识。
        is_bulk: 是否按离线批量反压策略执行。
        settings: 可选配置实例。

    Returns:
        本地异步任务标识字符串。
    """
    loop = asyncio.get_running_loop()
    sem = _get_local_ingest_semaphore(loop)

    async def _runner() -> None:
        async with sem:
            try:
                res = await _execute_ingest_job(
                    tenant_id,
                    kb_id,
                    doc_uid,
                    run_uid,
                    worker_id=f"local-async-{os.getpid()}",
                    is_bulk=is_bulk,
                    settings=settings,
                )
                logger.info(
                    f"单机后台异步入库完成: tenant_id={tenant_id}, kb_id={kb_id}, doc_uid={doc_uid}, "
                    f"run_uid={run_uid}, status={res.get('status')}, chunks={res.get('chunk_count')}",
                )
            except asyncio.CancelledError:
                logger.info(f"单机后台异步入库任务被取消: doc_uid={doc_uid}, run_uid={run_uid}")
                raise
            except Exception:  # noqa: BLE001
                logger.exception(f"单机后台异步入库任务执行失败: doc_uid={doc_uid}, run_uid={run_uid}")

    task = loop.create_task(_runner(), name=f"local-ingest:{run_uid}")
    _LOCAL_INGEST_TASKS.add(task)
    task.add_done_callback(_LOCAL_INGEST_TASKS.discard)
    return f"local-async:{run_uid}"


async def resume_pending_local_ingest_runs(settings: BaseConfig | None = None) -> list[str]:
    """在单机模式下扫描滞留的 QUEUED/PROCESSING 文档并自动后台续跑。

    Args:
        settings: 可选配置实例。

    Returns:
        已调度后台续跑的 ``run_uid`` 列表。
    """
    cfg = settings or get_config()
    scheduled_runs: list[tuple[str, str, str, str]] = []
    async with db_session.AsyncSessionLocal() as db:
        pending_docs = list(
            (
                await db.execute(
                    select(KbDocument)
                    .where(
                        KbDocument.lifecycle_status != DocumentLifecycleStatus.DELETED.value,
                        KbDocument.ingest_status.in_(
                            [
                                DocumentIngestStatus.QUEUED.value,
                                DocumentIngestStatus.PROCESSING.value,
                            ],
                        ),
                    )
                    .order_by(KbDocument.id.asc()),
                )
            )
            .scalars()
            .all(),
        )
        if not pending_docs:
            return []

        mutated = False
        for doc in pending_docs:
            if doc.ingest_status == DocumentIngestStatus.PROCESSING.value:
                doc.ingest_status = DocumentIngestStatus.QUEUED.value
                doc.heartbeat_time = None
                mutated = True

            latest_run = (
                await db.execute(
                    select(KbIngestRun)
                    .where(
                        KbIngestRun.tenant_id == doc.tenant_id,
                        KbIngestRun.kb_id == doc.kb_id,
                        KbIngestRun.doc_uid == doc.doc_uid,
                    )
                    .order_by(KbIngestRun.id.desc())
                    .limit(1),
                )
            ).scalar_one_or_none()

            if latest_run is None:
                binding, _ = await ensure_default_binding(db, doc.tenant_id, doc.kb_id)
                latest_run = KbIngestRun(
                    run_uid=generate_uuid7(),
                    tenant_id=doc.tenant_id,
                    kb_id=doc.kb_id,
                    doc_uid=doc.doc_uid,
                    doc_version=max(1, int(doc.latest_version or 1)),
                    generation=int(binding.active_generation),
                    release_code=binding.active_release_code,
                    build_uid=generate_uuid7(),
                    run_epoch=int(doc.processing_epoch),
                    run_status=IngestRunStatus.PENDING.value,
                    current_stage="queued",
                    checkpoint_json={"resumed_on_startup": True},
                )
                db.add(latest_run)
                mutated = True
            elif latest_run.run_status == IngestRunStatus.RUNNING.value:
                latest_run.run_status = IngestRunStatus.PENDING.value
                latest_run.current_stage = "queued"
                mutated = True

            scheduled_runs.append((doc.tenant_id, doc.kb_id, doc.doc_uid, latest_run.run_uid))

        if mutated:
            await db.commit()

    resumed_uids: list[str] = []
    for tenant_id, kb_id, doc_uid, run_uid in scheduled_runs:
        schedule_local_ingest_job(
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=doc_uid,
            run_uid=run_uid,
            is_bulk=False,
            settings=cfg,
        )
        resumed_uids.append(run_uid)
    return resumed_uids


async def shutdown_local_ingest_tasks() -> None:
    """在应用关闭时取消并等待所有单机后台异步入库任务退出。"""
    tasks = list(_LOCAL_INGEST_TASKS)
    if not tasks:
        return
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    _LOCAL_INGEST_TASKS.clear()


def _run_async(coro: Any) -> Any:
    """在 Celery Worker 持久化事件循环中执行异步协程并返回结果。"""
    return run_in_worker_loop(coro)


def _resolve_worker_qos_governor(
    cfg: BaseConfig,
    qos_governor: QoSGovernor | None = None,
) -> QoSGovernor:
    """解析当前 Worker 使用的 QoS 治理器实例（优先使用显式注入实例）。"""
    if qos_governor is not None:
        return qos_governor
    redis_pool = db_redis.redis_pool if getattr(cfg, "REDIS_ENABLED", False) else None
    return QoSGovernor.from_settings(cfg, redis_client=redis_pool)


async def _record_unhandled_ingest_crash(
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    run_uid: str,
) -> None:
    """在入库任务发生未捕获崩溃时按围栏代数递增崩溃计数并按阈值触发毒文档隔离。"""
    try:
        async with db_session.AsyncSessionLocal() as crash_db:
            run_epoch = (
                await crash_db.execute(
                    select(KbIngestRun.run_epoch).where(
                        KbIngestRun.tenant_id == tenant_id,
                        KbIngestRun.kb_id == kb_id,
                        KbIngestRun.run_uid == run_uid,
                    ),
                )
            ).scalar_one_or_none()
            expected_epoch: int | None
            if run_epoch is not None and int(run_epoch) > 0:
                expected_epoch = int(run_epoch)
            else:
                doc_epoch = (
                    await crash_db.execute(
                        select(KbDocument.processing_epoch).where(
                            KbDocument.tenant_id == tenant_id,
                            KbDocument.kb_id == kb_id,
                            KbDocument.doc_uid == doc_uid,
                        ),
                    )
                ).scalar_one_or_none()
                expected_epoch = int(doc_epoch) if doc_epoch is not None else None

            if expected_epoch is not None:
                next_status = await record_worker_crash(
                    crash_db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=doc_uid,
                    expected_epoch=expected_epoch,
                )
                logger.warning(
                    f"异步入库任务未捕获异常，已登记崩溃计数: tenant_id={tenant_id}, kb_id={kb_id}, "
                    f"doc_uid={doc_uid}, epoch={expected_epoch}, next_status={next_status}",
                )
    except Exception:  # noqa: BLE001
        logger.exception(f"登记异步入库任务崩溃计数失败: doc_uid={doc_uid}, run_uid={run_uid}")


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
    qos_governor: QoSGovernor | None = None,
    is_bulk: bool = False,
    settings: BaseConfig | None = None,
    store: HybridChunkIndexStore | None = None,
) -> dict[str, Any]:
    """按仅传 ID 契约完整执行已认领的文档入库流水线与发件箱派发。"""
    resolved_worker_id = worker_id or f"celery-worker-{os.getpid()}"
    cfg = settings or get_config()

    if is_bulk:
        governor = _resolve_worker_qos_governor(cfg, qos_governor=qos_governor)
        in_cooldown = await governor.aimd.is_in_cooldown_async()
        if in_cooldown or governor.aimd.effective_bulk_limit() <= 0:
            aimd_snap = governor.aimd.snapshot()
            remaining = float(aimd_snap.get("cooldown_remaining_seconds") or 0.0)
            retry_after = max(1, math.ceil(remaining if remaining > 0 else governor.aimd.throttle_lock_seconds))
            logger.warning(
                f"QoS 反压冷却期生效，延后执行 p2_bulk 入库任务: tenant_id={tenant_id}, kb_id={kb_id}, "
                f"doc_uid={doc_uid}, run_uid={run_uid}, retry_after={retry_after}s",
            )
            return {
                "status": "deferred_cooldown",
                "doc_uid": doc_uid,
                "run_uid": run_uid,
                "retry_after_seconds": retry_after,
            }

    storage = storage_client if storage_client is not None else RustFSClient.from_settings(cfg)
    try:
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
                vision_registry=vision_registry,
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
    except Exception:
        await _record_unhandled_ingest_crash(
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=doc_uid,
            run_uid=run_uid,
        )
        raise


@celery_app.task(
    bind=True,
    name="loom_rag.ingest.run_document",
    queue=QUEUE_P1_FASTTRACK,
)
def run_ingest_task(
    self: CeleryTask,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    run_uid: str,
    is_bulk: bool = False,
) -> dict[str, Any]:
    """执行文档异步入库任务（严格遵循 ID-only 契约，不经消息队列传输正文）。

    Args:
        self: Celery 绑定任务实例。
        tenant_id: 租户标识。
        kb_id: 知识库标识。
        doc_uid: 文档全局唯一标识。
        run_uid: 入库执行唯一标识。
        is_bulk: 是否按 ``p2_bulk`` 离线批量反压策略执行。

    Returns:
        包含任务执行状态与围栏代数的结果字典。
    """
    delivery_info = getattr(self.request, "delivery_info", None) or {}
    queue_name = str(delivery_info.get("routing_key") or delivery_info.get("queue") or "")
    effective_is_bulk = bool(is_bulk or queue_name == QUEUE_P2_BULK)
    result = _run_async(
        _execute_ingest_job(
            tenant_id,
            kb_id,
            doc_uid,
            run_uid,
            is_bulk=effective_is_bulk,
        ),
    )
    if result.get("status") == "deferred_cooldown":
        has_active_request = bool(getattr(self.request, "id", None))
        if has_active_request and not celery_app.conf.task_always_eager:
            countdown = int(result.get("retry_after_seconds") or 5)
            raise self.retry(countdown=countdown)
    return result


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
        if settings.ENV_NAME != "test" and not os.getenv("PYTEST_CURRENT_TEST"):
            try:
                asyncio.get_running_loop()
            except RuntimeError:
                pass
            else:
                logger.info(
                    f"单机模式未启用 Celery Broker，转入进程内后台异步入库队列执行: doc_uid={doc_uid}, run_uid={run_uid}",
                )
                return schedule_local_ingest_job(
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=doc_uid,
                    run_uid=run_uid,
                    is_bulk=is_bulk,
                    settings=settings,
                )
        logger.warning(
            f"离线单机模式未启用 Celery Broker，任务保留在 QUEUED 状态等待执行: run_uid={run_uid}",
        )
        return f"local-queued:{run_uid}"

    call_kwargs: dict[str, Any] = {"is_bulk": True} if is_bulk else {}
    try:
        async_result = apply_async_fn(
            args=(
                tenant_id,
                kb_id,
                doc_uid,
                run_uid,
            ),
            kwargs=call_kwargs,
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


def _forward_dispatch_ingest_task(
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    run_uid: str,
    is_bulk: bool = False,
) -> str:
    """在调用时动态转发至 ``dispatch_ingest_task``，兼容运行时替换与单测桩拦截。"""
    return dispatch_ingest_task(
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=doc_uid,
        run_uid=run_uid,
        is_bulk=is_bulk,
    )


def ensure_task_dispatchers_registered() -> None:
    """幂等注册文档异步入库任务派发器到基础设施注册表。"""
    register_ingest_task_dispatcher(_forward_dispatch_ingest_task)


async def _reconcile_stale_job(
    stale_timeout_seconds: int = 60,
    poison_threshold: int = 4,
) -> dict[str, Any]:
    """异步执行陈旧心跳文档巡检、毒丸隔离并对全部重入队文档重新派发入库任务。"""
    async with db_session.AsyncSessionLocal() as db:
        reconciled = await reconcile_stale_documents(
            db,
            stale_timeout_seconds=stale_timeout_seconds,
            poison_threshold=poison_threshold,
        )
        dispatched_tasks: list[dict[str, str]] = []
        skipped_missing_run_uids: list[str] = []
        runs_reset = False

        for ref in reconciled.requeued_documents:
            latest_run = (
                await db.execute(
                    select(KbIngestRun)
                    .where(
                        KbIngestRun.tenant_id == ref.tenant_id,
                        KbIngestRun.kb_id == ref.kb_id,
                        KbIngestRun.doc_uid == ref.doc_uid,
                    )
                    .order_by(KbIngestRun.id.desc())
                    .limit(1),
                )
            ).scalar_one_or_none()
            if latest_run is None:
                logger.warning(
                    f"自愈重入队文档缺少 KbIngestRun 记录，跳过重派发: tenant_id={ref.tenant_id}, kb_id={ref.kb_id}, doc_uid={ref.doc_uid}",
                )
                skipped_missing_run_uids.append(ref.doc_uid)
                continue

            if latest_run.run_status == IngestRunStatus.RUNNING.value:
                latest_run.run_status = IngestRunStatus.PENDING.value
                latest_run.current_stage = "queued"
                runs_reset = True

            task_id = dispatch_ingest_task(
                tenant_id=ref.tenant_id,
                kb_id=ref.kb_id,
                doc_uid=ref.doc_uid,
                run_uid=latest_run.run_uid,
                is_bulk=True,
            )
            dispatched_tasks.append(
                {
                    "doc_uid": ref.doc_uid,
                    "run_uid": latest_run.run_uid,
                    "task_id": task_id,
                },
            )

        if runs_reset:
            await db.commit()

        return {
            "reconciled_count": len(reconciled),
            "doc_uids": list(reconciled),
            "requeued_count": len(reconciled.requeued_documents),
            "requeued_doc_uids": list(reconciled.requeued_doc_uids),
            "poisoned_count": len(reconciled.poisoned_documents),
            "poisoned_doc_uids": list(reconciled.poisoned_doc_uids),
            "dispatched_tasks": dispatched_tasks,
            "skipped_missing_run_uids": skipped_missing_run_uids,
        }


@celery_app.task(
    name=BEAT_TASK_RECONCILE_STALE_DOCUMENTS,
    queue=QUEUE_P2_BULK,
)
def reconcile_stale_documents_task(
    stale_timeout_seconds: int = 60,
    poison_threshold: int = 4,
) -> dict[str, Any]:
    """定时巡检心跳超时僵死文档并执行自愈重派发或毒丸隔离。

    Args:
        stale_timeout_seconds: 心跳超时秒数阈值。
        poison_threshold: 连续崩溃触发毒文档隔离的阈值。

    Returns:
        本次巡检自愈数量、重派发任务清单及文档标识列表字典。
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
    name=BEAT_TASK_DISPATCH_OUTBOX_BATCH,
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


async def _reconcile_orphan_objects_job(
    grace_period_seconds: int = 3600,
    dry_run: bool = False,
) -> dict[str, Any]:
    """异步扫描并回收超过宽限期且无数据库引用的对象存储孤儿文件。"""
    cfg = get_config()
    storage = RustFSClient.from_settings(cfg)
    try:
        async with db_session.AsyncSessionLocal() as db:
            return await reconcile_orphan_objects(
                db,
                storage_client=storage,
                settings=cfg,
                grace_period_seconds=grace_period_seconds,
                dry_run=dry_run,
            )
    finally:
        await storage.close()


@celery_app.task(
    name=BEAT_TASK_RECONCILE_ORPHAN_OBJECTS,
    queue=QUEUE_P2_BULK,
)
def reconcile_orphan_objects_task(
    grace_period_seconds: int = 3600,
    dry_run: bool = False,
) -> dict[str, Any]:
    """周期巡检并回收对象存储中未被引用的孤儿原件、归档包与列存文件。

    Args:
        grace_period_seconds: 孤儿对象删除前的安全宽限秒数，避免与在途上传竞态。
        dry_run: 为 True 时仅扫描统计不执行物理删除。

    Returns:
        各存储桶扫描数、孤儿数与已回收键列表摘要。
    """
    return _run_async(_reconcile_orphan_objects_job(grace_period_seconds, dry_run))


ensure_task_dispatchers_registered()
