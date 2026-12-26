# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:25:00
# @Author  : yangyuexiong
# @File    : ingest_tasks.py
"""文档异步入库、队列探针、陈旧心跳自愈与发件箱批量派发 Celery 任务入口。"""

import json
import math
import os
from collections.abc import Mapping
from typing import Any

from celery.app.task import Task as CeleryTask
from kombu.exceptions import OperationalError
from loguru import logger
from redis.exceptions import RedisError
from sqlalchemy import select

from app.core.config import BaseConfig, get_config
from app.core.enums import IngestRunStatus
from app.core.executor import run_in_sync_executor
from app.core.telemetry import (
    bind_trace_context,
    get_bound_request_id,
    get_bound_trace_id,
    mask_mapping,
    reset_trace_context,
    start_span,
)
from app.db import redis_client as db_redis
from app.db import session as db_session
from app.integrations.opensearch import OpenSearchGateway
from app.integrations.qos import QoSGovernor
from app.integrations.storage import RustFSClient
from app.integrations.vision_spi import VisionProviderRegistry
from app.models.document import KbDocument, KbIngestRun
from app.retrieval.index_backend import HybridChunkIndexStore
from app.services.document_service import execute_claimed_ingest_run, reconcile_orphan_objects
from app.services.fencing_service import ReconciledDocumentRef, reconcile_stale_documents, record_worker_crash
from app.services.outbox_service import (
    claim_pending_outbox_batch,
    dispatch_single_outbox_event,
)
from app.tasks.celery_app import (
    BEAT_TASK_DISPATCH_OUTBOX_BATCH,
    BEAT_TASK_RECONCILE_ORPHAN_OBJECTS,
    BEAT_TASK_RECONCILE_STALE_DOCUMENTS,
    QUEUE_MAINTENANCE,
    QUEUE_P1_FASTTRACK,
    QUEUE_P2_BULK,
    TASK_INGEST_DOCUMENT,
    TASK_QUEUE_PROBE,
    celery_app,
    run_in_worker_loop,
)


def _run_async(coro: Any) -> Any:
    """在 Celery Worker 持久化事件循环中执行异步协程并返回结果。"""
    return run_in_worker_loop(coro)


def _extract_task_trace_headers(task: CeleryTask) -> tuple[str, str]:
    """从 Celery 任务请求头或当前上下文提取跨进程透传的 ``trace_id`` 与 ``request_id``。"""
    raw_headers = getattr(task.request, "headers", None)
    headers = raw_headers if isinstance(raw_headers, Mapping) else {}
    trace_id = str(headers.get("trace_id") or get_bound_trace_id() or "").strip()
    request_id = str(headers.get("request_id") or get_bound_request_id() or "").strip()
    return trace_id, request_id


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


async def execute_ingest_job(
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

    owns_storage = storage_client is None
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
    finally:
        if owns_storage:
            await storage.close()


@celery_app.task(
    bind=True,
    name=TASK_INGEST_DOCUMENT,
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
    trace_id, request_id = _extract_task_trace_headers(self)
    tokens = bind_trace_context(trace_id=trace_id, request_id=request_id)
    try:
        with (
            logger.contextualize(trace_id=trace_id, request_id=request_id),
            start_span(
                "celery.ingest.run_document",
                tracer_name="app.tasks.ingest_tasks",
                attributes={
                    "loom.tenant_id": tenant_id,
                    "loom.kb_id": kb_id,
                    "loom.doc_uid": doc_uid,
                    "loom.run_uid": run_uid,
                    "loom.queue": queue_name or (QUEUE_P2_BULK if effective_is_bulk else QUEUE_P1_FASTTRACK),
                    "loom.trace_id": trace_id,
                    "loom.request_id": request_id,
                    "loom.worker_pid": os.getpid(),
                },
            ),
        ):
            logger.info(
                f"Worker 接收异步入库任务: tenant_id={tenant_id}, kb_id={kb_id}, doc_uid={doc_uid}, "
                f"run_uid={run_uid}, queue={queue_name or QUEUE_P1_FASTTRACK}, pid={os.getpid()}, "
                f"trace_id={trace_id}, request_id={request_id}",
            )
            result = _run_async(
                execute_ingest_job(
                    tenant_id,
                    kb_id,
                    doc_uid,
                    run_uid,
                    is_bulk=effective_is_bulk,
                ),
            )
    finally:
        reset_trace_context(tokens)

    if result.get("status") == "deferred_cooldown":
        has_active_request = bool(getattr(self.request, "id", None))
        if has_active_request and not celery_app.conf.task_always_eager:
            countdown = int(result.get("retry_after_seconds") or 5)
            raise self.retry(countdown=countdown)
    return result


@celery_app.task(
    bind=True,
    name=TASK_QUEUE_PROBE,
)
def queue_probe_task(
    self: CeleryTask,
    probe_id: str,
    target_queue: str = QUEUE_MAINTENANCE,
    payload_preview: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """执行跨进程队列连通性探针，校验队列路由、追踪标识透传与日志脱敏。

    Args:
        self: Celery 绑定任务实例。
        probe_id: 本次探针唯一标识。
        target_queue: 派发时指定的目标队列名。
        payload_preview: 可选用于验证脱敏规则的样例载荷字典。

    Returns:
        包含探针标识、实际消费队列、Worker PID、主机名、追踪标识与脱敏载荷的结果字典。
    """
    delivery_info = getattr(self.request, "delivery_info", None) or {}
    resolved_queue = str(delivery_info.get("routing_key") or delivery_info.get("queue") or target_queue or QUEUE_MAINTENANCE)
    trace_id, request_id = _extract_task_trace_headers(self)
    worker_pid = os.getpid()
    worker_hostname = str(getattr(self.request, "hostname", "") or "")
    redacted = mask_mapping(payload_preview, get_config().sensitive_header_set) if payload_preview is not None else {}

    tokens = bind_trace_context(trace_id=trace_id, request_id=request_id)
    try:
        with (
            logger.contextualize(trace_id=trace_id, request_id=request_id),
            start_span(
                "celery.runtime.queue_probe",
                tracer_name="app.tasks.ingest_tasks",
                attributes={
                    "loom.probe_id": probe_id,
                    "loom.queue": resolved_queue,
                    "loom.trace_id": trace_id,
                    "loom.request_id": request_id,
                    "loom.worker_pid": worker_pid,
                },
            ),
        ):
            logger.info(
                f"队列探针执行完成: probe_id={probe_id}, queue={resolved_queue}, worker_pid={worker_pid}, "
                f"worker_hostname={worker_hostname}, trace_id={trace_id}, request_id={request_id}, "
                f"preview={json.dumps(redacted, ensure_ascii=False)}",
            )
    finally:
        reset_trace_context(tokens)

    return {
        "probe_id": probe_id,
        "queue": resolved_queue,
        "worker_pid": worker_pid,
        "worker_hostname": worker_hostname,
        "trace_id": trace_id,
        "request_id": request_id,
        "redacted_preview": redacted,
    }


def dispatch_queue_probe(
    *,
    probe_id: str,
    target_queue: str,
    trace_id: str | None = None,
    request_id: str | None = None,
    payload_preview: dict[str, Any] | None = None,
) -> str:
    """向指定 Celery 队列投递跨进程连通性与脱敏追踪探针任务。

    Args:
        probe_id: 本次探针唯一标识。
        target_queue: 目标队列名（如 ``p1_fasttrack`` / ``p2_bulk`` / ``maintenance``）。
        trace_id: 可选显式链路追踪标识，缺省继承当前 ContextVar 绑定值。
        request_id: 可选显式请求标识，缺省继承当前 ContextVar 绑定值。
        payload_preview: 可选用于验证脱敏输出的样例载荷字典。

    Returns:
        Celery 异步任务标识字符串。
    """
    normalized_queue = target_queue.strip()
    if not normalized_queue:
        raise ValueError("target_queue 不能为空")

    resolved_trace_id = (trace_id if trace_id is not None else get_bound_trace_id()) or ""
    resolved_request_id = (request_id if request_id is not None else get_bound_request_id()) or ""
    async_result = queue_probe_task.apply_async(
        kwargs={
            "probe_id": probe_id,
            "target_queue": normalized_queue,
            "payload_preview": payload_preview,
        },
        queue=normalized_queue,
        headers={
            "trace_id": resolved_trace_id,
            "request_id": resolved_request_id,
        },
        retry=False,
    )
    return str(async_result.id)


async def dispatch_ingest_task(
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
    # 在线程切换前取出请求上下文，消息中只携带标识。
    trace_headers = {
        "trace_id": get_bound_trace_id() or "",
        "request_id": get_bound_request_id() or "",
    }
    try:
        result = await run_in_sync_executor(
            run_ingest_task.apply_async,
            args=(tenant_id, kb_id, doc_uid, run_uid),
            kwargs={"is_bulk": True} if is_bulk else {},
            queue=target_queue,
            headers=trace_headers,
            retry=False,
        )
    except (OperationalError, RedisError, OSError, TimeoutError) as exc:
        raise ConnectionError("Celery Broker 投递失败") from exc
    return str(result.id)


async def reconcile_stale_documents_async(
    stale_timeout_seconds: int = 60,
    poison_threshold: int = 4,
) -> dict[str, Any]:
    """异步执行陈旧心跳文档巡检、毒丸隔离并对全部重入队文档重新派发入库任务。"""
    dispatched_tasks: list[dict[str, str]] = []
    failed_dispatches: list[dict[str, str]] = []
    skipped_missing_run_uids: list[str] = []
    pending_dispatches: list[tuple[ReconciledDocumentRef, str]] = []

    async with db_session.AsyncSessionLocal() as db:
        reconciled = await reconcile_stale_documents(
            db,
            stale_timeout_seconds=stale_timeout_seconds,
            poison_threshold=poison_threshold,
            commit=False,
        )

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

            # 在同一 PG 事务与咨询锁内校验旧运行代际，避免误覆写新认领的 RUNNING 任务。
            if latest_run.run_status == IngestRunStatus.RUNNING.value and int(latest_run.run_epoch or 0) <= ref.processing_epoch:
                latest_run.run_status = IngestRunStatus.PENDING.value
                latest_run.current_stage = "queued"
            if latest_run.run_status == IngestRunStatus.PENDING.value:
                pending_dispatches.append((ref, latest_run.run_uid))

        # 消费者必须能够在独立会话中看到已重置的状态；同时释放事务级咨询锁后再做 Broker 网络派发。
        await db.commit()

    for ref, run_uid in pending_dispatches:
        try:
            task_id = await dispatch_ingest_task(tenant_id=ref.tenant_id, kb_id=ref.kb_id, doc_uid=ref.doc_uid, run_uid=run_uid, is_bulk=True)
            dispatched_tasks.append({"doc_uid": ref.doc_uid, "run_uid": run_uid, "task_id": task_id})
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                f"自愈重入队任务派发失败，留待下一轮巡检重试: tenant_id={ref.tenant_id}, kb_id={ref.kb_id}, "
                f"doc_uid={ref.doc_uid}, run_uid={run_uid}, err={exc}",
            )
            failed_dispatches.append(
                {
                    "doc_uid": ref.doc_uid,
                    "run_uid": run_uid,
                    "error": str(exc),
                },
            )

    return {
        "reconciled_count": len(reconciled),
        "doc_uids": list(reconciled),
        "requeued_count": len(reconciled.requeued_documents),
        "requeued_doc_uids": list(reconciled.requeued_doc_uids),
        "poisoned_count": len(reconciled.poisoned_documents),
        "poisoned_doc_uids": list(reconciled.poisoned_doc_uids),
        "dispatched_tasks": dispatched_tasks,
        "failed_dispatches": failed_dispatches,
        "skipped_missing_run_uids": skipped_missing_run_uids,
    }


@celery_app.task(
    name=BEAT_TASK_RECONCILE_STALE_DOCUMENTS,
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
    return _run_async(reconcile_stale_documents_async(stale_timeout_seconds, poison_threshold))


async def dispatch_outbox_batch_async(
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
    return _run_async(dispatch_outbox_batch_async(batch_size, lease_seconds))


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
