# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:25:00
# @Author  : yangyuexiong
# @File    : ingest_tasks.py
"""薄 Celery 任务入口：严格 ID-only 协议反序列化与领域用例委派（严禁直接写 ORM 或操作事务）。"""

import json
import os
from collections.abc import Mapping
from typing import Any

from celery.app.task import Task as CeleryTask
from kombu.exceptions import OperationalError
from loguru import logger
from redis.exceptions import RedisError

from app.core.config import BaseConfig, get_config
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
from app.retrieval.index_backend import HybridChunkIndexStore
from app.services.document_service import reconcile_orphan_objects
from app.services.ingestion.dispatcher import (
    INGEST_DISPATCH_SCHEMA_VERSION,
    IngestDispatchMessage,
    dispatch_pending_ingest_outbox,
    reconcile_ingest_runs,
)
from app.services.ingestion.worker_runner import run_ingest_worker_job
from app.services.publication.delivery import (
    claim_pending_outbox_batch,
    dispatch_single_outbox_event,
)
from app.services.vocabulary.governance import bootstrap_document_ontology_advisory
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
    stage_only: bool = False,
    settings: BaseConfig | None = None,
    store: HybridChunkIndexStore | None = None,
) -> dict[str, Any]:
    """按 ID-only 契约委派至应用层 worker_runner 执行文档入库流水线。"""
    cfg = settings or get_config()
    governor = _resolve_worker_qos_governor(cfg, qos_governor=qos_governor) if is_bulk else qos_governor
    return await run_ingest_worker_job(
        db_session.AsyncSessionLocal,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=doc_uid,
        run_uid=run_uid,
        worker_id=worker_id,
        storage_client=storage_client,
        opensearch_gateway=opensearch_gateway,
        vision_registry=vision_registry,
        qos_governor=governor,
        is_bulk=is_bulk,
        stage_only=stage_only,
        settings=cfg,
        store=store,
    )


def _deserialize_ingest_message(
    payload: Mapping[str, Any] | None,
    tenant_id: str | None,
    kb_id: str | None,
    doc_uid: str | None,
    run_uid: str | None,
    doc_version: int,
    generation: int,
    queue_name: str,
    is_bulk: bool,
) -> IngestDispatchMessage:
    """将 Celery 入参反序列化并严格校验为 ID-only IngestDispatchMessage。"""
    if payload is not None:
        return IngestDispatchMessage.from_payload(payload)
    resolved_queue = QUEUE_P2_BULK if (is_bulk or queue_name == QUEUE_P2_BULK) else QUEUE_P1_FASTTRACK
    return IngestDispatchMessage(
        schema_version=INGEST_DISPATCH_SCHEMA_VERSION,
        run_uid=str(run_uid or ""),
        tenant_id=str(tenant_id or ""),
        kb_id=str(kb_id or ""),
        doc_uid=str(doc_uid or ""),
        doc_version=int(doc_version),
        generation=int(generation),
        queue=resolved_queue,
    )


@celery_app.task(
    bind=True,
    name=TASK_INGEST_DOCUMENT,
)
def run_ingest_task(
    self: CeleryTask,
    tenant_id: str | None = None,
    kb_id: str | None = None,
    doc_uid: str | None = None,
    run_uid: str | None = None,
    *,
    payload: Mapping[str, Any] | None = None,
    doc_version: int = 1,
    generation: int = 1,
    is_bulk: bool = False,
) -> dict[str, Any]:
    """执行文档异步入库任务（仅反序列化受控 ID-only 消息并委派给 worker_runner）。"""
    delivery_info = getattr(self.request, "delivery_info", None) or {}
    queue_name = str(delivery_info.get("routing_key") or delivery_info.get("queue") or "")
    message = _deserialize_ingest_message(
        payload=payload,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=doc_uid,
        run_uid=run_uid,
        doc_version=doc_version,
        generation=generation,
        queue_name=queue_name,
        is_bulk=is_bulk,
    )
    effective_is_bulk = bool(is_bulk or message.queue == QUEUE_P2_BULK or queue_name == QUEUE_P2_BULK)
    trace_id, request_id = _extract_task_trace_headers(self)
    tokens = bind_trace_context(trace_id=trace_id, request_id=request_id)
    try:
        with (
            logger.contextualize(trace_id=trace_id, request_id=request_id),
            start_span(
                "celery.ingest.run_document",
                tracer_name="app.tasks.ingest_tasks",
                attributes={
                    "loom.tenant_id": message.tenant_id,
                    "loom.kb_id": message.kb_id,
                    "loom.doc_uid": message.doc_uid,
                    "loom.run_uid": message.run_uid,
                    "loom.doc_version": message.doc_version,
                    "loom.generation": message.generation,
                    "loom.queue": message.queue,
                    "loom.trace_id": trace_id,
                    "loom.request_id": request_id,
                    "loom.worker_pid": os.getpid(),
                },
            ),
        ):
            logger.info(
                f"Worker 接收异步入库任务: tenant_id={message.tenant_id}, kb_id={message.kb_id}, "
                f"doc_uid={message.doc_uid}, run_uid={message.run_uid}, version={message.doc_version}, "
                f"gen={message.generation}, queue={message.queue}, pid={os.getpid()}",
            )
            result = _run_async(
                execute_ingest_job(
                    message.tenant_id,
                    message.kb_id,
                    message.doc_uid,
                    message.run_uid,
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
    """执行跨进程队列连通性探针，校验队列路由、追踪标识透传与日志脱敏。"""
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
    """向指定 Celery 队列投递跨进程连通性与脱敏追踪探针任务。"""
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


async def dispatch_ingest_message(message: IngestDispatchMessage) -> str:
    """将已校验的 ID-only IngestDispatchMessage 投递到对应优先级 Celery 队列。"""
    trace_headers = {
        "trace_id": get_bound_trace_id() or "",
        "request_id": get_bound_request_id() or "",
    }
    try:
        result = await run_in_sync_executor(
            run_ingest_task.apply_async,
            kwargs={"payload": message.to_payload()},
            queue=message.queue,
            headers=trace_headers,
            retry=False,
        )
    except (OperationalError, RedisError, OSError, TimeoutError) as exc:
        raise ConnectionError("Celery Broker 投递失败") from exc
    return str(result.id)


async def dispatch_ingest_task(
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    run_uid: str,
    doc_version: int = 1,
    generation: int = 1,
    is_bulk: bool = False,
) -> str:
    """按文档优先级构造严格 ID-only 派发消息并投递至 P1 快车道或 P2 离线批量队列。"""
    message = IngestDispatchMessage(
        schema_version=INGEST_DISPATCH_SCHEMA_VERSION,
        run_uid=run_uid,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=doc_uid,
        doc_version=doc_version,
        generation=generation,
        queue=QUEUE_P2_BULK if is_bulk else QUEUE_P1_FASTTRACK,
    )
    return await dispatch_ingest_message(message)


async def dispatch_ingest_outbox_async(
    batch_size: int = 50,
    lease_seconds: int = 15,
) -> dict[str, Any]:
    """委派至 ingestion.dispatcher 认领 DISPATCH_INGEST 发件箱并在事务外投递 ID-only 消息。"""
    return await dispatch_pending_ingest_outbox(
        db_session.AsyncSessionLocal,
        dispatch_fn=dispatch_ingest_message,
        batch_size=batch_size,
        lease_seconds=lease_seconds,
    )


async def reconcile_stale_documents_async(
    stale_timeout_seconds: int = 60,
) -> dict[str, Any]:
    """委派至 ingestion.dispatcher 执行统一对账循环（过期租约回收、到期重试与滞留 QUEUED 补投）。"""

    async def _dispatch_via_task(msg: IngestDispatchMessage) -> str:
        return await dispatch_ingest_task(
            tenant_id=msg.tenant_id,
            kb_id=msg.kb_id,
            doc_uid=msg.doc_uid,
            run_uid=msg.run_uid,
            doc_version=msg.doc_version,
            generation=msg.generation,
            is_bulk=(msg.queue == QUEUE_P2_BULK),
        )

    return await reconcile_ingest_runs(
        db_session.AsyncSessionLocal,
        dispatch_fn=_dispatch_via_task,
        stale_queued_seconds=stale_timeout_seconds,
    )


@celery_app.task(
    name=BEAT_TASK_RECONCILE_STALE_DOCUMENTS,
)
def reconcile_stale_documents_task(
    stale_timeout_seconds: int = 60,
) -> dict[str, Any]:
    """定时巡检过期租约与滞留任务并执行自愈重派发或毒丸隔离。"""
    return _run_async(reconcile_stale_documents_async(stale_timeout_seconds))


async def dispatch_outbox_batch_async(
    batch_size: int = 50,
    lease_seconds: int = 30,
    *,
    opensearch_gateway: OpenSearchGateway | None = None,
    index_store: HybridChunkIndexStore | None = None,
    settings: BaseConfig | None = None,
) -> dict[str, Any]:
    """异步批量认领并派发非 DISPATCH_INGEST 事务发件箱事件（索引同步/清理/通知）。"""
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
    """批量认领并派发非入库派发类事务发件箱事件的 Celery 周期维护任务（不重复 pg-dispatcher）。"""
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
    """周期巡检并回收对象存储中未被引用的孤儿原件、归档包与列存文件。"""
    return _run_async(_reconcile_orphan_objects_job(grace_period_seconds, dry_run))


TASK_BOOTSTRAP_ONTOLOGY = "loom_rag.ontology.bootstrap_advisory"


async def _bootstrap_document_ontology_job(
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    doc_version: int | None = None,
    build_uid: str | None = None,
) -> dict[str, Any]:
    """在独立异步会话中执行 P2 文档本体冷启动（结构预筛 + QualityGate + ADVISORY 落库）。"""
    async with db_session.AsyncSessionLocal() as db:
        return await bootstrap_document_ontology_advisory(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=doc_uid,
            doc_version=doc_version,
            build_uid=build_uid,
        )


@celery_app.task(
    name=TASK_BOOTSTRAP_ONTOLOGY,
    queue=QUEUE_P2_BULK,
)
def run_ontology_bootstrap_task(
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    doc_version: int | None = None,
    build_uid: str | None = None,
) -> dict[str, Any]:
    """P2 低优先级队列异步本体冷启动薄任务入口（与主入库 ACTIVE 发布解耦）。"""
    return _run_async(_bootstrap_document_ontology_job(tenant_id, kb_id, doc_uid, doc_version, build_uid))
