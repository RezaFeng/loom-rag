# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:25:00
# @Author  : yangyuexiong
# @File    : ingest_tasks.py
"""薄 Celery 任务入口：严格 ID-only 协议反序列化与领域用例委派（严禁直接写 ORM 或操作事务）。"""

import asyncio
import json
import os
from collections.abc import Mapping
from typing import Any

from celery.app.task import Task as CeleryTask
from kombu.exceptions import ChannelError, OperationalError
from loguru import logger
from redis.exceptions import RedisError

from app.core.config import BaseConfig, get_config
from app.core.enums import QoSPriority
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
from app.integrations.model_gateway import ModelGatewayClient
from app.integrations.qos import QoSGovernor
from app.integrations.storage import RustFSClient
from app.integrations.vector_store import HybridVectorStore
from app.integrations.vision_spi import VisionProviderRegistry
from app.services.document_service import reconcile_orphan_objects
from app.services.ingestion.dispatcher import (
    IngestDispatchMessage,
    dispatch_pending_ingest_outbox,
    reconcile_ingest_runs,
)
from app.services.ingestion.worker_runner import (
    PostPublishLexiconHook,
    WorkerClientPool,
    get_worker_client_pool,
    run_ingest_worker_job,
)
from app.services.operations.service import apply_persisted_qos_policy_readonly
from app.services.publication.delivery import (
    claim_pending_outbox_batch,
    dispatch_single_outbox_event,
)
from app.services.publication.transitions import activate_due_pending_effective_documents
from app.services.releases import run_backfill_batch
from app.services.vocabulary import extract_document_synonym_candidates
from app.tasks.celery_app import (
    BEAT_TASK_RECONCILE_ORPHAN_OBJECTS,
    QUEUE_MAINTENANCE,
    QUEUE_P2_BULK,
    TASK_BACKFILL,
    TASK_EXTRACT_LEXICON_CANDIDATES,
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


def _resolve_worker_pool(cfg: BaseConfig) -> WorkerClientPool:
    """解析当前 Worker 进程的池化客户端容器。"""
    redis_pool = db_redis.redis_pool if getattr(cfg, "REDIS_ENABLED", False) else None
    return get_worker_client_pool(cfg, redis_client=redis_pool)


def _resolve_worker_qos_governor(
    cfg: BaseConfig,
    qos_governor: QoSGovernor | None = None,
) -> QoSGovernor:
    """解析当前 Worker 使用的 QoS 治理器实例（优先使用显式注入实例，否则复用进程池）。"""
    if qos_governor is not None:
        return qos_governor
    return _resolve_worker_pool(cfg).get_qos_governor()


async def execute_ingest_job(
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    run_uid: str,
    *,
    worker_id: str | None = None,
    storage_client: RustFSClient | None = None,
    vector_store: HybridVectorStore | None = None,
    model_gateway: ModelGatewayClient | None = None,
    vision_registry: VisionProviderRegistry | None = None,
    qos_governor: QoSGovernor | None = None,
    doc_version: int | None = None,
    generation: int | None = None,
    stage_only: bool = False,
    post_publish_lexicon_hook: PostPublishLexiconHook | None = None,
    settings: BaseConfig | None = None,
) -> dict[str, Any]:
    """按 ID-only 契约委派至应用层 worker_runner 执行文档入库流水线。"""
    cfg = settings or get_config()
    use_process_pool = settings is None
    effective_storage: RustFSClient | None
    effective_store: HybridVectorStore | None
    effective_gateway: ModelGatewayClient | None
    effective_vision: VisionProviderRegistry | None
    if use_process_pool:
        pool = _resolve_worker_pool(cfg)
        governor = qos_governor if qos_governor is not None else pool.get_qos_governor()
        effective_storage = storage_client if storage_client is not None else pool.get_storage_client()
        effective_store = vector_store if vector_store is not None else pool.get_vector_store()
        effective_gateway = model_gateway if model_gateway is not None else pool.get_model_gateway()
        effective_vision = vision_registry if vision_registry is not None else pool.get_vision_registry()
    else:
        governor = _resolve_worker_qos_governor(cfg, qos_governor=qos_governor)
        effective_storage = storage_client
        effective_store = vector_store
        effective_gateway = model_gateway
        effective_vision = vision_registry
    if qos_governor is None:
        try:
            async with db_session.AsyncSessionLocal() as qos_db:
                await apply_persisted_qos_policy_readonly(
                    qos_db,
                    tenant_id=tenant_id,
                    governor=governor,
                )
        except Exception as exc:  # noqa: BLE001
            logger.debug(f"Worker 同步持久化 QoS 策略跳过（将沿用默认水位）: tenant_id={tenant_id}, err={exc}")
    default_hook = _enqueue_lexicon_candidate_extraction if not stage_only else None
    effective_lexicon_hook = post_publish_lexicon_hook if post_publish_lexicon_hook is not None else default_hook
    return await run_ingest_worker_job(
        db_session.AsyncSessionLocal,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=doc_uid,
        run_uid=run_uid,
        worker_id=worker_id,
        storage_client=effective_storage,
        vector_store=effective_store,
        model_gateway=effective_gateway,
        vision_registry=effective_vision,
        qos_governor=governor,
        expected_doc_version=doc_version,
        expected_generation=generation,
        stage_only=stage_only,
        post_publish_lexicon_hook=effective_lexicon_hook,
        settings=cfg,
    )


@celery_app.task(bind=True, name=TASK_INGEST_DOCUMENT, ignore_result=True)
def run_ingest_task(self: CeleryTask, *, payload: Mapping[str, Any]) -> None:
    """Validate the broker message and delegate execution. PostgreSQL holds the result."""
    message = IngestDispatchMessage.from_payload(payload)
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
            _run_async(
                execute_ingest_job(
                    message.tenant_id,
                    message.kb_id,
                    message.doc_uid,
                    message.run_uid,
                    doc_version=message.doc_version,
                    generation=message.generation,
                ),
            )
    finally:
        reset_trace_context(tokens)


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


async def dispatch_ingest_outbox_async(
    batch_size: int = 50,
    lease_seconds: int = 15,
) -> dict[str, Any]:
    """委派至 ingestion.dispatcher 认领 DISPATCH_INGEST 发件箱并在事务外投递 ID-only 消息。"""
    cfg = get_config()
    governor = _resolve_worker_qos_governor(cfg)
    deferred = await governor.bulk_deferral()
    return await dispatch_pending_ingest_outbox(
        db_session.AsyncSessionLocal,
        dispatch_fn=dispatch_ingest_message,
        batch_size=batch_size,
        lease_seconds=lease_seconds,
        p1_in_flight=max(1, cfg.KB_DISPATCH_P1_IN_FLIGHT),
        p2_in_flight=max(1, cfg.KB_DISPATCH_P2_IN_FLIGHT),
        allow_bulk=deferred is None,
    )


def _idle_ingest_priorities() -> frozenset[QoSPriority]:
    """Inspect each Redis queue, including the transport's priority shards."""
    idle: set[QoSPriority] = set()
    with celery_app.connection_for_read() as connection:
        for priority in (QoSPriority.P1_FASTTRACK, QoSPriority.P2_BULK):
            with connection.channel() as channel:
                try:
                    if channel.queue_declare(queue=priority.value, passive=True)[1] == 0:
                        idle.add(priority)
                except ChannelError as exc:
                    if str(exc.reply_code) != "404":
                        raise
                    idle.add(priority)
    return frozenset(idle)


async def reconcile_stale_documents_async(
    stale_timeout_seconds: int = 60,
    batch_size: int = 50,
) -> dict[str, Any]:
    """委派至 ingestion.dispatcher 执行统一对账循环（过期租约回收、到期重试与滞留 QUEUED 补投）。"""
    try:
        idle_priorities = await run_in_sync_executor(_idle_ingest_priorities)
    except (ChannelError, OperationalError, RedisError, OSError, TimeoutError) as exc:
        logger.warning("无法确认入库队列深度，暂缓已投递任务的补投: {}", type(exc).__name__)
        idle_priorities = frozenset()

    reconcile_summary = await reconcile_ingest_runs(
        db_session.AsyncSessionLocal,
        batch_size=batch_size,
        stale_queued_seconds=stale_timeout_seconds,
        idle_priorities=idle_priorities,
    )
    async with db_session.AsyncSessionLocal() as db:
        activation_summary = await activate_due_pending_effective_documents(db)
    reconcile_summary["activated_pending_effective"] = len(activation_summary.activated)
    return reconcile_summary


async def dispatch_outbox_batch_async(
    batch_size: int = 50,
    lease_seconds: int = 30,
    *,
    max_concurrency: int = 16,
    vector_store: HybridVectorStore | None = None,
    storage_client: RustFSClient | None = None,
    model_gateway: ModelGatewayClient | None = None,
    settings: BaseConfig | None = None,
) -> dict[str, Any]:
    """异步批量认领并以有界并发派发非 DISPATCH_INGEST 事务发件箱事件（每项独立会话，复用进程池客户端）。"""
    cfg = settings or get_config()
    pool = _resolve_worker_pool(cfg)
    effective_store = vector_store if vector_store is not None else pool.get_vector_store()
    effective_storage = storage_client if storage_client is not None else pool.get_storage_client()
    effective_gateway = model_gateway if model_gateway is not None else pool.get_model_gateway()
    http_client = pool.get_webhook_http_client()

    async with db_session.AsyncSessionLocal() as db:
        events = await claim_pending_outbox_batch(
            db,
            batch_size=batch_size,
            lease_seconds=lease_seconds,
        )
    if not events:
        return {"claimed": 0, "acked": 0, "failed": 0}

    # 认领会话关闭后按有界并发逐项使用独立会话派发，避免慢 Webhook 相互阻塞或共享会话冲突。
    sem = asyncio.Semaphore(max(1, int(max_concurrency)))

    async def _deliver_one(event: Any) -> bool:
        async with sem, db_session.AsyncSessionLocal() as event_db:
            result = await dispatch_single_outbox_event(
                event_db,
                event,
                vector_store=effective_store,
                storage_client=effective_storage,
                model_gateway=effective_gateway,
                http_client=http_client,
                settings=cfg,
            )
            return bool(result.get("acked"))

    outcomes = await asyncio.gather(*(_deliver_one(event) for event in events), return_exceptions=True)
    acked = sum(1 for item in outcomes if item is True)
    for item in outcomes:
        if isinstance(item, BaseException):
            logger.warning(f"发件箱并发派发单条异常: err={item}")
    return {
        "claimed": len(events),
        "acked": acked,
        "failed": len(events) - acked,
    }


async def _reconcile_orphan_objects_job(
    grace_period_seconds: int = 3600,
    dry_run: bool = False,
) -> dict[str, Any]:
    """异步扫描并回收超过宽限期且无数据库引用的对象存储孤儿文件。"""
    cfg = get_config()
    storage = _resolve_worker_pool(cfg).get_storage_client()
    async with db_session.AsyncSessionLocal() as db:
        return await reconcile_orphan_objects(
            db,
            storage_client=storage,
            settings=cfg,
            grace_period_seconds=grace_period_seconds,
            dry_run=dry_run,
        )


@celery_app.task(
    name=BEAT_TASK_RECONCILE_ORPHAN_OBJECTS,
)
def reconcile_orphan_objects_task(
    grace_period_seconds: int = 3600,
    dry_run: bool = False,
) -> dict[str, Any]:
    """周期巡检并回收对象存储中未被引用的孤儿原件、归档包与列存文件。"""
    return _run_async(_reconcile_orphan_objects_job(grace_period_seconds, dry_run))


async def _backfill_job() -> dict[str, Any]:
    cfg = get_config()
    pool = _resolve_worker_pool(cfg)
    governor = pool.get_qos_governor()
    storage = pool.get_storage_client()
    store = pool.get_vector_store()
    model = pool.get_model_gateway()
    if store is None or model is None:
        return {"status": "idle"}
    async with db_session.AsyncSessionLocal() as db:
        result = await run_backfill_batch(db, storage=storage, vector_store=store, model_gateway=model, qos_governor=governor)
        if result is None:
            return {"status": "idle"}
        return {"kb_id": result.kb_id, "generation": result.target_generation, "synced": len(result.synced_doc_uids)}


@celery_app.task(name=TASK_BACKFILL)
def backfill_generation_task() -> dict[str, Any]:
    """按 P2 配额消费一页已登记的回填工作。"""
    return _run_async(_backfill_job())


async def _extract_document_lexicon_candidates_job(
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    build_uid: str,
) -> dict[str, Any]:
    """异步扫描已发布文档切块的通用结构并写入受控 ADVISORY 待审同义词候选池。"""
    async with db_session.AsyncSessionLocal() as db:
        return await extract_document_synonym_candidates(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=doc_uid,
            build_uid=build_uid,
        )


@celery_app.task(name=TASK_EXTRACT_LEXICON_CANDIDATES, ignore_result=True)
def extract_lexicon_candidates_task(
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    build_uid: str,
) -> None:
    """P2 低优异步抽取已发布文档的通用结构同义词候选（绝不阻塞文档发布）。"""
    _run_async(
        _extract_document_lexicon_candidates_job(
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=doc_uid,
            build_uid=build_uid,
        ),
    )


async def _enqueue_lexicon_candidate_extraction(
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    build_uid: str,
) -> None:
    """非阻塞投递 P2 候选词库抽取任务；Broker 异常仅记录告警而不影响文档 ACTIVE 发布。"""
    trace_headers = {
        "trace_id": get_bound_trace_id() or "",
        "request_id": get_bound_request_id() or "",
    }
    try:
        await run_in_sync_executor(
            extract_lexicon_candidates_task.apply_async,
            kwargs={
                "tenant_id": tenant_id,
                "kb_id": kb_id,
                "doc_uid": doc_uid,
                "build_uid": build_uid,
            },
            queue=QUEUE_P2_BULK,
            headers=trace_headers,
            retry=False,
        )
    except Exception as exc:  # noqa: BLE001
        logger.warning(
            f"投递 P2 候选词库抽取任务失败（已忽略，不影响文档发布）: "
            f"tenant_id={tenant_id}, kb_id={kb_id}, doc_uid={doc_uid}, build_uid={build_uid}, err={exc}",
        )
