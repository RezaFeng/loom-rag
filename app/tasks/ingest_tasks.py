# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:25:00
# @Author  : yangyuexiong
# @File    : ingest_tasks.py
"""薄 Celery Worker 任务执行入口：严格 ID-only 协议反序列化与领域用例委派（严禁直接写 ORM 或操作事务）。"""

import asyncio
import contextlib
import json
import os
from collections.abc import Awaitable, Callable, Mapping
from typing import Any

from celery.app.task import Task as CeleryTask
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
from app.integrations.model_gateway import ModelGatewayClient
from app.integrations.qos import QoSGovernor
from app.integrations.storage import RustFSClient
from app.integrations.vector_store import HybridVectorStore
from app.integrations.vision_spi import VisionProviderRegistry
from app.services.document_service import reconcile_orphan_objects
from app.services.ingestion.dispatcher import IngestDispatchMessage
from app.services.ingestion.worker_runner import (
    PostPublishLexiconHook,
    run_ingest_worker_job,
)
from app.services.operations.service import apply_persisted_qos_policy_readonly
from app.services.publication.mutations import (
    release_side_task_lease,
    try_acquire_side_task_lease,
    verify_and_renew_side_task_lease,
)
from app.services.releases import run_backfill_batch
from app.services.runtime_clients import WorkerClientPool, get_worker_client_pool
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
from app.utils.uuid_tools import generate_uuid7

_LEXICON_DEDUP_TTL_SECONDS = 300
_LEXICON_SIDE_LEASE_SECONDS = 120
_REDIS_COMPARE_AND_DELETE_LUA = "if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) else return 0 end"


async def _release_redis_key_if_owner(redis_client: Any, key: str, owner_token: str) -> None:
    """按唯一持有者令牌原子释放 Redis 去重键，绝不误删其他持有者的新键。"""
    if redis_client is None:
        return
    eval_fn = getattr(redis_client, "eval", None)
    if callable(eval_fn):
        await eval_fn(_REDIS_COMPARE_AND_DELETE_LUA, 1, key, owner_token)
        return
    current = await redis_client.get(key)
    current_str = current.decode() if isinstance(current, bytes) else (str(current) if current is not None else None)
    if current_str == owner_token:
        await redis_client.delete(key)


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
    expected_dispatch_token: str | None = None,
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
        expected_dispatch_token=expected_dispatch_token,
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
                    expected_dispatch_token=message.dispatch_token,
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


async def _run_with_side_task_lease_fence(
    *,
    lease_key: str,
    dispatch_token: str | None,
    lease_seconds: int,
    requeue_on_failure: bool,
    work_fn: Callable[[], Awaitable[dict[str, Any]]],
) -> dict[str, Any]:
    """执行受 SIDE_TASK_LEASE 凭证围栏保护的旁路任务：先验活续租、后台定时续租、结束按成败精确结算。"""
    if not dispatch_token:
        return await work_fn()

    async with db_session.AsyncSessionLocal() as verify_db:
        valid = await verify_and_renew_side_task_lease(
            verify_db,
            lease_key=lease_key,
            dispatch_token=dispatch_token,
            lease_seconds=lease_seconds,
        )
    if not valid:
        logger.warning(f"旁路任务因租约已过期或被替代而被围栏拦截跳过: lease_key={lease_key}")
        return {"status": "fenced_expired_lease", "lease_key": lease_key}

    stop_renew = asyncio.Event()
    renew_interval = max(5.0, float(lease_seconds) / 3.0)

    async def _renew_loop() -> None:
        while not stop_renew.is_set():
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop_renew.wait(), timeout=renew_interval)
            if stop_renew.is_set():
                break
            try:
                async with db_session.AsyncSessionLocal() as renew_db:
                    still_valid = await verify_and_renew_side_task_lease(
                        renew_db,
                        lease_key=lease_key,
                        dispatch_token=dispatch_token,
                        lease_seconds=lease_seconds,
                    )
                if not still_valid:
                    break
            except Exception as exc:  # noqa: BLE001
                logger.warning(f"旁路任务租约续租异常（将继续重试）: lease_key={lease_key}, err={exc}")

    renew_task = asyncio.create_task(_renew_loop())
    succeeded = False
    try:
        result = await work_fn()
        succeeded = True
        return result
    finally:
        stop_renew.set()
        renew_task.cancel()
        with contextlib.suppress(BaseException):
            await renew_task
        with contextlib.suppress(BaseException):
            async with db_session.AsyncSessionLocal() as release_db:
                await release_side_task_lease(
                    release_db,
                    lease_key=lease_key,
                    dispatch_token=dispatch_token,
                    completed=succeeded,
                    requeue=requeue_on_failure and not succeeded,
                )


async def _reconcile_orphan_objects_job(
    grace_period_seconds: int = 3600,
    dry_run: bool = False,
    *,
    lease_key: str | None = None,
    dispatch_token: str | None = None,
) -> dict[str, Any]:
    """异步扫描并回收超过宽限期且无数据库引用的对象存储孤儿文件。"""
    cfg = get_config()
    storage = _resolve_worker_pool(cfg).get_storage_client()

    async def _work() -> dict[str, Any]:
        async with db_session.AsyncSessionLocal() as db:
            return await reconcile_orphan_objects(
                db,
                storage_client=storage,
                settings=cfg,
                grace_period_seconds=grace_period_seconds,
                dry_run=dry_run,
            )

    return await _run_with_side_task_lease_fence(
        lease_key=lease_key or "side_lease:orphan_gc",
        dispatch_token=dispatch_token,
        lease_seconds=300,
        requeue_on_failure=False,
        work_fn=_work,
    )


@celery_app.task(
    name=BEAT_TASK_RECONCILE_ORPHAN_OBJECTS,
)
def reconcile_orphan_objects_task(
    grace_period_seconds: int = 3600,
    dry_run: bool = False,
    lease_key: str | None = None,
    dispatch_token: str | None = None,
) -> dict[str, Any]:
    """周期巡检并回收对象存储中未被引用的孤儿原件、归档包与列存文件。"""
    return _run_async(
        _reconcile_orphan_objects_job(
            grace_period_seconds,
            dry_run,
            lease_key=lease_key,
            dispatch_token=dispatch_token,
        ),
    )


async def _backfill_job(
    *,
    binding_id: int | None = None,
    dispatch_token: str | None = None,
) -> dict[str, Any]:
    cfg = get_config()
    pool = _resolve_worker_pool(cfg)
    governor = pool.get_qos_governor()
    storage = pool.get_storage_client()
    store = pool.get_vector_store()
    model = pool.get_model_gateway()
    if store is None or model is None:
        return {"status": "idle"}
    async with db_session.AsyncSessionLocal() as db:
        result = await run_backfill_batch(
            db,
            storage=storage,
            vector_store=store,
            model_gateway=model,
            qos_governor=governor,
            binding_id=binding_id,
            dispatch_token=dispatch_token,
        )
        if result is None:
            return {"status": "idle"}
        return {"kb_id": result.kb_id, "generation": result.target_generation, "synced": len(result.synced_doc_uids)}


@celery_app.task(name=TASK_BACKFILL)
def backfill_generation_task(
    binding_id: int | None = None,
    dispatch_token: str | None = None,
) -> dict[str, Any]:
    """按 P2 配额消费一页已登记的回填工作。"""
    return _run_async(_backfill_job(binding_id=binding_id, dispatch_token=dispatch_token))


async def _extract_document_lexicon_candidates_job(
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    build_uid: str,
    lease_token: str | None = None,
) -> dict[str, Any]:
    """异步扫描已发布文档切块的通用结构并写入受控 ADVISORY 待审同义词候选池。"""

    async def _work() -> dict[str, Any]:
        async with db_session.AsyncSessionLocal() as db:
            return await extract_document_synonym_candidates(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_uid,
                build_uid=build_uid,
            )

    return await _run_with_side_task_lease_fence(
        lease_key=f"side_lease:lexicon:{build_uid}",
        dispatch_token=lease_token,
        lease_seconds=_LEXICON_SIDE_LEASE_SECONDS,
        requeue_on_failure=True,
        work_fn=_work,
    )


@celery_app.task(name=TASK_EXTRACT_LEXICON_CANDIDATES, ignore_result=True)
def extract_lexicon_candidates_task(
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    build_uid: str,
    lease_token: str | None = None,
) -> None:
    """P2 低优异步抽取已发布文档的通用结构同义词候选（绝不阻塞文档发布）。"""
    _run_async(
        _extract_document_lexicon_candidates_job(
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=doc_uid,
            build_uid=build_uid,
            lease_token=lease_token,
        ),
    )


async def _enqueue_lexicon_candidate_extraction(
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    build_uid: str,
) -> None:
    """按共享 P2 Guard-Channel 预算投递候选词库抽取（满载时入 PG 排队，Broker 失败自动原子回滚去重键与租约）。"""
    cfg = get_config()
    dedup_key = f"loom_rag:lexicon:dedup:{build_uid}"
    owner_token = generate_uuid7()
    redis_pool = db_redis.redis_pool if getattr(cfg, "REDIS_ENABLED", False) else None
    redis_acquired = False
    if redis_pool is not None:
        try:
            redis_acquired = bool(await redis_pool.set(dedup_key, owner_token, nx=True, ex=_LEXICON_DEDUP_TTL_SECONDS))
            if not redis_acquired:
                return
        except RedisError as exc:
            logger.debug(f"候选词库抽取去重键读取异常（继续由 PG 租约协调）: build_uid={build_uid}, err={exc}")

    lease_key = f"side_lease:lexicon:{build_uid}"
    lease_token: str | None = None
    try:
        async with db_session.AsyncSessionLocal() as db:
            lease_token, _, _ = await try_acquire_side_task_lease(
                db,
                lease_key=lease_key,
                task_name=TASK_EXTRACT_LEXICON_CANDIDATES,
                payload={
                    "tenant_id": tenant_id,
                    "kb_id": kb_id,
                    "doc_uid": doc_uid,
                    "build_uid": build_uid,
                },
                total_slots=max(1, int(cfg.KB_INGEST_TOTAL_SLOTS)),
                reserved_p1_slots=max(0, int(cfg.KB_INGEST_RESERVED_P1_SLOTS)),
                lease_seconds=_LEXICON_SIDE_LEASE_SECONDS,
                enqueue_if_busy=True,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_uid,
                build_uid=build_uid,
            )
    except Exception as exc:  # noqa: BLE001
        if redis_acquired and redis_pool is not None:
            with contextlib.suppress(Exception):
                await _release_redis_key_if_owner(redis_pool, dedup_key, owner_token)
        logger.warning(f"候选词库抽取申请共享 P2 槽位异常（已忽略）: build_uid={build_uid}, err={exc}")
        return

    if lease_token is None:
        # 共享 P2 槽已满，已持久化为 PENDING 交由 pg-dispatcher 在槽位释放后补发，绝不侵占 P1 保留槽。
        if redis_acquired and redis_pool is not None:
            with contextlib.suppress(Exception):
                await _release_redis_key_if_owner(redis_pool, dedup_key, owner_token)
        return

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
                "lease_token": lease_token,
            },
            queue=QUEUE_P2_BULK,
            headers=trace_headers,
            expires=_LEXICON_DEDUP_TTL_SECONDS,
            retry=False,
        )
    except BaseException as exc:
        if redis_acquired and redis_pool is not None:
            with contextlib.suppress(BaseException):
                await _release_redis_key_if_owner(redis_pool, dedup_key, owner_token)
        with contextlib.suppress(BaseException):
            async with db_session.AsyncSessionLocal() as release_db:
                await release_side_task_lease(
                    release_db,
                    lease_key=lease_key,
                    dispatch_token=lease_token,
                    completed=False,
                    requeue=True,
                )
        if isinstance(exc, asyncio.CancelledError):
            raise
        logger.warning(
            f"投递 P2 候选词库抽取任务失败（已释放去重键与共享租约并入队重试，不影响文档发布）: "
            f"tenant_id={tenant_id}, kb_id={kb_id}, doc_uid={doc_uid}, build_uid={build_uid}, err={exc}",
        )
