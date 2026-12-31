# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 21:30:00
# @Author  : yangyuexiong
# @File    : pg_dispatcher.py
"""独立轻量 PostgreSQL 控制面进程：Guard-Channel 统一入库派发、发件箱投递、对账与周期调度（PR33）。

严格遵守零解析栈导入约束：本模块通过 ``celery_app.send_task(...)`` 与 ``app.services.runtime_clients``
投递消息与复用轻量客户端，严禁导入 ``app.tasks.ingest_tasks``、``worker_runner``、``haystack``、
``polars`` 或文档解析器。
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import os
import signal
import sys
import time
from collections.abc import Awaitable, Callable, Sequence
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

import asyncpg  # type: ignore[import-untyped]
from kombu.exceptions import ChannelError, OperationalError
from loguru import logger
from redis.exceptions import RedisError

from app.core.config import BaseConfig, get_config
from app.core.enums import OutboxEventType, QoSPriority
from app.core.executor import run_in_sync_executor
from app.core.telemetry import get_bound_request_id, get_bound_trace_id
from app.core.transitions import default_clock
from app.db import redis_client as db_redis
from app.db import session as db_session
from app.db.redis_client import close_redis_connection_pool, create_redis_connection_pool
from app.db.session import close_db, init_db
from app.services.ingestion.dispatcher import (
    IngestDispatchMessage,
    dispatch_pending_ingest_outbox,
    reconcile_ingest_runs,
)
from app.services.publication.delivery import (
    claim_pending_outbox_batch,
    dispatch_single_outbox_event,
)
from app.services.publication.mutations import (
    claim_pending_side_task_leases,
    claim_periodic_cadence_in_pg,
    commit_periodic_cadence_in_pg,
    get_ingest_slot_occupancy,
    is_periodic_cadence_due_in_pg,
    release_periodic_cadence_in_pg,
    release_side_task_lease,
    sync_periodic_cadence_cooldown_in_pg,
    try_acquire_side_task_lease,
)
from app.services.publication.transitions import activate_due_pending_effective_documents
from app.services.releases.queries import (
    has_claimable_backfill_binding,
    release_backfill_dispatch_slot,
    reserve_backfill_dispatch_slot,
)
from app.services.runtime_clients import (
    WorkerClientPool,
    close_worker_client_pool,
    get_worker_client_pool,
)
from app.tasks.celery_app import (
    QUEUE_P2_BULK,
    TASK_EXTRACT_LEXICON_CANDIDATES,
    TASK_INGEST_DOCUMENT,
    celery_app,
    resolve_periodic_scheduler_specs,
)
from app.utils.uuid_tools import generate_uuid7

if TYPE_CHECKING:
    # 延迟导入：仅类型检查阶段引用模型网关类型。
    from app.integrations.model_gateway import ModelGatewayClient

    # 延迟导入：仅类型检查阶段引用 QoS 治理器类型。
    from app.integrations.qos import QoSGovernor

    # 延迟导入：仅类型检查阶段引用对象存储类型。
    from app.integrations.storage import RustFSClient

    # 延迟导入：仅类型检查阶段引用混合向量存储类型。
    from app.integrations.vector_store import HybridVectorStore

INGEST_OUTBOX_NOTIFY_CHANNEL = "loom_ingest_outbox"
DEFAULT_OUTBOX_DELIVERY_CONCURRENCY = 16
DEFAULT_PERIODIC_TICK_SECONDS = 5.0
DEFAULT_ORPHAN_GC_MAX_DEFER_SECONDS = 300.0
DEFAULT_LISTEN_HEALTH_PING_SECONDS = 30.0
DEFAULT_SHUTDOWN_GRACE_SECONDS = 10.0
_PERIODIC_SEND_LEASE_MAX_SECONDS = 15.0

REDIS_PERIODIC_BACKFILL_KEY = "loom_rag:scheduler:periodic:generation-backfill-10s"
REDIS_PERIODIC_ORPHAN_KEY = "loom_rag:scheduler:periodic:reconcile-orphan-objects-3600s"
REDIS_PERIODIC_ORPHAN_DUE_KEY = "loom_rag:scheduler:periodic:reconcile-orphan-due-since"

_REDIS_COMPARE_AND_DELETE_LUA = "if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) else return 0 end"
_REDIS_COMPARE_AND_COMMIT_LUA = (
    "local cur = redis.call('GET', KEYS[1]) "
    "if cur == ARGV[1] or not cur then redis.call('PSETEX', KEYS[1], tonumber(ARGV[2]), ARGV[3]); return 1 else return 0 end"
)

_OUTBOX_VECTOR_EVENTS: frozenset[str] = frozenset(
    {
        OutboxEventType.UPSERT_INDEX.value,
        OutboxEventType.UPDATE_TAGS.value,
        OutboxEventType.DELETE_VERSION.value,
    },
)
_OUTBOX_STORAGE_EVENTS: frozenset[str] = frozenset(
    {
        OutboxEventType.UPSERT_INDEX.value,
        OutboxEventType.DELETE_VERSION.value,
    },
)


def _decode_redis_str(raw: Any) -> str | None:
    if raw is None:
        return None
    return raw.decode() if isinstance(raw, bytes) else str(raw)


async def _redis_compare_and_delete(redis_client: Any, key: str, expected_value: str) -> bool:
    """按唯一持有者值原子删除 Redis 键，避免跨 TTL 慢失败误删其他副本的新键。"""
    eval_fn = getattr(redis_client, "eval", None)
    if callable(eval_fn):
        res = await eval_fn(_REDIS_COMPARE_AND_DELETE_LUA, 1, key, expected_value)
        return bool(int(res or 0))
    if _decode_redis_str(await redis_client.get(key)) == expected_value:
        await redis_client.delete(key)
        return True
    return False


async def _redis_compare_and_commit(
    redis_client: Any,
    key: str,
    expected_inflight: str,
    committed_value: str,
    ttl_ms: int,
) -> bool:
    """发送成功后按持有者令牌原子升级为完整周期冷却键。"""
    eval_fn = getattr(redis_client, "eval", None)
    if callable(eval_fn):
        res = await eval_fn(
            _REDIS_COMPARE_AND_COMMIT_LUA,
            1,
            key,
            expected_inflight,
            str(max(1000, int(ttl_ms))),
            committed_value,
        )
        return bool(int(res or 0))
    cur = _decode_redis_str(await redis_client.get(key))
    if cur is None or cur == expected_inflight:
        await redis_client.set(key, committed_value, px=max(1000, int(ttl_ms)))
        return True
    return False


def _resolve_dispatcher_pool(cfg: BaseConfig) -> WorkerClientPool:
    """解析当前控制面进程的轻量池化客户端容器。"""
    redis_pool = db_redis.redis_pool if getattr(cfg, "REDIS_ENABLED", False) else None
    return get_worker_client_pool(cfg, redis_client=redis_pool)


def _resolve_dispatcher_qos_governor(
    cfg: BaseConfig,
    qos_governor: QoSGovernor | None = None,
) -> QoSGovernor:
    """解析当前控制面使用的 QoS 治理器实例。"""
    if qos_governor is not None:
        return qos_governor
    return _resolve_dispatcher_pool(cfg).get_qos_governor()


async def send_celery_task(
    task_name: str,
    *,
    kwargs: dict[str, Any] | None = None,
    queue: str,
    headers: dict[str, str] | None = None,
    expires: int | float | None = None,
) -> str:
    """通过 ``celery_app.send_task`` 在线程池中异步投递任务，避免触发任务模块导入或阻塞事件循环。"""
    send_kwargs: dict[str, Any] = {
        "kwargs": kwargs or {},
        "queue": queue,
        "headers": headers or {},
        "retry": False,
    }
    if expires is not None:
        send_kwargs["expires"] = expires
    try:
        result = await run_in_sync_executor(celery_app.send_task, task_name, **send_kwargs)
    except (OperationalError, RedisError, OSError, TimeoutError) as exc:
        raise ConnectionError("Celery Broker 投递失败") from exc
    return str(result.id)


async def dispatch_ingest_message(message: IngestDispatchMessage) -> str:
    """将已校验的 ID-only IngestDispatchMessage 投递到对应优先级 Celery 队列。"""
    trace_headers = {
        "trace_id": get_bound_trace_id() or "",
        "request_id": get_bound_request_id() or "",
    }
    return await send_celery_task(
        TASK_INGEST_DOCUMENT,
        kwargs={"payload": message.to_payload()},
        queue=message.queue,
        headers=trace_headers,
    )


async def dispatch_pending_side_tasks_async(
    *,
    batch_size: int = 16,
    lease_seconds: int = 120,
    settings: BaseConfig | None = None,
    send_task_fn: Callable[..., Awaitable[str]] = send_celery_task,
) -> dict[str, Any]:
    """按共享 P2 Guard-Channel 预算补发因池满而延后排队的旁路任务（如词库候选抽取）。"""
    cfg = settings or get_config()
    async with db_session.AsyncSessionLocal() as db:
        claimed = await claim_pending_side_task_leases(
            db,
            total_slots=max(1, int(cfg.KB_INGEST_TOTAL_SLOTS)),
            reserved_p1_slots=max(0, int(cfg.KB_INGEST_RESERVED_P1_SLOTS)),
            lease_seconds=lease_seconds,
            batch_size=batch_size,
        )
    dispatched = 0
    failed = 0
    for item in claimed:
        lease_key = str(item["lease_key"])
        dispatch_token = str(item["dispatch_token"])
        payload = dict(item["payload"])
        task_name = str(payload.get("task") or TASK_EXTRACT_LEXICON_CANDIDATES)
        kwargs: dict[str, Any] = {
            "tenant_id": payload.get("tenant_id"),
            "kb_id": payload.get("kb_id"),
            "doc_uid": payload.get("doc_uid"),
            "build_uid": payload.get("build_uid"),
            "lease_token": dispatch_token,
        }
        try:
            await send_task_fn(
                task_name,
                kwargs=kwargs,
                queue=QUEUE_P2_BULK,
                expires=300,
            )
            dispatched += 1
        except BaseException as exc:
            failed += 1
            with contextlib.suppress(BaseException):
                async with db_session.AsyncSessionLocal() as release_db:
                    await release_side_task_lease(
                        release_db,
                        lease_key=lease_key,
                        dispatch_token=dispatch_token,
                        completed=False,
                        requeue=True,
                    )
            if isinstance(exc, asyncio.CancelledError):
                raise
            logger.warning(f"延迟旁路任务补发失败（已回退待重试）: lease_key={lease_key}, err={exc}")
    return {"claimed": len(claimed), "dispatched": dispatched, "failed": failed}


async def dispatch_ingest_outbox_async(
    batch_size: int = 50,
    lease_seconds: int = 15,
    *,
    settings: BaseConfig | None = None,
) -> dict[str, Any]:
    """委派至 ingestion.dispatcher 执行 Guard-Channel 统一准入认领与并发投递，并顺带补发空闲共享槽旁路任务。"""
    cfg = settings or get_config()
    governor = _resolve_dispatcher_qos_governor(cfg)
    deferred = await governor.bulk_deferral()
    summary = await dispatch_pending_ingest_outbox(
        db_session.AsyncSessionLocal,
        dispatch_fn=dispatch_ingest_message,
        batch_size=batch_size,
        lease_seconds=lease_seconds,
        total_slots=max(1, int(cfg.KB_INGEST_TOTAL_SLOTS)),
        reserved_p1_slots=max(0, int(cfg.KB_INGEST_RESERVED_P1_SLOTS)),
        p2_starvation_age_seconds=max(0, int(cfg.KB_INGEST_P2_STARVATION_AGE_SECONDS)),
        allow_bulk=deferred is None,
    )
    if deferred is None:
        side_summary = await dispatch_pending_side_tasks_async(settings=cfg)
        summary["side_tasks_dispatched"] = side_summary["dispatched"]
    return summary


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
    max_concurrency: int = DEFAULT_OUTBOX_DELIVERY_CONCURRENCY,
    vector_store: HybridVectorStore | None = None,
    storage_client: RustFSClient | None = None,
    model_gateway: ModelGatewayClient | None = None,
    settings: BaseConfig | None = None,
) -> dict[str, Any]:
    """异步批量认领并以有界并发派发非入库发件箱事件（按事件类型精准懒加载客户端，Webhook/STATUS_SWITCH 零重型依赖）。"""
    cfg = settings or get_config()
    async with db_session.AsyncSessionLocal() as db:
        events = await claim_pending_outbox_batch(
            db,
            batch_size=batch_size,
            lease_seconds=lease_seconds,
        )
    if not events:
        return {"claimed": 0, "acked": 0, "failed": 0}

    pool = _resolve_dispatcher_pool(cfg)
    batch_types = {str(getattr(ev, "event_type", "") or "") for ev in events}
    http_client = pool.get_webhook_http_client() if OutboxEventType.WEBHOOK_NOTIFY.value in batch_types else None
    needs_vector_store = bool(batch_types & _OUTBOX_VECTOR_EVENTS)
    needs_storage = bool(batch_types & _OUTBOX_STORAGE_EVENTS)
    needs_model_gateway = OutboxEventType.UPSERT_INDEX.value in batch_types

    effective_store = vector_store if vector_store is not None else (pool.get_vector_store() if needs_vector_store else None)
    effective_storage = storage_client if storage_client is not None else (pool.get_storage_client() if needs_storage else None)
    effective_gateway = model_gateway if model_gateway is not None else (pool.get_model_gateway() if needs_model_gateway else None)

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


async def _acquire_periodic_send_lease(
    *,
    cadence_key: str,
    redis_key: str,
    send_lease_seconds: float,
    effective_redis: Any | None,
    now_epoch: float,
) -> tuple[str | None, str]:
    """两阶段周期防重第 1 步：获取短期发送租约（优先 Redis，Redis 不可用或异常时自动切至 PG 跨副本锁）。"""
    token = generate_uuid7()
    inflight_val = f"inflight:{token}"
    lease_ms = max(1000, int(send_lease_seconds * 1000))
    if effective_redis is not None:
        try:
            acquired = bool(await effective_redis.set(redis_key, inflight_val, nx=True, px=lease_ms))
            return (token if acquired else None), "redis"
        except RedisError as exc:
            logger.warning(f"周期调度 Redis 发送租约异常，切至 PG 跨副本协调: key={cadence_key}, err={exc}")

    async with db_session.AsyncSessionLocal() as db:
        pg_token = await claim_periodic_cadence_in_pg(
            db,
            cadence_key=cadence_key,
            send_lease_seconds=send_lease_seconds,
            now_epoch=now_epoch,
        )
    return pg_token, "pg"


async def _commit_periodic_cadence(
    *,
    cadence_key: str,
    redis_key: str,
    backend: str,
    token: str,
    interval_seconds: float,
    effective_redis: Any | None,
    now_epoch: float,
) -> None:
    """两阶段周期防重第 2 步：发送成功后原子提交完整周期冷却键，并双写 PG 冷却截止时间以抗 Redis 故障切换。"""
    if backend == "redis" and effective_redis is not None:
        try:
            await _redis_compare_and_commit(
                effective_redis,
                redis_key,
                f"inflight:{token}",
                f"committed:{token}",
                max(1000, int(interval_seconds * 1000)),
            )
        except RedisError as exc:
            logger.warning(f"周期调度 Redis 提交冷却失败，同步记录至 PG: key={cadence_key}, err={exc}")
        with contextlib.suppress(Exception):
            async with db_session.AsyncSessionLocal() as db:
                await sync_periodic_cadence_cooldown_in_pg(
                    db,
                    cadence_key=cadence_key,
                    token=token,
                    interval_seconds=interval_seconds,
                    now_epoch=now_epoch,
                )
        return
    async with db_session.AsyncSessionLocal() as db:
        await commit_periodic_cadence_in_pg(
            db,
            cadence_key=cadence_key,
            token=token,
            interval_seconds=interval_seconds,
            now_epoch=now_epoch,
        )


async def _release_periodic_send_lease(
    *,
    cadence_key: str,
    redis_key: str,
    backend: str,
    token: str,
    effective_redis: Any | None,
    now_epoch: float,
) -> None:
    """发送失败、池满或任务被取消时，按持有者 token 原子撤销短期发送租约，绝不误删新副本的键。"""
    if backend == "redis" and effective_redis is not None:
        with contextlib.suppress(BaseException):
            await _redis_compare_and_delete(effective_redis, redis_key, f"inflight:{token}")
        return
    with contextlib.suppress(BaseException):
        async with db_session.AsyncSessionLocal() as db:
            await release_periodic_cadence_in_pg(
                db,
                cadence_key=cadence_key,
                token=token,
                now_epoch=now_epoch,
            )


async def run_periodic_scheduler_tick(
    *,
    state: dict[str, Any] | None = None,
    settings: BaseConfig | None = None,
    redis_client: Any | None = None,
    qos_governor: QoSGovernor | None = None,
    send_task_fn: Callable[..., Awaitable[str]] = send_celery_task,
    max_orphan_defer_seconds: float = DEFAULT_ORPHAN_GC_MAX_DEFER_SECONDS,
    now_monotonic: float | None = None,
    now_epoch: float | None = None,
) -> dict[str, Any]:
    """执行单次周期调度检查（替代 Celery Beat）：消费唯一事实源规格、共享 Guard-Channel P2 预算与两阶段防重。"""
    del now_monotonic
    cfg = settings or get_config()
    sched_state = state if state is not None else {}
    epoch_now = time.time() if now_epoch is None else float(now_epoch)
    tick_clock = (lambda: datetime.fromtimestamp(epoch_now, tz=UTC)) if now_epoch is not None else default_clock
    effective_redis = redis_client if redis_client is not None else (db_redis.redis_pool if getattr(cfg, "REDIS_ENABLED", False) else None)
    governor = _resolve_dispatcher_qos_governor(cfg, qos_governor=qos_governor)

    specs = resolve_periodic_scheduler_specs(cfg)
    bf_spec = specs["generation-backfill-10s"]
    gc_spec = specs["reconcile-orphan-objects-3600s"]

    total_slots = max(1, int(cfg.KB_INGEST_TOTAL_SLOTS))
    effective_reserved_p1 = min(max(0, int(cfg.KB_INGEST_RESERVED_P1_SLOTS)), max(0, total_slots - 1))
    max_p2_slots = total_slots - effective_reserved_p1
    backfill_interval = float(bf_spec["interval_seconds"])
    orphan_interval = float(gc_spec["interval_seconds"])

    async with db_session.AsyncSessionLocal() as db:
        active_p1, active_p2 = await get_ingest_slot_occupancy(db, clock=tick_clock)
        has_backfill_work = await has_claimable_backfill_binding(db, now_epoch=epoch_now)

    active_total = active_p1 + active_p2
    free_total = max(0, total_slots - active_total)
    free_p2 = max(0, max_p2_slots - active_p2)

    # 1. generation-backfill-10s：在全局单锁下原子预留 1 条回填绑定并计入 active_p2，绝不侵占 P1 保留槽。
    backfill_result: dict[str, Any] = {"status": "idle"}
    if not has_backfill_work:
        backfill_result = {"status": "idle_no_binding"}
    else:
        deferred = await governor.bulk_deferral()
        if deferred is not None:
            backfill_result = {"status": "deferred_qos", "reason": deferred.reason}
        elif free_total <= 0 or free_p2 <= 0:
            backfill_result = {"status": "deferred_pool_busy", "active_p1": active_p1, "active_p2": active_p2}
        else:
            send_lease_s = min(_PERIODIC_SEND_LEASE_MAX_SECONDS, backfill_interval)
            cadence_token, cadence_backend = await _acquire_periodic_send_lease(
                cadence_key="generation-backfill-10s",
                redis_key=REDIS_PERIODIC_BACKFILL_KEY,
                send_lease_seconds=send_lease_s,
                effective_redis=effective_redis,
                now_epoch=epoch_now,
            )
            if cadence_token is None:
                backfill_result = {"status": "cooldown"}
            else:
                async with db_session.AsyncSessionLocal() as db:
                    reserved, active_p1, active_p2 = await reserve_backfill_dispatch_slot(
                        db,
                        total_slots=total_slots,
                        reserved_p1_slots=effective_reserved_p1,
                        dispatch_lease_seconds=max(15.0, backfill_interval),
                        now_epoch=epoch_now,
                        clock=tick_clock,
                    )
                if reserved is None:
                    await _release_periodic_send_lease(
                        cadence_key="generation-backfill-10s",
                        redis_key=REDIS_PERIODIC_BACKFILL_KEY,
                        backend=cadence_backend,
                        token=cadence_token,
                        effective_redis=effective_redis,
                        now_epoch=epoch_now,
                    )
                    backfill_result = {"status": "deferred_pool_busy", "active_p1": active_p1, "active_p2": active_p2}
                else:
                    binding_id, binding_token = reserved
                    active_total = active_p1 + active_p2
                    free_total = max(0, total_slots - active_total)
                    free_p2 = max(0, max_p2_slots - active_p2)
                    try:
                        task_id = await send_task_fn(
                            bf_spec["task"],
                            kwargs={},
                            queue=bf_spec["queue"],
                            expires=max(1, int(backfill_interval)),
                        )
                    except BaseException as exc:
                        with contextlib.suppress(BaseException):
                            async with db_session.AsyncSessionLocal() as rel_db:
                                await release_backfill_dispatch_slot(
                                    rel_db,
                                    binding_id=binding_id,
                                    dispatch_token=binding_token,
                                )
                        await _release_periodic_send_lease(
                            cadence_key="generation-backfill-10s",
                            redis_key=REDIS_PERIODIC_BACKFILL_KEY,
                            backend=cadence_backend,
                            token=cadence_token,
                            effective_redis=effective_redis,
                            now_epoch=epoch_now,
                        )
                        if isinstance(exc, asyncio.CancelledError):
                            raise
                        logger.warning(f"周期回填任务投递失败（已原子撤销防重与槽位租约）: err={exc}")
                        backfill_result = {"status": "dispatch_failed", "error": str(exc) or type(exc).__name__}
                    else:
                        await _commit_periodic_cadence(
                            cadence_key="generation-backfill-10s",
                            redis_key=REDIS_PERIODIC_BACKFILL_KEY,
                            backend=cadence_backend,
                            token=cadence_token,
                            interval_seconds=backfill_interval,
                            effective_redis=effective_redis,
                            now_epoch=epoch_now,
                        )
                        backfill_result = {"status": "dispatched", "task_id": task_id, "queue": bf_spec["queue"]}

    # 2. reconcile-orphan-objects-3600s：常规需共享 P2 槽空闲，持续满载超退让上限后保底投递；两阶段租约防丢周期。
    orphan_result: dict[str, Any] = {"status": "cooldown"}
    orphan_due = False
    orphan_used_redis = False
    if effective_redis is not None:
        try:
            orphan_used_redis = True
            orphan_due = not bool(await effective_redis.exists(REDIS_PERIODIC_ORPHAN_KEY))
        except RedisError as exc:
            logger.warning(f"孤儿清理 Redis 状态查询异常，切至 PG 跨副本查询: err={exc}")
            orphan_used_redis = False
    if not orphan_used_redis:
        async with db_session.AsyncSessionLocal() as db:
            orphan_due = await is_periodic_cadence_due_in_pg(
                db,
                cadence_key="reconcile-orphan-objects-3600s",
                now_epoch=epoch_now,
            )

    if orphan_due:
        force_after_defer = False
        pool_has_shared_slot = free_total > 0 and free_p2 > 0
        if not pool_has_shared_slot:
            due_since_epoch: float | None = None
            if orphan_used_redis and effective_redis is not None:
                try:
                    raw_due = await effective_redis.get(REDIS_PERIODIC_ORPHAN_DUE_KEY)
                    if raw_due is None:
                        await effective_redis.set(
                            REDIS_PERIODIC_ORPHAN_DUE_KEY,
                            str(epoch_now),
                            nx=True,
                            ex=max(600, int(orphan_interval)),
                        )
                        raw_due = await effective_redis.get(REDIS_PERIODIC_ORPHAN_DUE_KEY)
                    if raw_due is not None:
                        due_since_epoch = float(_decode_redis_str(raw_due) or epoch_now)
                except (RedisError, ValueError):
                    due_since_epoch = None
            if due_since_epoch is None:
                due_since_epoch = float(sched_state.setdefault("orphan_due_since_epoch", epoch_now))
            waited = max(0.0, epoch_now - due_since_epoch)
            if waited >= max(0.0, float(max_orphan_defer_seconds)):
                force_after_defer = True
            else:
                orphan_result = {
                    "status": "deferred_pool_busy",
                    "waited_seconds": round(waited, 2),
                    "active_total": active_total,
                    "active_p2": active_p2,
                }

        if pool_has_shared_slot or force_after_defer:
            send_lease_s = min(_PERIODIC_SEND_LEASE_MAX_SECONDS, orphan_interval)
            gc_cadence_token, gc_cadence_backend = await _acquire_periodic_send_lease(
                cadence_key="reconcile-orphan-objects-3600s",
                redis_key=REDIS_PERIODIC_ORPHAN_KEY,
                send_lease_seconds=send_lease_s,
                effective_redis=effective_redis if orphan_used_redis else None,
                now_epoch=epoch_now,
            )
            if gc_cadence_token is None:
                orphan_result = {"status": "cooldown"}
            else:
                async with db_session.AsyncSessionLocal() as db:
                    gc_slot_token, active_p1, active_p2 = await try_acquire_side_task_lease(
                        db,
                        lease_key="side_lease:orphan_gc",
                        task_name=gc_spec["task"],
                        payload={"queue": gc_spec["queue"]},
                        total_slots=total_slots,
                        reserved_p1_slots=effective_reserved_p1,
                        lease_seconds=300,
                        allow_reserved_override=force_after_defer,
                        enqueue_if_busy=False,
                        clock=tick_clock,
                    )
                if gc_slot_token is None:
                    await _release_periodic_send_lease(
                        cadence_key="reconcile-orphan-objects-3600s",
                        redis_key=REDIS_PERIODIC_ORPHAN_KEY,
                        backend=gc_cadence_backend,
                        token=gc_cadence_token,
                        effective_redis=effective_redis if orphan_used_redis else None,
                        now_epoch=epoch_now,
                    )
                    orphan_result = {
                        "status": "deferred_pool_busy",
                        "active_total": active_p1 + active_p2,
                        "active_p2": active_p2,
                    }
                else:
                    try:
                        task_id = await send_task_fn(
                            gc_spec["task"],
                            kwargs={
                                "lease_key": "side_lease:orphan_gc",
                                "dispatch_token": gc_slot_token,
                            },
                            queue=gc_spec["queue"],
                            expires=max(60, int(orphan_interval)),
                        )
                    except BaseException as exc:
                        with contextlib.suppress(BaseException):
                            async with db_session.AsyncSessionLocal() as rel_db:
                                await release_side_task_lease(
                                    rel_db,
                                    lease_key="side_lease:orphan_gc",
                                    dispatch_token=gc_slot_token,
                                    completed=False,
                                )
                        await _release_periodic_send_lease(
                            cadence_key="reconcile-orphan-objects-3600s",
                            redis_key=REDIS_PERIODIC_ORPHAN_KEY,
                            backend=gc_cadence_backend,
                            token=gc_cadence_token,
                            effective_redis=effective_redis if orphan_used_redis else None,
                            now_epoch=epoch_now,
                        )
                        if isinstance(exc, asyncio.CancelledError):
                            raise
                        logger.warning(f"周期孤儿清理任务投递失败（已原子撤销防重与槽位租约）: err={exc}")
                        orphan_result = {"status": "dispatch_failed", "error": str(exc) or type(exc).__name__}
                    else:
                        await _commit_periodic_cadence(
                            cadence_key="reconcile-orphan-objects-3600s",
                            redis_key=REDIS_PERIODIC_ORPHAN_KEY,
                            backend=gc_cadence_backend,
                            token=gc_cadence_token,
                            interval_seconds=orphan_interval,
                            effective_redis=effective_redis if orphan_used_redis else None,
                            now_epoch=epoch_now,
                        )
                        sched_state.pop("orphan_due_since_epoch", None)
                        if orphan_used_redis and effective_redis is not None:
                            with contextlib.suppress(Exception):
                                await effective_redis.delete(REDIS_PERIODIC_ORPHAN_DUE_KEY)
                        orphan_result = {
                            "status": "dispatched_after_defer" if force_after_defer else "dispatched",
                            "task_id": task_id,
                            "queue": gc_spec["queue"],
                        }

    return {
        "active_p1": active_p1,
        "active_p2": active_p2,
        "total_slots": total_slots,
        "reserved_p1_slots": effective_reserved_p1,
        "backfill": backfill_result,
        "orphan_gc": orphan_result,
    }


def _to_asyncpg_dsn(database_url: str) -> str | None:
    """将 SQLAlchemy PostgreSQL URL 转换为 asyncpg DSN；非 PG 返回 None。"""
    raw = str(database_url or "").strip()
    if raw.startswith("postgresql+asyncpg://"):
        return "postgresql://" + raw[len("postgresql+asyncpg://") :]
    if raw.startswith(("postgresql://", "postgres://")):
        return raw
    return None


async def _wait_stop_or_wakeup(
    stop_event: asyncio.Event,
    wakeup_event: asyncio.Event,
    wait_seconds: float,
) -> None:
    """等待退出信号、NOTIFY 唤醒事件或有界轮询超时。"""
    if stop_event.is_set() or wakeup_event.is_set():
        return
    stop_task = asyncio.create_task(stop_event.wait())
    wake_task = asyncio.create_task(wakeup_event.wait())
    try:
        await asyncio.wait(
            {stop_task, wake_task},
            timeout=max(0.05, float(wait_seconds)),
            return_when=asyncio.FIRST_COMPLETED,
        )
    finally:
        for task in (stop_task, wake_task):
            if not task.done():
                task.cancel()
        await asyncio.gather(stop_task, wake_task, return_exceptions=True)


async def listen_ingest_outbox_notifications(
    wakeup_event: asyncio.Event,
    stop_event: asyncio.Event,
    *,
    database_url: str,
    channel: str = INGEST_OUTBOX_NOTIFY_CHANNEL,
    health_ping_seconds: float = DEFAULT_LISTEN_HEALTH_PING_SECONDS,
) -> None:
    """在 PostgreSQL 上监听 `loom_ingest_outbox` NOTIFY 频道，具备断线监听与周期心跳自动重连能力。"""
    dsn = _to_asyncpg_dsn(database_url)
    if dsn is None:
        return

    backoff = 1.0
    while not stop_event.is_set():
        conn: Any = None
        try:
            conn = await asyncpg.connect(dsn)
            conn_closed = asyncio.Event()

            def _on_notify(_conn: Any, _pid: int, _ch: str, _payload: str) -> None:
                wakeup_event.set()

            def _on_terminate(_conn: Any, _closed: asyncio.Event = conn_closed) -> None:
                _closed.set()

            add_term = getattr(conn, "add_termination_listener", None)
            if callable(add_term):
                add_term(_on_terminate)
            await conn.add_listener(channel, _on_notify)
            logger.info(f"PG 派发进程已订阅 LISTEN 频道: channel={channel}, pid={os.getpid()}")
            backoff = 1.0
            wakeup_event.set()

            while not stop_event.is_set() and not conn_closed.is_set():
                stop_task = asyncio.create_task(stop_event.wait())
                closed_task = asyncio.create_task(conn_closed.wait())
                try:
                    done, _ = await asyncio.wait(
                        {stop_task, closed_task},
                        timeout=max(1.0, float(health_ping_seconds)),
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                finally:
                    for t in (stop_task, closed_task):
                        if not t.done():
                            t.cancel()
                    await asyncio.gather(stop_task, closed_task, return_exceptions=True)

                if stop_event.is_set():
                    break
                if conn_closed.is_set() or (callable(getattr(conn, "is_closed", None)) and conn.is_closed()):
                    raise ConnectionError("PG LISTEN 连接已终止")
                if not done:
                    await asyncio.wait_for(conn.execute("SELECT 1"), timeout=5.0)
        except asyncio.CancelledError:
            return
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"PG LISTEN 连接异常，将退避 {backoff:.1f}s 后重连（期间由有界轮询兜底）: err={exc}")
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop_event.wait(), timeout=backoff)
            backoff = min(backoff * 2.0, 5.0)
        finally:
            if conn is not None:
                with contextlib.suppress(Exception):
                    await conn.close()


async def ingest_dispatch_loop(
    stop_event: asyncio.Event,
    wakeup_event: asyncio.Event,
    *,
    poll_interval: float,
    batch_size: int,
    lease_seconds: int,
    dispatch_fn: Callable[..., Awaitable[dict[str, Any]]] = dispatch_ingest_outbox_async,
) -> None:
    """独立入库派发循环：由 LISTEN/NOTIFY 即时唤醒，并保留有界轮询兜底，绝不被慢 Webhook 阻塞。"""
    while not stop_event.is_set():
        wakeup_event.clear()
        more_ingest = False
        try:
            summary = await dispatch_fn(
                batch_size=batch_size,
                lease_seconds=lease_seconds,
            )
            more_ingest = bool(summary and summary.get("saturated_batch") and not summary.get("failed"))
        except asyncio.CancelledError:
            return
        except Exception:  # noqa: BLE001
            logger.exception(f"PG 入库派发循环执行异常，将在下个周期重试: pid={os.getpid()}")
        if more_ingest:
            await asyncio.sleep(0)
            continue
        await _wait_stop_or_wakeup(stop_event, wakeup_event, poll_interval)


async def outbox_delivery_loop(
    stop_event: asyncio.Event,
    *,
    poll_interval: float,
    batch_size: int,
    lease_seconds: int,
    max_concurrency: int = DEFAULT_OUTBOX_DELIVERY_CONCURRENCY,
    deliver_fn: Callable[..., Awaitable[dict[str, Any]]] = dispatch_outbox_batch_async,
) -> None:
    """独立非入库发件箱（Webhook/索引清理）投递循环，与入库派发彻底解耦。"""
    while not stop_event.is_set():
        try:
            await deliver_fn(
                batch_size=batch_size,
                lease_seconds=max(lease_seconds, 30),
                max_concurrency=max_concurrency,
            )
        except asyncio.CancelledError:
            return
        except Exception:  # noqa: BLE001
            logger.exception(f"PG 发件箱投递循环执行异常，将在下个周期重试: pid={os.getpid()}")
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(stop_event.wait(), timeout=max(0.1, float(poll_interval)))


async def reconcile_loop(
    stop_event: asyncio.Event,
    *,
    poll_interval: float,
    batch_size: int,
    stale_timeout_seconds: int,
    reconcile_fn: Callable[..., Awaitable[dict[str, Any]]] = reconcile_stale_documents_async,
) -> None:
    """独立租约回收与滞留补投对账循环。"""
    while not stop_event.is_set():
        try:
            await reconcile_fn(
                stale_timeout_seconds=stale_timeout_seconds,
                batch_size=batch_size,
            )
        except asyncio.CancelledError:
            return
        except Exception:  # noqa: BLE001
            logger.exception(f"PG 对账循环执行异常，将在下个周期重试: pid={os.getpid()}")
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(stop_event.wait(), timeout=max(0.1, float(poll_interval)))


async def periodic_scheduler_loop(
    stop_event: asyncio.Event,
    *,
    tick_interval: float = DEFAULT_PERIODIC_TICK_SECONDS,
    tick_fn: Callable[..., Awaitable[dict[str, Any]]] = run_periodic_scheduler_tick,
) -> None:
    """独立周期调度循环（替代 Celery Beat）：按槽位预算与两阶段防重触发回填与孤儿清理。"""
    state: dict[str, Any] = {}
    while not stop_event.is_set():
        try:
            await tick_fn(state=state)
        except asyncio.CancelledError:
            return
        except Exception:  # noqa: BLE001
            logger.exception(f"PG 周期调度循环执行异常，将在下个周期重试: pid={os.getpid()}")
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(stop_event.wait(), timeout=max(0.2, float(tick_interval)))


async def run_dispatcher_cycle(
    *,
    run_ingest_dispatch: bool = True,
    run_outbox: bool = True,
    run_reconcile: bool = True,
    run_periodic: bool = True,
    batch_size: int = 50,
    lease_seconds: int = 15,
    stale_timeout_seconds: int = 60,
    stop_event: asyncio.Event | None = None,
) -> dict[str, Any]:
    """执行单轮 PostgreSQL 入库派发、其余发件箱、统一对账与周期调度（每阶段前检查 stop_event）。"""
    ingest_dispatch_summary: dict[str, Any] | None = None
    outbox_summary: dict[str, Any] | None = None
    reconcile_summary: dict[str, Any] | None = None
    periodic_summary: dict[str, Any] | None = None

    def _stopped() -> bool:
        return stop_event is not None and stop_event.is_set()

    if run_reconcile and not _stopped():
        reconcile_summary = await reconcile_stale_documents_async(
            stale_timeout_seconds=stale_timeout_seconds,
            batch_size=batch_size,
        )
    if run_ingest_dispatch and not _stopped():
        ingest_dispatch_summary = await dispatch_ingest_outbox_async(
            batch_size=batch_size,
            lease_seconds=lease_seconds,
        )
    if run_outbox and not _stopped():
        outbox_summary = await dispatch_outbox_batch_async(
            batch_size=batch_size,
            lease_seconds=max(lease_seconds, 30),
        )
    if run_periodic and not _stopped():
        periodic_summary = await run_periodic_scheduler_tick()

    summary: dict[str, Any] = {
        "pid": os.getpid(),
        "stopped": _stopped(),
        "ingest_dispatch": ingest_dispatch_summary,
        "outbox": outbox_summary,
        "reconcile": reconcile_summary,
        "periodic": periodic_summary,
    }
    logger.info(
        f"PG 控制面周期完成: pid={summary['pid']}, stopped={summary['stopped']}, "
        f"ingest_dispatch={ingest_dispatch_summary}, outbox={outbox_summary}, "
        f"reconcile={reconcile_summary}, periodic={periodic_summary}",
    )
    return summary


async def _run_dispatcher_process(
    *,
    once: bool,
    outbox_interval: float,
    reconcile_interval: float,
    periodic_interval: float,
    batch_size: int,
    lease_seconds: int,
    stale_timeout_seconds: int,
    shutdown_grace_seconds: float = DEFAULT_SHUTDOWN_GRACE_SECONDS,
) -> int:
    """初始化独立控制面进程数据库连接并在单次或常驻循环模式下运行派发、对账与周期调度。"""
    settings = get_config()
    await init_db()
    if settings.REDIS_ENABLED:
        await create_redis_connection_pool()

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()

    def _request_shutdown(sig_name: str) -> None:
        """记录退出信号并唤醒常驻调度循环执行有界收尾。"""
        logger.info(f"PG 派发进程收到退出信号 {sig_name}，准备优雅停止: pid={os.getpid()}")
        stop_event.set()

    def _make_signal_fallback(sig_name: str) -> Any:
        """构造用于不支持事件循环信号处理器平台的同步信号回调。"""

        def _handler(_signum: int, _frame: Any) -> None:
            _request_shutdown(sig_name)

        return _handler

    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, _request_shutdown, sig.name)
        except NotImplementedError:
            signal.signal(sig, _make_signal_fallback(sig.name))

    try:
        if once:
            summary = await run_dispatcher_cycle(
                run_ingest_dispatch=True,
                run_outbox=True,
                run_reconcile=True,
                run_periodic=True,
                batch_size=batch_size,
                lease_seconds=lease_seconds,
                stale_timeout_seconds=stale_timeout_seconds,
                stop_event=stop_event,
            )
            sys.stdout.write(json.dumps(summary, ensure_ascii=False) + "\n")
            sys.stdout.flush()
            return 0

        logger.info(
            f"PG 控制面常驻进程已启动（四循环解耦 + LISTEN/NOTIFY + 周期调度）: pid={os.getpid()}, "
            f"outbox_interval={outbox_interval}s, reconcile_interval={reconcile_interval}s, "
            f"periodic_interval={periodic_interval}s, total_slots={settings.KB_INGEST_TOTAL_SLOTS}, "
            f"reserved_p1_slots={settings.KB_INGEST_RESERVED_P1_SLOTS}",
        )
        wakeup_event = asyncio.Event()
        tasks = [
            asyncio.create_task(
                listen_ingest_outbox_notifications(
                    wakeup_event,
                    stop_event,
                    database_url=settings.database_url,
                ),
            ),
            asyncio.create_task(
                ingest_dispatch_loop(
                    stop_event,
                    wakeup_event,
                    poll_interval=outbox_interval,
                    batch_size=batch_size,
                    lease_seconds=lease_seconds,
                ),
            ),
            asyncio.create_task(
                outbox_delivery_loop(
                    stop_event,
                    poll_interval=outbox_interval,
                    batch_size=batch_size,
                    lease_seconds=lease_seconds,
                    max_concurrency=DEFAULT_OUTBOX_DELIVERY_CONCURRENCY,
                ),
            ),
            asyncio.create_task(
                reconcile_loop(
                    stop_event,
                    poll_interval=reconcile_interval,
                    batch_size=batch_size,
                    stale_timeout_seconds=stale_timeout_seconds,
                ),
            ),
            asyncio.create_task(
                periodic_scheduler_loop(
                    stop_event,
                    tick_interval=periodic_interval,
                ),
            ),
        ]
        await stop_event.wait()
        _, pending = await asyncio.wait(tasks, timeout=max(0.5, float(shutdown_grace_seconds)))
        for task in pending:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

        logger.info(f"PG 控制面常驻进程已优雅退出: pid={os.getpid()}")
        return 0
    finally:
        try:
            await close_worker_client_pool()
        except Exception:  # noqa: BLE001
            logger.exception(f"PG 控制面进程关闭池化客户端失败: pid={os.getpid()}")
        if settings.REDIS_ENABLED:
            try:
                await close_redis_connection_pool()
            except Exception:  # noqa: BLE001
                logger.exception(f"PG 控制面进程关闭 Redis 连接池失败: pid={os.getpid()}")
        try:
            await close_db()
        except Exception:  # noqa: BLE001
            logger.exception(f"PG 控制面进程关闭数据库连接池失败: pid={os.getpid()}")


def build_arg_parser() -> argparse.ArgumentParser:
    """构建 PG 独立控制面进程命令行参数解析器。"""
    parser = argparse.ArgumentParser(
        prog="python -m app.tasks.pg_dispatcher",
        description="独立轻量 PostgreSQL 控制面进程（Guard-Channel 派发、发件箱、对账与周期调度）",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="仅执行一轮派发、对账与周期调度并输出 JSON 摘要后退出",
    )
    parser.add_argument(
        "--outbox-interval",
        type=float,
        default=2.0,
        help="DISPATCH_INGEST 与发件箱批量派发轮询间隔（秒，默认 2.0）",
    )
    parser.add_argument(
        "--reconcile-interval",
        type=float,
        default=15.0,
        help="过期租约与滞留任务对账巡检间隔（秒，默认 15.0）",
    )
    parser.add_argument(
        "--periodic-interval",
        type=float,
        default=DEFAULT_PERIODIC_TICK_SECONDS,
        help="周期任务调度节拍间隔（秒，默认 5.0）",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=50,
        help="单批次认领发件箱事件上限（默认 50）",
    )
    parser.add_argument(
        "--lease-seconds",
        type=int,
        default=15,
        help="发件箱事件短租约锁定时长（秒，默认 15）",
    )
    parser.add_argument(
        "--stale-timeout-seconds",
        type=int,
        default=60,
        help="滞留 QUEUED 任务补投超时秒数阈值（默认 60）",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """解析命令行参数并启动 PG 独立控制面进程。"""
    parser = build_arg_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    return asyncio.run(
        _run_dispatcher_process(
            once=bool(args.once),
            outbox_interval=max(0.1, float(args.outbox_interval)),
            reconcile_interval=max(0.1, float(args.reconcile_interval)),
            periodic_interval=max(0.2, float(args.periodic_interval)),
            batch_size=max(1, int(args.batch_size)),
            lease_seconds=max(1, int(args.lease_seconds)),
            stale_timeout_seconds=max(1, int(args.stale_timeout_seconds)),
        ),
    )


if __name__ == "__main__":
    raise SystemExit(main())

__all__ = [
    "DEFAULT_LISTEN_HEALTH_PING_SECONDS",
    "DEFAULT_ORPHAN_GC_MAX_DEFER_SECONDS",
    "DEFAULT_OUTBOX_DELIVERY_CONCURRENCY",
    "DEFAULT_PERIODIC_TICK_SECONDS",
    "DEFAULT_SHUTDOWN_GRACE_SECONDS",
    "INGEST_OUTBOX_NOTIFY_CHANNEL",
    "REDIS_PERIODIC_BACKFILL_KEY",
    "REDIS_PERIODIC_ORPHAN_DUE_KEY",
    "REDIS_PERIODIC_ORPHAN_KEY",
    "build_arg_parser",
    "dispatch_ingest_message",
    "dispatch_ingest_outbox_async",
    "dispatch_outbox_batch_async",
    "dispatch_pending_side_tasks_async",
    "ingest_dispatch_loop",
    "listen_ingest_outbox_notifications",
    "main",
    "outbox_delivery_loop",
    "periodic_scheduler_loop",
    "reconcile_loop",
    "reconcile_stale_documents_async",
    "run_dispatcher_cycle",
    "run_periodic_scheduler_tick",
    "send_celery_task",
]
