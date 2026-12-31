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
import threading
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
from app.core.telemetry import get_bound_request_id, get_bound_trace_id
from app.core.transitions import Clock, default_clock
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
    complete_recovered_periodic_cycle_in_pg,
    get_ingest_slot_occupancy,
    is_periodic_cadence_due_in_pg,
    record_periodic_defer_since_in_pg,
    release_periodic_cadence_in_pg,
    release_side_task_lease,
    rollback_orphan_gc_periodic_dispatch_in_pg,
    rollback_unsent_side_task_leases_batch,
    try_acquire_side_task_lease,
)
from app.services.publication.transitions import activate_due_pending_effective_documents
from app.services.releases.backfill_lease import (
    reserve_backfill_dispatch_slot,
    rollback_backfill_periodic_dispatch_in_pg,
)
from app.services.releases.queries import has_claimable_backfill_binding
from app.services.runtime_clients import (
    WorkerClientPool,
    close_worker_client_pool,
    get_worker_client_pool,
)
from app.tasks.celery_app import (
    BEAT_TASK_RECONCILE_ORPHAN_OBJECTS,
    QUEUE_MAINTENANCE,
    QUEUE_P2_BULK,
    TASK_EXTRACT_LEXICON_CANDIDATES,
    TASK_INGEST_DOCUMENT,
    celery_app,
    resolve_periodic_scheduler_specs,
)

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
DEFAULT_BROKER_SEND_TIMEOUT_SECONDS = 10.0
_PERIODIC_SEND_LEASE_MAX_SECONDS = 15.0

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


_BROKER_THREAD_LIMIT = 16
_LIVE_BROKER_THREAD_SLOTS = threading.BoundedSemaphore(_BROKER_THREAD_LIMIT)


async def _run_in_bounded_daemon_thread[R](
    timeout_seconds: float,
    func: Callable[..., R],
    /,
    *args: Any,
    **kwargs: Any,
) -> R:
    """在严格按存活线程数封顶的有界守护线程中执行同步 Broker I/O，确保超时后不泄漏并发额度且 SIGTERM 无阻塞退出。"""
    if not _LIVE_BROKER_THREAD_SLOTS.acquire(blocking=False):
        raise TimeoutError(f"Broker 同步守护线程数已达上限 ({_BROKER_THREAD_LIMIT})，拒绝继续创建线程")

    loop = asyncio.get_running_loop()
    fut: asyncio.Future[R] = loop.create_future()

    def _worker() -> None:
        try:
            res = func(*args, **kwargs)
        except BaseException as exc:  # noqa: BLE001
            if not fut.done() and not loop.is_closed():
                with contextlib.suppress(RuntimeError):
                    loop.call_soon_threadsafe(fut.set_exception, exc)
        else:
            if not fut.done() and not loop.is_closed():
                with contextlib.suppress(RuntimeError):
                    loop.call_soon_threadsafe(fut.set_result, res)
        finally:
            _LIVE_BROKER_THREAD_SLOTS.release()

    try:
        thread = threading.Thread(target=_worker, name="loom-broker-daemon", daemon=True)
        thread.start()
    except BaseException:
        _LIVE_BROKER_THREAD_SLOTS.release()
        raise

    return await asyncio.wait_for(fut, timeout=max(0.1, float(timeout_seconds)))


async def send_celery_task(
    task_name: str,
    *,
    kwargs: dict[str, Any] | None = None,
    queue: str,
    headers: dict[str, str] | None = None,
    expires: int | float | None = None,
    timeout_seconds: float = DEFAULT_BROKER_SEND_TIMEOUT_SECONDS,
) -> str:
    """通过 ``celery_app.send_task`` 在有界守护线程中异步投递任务并施加超时，避免阻塞事件循环或停机。"""
    send_kwargs: dict[str, Any] = {
        "kwargs": kwargs or {},
        "queue": queue,
        "headers": headers or {},
        "retry": False,
    }
    if expires is not None:
        send_kwargs["expires"] = expires
    try:
        result = await _run_in_bounded_daemon_thread(
            timeout_seconds,
            celery_app.send_task,
            task_name,
            **send_kwargs,
        )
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
    clock: Clock = default_clock,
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
            clock=clock,
        )
    dispatched = 0
    failed = 0
    for idx, item in enumerate(claimed):
        lease_key = str(item["lease_key"])
        dispatch_token = str(item["dispatch_token"])
        payload = dict(item["payload"])
        if lease_key == "side_lease:orphan_gc":
            task_name = str(payload.get("task") or BEAT_TASK_RECONCILE_ORPHAN_OBJECTS)
            target_queue = str(payload.get("queue") or QUEUE_MAINTENANCE)
            kwargs: dict[str, Any] = {
                "lease_key": lease_key,
                "dispatch_token": dispatch_token,
            }
            task_expires = 3600
        else:
            task_name = str(payload.get("task") or TASK_EXTRACT_LEXICON_CANDIDATES)
            target_queue = QUEUE_P2_BULK
            kwargs = {
                "tenant_id": payload.get("tenant_id"),
                "kb_id": payload.get("kb_id"),
                "doc_uid": payload.get("doc_uid"),
                "build_uid": payload.get("build_uid"),
                "lease_token": dispatch_token,
            }
            task_expires = 300
        try:
            await send_task_fn(
                task_name,
                kwargs=kwargs,
                queue=target_queue,
                expires=task_expires,
            )
            dispatched += 1
            if lease_key == "side_lease:orphan_gc":
                cadence_key = str(payload.get("cadence_key") or "").strip()
                cycle_id = str(payload.get("cycle_id") or "").strip()
                raw_interval = payload.get("interval_seconds")
                if cadence_key and cycle_id and isinstance(raw_interval, (int, float)) and float(raw_interval) > 0:
                    with contextlib.suppress(Exception):
                        async with db_session.AsyncSessionLocal() as seal_db:
                            await complete_recovered_periodic_cycle_in_pg(
                                seal_db,
                                cadence_key=cadence_key,
                                cycle_id=cycle_id,
                                interval_seconds=float(raw_interval),
                                clock=clock,
                            )
        except asyncio.CancelledError:
            failed += 1
            rollback_pairs = [(str(rb["lease_key"]), str(rb["dispatch_token"])) for rb in claimed[idx:]]
            with contextlib.suppress(BaseException):
                async with db_session.AsyncSessionLocal() as release_db:
                    await rollback_unsent_side_task_leases_batch(release_db, items=rollback_pairs, clock=clock)
            raise
        except Exception as exc:  # noqa: BLE001
            failed += 1
            with contextlib.suppress(BaseException):
                async with db_session.AsyncSessionLocal() as release_db:
                    await release_side_task_lease(
                        release_db,
                        lease_key=lease_key,
                        dispatch_token=dispatch_token,
                        completed=False,
                        requeue=lease_key != "side_lease:orphan_gc",
                        clock=clock,
                    )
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
        idle_priorities = await _run_in_bounded_daemon_thread(
            DEFAULT_BROKER_SEND_TIMEOUT_SECONDS,
            _idle_ingest_priorities,
        )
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


async def run_periodic_scheduler_tick(
    *,
    settings: BaseConfig | None = None,
    qos_governor: QoSGovernor | None = None,
    send_task_fn: Callable[..., Awaitable[str]] = send_celery_task,
    max_orphan_defer_seconds: float = DEFAULT_ORPHAN_GC_MAX_DEFER_SECONDS,
    now_epoch: float | None = None,
) -> dict[str, Any]:
    """执行单次周期调度检查（替代 Celery Beat）：PostgreSQL `(1802, 2)` 单权威节拍防重 + Guard-Channel 共享槽。"""
    cfg = settings or get_config()
    explicit_epoch = None if now_epoch is None else float(now_epoch)
    tick_clock = (lambda: datetime.fromtimestamp(explicit_epoch, tz=UTC)) if explicit_epoch is not None else default_clock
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
        has_backfill_work = await has_claimable_backfill_binding(db, now_epoch=explicit_epoch)

    active_total = active_p1 + active_p2
    free_total = max(0, total_slots - active_total)
    free_p2 = max(0, max_p2_slots - active_p2)

    # 1. reconcile-orphan-objects-3600s 优先评估（每小时一次维护，避免 10s 回填抢走刚释放的唯一槽位）：
    # PG 单权威节拍；常规使用空闲共享 P2 槽，退让超限时可借空闲 P1 槽但严格遵守 N1+N2 <= C。
    orphan_result: dict[str, Any] = {"status": "cooldown"}
    async with db_session.AsyncSessionLocal() as db:
        orphan_due = await is_periodic_cadence_due_in_pg(
            db,
            cadence_key="reconcile-orphan-objects-3600s",
            now_epoch=explicit_epoch,
        )

    if orphan_due:
        force_after_defer = False
        pool_has_shared_slot = free_total > 0 and free_p2 > 0
        if not pool_has_shared_slot:
            async with db_session.AsyncSessionLocal() as db:
                due_since_epoch = await record_periodic_defer_since_in_pg(
                    db,
                    cadence_key="reconcile-orphan-objects-3600s",
                    now_epoch=explicit_epoch,
                )
            current_epoch = time.time() if explicit_epoch is None else explicit_epoch
            waited = max(0.0, current_epoch - due_since_epoch)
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
            async with db_session.AsyncSessionLocal() as db:
                gc_cadence_token = await claim_periodic_cadence_in_pg(
                    db,
                    cadence_key="reconcile-orphan-objects-3600s",
                    send_lease_seconds=send_lease_s,
                    now_epoch=explicit_epoch,
                )
            if gc_cadence_token is None:
                orphan_result = {"status": "cooldown"}
            else:
                async with db_session.AsyncSessionLocal() as db:
                    gc_slot_token, active_p1, active_p2 = await try_acquire_side_task_lease(
                        db,
                        lease_key="side_lease:orphan_gc",
                        task_name=gc_spec["task"],
                        payload={
                            "queue": gc_spec["queue"],
                            "cadence_key": "reconcile-orphan-objects-3600s",
                            "cycle_id": gc_cadence_token,
                            "interval_seconds": orphan_interval,
                        },
                        total_slots=total_slots,
                        reserved_p1_slots=effective_reserved_p1,
                        lease_seconds=300,
                        allow_p1_slot_when_deferred=force_after_defer,
                        enqueue_if_busy=force_after_defer,
                        clock=tick_clock,
                    )
                active_total = active_p1 + active_p2
                free_total = max(0, total_slots - active_total)
                free_p2 = max(0, max_p2_slots - active_p2)
                if gc_slot_token is None:
                    with contextlib.suppress(BaseException):
                        async with db_session.AsyncSessionLocal() as rel_db:
                            await release_periodic_cadence_in_pg(
                                rel_db,
                                cadence_key="reconcile-orphan-objects-3600s",
                                token=gc_cadence_token,
                                now_epoch=explicit_epoch,
                            )
                    orphan_result = {
                        "status": "deferred_pool_busy",
                        "active_total": active_total,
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
                                await rollback_orphan_gc_periodic_dispatch_in_pg(
                                    rel_db,
                                    slot_token=gc_slot_token,
                                    cadence_token=gc_cadence_token,
                                    is_cancel=isinstance(exc, asyncio.CancelledError),
                                    clock=tick_clock,
                                )
                        if isinstance(exc, asyncio.CancelledError):
                            raise
                        logger.warning(f"周期孤儿清理任务投递失败（已单事务原子撤销 PG 防重与槽位租约）: err={exc}")
                        orphan_result = {"status": "dispatch_failed", "error": str(exc) or type(exc).__name__}
                    else:
                        async with db_session.AsyncSessionLocal() as db:
                            committed = await commit_periodic_cadence_in_pg(
                                db,
                                cadence_key="reconcile-orphan-objects-3600s",
                                token=gc_cadence_token,
                                interval_seconds=orphan_interval,
                                now_epoch=explicit_epoch,
                            )
                        if not committed:
                            logger.warning("孤儿清理发送短租约已过期导致冷却提交被围栏拒绝，将由任务完成或恢复路径封闭周期")
                            orphan_result = {
                                "status": "cadence_commit_expired",
                                "task_id": task_id,
                                "queue": gc_spec["queue"],
                            }
                        else:
                            orphan_result = {
                                "status": "dispatched_after_defer" if force_after_defer else "dispatched",
                                "task_id": task_id,
                                "queue": gc_spec["queue"],
                            }

    # 2. generation-backfill-10s：在 PG 单权威节拍与全局单锁下原子预留 1 条回填绑定并计入 active_p2，绝不侵占 P1 保留槽。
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
            async with db_session.AsyncSessionLocal() as db:
                cadence_token = await claim_periodic_cadence_in_pg(
                    db,
                    cadence_key="generation-backfill-10s",
                    send_lease_seconds=send_lease_s,
                    now_epoch=explicit_epoch,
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
                        now_epoch=explicit_epoch,
                        clock=tick_clock,
                    )
                if reserved is None:
                    with contextlib.suppress(BaseException):
                        async with db_session.AsyncSessionLocal() as rel_db:
                            await release_periodic_cadence_in_pg(
                                rel_db,
                                cadence_key="generation-backfill-10s",
                                token=cadence_token,
                                now_epoch=explicit_epoch,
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
                            kwargs={"binding_id": binding_id, "dispatch_token": binding_token},
                            queue=bf_spec["queue"],
                            expires=max(1, int(backfill_interval)),
                        )
                    except BaseException as exc:
                        with contextlib.suppress(BaseException):
                            async with db_session.AsyncSessionLocal() as rel_db:
                                await rollback_backfill_periodic_dispatch_in_pg(
                                    rel_db,
                                    binding_id=binding_id,
                                    binding_token=binding_token,
                                    cadence_token=cadence_token,
                                    now_epoch=explicit_epoch,
                                    clock=tick_clock,
                                )
                        if isinstance(exc, asyncio.CancelledError):
                            raise
                        logger.warning(f"周期回填任务投递失败（已单事务原子撤销 PG 防重与槽位租约）: err={exc}")
                        backfill_result = {"status": "dispatch_failed", "error": str(exc) or type(exc).__name__}
                    else:
                        async with db_session.AsyncSessionLocal() as db:
                            bf_committed = await commit_periodic_cadence_in_pg(
                                db,
                                cadence_key="generation-backfill-10s",
                                token=cadence_token,
                                interval_seconds=backfill_interval,
                                now_epoch=explicit_epoch,
                            )
                        if not bf_committed:
                            logger.warning("周期回填发送短租约已过期导致冷却提交被围栏拒绝")
                            backfill_result = {"status": "cadence_commit_expired", "task_id": task_id, "queue": bf_spec["queue"]}
                        else:
                            backfill_result = {"status": "dispatched", "task_id": task_id, "queue": bf_spec["queue"]}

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
            conn = await asyncpg.connect(dsn, timeout=5.0)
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
                    await asyncio.wait_for(conn.close(), timeout=2.0)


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
    """独立周期调度循环（替代 Celery Beat）：按槽位预算与 PG 单权威防重触发回填与孤儿清理。"""
    while not stop_event.is_set():
        try:
            await tick_fn()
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

    shutdown_deadline: float | None = None

    def _arm_shutdown_deadline() -> float:
        nonlocal shutdown_deadline
        if shutdown_deadline is None:
            shutdown_deadline = time.monotonic() + max(0.5, float(shutdown_grace_seconds))
        return shutdown_deadline

    def _remaining_budget(floor: float = 0.05) -> float:
        deadline = shutdown_deadline if shutdown_deadline is not None else (time.monotonic() + min(3.0, max(0.5, float(shutdown_grace_seconds))))
        return max(floor, deadline - time.monotonic())

    try:
        if once:
            cycle_task = asyncio.create_task(
                run_dispatcher_cycle(
                    run_ingest_dispatch=True,
                    run_outbox=True,
                    run_reconcile=True,
                    run_periodic=True,
                    batch_size=batch_size,
                    lease_seconds=lease_seconds,
                    stale_timeout_seconds=stale_timeout_seconds,
                    stop_event=stop_event,
                ),
            )
            stop_wait_task = asyncio.create_task(stop_event.wait())
            try:
                done, _ = await asyncio.wait(
                    {cycle_task, stop_wait_task},
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if cycle_task not in done:
                    _arm_shutdown_deadline()
                    _, pending_once = await asyncio.wait(
                        {cycle_task},
                        timeout=max(0.1, _remaining_budget() * 0.5),
                    )
                    if pending_once:
                        cycle_task.cancel()
                        with contextlib.suppress(BaseException):
                            await asyncio.wait_for(cycle_task, timeout=max(0.05, _remaining_budget() * 0.5))
                    return 0
                summary = cycle_task.result()
            finally:
                if not stop_wait_task.done():
                    stop_wait_task.cancel()
                    with contextlib.suppress(BaseException):
                        await stop_wait_task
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
        _arm_shutdown_deadline()
        _, pending = await asyncio.wait(tasks, timeout=max(0.1, _remaining_budget() * 0.5))
        for task in pending:
            task.cancel()
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), timeout=max(0.05, _remaining_budget() * 0.5))

        logger.info(f"PG 控制面常驻进程已优雅退出: pid={os.getpid()}")
        return 0
    finally:
        if shutdown_deadline is None:
            shutdown_deadline = time.monotonic() + min(3.0, max(0.5, float(shutdown_grace_seconds)))
        try:
            await asyncio.wait_for(close_worker_client_pool(), timeout=_remaining_budget())
        except Exception:  # noqa: BLE001
            logger.exception(f"PG 控制面进程关闭池化客户端失败: pid={os.getpid()}")
        if settings.REDIS_ENABLED:
            try:
                await asyncio.wait_for(close_redis_connection_pool(), timeout=_remaining_budget())
            except Exception:  # noqa: BLE001
                logger.exception(f"PG 控制面进程关闭 Redis 连接池失败: pid={os.getpid()}")
        try:
            await asyncio.wait_for(close_db(), timeout=_remaining_budget())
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
    "DEFAULT_BROKER_SEND_TIMEOUT_SECONDS",
    "DEFAULT_LISTEN_HEALTH_PING_SECONDS",
    "DEFAULT_ORPHAN_GC_MAX_DEFER_SECONDS",
    "DEFAULT_OUTBOX_DELIVERY_CONCURRENCY",
    "DEFAULT_PERIODIC_TICK_SECONDS",
    "DEFAULT_SHUTDOWN_GRACE_SECONDS",
    "INGEST_OUTBOX_NOTIFY_CHANNEL",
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
