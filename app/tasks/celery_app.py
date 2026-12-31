# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:39:00
# @Author  : yangyuexiong
# @File    : celery_app.py
"""Celery 异步任务应用实例、优先级队列声明、拓扑校验与 Worker 子进程连接生命周期钩子。"""

import asyncio
import os
import threading
from collections.abc import Coroutine, Mapping, Sequence
from contextlib import AsyncExitStack
from typing import Any

from celery import Celery
from celery.signals import worker_process_init, worker_process_shutdown
from kombu import Queue
from loguru import logger

from app.core.config import get_config
from app.core.enums import QoSPriority

QUEUE_P1_FASTTRACK = QoSPriority.P1_FASTTRACK.value
QUEUE_P2_BULK = QoSPriority.P2_BULK.value
QUEUE_MAINTENANCE = "maintenance"
EXPECTED_TASK_QUEUES: tuple[str, ...] = (
    QUEUE_P1_FASTTRACK,
    QUEUE_P2_BULK,
    QUEUE_MAINTENANCE,
)

TASK_INGEST_DOCUMENT = "loom_rag.ingest.run_document"
TASK_QUEUE_PROBE = "loom_rag.runtime.queue_probe"
TASK_BACKFILL = "loom_rag.releases.backfill"
TASK_EXTRACT_LEXICON_CANDIDATES = "loom_rag.lexicon.extract_document_candidates"
BEAT_TASK_RECONCILE_ORPHAN_OBJECTS = "loom_rag.reconcile_orphan_objects"

EXPECTED_REGISTERED_TASKS: frozenset[str] = frozenset(
    {
        TASK_INGEST_DOCUMENT,
        TASK_BACKFILL,
        TASK_EXTRACT_LEXICON_CANDIDATES,
        TASK_QUEUE_PROBE,
        BEAT_TASK_RECONCILE_ORPHAN_OBJECTS,
    },
)

EXPECTED_TASK_ROUTES: dict[str, str] = {
    TASK_INGEST_DOCUMENT: QUEUE_P1_FASTTRACK,
    TASK_BACKFILL: QUEUE_P2_BULK,
    TASK_EXTRACT_LEXICON_CANDIDATES: QUEUE_P2_BULK,
    TASK_QUEUE_PROBE: QUEUE_MAINTENANCE,
    BEAT_TASK_RECONCILE_ORPHAN_OBJECTS: QUEUE_MAINTENANCE,
}

EXPECTED_QUEUE_REQUIRED_TASKS: dict[str, frozenset[str]] = {
    QUEUE_P1_FASTTRACK: frozenset(
        {
            TASK_INGEST_DOCUMENT,
            TASK_QUEUE_PROBE,
        },
    ),
    QUEUE_P2_BULK: frozenset(
        {
            TASK_BACKFILL,
            TASK_EXTRACT_LEXICON_CANDIDATES,
            TASK_INGEST_DOCUMENT,
            TASK_QUEUE_PROBE,
        },
    ),
    QUEUE_MAINTENANCE: frozenset(
        {
            BEAT_TASK_RECONCILE_ORPHAN_OBJECTS,
            TASK_QUEUE_PROBE,
        },
    ),
}

# PR33: 退役独立 Celery Beat 容器，由 pg-dispatcher 统一承担周期任务投递与多副本防重（校验器与调度器共用此唯一事实源）。
PERIODIC_SCHEDULER_SPECS: dict[str, dict[str, Any]] = {
    "generation-backfill-10s": {
        "task": TASK_BACKFILL,
        "queue": QUEUE_P2_BULK,
        "interval_seconds": 10.0,
        "interval_config_field": "KB_SCHEDULER_BACKFILL_INTERVAL_SECONDS",
        "min_interval_seconds": 1.0,
    },
    "reconcile-orphan-objects-3600s": {
        "task": BEAT_TASK_RECONCILE_ORPHAN_OBJECTS,
        "queue": QUEUE_MAINTENANCE,
        "interval_seconds": 3600.0,
        "interval_config_field": "KB_SCHEDULER_ORPHAN_GC_INTERVAL_SECONDS",
        "min_interval_seconds": 60.0,
    },
}


def resolve_periodic_scheduler_specs(settings: Any | None = None) -> dict[str, dict[str, Any]]:
    """从唯一事实源 PERIODIC_SCHEDULER_SPECS 解析当前生效的周期任务、目标队列与间隔秒数。"""
    cfg = settings if settings is not None else get_config()
    resolved: dict[str, dict[str, Any]] = {}
    for name, spec in PERIODIC_SCHEDULER_SPECS.items():
        default_interval = float(spec.get("interval_seconds") or 10.0)
        min_interval = float(spec.get("min_interval_seconds") or 1.0)
        cfg_field = str(spec.get("interval_config_field") or "").strip()
        raw_interval = getattr(cfg, cfg_field, default_interval) if cfg_field else default_interval
        resolved[name] = {
            "task": str(spec.get("task") or "").strip(),
            "queue": str(spec.get("queue") or "").strip(),
            "interval_seconds": max(min_interval, float(raw_interval)),
        }
    return resolved


_WORKER_LOOP_LOCK = threading.Lock()
_WORKER_LOOP: asyncio.AbstractEventLoop | None = None
_WORKER_LOOP_PID: int | None = None
_WORKER_RESOURCES: AsyncExitStack | None = None


def get_worker_loop() -> asyncio.AbstractEventLoop:
    """按当前 Worker 进程 PID 懒创建并复用持久化 asyncio 事件循环。"""
    global _WORKER_LOOP, _WORKER_LOOP_PID, _WORKER_RESOURCES
    current_pid = os.getpid()
    with _WORKER_LOOP_LOCK:
        if _WORKER_LOOP is None or _WORKER_LOOP.is_closed() or _WORKER_LOOP_PID != current_pid:
            _WORKER_LOOP = asyncio.new_event_loop()
            _WORKER_RESOURCES = AsyncExitStack()
            _WORKER_LOOP_PID = current_pid
            asyncio.set_event_loop(_WORKER_LOOP)
        return _WORKER_LOOP


def run_in_worker_loop[T](coro: Coroutine[Any, Any, T]) -> T:
    """在当前 Worker 进程的持久化事件循环中执行协程，避免跨任务关闭连接池绑定的循环。"""
    loop = get_worker_loop()
    return loop.run_until_complete(coro)


def close_worker_loop() -> None:
    """关闭并重置当前 Worker 进程持有的持久化事件循环。"""
    global _WORKER_LOOP, _WORKER_LOOP_PID, _WORKER_RESOURCES
    current_pid = os.getpid()
    with _WORKER_LOOP_LOCK:
        loop = _WORKER_LOOP
        loop_pid = _WORKER_LOOP_PID
        resources = _WORKER_RESOURCES
        _WORKER_RESOURCES = None
        _WORKER_LOOP = None
        _WORKER_LOOP_PID = None

    if loop is None or loop.is_closed():
        return
    # 仅关闭归属于当前 PID 的事件循环，避免子进程误关闭父进程底层套接字。
    if loop_pid is not None and loop_pid != current_pid:
        return
    try:
        if resources is not None:
            loop.run_until_complete(resources.aclose())
        loop.run_until_complete(loop.shutdown_asyncgens())
    except Exception:  # noqa: BLE001
        logger.exception(f"Celery Worker 子进程关闭异步生成器失败: pid={current_pid}")
    finally:
        loop.close()
        asyncio.set_event_loop(None)


def build_task_queues(default_queue: str = QUEUE_MAINTENANCE) -> tuple[Queue, ...]:
    """构建去重后的 Celery 三级优先级队列声明元组（始终包含 p1/p2/maintenance）。"""
    queue_names: list[str] = []
    for name in (
        *EXPECTED_TASK_QUEUES,
        default_queue,
    ):
        normalized = name.strip()
        if normalized and normalized not in queue_names:
            queue_names.append(normalized)
    return tuple(Queue(name) for name in queue_names)


def create_celery_app() -> Celery:
    """按应用配置创建并返回支持三级显式队列、显式任务路由与 JSON ID-only 序列化的 Celery 实例（周期调度由 pg-dispatcher 承载）。"""
    settings = get_config()
    raw_default_queue = str(getattr(settings, "CELERY_TASK_QUEUE", QUEUE_MAINTENANCE) or "").strip()
    default_queue = raw_default_queue or QUEUE_MAINTENANCE
    instance = Celery(
        getattr(settings, "APP_NAME", "loom-rag"),
        broker=settings.celery_broker_url,
        backend=settings.celery_result_backend,
    )
    instance.conf.update(
        imports=("app.tasks.ingest_tasks",),
        task_default_queue=default_queue,
        task_queues=build_task_queues(default_queue),
        task_routes={
            task_name: {
                "queue": queue_name,
            }
            for task_name, queue_name in EXPECTED_TASK_ROUTES.items()
        },
        broker_connection_retry_on_startup=True,
        broker_connection_timeout=3.0,
        broker_transport_options={
            "socket_connect_timeout": 3.0,
            "socket_timeout": 5.0,
            "retry_on_timeout": False,
        },
        task_serializer="json",
        result_serializer="json",
        accept_content=["json"],
        task_acks_late=True,
        task_reject_on_worker_lost=True,
        worker_prefetch_multiplier=1,
        timezone="Asia/Shanghai",
        enable_utc=False,
        # PR33: 退役 Celery Beat；周期调度统一归口至 pg-dispatcher（见 PERIODIC_SCHEDULER_SPECS）。
        beat_schedule={},
    )
    return instance


def _normalize_task_routes(raw_routes: Any) -> dict[str, Mapping[str, Any]]:
    """将 Celery task_routes 配置标准化为任务名到路由字典的映射。"""
    merged: dict[str, Mapping[str, Any]] = {}
    if isinstance(raw_routes, Mapping):
        for key, value in raw_routes.items():
            if isinstance(value, Mapping):
                merged[str(key)] = value
        return merged
    if isinstance(raw_routes, (list, tuple)):
        for item in raw_routes:
            if isinstance(item, Mapping):
                for key, value in item.items():
                    if isinstance(value, Mapping):
                        merged[str(key)] = value
    return merged


def validate_celery_topology(
    app_instance: Celery | None = None,
    *,
    active_queues_by_worker: Mapping[str, Sequence[str]] | None = None,
    registered_tasks_by_worker: Mapping[str, Sequence[str]] | None = None,
) -> list[str]:
    """校验 Celery 任务注册、显式路由、空 beat_schedule 与 PERIODIC_SCHEDULER_SPECS 及在线 Worker 覆盖一致性。

    Args:
        app_instance: 待校验的 Celery 实例；缺省使用模块全局 ``celery_app``。
        active_queues_by_worker: 可选的在线 Worker 到其消费队列名列表的映射；传入时额外校验所有声明队列均有活跃消费者。
        registered_tasks_by_worker: 可选的在线 Worker 到其远端已注册任务名列表的映射；
            与 ``active_queues_by_worker`` 同时传入时校验每个 Worker 均注册了其所消费队列所需的全部任务。

    Returns:
        拓扑错配或缺失项错误说明列表；为空列表表示全部拓扑约束通过。
    """
    target_app = app_instance or celery_app
    errors: list[str] = []

    declared_queues: set[str] = set()
    for queue_item in target_app.conf.task_queues or ():
        queue_name = queue_item.name if hasattr(queue_item, "name") else str(queue_item)
        normalized = str(queue_name).strip()
        if normalized:
            declared_queues.add(normalized)

    errors.extend(f"Celery 拓扑缺少必需队列声明: {expected_queue}" for expected_queue in EXPECTED_TASK_QUEUES if expected_queue not in declared_queues)

    registered_tasks = set(target_app.tasks.keys())
    errors.extend(f"Celery 未注册预期任务: {task_name}" for task_name in sorted(EXPECTED_REGISTERED_TASKS) if task_name not in registered_tasks)

    routes = _normalize_task_routes(target_app.conf.task_routes)
    for task_name, expected_queue in sorted(EXPECTED_TASK_ROUTES.items()):
        route_cfg = routes.get(task_name)
        actual_queue = str(route_cfg.get("queue") or "").strip() if route_cfg is not None else ""
        if not actual_queue:
            errors.append(f"Celery task_routes 缺少显式路由: {task_name} (预期队列={expected_queue})")
            continue
        if actual_queue != expected_queue:
            errors.append(f"Celery task_routes 队列错配: {task_name} 实际={actual_queue}, 预期={expected_queue}")
        if actual_queue not in declared_queues:
            errors.append(f"Celery task_routes 目标队列未在 task_queues 中声明: {task_name} -> {actual_queue}")

    beat_schedule = target_app.conf.beat_schedule or {}
    if beat_schedule:
        errors.append(
            f"PR33 已退役 Celery Beat，beat_schedule 必须为空，实际包含: {', '.join(sorted(str(k) for k in beat_schedule))}",
        )

    default_queue = str(target_app.conf.task_default_queue or "").strip()
    for schedule_name, entry in sorted(resolve_periodic_scheduler_specs().items()):
        task_name = str(entry.get("task") or "").strip()
        if not task_name or task_name not in registered_tasks:
            errors.append(f"周期调度 {schedule_name} 指向未注册任务: {task_name or '<empty>'}")
        sched_queue = str(entry.get("queue") or "").strip() or default_queue
        if sched_queue not in declared_queues:
            errors.append(f"周期调度 {schedule_name} 目标队列未声明: {sched_queue or '<empty>'}")

    if active_queues_by_worker is not None:
        consumed_queues: set[str] = set()
        for worker_queues in active_queues_by_worker.values():
            for queue_name in worker_queues:
                normalized = str(queue_name).strip()
                if normalized:
                    consumed_queues.add(normalized)
        errors.extend(f"队列 {expected_queue} 缺少在线 Worker 消费者" for expected_queue in EXPECTED_TASK_QUEUES if expected_queue not in consumed_queues)

        if registered_tasks_by_worker is not None:
            for worker_name, worker_queues in sorted(active_queues_by_worker.items()):
                raw_tasks = registered_tasks_by_worker.get(worker_name)
                worker_tasks = {str(task_name).strip() for task_name in (raw_tasks or ()) if str(task_name).strip()}
                if not worker_tasks:
                    errors.append(f"在线 Worker {worker_name} 缺少已注册任务清单")
                    continue
                normalized_queues = sorted({str(queue_name).strip() for queue_name in worker_queues if str(queue_name).strip()})
                for queue_name in normalized_queues:
                    required_tasks = EXPECTED_QUEUE_REQUIRED_TASKS.get(queue_name)
                    if not required_tasks:
                        continue
                    missing_tasks = sorted(required_tasks - worker_tasks)
                    if missing_tasks:
                        errors.append(
                            f"在线 Worker {worker_name} 消费队列 {queue_name} 但缺少必需注册任务: {', '.join(missing_tasks)}",
                        )

    return errors


@worker_process_init.connect
def on_worker_process_init(**kwargs: Any) -> None:
    """Worker 子进程启动时丢弃继承的父进程连接池并重建独立事件循环与 DB/Redis 连接。"""
    del kwargs
    # 延迟导入：避免 Celery 应用初始化阶段加载重型向量与解析栈，同时防止与数据库/Redis 循环依赖。
    from app.db import redis_client, session

    # 延迟导入：仅在 Worker 子进程初始化时加载 Qdrant 会话上下文。
    from app.integrations.qdrant import qdrant_session

    # 延迟导入：仅在 Worker 子进程初始化时重置进程池化客户端。
    from app.services.runtime_clients import reset_worker_client_pool_after_fork

    settings = get_config()
    get_worker_loop()
    reset_worker_client_pool_after_fork()
    if settings.QDRANT_URL and _WORKER_RESOURCES is not None:
        run_in_worker_loop(_WORKER_RESOURCES.enter_async_context(qdrant_session(settings)))
    session.engine.sync_engine.dispose(close=False)
    session.configure_engine(session.build_async_engine())

    # 直接清空继承自父进程的 Redis 客户端引用，避免子进程关闭父进程套接字。
    redis_client.redis_pool = None
    if getattr(settings, "REDIS_ENABLED", False):
        run_in_worker_loop(redis_client.create_redis_connection_pool(force=True))

    logger.info(f"Celery Worker 子进程已初始化独立连接池: pid={os.getpid()}")


@worker_process_shutdown.connect
def on_worker_process_shutdown(**kwargs: Any) -> None:
    """Worker 子进程退出时释放当前进程持有的 DB/Redis 连接池并关闭持久化事件循环。"""
    del kwargs
    # 延迟导入：按需加载数据库与 Redis 客户端以执行子进程收尾清理。
    from app.db import redis_client, session
    from app.services.runtime_clients import close_worker_client_pool

    async def _cleanup() -> None:
        """异步释放当前 Worker 子进程的池化客户端、Redis 与数据库连接池。"""
        try:
            await close_worker_client_pool()
        except Exception:  # noqa: BLE001
            logger.exception(f"Celery Worker 子进程关闭池化客户端失败: pid={os.getpid()}")
        try:
            await redis_client.close_redis_connection_pool()
        except Exception:  # noqa: BLE001
            logger.exception(f"Celery Worker 子进程关闭 Redis 连接池失败: pid={os.getpid()}")
        try:
            await session.close_db()
        except Exception:  # noqa: BLE001
            logger.exception(f"Celery Worker 子进程关闭数据库连接池失败: pid={os.getpid()}")

    try:
        run_in_worker_loop(_cleanup())
    finally:
        close_worker_loop()
    logger.info(f"Celery Worker 子进程已释放独立连接池: pid={os.getpid()}")


celery_app = create_celery_app()

__all__ = [
    "BEAT_TASK_RECONCILE_ORPHAN_OBJECTS",
    "EXPECTED_QUEUE_REQUIRED_TASKS",
    "EXPECTED_REGISTERED_TASKS",
    "EXPECTED_TASK_QUEUES",
    "EXPECTED_TASK_ROUTES",
    "PERIODIC_SCHEDULER_SPECS",
    "QUEUE_MAINTENANCE",
    "QUEUE_P1_FASTTRACK",
    "QUEUE_P2_BULK",
    "TASK_BACKFILL",
    "TASK_EXTRACT_LEXICON_CANDIDATES",
    "TASK_INGEST_DOCUMENT",
    "TASK_QUEUE_PROBE",
    "build_task_queues",
    "celery_app",
    "close_worker_loop",
    "create_celery_app",
    "get_worker_loop",
    "on_worker_process_init",
    "on_worker_process_shutdown",
    "resolve_periodic_scheduler_specs",
    "run_in_worker_loop",
    "validate_celery_topology",
]
