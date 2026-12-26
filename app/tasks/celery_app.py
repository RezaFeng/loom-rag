# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:39:00
# @Author  : yangyuexiong
# @File    : celery_app.py
"""Celery 异步任务应用实例、优先级队列声明与 Worker 子进程连接生命周期钩子。"""

import asyncio
import os
import threading
from collections.abc import Coroutine
from typing import Any

from celery import Celery
from celery.signals import worker_process_init, worker_process_shutdown
from kombu import Queue
from loguru import logger

from app.core.config import get_config

QUEUE_P1_FASTTRACK = "p1_fasttrack"
QUEUE_P2_BULK = "p2_bulk"
BEAT_TASK_RECONCILE_STALE_DOCUMENTS = "loom_rag.reconcile_stale_documents"
BEAT_TASK_DISPATCH_OUTBOX_BATCH = "loom_rag.dispatch_outbox_batch"
BEAT_TASK_RECONCILE_ORPHAN_OBJECTS = "loom_rag.reconcile_orphan_objects"

_WORKER_LOOP_LOCK = threading.Lock()
_WORKER_LOOP: asyncio.AbstractEventLoop | None = None
_WORKER_LOOP_PID: int | None = None


def get_worker_loop() -> asyncio.AbstractEventLoop:
    """按当前 Worker 进程 PID 懒创建并复用持久化 asyncio 事件循环。"""
    global _WORKER_LOOP, _WORKER_LOOP_PID
    current_pid = os.getpid()
    with _WORKER_LOOP_LOCK:
        if _WORKER_LOOP is None or _WORKER_LOOP.is_closed() or _WORKER_LOOP_PID != current_pid:
            _WORKER_LOOP = asyncio.new_event_loop()
            _WORKER_LOOP_PID = current_pid
            asyncio.set_event_loop(_WORKER_LOOP)
        return _WORKER_LOOP


def run_in_worker_loop[T](coro: Coroutine[Any, Any, T]) -> T:
    """在当前 Worker 进程的持久化事件循环中执行协程，避免跨任务关闭连接池绑定的循环。"""
    loop = get_worker_loop()
    return loop.run_until_complete(coro)


def close_worker_loop() -> None:
    """关闭并重置当前 Worker 进程持有的持久化事件循环。"""
    global _WORKER_LOOP, _WORKER_LOOP_PID
    current_pid = os.getpid()
    with _WORKER_LOOP_LOCK:
        loop = _WORKER_LOOP
        loop_pid = _WORKER_LOOP_PID
        _WORKER_LOOP = None
        _WORKER_LOOP_PID = None

    if loop is None or loop.is_closed():
        return
    # 仅关闭归属于当前 PID 的事件循环，避免子进程误关闭父进程底层套接字。
    if loop_pid is not None and loop_pid != current_pid:
        return
    try:
        loop.run_until_complete(loop.shutdown_asyncgens())
    except Exception:  # noqa: BLE001
        logger.exception(f"Celery Worker 子进程关闭异步生成器失败: pid={current_pid}")
    finally:
        loop.close()
        asyncio.set_event_loop(None)


def build_task_queues(default_queue: str) -> tuple[Queue, ...]:
    """构建去重后的 Celery 优先级队列声明元组。"""
    queue_names: list[str] = []
    for name in (
        QUEUE_P1_FASTTRACK,
        QUEUE_P2_BULK,
        default_queue,
    ):
        normalized = name.strip()
        if normalized and normalized not in queue_names:
            queue_names.append(normalized)
    return tuple(Queue(name) for name in queue_names)


def create_celery_app() -> Celery:
    """按应用配置创建并返回支持三级 QoS 队列、Beat 巡检调度与 JSON ID-only 序列化的 Celery 实例。"""
    settings = get_config()
    default_queue = getattr(settings, "CELERY_TASK_QUEUE", "loom_rag_task_queue")
    instance = Celery(
        getattr(settings, "APP_NAME", "loom-rag"),
        broker=settings.celery_broker_url,
        backend=settings.celery_result_backend,
    )
    instance.conf.update(
        imports=("app.tasks.ingest_tasks",),
        task_default_queue=default_queue,
        task_queues=build_task_queues(default_queue),
        task_serializer="json",
        result_serializer="json",
        accept_content=["json"],
        task_acks_late=True,
        task_reject_on_worker_lost=True,
        worker_prefetch_multiplier=1,
        timezone="Asia/Shanghai",
        enable_utc=False,
        beat_schedule={
            "reconcile-stale-documents-15s": {
                "task": BEAT_TASK_RECONCILE_STALE_DOCUMENTS,
                "schedule": 15.0,
                "options": {
                    "queue": default_queue,
                },
            },
            "dispatch-outbox-batch-5s": {
                "task": BEAT_TASK_DISPATCH_OUTBOX_BATCH,
                "schedule": 5.0,
                "options": {
                    "queue": default_queue,
                },
            },
            "reconcile-orphan-objects-3600s": {
                "task": BEAT_TASK_RECONCILE_ORPHAN_OBJECTS,
                "schedule": 3600.0,
                "options": {
                    "queue": QUEUE_P2_BULK,
                },
            },
        },
    )
    return instance


@worker_process_init.connect
def on_worker_process_init(**kwargs: Any) -> None:
    """Worker 子进程启动时丢弃继承的父进程连接池并重建独立事件循环与 DB/Redis 连接。"""
    del kwargs
    # 延迟导入：避免 Celery 应用初始化阶段与数据库/Redis 模块形成循环依赖。
    from app.db import redis_client, session

    settings = get_config()
    get_worker_loop()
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

    async def _cleanup() -> None:
        """异步释放当前 Worker 子进程的 Redis 与数据库连接池。"""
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
    "BEAT_TASK_DISPATCH_OUTBOX_BATCH",
    "BEAT_TASK_RECONCILE_STALE_DOCUMENTS",
    "QUEUE_P1_FASTTRACK",
    "QUEUE_P2_BULK",
    "build_task_queues",
    "celery_app",
    "close_worker_loop",
    "create_celery_app",
    "get_worker_loop",
    "on_worker_process_init",
    "on_worker_process_shutdown",
    "run_in_worker_loop",
]
