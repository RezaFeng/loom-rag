# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:39:00
# @Author  : yangyuexiong
# @File    : celery_app.py
"""Celery 异步任务应用实例、优先级队列声明与 Worker 子进程连接生命周期钩子。"""

import asyncio
import os
from typing import Any

from celery import Celery
from celery.signals import worker_process_init, worker_process_shutdown
from kombu import Queue
from loguru import logger

from app.core.config import get_config

QUEUE_P1_FASTTRACK = "p1_fasttrack"
QUEUE_P2_BULK = "p2_bulk"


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
    """按应用配置创建并返回支持三级 QoS 队列与 JSON ID-only 序列化的 Celery 实例。"""
    settings = get_config()
    default_queue = getattr(settings, "CELERY_TASK_QUEUE", "loom_rag_task_queue")
    instance = Celery(
        getattr(settings, "APP_NAME", "loom-rag"),
        broker=settings.celery_broker_url,
        backend=settings.celery_result_backend,
    )
    instance.conf.update(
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
    )
    return instance


def _run_lifecycle_coro(coro: Any) -> None:
    """在 Celery 同步进程钩子中安全执行异步清理或初始化协程。"""
    asyncio.run(coro)


@worker_process_init.connect
def on_worker_process_init(**kwargs: Any) -> None:
    """Worker 子进程启动时丢弃继承的父进程连接池并重建独立 DB/Redis 连接。"""
    del kwargs
    # 延迟导入：避免 Celery 应用初始化阶段与数据库/Redis 模块形成循环依赖。
    from app.db import redis_client, session

    settings = get_config()
    session.engine.sync_engine.dispose(close=False)
    session.configure_engine(session.build_async_engine())

    # 直接清空继承自父进程的 Redis 客户端引用，避免子进程关闭父进程套接字。
    redis_client.redis_pool = None
    if getattr(settings, "REDIS_ENABLED", False):
        _run_lifecycle_coro(redis_client.create_redis_connection_pool(force=True))

    logger.info(f"Celery Worker 子进程已初始化独立连接池: pid={os.getpid()}")


@worker_process_shutdown.connect
def on_worker_process_shutdown(**kwargs: Any) -> None:
    """Worker 子进程退出时释放当前进程持有的 DB 与 Redis 连接池。"""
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

    _run_lifecycle_coro(_cleanup())
    logger.info(f"Celery Worker 子进程已释放独立连接池: pid={os.getpid()}")


celery_app = create_celery_app()
