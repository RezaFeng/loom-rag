# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:40:00
# @Author  : yangyuexiong
# @File    : executor.py
"""有界同步线程池生命周期管理，用于卸载同步 SDK 阻塞调用。"""

import asyncio
import threading
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from functools import partial

from app.core.config import get_config

_executor_lock = threading.Lock()
_sync_executor: ThreadPoolExecutor | None = None


def init_sync_executor(max_workers: int) -> ThreadPoolExecutor:
    """初始化并返回全局有界同步线程池。

    Args:
        max_workers: 线程池最大工作线程数，必须大于等于 1。

    Returns:
        已初始化的有界 ThreadPoolExecutor 实例。

    Raises:
        ValueError: 当 max_workers 小于 1 时抛出。
    """
    global _sync_executor
    if max_workers < 1:
        raise ValueError(f"同步线程池 max_workers 必须大于等于 1，当前值: {max_workers}")

    with _executor_lock:
        if _sync_executor is None:
            _sync_executor = ThreadPoolExecutor(
                max_workers=max_workers,
                thread_name_prefix="loom-sync",
            )
        return _sync_executor


def get_sync_executor() -> ThreadPoolExecutor | None:
    """返回当前已初始化的同步线程池实例，未初始化时返回 None。"""
    with _executor_lock:
        return _sync_executor


def shutdown_sync_executor(wait: bool = True) -> None:
    """关闭并清理全局同步线程池。

    Args:
        wait: 是否等待正在执行的同步任务完成后再返回。
    """
    global _sync_executor
    with _executor_lock:
        executor = _sync_executor
        _sync_executor = None

    if executor is not None:
        executor.shutdown(wait=wait, cancel_futures=False)


async def run_in_sync_executor[**P, R](func: Callable[P, R], /, *args: P.args, **kwargs: P.kwargs) -> R:
    """将同步阻塞函数卸载到有界线程池中执行，避免阻塞事件循环。

    Args:
        func: 待执行的同步可调用对象。
        *args: 传递给目标函数的位置参数。
        **kwargs: 传递给目标函数的关键字参数。

    Returns:
        目标同步函数的返回值。
    """
    executor = get_sync_executor()
    if executor is None:
        executor = init_sync_executor(get_config().EXECUTOR_SYNC_MAX_WORKERS)

    loop = asyncio.get_running_loop()
    bound_call = partial(func, *args, **kwargs)
    return await loop.run_in_executor(executor, bound_call)


__all__ = [
    "get_sync_executor",
    "init_sync_executor",
    "run_in_sync_executor",
    "shutdown_sync_executor",
]
