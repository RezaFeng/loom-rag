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
_bulk_executor_lock = threading.Lock()
_bulk_sync_executor: ThreadPoolExecutor | None = None


def init_sync_executor(max_workers: int) -> ThreadPoolExecutor:
    """初始化并返回全局有界同步线程池（P0 在线隔离舱）。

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
    """返回当前已初始化的 P0 同步线程池实例，未初始化时返回 None。"""
    with _executor_lock:
        return _sync_executor


def shutdown_sync_executor(wait: bool = True) -> None:
    """关闭并清理全局 P0 同步线程池。

    Args:
        wait: 是否等待正在执行的同步任务完成后再返回。
    """
    global _sync_executor
    with _executor_lock:
        executor = _sync_executor
        _sync_executor = None

    if executor is not None:
        executor.shutdown(wait=wait, cancel_futures=False)


def init_bulk_sync_executor(max_workers: int) -> ThreadPoolExecutor:
    """初始化并返回与 P0 隔离的批量/后台有界同步线程池。

    Args:
        max_workers: 批量线程池最大工作线程数，必须大于等于 1。

    Returns:
        已初始化的有界 ThreadPoolExecutor 实例。

    Raises:
        ValueError: 当 max_workers 小于 1 时抛出。
    """
    global _bulk_sync_executor
    if max_workers < 1:
        raise ValueError(f"批量同步线程池 max_workers 必须大于等于 1，当前值: {max_workers}")

    with _bulk_executor_lock:
        if _bulk_sync_executor is None:
            _bulk_sync_executor = ThreadPoolExecutor(
                max_workers=max_workers,
                thread_name_prefix="loom-bulk-sync",
            )
        return _bulk_sync_executor


def get_bulk_sync_executor() -> ThreadPoolExecutor | None:
    """返回当前已初始化的隔离批量同步线程池实例，未初始化时返回 None。"""
    with _bulk_executor_lock:
        return _bulk_sync_executor


def shutdown_bulk_sync_executor(wait: bool = True) -> None:
    """关闭并清理隔离批量同步线程池。

    Args:
        wait: 是否等待正在执行的批量同步任务完成后再返回。
    """
    global _bulk_sync_executor
    with _bulk_executor_lock:
        executor = _bulk_sync_executor
        _bulk_sync_executor = None

    if executor is not None:
        executor.shutdown(wait=wait, cancel_futures=False)


async def run_in_sync_executor[**P, R](func: Callable[P, R], /, *args: P.args, **kwargs: P.kwargs) -> R:
    """将同步阻塞函数卸载到 P0 有界线程池中执行，避免阻塞事件循环。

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


async def run_in_bulk_sync_executor[**P, R](func: Callable[P, R], /, *args: P.args, **kwargs: P.kwargs) -> R:
    """将批量/后台同步阻塞函数卸载到隔离批量线程池执行，避免挤占 P0 在线同步线程池。

    Args:
        func: 待执行的同步可调用对象。
        *args: 传递给目标函数的位置参数。
        **kwargs: 传递给目标函数的关键字参数。

    Returns:
        目标同步函数的返回值。
    """
    executor = get_bulk_sync_executor()
    if executor is None:
        executor = init_bulk_sync_executor(get_config().EXECUTOR_BULK_SYNC_MAX_WORKERS)

    loop = asyncio.get_running_loop()
    bound_call = partial(func, *args, **kwargs)
    return await loop.run_in_executor(executor, bound_call)


__all__ = [
    "get_bulk_sync_executor",
    "get_sync_executor",
    "init_bulk_sync_executor",
    "init_sync_executor",
    "run_in_bulk_sync_executor",
    "run_in_sync_executor",
    "shutdown_bulk_sync_executor",
    "shutdown_sync_executor",
]
