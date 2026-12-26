# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 21:30:00
# @Author  : yangyuexiong
# @File    : pg_dispatcher.py
"""独立 PostgreSQL 发件箱派发与陈旧任务对账常驻进程入口。"""

import argparse
import asyncio
import json
import os
import signal
import sys
from collections.abc import Sequence
from typing import Any

from loguru import logger

from app.core.config import get_config
from app.db.redis_client import close_redis_connection_pool, create_redis_connection_pool
from app.db.session import close_db, init_db
from app.tasks.ingest_tasks import (
    dispatch_outbox_batch_async,
    reconcile_stale_documents_async,
)


async def run_dispatcher_cycle(
    *,
    run_outbox: bool = True,
    run_reconcile: bool = True,
    batch_size: int = 50,
    lease_seconds: int = 30,
    stale_timeout_seconds: int = 60,
    poison_threshold: int = 4,
) -> dict[str, Any]:
    """执行单轮 PostgreSQL 发件箱批量派发与陈旧心跳文档对账周期。

    Args:
        run_outbox: 是否执行发件箱事件认领与派发。
        run_reconcile: 是否执行陈旧心跳文档巡检与自愈重派发。
        batch_size: 单批次认领的发件箱事件上限。
        lease_seconds: 发件箱事件租约锁定时长（秒）。
        stale_timeout_seconds: 判定僵死任务的心跳超时秒数阈值。
        poison_threshold: 连续崩溃触发毒文档隔离的阈值。

    Returns:
        包含当前进程 PID、发件箱派发摘要与对账巡检摘要的字典。
    """
    outbox_summary: dict[str, Any] | None = None
    reconcile_summary: dict[str, Any] | None = None

    if run_outbox:
        outbox_summary = await dispatch_outbox_batch_async(
            batch_size=batch_size,
            lease_seconds=lease_seconds,
        )
    if run_reconcile:
        reconcile_summary = await reconcile_stale_documents_async(
            stale_timeout_seconds=stale_timeout_seconds,
            poison_threshold=poison_threshold,
        )

    summary: dict[str, Any] = {
        "pid": os.getpid(),
        "outbox": outbox_summary,
        "reconcile": reconcile_summary,
    }
    logger.info(
        f"PG 派发与对账周期完成: pid={summary['pid']}, outbox={outbox_summary}, reconcile={reconcile_summary}",
    )
    return summary


async def _run_dispatcher_process(
    *,
    once: bool,
    outbox_interval: float,
    reconcile_interval: float,
    batch_size: int,
    lease_seconds: int,
    stale_timeout_seconds: int,
    poison_threshold: int,
) -> int:
    """初始化独立进程数据库连接并在单次或常驻循环模式下运行派发与对账任务。"""
    settings = get_config()
    await init_db()
    if settings.REDIS_ENABLED:
        await create_redis_connection_pool()

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()

    def _request_shutdown(sig_name: str) -> None:
        """记录退出信号并唤醒常驻调度循环执行收尾。"""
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
                run_outbox=True,
                run_reconcile=True,
                batch_size=batch_size,
                lease_seconds=lease_seconds,
                stale_timeout_seconds=stale_timeout_seconds,
                poison_threshold=poison_threshold,
            )
            sys.stdout.write(json.dumps(summary, ensure_ascii=False) + "\n")
            sys.stdout.flush()
            return 0

        logger.info(
            f"PG 派发与对账常驻进程已启动: pid={os.getpid()}, outbox_interval={outbox_interval}s, reconcile_interval={reconcile_interval}s",
        )
        next_outbox_at = loop.time()
        next_reconcile_at = loop.time()

        while not stop_event.is_set():
            now = loop.time()
            due_outbox = now >= next_outbox_at
            due_reconcile = now >= next_reconcile_at
            if due_outbox or due_reconcile:
                try:
                    await run_dispatcher_cycle(
                        run_outbox=due_outbox,
                        run_reconcile=due_reconcile,
                        batch_size=batch_size,
                        lease_seconds=lease_seconds,
                        stale_timeout_seconds=stale_timeout_seconds,
                        poison_threshold=poison_threshold,
                    )
                except Exception:  # noqa: BLE001
                    logger.exception(f"PG 派发与对账周期执行异常，将在下个周期重试: pid={os.getpid()}")
                finished_at = loop.time()
                if due_outbox:
                    next_outbox_at = finished_at + outbox_interval
                if due_reconcile:
                    next_reconcile_at = finished_at + reconcile_interval

            sleep_seconds = max(0.1, min(next_outbox_at, next_reconcile_at) - loop.time())
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=sleep_seconds)
            except TimeoutError:
                continue

        logger.info(f"PG 派发与对账常驻进程已优雅退出: pid={os.getpid()}")
        return 0
    finally:
        if settings.REDIS_ENABLED:
            try:
                await close_redis_connection_pool()
            except Exception:  # noqa: BLE001
                logger.exception(f"PG 派发进程关闭 Redis 连接池失败: pid={os.getpid()}")
        try:
            await close_db()
        except Exception:  # noqa: BLE001
            logger.exception(f"PG 派发进程关闭数据库连接池失败: pid={os.getpid()}")


def build_arg_parser() -> argparse.ArgumentParser:
    """构建 PG 独立派发与对账进程命令行参数解析器。"""
    parser = argparse.ArgumentParser(
        prog="python -m app.tasks.pg_dispatcher",
        description="独立 PostgreSQL 发件箱派发与陈旧任务对账常驻进程",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="仅执行一轮派发与对账周期并输出 JSON 摘要后退出",
    )
    parser.add_argument(
        "--outbox-interval",
        type=float,
        default=5.0,
        help="发件箱批量派发轮询间隔（秒，默认 5.0）",
    )
    parser.add_argument(
        "--reconcile-interval",
        type=float,
        default=15.0,
        help="陈旧心跳文档巡检间隔（秒，默认 15.0）",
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
        default=30,
        help="发件箱事件租约锁定时长（秒，默认 30）",
    )
    parser.add_argument(
        "--stale-timeout-seconds",
        type=int,
        default=60,
        help="心跳超时秒数阈值（默认 60）",
    )
    parser.add_argument(
        "--poison-threshold",
        type=int,
        default=4,
        help="连续崩溃触发毒文档隔离阈值（默认 4）",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """解析命令行参数并启动 PG 独立派发与对账进程。"""
    parser = build_arg_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    return asyncio.run(
        _run_dispatcher_process(
            once=bool(args.once),
            outbox_interval=max(0.1, float(args.outbox_interval)),
            reconcile_interval=max(0.1, float(args.reconcile_interval)),
            batch_size=max(1, int(args.batch_size)),
            lease_seconds=max(1, int(args.lease_seconds)),
            stale_timeout_seconds=max(1, int(args.stale_timeout_seconds)),
            poison_threshold=max(1, int(args.poison_threshold)),
        ),
    )


if __name__ == "__main__":
    raise SystemExit(main())

__all__ = [
    "build_arg_parser",
    "main",
    "run_dispatcher_cycle",
]
