# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 21:30:00
# @Author  : yangyuexiong
# @File    : pg_dispatcher.py
"""独立 PostgreSQL 入库发件箱派发（DISPATCH_INGEST）与统一对账常驻进程入口（DOMAIN-006）。"""

import argparse
import asyncio
import contextlib
import json
import os
import signal
import sys
from collections.abc import Awaitable, Callable, Sequence
from typing import Any

import asyncpg  # type: ignore[import-untyped]
from loguru import logger

from app.core.config import get_config
from app.db.redis_client import close_redis_connection_pool, create_redis_connection_pool
from app.db.session import close_db, init_db
from app.services.ingestion.worker_runner import close_worker_client_pool
from app.tasks.ingest_tasks import (
    dispatch_ingest_outbox_async,
    dispatch_outbox_batch_async,
    reconcile_stale_documents_async,
)

INGEST_OUTBOX_NOTIFY_CHANNEL = "loom_ingest_outbox"
DEFAULT_OUTBOX_DELIVERY_CONCURRENCY = 16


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
) -> None:
    """在 PostgreSQL 上监听 `loom_ingest_outbox` NOTIFY 频道以即时唤醒入库派发循环（异常时自动重连并由轮询兜底）。"""
    dsn = _to_asyncpg_dsn(database_url)
    if dsn is None:
        return

    backoff = 1.0
    while not stop_event.is_set():
        conn: Any = None
        try:
            conn = await asyncpg.connect(dsn)

            def _on_notify(_conn: Any, _pid: int, _ch: str, _payload: str) -> None:
                wakeup_event.set()

            await conn.add_listener(channel, _on_notify)
            logger.info(f"PG 派发进程已订阅 LISTEN 频道: channel={channel}, pid={os.getpid()}")
            backoff = 1.0
            # 初次建立监听后触发一次即时检查，避免连接窗口内遗漏通知。
            wakeup_event.set()
            await stop_event.wait()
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


async def run_dispatcher_cycle(
    *,
    run_ingest_dispatch: bool = True,
    run_outbox: bool = True,
    run_reconcile: bool = True,
    batch_size: int = 50,
    lease_seconds: int = 15,
    stale_timeout_seconds: int = 60,
) -> dict[str, Any]:
    """执行单轮 PostgreSQL 入库派发（DISPATCH_INGEST）、其余发件箱与统一对账周期。"""
    ingest_dispatch_summary: dict[str, Any] | None = None
    outbox_summary: dict[str, Any] | None = None
    reconcile_summary: dict[str, Any] | None = None

    if run_reconcile:
        reconcile_summary = await reconcile_stale_documents_async(
            stale_timeout_seconds=stale_timeout_seconds,
            batch_size=batch_size,
        )
    if run_ingest_dispatch:
        ingest_dispatch_summary = await dispatch_ingest_outbox_async(
            batch_size=batch_size,
            lease_seconds=lease_seconds,
        )
    if run_outbox:
        outbox_summary = await dispatch_outbox_batch_async(
            batch_size=batch_size,
            lease_seconds=max(lease_seconds, 30),
        )

    summary: dict[str, Any] = {
        "pid": os.getpid(),
        "ingest_dispatch": ingest_dispatch_summary,
        "outbox": outbox_summary,
        "reconcile": reconcile_summary,
    }
    logger.info(
        f"PG 派发与对账周期完成: pid={summary['pid']}, ingest_dispatch={ingest_dispatch_summary}, outbox={outbox_summary}, reconcile={reconcile_summary}",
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
                run_ingest_dispatch=True,
                run_outbox=True,
                run_reconcile=True,
                batch_size=batch_size,
                lease_seconds=lease_seconds,
                stale_timeout_seconds=stale_timeout_seconds,
            )
            sys.stdout.write(json.dumps(summary, ensure_ascii=False) + "\n")
            sys.stdout.flush()
            return 0

        logger.info(
            f"PG 派发与对账常驻进程已启动（三循环解耦 + LISTEN/NOTIFY）: pid={os.getpid()}, "
            f"outbox_interval={outbox_interval}s, reconcile_interval={reconcile_interval}s",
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
        ]
        await asyncio.gather(*tasks)

        logger.info(f"PG 派发与对账常驻进程已优雅退出: pid={os.getpid()}")
        return 0
    finally:
        try:
            await close_worker_client_pool()
        except Exception:  # noqa: BLE001
            logger.exception(f"PG 派发进程关闭池化客户端失败: pid={os.getpid()}")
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
        description="独立 PostgreSQL 入库派发与统一对账常驻进程",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="仅执行一轮派发与对账周期并输出 JSON 摘要后退出",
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
        ),
    )


if __name__ == "__main__":
    raise SystemExit(main())

__all__ = [
    "DEFAULT_OUTBOX_DELIVERY_CONCURRENCY",
    "INGEST_OUTBOX_NOTIFY_CHANNEL",
    "build_arg_parser",
    "ingest_dispatch_loop",
    "listen_ingest_outbox_notifications",
    "main",
    "outbox_delivery_loop",
    "reconcile_loop",
    "run_dispatcher_cycle",
]
