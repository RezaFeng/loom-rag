# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 20:10:00
# @Author  : yangyuexiong
# @File    : upload_streaming.py
"""有界流式临时文件暂存、临时盘预算守卫与原件写租约注册表。"""

import asyncio
import hashlib
import os
import tempfile
import threading
import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from loguru import logger

from app.core.config import get_config
from app.core.custom_exception import CustomException
from app.db.redis_client import get_redis_pool

UPLOAD_STREAM_CHUNK_BYTES = 1024 * 1024
_REDIS_RAW_LEASE_PREFIX = "loom:raw_lease"


class TempDiskBudgetTracker:
    """线程安全的在途上传临时盘字节预算跟踪器。"""

    def __init__(self) -> None:
        """初始化临时盘占用计数器与互斥锁。"""
        self._lock = threading.Lock()
        self._used_bytes = 0

    @property
    def used_bytes(self) -> int:
        """返回当前所有在途上传占用的临时盘字节数。"""
        with self._lock:
            return self._used_bytes

    def reserve(self, delta_bytes: int, *, budget_bytes: int) -> None:
        """为当前分块预留临时盘预算，超限时拒绝并抛 507/50701。"""
        if delta_bytes <= 0:
            return
        with self._lock:
            if self._used_bytes + delta_bytes > budget_bytes:
                raise CustomException(
                    status_code=507,
                    detail=f"临时盘上传预算已满（当前占用 {self._used_bytes} 字节，预算上限 {budget_bytes} 字节），请稍后重试",
                    custom_code=50701,
                )
            self._used_bytes += delta_bytes

    def release(self, delta_bytes: int) -> None:
        """释放已预留的临时盘预算字节数。"""
        if delta_bytes <= 0:
            return
        with self._lock:
            self._used_bytes = max(0, self._used_bytes - delta_bytes)


@dataclass(frozen=True, slots=True)
class RawWriteLeaseToken:
    """原件对象写入宽限期租约令牌。"""

    token_id: str
    raw_object_key: str
    expires_at: float


class RawObjectWriteLeaseRegistry:
    """原件对象键短写租约注册表（启用 Redis 时自动同步 Redis TTL 键支撑多 API 实例隔离）。"""

    def __init__(self) -> None:
        """初始化写租约表与互斥锁。"""
        self._lock = threading.Lock()
        self._leases: dict[str, dict[str, float]] = {}

    @staticmethod
    def _redis_key(raw_object_key: str, token_id: str) -> str:
        """构造分布式原件写租约的 Redis 键名。"""
        return f"{_REDIS_RAW_LEASE_PREFIX}:{raw_object_key}:{token_id}"

    @staticmethod
    async def _resolve_redis(redis_client: Any | None = None) -> Any | None:
        """在启用 Redis 且连接池就绪时返回异步 Redis 客户端，否则回退进程内注册表。"""
        if redis_client is not None:
            return redis_client
        if not get_config().REDIS_ENABLED:
            return None
        try:
            return await get_redis_pool()
        except Exception:  # noqa: BLE001
            return None

    def _prune_expired_locked(self, now: float) -> None:
        """清理所有已过期的原件写租约记录。"""
        empty_keys: list[str] = []
        for obj_key, tokens in self._leases.items():
            expired = [tid for tid, exp in tokens.items() if exp <= now]
            for tid in expired:
                tokens.pop(tid, None)
            if not tokens:
                empty_keys.append(obj_key)
        for obj_key in empty_keys:
            self._leases.pop(obj_key, None)

    def acquire(self, raw_object_key: str, *, ttl_seconds: float = 120.0) -> RawWriteLeaseToken:
        """为指定原件对象键申请一条带宽限期的进程内写租约令牌。"""
        now = time.monotonic()
        expires_at = now + max(1.0, float(ttl_seconds))
        token_id = uuid.uuid4().hex
        with self._lock:
            self._prune_expired_locked(now)
            self._leases.setdefault(raw_object_key, {})[token_id] = expires_at
        return RawWriteLeaseToken(
            token_id=token_id,
            raw_object_key=raw_object_key,
            expires_at=expires_at,
        )

    async def acquire_distributed(
        self,
        raw_object_key: str,
        *,
        ttl_seconds: float = 120.0,
        redis_client: Any | None = None,
    ) -> RawWriteLeaseToken:
        """申请写租约并在启用 Redis 时同步写入带 TTL 的分布式租约键。"""
        token = self.acquire(raw_object_key, ttl_seconds=ttl_seconds)
        client = await self._resolve_redis(redis_client)
        if client is not None:
            try:
                await client.set(
                    self._redis_key(raw_object_key, token.token_id),
                    "1",
                    ex=max(1, int(ttl_seconds)),
                )
            except Exception as exc:  # noqa: BLE001
                logger.debug(f"Redis 原件写租约写入降级为进程内模式: key={raw_object_key}, err={exc}")
        return token

    def release(self, token: RawWriteLeaseToken) -> None:
        """释放指定的进程内原件写租约令牌。"""
        with self._lock:
            tokens = self._leases.get(token.raw_object_key)
            if tokens is not None:
                tokens.pop(token.token_id, None)
                if not tokens:
                    self._leases.pop(token.raw_object_key, None)

    async def release_distributed(
        self,
        token: RawWriteLeaseToken,
        *,
        redis_client: Any | None = None,
    ) -> None:
        """释放写租约并删除对应的 Redis TTL 键。"""
        self.release(token)
        client = await self._resolve_redis(redis_client)
        if client is not None:
            try:
                await client.delete(self._redis_key(token.raw_object_key, token.token_id))
            except Exception as exc:  # noqa: BLE001
                logger.debug(f"Redis 原件写租约清理跳过: key={token.raw_object_key}, err={exc}")

    def has_other_active_lease(self, raw_object_key: str, *, exclude_token_id: str | None = None) -> bool:
        """检查指定原件对象键是否存在除当前令牌外的其他未过期进程内写租约。"""
        now = time.monotonic()
        with self._lock:
            self._prune_expired_locked(now)
            tokens = self._leases.get(raw_object_key)
            if not tokens:
                return False
            if exclude_token_id is None:
                return len(tokens) > 0
            return any(tid != exclude_token_id for tid in tokens)

    async def has_other_active_lease_distributed(
        self,
        raw_object_key: str,
        *,
        exclude_token_id: str | None = None,
        redis_client: Any | None = None,
    ) -> bool:
        """检查进程内与分布式 Redis 写租约是否存在其他在途持有者。"""
        if self.has_other_active_lease(raw_object_key, exclude_token_id=exclude_token_id):
            return True
        client = await self._resolve_redis(redis_client)
        if client is None:
            return False
        prefix = f"{_REDIS_RAW_LEASE_PREFIX}:{raw_object_key}:"
        own_key = self._redis_key(raw_object_key, exclude_token_id) if exclude_token_id else None
        try:
            async for key in client.scan_iter(match=f"{prefix}*", count=20):
                key_str = key.decode("utf-8") if isinstance(key, bytes) else str(key)
                if own_key is None or key_str != own_key:
                    return True
        except Exception as exc:  # noqa: BLE001
            logger.debug(f"Redis 原件写租约扫描降级: key={raw_object_key}, err={exc}")
        return False

    def active_lease_count(self, raw_object_key: str) -> int:
        """返回指定原件对象键当前有效写租约数量（供监控与测试核验）。"""
        now = time.monotonic()
        with self._lock:
            self._prune_expired_locked(now)
            return len(self._leases.get(raw_object_key, {}))


@dataclass(frozen=True, slots=True)
class StreamedUploadTempFile:
    """有界流式写入临时文件后的元数据快照。"""

    path: Path
    byte_size: int
    sha256: str


temp_disk_budget_tracker = TempDiskBudgetTracker()
raw_write_lease_registry = RawObjectWriteLeaseRegistry()


@asynccontextmanager
async def stream_reader_to_bounded_temp_file(
    read_chunk: Callable[[int], Awaitable[bytes]],
    *,
    max_upload_bytes: int,
    temp_dir: str | Path,
    temp_disk_budget_bytes: int,
    chunk_size: int = UPLOAD_STREAM_CHUNK_BYTES,
    stall_timeout_seconds: float = 30.0,
    budget_tracker: TempDiskBudgetTracker | None = None,
) -> AsyncIterator[StreamedUploadTempFile]:
    """将异步字节流分块写入受限临时目录，增量计数与计算 SHA-256，退出或中止时保证彻底清理。

    Args:
        read_chunk: 异步分块读取回调 ``read(size) -> bytes``。
        max_upload_bytes: 允许的最大原始文件字节数（含上界）。
        temp_dir: 受限暂存目录（如 ``/tmp/loom-rag``）。
        temp_disk_budget_bytes: 全局临时盘最大允许占用字节数。
        chunk_size: 单次流式读取块大小，默认 1 MiB。
        stall_timeout_seconds: 单块读取无进展超时秒数。
        budget_tracker: 可选临时盘预算跟踪器实例，默认使用全局实例。

    Yields:
        完成写入与摘要计算的 :class:`StreamedUploadTempFile`。

    Raises:
        CustomException: 空文件（400/40001）、超单文件上限（413/41301）、
            超临时盘预算（507/50701）或无进展超时（408/40801）时抛出。
    """
    tracker = budget_tracker or temp_disk_budget_tracker
    target_dir = Path(temp_dir)
    await asyncio.to_thread(target_dir.mkdir, parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix="upload_", suffix=".tmp", dir=str(target_dir))
    tmp_path = Path(tmp_name)
    reserved_bytes = 0
    total_bytes = 0
    hasher = hashlib.sha256()

    try:
        with os.fdopen(fd, "wb") as handle:
            while True:
                try:
                    chunk = await asyncio.wait_for(read_chunk(chunk_size), timeout=max(0.5, float(stall_timeout_seconds)))
                except TimeoutError as exc:
                    raise CustomException(
                        status_code=408,
                        detail="上传传输长时间无进展，已中止并清理临时文件",
                        custom_code=40801,
                    ) from exc

                if not chunk:
                    break

                chunk_len = len(chunk)
                if total_bytes + chunk_len > max_upload_bytes:
                    raise CustomException(
                        status_code=413,
                        detail=f"上传文件超过单文件上限 {max_upload_bytes} 字节（约 {max(1, max_upload_bytes // (1024 * 1024))} MB）",
                        custom_code=41301,
                    )

                tracker.reserve(chunk_len, budget_bytes=temp_disk_budget_bytes)
                reserved_bytes += chunk_len
                handle.write(chunk)
                hasher.update(chunk)
                total_bytes += chunk_len
            handle.flush()

        if total_bytes == 0:
            raise CustomException(
                status_code=400,
                detail="上传文件不能为空",
                custom_code=40001,
            )

        yield StreamedUploadTempFile(
            path=tmp_path,
            byte_size=total_bytes,
            sha256=hasher.hexdigest(),
        )
    finally:
        await asyncio.to_thread(tmp_path.unlink, missing_ok=True)
        if reserved_bytes > 0:
            tracker.release(reserved_bytes)


__all__ = [
    "UPLOAD_STREAM_CHUNK_BYTES",
    "RawObjectWriteLeaseRegistry",
    "RawWriteLeaseToken",
    "StreamedUploadTempFile",
    "TempDiskBudgetTracker",
    "raw_write_lease_registry",
    "stream_reader_to_bounded_temp_file",
    "temp_disk_budget_tracker",
]
