# -*- coding: utf-8 -*-
"""按内容键协调原件写入、引用提交与物理回收。"""

import asyncio
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from loguru import logger
from redis.exceptions import RedisError
from sqlalchemy import exists, or_, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import CustomException
from app.core.enums import DocumentLifecycleStatus
from app.core.transitions import default_clock
from app.db.redis_client import get_redis_pool
from app.integrations.storage import RustFSClient
from app.models.document import KbDocBuild, KbDocument, KbDocVersion
from app.models.raw_object import KbRawObject
from app.utils.uuid_tools import generate_uuid7


@dataclass(frozen=True, slots=True)
class RawWrite:
    """绑定逻辑键、物理对象和单次受理令牌。"""

    content_key: str
    object_key: str
    token: str


async def _lock_object(db: AsyncSession, content_key: str, *, create: bool = False) -> KbRawObject | None:
    if create:
        insert = pg_insert if db.get_bind().dialect.name == "postgresql" else sqlite_insert
        await db.execute(insert(KbRawObject).values(content_key=content_key, object_key=content_key).on_conflict_do_nothing())
    return await db.scalar(
        select(KbRawObject).where(KbRawObject.content_key == content_key).with_for_update().execution_options(populate_existing=True),
    )


async def register_raw_write(db: AsyncSession, content_key: str, *, lease_seconds: int) -> RawWrite:
    """传输前登记写入。在回收或其他写入结束前等待，超时后返回可重试错误。"""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + 30
    while True:
        async with db.begin():
            row = await _lock_object(db, content_key, create=True)
            if row is None:
                raise RuntimeError("原件协调记录不存在")
            now = default_clock()
            reclaim_active = row.reclaim_key is not None or (row.reclaim_until is not None and row.reclaim_until > now)
            if not reclaim_active and (row.writer_until is None or row.writer_until <= now):
                token = generate_uuid7()
                row.reclaim_token = None
                row.reclaim_until = None
                row.writer_token = token
                row.writer_until = now + timedelta(seconds=max(1, lease_seconds))
                # 即使 API 在 PUT 后立刻退出，回收器也能找到该对象。
                row.reclaim_after = row.writer_until
                return RawWrite(content_key, row.object_key, token)
        if loop.time() >= deadline:
            raise CustomException(status_code=503, custom_code=50317, detail="原件正在写入或回收，请重试提交")
        await asyncio.sleep(0.1)


async def commit_raw_reference_in_tx(db: AsyncSession, write: RawWrite) -> None:
    """在受理事务中确认当前写入资格。直到提交引用前持有内容键行锁。"""
    row = await _lock_object(db, write.content_key)
    if row is None or row.writer_token != write.token or row.writer_until is None or row.writer_until <= default_clock():
        raise CustomException(status_code=503, custom_code=50317, detail="原件写入资格已失效，请重试提交")
    row.writer_token = None
    row.writer_until = None
    row.reclaim_after = None


async def abandon_raw_write(db: AsyncSession, write: RawWrite, *, grace_seconds: int, storage_settled: bool) -> None:
    """失败时只登记回收意图，保留疑似仍在存储端执行的写入保护期。"""
    async with db.begin():
        row = await _lock_object(db, write.content_key)
        if row is not None and row.writer_token == write.token and row.writer_until is not None:
            row.reclaim_after = default_clock() + timedelta(seconds=max(0, grace_seconds))
            if storage_settled:
                row.writer_token = None
                row.writer_until = None
            else:
                row.reclaim_after = max(row.writer_until, row.reclaim_after)


async def _is_referenced(db: AsyncSession, object_key: str) -> bool:
    return bool(
        await db.scalar(
            select(
                or_(
                    exists().where(KbDocument.raw_object_key == object_key, KbDocument.lifecycle_status != DocumentLifecycleStatus.DELETED.value),
                    exists().where(KbDocVersion.raw_object_key == object_key),
                    exists().where(KbDocBuild.raw_object_key == object_key),
                ),
            ),
        ),
    )


async def _claim_reclaim(
    db: AsyncSession,
    content_key: str,
    *,
    observed_key: str | None,
    lease_seconds: int,
    dry_run: bool,
) -> tuple[str, str] | None:
    async with db.begin():
        row = await _lock_object(db, content_key, create=not dry_run and observed_key == content_key)
        now = default_clock()
        if row is None:
            if dry_run and observed_key and not await _is_referenced(db, observed_key):
                return observed_key, ""
            return None
        if row.writer_until is not None and row.writer_until > now:
            return None
        if row.reclaim_until is not None and row.reclaim_until > now:
            return None
        if row.reclaim_after is not None and row.reclaim_after > now:
            return None
        key = row.reclaim_key or observed_key or row.object_key
        if await _is_referenced(db, key):
            if not dry_run and key == row.object_key and row.reclaim_key is None:
                row.reclaim_after = None
            return None
        if dry_run:
            return key, ""
        token = generate_uuid7()
        row.reclaim_token = token
        row.reclaim_until = now + timedelta(seconds=max(1, lease_seconds))
        row.reclaim_after = row.reclaim_until
        return key, token


async def _authorize_delete(db: AsyncSession, content_key: str, *, key: str, token: str) -> bool:
    """登记即将发出的 DELETE，阻止旧探查者与新写入竞争。"""
    async with db.begin():
        row = await _lock_object(db, content_key)
        if row is None or row.reclaim_token != token or row.reclaim_until is None or row.reclaim_until <= default_clock():
            return False
        row.reclaim_key = key
        return True


async def _defer_reclaim(db: AsyncSession, content_key: str, *, token: str, delay: timedelta) -> None:
    """保留复查计划。只有可能已发出 DELETE 的物理键继续阻塞写入。"""
    async with db.begin():
        row = await _lock_object(db, content_key)
        if row is None or row.reclaim_token != token:
            return
        row.reclaim_after = default_clock() + max(delay, timedelta(seconds=1))
        if row.reclaim_key is None:
            row.reclaim_token = None
            row.reclaim_until = None
        else:
            row.reclaim_until = row.reclaim_after


async def reclaim_raw_object(
    db: AsyncSession,
    storage: RustFSClient,
    content_key: str,
    *,
    observed_key: str | None = None,
    cutoff: datetime | None = None,
    lease_seconds: int = 30,
    dry_run: bool = False,
) -> tuple[str, bool] | None:
    """回收认领后检查实际对象。未确认的删除保留认领供下一轮恢复。"""
    claimed = await _claim_reclaim(db, content_key, observed_key=observed_key, lease_seconds=lease_seconds, dry_run=dry_run)
    if claimed is None:
        return None
    key, token = claimed
    if dry_run:
        return key, False

    absent = False
    try:
        try:
            metadata = await storage.head_object(storage.bucket_raw, key)
        except FileNotFoundError:
            absent = True
        else:
            modified = metadata.get("LastModified")
            if cutoff is not None and (not isinstance(modified, datetime) or modified.astimezone(UTC) > cutoff):
                delay = modified.astimezone(UTC) - cutoff if isinstance(modified, datetime) else timedelta(seconds=lease_seconds)
                await _defer_reclaim(db, content_key, token=token, delay=delay)
                return key, False
            if not await _authorize_delete(db, content_key, key=key, token=token):
                return key, False
            await storage.delete_object(storage.bucket_raw, key)
            absent = not await storage.exists(storage.bucket_raw, key)
    except Exception as exc:  # noqa: BLE001
        logger.warning("原件回收结果待核验: key={}, error={}", key, exc)
        await _defer_reclaim(db, content_key, token=token, delay=timedelta(seconds=lease_seconds))
        return key, False

    if absent:
        async with db.begin():
            row = await _lock_object(db, content_key)
            if row is not None and row.reclaim_token == token:
                if row.object_key == key:
                    # 即使先前的 DELETE 在网络中迟到，也只会命中已经退役的物理键。
                    row.object_key = f"{content_key}/{generate_uuid7()}"
                row.writer_token = None
                row.writer_until = None
                row.reclaim_key = None
                row.reclaim_token = None
                row.reclaim_until = None
                row.reclaim_after = None
    return key, absent


async def due_raw_reclaims(db: AsyncSession, *, limit: int = 50) -> list[str]:
    """读取有界到期记录，覆盖已删除但丢失回执而无法再从桶列表发现的对象。"""
    async with db.begin():
        return list(
            await db.scalars(
                select(KbRawObject.content_key)
                .where(KbRawObject.reclaim_after <= default_clock())
                .order_by(KbRawObject.reclaim_after, KbRawObject.content_key)
                .limit(limit),
            ),
        )


async def raw_reclaim_available(*, redis_enabled: bool) -> bool:
    """Redis 启用时，连接状态不明则推迟物理回收。写入协调始终以 PG 为准。"""
    if not redis_enabled:
        return True
    try:
        async with asyncio.timeout(2):
            return bool(await (await get_redis_pool()).ping())
    except (RedisError, RuntimeError, OSError, TimeoutError):
        logger.warning("Redis 状态未知，推迟原件回收")
        return False
