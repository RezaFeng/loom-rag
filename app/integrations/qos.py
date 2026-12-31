# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:39:00
# @Author  : yangyuexiong
# @File    : qos.py
"""共享内网算力反压与 QoS 治理模块（加权租约信号量、Min-RTT AIMD 与五舱熔断器）。"""

import asyncio
import contextlib
import math
import time
import uuid
from collections import deque
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import datetime
from typing import Any
from zoneinfo import ZoneInfo

from loguru import logger
from redis.exceptions import RedisError, ResponseError

from app.core.custom_exception import QoSDeferred, QoSWeightError
from app.core.enums import CircuitCompartment, CircuitState, QoSPriority

WEIGHT_VLM_PAGE = 3
WEIGHT_VLM_ELEMENT = 2
WEIGHT_TEXT_UNIT = 1
THROTTLE_STATUS_CODES = frozenset(
    {
        429,
        503,
    },
)


_REDIS_CLOCK = """
local clock = redis.call('TIME')
local now_ts = tonumber(clock[1]) + tonumber(clock[2]) / 1000000
"""

_REDIS_POOL_READY = """
local recovery = tonumber(ARGV[1])
local ready_at = redis.call('GET', KEYS[2])
if not ready_at then
    ready_at = now_ts + recovery
    redis.call('SET', KEYS[2], tostring(ready_at))
end
"""

LUA_POOL_WAIT = (
    _REDIS_CLOCK
    + _REDIS_POOL_READY
    + """
return math.max(0, math.ceil(tonumber(ready_at) - now_ts))
"""
)

LUA_ACQUIRE_LEASE = (
    _REDIS_CLOCK
    + _REDIS_POOL_READY
    + """
local key = KEYS[1]
if tonumber(ready_at) > now_ts then
    return -math.ceil(tonumber(ready_at) - now_ts)
end
local ttl_seconds = tonumber(ARGV[2])
local lease_id = ARGV[3]
local priority = ARGV[4]
local weight = tonumber(ARGV[5])
local total_capacity = tonumber(ARGV[6])
local reserved_p0 = tonumber(ARGV[7])
local reserved_p1 = tonumber(ARGV[8])
local bulk_limit = tonumber(ARGV[9])

redis.call('ZREMRANGEBYSCORE', key, '-inf', now_ts)

local members = redis.call('ZRANGE', key, 0, -1)
local total_used = 0
local p0_used = 0
local p1_used = 0
local p2_used = 0

for _, member in ipairs(members) do
    local p, w = string.match(member, '^([^|]+)|(%d+)|')
    local mw = tonumber(w) or 0
    total_used = total_used + mw
    if p == 'p0_online' then
        p0_used = p0_used + mw
    elseif p == 'p1_fasttrack' then
        p1_used = p1_used + mw
    else
        p2_used = p2_used + mw
    end
end

if total_used + weight > total_capacity then
    return 0
end

if priority == 'p1_fasttrack' then
    local non_p0_cap = math.max(0, total_capacity - reserved_p0)
    if (p1_used + p2_used + weight) > non_p0_cap then
        return 0
    end
elseif priority == 'p2_bulk' then
    if KEYS[3] and redis.call('EXISTS', KEYS[3]) == 1 then
        return 0
    end
    local non_p0_cap = math.max(0, total_capacity - reserved_p0)
    local idle_quota = math.max(0, total_capacity - reserved_p0 - reserved_p1)
    local effective_cap = idle_quota
    if bulk_limit >= 0 and bulk_limit < effective_cap then
        effective_cap = bulk_limit
    end
    if (p2_used + weight) > effective_cap then
        return 0
    end
    if (p1_used + p2_used + weight) > non_p0_cap then
        return 0
    end
end

local member = priority .. '|' .. tostring(weight) .. '|' .. lease_id
redis.call('ZADD', key, now_ts + ttl_seconds, member)
local target_ttl = math.max(1, math.ceil(ttl_seconds * 2))
local cur_ttl = tonumber(redis.call('TTL', key)) or -1
if cur_ttl < target_ttl then
    redis.call('EXPIRE', key, target_ttl)
end
return tostring(now_ts + ttl_seconds)
"""
)

LUA_RENEW_LEASE = (
    _REDIS_CLOCK
    + """
local score = redis.call('ZSCORE', KEYS[1], ARGV[1])
if not score or tonumber(score) <= now_ts then
    return 0
end
local ttl = tonumber(ARGV[2])
redis.call('ZADD', KEYS[1], 'XX', now_ts + ttl, ARGV[1])
redis.call('EXPIRE', KEYS[1], math.max(redis.call('TTL', KEYS[1]), math.ceil(ttl * 2)))
return 1
"""
)

LUA_LIST_LEASES = (
    _REDIS_CLOCK
    + """
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now_ts)
return redis.call('ZRANGE', KEYS[1], 0, -1)
"""
)

LUA_THROTTLE = """
if not redis.call('SET', KEYS[1], '1', 'NX', 'PX', ARGV[1]) then
    return 0
end
local level = math.min(16, redis.call('INCR', KEYS[3]))
local cooldown = math.min(tonumber(ARGV[2]), tonumber(ARGV[1]) * 2 ^ (level - 1))
redis.call('SET', KEYS[2], '1', 'PX', cooldown)
redis.call('PEXPIRE', KEYS[3], math.max(120000, cooldown * 2))
local window = tonumber(redis.call('GET', KEYS[4]) or ARGV[3])
redis.call('SET', KEYS[4], math.max(tonumber(ARGV[4]), math.floor(window * tonumber(ARGV[5]))), 'EX', tonumber(ARGV[6]) or 300)
return cooldown
"""

LUA_RECORD_WINDOW = """
local window = tonumber(redis.call('GET', KEYS[1]) or ARGV[1])
if redis.call('EXISTS', KEYS[2]) == 0 then
    if ARGV[2] == '1' then
        window = math.max(tonumber(ARGV[3]), math.floor(window * tonumber(ARGV[4])))
    else
        window = math.min(tonumber(ARGV[1]), window + tonumber(ARGV[5]))
    end
    redis.call('SET', KEYS[1], window, 'EX', tonumber(ARGV[6]) or 300)
end
return window
"""

LUA_RELEASE_LEASE = """
local key = KEYS[1]
local member = ARGV[1]
return redis.call('ZREM', key, member)
"""

LUA_ACQUIRE_BULK_ATOMIC = (
    _REDIS_CLOCK
    + _REDIS_POOL_READY
    + """
if tonumber(ready_at) > now_ts then
    return {'DEFER', 'pool_recovery', tostring(math.max(1, math.ceil(tonumber(ready_at) - now_ts)))}
end

local pttl = tonumber(redis.call('PTTL', KEYS[3])) or -2
if pttl > 0 then
    return {'DEFER', 'pool_cooldown', tostring(math.max(1, math.ceil(pttl / 1000)))}
end

local tz_offset = tonumber(ARGV[13])
local local_secs = math.floor(now_ts) + tz_offset
local secs_in_day = local_secs % 86400
local hour = math.floor(secs_in_day / 3600)
local day_start = tonumber(ARGV[11])
local day_end = tonumber(ARGV[12])
local is_day = (hour >= day_start) and (hour < day_end)
local quota = is_day and tonumber(ARGV[9]) or tonumber(ARGV[10])
if quota <= 0 then
    local boundary = is_day and day_end or day_start
    local wait_secs = (boundary * 3600 - secs_in_day) % 86400
    wait_secs = math.max(1, wait_secs)
    return {'DEFER', 'bulk_schedule', tostring(math.min(30, wait_secs))}
end

local max_window = tonumber(ARGV[8])
local raw_window = redis.call('GET', KEYS[4])
local shared_window = max_window
if raw_window then
    shared_window = math.min(max_window, tonumber(raw_window))
end
local bulk_limit = math.min(shared_window, quota)

local key = KEYS[1]
local ttl_seconds = tonumber(ARGV[2])
local lease_id = ARGV[3]
local weight = tonumber(ARGV[4])
local total_capacity = tonumber(ARGV[5])
local reserved_p0 = tonumber(ARGV[6])
local reserved_p1 = tonumber(ARGV[7])

redis.call('ZREMRANGEBYSCORE', key, '-inf', now_ts)
local members = redis.call('ZRANGE', key, 0, -1)
local total_used = 0
local p1_used = 0
local p2_used = 0

for _, member in ipairs(members) do
    local p, w = string.match(member, '^([^|]+)|(%d+)|')
    local mw = tonumber(w) or 0
    total_used = total_used + mw
    if p == 'p1_fasttrack' then
        p1_used = p1_used + mw
    elseif p ~= 'p0_online' then
        p2_used = p2_used + mw
    end
end

if total_used + weight > total_capacity then
    return {'CAPACITY', '0', '0'}
end

local non_p0_cap = math.max(0, total_capacity - reserved_p0)
local idle_quota = math.max(0, total_capacity - reserved_p0 - reserved_p1)
local effective_cap = idle_quota
if bulk_limit >= 0 and bulk_limit < effective_cap then
    effective_cap = bulk_limit
end
if (p2_used + weight) > effective_cap or (p1_used + p2_used + weight) > non_p0_cap then
    return {'CAPACITY', '0', '0'}
end

local expires_at = now_ts + ttl_seconds
local member = 'p2_bulk|' .. tostring(weight) .. '|' .. lease_id
redis.call('ZADD', key, expires_at, member)
local target_ttl = math.max(1, math.ceil(ttl_seconds * 2))
local cur_ttl = tonumber(redis.call('TTL', key)) or -1
if cur_ttl < target_ttl then
    redis.call('EXPIRE', key, target_ttl)
end
return {'OK', tostring(expires_at), member}
"""
)

LUA_RELEASE_AND_RECORD_WINDOW = """
local removed = redis.call('ZREM', KEYS[1], ARGV[1])
local window = tonumber(redis.call('GET', KEYS[2]) or ARGV[2])
if redis.call('EXISTS', KEYS[3]) == 0 then
    if ARGV[3] == '1' then
        window = math.max(tonumber(ARGV[4]), math.floor(window * tonumber(ARGV[5])))
    else
        window = math.min(tonumber(ARGV[2]), window + tonumber(ARGV[6]))
    end
    redis.call('SET', KEYS[2], window, 'EX', tonumber(ARGV[7]) or 300)
end
return {removed, window}
"""

_SHANGHAI_TZ_OFFSET_SECONDS = 8 * 3600
_POLICY_CACHE_TTL_SECONDS = 5.0
_ACTIVE_REQUEST_SUCCESS: ContextVar[dict[str, Any] | None] = ContextVar("qos_active_request_success", default=None)


async def _eval_lua(
    redis_client: Any,
    sha_cache: dict[str, str],
    script: str,
    numkeys: int,
    *keys_and_args: Any,
) -> Any:
    """通过 script_load 缓存 SHA 执行 EVALSHA；遇 NOSCRIPT 时回退 EVAL 并重缓存。"""
    if not (hasattr(redis_client, "evalsha") and hasattr(redis_client, "script_load")):
        return await redis_client.eval(script, numkeys, *keys_and_args)

    sha = sha_cache.get(script)
    if sha is None:
        loaded = await redis_client.script_load(script)
        sha = loaded.decode("utf-8") if isinstance(loaded, bytes) else str(loaded)
        sha_cache[script] = sha

    try:
        return await redis_client.evalsha(sha, numkeys, *keys_and_args)
    except ResponseError as exc:
        if "NOSCRIPT" not in str(exc).upper():
            raise
        sha_cache.pop(script, None)
        result = await redis_client.eval(script, numkeys, *keys_and_args)
        try:
            reloaded = await redis_client.script_load(script)
            sha_cache[script] = reloaded.decode("utf-8") if isinstance(reloaded, bytes) else str(reloaded)
        except (RedisError, OSError):
            pass
        return result


def _decode_redis_str(raw: Any) -> str:
    return raw.decode("utf-8") if isinstance(raw, bytes) else str(raw)


@dataclass(frozen=True, slots=True)
class LeaseToken:
    """已签发的加权算力租约凭证。"""

    lease_id: str
    priority: QoSPriority
    weight: int
    member: str
    expires_at: float


class WeightedLeaseSemaphore:
    """基于 Redis Lua ZSET 与内存回退模式的三级优先级加权租约信号量。"""

    def __init__(
        self,
        total_capacity: int = 32,
        reserved_p0: int = 8,
        reserved_p1: int = 8,
        lease_ttl_seconds: float = 60.0,
        redis_client: Any | None = None,
        redis_key: str = "loom_rag:qos:leases",
        clock: Callable[[], float] = time.time,
        recovery_seconds: float = 0,
        require_redis: bool = False,
    ) -> None:
        """初始化容量水位、租约过期时间与可选的异步 Redis 客户端。"""
        if total_capacity < 1:
            raise ValueError("total_capacity 必须大于等于 1")
        if reserved_p0 < 0 or reserved_p1 < 0:
            raise ValueError("reserved_p0 与 reserved_p1 不能为负数")
        if reserved_p0 + reserved_p1 > total_capacity:
            raise ValueError("reserved_p0 + reserved_p1 不能超过 total_capacity")

        self.total_capacity = int(total_capacity)
        self.reserved_p0 = int(reserved_p0)
        self.reserved_p1 = int(reserved_p1)
        self.lease_ttl_seconds = max(1.0, float(lease_ttl_seconds))
        self._redis = redis_client
        self.redis_key = redis_key
        self._ready_key = f"{redis_key}:ready"
        self._recovery_seconds = max(0.0, recovery_seconds)
        self._require_redis = require_redis
        self._clock = clock
        self._memory_leases: dict[str, tuple[QoSPriority, int, float]] = {}
        self._lua_shas: dict[str, str] = {}

    @property
    def idle_quota(self) -> int:
        """返回可供 P2_BULK 离线任务使用的基础空闲配额。"""
        return max(0, self.total_capacity - self.reserved_p0 - self.reserved_p1)

    @staticmethod
    def _coerce_priority(priority: QoSPriority | str) -> QoSPriority:
        """将优先级字符串或枚举统一转换为 QoSPriority。"""
        if isinstance(priority, QoSPriority):
            return priority
        return QoSPriority(str(priority).strip().lower())

    def _evict_expired_memory(self, now_ts: float) -> int:
        """驱逐内存模式中已过期的死租约并返回驱逐数量。"""
        expired_members = [member for member, (_, _, expires_at) in self._memory_leases.items() if expires_at <= now_ts]
        for member in expired_members:
            self._memory_leases.pop(member, None)
        return len(expired_members)

    def _memory_usage(self, now_ts: float) -> tuple[int, int, int, int]:
        """统计内存模式下的各优先级已占权重。"""
        self._evict_expired_memory(now_ts)
        total_used = 0
        p0_used = 0
        p1_used = 0
        p2_used = 0
        for priority, weight, _ in self._memory_leases.values():
            total_used += weight
            if priority == QoSPriority.P0_ONLINE:
                p0_used += weight
            elif priority == QoSPriority.P1_FASTTRACK:
                p1_used += weight
            else:
                p2_used += weight
        return total_used, p0_used, p1_used, p2_used

    def _can_acquire(
        self,
        priority: QoSPriority,
        weight: int,
        total_used: int,
        p1_used: int,
        p2_used: int,
        bulk_limit: int | None,
    ) -> bool:
        """校验目标优先级和权重在当前水位下是否允许获取租约。"""
        if total_used + weight > self.total_capacity:
            return False
        if priority == QoSPriority.P0_ONLINE:
            return True

        non_p0_cap = max(0, self.total_capacity - self.reserved_p0)
        if priority == QoSPriority.P1_FASTTRACK:
            return (p1_used + p2_used + weight) <= non_p0_cap

        effective_bulk_cap = self.idle_quota if bulk_limit is None else min(self.idle_quota, max(0, int(bulk_limit)))
        return (p2_used + weight) <= effective_bulk_cap and (p1_used + p2_used + weight) <= non_p0_cap

    async def acquire(
        self,
        priority: QoSPriority | str,
        weight: int = WEIGHT_TEXT_UNIT,
        lease_id: str | None = None,
        ttl_seconds: float | None = None,
        bulk_limit: int | None = None,
        cooldown_key: str | None = None,
    ) -> LeaseToken | None:
        """按优先级和权重申请租约，超额时返回 None。"""
        if weight < 1:
            raise ValueError("weight 必须大于等于 1")

        tier = self._coerce_priority(priority)
        ttl = self.lease_ttl_seconds if ttl_seconds is None else max(0.1, float(ttl_seconds))
        token_id = lease_id or uuid.uuid4().hex
        now_ts = float(self._clock())
        member = f"{tier.value}|{weight}|{token_id}"

        if self._redis is not None:
            effective_bulk_arg = -1 if bulk_limit is None else max(0, int(bulk_limit))
            keys = [self.redis_key, self._ready_key]
            if cooldown_key is not None:
                keys.append(cooldown_key)
            try:
                granted = float(
                    await _eval_lua(
                        self._redis,
                        self._lua_shas,
                        LUA_ACQUIRE_LEASE,
                        len(keys),
                        *keys,
                        self._recovery_seconds,
                        ttl,
                        token_id,
                        tier.value,
                        weight,
                        self.total_capacity,
                        self.reserved_p0,
                        self.reserved_p1,
                        effective_bulk_arg,
                    )
                )
            except (RedisError, OSError) as exc:
                raise QoSDeferred("redis_unavailable") from exc
            if granted < 0:
                raise QoSDeferred("pool_recovery", int(-granted))
            if granted == 0:
                return None
            return LeaseToken(
                lease_id=token_id,
                priority=tier,
                weight=weight,
                member=member,
                expires_at=granted,
            )

        if self._require_redis:
            raise QoSDeferred("redis_unavailable")
        total_used, _, p1_used, p2_used = self._memory_usage(now_ts)
        if not self._can_acquire(
            priority=tier,
            weight=weight,
            total_used=total_used,
            p1_used=p1_used,
            p2_used=p2_used,
            bulk_limit=bulk_limit,
        ):
            return None

        expires_at = now_ts + ttl
        self._memory_leases[member] = (tier, weight, expires_at)
        return LeaseToken(
            lease_id=token_id,
            priority=tier,
            weight=weight,
            member=member,
            expires_at=expires_at,
        )

    async def release(self, token: LeaseToken | str) -> bool:
        """主动释放已持有的加权租约；Redis 瞬态异常时执行有限退避重试以防租约悬空。"""
        member = token.member if isinstance(token, LeaseToken) else str(token)
        if self._redis is not None:
            last_exc: Exception | None = None
            for attempt in range(3):
                try:
                    removed = await _eval_lua(self._redis, self._lua_shas, LUA_RELEASE_LEASE, 1, self.redis_key, member)
                    return int(removed) > 0
                except (RedisError, OSError) as exc:
                    last_exc = exc
                    if attempt < 2:
                        await asyncio.sleep(0.05 * (attempt + 1))
            logger.warning("模型租约释放重试耗尽，将等待过期: key={}, err={}", self.redis_key, last_exc)
            return False
        return self._memory_leases.pop(member, None) is not None

    async def recovery_wait(self) -> int:
        """Return the remaining Redis recovery interval."""
        if self._redis is None:
            if self._require_redis:
                raise QoSDeferred("redis_unavailable")
            return 0
        try:
            return int(await _eval_lua(self._redis, self._lua_shas, LUA_POOL_WAIT, 2, self.redis_key, self._ready_key, self._recovery_seconds))
        except (RedisError, OSError) as exc:
            raise QoSDeferred("redis_unavailable") from exc

    async def renew_while_active(self, token: LeaseToken) -> None:
        """Renew the lease until its request finishes."""
        ttl = self.lease_ttl_seconds
        while True:
            await asyncio.sleep(ttl / 3)
            if self._redis is None:
                if token.member not in self._memory_leases:
                    return
                self._memory_leases[token.member] = (token.priority, token.weight, self._clock() + ttl)
                continue
            try:
                renewed = await _eval_lua(self._redis, self._lua_shas, LUA_RENEW_LEASE, 1, self.redis_key, token.member, ttl)
            except (RedisError, OSError):
                logger.warning("模型租约续期暂时失败: {}", self.redis_key)
                continue
            if not renewed:
                logger.warning("模型请求失去租约: {}", self.redis_key)
                return

    @asynccontextmanager
    async def lease(
        self,
        priority: QoSPriority | str,
        weight: int = WEIGHT_TEXT_UNIT,
        ttl_seconds: float | None = None,
        bulk_limit: int | None = None,
    ) -> AsyncIterator[LeaseToken | None]:
        """以异步上下文方式申请并在退出时自动释放租约。"""
        token = await self.acquire(
            priority=priority,
            weight=weight,
            ttl_seconds=ttl_seconds,
            bulk_limit=bulk_limit,
        )
        try:
            yield token
        finally:
            if token is not None:
                await self.release(token)

    def snapshot(self) -> dict[str, Any]:
        """返回当前信号量配置与内存水位指标快照。"""
        now_ts = float(self._clock())
        total_used, p0_used, p1_used, p2_used = self._memory_usage(now_ts)
        return {
            "backend": "redis" if self._redis is not None else "memory",
            "total_capacity": self.total_capacity,
            "reserved_p0": self.reserved_p0,
            "reserved_p1": self.reserved_p1,
            "idle_quota": self.idle_quota,
            "total_used": total_used,
            "p0_used": p0_used,
            "p1_used": p1_used,
            "p2_used": p2_used,
            "active_leases": len(self._memory_leases),
        }

    async def snapshot_async(self) -> dict[str, Any]:
        """异步返回信号量水位指标快照，Redis 模式下读取集群级实时 ZSET 租约。"""
        if self._redis is None:
            return self.snapshot()

        members = await _eval_lua(self._redis, self._lua_shas, LUA_LIST_LEASES, 1, self.redis_key)

        total_used = 0
        p0_used = 0
        p1_used = 0
        p2_used = 0
        for raw_member in members:
            member_text = raw_member.decode("utf-8") if isinstance(raw_member, bytes) else str(raw_member)
            parts = member_text.split("|", 2)
            if len(parts) < 2:
                continue
            priority_value = parts[0]
            try:
                weight = int(parts[1])
            except ValueError:
                continue
            total_used += weight
            if priority_value == QoSPriority.P0_ONLINE.value:
                p0_used += weight
            elif priority_value == QoSPriority.P1_FASTTRACK.value:
                p1_used += weight
            else:
                p2_used += weight

        return {
            "backend": "redis",
            "total_capacity": self.total_capacity,
            "reserved_p0": self.reserved_p0,
            "reserved_p1": self.reserved_p1,
            "idle_quota": self.idle_quota,
            "total_used": total_used,
            "p0_used": p0_used,
            "p1_used": p1_used,
            "p2_used": p2_used,
            "active_leases": len(members),
        }


class WindowedMinRttAimd:
    """滑动窗口 Min-RTT 延迟膨胀监测与离线并发 AIMD 退避控制器。"""

    def __init__(
        self,
        initial_window: int = 16,
        min_window: int = 1,
        max_window: int = 32,
        inflation_factor: float = 2.5,
        ewma_alpha: float = 0.25,
        multiplicative_decrease: float = 0.5,
        additive_increase: int = 1,
        throttle_lock_seconds: float = 3.0,
        max_cooldown_seconds: float = 60.0,
        sample_window_size: int = 64,
        clock: Callable[[], float] = time.monotonic,
        redis_client: Any | None = None,
        redis_prefix: str = "loom_rag:qos",
        window_idle_ttl_seconds: int = 300,
    ) -> None:
        """初始化滑动窗口 RTT 追踪、指数退避参数与可选的跨实例 Redis 协调客户端。"""
        self.min_window = max(1, int(min_window))
        self.max_window = max(self.min_window, int(max_window))
        self.current_window = max(self.min_window, min(self.max_window, int(initial_window)))
        self.inflation_factor = max(1.1, float(inflation_factor))
        self.ewma_alpha = min(1.0, max(0.01, float(ewma_alpha)))
        self.multiplicative_decrease = min(0.95, max(0.1, float(multiplicative_decrease)))
        self.additive_increase = max(1, int(additive_increase))
        self.throttle_lock_seconds = max(0.1, float(throttle_lock_seconds))
        self.max_cooldown_seconds = max(self.throttle_lock_seconds, float(max_cooldown_seconds))
        self._samples: deque[float] = deque(maxlen=max(1, int(sample_window_size)))
        self._clock = clock
        self._redis = redis_client
        self.redis_prefix = redis_prefix
        self.window_idle_ttl_seconds = max(1, int(window_idle_ttl_seconds))
        self.base_rtt: float | None = None
        self.ewma_rtt: float | None = None
        self._compartment_samples: dict[str, deque[float]] = {}
        self._compartment_base_rtt: dict[str, float] = {}
        self._compartment_ewma_rtt: dict[str, float] = {}
        self._last_inflated: bool = False
        self._last_inflated_by_compartment: dict[str, bool] = {}
        self._backoff_level: int = 0
        self._cooldown_until: float = 0.0
        self._throttle_lock_until: float = 0.0
        self._last_activity_at: float | None = None
        self._lua_shas: dict[str, str] = {}

    def _reset_idle_state(self) -> None:
        """重置空闲过期后的本地窗口与陈旧延迟样本。"""
        self.current_window = self.max_window
        self._samples.clear()
        self.base_rtt = None
        self.ewma_rtt = None
        self._compartment_samples.clear()
        self._compartment_base_rtt.clear()
        self._compartment_ewma_rtt.clear()
        self._last_inflated_by_compartment.clear()
        self._last_inflated = False
        self._backoff_level = 0

    def _maybe_recover_after_idle(self, now_ts: float | None = None) -> bool:
        """若本地窗口已连续空闲超过 window_idle_ttl_seconds，则恢复至 max_window 并清空陈旧 RTT 样本。"""
        if self._last_activity_at is None:
            return False
        current_ts = float(self._clock()) if now_ts is None else float(now_ts)
        if (current_ts - self._last_activity_at) >= self.window_idle_ttl_seconds:
            self._reset_idle_state()
            self._last_activity_at = None
            return True
        return False

    def is_in_cooldown(self) -> bool:
        """判断离线批量通道当前是否处于 429/503 冷却退避期。"""
        return float(self._clock()) < self._cooldown_until

    async def is_in_cooldown_async(self) -> bool:
        """异步判断离线批量通道是否处于本地或跨实例 Redis 全局冷却退避期。"""
        return await self.cooldown_remaining() > 0

    @property
    def cooldown_key(self) -> str:
        """Return the Redis key for the pool cooldown."""
        return f"{self.redis_prefix}:cooldown"

    @property
    def window_key(self) -> str:
        """Return the Redis key for the shared AIMD window."""
        return f"{self.redis_prefix}:window"

    async def cooldown_remaining(self) -> float:
        """Return the current pool cooldown in seconds."""
        if self._redis is None:
            return max(0.0, self._cooldown_until - float(self._clock()))
        return max(0.0, await self._redis.pttl(self.cooldown_key) / 1000)

    async def shared_window(self) -> int:
        """Return the AIMD window shared by pool clients."""
        if self._redis is None:
            self._maybe_recover_after_idle()
            return self.current_window
        raw = await self._redis.get(self.window_key)
        if raw is None:
            self._reset_idle_state()
            self._last_activity_at = None
            return self.max_window
        self._maybe_recover_after_idle()
        return min(self.max_window, int(raw))

    def effective_bulk_limit(self) -> int:
        """返回当前允许 P2_BULK 使用的动态并发窗口上限。"""
        self._maybe_recover_after_idle()
        if self.is_in_cooldown():
            return 0
        return self.current_window

    @staticmethod
    def _normalize_compartment_key(compartment: CircuitCompartment | str | None) -> str:
        """将隔离舱参数规范化为内部追踪键。"""
        if isinstance(compartment, CircuitCompartment):
            return compartment.value
        if compartment is not None:
            return str(compartment).strip().lower()
        return "__default__"

    def is_compartment_inflated(self, compartment: CircuitCompartment | str | None = None) -> bool:
        """返回指定隔离舱最近一次 RTT 观测是否处于延迟膨胀态。"""
        if compartment is None:
            return self._last_inflated
        comp_key = self._normalize_compartment_key(compartment)
        return self._last_inflated_by_compartment.get(comp_key, False)

    def record_success(self, rtt_seconds: float, compartment: CircuitCompartment | str | None = None) -> int:
        """记录一次成功请求延迟并按隔离舱独立的 Min-RTT AIMD 规则调节离线并发窗口。"""
        now_ts = float(self._clock())
        self._maybe_recover_after_idle(now_ts)
        sample = max(0.0001, float(rtt_seconds))
        comp_key = self._normalize_compartment_key(compartment)
        comp_samples = self._compartment_samples.setdefault(comp_key, deque(maxlen=self._samples.maxlen))
        comp_samples.append(sample)
        self._samples.append(sample)

        comp_base = min(comp_samples)
        prev_ewma = self._compartment_ewma_rtt.get(comp_key)
        comp_ewma = sample if prev_ewma is None else self.ewma_alpha * sample + (1.0 - self.ewma_alpha) * prev_ewma
        self._compartment_base_rtt[comp_key] = comp_base
        self._compartment_ewma_rtt[comp_key] = comp_ewma
        self.base_rtt = comp_base
        self.ewma_rtt = comp_ewma

        if not self.is_in_cooldown():
            self._backoff_level = 0

        inflated = bool(comp_base > 0 and comp_ewma > self.inflation_factor * comp_base)
        self._last_inflated = inflated
        self._last_inflated_by_compartment[comp_key] = inflated

        if inflated:
            shrunk = int(self.current_window * self.multiplicative_decrease)
            self.current_window = max(self.min_window, shrunk)
        elif not self.is_in_cooldown():
            self.current_window = min(self.max_window, self.current_window + self.additive_increase)
        self._last_activity_at = now_ts
        return self.current_window

    def record_throttle(self, status_code: int = 429) -> float:
        """记录 429/503 限流事件，在 3 秒节流锁保护下触发指数退避冷却。"""
        now_ts = float(self._clock())
        self._maybe_recover_after_idle(now_ts)
        if now_ts < self._throttle_lock_until:
            self._last_activity_at = now_ts
            return max(0.0, self._cooldown_until - now_ts)

        self._backoff_level += 1
        cooldown = min(
            self.max_cooldown_seconds,
            self.throttle_lock_seconds * (2 ** (self._backoff_level - 1)),
        )
        self._throttle_lock_until = now_ts + self.throttle_lock_seconds
        self._cooldown_until = now_ts + cooldown
        self.current_window = max(self.min_window, int(self.current_window * self.multiplicative_decrease))
        self._last_activity_at = now_ts
        logger.warning(
            f"触发模型池限流退避: status_code={status_code}, backoff_level={self._backoff_level}, cooldown={cooldown:.1f}s, window={self.current_window}",
        )
        return cooldown

    async def record_throttle_async(self, status_code: int = 429) -> bool:
        """异步记录 429/503 限流事件，在 Redis 分布式 3 秒节流锁保护下触发全局指数退避冷却。"""
        if self._redis is None:
            now_ts = float(self._clock())
            if now_ts < self._throttle_lock_until:
                return False
            self.record_throttle(status_code=status_code)
            return True

        cooldown_ms = await _eval_lua(
            self._redis,
            self._lua_shas,
            LUA_THROTTLE,
            4,
            f"{self.redis_prefix}:throttle_lock",
            self.cooldown_key,
            f"{self.redis_prefix}:backoff",
            self.window_key,
            math.ceil(self.throttle_lock_seconds * 1000),
            math.ceil(self.max_cooldown_seconds * 1000),
            self.max_window,
            self.min_window,
            self.multiplicative_decrease,
            self.window_idle_ttl_seconds,
        )
        if cooldown_ms:
            logger.warning("模型池限流冷却: pool={}, status={}, seconds={}", self.redis_prefix, status_code, cooldown_ms / 1000)
        return bool(cooldown_ms)

    async def record_success_async(self, rtt_seconds: float, compartment: CircuitCompartment | str | None = None) -> None:
        """Apply the measured RTT to the shared window."""
        self.record_success(rtt_seconds, compartment=compartment)
        if self._redis is not None:
            inflated = self.is_compartment_inflated(compartment)
            await _eval_lua(
                self._redis,
                self._lua_shas,
                LUA_RECORD_WINDOW,
                2,
                self.window_key,
                self.cooldown_key,
                self.max_window,
                int(inflated),
                self.min_window,
                self.multiplicative_decrease,
                self.additive_increase,
                self.window_idle_ttl_seconds,
            )

    def snapshot(self) -> dict[str, Any]:
        """返回当前 RTT 与 AIMD 窗口观测快照。"""
        now_ts = float(self._clock())
        self._maybe_recover_after_idle(now_ts)
        return {
            "current_window": self.current_window,
            "effective_bulk_limit": self.effective_bulk_limit(),
            "min_window": self.min_window,
            "max_window": self.max_window,
            "inflation_factor": self.inflation_factor,
            "base_rtt_seconds": round(self.base_rtt, 6) if self.base_rtt is not None else None,
            "ewma_rtt_seconds": round(self.ewma_rtt, 6) if self.ewma_rtt is not None else None,
            "in_cooldown": now_ts < self._cooldown_until,
            "cooldown_remaining_seconds": round(max(0.0, self._cooldown_until - now_ts), 3),
            "backoff_level": self._backoff_level,
            "compartments": {
                comp_key: {
                    "base_rtt_seconds": round(self._compartment_base_rtt[comp_key], 6),
                    "ewma_rtt_seconds": round(self._compartment_ewma_rtt[comp_key], 6),
                    "inflated": self._last_inflated_by_compartment.get(comp_key, False),
                }
                for comp_key in self._compartment_base_rtt
            },
        }


@dataclass(slots=True)
class _CompartmentBucket:
    """单舱熔断内部状态容器。"""

    state: CircuitState = CircuitState.CLOSED
    failure_count: int = 0
    opened_at: float | None = None
    half_open_in_flight: bool = False


class CompartmentCircuitBreaker:
    """多舱独立熔断器（VISION / LLM_TAGGING / EMBEDDING / RERANKER / QDRANT）。"""

    def __init__(
        self,
        failure_threshold: int = 5,
        recovery_timeout_seconds: float = 30.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        """初始化五舱熔断阈值与半开恢复冷却时间。"""
        self.failure_threshold = max(1, int(failure_threshold))
        self.recovery_timeout_seconds = max(0.1, float(recovery_timeout_seconds))
        self._clock = clock
        self._buckets: dict[CircuitCompartment, _CompartmentBucket] = {compartment: _CompartmentBucket() for compartment in CircuitCompartment}

    @staticmethod
    def _coerce_compartment(compartment: CircuitCompartment | str) -> CircuitCompartment:
        """将舱位字符串或枚举统一转换为 CircuitCompartment。"""
        if isinstance(compartment, CircuitCompartment):
            return compartment
        return CircuitCompartment(str(compartment).strip().lower())

    def _refresh_state(self, bucket: _CompartmentBucket) -> CircuitState:
        """在冷却时间到期后将 OPEN 状态自动推进至 HALF_OPEN。"""
        if bucket.state == CircuitState.OPEN and bucket.opened_at is not None and (float(self._clock()) - bucket.opened_at) >= self.recovery_timeout_seconds:
            bucket.state = CircuitState.HALF_OPEN
            bucket.half_open_in_flight = False
        return bucket.state

    def get_state(self, compartment: CircuitCompartment | str) -> CircuitState:
        """查询指定隔离舱当前的熔断状态。"""
        bucket = self._buckets[self._coerce_compartment(compartment)]
        return self._refresh_state(bucket)

    def allow_request(self, compartment: CircuitCompartment | str) -> bool:
        """判断指定隔离舱当前是否放行请求。"""
        bucket = self._buckets[self._coerce_compartment(compartment)]
        state = self._refresh_state(bucket)
        if state == CircuitState.CLOSED:
            return True
        if state == CircuitState.HALF_OPEN and not bucket.half_open_in_flight:
            bucket.half_open_in_flight = True
            return True
        return False

    def record_success(self, compartment: CircuitCompartment | str) -> CircuitState:
        """记录指定隔离舱成功调用，并在半开探测通过后恢复 CLOSED。"""
        bucket = self._buckets[self._coerce_compartment(compartment)]
        bucket.state = CircuitState.CLOSED
        bucket.failure_count = 0
        bucket.opened_at = None
        bucket.half_open_in_flight = False
        return bucket.state

    def record_failure(self, compartment: CircuitCompartment | str) -> CircuitState:
        """记录指定隔离舱失败调用，达到阈值或半开失败时切换为 OPEN。"""
        key = self._coerce_compartment(compartment)
        bucket = self._buckets[key]
        state = self._refresh_state(bucket)
        now_ts = float(self._clock())

        if state == CircuitState.HALF_OPEN:
            bucket.state = CircuitState.OPEN
            bucket.opened_at = now_ts
            bucket.half_open_in_flight = False
            bucket.failure_count += 1
            logger.warning(f"隔离舱半开探测失败，重新熔断: compartment={key.value}")
            return bucket.state

        bucket.failure_count += 1
        if bucket.failure_count >= self.failure_threshold:
            bucket.state = CircuitState.OPEN
            bucket.opened_at = now_ts
            bucket.half_open_in_flight = False
            logger.warning(f"隔离舱触发熔断: compartment={key.value}, failures={bucket.failure_count}")
        return bucket.state

    def snapshot(self) -> dict[str, dict[str, Any]]:
        """返回五舱独立熔断状态的 JSON 可序列化快照。"""
        result: dict[str, dict[str, Any]] = {}
        for compartment, bucket in self._buckets.items():
            state = self._refresh_state(bucket)
            result[compartment.value] = {
                "state": state.value,
                "failure_count": bucket.failure_count,
                "failure_threshold": self.failure_threshold,
                "recovery_timeout_seconds": self.recovery_timeout_seconds,
            }
        return result


class QoSGovernor:
    """整合加权租约信号量、Min-RTT AIMD 与五舱熔断器的统一 QoS 治理门面。"""

    def __init__(
        self,
        semaphore: WeightedLeaseSemaphore,
        aimd: WindowedMinRttAimd,
        circuit_breaker: CompartmentCircuitBreaker,
        redis_client: Any | None = None,
        redis_prefix: str = "loom_rag:qos",
    ) -> None:
        """装配三大反压与熔断组件及可选的跨实例 Redis 客户端。"""
        self.semaphore = semaphore
        self.aimd = aimd
        self.circuit_breaker = circuit_breaker
        self._redis = redis_client
        self.redis_prefix = redis_prefix
        self._day_bulk_quota = semaphore.idle_quota
        self._night_bulk_quota = semaphore.idle_quota
        self._pause_bulk: bool = False
        self._wall_clock: Callable[[], float] = time.time
        self._day_hours = (8, 20)
        self._short_wait_seconds = 0.25
        self._compartment_pools: dict[str, QoSGovernor] = {}
        self._lua_shas: dict[str, str] = {}
        self._policy_cache: dict[tuple[str, str], tuple[float, dict[str, Any]]] = {}
        self._policy_cache_ttl_seconds: float = _POLICY_CACHE_TTL_SECONDS
        self._policy_clock: Callable[[], float] = aimd._clock  # noqa: SLF001

    def get_cached_tenant_policy(self, tenant_id: str, policy_scope: str = "default") -> dict[str, Any] | None:
        """按 5 秒 TTL 读取租户 QoS 策略缓存，过期返回 None。"""
        key = (str(tenant_id), str(policy_scope))
        entry = self._policy_cache.get(key)
        if entry is None:
            return None
        cached_at, payload = entry
        if (float(self._policy_clock()) - cached_at) >= self._policy_cache_ttl_seconds:
            self._policy_cache.pop(key, None)
            return None
        return dict(payload)

    def set_cached_tenant_policy(
        self,
        tenant_id: str,
        policy: dict[str, Any],
        *,
        policy_scope: str = "default",
    ) -> None:
        """写入租户 QoS 策略 5 秒 TTL 缓存。"""
        self._policy_cache[(str(tenant_id), str(policy_scope))] = (float(self._policy_clock()), dict(policy))

    def invalidate_tenant_policy_cache(
        self,
        tenant_id: str | None = None,
        *,
        policy_scope: str | None = None,
    ) -> None:
        """清除指定或全部租户策略缓存。"""
        if tenant_id is None and policy_scope is None:
            self._policy_cache.clear()
            return
        to_delete = [
            key for key in self._policy_cache if (tenant_id is None or key[0] == str(tenant_id)) and (policy_scope is None or key[1] == str(policy_scope))
        ]
        for key in to_delete:
            self._policy_cache.pop(key, None)

    async def get_or_load_tenant_policy(
        self,
        tenant_id: str,
        loader: Callable[[], Awaitable[dict[str, Any] | None]],
        *,
        policy_scope: str = "default",
        apply: bool = True,
    ) -> dict[str, Any] | None:
        """优先命中 5 秒 TTL 租户策略缓存，未命中时调用 loader 并回填缓存与运行策略。"""
        cached = self.get_cached_tenant_policy(tenant_id, policy_scope=policy_scope)
        if cached is not None:
            if apply:
                self._apply_runtime_policy_values(
                    day_bulk_quota=cached.get("day_bulk_quota"),
                    night_bulk_quota=cached.get("night_bulk_quota"),
                    pause_bulk=cached.get("pause_bulk"),
                )
            return cached

        loaded = await loader()
        if loaded is None:
            return None
        snapshot = dict(loaded)
        self.set_cached_tenant_policy(tenant_id, snapshot, policy_scope=policy_scope)
        if apply:
            self._apply_runtime_policy_values(
                day_bulk_quota=snapshot.get("day_bulk_quota"),
                night_bulk_quota=snapshot.get("night_bulk_quota"),
                pause_bulk=snapshot.get("pause_bulk"),
            )
        return snapshot

    def _apply_runtime_policy_values(
        self,
        *,
        day_bulk_quota: int | None = None,
        night_bulk_quota: int | None = None,
        pause_bulk: bool | None = None,
    ) -> None:
        if day_bulk_quota is not None:
            self._day_bulk_quota = max(0, int(day_bulk_quota))
        if night_bulk_quota is not None:
            self._night_bulk_quota = max(0, int(night_bulk_quota))
        if pause_bulk is not None:
            self._pause_bulk = bool(pause_bulk)
        for pool in self._compartment_pools.values():
            pool._apply_runtime_policy_values(  # noqa: SLF001
                day_bulk_quota=day_bulk_quota,
                night_bulk_quota=night_bulk_quota,
                pause_bulk=pause_bulk,
            )

    def update_runtime_policy(
        self,
        *,
        day_bulk_quota: int | None = None,
        night_bulk_quota: int | None = None,
        pause_bulk: bool | None = None,
    ) -> dict[str, Any]:
        """动态更新当前实例的后台批量限流配额与暂停策略。"""
        self._apply_runtime_policy_values(
            day_bulk_quota=day_bulk_quota,
            night_bulk_quota=night_bulk_quota,
            pause_bulk=pause_bulk,
        )
        self.invalidate_tenant_policy_cache()
        for pool in self._compartment_pools.values():
            pool.invalidate_tenant_policy_cache()
        return self.runtime_policy_snapshot()

    def runtime_policy_snapshot(self) -> dict[str, Any]:
        """返回当前生效的分时段批量配额与暂停状态快照。"""
        return {
            "day_bulk_quota": self._day_bulk_quota,
            "night_bulk_quota": self._night_bulk_quota,
            "pause_bulk": self._pause_bulk,
        }

    @classmethod
    def from_settings(
        cls,
        settings: Any,
        redis_client: Any | None = None,
        clock: Callable[[], float] | None = None,
        redis_prefix: str = "loom_rag:qos",
    ) -> "QoSGovernor":
        """根据应用配置构造 QoSGovernor 实例。"""
        default_pool = settings.QOS_MODEL_POOL
        pool_names = set(settings.QOS_MODEL_POOLS.values()) | {default_pool}
        pools = {name: cls._from_pool(settings, redis_client, clock, f"{redis_prefix}:{{{name}}}") for name in pool_names}
        governor = pools[default_pool]
        governor._compartment_pools = {key: pools[name] for key, name in settings.QOS_MODEL_POOLS.items() if name != default_pool}  # noqa: SLF001
        return governor

    @classmethod
    def _from_pool(cls, settings: Any, redis_client: Any, clock: Callable[[], float] | None, redis_prefix: str) -> "QoSGovernor":
        total_capacity = int(getattr(settings, "QOS_TOTAL_WEIGHT_CAPACITY", 32))
        reserved_p0 = int(getattr(settings, "QOS_RESERVED_P0_WEIGHT", 8))
        reserved_p1 = int(getattr(settings, "QOS_RESERVED_P1_WEIGHT", 8))
        lease_ttl = float(getattr(settings, "QOS_LEASE_TTL_SECONDS", 60))
        inflation_factor = float(getattr(settings, "QOS_RTT_INFLATION_FACTOR", 2.5))
        failure_threshold = int(getattr(settings, "QOS_CIRCUIT_FAILURE_THRESHOLD", 5))
        recovery_seconds = float(getattr(settings, "QOS_CIRCUIT_RECOVERY_SECONDS", 30.0))

        idle_quota = max(1, total_capacity - reserved_p0 - reserved_p1)
        semaphore = WeightedLeaseSemaphore(
            total_capacity=total_capacity,
            reserved_p0=reserved_p0,
            reserved_p1=reserved_p1,
            lease_ttl_seconds=lease_ttl,
            redis_client=redis_client,
            redis_key=f"{redis_prefix}:leases",
            clock=clock or time.time,
            recovery_seconds=settings.QOS_REDIS_RECOVERY_SECONDS,
            require_redis=settings.REDIS_ENABLED,
        )
        aimd = WindowedMinRttAimd(
            initial_window=idle_quota,
            min_window=1,
            max_window=idle_quota,
            inflation_factor=inflation_factor,
            clock=clock or time.monotonic,
            redis_client=redis_client,
            redis_prefix=redis_prefix,
        )
        circuit_breaker = CompartmentCircuitBreaker(
            failure_threshold=failure_threshold,
            recovery_timeout_seconds=recovery_seconds,
            clock=clock or time.monotonic,
        )
        governor = cls(
            semaphore=semaphore,
            aimd=aimd,
            circuit_breaker=circuit_breaker,
            redis_client=redis_client,
            redis_prefix=redis_prefix,
        )
        governor._wall_clock = clock or time.time
        governor._day_hours = (settings.QOS_DAY_START_HOUR, settings.QOS_DAY_END_HOUR)
        start, end = governor._day_hours
        if not 0 <= start < end <= 24:
            raise ValueError("QoS 日间小时必须满足 0 <= start < end <= 24")
        governor._short_wait_seconds = max(0.0, settings.QOS_SHORT_WAIT_SECONDS)
        return governor

    def for_compartment(self, compartment: CircuitCompartment | str) -> "QoSGovernor":
        """Resolve the physical model pool for a compartment."""
        return self._compartment_pools.get(str(compartment).lower(), self)

    async def _bulk_quota(self) -> tuple[int, int]:
        now = self._wall_clock()
        if self._redis is not None:
            secs, micros = await self._redis.time()
            now = secs + micros / 1_000_000
        shanghai = datetime.fromtimestamp(now, ZoneInfo("Asia/Shanghai"))
        start, end = self._day_hours
        day = start <= shanghai.hour < end
        boundary = end if day else start
        seconds = (boundary * 3600 - shanghai.hour * 3600 - shanghai.minute * 60 - shanghai.second) % 86400
        return (self._day_bulk_quota if day else self._night_bulk_quota), max(1, seconds)

    async def bulk_deferral(self) -> QoSDeferred | None:
        """Report a blocked bulk channel and its earliest retry time."""
        if self._pause_bulk:
            return QoSDeferred("bulk_paused", 15)
        try:
            wait = await self.semaphore.recovery_wait()
            if wait:
                return QoSDeferred("pool_recovery", wait)
            cooldown = await self.aimd.cooldown_remaining()
            if cooldown:
                return QoSDeferred("pool_cooldown", max(1, math.ceil(cooldown)))
            quota, seconds = await self._bulk_quota()
            if quota == 0:
                return QoSDeferred("bulk_schedule", min(30, seconds))
        except QoSDeferred as exc:
            return exc
        except (RedisError, OSError):
            return QoSDeferred("redis_unavailable")
        return None

    def _maximum_weight(self, tier: QoSPriority) -> int:
        if tier == QoSPriority.P0_ONLINE:
            return self.semaphore.total_capacity
        if tier == QoSPriority.P1_FASTTRACK:
            return self.semaphore.total_capacity - self.semaphore.reserved_p0
        return min(self.semaphore.idle_quota, max(self._day_bulk_quota, self._night_bulk_quota))

    async def _acquire_bulk_atomic_redis(
        self,
        *,
        weight: int,
        lease_id: str | None = None,
        ttl_seconds: float | None = None,
    ) -> tuple[LeaseToken | None, QoSDeferred | None]:
        """单次 EVALSHA 原子执行 P2_BULK 恢复/冷却/分时段配额/AIMD 窗口与加权租约获取。"""
        if weight < 1:
            raise ValueError("weight 必须大于等于 1")
        if self._pause_bulk:
            return None, QoSDeferred("bulk_paused", 15)
        ttl = self.semaphore.lease_ttl_seconds if ttl_seconds is None else max(0.1, float(ttl_seconds))
        token_id = lease_id or uuid.uuid4().hex
        start_hour, end_hour = self._day_hours
        try:
            raw_res = await _eval_lua(
                self._redis,
                self._lua_shas,
                LUA_ACQUIRE_BULK_ATOMIC,
                4,
                self.semaphore.redis_key,
                self.semaphore._ready_key,  # noqa: SLF001
                self.aimd.cooldown_key,
                self.aimd.window_key,
                self.semaphore._recovery_seconds,  # noqa: SLF001
                ttl,
                token_id,
                weight,
                self.semaphore.total_capacity,
                self.semaphore.reserved_p0,
                self.semaphore.reserved_p1,
                self.aimd.max_window,
                self._day_bulk_quota,
                self._night_bulk_quota,
                start_hour,
                end_hour,
                _SHANGHAI_TZ_OFFSET_SECONDS,
            )
        except (RedisError, OSError) as exc:
            raise QoSDeferred("redis_unavailable") from exc

        tag = _decode_redis_str(raw_res[0])
        if tag == "DEFER":
            reason = _decode_redis_str(raw_res[1])
            retry_after = max(1, int(float(_decode_redis_str(raw_res[2]))))
            return None, QoSDeferred(reason, retry_after)
        if tag == "OK":
            expires_at = float(_decode_redis_str(raw_res[1]))
            member = _decode_redis_str(raw_res[2])
            return (
                LeaseToken(
                    lease_id=token_id,
                    priority=QoSPriority.P2_BULK,
                    weight=weight,
                    member=member,
                    expires_at=expires_at,
                ),
                None,
            )
        return None, None

    async def acquire(
        self,
        compartment: CircuitCompartment | str,
        priority: QoSPriority | str,
        weight: int = WEIGHT_TEXT_UNIT,
        lease_id: str | None = None,
        ttl_seconds: float | None = None,
    ) -> LeaseToken | None:
        """先校验目标舱位熔断态，再按优先级申请加权租约（P0_ONLINE 无视离线退避）。"""
        if self.circuit_breaker.get_state(compartment) == CircuitState.OPEN:
            return None

        tier = priority if isinstance(priority, QoSPriority) else QoSPriority(str(priority).strip().lower())
        if tier == QoSPriority.P2_BULK and self._redis is not None:
            token, deferred = await self._acquire_bulk_atomic_redis(
                weight=weight,
                lease_id=lease_id,
                ttl_seconds=ttl_seconds,
            )
            if deferred is not None or token is None:
                return None
            if not self.circuit_breaker.allow_request(compartment):
                await self.release(token)
                return None
            return token

        bulk_limit: int | None = None
        cooldown_key: str | None = None
        if tier == QoSPriority.P2_BULK:
            if await self.bulk_deferral() is not None:
                return None
            try:
                quota, _ = await self._bulk_quota()
                bulk_limit = min(await self.aimd.shared_window(), quota)
            except (RedisError, OSError) as exc:
                raise QoSDeferred("redis_unavailable") from exc
            cooldown_key = self.aimd.cooldown_key
        token = await self.semaphore.acquire(
            priority=tier,
            weight=weight,
            lease_id=lease_id,
            ttl_seconds=ttl_seconds,
            bulk_limit=bulk_limit,
            cooldown_key=cooldown_key,
        )
        if token is not None and not self.circuit_breaker.allow_request(compartment):
            await self.release(token)
            return None
        return token

    async def acquire_for_request(self, compartment: CircuitCompartment | str, priority: QoSPriority | str, weight: int) -> LeaseToken:
        """Acquire within the short wait budget or return a typed deferral."""
        tier = QoSPriority(str(priority))
        maximum = self._maximum_weight(tier)
        if weight > maximum:
            raise QoSWeightError(f"pool={self.redis_prefix}, priority={tier}, weight={weight}, maximum={maximum}")
        deadline = time.monotonic() + self._short_wait_seconds
        while True:
            if self.circuit_breaker.get_state(compartment) == CircuitState.OPEN:
                raise QoSDeferred("pool_circuit_open", math.ceil(self.circuit_breaker.recovery_timeout_seconds))
            if tier == QoSPriority.P2_BULK and self._redis is not None:
                token, deferred = await self._acquire_bulk_atomic_redis(weight=weight)
                if deferred is not None:
                    raise deferred
                if token is not None:
                    if not self.circuit_breaker.allow_request(compartment):
                        await self.release(token)
                    else:
                        return token
            else:
                if tier == QoSPriority.P2_BULK:
                    deferred = await self.bulk_deferral()
                    if deferred is not None:
                        raise deferred
                token = await self.acquire(compartment, tier, weight)
                if token is not None:
                    return token
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise QoSDeferred("pool_capacity")
            await asyncio.sleep(min(0.05, remaining))

    def dynamic_concurrency_limit(self, priority: QoSPriority | str, weight: int = WEIGHT_TEXT_UNIT) -> int:
        """按当前优先级权重上限与 AIMD 实时窗口计算本进程动态并发槽位数（无硬编码魔法常量）。"""
        tier = priority if isinstance(priority, QoSPriority) else QoSPriority(str(priority).strip().lower())
        unit_weight = max(1, int(weight))
        max_slots = max(1, self._maximum_weight(tier) // unit_weight)
        self.aimd._maybe_recover_after_idle()  # noqa: SLF001
        aimd_slots = max(1, int(self.aimd.current_window))
        return max(1, min(max_slots, aimd_slots))

    async def acquire_for_batch_work(
        self,
        compartment: CircuitCompartment | str,
        priority: QoSPriority | str,
        weight: int,
        *,
        max_wait_seconds: float | None = None,
    ) -> LeaseToken:
        """面向单文档内批处理扇出的背压式租约申请：池级阻塞立即拒绝，仅对短暂容量排队平滑等待。"""
        tier = priority if isinstance(priority, QoSPriority) else QoSPriority(str(priority).strip().lower())
        maximum = self._maximum_weight(tier)
        if weight > maximum:
            raise QoSWeightError(f"pool={self.redis_prefix}, priority={tier}, weight={weight}, maximum={maximum}")
        wait_budget = max(
            self._short_wait_seconds,
            float(self.semaphore.lease_ttl_seconds) if max_wait_seconds is None else float(max_wait_seconds),
        )
        deadline = time.monotonic() + wait_budget
        sleep_seconds = 0.02
        while True:
            if self.circuit_breaker.get_state(compartment) == CircuitState.OPEN:
                raise QoSDeferred("pool_circuit_open", math.ceil(self.circuit_breaker.recovery_timeout_seconds))
            if tier == QoSPriority.P2_BULK and self._redis is not None:
                token, deferred = await self._acquire_bulk_atomic_redis(weight=weight)
                if deferred is not None:
                    raise deferred
                if token is not None:
                    if not self.circuit_breaker.allow_request(compartment):
                        await self.release(token)
                    else:
                        return token
            else:
                if tier == QoSPriority.P2_BULK:
                    deferred = await self.bulk_deferral()
                    if deferred is not None:
                        raise deferred
                token = await self.acquire(compartment, tier, weight)
                if token is not None:
                    return token
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise QoSDeferred("pool_capacity")
            await asyncio.sleep(min(sleep_seconds, remaining))
            sleep_seconds = min(0.1, sleep_seconds * 1.25)

    async def prime_recovery_windows(self) -> None:
        """在应用启动期预热所有模型池的 Redis 恢复窗口键，避免首个真实请求触发冷启动延迟。"""
        if self._redis is None:
            return
        seen: set[int] = set()
        pools: list[QoSGovernor] = []
        for pool in (self, *self._compartment_pools.values()):
            pool_id = id(pool)
            if pool_id not in seen:
                seen.add(pool_id)
                pools.append(pool)
        for pool in pools:
            if pool._redis is None:  # noqa: SLF001
                continue
            try:
                await pool.semaphore.recovery_wait()
            except (QoSDeferred, RedisError, OSError) as exc:
                logger.warning("模型池恢复窗口预热失败（已降级跳过）: pool={}, err={}", pool.redis_prefix, exc)

    async def _release_and_record_window_redis(self, member: str, *, inflated: bool | None = None) -> bool:
        """单次 EVALSHA 原子释放租约并按当前 AIMD 膨胀态更新共享窗口。"""
        inflated_flag = self.aimd.is_compartment_inflated() if inflated is None else bool(inflated)
        try:
            raw_res = await _eval_lua(
                self._redis,
                self._lua_shas,
                LUA_RELEASE_AND_RECORD_WINDOW,
                3,
                self.semaphore.redis_key,
                self.aimd.window_key,
                self.aimd.cooldown_key,
                member,
                self.aimd.max_window,
                int(inflated_flag),
                self.aimd.min_window,
                self.aimd.multiplicative_decrease,
                self.aimd.additive_increase,
                self.aimd.window_idle_ttl_seconds,
            )
            return int(raw_res[0]) > 0
        except (RedisError, OSError) as exc:
            logger.warning(
                "模型租约释放与 AIMD 更新失败，回退纯租约释放: pool={}, err={}",
                self.redis_prefix,
                exc,
            )
            return await self.semaphore.release(member)

    async def release_and_record_success(
        self,
        token: LeaseToken | str,
        compartment: CircuitCompartment | str,
        rtt_seconds: float,
    ) -> bool:
        """单次 EVALSHA 原子释放租约并记录成功 RTT 窗口（Redis 关闭时等价走内存路径）。"""
        self.circuit_breaker.record_success(compartment)
        self.aimd.record_success(rtt_seconds, compartment=compartment)
        member = token.member if isinstance(token, LeaseToken) else str(token)
        if self._redis is None:
            return await self.semaphore.release(member)
        return await self._release_and_record_window_redis(
            member,
            inflated=self.aimd.is_compartment_inflated(compartment),
        )

    @asynccontextmanager
    async def active_request(self, token: LeaseToken) -> AsyncIterator[None]:
        """Keep the lease renewed until the request exits; coalesces release + record_success into 1 EVALSHA."""
        curr_task = asyncio.current_task()
        entry_cancelling = curr_task.cancelling() if curr_task is not None else 0
        heartbeat = asyncio.create_task(self.semaphore.renew_while_active(token))
        ctx_state: dict[str, Any] = {"governor": self, "recorded": False, "inflated": False}
        ctx_token = _ACTIVE_REQUEST_SUCCESS.set(ctx_state)
        try:
            yield
        finally:
            _ACTIVE_REQUEST_SUCCESS.reset(ctx_token)
            cleanup_cancelled: asyncio.CancelledError | None = None

            async def _stop_heartbeat() -> None:
                heartbeat.cancel()
                with contextlib.suppress(BaseException):
                    await heartbeat

            hb_stop = asyncio.create_task(_stop_heartbeat())
            while not hb_stop.done():
                try:
                    await asyncio.shield(hb_stop)
                except asyncio.CancelledError as cancel_exc:
                    cleanup_cancelled = cancel_exc
                except Exception:  # noqa: BLE001
                    break
            if not hb_stop.cancelled():
                with contextlib.suppress(Exception):
                    hb_stop.result()

            if ctx_state["recorded"] and self._redis is not None:
                release_task = asyncio.create_task(
                    self._release_and_record_window_redis(
                        token.member,
                        inflated=ctx_state.get("inflated"),
                    ),
                )
            else:
                release_task = asyncio.create_task(self.release(token))

            while not release_task.done():
                try:
                    await asyncio.shield(release_task)
                except asyncio.CancelledError as cancel_exc:
                    cleanup_cancelled = cancel_exc
                except Exception:  # noqa: BLE001
                    break
            if not release_task.cancelled():
                with contextlib.suppress(Exception):
                    release_task.result()

            if cleanup_cancelled is not None:
                raise cleanup_cancelled
            if curr_task is not None and curr_task.cancelling() > entry_cancelling:
                await asyncio.sleep(0)

    async def release(self, token: LeaseToken | str) -> bool:
        """释放由本治理器签发的算力租约。"""
        return await self.semaphore.release(token)

    def record_success(self, compartment: CircuitCompartment | str, rtt_seconds: float | None = None) -> None:
        """记录成功调用并更新熔断状态与 RTT AIMD 窗口。"""
        self.circuit_breaker.record_success(compartment)
        if rtt_seconds is not None:
            self.aimd.record_success(rtt_seconds, compartment=compartment)

    async def record_success_async(self, compartment: CircuitCompartment | str, rtt_seconds: float) -> None:
        """Record successful model execution and update pool capacity."""
        self.circuit_breaker.record_success(compartment)
        ctx_state = _ACTIVE_REQUEST_SUCCESS.get()
        if self._redis is not None and ctx_state is not None and ctx_state.get("governor") is self:
            self.aimd.record_success(rtt_seconds, compartment=compartment)
            ctx_state["recorded"] = True
            ctx_state["inflated"] = self.aimd.is_compartment_inflated(compartment)
            return
        try:
            await self.aimd.record_success_async(rtt_seconds, compartment=compartment)
        except (RedisError, OSError):
            logger.warning("模型池 AIMD 更新失败: {}", self.redis_prefix)

    def record_failure(self, compartment: CircuitCompartment | str, status_code: int | None = None) -> None:
        """记录失败调用；遇 429/503 时联动触发全局离线退避冷却。"""
        self.circuit_breaker.record_failure(compartment)
        if status_code in THROTTLE_STATUS_CODES:
            self.aimd.record_throttle(status_code=status_code)

    async def record_failure_async(self, compartment: CircuitCompartment | str, status_code: int | None = None) -> bool:
        """异步记录失败调用；遇 429/503 时通过分布式节流锁触发全局离线退避冷却。"""
        if status_code in THROTTLE_STATUS_CODES:
            try:
                return await self.aimd.record_throttle_async(status_code=status_code)
            except (RedisError, OSError):
                logger.warning("模型池限流状态登记失败: {}", self.redis_prefix)
                return False
        self.circuit_breaker.record_failure(compartment)
        return False

    def snapshot_metrics(self) -> dict[str, Any]:
        """输出可供管理端点与监控台消费的 JSON 可序列化指标快照。"""
        return {
            "semaphore": self.semaphore.snapshot(),
            "aimd": self.aimd.snapshot(),
            "circuits": self.circuit_breaker.snapshot(),
            "runtime_policy": self.runtime_policy_snapshot(),
        }

    async def snapshot_metrics_async(self) -> dict[str, Any]:
        """异步输出包含集群级 Redis 租约水位与全局冷却状态的 JSON 可序列化指标快照。"""
        aimd_snapshot = self.aimd.snapshot()
        in_cooldown = await self.aimd.is_in_cooldown_async()
        aimd_snapshot["in_cooldown"] = in_cooldown
        quota, _ = await self._bulk_quota()
        deferred = await self.bulk_deferral()
        shared_window = await self.aimd.shared_window()
        aimd_snapshot["current_window"] = shared_window
        aimd_snapshot["effective_bulk_limit"] = 0 if deferred else min(self.semaphore.idle_quota, quota, shared_window)
        aimd_snapshot["cooldown_remaining_seconds"] = await self.aimd.cooldown_remaining()
        aimd_snapshot["deferral_reason"] = deferred.reason if deferred else None
        return {
            "semaphore": await self.semaphore.snapshot_async(),
            "aimd": aimd_snapshot,
            "circuits": self.circuit_breaker.snapshot(),
            "runtime_policy": self.runtime_policy_snapshot(),
        }


class AdaptiveConcurrencyGate:
    """基于实时 AIMD/QoS 窗口的动态背压并发闸门（随 RTT 膨胀自动收缩、空闲自动扩张，禁止硬编码常量信号量）。"""

    def __init__(self, limit_fn: Callable[[], int]) -> None:
        """绑定实时并发上限回调并初始化条件变量。"""
        self._limit_fn = limit_fn
        self._inflight = 0
        self._cond = asyncio.Condition()

    @property
    def inflight(self) -> int:
        """返回当前在途并发数。"""
        return self._inflight

    def current_limit(self) -> int:
        """实时读取当前动态并发上限（最小为 1）。"""
        return max(1, int(self._limit_fn()))

    @asynccontextmanager
    async def slot(self) -> AsyncIterator[None]:
        """按实时动态窗口等待并占用一个在途槽位，释放时唤醒等待者重新评估窗口。"""
        async with self._cond:
            while self._inflight >= self.current_limit():
                await self._cond.wait()
            self._inflight += 1
        try:
            yield
        finally:
            async with self._cond:
                self._inflight = max(0, self._inflight - 1)
                self._cond.notify_all()
