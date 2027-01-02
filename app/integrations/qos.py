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
from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime
from typing import Any
from zoneinfo import ZoneInfo

from loguru import logger
from redis.exceptions import RedisError

from app.core.custom_exception import QoSDeferred, QoSWeightError
from app.core.enums import CircuitCompartment, CircuitState, QoSPriority
from app.utils.deadline import RequestDeadline

WEIGHT_VLM_PAGE = 3
WEIGHT_VLM_ELEMENT = 2
WEIGHT_TEXT_UNIT = 1
RERANK_WORKLOAD_ALPHA = 1.0
RERANK_WORKLOAD_BETA = 1.0 / 512.0
_RERANK_MICRO_BATCH_SIZE = 8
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
redis.call('SET', KEYS[4], math.max(tonumber(ARGV[4]), math.floor(window * tonumber(ARGV[5]))))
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
    redis.call('SET', KEYS[1], window)
end
return window
"""

LUA_RELEASE_LEASE = """
local key = KEYS[1]
local member = ARGV[1]
return redis.call('ZREM', key, member)
"""

LUA_RECORD_RERANK_LATENCY = """
local key = KEYS[1]
local sample = ARGV[1]
local max_len = tonumber(ARGV[2])
local ttl_seconds = tonumber(ARGV[3])
local reset_bucket = ARGV[4]
if reset_bucket == '1' then
    redis.call('DEL', key)
end
redis.call('LPUSH', key, sample)
redis.call('LTRIM', key, 0, max_len - 1)
redis.call('EXPIRE', key, ttl_seconds)
return redis.call('LRANGE', key, 0, max_len - 1)
"""

LUA_LOAD_RERANK_LATENCY = """
local key = KEYS[1]
local max_len = tonumber(ARGV[1])
local items = redis.call('LRANGE', key, 0, max_len - 1)
local pttl = redis.call('PTTL', key)
return {pttl, items}
"""


def compute_rerank_workload(
    model_name: str,
    pair_token_lengths: Sequence[int],
    *,
    alpha: float = RERANK_WORKLOAD_ALPHA,
    beta: float = RERANK_WORKLOAD_BETA,
    micro_batch_size: int = _RERANK_MICRO_BATCH_SIZE,
) -> tuple[tuple[str, str, str], float]:
    """计算精排批次工作量分桶 ``(model_name, cand_bucket, len_bucket)`` 与工作量得分 ``W``。

    按固定微批填充公式 ``W = sum_b n_b * (alpha * L_b + beta * L_b^2)`` 计量批次计算量。
    """
    norm_model = (model_name or "").strip().lower() or "default"
    lengths = [max(1, int(length)) for length in pair_token_lengths]
    cand_count = len(lengths)
    if cand_count == 0:
        return ((norm_model, "c0", "l0"), 0.0)

    if cand_count <= 8:
        cand_bucket = "c8"
    elif cand_count <= 16:
        cand_bucket = "c16"
    elif cand_count <= 24:
        cand_bucket = "c24"
    elif cand_count <= 40:
        cand_bucket = "c40"
    else:
        cand_bucket = "c64"

    max_len = max(lengths)
    if max_len <= 128:
        len_bucket = "l128"
    elif max_len <= 256:
        len_bucket = "l256"
    elif max_len <= 384:
        len_bucket = "l384"
    elif max_len <= 512:
        len_bucket = "l512"
    else:
        len_bucket = "l1024"

    ordered = sorted(lengths, reverse=True)
    batch_cap = max(1, int(micro_batch_size))
    workload = 0.0
    for start in range(0, cand_count, batch_cap):
        batch = ordered[start : start + batch_cap]
        n_b = len(batch)
        l_b = float(batch[0])
        workload += n_b * (alpha * l_b + beta * (l_b * l_b))

    return ((norm_model, cand_bucket, len_bucket), round(workload, 3))


@dataclass(frozen=True, slots=True)
class RerankAdmissionDecision:
    """精排工作量分桶事前准入判定结果。"""

    admitted: bool
    predicted_ms: float | None
    is_cold_start: bool
    reason: str | None = None
    is_probe: bool = False


class RerankAdmissionController:
    """方案 B 固定窗口工作量分桶尾延迟预测与事前准入控制器（纳入右删失超时样本，冷启动可探测防死锁）。"""

    def __init__(
        self,
        *,
        sample_window_size: int = 32,
        quantile: float = 0.90,
        probe_min_budget_ms: float = 150.0,
        stale_recovery_seconds: float = 30.0,
        local_cache_ttl_seconds: float = 2.0,
        redis_key_ttl_seconds: int = 3600,
        clock: Callable[[], float] = time.monotonic,
        redis_client: Any | None = None,
        redis_prefix: str = "loom_rag:qos",
    ) -> None:
        """初始化分桶样本窗、尾延迟分位、冷启动探测阈值与可选 Redis 共享状态。"""
        self.sample_window_size = max(1, int(sample_window_size))
        self.quantile = min(0.99, max(0.5, float(quantile)))
        self.probe_min_budget_ms = max(1.0, float(probe_min_budget_ms))
        self.stale_recovery_seconds = max(1.0, float(stale_recovery_seconds))
        self.local_cache_ttl_seconds = max(0.05, float(local_cache_ttl_seconds))
        self.redis_key_ttl_seconds = max(60, int(redis_key_ttl_seconds))
        self._clock = clock
        self._redis = redis_client
        self.redis_prefix = redis_prefix
        self._local_samples: dict[str, deque[float]] = {}
        self._last_updated: dict[str, float] = {}
        self._last_probe_at: dict[str, float] = {}
        self._redis_cache: dict[str, tuple[float, list[float]]] = {}

    @staticmethod
    def normalize_bucket_key(bucket: tuple[str, str, str] | str) -> str:
        """将工作量分桶三元组或字符串规整为稳定存储键。"""
        if isinstance(bucket, tuple):
            return "|".join(str(part).strip().lower() for part in bucket)
        return str(bucket).strip().lower() or "default|c0|l0"

    def _redis_key(self, bucket_key: str) -> str:
        """返回分桶样本在 Redis 中的键名。"""
        return f"{self.redis_prefix}:rerank_lat:{bucket_key}"

    def _compute_quantile(self, samples: Sequence[float]) -> float:
        """基于有界样本计算指定上分位尾延迟（默认 P90）。"""
        ordered = sorted(samples)
        idx = min(len(ordered) - 1, max(0, math.ceil(self.quantile * len(ordered)) - 1))
        return float(ordered[idx])

    @staticmethod
    def _parse_raw_samples(raw_items: Sequence[Any]) -> list[float]:
        """解析 Redis 返回的原始样本列表并过滤非法值。"""
        parsed: list[float] = []
        for raw in raw_items:
            text = raw.decode("utf-8") if isinstance(raw, bytes) else str(raw)
            try:
                val = float(text)
            except ValueError:
                continue
            if math.isfinite(val) and val > 0.0:
                parsed.append(val)
        return parsed

    def record_observation(
        self,
        bucket: tuple[str, str, str] | str,
        latency_ms: float,
        *,
        is_timeout: bool = False,
        timeout_budget_ms: float | None = None,
        reset_bucket: bool = False,
    ) -> float:
        """记录一次精排实测延迟；超时时以 ``max(elapsed_ms, B_timeout_ms)`` 作为右删失样本入桶。

        当 ``reset_bucket=True`` 且为非超时健康观测（陈旧恢复探测成功）时，清空该桶历史陈旧样本并以本次观测重建滑窗。
        """
        key = self.normalize_bucket_key(bucket)
        observed_ms = max(float(latency_ms), float(timeout_budget_ms or 0.0), 0.1) if is_timeout else max(0.1, float(latency_ms))
        if reset_bucket and not is_timeout:
            self._local_samples[key] = deque([observed_ms], maxlen=self.sample_window_size)
            self._last_probe_at.pop(key, None)
        else:
            samples = self._local_samples.get(key)
            if samples is None:
                samples = deque(maxlen=self.sample_window_size)
                self._local_samples[key] = samples
            samples.append(observed_ms)
        now = float(self._clock())
        self._last_updated[key] = now
        self._redis_cache.pop(key, None)
        return observed_ms

    async def record_observation_async(
        self,
        bucket: tuple[str, str, str] | str,
        latency_ms: float,
        *,
        is_timeout: bool = False,
        timeout_budget_ms: float | None = None,
        reset_bucket: bool = False,
    ) -> float:
        """异步记录精排延迟样本，并在 Redis 可用时同步更新共享分桶窗与本地镜像。"""
        effective_reset = bool(reset_bucket and not is_timeout)
        observed_ms = self.record_observation(
            bucket,
            latency_ms,
            is_timeout=is_timeout,
            timeout_budget_ms=timeout_budget_ms,
            reset_bucket=effective_reset,
        )
        if self._redis is None:
            return observed_ms
        key = self.normalize_bucket_key(bucket)
        try:
            raw_list = await self._redis.eval(
                LUA_RECORD_RERANK_LATENCY,
                1,
                self._redis_key(key),
                f"{observed_ms:.3f}",
                self.sample_window_size,
                self.redis_key_ttl_seconds,
                "1" if effective_reset else "0",
            )
            if isinstance(raw_list, list):
                parsed = self._parse_raw_samples(raw_list)
                self._redis_cache[key] = (float(self._clock()), parsed)
                if parsed:
                    self._local_samples[key] = deque(reversed(parsed), maxlen=self.sample_window_size)
        except (RedisError, OSError):
            logger.warning("精排分桶样本写入 Redis 失败，保留进程本地样本: {}", key)
        return observed_ms

    async def _load_samples_async(self, key: str) -> list[float]:
        """优先读取 Redis 短期缓存或共享分桶样本及真实桶龄（通过 PTTL 反推），并同步刷新本地镜像。"""
        if self._redis is None:
            local = self._local_samples.get(key)
            return list(local) if local else []

        now = float(self._clock())
        cached = self._redis_cache.get(key)
        if cached is not None and (now - cached[0]) < self.local_cache_ttl_seconds:
            return list(cached[1])
        try:
            raw_res = await self._redis.eval(
                LUA_LOAD_RERANK_LATENCY,
                1,
                self._redis_key(key),
                self.sample_window_size,
            )
            pttl_ms = -2
            raw_list: Any = []
            if isinstance(raw_res, (list, tuple)) and len(raw_res) == 2:
                try:
                    pttl_ms = int(raw_res[0])
                except (TypeError, ValueError):
                    pttl_ms = -2
                raw_list = raw_res[1]
            parsed = self._parse_raw_samples(raw_list) if isinstance(raw_list, list) else []
            self._redis_cache[key] = (now, parsed)
            if parsed:
                self._local_samples[key] = deque(reversed(parsed), maxlen=self.sample_window_size)
                if pttl_ms > 0:
                    age_seconds = max(0.0, float(self.redis_key_ttl_seconds) - float(pttl_ms) / 1000.0)
                    self._last_updated[key] = now - age_seconds
                elif pttl_ms == -1:
                    self._last_updated.setdefault(key, now)
                return parsed
        except (RedisError, OSError):
            logger.warning("精排分桶样本读取 Redis 失败，回退进程本地样本: {}", key)
        local = self._local_samples.get(key)
        return list(local) if local else []

    def _evaluate_samples(
        self,
        key: str,
        samples: list[float],
        *,
        workload_score: float,
        remaining_budget_ms: float,
    ) -> RerankAdmissionDecision:
        """结合分桶尾延迟预测与冷启动有界探测规则给出事前准入结论。"""
        if remaining_budget_ms <= 0.0:
            return RerankAdmissionDecision(
                admitted=False,
                predicted_ms=None,
                is_cold_start=not samples,
                reason="deadline_exhausted",
            )

        if not samples:
            prior_ms = round(max(20.0, min(600.0, 20.0 + max(0.0, float(workload_score)) * 0.01)), 3)
            if remaining_budget_ms >= self.probe_min_budget_ms or prior_ms <= remaining_budget_ms:
                return RerankAdmissionDecision(
                    admitted=True,
                    predicted_ms=prior_ms,
                    is_cold_start=True,
                    reason=None,
                    is_probe=True,
                )
            return RerankAdmissionDecision(
                admitted=False,
                predicted_ms=prior_ms,
                is_cold_start=True,
                reason="capacity_rejected",
                is_probe=False,
            )

        predicted_ms = round(self._compute_quantile(samples), 3)
        if predicted_ms <= remaining_budget_ms:
            return RerankAdmissionDecision(
                admitted=True,
                predicted_ms=predicted_ms,
                is_cold_start=False,
                reason=None,
            )

        now = float(self._clock())
        last_ts = self._last_updated.get(key)
        last_probe = self._last_probe_at.get(key, -math.inf)
        if (
            last_ts is not None
            and (now - last_ts) >= self.stale_recovery_seconds
            and (now - last_probe) >= self.stale_recovery_seconds
            and remaining_budget_ms >= self.probe_min_budget_ms
        ):
            self._last_probe_at[key] = now
            return RerankAdmissionDecision(
                admitted=True,
                predicted_ms=predicted_ms,
                is_cold_start=False,
                reason=None,
                is_probe=True,
            )

        return RerankAdmissionDecision(
            admitted=False,
            predicted_ms=predicted_ms,
            is_cold_start=False,
            reason="capacity_rejected",
        )

    async def evaluate_async(
        self,
        bucket: tuple[str, str, str] | str,
        *,
        workload_score: float,
        remaining_budget_ms: float,
    ) -> RerankAdmissionDecision:
        """基于共享 Redis 缓存或本地分桶样本异步评估精排请求是否允许准入。"""
        key = self.normalize_bucket_key(bucket)
        samples = await self._load_samples_async(key)
        return self._evaluate_samples(
            key,
            samples,
            workload_score=workload_score,
            remaining_budget_ms=remaining_budget_ms,
        )

    def snapshot(self) -> dict[str, Any]:
        """导出精排分桶尾延迟预测观测快照。"""
        buckets: dict[str, dict[str, Any]] = {}
        for key, samples in self._local_samples.items():
            if not samples:
                continue
            buckets[key] = {
                "sample_count": len(samples),
                "p90_ms": round(self._compute_quantile(samples), 3),
            }
        return {
            "sample_window_size": self.sample_window_size,
            "quantile": self.quantile,
            "probe_min_budget_ms": self.probe_min_budget_ms,
            "buckets": buckets,
        }

    async def snapshot_async(self) -> dict[str, Any]:
        """异步导出包含 Redis 跨进程共享分桶的尾延迟预测观测快照。"""
        if self._redis is not None and hasattr(self._redis, "scan_iter"):
            prefix = f"{self.redis_prefix}:rerank_lat:"
            try:
                async for raw_key in self._redis.scan_iter(match=f"{prefix}*"):
                    key_text = raw_key.decode("utf-8") if isinstance(raw_key, bytes) else str(raw_key)
                    if key_text.startswith(prefix):
                        bucket_key = key_text[len(prefix) :]
                        if bucket_key:
                            await self._load_samples_async(bucket_key)
            except (RedisError, OSError):
                logger.warning("扫描 Redis 精排共享分桶快照失败，回退本地镜像")
        return self.snapshot()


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
                    await self._redis.eval(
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
        """主动释放已持有的加权租约。"""
        member = token.member if isinstance(token, LeaseToken) else str(token)
        if self._redis is not None:
            try:
                removed = await self._redis.eval(LUA_RELEASE_LEASE, 1, self.redis_key, member)
            except (RedisError, OSError):
                logger.warning("模型租约释放失败，将等待过期: {}", self.redis_key)
                return False
            return int(removed) > 0
        return self._memory_leases.pop(member, None) is not None

    async def recovery_wait(self) -> int:
        """Return the remaining Redis recovery interval."""
        if self._redis is None:
            if self._require_redis:
                raise QoSDeferred("redis_unavailable")
            return 0
        try:
            return int(await self._redis.eval(LUA_POOL_WAIT, 2, self.redis_key, self._ready_key, self._recovery_seconds))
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
                renewed = await self._redis.eval(LUA_RENEW_LEASE, 1, self.redis_key, token.member, ttl)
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

        members = await self._redis.eval(LUA_LIST_LEASES, 1, self.redis_key)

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
        self.base_rtt: float | None = None
        self.ewma_rtt: float | None = None
        self._backoff_level: int = 0
        self._cooldown_until: float = 0.0
        self._throttle_lock_until: float = 0.0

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
            return self.current_window
        raw = await self._redis.get(self.window_key)
        return min(self.max_window, int(raw)) if raw is not None else self.max_window

    def effective_bulk_limit(self) -> int:
        """返回当前允许 P2_BULK 使用的动态并发窗口上限。"""
        if self.is_in_cooldown():
            return 0
        return self.current_window

    def record_success(self, rtt_seconds: float) -> int:
        """记录一次成功请求延迟并按 Min-RTT AIMD 规则调节离线并发窗口。"""
        sample = max(0.0001, float(rtt_seconds))
        self._samples.append(sample)
        self.base_rtt = min(self._samples)
        if self.ewma_rtt is None:
            self.ewma_rtt = sample
        else:
            self.ewma_rtt = self.ewma_alpha * sample + (1.0 - self.ewma_alpha) * self.ewma_rtt

        if not self.is_in_cooldown():
            self._backoff_level = 0

        if self.base_rtt > 0 and self.ewma_rtt > self.inflation_factor * self.base_rtt:
            shrunk = int(self.current_window * self.multiplicative_decrease)
            self.current_window = max(self.min_window, shrunk)
        elif not self.is_in_cooldown():
            self.current_window = min(self.max_window, self.current_window + self.additive_increase)
        return self.current_window

    def record_throttle(self, status_code: int = 429) -> float:
        """记录 429/503 限流事件，在 3 秒节流锁保护下触发指数退避冷却。"""
        now_ts = float(self._clock())
        if now_ts < self._throttle_lock_until:
            return max(0.0, self._cooldown_until - now_ts)

        self._backoff_level += 1
        cooldown = min(
            self.max_cooldown_seconds,
            self.throttle_lock_seconds * (2 ** (self._backoff_level - 1)),
        )
        self._throttle_lock_until = now_ts + self.throttle_lock_seconds
        self._cooldown_until = now_ts + cooldown
        self.current_window = max(self.min_window, int(self.current_window * self.multiplicative_decrease))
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

        cooldown_ms = await self._redis.eval(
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
        )
        if cooldown_ms:
            logger.warning("模型池限流冷却: pool={}, status={}, seconds={}", self.redis_prefix, status_code, cooldown_ms / 1000)
        return bool(cooldown_ms)

    async def record_success_async(self, rtt_seconds: float) -> None:
        """Apply the measured RTT to the shared window."""
        self.record_success(rtt_seconds)
        if self._redis is not None:
            inflated = bool(self.base_rtt and self.ewma_rtt and self.ewma_rtt > self.inflation_factor * self.base_rtt)
            await self._redis.eval(
                LUA_RECORD_WINDOW,
                2,
                self.window_key,
                self.cooldown_key,
                self.max_window,
                int(inflated),
                self.min_window,
                self.multiplicative_decrease,
                self.additive_increase,
            )

    def snapshot(self) -> dict[str, Any]:
        """返回当前 RTT 与 AIMD 窗口观测快照。"""
        now_ts = float(self._clock())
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

    def release_half_open_probe(self, compartment: CircuitCompartment | str) -> None:
        """在半开探测请求因截止时间耗尽未发出前归还探测槽位，避免半开态永久锁死。"""
        bucket = self._buckets[self._coerce_compartment(compartment)]
        if bucket.state == CircuitState.HALF_OPEN:
            bucket.half_open_in_flight = False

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
        clock: Callable[[], float] | None = None,
    ) -> None:
        """装配反压、熔断与方案 B 精排准入组件及可选的跨实例 Redis 客户端。"""
        self.semaphore = semaphore
        self.aimd = aimd
        self.circuit_breaker = circuit_breaker
        self._redis = redis_client
        self.redis_prefix = redis_prefix
        self._day_bulk_quota = semaphore.idle_quota
        self._night_bulk_quota = semaphore.idle_quota
        self._pause_bulk: bool = False
        self._wall_clock: Callable[[], float] = clock or time.time
        self._mono_clock: Callable[[], float] = clock or time.monotonic
        self._day_hours = (8, 20)
        self._short_wait_seconds = 0.25
        self._compartment_pools: dict[str, QoSGovernor] = {}
        self.rerank_admission = RerankAdmissionController(
            clock=self._mono_clock,
            redis_client=redis_client,
            redis_prefix=redis_prefix,
        )

    def update_runtime_policy(
        self,
        *,
        day_bulk_quota: int | None = None,
        night_bulk_quota: int | None = None,
        pause_bulk: bool | None = None,
    ) -> dict[str, Any]:
        """动态更新当前实例的后台批量限流配额与暂停策略。"""
        if day_bulk_quota is not None:
            self._day_bulk_quota = max(0, int(day_bulk_quota))
        if night_bulk_quota is not None:
            self._night_bulk_quota = max(0, int(night_bulk_quota))
        if pause_bulk is not None:
            self._pause_bulk = bool(pause_bulk)
        for pool in self._compartment_pools.values():
            pool.update_runtime_policy(day_bulk_quota=day_bulk_quota, night_bulk_quota=night_bulk_quota, pause_bulk=pause_bulk)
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
            clock=clock,
        )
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

    async def acquire_for_request(
        self,
        compartment: CircuitCompartment | str,
        priority: QoSPriority | str,
        weight: int,
        *,
        max_wait_seconds: float | None = None,
        request_deadline: RequestDeadline | None = None,
        reserve_ms: float = 0.0,
    ) -> LeaseToken:
        """在收敛后的短等待预算内申请租约；获租后二次复核剩余预算，不足则立即释放并拒绝。"""
        tier = QoSPriority(str(priority))
        maximum = self._maximum_weight(tier)
        if weight > maximum:
            raise QoSWeightError(f"pool={self.redis_prefix}, priority={tier}, weight={weight}, maximum={maximum}")

        if max_wait_seconds is not None and float(max_wait_seconds) <= 0.0:
            raise QoSDeferred("deadline_exhausted")
        if request_deadline is not None and request_deadline.is_exhausted(reserve_ms=reserve_ms):
            raise QoSDeferred("deadline_exhausted")

        now = float(self._mono_clock())
        wait_cap = self._short_wait_seconds
        overall_deadline: float | None = None
        if max_wait_seconds is not None:
            bounded_wait = float(max_wait_seconds)
            wait_cap = min(wait_cap, bounded_wait)
            overall_deadline = now + bounded_wait
        if request_deadline is not None:
            wait_cap = min(wait_cap, request_deadline.remaining_seconds(reserve_ms=reserve_ms))

        wait_deadline = now + wait_cap
        while True:
            if tier == QoSPriority.P2_BULK:
                deferred = await self.bulk_deferral()
                if deferred is not None:
                    raise deferred
            if self.circuit_breaker.get_state(compartment) == CircuitState.OPEN:
                raise QoSDeferred("pool_circuit_open", math.ceil(self.circuit_breaker.recovery_timeout_seconds))
            if request_deadline is not None and request_deadline.is_exhausted(reserve_ms=reserve_ms):
                raise QoSDeferred("deadline_exhausted")
            token = await self.acquire(compartment, tier, weight)
            if token is not None:
                post_now = float(self._mono_clock())
                budget_gone = (overall_deadline is not None and post_now >= overall_deadline) or (
                    request_deadline is not None and request_deadline.is_exhausted(reserve_ms=reserve_ms)
                )
                if budget_gone:
                    self.circuit_breaker.release_half_open_probe(compartment)
                    await self.release(token)
                    raise QoSDeferred("deadline_exhausted")
                return token
            remaining = wait_deadline - float(self._mono_clock())
            if remaining <= 0.0:
                if request_deadline is not None and request_deadline.is_exhausted(reserve_ms=reserve_ms):
                    raise QoSDeferred("deadline_exhausted")
                raise QoSDeferred("pool_capacity")
            await asyncio.sleep(min(0.05, remaining))

    async def evaluate_rerank_admission_async(
        self,
        bucket: tuple[str, str, str] | str,
        *,
        workload_score: float,
        remaining_budget_ms: float,
    ) -> RerankAdmissionDecision:
        """执行方案 B 精排事前准入判定（熔断态 + 剩余预算 + 分桶 P90 尾延迟）。"""
        if self.circuit_breaker.get_state(CircuitCompartment.RERANKER) == CircuitState.OPEN:
            return RerankAdmissionDecision(
                admitted=False,
                predicted_ms=None,
                is_cold_start=False,
                reason="circuit_open",
            )
        return await self.rerank_admission.evaluate_async(
            bucket,
            workload_score=workload_score,
            remaining_budget_ms=remaining_budget_ms,
        )

    async def record_rerank_observation_async(
        self,
        bucket: tuple[str, str, str] | str,
        latency_ms: float,
        *,
        is_timeout: bool = False,
        timeout_budget_ms: float | None = None,
        reset_bucket: bool = False,
    ) -> float:
        """异步登记一次精排实测或右删失超时观测样本。"""
        return await self.rerank_admission.record_observation_async(
            bucket,
            latency_ms,
            is_timeout=is_timeout,
            timeout_budget_ms=timeout_budget_ms,
            reset_bucket=reset_bucket,
        )

    @asynccontextmanager
    async def active_request(
        self,
        token: LeaseToken,
        compartment: CircuitCompartment | str | None = None,
    ) -> AsyncIterator[None]:
        """Keep the lease renewed until the request exits and release any unfinished half-open probe."""
        heartbeat = asyncio.create_task(self.semaphore.renew_while_active(token))
        try:
            yield
        finally:
            if compartment is not None:
                self.circuit_breaker.release_half_open_probe(compartment)
            heartbeat.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await heartbeat
            await self.release(token)

    async def release(self, token: LeaseToken | str) -> bool:
        """释放由本治理器签发的算力租约。"""
        return await self.semaphore.release(token)

    def record_success(self, compartment: CircuitCompartment | str, rtt_seconds: float | None = None) -> None:
        """记录成功调用并更新熔断状态与 RTT AIMD 窗口。"""
        self.circuit_breaker.record_success(compartment)
        if rtt_seconds is not None:
            self.aimd.record_success(rtt_seconds)

    async def record_success_async(self, compartment: CircuitCompartment | str, rtt_seconds: float) -> None:
        """Record successful model execution and update pool capacity."""
        self.circuit_breaker.record_success(compartment)
        try:
            await self.aimd.record_success_async(rtt_seconds)
        except (RedisError, OSError):
            logger.warning("模型池 AIMD 更新失败: {}", self.redis_prefix)

    def record_failure(self, compartment: CircuitCompartment | str, status_code: int | None = None) -> None:
        """记录失败调用；遇 429/503 时联动触发全局离线退避冷却。"""
        self.circuit_breaker.record_failure(compartment)
        if status_code in THROTTLE_STATUS_CODES:
            self.aimd.record_throttle(status_code=status_code)

    async def record_failure_async(self, compartment: CircuitCompartment | str, status_code: int | None = None) -> bool:
        """异步记录失败调用；同步推进隔离舱熔断状态，遇 429/503 时联动触发分布式离线退避冷却。"""
        self.circuit_breaker.record_failure(compartment)
        if status_code in THROTTLE_STATUS_CODES:
            try:
                return await self.aimd.record_throttle_async(status_code=status_code)
            except (RedisError, OSError):
                logger.warning("模型池限流状态登记失败: {}", self.redis_prefix)
                return False
        return False

    def snapshot_metrics(self) -> dict[str, Any]:
        """输出可供管理端点与监控台消费的 JSON 可序列化指标快照。"""
        return {
            "semaphore": self.semaphore.snapshot(),
            "aimd": self.aimd.snapshot(),
            "circuits": self.circuit_breaker.snapshot(),
            "runtime_policy": self.runtime_policy_snapshot(),
            "rerank_admission": self.rerank_admission.snapshot(),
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
            "rerank_admission": await self.rerank_admission.snapshot_async(),
        }
