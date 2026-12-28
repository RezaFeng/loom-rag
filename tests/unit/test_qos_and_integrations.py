# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:46:00
# @Author  : yangyuexiong
# @File    : test_qos_and_integrations.py
"""验证 QoS 信号量/AIMD/五舱熔断、OpenSearch 批量分类、RustFS 卸载与 Celery 队列配置。"""

import asyncio
import json
import threading
import time
from typing import Any

import httpx
import pytest
from celery.signals import worker_process_init, worker_process_shutdown

from app.core.config import BaseConfig
from app.core.enums import (
    CircuitCompartment as CoreCircuitCompartment,
)
from app.core.enums import (
    CircuitState as CoreCircuitState,
)
from app.core.enums import (
    QoSPriority as CoreQoSPriority,
)
from app.core.executor import init_sync_executor, shutdown_sync_executor
from app.integrations import (
    HARD_RERANK_BUDGET_MS,
    WEIGHT_VLM_PAGE,
    CircuitCompartment,
    CircuitState,
    CompartmentCircuitBreaker,
    ModelGatewayClient,
    ModelGatewayHTTPError,
    ModelGatewayTimeoutError,
    OpenSearchGateway,
    QoSGovernor,
    QoSPriority,
    RustFSClient,
    WeightedLeaseSemaphore,
    WindowedMinRttAimd,
)
from app.tasks import celery_app as celery_module


def test_integrations_reuse_core_enums() -> None:
    """验证集成层直接复用 app.core.enums 中的权威枚举定义。"""
    assert QoSPriority is CoreQoSPriority
    assert CircuitCompartment is CoreCircuitCompartment
    assert CircuitState is CoreCircuitState


def test_weighted_lease_semaphore_priority_eviction_and_vlm_weight() -> None:
    """验证 P2 占满空闲配额时 P0 预留槽位仍可获取、过期死租约驱逐及 VLM 权重=3。"""
    now = [100.0]
    semaphore = WeightedLeaseSemaphore(
        total_capacity=12,
        reserved_p0=4,
        reserved_p1=4,
        lease_ttl_seconds=10.0,
        clock=lambda: now[0],
    )
    assert semaphore.idle_quota == 4
    assert WEIGHT_VLM_PAGE == 3

    async def _verify() -> None:
        """执行内存模式下的优先级配额与过期驱逐校验。"""
        # P2_BULK 获取 1 个 VLM 权重（3）与 1 个文本权重（1），打满 idle_quota=4
        vlm_lease = await semaphore.acquire(QoSPriority.P2_BULK, weight=WEIGHT_VLM_PAGE, ttl_seconds=5.0)
        text_lease = await semaphore.acquire(QoSPriority.P2_BULK, weight=1, ttl_seconds=5.0)
        assert vlm_lease is not None
        assert text_lease is not None
        assert await semaphore.acquire(QoSPriority.P2_BULK, weight=1) is None

        # P0_ONLINE 依然可以占用预留槽位并成功获取
        p0_lease = await semaphore.acquire(QoSPriority.P0_ONLINE, weight=WEIGHT_VLM_PAGE)
        assert p0_lease is not None
        assert p0_lease.weight == 3

        # 推进时钟超过 5s，P2 的死租约应被自动驱逐，释放空闲配额
        now[0] += 6.0
        new_bulk = await semaphore.acquire(QoSPriority.P2_BULK, weight=WEIGHT_VLM_PAGE)
        assert new_bulk is not None
        assert await semaphore.release(new_bulk) is True
        assert await semaphore.release(p0_lease) is True

    asyncio.run(_verify())


def test_windowed_min_rtt_aimd_inflation_shrink_and_throttle_cooldown() -> None:
    """验证 RTT 超过 2.5 倍基线时乘性收缩窗口，以及 429 限流冷却与 3 秒节流锁。"""
    now = [10.0]
    aimd = WindowedMinRttAimd(
        initial_window=16,
        min_window=1,
        max_window=32,
        inflation_factor=2.5,
        ewma_alpha=0.5,
        multiplicative_decrease=0.5,
        throttle_lock_seconds=3.0,
        clock=lambda: now[0],
    )

    # 正常基线延迟 0.10s，窗口温和加性增长
    assert aimd.record_success(0.10) == 17
    assert aimd.base_rtt == pytest.approx(0.10)

    # 连续高延迟使 EWMA 超过 2.5 * base_rtt (0.25s)，触发乘性减半
    aimd.record_success(0.60)
    shrunk_window = aimd.current_window
    assert shrunk_window < 17

    # 429 触发冷却，effective_bulk_limit 降为 0；3 秒节流锁内重复限流不叠加退避层级
    cooldown_1 = aimd.record_throttle(status_code=429)
    assert cooldown_1 == pytest.approx(3.0)
    assert aimd.is_in_cooldown() is True
    assert aimd.effective_bulk_limit() == 0

    now[0] += 1.0
    aimd.record_throttle(status_code=429)
    assert aimd.snapshot()["backoff_level"] == 1

    # 越过冷却期后恢复放行
    now[0] += 3.0
    assert aimd.is_in_cooldown() is False
    assert aimd.effective_bulk_limit() == aimd.current_window


def test_five_compartment_circuit_breaker_isolation_and_half_open_recovery() -> None:
    """验证五舱熔断器彼此独立隔离，以及 OPEN -> HALF_OPEN -> CLOSED 恢复流程。"""
    now = [50.0]
    breaker = CompartmentCircuitBreaker(
        failure_threshold=2,
        recovery_timeout_seconds=10.0,
        clock=lambda: now[0],
    )

    assert breaker.record_failure(CircuitCompartment.VISION_PADDLEOCR) == CircuitState.CLOSED
    assert breaker.record_failure(CircuitCompartment.VISION_PADDLEOCR) == CircuitState.OPEN
    assert breaker.allow_request(CircuitCompartment.VISION_PADDLEOCR) is False

    # 其余隔离舱不受 VISION_PADDLEOCR 熔断影响（含其他视觉算子专属舱）
    for healthy in (
        CircuitCompartment.VISION_MINERU,
        CircuitCompartment.VISION_QWEN_VLM,
        CircuitCompartment.LLM_TAGGING,
        CircuitCompartment.EMBEDDING,
        CircuitCompartment.RERANKER,
        CircuitCompartment.OPENSEARCH,
    ):
        assert breaker.get_state(healthy) == CircuitState.CLOSED
        assert breaker.allow_request(healthy) is True

    # 冷却到期进入 HALF_OPEN，仅放行单个探测请求，成功后恢复 CLOSED
    now[0] += 11.0
    assert breaker.get_state(CircuitCompartment.VISION_PADDLEOCR) == CircuitState.HALF_OPEN
    assert breaker.allow_request(CircuitCompartment.VISION_PADDLEOCR) is True
    assert breaker.allow_request(CircuitCompartment.VISION_PADDLEOCR) is False
    assert breaker.record_success(CircuitCompartment.VISION_PADDLEOCR) == CircuitState.CLOSED

    # 再次熔断并验证半开探测失败后重新回到 OPEN
    breaker.record_failure(CircuitCompartment.VISION_PADDLEOCR)
    breaker.record_failure(CircuitCompartment.VISION_PADDLEOCR)
    now[0] += 11.0
    assert breaker.allow_request(CircuitCompartment.VISION_PADDLEOCR) is True
    assert breaker.record_failure(CircuitCompartment.VISION_PADDLEOCR) == CircuitState.OPEN


def test_qos_governor_snapshot_json_serializable() -> None:
    """验证 QoSGovernor 门面快照可稳定序列化为 JSON。"""
    governor = QoSGovernor(
        semaphore=WeightedLeaseSemaphore(total_capacity=16, reserved_p0=4, reserved_p1=4),
        aimd=WindowedMinRttAimd(initial_window=8, max_window=8),
        circuit_breaker=CompartmentCircuitBreaker(failure_threshold=3, recovery_timeout_seconds=15.0),
    )
    metrics = governor.snapshot_metrics()
    serialized = json.dumps(metrics, ensure_ascii=False)
    assert "semaphore" in serialized
    assert "aimd" in serialized
    assert "circuits" in serialized


class _FakeRedis:
    """模拟支持 NX 过期键、ZSET 与加权租约 Lua 脚本的异步 Redis 客户端。"""

    def __init__(self) -> None:
        """初始化内存键值与有序集合存储。"""
        self._kv: dict[str, tuple[str, float | None]] = {}
        self._zsets: dict[str, dict[str, float]] = {}

    def _evict_key_if_expired(self, key: str) -> None:
        """驱逐已过期的字符串键。"""
        entry = self._kv.get(key)
        if entry is not None and entry[1] is not None and entry[1] <= time.time():
            self._kv.pop(key, None)

    async def set(
        self,
        key: str,
        value: str,
        ex: int | None = None,
        nx: bool = False,
    ) -> bool | None:
        """写入字符串键并支持 EX 过期时间与 NX 原子互斥。"""
        self._evict_key_if_expired(key)
        if nx and key in self._kv:
            return None
        expires_at = (time.time() + ex) if ex is not None else None
        self._kv[key] = (str(value), expires_at)
        return True

    async def get(self, key: str) -> str | None:
        """读取未过期的字符串键值。"""
        self._evict_key_if_expired(key)
        entry = self._kv.get(key)
        return entry[0] if entry is not None else None

    async def zremrangebyscore(self, key: str, min_score: str | float, max_score: float) -> int:
        """按分值范围驱逐有序集合中的过期租约。"""
        del min_score
        zset = self._zsets.get(key)
        if not zset:
            return 0
        expired = [member for member, score in zset.items() if score <= float(max_score)]
        for member in expired:
            zset.pop(member, None)
        return len(expired)

    async def zrange(self, key: str, start: int, stop: int) -> list[str]:
        """按分值升序返回有序集合成员列表。"""
        zset = self._zsets.get(key, {})
        ordered = [member for member, _ in sorted(zset.items(), key=lambda item: item[1])]
        end_idx = None if stop == -1 else stop + 1
        return ordered[start:end_idx]

    async def eval(self, script: str, numkeys: int, *args: Any) -> int:
        """模拟执行加权租约获取与释放 Lua 脚本。"""
        del numkeys
        key = str(args[0])
        if "ZREMRANGEBYSCORE" not in script:
            member = str(args[1])
            zset = self._zsets.get(key, {})
            return 1 if zset.pop(member, None) is not None else 0

        now_ts = float(args[1])
        ttl_seconds = float(args[2])
        lease_id = str(args[3])
        priority = str(args[4])
        weight = int(args[5])
        total_capacity = int(args[6])
        reserved_p0 = int(args[7])
        reserved_p1 = int(args[8])
        bulk_limit = int(args[9])

        await self.zremrangebyscore(key, "-inf", now_ts)
        zset = self._zsets.setdefault(key, {})

        total_used = 0
        p1_used = 0
        p2_used = 0
        for member in zset:
            parts = member.split("|", 2)
            m_priority = parts[0]
            m_weight = int(parts[1])
            total_used += m_weight
            if m_priority == QoSPriority.P1_FASTTRACK.value:
                p1_used += m_weight
            elif m_priority == QoSPriority.P2_BULK.value:
                p2_used += m_weight

        if total_used + weight > total_capacity:
            return 0
        non_p0_cap = max(0, total_capacity - reserved_p0)
        if priority == QoSPriority.P1_FASTTRACK.value and (p1_used + p2_used + weight) > non_p0_cap:
            return 0
        if priority == QoSPriority.P2_BULK.value:
            idle_quota = max(0, total_capacity - reserved_p0 - reserved_p1)
            effective_cap = min(idle_quota, bulk_limit) if bulk_limit >= 0 else idle_quota
            if (p2_used + weight) > effective_cap or (p1_used + p2_used + weight) > non_p0_cap:
                return 0

        member = f"{priority}|{weight}|{lease_id}"
        zset[member] = now_ts + ttl_seconds
        return 1


def test_qos_governor_distributed_throttle_lock_and_shared_cooldown() -> None:
    """验证多实例共享 Redis 时通过 3s NX 节流锁去重 429 并同步全局冷却状态。"""
    fake_redis = _FakeRedis()
    settings = BaseConfig(
        QOS_TOTAL_WEIGHT_CAPACITY=16,
        QOS_RESERVED_P0_WEIGHT=4,
        QOS_RESERVED_P1_WEIGHT=4,
    )
    gov_a = QoSGovernor.from_settings(settings, redis_client=fake_redis)
    gov_b = QoSGovernor.from_settings(settings, redis_client=fake_redis)

    async def _verify() -> None:
        """执行跨实例并发 429 节流锁去重与全局冷却校验。"""
        results = await asyncio.gather(
            gov_a.aimd.record_throttle_async(status_code=429),
            gov_b.aimd.record_throttle_async(status_code=429),
        )
        assert results.count(True) == 1
        assert results.count(False) == 1

        assert await gov_a.aimd.is_in_cooldown_async() is True
        assert await gov_b.aimd.is_in_cooldown_async() is True

        # 全局冷却期间，另一个实例的 P2_BULK 被拒绝，但 P0_ONLINE 仍可放行
        assert await gov_b.acquire(CircuitCompartment.EMBEDDING, QoSPriority.P2_BULK, weight=1) is None
        p0_token = await gov_b.acquire(CircuitCompartment.EMBEDDING, QoSPriority.P0_ONLINE, weight=1)
        assert p0_token is not None
        assert await gov_b.release(p0_token) is True

    asyncio.run(_verify())


def test_qos_governor_snapshot_metrics_async_reads_cluster_redis_leases() -> None:
    """验证 snapshot_metrics_async 在 Redis 模式下聚合跨实例实时 ZSET 租约水位。"""
    fake_redis = _FakeRedis()
    now = [1000.0]
    settings = BaseConfig(
        QOS_TOTAL_WEIGHT_CAPACITY=16,
        QOS_RESERVED_P0_WEIGHT=4,
        QOS_RESERVED_P1_WEIGHT=4,
    )
    gov_a = QoSGovernor.from_settings(settings, redis_client=fake_redis, clock=lambda: now[0])
    gov_b = QoSGovernor.from_settings(settings, redis_client=fake_redis, clock=lambda: now[0])

    async def _verify() -> None:
        """验证两个实例分别申请租约后，异步指标快照反映全集群实时水位并驱逐过期租约。"""
        tok_a = await gov_a.acquire(CircuitCompartment.VISION_PADDLEOCR, QoSPriority.P0_ONLINE, weight=WEIGHT_VLM_PAGE, ttl_seconds=10.0)
        tok_b = await gov_b.acquire(CircuitCompartment.EMBEDDING, QoSPriority.P1_FASTTRACK, weight=2, ttl_seconds=30.0)
        assert tok_a is not None
        assert tok_b is not None

        metrics_a = await gov_a.snapshot_metrics_async()
        metrics_b = await gov_b.snapshot_metrics_async()
        for metrics in (metrics_a, metrics_b):
            sem = metrics["semaphore"]
            assert sem["backend"] == "redis"
            assert sem["total_used"] == 5
            assert sem["p0_used"] == 3
            assert sem["p1_used"] == 2
            assert sem["p2_used"] == 0
            assert sem["active_leases"] == 2

        # 推进时钟使 tok_a 过期，snapshot_metrics_async 应自动驱逐并返回剩余集群水位
        now[0] += 15.0
        after_eviction = await gov_a.snapshot_metrics_async()
        assert after_eviction["semaphore"]["total_used"] == 2
        assert after_eviction["semaphore"]["p0_used"] == 0
        assert after_eviction["semaphore"]["p1_used"] == 2
        assert after_eviction["semaphore"]["active_leases"] == 1

        assert await gov_b.release(tok_b) is True

    asyncio.run(_verify())


def test_opensearch_classify_bulk_items_split() -> None:
    """验证 OpenSearch 批量响应逐项拆分为成功、临时可重试与永久失败三类。"""
    bulk_response: dict[str, Any] = {
        "errors": True,
        "items": [
            {
                "index": {
                    "_id": "chunk-ok-1",
                    "status": 201,
                },
            },
            {
                "index": {
                    "_id": "chunk-transient-429",
                    "status": 429,
                    "error": {
                        "type": "es_rejected_execution_exception",
                        "reason": "queue capacity exceeded",
                    },
                },
            },
            {
                "index": {
                    "_id": "chunk-transient-503",
                    "status": 503,
                    "error": {
                        "type": "unavailable_shards_exception",
                        "reason": "primary shard not active",
                    },
                },
            },
            {
                "index": {
                    "_id": "chunk-permanent-400",
                    "status": 400,
                    "error": {
                        "type": "mapper_parsing_exception",
                        "reason": "failed to parse field [vector]",
                    },
                },
            },
        ],
    }

    result = OpenSearchGateway.classify_bulk_items(bulk_response)
    assert result.has_errors is True
    assert result.succeeded_ids == ["chunk-ok-1"]
    assert result.retryable_ids == [
        "chunk-transient-429",
        "chunk-transient-503",
    ]
    assert result.permanent_ids == ["chunk-permanent-400"]


def test_rustfs_key_builders_and_off_loop_execution() -> None:
    """验证 RustFS 内容寻址对象键构造器以及通过有界同步线程池的非事件循环执行。"""
    sha = "AB12cd34ef567890"
    assert RustFSClient.build_raw_key(sha) == "ab/12/ab12cd34ef567890"
    assert RustFSClient.build_docpack_key(sha, "doc-001", 2, "build-001") == "ab/12/doc-001_v2_build-001.zip"
    assert RustFSClient.build_parquet_key("tenant-1", "kb-2", "build-001", "tbl-3") == "tenant-1/kb-2/build-001/tbl-3.parquet"

    seen_threads: list[tuple[int, str]] = []

    class _FakeS3Client:
        """用于验证同步调用线程隔离的假 S3 客户端。"""

        def put_object(self, **kwargs: Any) -> dict[str, Any]:
            """记录调用线程并返回 ETag。"""
            del kwargs
            seen_threads.append((threading.get_ident(), threading.current_thread().name))
            return {
                "ETag": '"etag-001"',
            }

        def list_buckets(self) -> dict[str, Any]:
            """模拟桶列表探测。"""
            seen_threads.append((threading.get_ident(), threading.current_thread().name))
            return {
                "Buckets": [],
            }

        def close(self) -> None:
            """模拟连接释放。"""
            return None

    shutdown_sync_executor(wait=True)
    init_sync_executor(max_workers=2)
    try:
        client = RustFSClient(client=_FakeS3Client())

        async def _run() -> int:
            """在事件循环中调用 RustFSClient 并返回事件循环线程 ID。"""
            loop_tid = threading.get_ident()
            resp = await client.put_object("kb-raw", "ab/12/test.bin", b"hello")
            assert resp["ETag"] == '"etag-001"'
            assert await client.ping() is True
            await client.close()
            return loop_tid

        loop_tid = asyncio.run(_run())
        assert len(seen_threads) == 2
        for worker_tid, worker_name in seen_threads:
            assert worker_tid != loop_tid
            assert worker_name.startswith("loom-sync")
    finally:
        shutdown_sync_executor(wait=True)


def test_model_gateway_rerank_cap_and_error_mapping() -> None:
    """验证模型网关 450ms Rerank 硬预算封顶与 HTTP/超时异常映射。"""

    def _handler(request: httpx.Request) -> httpx.Response:
        """根据路径模拟成功、503 与超时场景。"""
        if request.url.path == "/v1/timeout":
            raise httpx.ReadTimeout("read timed out")
        if request.url.path == "/v1/error":
            return httpx.Response(
                503,
                json={
                    "detail": "busy",
                },
            )
        return httpx.Response(
            200,
            json={
                "ok": True,
            },
        )

    gateway = ModelGatewayClient(
        base_url="http://model-gateway.local",
        rerank_timeout_ms=900,
        transport=httpx.MockTransport(_handler),
    )
    assert gateway.rerank_timeout_seconds == pytest.approx(HARD_RERANK_BUDGET_MS / 1000.0)

    async def _verify() -> None:
        """验证正常调用、HTTP 状态异常与超时异常。"""
        payload = {
            "input": "test",
        }
        try:
            ok_data = await gateway.post_json("/v1/ok", payload)
            assert ok_data == {
                "ok": True,
            }

            with pytest.raises(ModelGatewayHTTPError) as exc_info:
                await gateway.post_json("/v1/error", payload)
            assert exc_info.value.status_code == 503

            with pytest.raises(ModelGatewayTimeoutError):
                await gateway.post_json("/v1/timeout", payload, timeout_seconds=0.1)
        finally:
            await gateway.close()

    asyncio.run(_verify())


def test_celery_priority_queues_and_worker_signals() -> None:
    """验证 Celery 优先级队列声明、JSON 序列化及子进程连接池信号注册。"""
    app = celery_module.create_celery_app()
    queue_names = [queue.name for queue in app.conf.task_queues]
    assert celery_module.QUEUE_P1_FASTTRACK in queue_names
    assert celery_module.QUEUE_P2_BULK in queue_names
    assert app.conf.task_serializer == "json"
    assert app.conf.result_serializer == "json"
    assert app.conf.accept_content == ["json"]
    assert app.conf.task_acks_late is True
    assert app.conf.worker_prefetch_multiplier == 1

    init_receivers = [receiver() for _, receiver in worker_process_init.receivers]
    shutdown_receivers = [receiver() for _, receiver in worker_process_shutdown.receivers]
    assert celery_module.on_worker_process_init in init_receivers
    assert celery_module.on_worker_process_shutdown in shutdown_receivers
