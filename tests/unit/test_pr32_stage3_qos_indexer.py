# -*- coding: utf-8 -*-
"""PR32 Stage 3: Fix 3A（文档内 Embedding 扇出背压）与 Fix 3B（分舱 AIMD RTT 隔离、窗口空闲 TTL、启动预热恢复窗）单元测试。"""

from __future__ import annotations

import asyncio
import json
import time
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
from redis.exceptions import ConnectionError as RedisConnectionError

from app.core.custom_exception import QoSDeferred
from app.core.enums import CircuitCompartment, QoSPriority
from app.integrations.model_gateway import ModelGatewayClient
from app.integrations.qos import (
    LUA_POOL_WAIT,
    LUA_RECORD_WINDOW,
    LUA_RELEASE_AND_RECORD_WINDOW,
    LUA_THROTTLE,
    CompartmentCircuitBreaker,
    LeaseToken,
    QoSGovernor,
    WeightedLeaseSemaphore,
    WindowedMinRttAimd,
)
from app.pipelines.contracts import ChunkRecord
from app.services.publication.indexer import EmbeddingIndexError, resolve_chunk_dense_vectors


class _RecordingLuaRedis:
    """记录每次 Lua 调用脚本、KEY 与 ARGV 的轻量异步 Redis 替身。"""

    def __init__(self, *, fail_on_eval: bool = False) -> None:
        self.fail_on_eval = fail_on_eval
        self.eval_calls: list[tuple[str, tuple[Any, ...], tuple[Any, ...]]] = []

    async def eval(self, script: str, numkeys: int, *keys_and_args: Any) -> Any:
        if self.fail_on_eval:
            raise RedisConnectionError("redis down")
        keys = tuple(keys_and_args[:numkeys])
        argv = tuple(keys_and_args[numkeys:])
        self.eval_calls.append((script, keys, argv))
        if script == LUA_POOL_WAIT:
            return 0
        if script == LUA_THROTTLE:
            return 3000
        if script == LUA_RECORD_WINDOW:
            return int(argv[0])
        if script == LUA_RELEASE_AND_RECORD_WINDOW:
            return [1, int(argv[1])]
        return 1

    async def get(self, key: str) -> str | None:
        del key
        return None


def _make_chunk(idx: int) -> ChunkRecord:
    return ChunkRecord(
        chunk_uid=f"chunk-{idx}",
        tenant_id="t1",
        kb_id="kb1",
        doc_uid="doc-1",
        doc_version=1,
        build_uid="build-1",
        chunk_index=idx,
        node_id=f"node-{idx}",
        parent_node_id=None,
        doc_title="Doc Title",
        heading_path="Section 1",
        chunk_text=f"chunk body {idx}",
        raw_text=f"chunk body {idx}",
        page_start=1,
        std_code=None,
        doc_year=None,
        tag_facets=[],
        prov_boxes=[],
        token_count=4,
    )


def test_aimd_per_compartment_rtt_isolation_prevents_cross_compartment_halving() -> None:
    """交错记录 20ms EMBEDDING 与 3.0s LLM_TAGGING/VISION_MINERU 绝不误触发窗口折半。"""
    aimd = WindowedMinRttAimd(
        initial_window=16,
        min_window=1,
        max_window=16,
        inflation_factor=2.5,
        ewma_alpha=0.5,
    )

    for _ in range(10):
        win_emb = aimd.record_success(0.020, compartment=CircuitCompartment.EMBEDDING)
        assert win_emb == 16
        assert aimd.is_compartment_inflated(CircuitCompartment.EMBEDDING) is False

        win_llm = aimd.record_success(3.0, compartment=CircuitCompartment.LLM_TAGGING)
        assert win_llm == 16
        assert aimd.is_compartment_inflated(CircuitCompartment.LLM_TAGGING) is False

        win_vis = aimd.record_success(3.0, compartment=CircuitCompartment.VISION_MINERU)
        assert win_vis == 16
        assert aimd.is_compartment_inflated(CircuitCompartment.VISION_MINERU) is False

    snap = aimd.snapshot()
    assert snap["current_window"] == 16
    assert set(snap["compartments"].keys()) == {"embedding", "llm_tagging", "vision_mineru"}
    assert snap["compartments"]["embedding"]["base_rtt_seconds"] == pytest.approx(0.02)
    assert snap["compartments"]["llm_tagging"]["base_rtt_seconds"] == pytest.approx(3.0)
    assert snap["compartments"]["vision_mineru"]["inflated"] is False


def test_aimd_intra_compartment_inflation_halves_window() -> None:
    """同一隔离舱内真实发生 >= 3x 延迟膨胀时，窗口正确折半且不影响其他舱膨胀标记。"""
    aimd = WindowedMinRttAimd(
        initial_window=16,
        min_window=1,
        max_window=16,
        inflation_factor=2.5,
        ewma_alpha=0.5,
    )

    # 先建立 EMBEDDING 与 LLM_TAGGING 各自基线
    for _ in range(3):
        aimd.record_success(0.020, compartment=CircuitCompartment.EMBEDDING)
        aimd.record_success(1.0, compartment=CircuitCompartment.LLM_TAGGING)
    assert aimd.current_window == 16

    # EMBEDDING 突发 5x 膨胀（0.10s），连续采样使 EWMA 超过 2.5 * 0.02 = 0.05
    aimd.record_success(0.100, compartment=CircuitCompartment.EMBEDDING)
    assert aimd.is_compartment_inflated(CircuitCompartment.EMBEDDING) is True
    assert aimd.is_compartment_inflated(CircuitCompartment.LLM_TAGGING) is False
    assert aimd.current_window == 8

    # LLM_TAGGING 突发 5x 膨胀（5.0s）同样触发折半
    aimd.record_success(5.0, compartment=CircuitCompartment.LLM_TAGGING)
    assert aimd.is_compartment_inflated(CircuitCompartment.LLM_TAGGING) is True
    assert aimd.current_window == 4


def test_redis_lua_trailing_window_idle_ttl_and_preserved_argv_positions() -> None:
    """验证 LUA_RECORD_WINDOW / LUA_RELEASE_AND_RECORD_WINDOW / LUA_THROTTLE 仅追加末尾空闲 TTL 参数。"""
    assert "'EX', tonumber(ARGV[6]) or 300" in LUA_THROTTLE
    assert "'EX', tonumber(ARGV[6]) or 300" in LUA_RECORD_WINDOW
    assert "'EX', tonumber(ARGV[7]) or 300" in LUA_RELEASE_AND_RECORD_WINDOW

    fake_redis = _RecordingLuaRedis()
    aimd = WindowedMinRttAimd(
        initial_window=8,
        min_window=1,
        max_window=16,
        redis_client=fake_redis,
        redis_prefix="test:qos",
        window_idle_ttl_seconds=420,
    )
    sem = WeightedLeaseSemaphore(total_capacity=16, reserved_p0=2, reserved_p1=2, redis_client=fake_redis)
    gov = QoSGovernor(
        semaphore=sem,
        aimd=aimd,
        circuit_breaker=CompartmentCircuitBreaker(),
        redis_client=fake_redis,
        redis_prefix="test:qos",
    )

    async def _run() -> None:
        await aimd.record_success_async(0.02, compartment=CircuitCompartment.EMBEDDING)
        await aimd.record_throttle_async(status_code=429)

        token = LeaseToken(
            lease_id="l1",
            priority=QoSPriority.P2_BULK,
            weight=1,
            member="p2_bulk|1|l1",
            expires_at=9999999999.0,
        )
        async with gov.active_request(token):
            await gov.record_success_async(CircuitCompartment.LLM_TAGGING, rtt_seconds=3.0)

    asyncio.run(_run())

    record_call = next(c for c in fake_redis.eval_calls if c[0] == LUA_RECORD_WINDOW)
    # ARGV[1..5] 保持原顺序，ARGV[6] 为 window_idle_ttl_seconds
    assert record_call[2][:5] == (16, 0, 1, 0.5, 1)
    assert record_call[2][5] == 420

    throttle_call = next(c for c in fake_redis.eval_calls if c[0] == LUA_THROTTLE)
    # ARGV[1..5] 保持原顺序，ARGV[6] 为 window_idle_ttl_seconds
    assert throttle_call[2][:5] == (3000, 60000, 16, 1, 0.5)
    assert throttle_call[2][5] == 420

    release_call = next(c for c in fake_redis.eval_calls if c[0] == LUA_RELEASE_AND_RECORD_WINDOW)
    # ARGV[1..6] 保持原顺序，且 3.0s LLM_TAGGING 未受 20ms EMBEDDING 污染（inflated=0），ARGV[7] 为 420
    assert release_call[2][:6] == ("p2_bulk|1|l1", 16, 0, 1, 0.5, 1)
    assert release_call[2][6] == 420


def test_prime_recovery_windows_touches_all_unique_pools_and_handles_redis_errors() -> None:
    """from_settings 保持同步不碰 Redis；prime_recovery_windows 预热所有唯一池且吞掉 Redis 故障不崩启动。"""
    settings = SimpleNamespace(
        QOS_MODEL_POOL="default",
        QOS_MODEL_POOLS={
            "embedding": "embed_pool",
            "reranker": "embed_pool",
            "vision_mineru": "vision_pool",
        },
        QOS_TOTAL_WEIGHT_CAPACITY=16,
        QOS_RESERVED_P0_WEIGHT=2,
        QOS_RESERVED_P1_WEIGHT=2,
        QOS_LEASE_TTL_SECONDS=30,
        QOS_RTT_INFLATION_FACTOR=2.5,
        QOS_CIRCUIT_FAILURE_THRESHOLD=5,
        QOS_CIRCUIT_RECOVERY_SECONDS=30.0,
        QOS_REDIS_RECOVERY_SECONDS=15.0,
        QOS_DAY_START_HOUR=8,
        QOS_DAY_END_HOUR=20,
        QOS_SHORT_WAIT_SECONDS=0.25,
        REDIS_ENABLED=True,
    )

    fake_redis = _RecordingLuaRedis()
    gov = QoSGovernor.from_settings(settings, redis_client=fake_redis)
    # 关键契约：from_settings 构造阶段绝不触碰 Redis
    assert fake_redis.eval_calls == []

    asyncio.run(gov.prime_recovery_windows())
    primed_ready_keys = [keys[1] for script, keys, _ in fake_redis.eval_calls if script == LUA_POOL_WAIT]
    assert len(primed_ready_keys) == 3
    assert set(primed_ready_keys) == {
        "loom_rag:qos:{default}:leases:ready",
        "loom_rag:qos:{embed_pool}:leases:ready",
        "loom_rag:qos:{vision_pool}:leases:ready",
    }

    # Redis 故障时 prime_recovery_windows 优雅降级不抛异常
    broken_redis = _RecordingLuaRedis(fail_on_eval=True)
    gov_broken = QoSGovernor.from_settings(settings, redis_client=broken_redis)
    asyncio.run(gov_broken.prime_recovery_windows())


def test_resolve_chunk_dense_vectors_backpressure_at_window_one_and_pause_bulk_immediate_defer() -> None:
    """window=1 且 4 个 Embedding 批次时零 pool_capacity 自碰撞全部成功；pause_bulk=True 仍立即抛出 bulk_paused。"""
    # 构造 4 * 128 = 512 个切块，自然切分为 4 个 _EMBEDDING_BATCH_SIZE=128 批次
    chunks = [_make_chunk(i) for i in range(512)]

    inflight = 0
    max_inflight = 0
    batch_calls = 0

    async def _handler(request: httpx.Request) -> httpx.Response:
        nonlocal inflight, max_inflight, batch_calls
        inflight += 1
        max_inflight = max(max_inflight, inflight)
        batch_calls += 1
        try:
            body = json.loads(request.content.decode("utf-8"))
            inputs = body["input"]
            await asyncio.sleep(0.03)
            data = [{"index": idx, "embedding": [1.0, 0.0, 0.0, 0.0]} for idx in range(len(inputs))]
            return httpx.Response(200, json={"data": data})
        finally:
            inflight -= 1

    sem = WeightedLeaseSemaphore(total_capacity=5, reserved_p0=2, reserved_p1=2, lease_ttl_seconds=10.0)
    aimd = WindowedMinRttAimd(initial_window=1, min_window=1, max_window=1)
    gov = QoSGovernor(
        semaphore=sem,
        aimd=aimd,
        circuit_breaker=CompartmentCircuitBreaker(),
    )
    gov._short_wait_seconds = 0.01  # 极短 short_wait，若走 acquire_for_request 必然触发 pool_capacity

    gateway = ModelGatewayClient(
        base_url="http://mock-gateway",
        transport=httpx.MockTransport(_handler),
        qos_governor=gov,
    )

    async def _run_success() -> list[list[float]]:
        try:
            return await resolve_chunk_dense_vectors(
                chunks,
                model_gateway=gateway,
                embedding_model="bge-m3",
                priority=QoSPriority.P2_BULK,
                dimensions=4,
            )
        finally:
            await gateway.close()

    vectors = asyncio.run(_run_success())
    assert len(vectors) == 512
    assert batch_calls == 4
    assert max_inflight == 1

    # pause_bulk=True 必须立即抛出 QoSDeferred("bulk_paused")
    gov.update_runtime_policy(pause_bulk=True)
    gateway_paused = ModelGatewayClient(
        base_url="http://mock-gateway",
        transport=httpx.MockTransport(_handler),
        qos_governor=gov,
    )

    async def _run_paused() -> None:
        try:
            with pytest.raises(QoSDeferred) as exc_info:
                await resolve_chunk_dense_vectors(
                    chunks[:10],
                    model_gateway=gateway_paused,
                    embedding_model="bge-m3",
                    priority=QoSPriority.P2_BULK,
                    dimensions=4,
                )
            assert exc_info.value.reason == "bulk_paused"
        finally:
            await gateway_paused.close()

    asyncio.run(_run_paused())


def test_active_request_shields_lease_release_on_task_cancellation() -> None:
    """取消 active_request 内部任务时，finally 中的租约释放须被 shield，不残留活跃租约。"""

    async def _run() -> None:
        sem = WeightedLeaseSemaphore(total_capacity=8, reserved_p0=2, reserved_p1=2, lease_ttl_seconds=30.0)
        aimd = WindowedMinRttAimd(initial_window=4, min_window=1, max_window=4)
        gov = QoSGovernor(semaphore=sem, aimd=aimd, circuit_breaker=CompartmentCircuitBreaker())

        started = asyncio.Event()
        token = await gov.acquire_for_request(CircuitCompartment.RERANKER, QoSPriority.P0_ONLINE, 1)

        async def _worker() -> None:
            async with gov.active_request(token):
                started.set()
                await asyncio.sleep(10.0)

        task = asyncio.create_task(_worker())
        await asyncio.wait_for(started.wait(), timeout=1.0)
        assert gov.semaphore.snapshot()["active_leases"] == 1

        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert gov.semaphore.snapshot()["active_leases"] == 0

    asyncio.run(_run())


def test_resolve_chunk_dense_vectors_aborts_immediately_on_401_429_middle_failure_and_outer_cancel() -> None:
    """PR32-R02: 512 块（4 批）遇 401/429/中间批次失败/外部取消时立刻终止剩余批次，绝不继续派发后续请求。"""
    chunks = [_make_chunk(i) for i in range(512)]

    async def _run_status_abort(status_code: int, expected_exc_type: type[Exception], expected_code: str | None = None) -> None:
        failed = False
        request_began_after_failure: list[bool] = []
        call_count = 0

        async def _handler(request: httpx.Request) -> httpx.Response:
            nonlocal failed, call_count
            del request
            request_began_after_failure.append(failed)
            call_count += 1
            failed = True
            return httpx.Response(status_code, json={"error": f"http {status_code}"})

        sem = WeightedLeaseSemaphore(total_capacity=5, reserved_p0=2, reserved_p1=2, lease_ttl_seconds=10.0)
        aimd = WindowedMinRttAimd(initial_window=1, min_window=1, max_window=1)
        gov = QoSGovernor(semaphore=sem, aimd=aimd, circuit_breaker=CompartmentCircuitBreaker())
        gateway = ModelGatewayClient(
            base_url="http://mock-gateway",
            transport=httpx.MockTransport(_handler),
            qos_governor=gov,
        )
        try:
            with pytest.raises(expected_exc_type) as exc_info:
                await resolve_chunk_dense_vectors(
                    chunks,
                    model_gateway=gateway,
                    embedding_model="bge-m3",
                    priority=QoSPriority.P2_BULK,
                    dimensions=4,
                )
            if isinstance(exc_info.value, EmbeddingIndexError) and expected_code is not None:
                assert exc_info.value.error_code == expected_code
            assert call_count == 1
            assert request_began_after_failure == [False]
            assert gov.semaphore.snapshot()["active_leases"] == 0
        finally:
            await gateway.close()

    async def _run_middle_batch_failure() -> None:
        failed = False
        request_began_after_failure: list[bool] = []
        call_count = 0

        async def _handler(request: httpx.Request) -> httpx.Response:
            nonlocal failed, call_count
            request_began_after_failure.append(failed)
            call_count += 1
            body = json.loads(request.content.decode("utf-8"))
            inputs = body["input"]
            if call_count == 2:
                failed = True
                return httpx.Response(401, json={"error": "middle batch auth failed"})
            data = [{"index": idx, "embedding": [1.0, 0.0, 0.0, 0.0]} for idx in range(len(inputs))]
            return httpx.Response(200, json={"data": data})

        sem = WeightedLeaseSemaphore(total_capacity=5, reserved_p0=2, reserved_p1=2, lease_ttl_seconds=10.0)
        aimd = WindowedMinRttAimd(initial_window=1, min_window=1, max_window=1)
        gov = QoSGovernor(semaphore=sem, aimd=aimd, circuit_breaker=CompartmentCircuitBreaker())
        gateway = ModelGatewayClient(
            base_url="http://mock-gateway",
            transport=httpx.MockTransport(_handler),
            qos_governor=gov,
        )
        try:
            with pytest.raises(EmbeddingIndexError) as exc_info:
                await resolve_chunk_dense_vectors(
                    chunks,
                    model_gateway=gateway,
                    embedding_model="bge-m3",
                    priority=QoSPriority.P2_BULK,
                    dimensions=4,
                )
            assert exc_info.value.error_code == "EMBEDDING_AUTH_FAILED"
            assert call_count == 2
            assert all(v is False for v in request_began_after_failure)
            assert gov.semaphore.snapshot()["active_leases"] == 0
        finally:
            await gateway.close()

    async def _run_outer_cancel() -> None:
        started = asyncio.Event()
        cancelled_outer = False
        request_began_after_cancel: list[bool] = []
        call_count = 0

        async def _handler(request: httpx.Request) -> httpx.Response:
            nonlocal call_count
            del request
            request_began_after_cancel.append(cancelled_outer)
            call_count += 1
            started.set()
            await asyncio.sleep(10.0)
            return httpx.Response(200, json={"data": []})

        sem = WeightedLeaseSemaphore(total_capacity=5, reserved_p0=2, reserved_p1=2, lease_ttl_seconds=10.0)
        aimd = WindowedMinRttAimd(initial_window=1, min_window=1, max_window=1)
        gov = QoSGovernor(semaphore=sem, aimd=aimd, circuit_breaker=CompartmentCircuitBreaker())
        gateway = ModelGatewayClient(
            base_url="http://mock-gateway",
            transport=httpx.MockTransport(_handler),
            qos_governor=gov,
        )
        try:
            task = asyncio.create_task(
                resolve_chunk_dense_vectors(
                    chunks,
                    model_gateway=gateway,
                    embedding_model="bge-m3",
                    priority=QoSPriority.P2_BULK,
                    dimensions=4,
                ),
            )
            await asyncio.wait_for(started.wait(), timeout=2.0)
            cancelled_outer = True
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert call_count == 1
            assert request_began_after_cancel == [False]
            assert gov.semaphore.snapshot()["active_leases"] == 0
        finally:
            await gateway.close()

    async def _run_all() -> None:
        await _run_status_abort(401, EmbeddingIndexError, "EMBEDDING_AUTH_FAILED")
        await _run_status_abort(429, QoSDeferred)
        await _run_middle_batch_failure()
        await _run_outer_cancel()

    asyncio.run(_run_all())


def test_active_request_reraises_cancel_during_slow_release_repeated_cancel_and_release_error() -> None:
    """PR32-R03: 在慢 release() 期间单次/重复取消须完成租约释放并重抛 CancelledError；release 异常不掩盖主流程。"""

    async def _run_cancel_during_release(repeat_cancels: int) -> None:
        sem = WeightedLeaseSemaphore(total_capacity=8, reserved_p0=2, reserved_p1=2, lease_ttl_seconds=30.0)
        aimd = WindowedMinRttAimd(initial_window=4, min_window=1, max_window=4)
        gov = QoSGovernor(semaphore=sem, aimd=aimd, circuit_breaker=CompartmentCircuitBreaker())

        release_entered = asyncio.Event()
        allow_release_finish = asyncio.Event()
        orig_release = sem.release

        async def _slow_release(token: LeaseToken | str) -> bool:
            release_entered.set()
            await allow_release_finish.wait()
            return await orig_release(token)

        sem.release = _slow_release  # type: ignore[method-assign]
        token = await gov.acquire_for_request(CircuitCompartment.RERANKER, QoSPriority.P0_ONLINE, 1)

        async def _worker() -> str:
            async with gov.active_request(token):
                return "ok"

        task = asyncio.create_task(_worker())
        await asyncio.wait_for(release_entered.wait(), timeout=2.0)
        assert gov.semaphore.snapshot()["active_leases"] == 1

        for _ in range(repeat_cancels):
            task.cancel()
            await asyncio.sleep(0.01)

        allow_release_finish.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert gov.semaphore.snapshot()["active_leases"] == 0

    async def _run_release_failure() -> None:
        sem = WeightedLeaseSemaphore(total_capacity=8, reserved_p0=2, reserved_p1=2, lease_ttl_seconds=30.0)
        aimd = WindowedMinRttAimd(initial_window=4, min_window=1, max_window=4)
        gov = QoSGovernor(semaphore=sem, aimd=aimd, circuit_breaker=CompartmentCircuitBreaker())

        async def _failing_release(token: LeaseToken | str) -> bool:
            del token
            raise RedisConnectionError("redis down during release")

        sem.release = _failing_release  # type: ignore[method-assign]
        token = await gov.acquire_for_request(CircuitCompartment.RERANKER, QoSPriority.P0_ONLINE, 1)

        async def _worker() -> str:
            async with gov.active_request(token):
                return "survived"

        assert await _worker() == "survived"

    async def _run_all() -> None:
        await _run_cancel_during_release(1)
        await _run_cancel_during_release(3)
        await _run_release_failure()

    asyncio.run(_run_all())


def test_active_request_redis_release_error_falls_back_and_retries_without_leaking_lease() -> None:
    """PR32-R03 补强: 联合释放遇 Redis 超时时回退纯 ZREM 重试并清零租约，同时保留外层取消传播。"""

    class _FlakyReleaseRedis:
        def __init__(self) -> None:
            self.leases: set[str] = set()
            self.release_calls = 0
            self.fallback_entered = asyncio.Event()

        async def eval(self, script: str, numkeys: int, *keys_and_args: Any) -> Any:
            del numkeys
            if "ZREM" in script and "KEYS[2]" in script:
                # 模拟 LUA_RELEASE_AND_RECORD_WINDOW 遇到 Redis socket_timeout
                self.fallback_entered.set()
                raise RedisConnectionError("Timeout reading from socket")
            if "ZREM" in script:
                self.release_calls += 1
                if self.release_calls == 1:
                    # 模拟首次纯 ZREM 重试也遇到瞬态断连，第二次成功清除
                    raise RedisConnectionError("transient connection reset")
                member = str(keys_and_args[1])
                removed = 1 if member in self.leases else 0
                self.leases.discard(member)
                return removed
            return 0

    async def _run() -> None:
        fake_redis = _FlakyReleaseRedis()
        sem = WeightedLeaseSemaphore(
            total_capacity=8,
            reserved_p0=2,
            reserved_p1=2,
            lease_ttl_seconds=30.0,
            redis_client=fake_redis,
            redis_key="loom_rag:qos:{test}:leases",
        )
        aimd = WindowedMinRttAimd(
            initial_window=4,
            min_window=1,
            max_window=4,
            redis_client=fake_redis,
            redis_prefix="loom_rag:qos:{test}",
        )
        gov = QoSGovernor(
            semaphore=sem,
            aimd=aimd,
            circuit_breaker=CompartmentCircuitBreaker(),
            redis_client=fake_redis,
            redis_prefix="loom_rag:qos:{test}",
        )

        token = LeaseToken(
            lease_id="lease-fallback-1",
            priority=QoSPriority.P0_ONLINE,
            weight=1,
            member="p0_online|1|lease-fallback-1",
            expires_at=time.time() + 30.0,
        )
        fake_redis.leases.add(token.member)

        async def _worker() -> str:
            async with gov.active_request(token):
                await gov.record_success_async(CircuitCompartment.RERANKER, 0.05)
                return "ok"

        task = asyncio.create_task(_worker())
        await asyncio.wait_for(fake_redis.fallback_entered.wait(), timeout=2.0)
        # 在回退重试窗口内触发外层取消，仍须完成纯 ZREM 重试清零租约并重抛 CancelledError
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        assert fake_redis.release_calls == 2
        assert fake_redis.leases == set()

    asyncio.run(_run())


def test_active_request_preserves_same_turn_cancellation_during_heartbeat_shutdown() -> None:
    """PR32-R03.2: 退出上下文前或心跳取消同拍收到外部取消时，不得吞掉 CancelledError 且租约清零。"""

    async def _run() -> None:
        sem = WeightedLeaseSemaphore(total_capacity=8, reserved_p0=2, reserved_p1=2, lease_ttl_seconds=30.0)
        aimd = WindowedMinRttAimd(initial_window=4, min_window=1, max_window=4)
        gov = QoSGovernor(semaphore=sem, aimd=aimd, circuit_breaker=CompartmentCircuitBreaker())

        # Case 1: Codex 精确复现 —— call_soon(current_task.cancel) 在退出 active_request 前一刻触发
        token1 = await gov.acquire_for_request(CircuitCompartment.RERANKER, QoSPriority.P0_ONLINE, 1)

        async def _worker_same_turn() -> str:
            async with gov.active_request(token1):
                await asyncio.sleep(0)
                cur = asyncio.current_task()
                assert cur is not None
                asyncio.get_running_loop().call_soon(cur.cancel)
            return "continued"

        t1 = asyncio.create_task(_worker_same_turn())
        with pytest.raises(asyncio.CancelledError):
            await t1
        assert t1.cancelled()
        assert gov.semaphore.snapshot()["active_leases"] == 0

        # Case 2: 在 heartbeat 收到取消但尚未退出时触发外层取消
        token2 = await gov.acquire_for_request(CircuitCompartment.RERANKER, QoSPriority.P0_ONLINE, 1)
        hb_cancelling = asyncio.Event()
        allow_hb_exit = asyncio.Event()
        orig_renew = sem.renew_while_active

        async def _slow_cancel_renew(tok: LeaseToken) -> None:
            del tok
            try:
                await asyncio.sleep(30.0)
            except asyncio.CancelledError:
                hb_cancelling.set()
                await allow_hb_exit.wait()
                raise

        sem.renew_while_active = _slow_cancel_renew  # type: ignore[method-assign]
        try:

            async def _worker_mid_hb_stop() -> str:
                async with gov.active_request(token2):
                    await asyncio.sleep(0)
                return "continued"

            t2 = asyncio.create_task(_worker_mid_hb_stop())
            await asyncio.wait_for(hb_cancelling.wait(), timeout=2.0)
            t2.cancel()
            await asyncio.sleep(0.01)
            allow_hb_exit.set()
            with pytest.raises(asyncio.CancelledError):
                await t2
            assert t2.cancelled()
            assert gov.semaphore.snapshot()["active_leases"] == 0
        finally:
            sem.renew_while_active = orig_renew  # type: ignore[method-assign]

    asyncio.run(_run())


def test_windowed_min_rtt_aimd_local_idle_recovery_and_redis_expiry_reset() -> None:
    """PR32-R10: 窗口收缩至 1 后空闲超过 window_idle_ttl_seconds，恢复至 max_window 并清空陈旧 RTT 样本。"""
    now = [1000.0]
    aimd = WindowedMinRttAimd(
        initial_window=16,
        min_window=1,
        max_window=16,
        inflation_factor=2.5,
        ewma_alpha=0.5,
        clock=lambda: now[0],
        window_idle_ttl_seconds=300,
    )
    sem = WeightedLeaseSemaphore(total_capacity=20, reserved_p0=2, reserved_p1=2)
    gov = QoSGovernor(semaphore=sem, aimd=aimd, circuit_breaker=CompartmentCircuitBreaker())

    # 建立基线并将窗口一路收缩到 1
    aimd.record_success(0.02, compartment=CircuitCompartment.EMBEDDING)
    for _ in range(6):
        now[0] += 1.0
        aimd.record_success(0.50, compartment=CircuitCompartment.EMBEDDING)
    assert aimd.current_window == 1
    assert aimd.effective_bulk_limit() == 1
    assert gov.dynamic_concurrency_limit(QoSPriority.P2_BULK, 1) == 1

    # 空闲超过 window_idle_ttl_seconds (300s)
    now[0] += 301.0
    assert aimd.effective_bulk_limit() == 16
    assert aimd.current_window == 16
    assert aimd.snapshot()["compartments"] == {}
    assert gov.dynamic_concurrency_limit(QoSPriority.P2_BULK, 1) == 16

    # 恢复后以新的 0.50s 样本重启，不再受旧 0.02s 基线误判为膨胀
    win_after_resume = aimd.record_success(0.50, compartment=CircuitCompartment.EMBEDDING)
    assert win_after_resume == 16
    assert aimd.is_compartment_inflated(CircuitCompartment.EMBEDDING) is False

    # Redis 模式下 shared_window() 在 key 过期（raw is None）时同样重置本地状态
    fake_redis = _RecordingLuaRedis()
    aimd_redis = WindowedMinRttAimd(
        initial_window=16,
        min_window=1,
        max_window=16,
        inflation_factor=2.5,
        ewma_alpha=0.5,
        clock=lambda: now[0],
        redis_client=fake_redis,
        window_idle_ttl_seconds=300,
    )
    aimd_redis.record_success(0.02, compartment=CircuitCompartment.EMBEDDING)
    for _ in range(6):
        aimd_redis.record_success(0.50, compartment=CircuitCompartment.EMBEDDING)
    assert aimd_redis.current_window == 1

    resolved = asyncio.run(aimd_redis.shared_window())
    assert resolved == 16
    assert aimd_redis.current_window == 16
    assert aimd_redis.snapshot()["compartments"] == {}
