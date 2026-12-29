# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:46:00
# @Author  : yangyuexiong
# @File    : test_qos_and_integrations.py
"""验证 QoS 信号量/AIMD/五舱熔断、Qdrant 混合向量契约、RustFS 卸载与 Celery 队列配置。"""

import asyncio
import json
import threading
from typing import Any

import httpx
import pytest
from celery.signals import worker_process_init, worker_process_shutdown

from app.core.config import BaseConfig
from app.core.custom_exception import CustomException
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
    ALLOWED_PAYLOAD_SCALAR_KEYS,
    HARD_RERANK_BUDGET_MS,
    PG_EVIDENCE_TARGET_NAME,
    WEIGHT_VLM_PAGE,
    CircuitCompartment,
    CircuitState,
    CompartmentCircuitBreaker,
    HybridVectorPoint,
    ModelGatewayClient,
    ModelGatewayHTTPError,
    ModelGatewayTimeoutError,
    QoSGovernor,
    QoSPriority,
    RustFSClient,
    VectorCollectionTarget,
    WeightedLeaseSemaphore,
    WindowedMinRttAimd,
    freeze_vector_contract,
)
from app.integrations.qdrant import qdrant_session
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
        CircuitCompartment.QDRANT,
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


def test_vector_store_target_payload_purity_and_contract_freeze() -> None:
    """验证混合向量点零正文标量载荷白名单、多租户集合名隔离与方案契约冻结校验。"""
    target_a = VectorCollectionTarget(
        tenant_id="tenant-a",
        kb_id="kb-1",
        generation=2,
        dimensions=1024,
        model="bge-m3",
        allow_lexical_fallback=True,
    )
    target_b = VectorCollectionTarget(
        tenant_id="tenant-a",
        kb_id="kb-2",
        generation=2,
        dimensions=1024,
        model="bge-m3",
        allow_lexical_fallback=True,
    )
    assert target_a.collection != target_b.collection
    assert target_a.collection.endswith("_g2")
    assert target_a.verified_targets == (f"qdrant:{target_a.collection}", PG_EVIDENCE_TARGET_NAME)

    point = HybridVectorPoint(
        point_id="pt-001",
        dense_vector=[1.0, 0.0],
        sparse_vector={42: 1.5},
        tenant_id="tenant-a",
        kb_id="kb-1",
        generation=2,
        doc_uid="doc-1",
        doc_version=1,
        build_uid="build-1",
        chunk_index=0,
        tags=["org_domain:信息安全", "doc_type:标准"],
    )
    payload = point.to_scalar_payload()
    assert set(payload.keys()) == ALLOWED_PAYLOAD_SCALAR_KEYS
    assert set(payload["tags"]) == {"doc_type:标准", "org_domain:信息安全", "信息安全", "标准"}

    frozen = freeze_vector_contract(
        {
            "vector_provider": "qdrant",
            "allow_lexical_fallback": True,
            "embedding": {"model": "bge-m3", "dimensions": 1024, "metric": "cosine"},
        },
        settings=BaseConfig(ENV="test", KB_STRICT_INTEGRATION=False),
    )
    assert frozen["vector_provider"] == "qdrant"
    assert frozen["allow_lexical_fallback"] is True

    with pytest.raises(CustomException) as exc_info:
        freeze_vector_contract(
            {
                "vector_provider": "retired_backend",
                "embedding": {"model": "bge-m3", "dimensions": 1024, "metric": "cosine"},
            },
            settings=BaseConfig(ENV="test", KB_STRICT_INTEGRATION=False),
        )
    assert exc_info.value.status_code == 422
    assert exc_info.value.custom_code == 42214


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


def test_qdrant_session_ownership_and_isolation(monkeypatch: pytest.MonkeyPatch) -> None:
    """并发借用与退出顺序不影响持有者，凭据变更和重新进入时使用新连接。"""
    from qdrant_client import AsyncQdrantClient

    closed: list[AsyncQdrantClient] = []
    original_close = AsyncQdrantClient.close

    async def record_close(client: AsyncQdrantClient) -> None:
        closed.append(client)
        await original_close(client)

    monkeypatch.setattr(AsyncQdrantClient, "close", record_close)
    settings = BaseConfig(ENV="test", QDRANT_URL="https://localhost:6333", QDRANT_API_KEY="a")

    async def borrow() -> AsyncQdrantClient:
        async with qdrant_session(settings) as client:
            await asyncio.sleep(0)
            return client

    async def run() -> None:
        async with qdrant_session(settings) as owner:
            assert await asyncio.gather(borrow(), borrow()) == [owner, owner]
            async with qdrant_session(settings.model_copy(update={"QDRANT_API_KEY": "b"})) as other:
                assert other is not owner
            assert closed == [other]
        assert closed == [other, owner]
        fresh = await borrow()
        assert fresh is not owner
        assert closed == [other, owner, fresh]

    asyncio.run(run())
