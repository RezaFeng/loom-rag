# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:46:00
# @Author  : yangyuexiong
# @File    : test_stage1_audit_fixes.py
"""验证阶段 1 审计修复：Worker 持久化事件循环、Beat 调度、模型网关 QoS 集成、动态配置与日志脱敏边界。"""

import asyncio
import io
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import httpx
import pytest
from fastapi import Request
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient
from loguru import logger

from app.core.config import BaseConfig
from app.core.custom_exception import QoSDeferred
from app.core.enums import CircuitCompartment, QoSPriority
from app.core.middleware import MAX_LOG_BODY_BYTES, mask_mapping
from app.core.response import api_response
from app.db import redis_client, session
from app.integrations import (
    HARD_RERANK_BUDGET_MS,
    CompartmentCircuitBreaker,
    ModelGatewayClient,
    ModelGatewayHTTPError,
    ModelGatewayQoSRejectedError,
    ModelGatewayTimeoutError,
    QoSGovernor,
    WeightedLeaseSemaphore,
    WindowedMinRttAimd,
)
from app.main import create_app
from app.schemas.common import ApiResponseOut
from app.schemas.system import RootHealthOut
from app.tasks import celery_app as celery_module


def test_run_in_worker_loop_reuses_loop_and_resets_on_shutdown(monkeypatch: pytest.MonkeyPatch) -> None:
    """验证 run_in_worker_loop 在同进程多次调用复用同一事件循环，并在 shutdown 后干净关闭重置。"""
    celery_module.close_worker_loop()
    try:

        async def _current_loop_id() -> int:
            """返回当前运行事件循环的对象标识。"""
            return id(asyncio.get_running_loop())

        first_loop_id = celery_module.run_in_worker_loop(_current_loop_id())
        second_loop_id = celery_module.run_in_worker_loop(_current_loop_id())
        assert first_loop_id == second_loop_id

        active_loop = celery_module.get_worker_loop()
        assert id(active_loop) == first_loop_id
        assert not active_loop.is_closed()

        close_redis_mock = AsyncMock()
        close_db_mock = AsyncMock()
        monkeypatch.setattr(redis_client, "close_redis_connection_pool", close_redis_mock)
        monkeypatch.setattr(session, "close_db", close_db_mock)

        celery_module.on_worker_process_shutdown()

        close_redis_mock.assert_awaited_once()
        close_db_mock.assert_awaited_once()
        assert active_loop.is_closed()
        assert celery_module._WORKER_LOOP is None

        # shutdown 后再次调用应懒创建新的可用事件循环
        recreated_loop_id = celery_module.run_in_worker_loop(_current_loop_id())
        assert recreated_loop_id != first_loop_id
    finally:
        celery_module.close_worker_loop()


def test_celery_beat_schedule_contains_reconciler_and_outbox_entries() -> None:
    """验证 DOMAIN-006：Celery Beat 仅调度周期维护任务，不重复 pg-dispatcher 的派发与对账循环。"""
    app = celery_module.create_celery_app()
    beat_schedule = app.conf.beat_schedule
    assert isinstance(beat_schedule, dict)

    entries_by_task = {entry["task"]: entry for entry in beat_schedule.values()}
    assert "loom_rag.reconcile_orphan_objects" in entries_by_task
    assert entries_by_task["loom_rag.reconcile_orphan_objects"]["schedule"] == pytest.approx(3600.0)
    assert "loom_rag.reconcile_stale_documents" not in entries_by_task
    assert "loom_rag.dispatch_outbox_batch" not in entries_by_task


def test_model_gateway_invokes_qos_governor_lifecycle_on_success_and_failure() -> None:
    """验证 ModelGatewayClient 在成功、429/503、超时与拒绝时正确调用 QoSGovernor 的租约与反馈接口。"""
    events: list[tuple[str, Any]] = []

    class _SpyQoSGovernor(QoSGovernor):
        """记录 acquire/record_success/record_failure_async/release 调用轨迹的治理器。"""

        async def acquire(
            self,
            compartment: CircuitCompartment | str,
            priority: QoSPriority | str,
            weight: int = 1,
            lease_id: str | None = None,
            ttl_seconds: float | None = None,
        ) -> Any:
            """代理申请租约并记录调用参数。"""
            token = await super().acquire(
                compartment=compartment,
                priority=priority,
                weight=weight,
                lease_id=lease_id,
                ttl_seconds=ttl_seconds,
            )
            events.append(("acquire", compartment, priority, token is not None))
            return token

        def record_success(self, compartment: CircuitCompartment | str, rtt_seconds: float | None = None) -> None:
            """代理成功回报并记录调用参数。"""
            events.append(("record_success", compartment, rtt_seconds))
            super().record_success(compartment, rtt_seconds=rtt_seconds)

        async def record_success_async(self, compartment: CircuitCompartment | str, rtt_seconds: float) -> None:
            """代理异步成功回报并记录调用参数。"""
            events.append(("record_success_async", compartment, rtt_seconds))
            await super().record_success_async(compartment, rtt_seconds=rtt_seconds)

        async def record_failure_async(self, compartment: CircuitCompartment | str, status_code: int | None = None) -> bool:
            """代理异步失败回报并记录状态码。"""
            events.append(("record_failure_async", compartment, status_code))
            return await super().record_failure_async(compartment, status_code=status_code)

        async def release(self, token: Any) -> bool:
            """代理租约释放并记录调用。"""
            released = await super().release(token)
            events.append(("release", released))
            return released

    governor = _SpyQoSGovernor(
        semaphore=WeightedLeaseSemaphore(total_capacity=8, reserved_p0=2, reserved_p1=2),
        aimd=WindowedMinRttAimd(initial_window=4, max_window=4),
        circuit_breaker=CompartmentCircuitBreaker(failure_threshold=5, recovery_timeout_seconds=10.0),
    )

    seen_timeouts: list[float] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        """模拟 chat_completions、embeddings、rerank 成功与 429/超时失败。"""
        timeout_ext = request.extensions.get("timeout", {})
        if isinstance(timeout_ext, dict) and "read" in timeout_ext:
            seen_timeouts.append(float(timeout_ext["read"]))

        if request.url.path == "/v1/rate-limited":
            return httpx.Response(429, json={"detail": "rate limited"})
        if request.url.path == "/v1/timeout":
            raise httpx.ReadTimeout("timed out")
        return httpx.Response(200, json={"path": request.url.path, "ok": True})

    gateway = ModelGatewayClient(
        base_url="http://model-gateway.local",
        rerank_timeout_ms=900,
        transport=httpx.MockTransport(_handler),
        qos_governor=governor,
    )

    async def _verify() -> None:
        """验证成功调用、429 限流、超时与租约耗尽拒绝时的完整治理生命周期。"""
        try:
            chat_res = await gateway.chat_completions({"messages": []}, priority=QoSPriority.P0_ONLINE)
            assert chat_res["ok"] is True

            emb_res = await gateway.embeddings({"input": ["a"]}, priority=QoSPriority.P1_FASTTRACK)
            assert emb_res["ok"] is True

            rerank_res = await gateway.rerank({"query": "q", "documents": ["d"]}, priority=QoSPriority.P0_ONLINE, timeout_seconds=2.0)
            assert rerank_res["ok"] is True
            assert seen_timeouts[-1] == pytest.approx(HARD_RERANK_BUDGET_MS / 1000.0)

            with pytest.raises(ModelGatewayHTTPError) as http_exc:
                await gateway.post_json("/v1/rate-limited", {"x": 1}, priority=QoSPriority.P0_ONLINE)
            assert http_exc.value.status_code == 429

            with pytest.raises(ModelGatewayTimeoutError):
                await gateway.post_json("/v1/timeout", {"x": 1}, priority=QoSPriority.P0_ONLINE, timeout_seconds=0.1)

            # 429 触发冷却后，P2_BULK 应被 QoS 治理延后（QoSDeferred）且不发生租约泄漏
            with pytest.raises(QoSDeferred) as defer_exc:
                await gateway.embeddings({"input": ["bulk"]}, priority=QoSPriority.P2_BULK)
            assert defer_exc.value.reason == "pool_cooldown"

            assert governor.semaphore.snapshot()["active_leases"] == 0

            # P0_ONLINE 无视 pool_cooldown，但熔断器开启（OPEN）时必须直接抛出 ModelGatewayQoSRejectedError 且不发生租约泄漏
            for _ in range(5):
                governor.circuit_breaker.record_failure(CircuitCompartment.EMBEDDING)
            with pytest.raises(ModelGatewayQoSRejectedError):
                await gateway.embeddings({"input": ["online"]}, priority=QoSPriority.P0_ONLINE)
            assert governor.semaphore.snapshot()["active_leases"] == 0
        finally:
            await gateway.close()

    asyncio.run(_verify())

    assert ("acquire", CircuitCompartment.LLM_TAGGING, QoSPriority.P0_ONLINE, True) in events
    assert ("acquire", CircuitCompartment.EMBEDDING, QoSPriority.P1_FASTTRACK, True) in events
    assert ("acquire", CircuitCompartment.RERANKER, QoSPriority.P0_ONLINE, True) in events
    assert any(item[0] == "record_success_async" and item[1] == CircuitCompartment.LLM_TAGGING and item[2] >= 0.0 for item in events)
    assert ("record_failure_async", CircuitCompartment.LLM_TAGGING, 429) in events
    assert ("record_failure_async", CircuitCompartment.LLM_TAGGING, None) in events
    assert events.count(("release", True)) == 5


def test_db_and_redis_modules_do_not_cache_project_config_at_import(monkeypatch: pytest.MonkeyPatch) -> None:
    """验证 app/db/session.py 与 app/db/redis_client.py 不在模块级缓存 project_config，动态读取 get_config()。"""
    assert not hasattr(session, "project_config")
    assert not hasattr(redis_client, "project_config")

    captured_urls: list[str] = []

    class _DummyRedis:
        """用于记录创建 URL 与关闭行为的假 Redis 客户端。"""

        async def aclose(self) -> None:
            """模拟异步关闭连接池。"""
            return None

    def _fake_from_url(url: str) -> _DummyRedis:
        """记录 Redis.from_url 收到的动态连接串。"""
        captured_urls.append(url)
        return _DummyRedis()

    dynamic_cfg = BaseConfig(
        ENV="test",
        REDIS_HOST="10.99.0.1",
        REDIS_PORT=6389,
        REDIS_DB=5,
        REDIS_PASSWORD="",
    )
    second_cfg = BaseConfig(
        ENV="test",
        REDIS_HOST="10.99.0.2",
        REDIS_PORT=6390,
        REDIS_DB=6,
        REDIS_PASSWORD="",
    )
    active_cfg = [dynamic_cfg]
    monkeypatch.setattr(redis_client, "get_config", lambda: active_cfg[0])
    monkeypatch.setattr(redis_client.Redis, "from_url", staticmethod(_fake_from_url))

    async def _verify() -> None:
        """验证 create_redis_connection_pool 每次按需重建均动态读取最新 get_config()。"""
        try:
            await redis_client.create_redis_connection_pool(force=True)
            active_cfg[0] = second_cfg
            await redis_client.create_redis_connection_pool(force=True)
            assert captured_urls == [
                dynamic_cfg.redis_url,
                second_cfg.redis_url,
            ]
        finally:
            await redis_client.close_redis_connection_pool()

    asyncio.run(_verify())


def test_middleware_bounds_and_redacts_debug_body_logging_and_root_health_response_model(isolated_db: Path) -> None:
    """验证 DEBUG 请求体日志受 4096 字节上限与跳过二进制上传约束、脱敏敏感与用户内容字段，以及 root_health 声明 response_model。"""
    del isolated_db

    # 1. 验证 mask_mapping 脱敏全部敏感与用户内容字段，同时保留非敏感 HTTP 头
    redacted = mask_mapping(
        {
            "query": "sensitive user question",
            "content": "sensitive document text",
            "authorization": "Bearer abc",
            "api_key": "key-123",
            "password": "pw-456",
            "token": "tok-789",
            "content-type": "application/json",
            "model": "qwen-test",
        },
        set(),
    )
    for key in ("query", "content", "authorization", "api_key", "password", "token"):
        assert redacted[key] == "***"
    assert redacted["content-type"] == "application/json"
    assert redacted["model"] == "qwen-test"

    # 2. 验证应用中间件行为与 root_health response_model
    app = create_app(BaseConfig(ENV="test", DEBUG=True, DOCS_ENABLE=True))

    root_routes = [route for route in app.routes if isinstance(route, APIRoute) and route.path == "/"]
    assert len(root_routes) == 1
    assert root_routes[0].response_model == ApiResponseOut[RootHealthOut]

    @app.post("/v1/test-debug-body", summary="测试有界请求体日志")
    async def _debug_body(request: Request) -> Any:
        """返回收到的请求体长度。"""
        raw = await request.body()
        return api_response(data={"bytes": len(raw)})

    log_stream = io.StringIO()
    sink_id = logger.add(log_stream, format="{message}")
    try:
        with TestClient(app) as client:
            # 2a. 小 JSON 请求体：记录日志并脱敏 query/content/token/api_key/password/authorization
            small_resp = client.post(
                "/v1/test-debug-body",
                json={
                    "query": "user-secret-query-text",
                    "content": "user-secret-doc-content",
                    "authorization": "Bearer secret-auth",
                    "api_key": "secret-api-key",
                    "password": "secret-password",
                    "token": "secret-token",
                    "safe_field": "visible-value",
                },
            )
            assert small_resp.status_code == 200

            # 2b. 超过 4096 字节的 JSON 请求体：不得记录完整请求体内容，仅记录截断标记与大小
            oversized_marker = "OVERSIZED_BODY_SENTINEL_"
            oversized_resp = client.post(
                "/v1/test-debug-body",
                json={"note": oversized_marker + ("x" * (MAX_LOG_BODY_BYTES + 256))},
            )
            assert oversized_resp.status_code == 200

            # 2c. multipart 文件上传与二进制流：跳过请求体日志
            multipart_resp = client.post(
                "/v1/test-debug-body",
                files={"file": ("sample.bin", b"MULTIPART_BINARY_SENTINEL", "application/octet-stream")},
            )
            assert multipart_resp.status_code == 200

            binary_resp = client.post(
                "/v1/test-debug-body",
                content=b"RAW_BINARY_SENTINEL",
                headers={"Content-Type": "application/octet-stream"},
            )
            assert binary_resp.status_code == 200

            # 2d. 验证根路径接口正常返回且 OpenAPI Schema 注册了明确模型
            root_resp = client.get("/")
            assert root_resp.status_code == 200
            assert root_resp.json()["data"]["status"] == "ok"
            openapi = client.get("/openapi.json").json()
            root_schema = openapi["paths"]["/"]["get"]["responses"]["200"]["content"]["application/json"]["schema"]
            assert "$ref" in root_schema
    finally:
        logger.remove(sink_id)

    output = log_stream.getvalue()
    assert "visible-value" in output
    assert "user-secret-query-text" not in output
    assert "user-secret-doc-content" not in output
    assert "secret-auth" not in output
    assert "secret-api-key" not in output
    assert "secret-password" not in output
    assert "secret-token" not in output
    assert oversized_marker not in output
    assert '"body_truncated": true' in output
    assert "MULTIPART_BINARY_SENTINEL" not in output
    assert "RAW_BINARY_SENTINEL" not in output
    assert '"body_skipped": "binary_or_multipart"' in output
