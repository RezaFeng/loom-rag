# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:46:00
# @Author  : yangyuexiong
# @File    : test_alembic_and_lifespan.py
"""验证应用完整生命周期启动/逆序关闭与隔离 SQLite 下的组件装配。"""

from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from fastapi.testclient import TestClient

from app.core import lifespan
from app.core.config import BaseConfig
from app.core.executor import get_sync_executor
from app.integrations.model_gateway import ModelGatewayProbeResult, ModelGatewayProbeState
from app.main import create_app


def test_full_lifespan_startup_and_reverse_shutdown(isolated_db: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """验证隔离 SQLite 与模拟外部客户端下的完整启动、app.state 装配、健康摘要及关闭回收。"""
    del isolated_db
    close_events: list[str] = []

    class _FakeRedis:
        """模拟异步 Redis 客户端。"""

        async def ping(self) -> bool:
            """返回连通性成功。"""
            return True

    class _FakeVectorStore:
        """模拟 Qdrant 混合向量存储异步客户端。"""

        async def ping(self) -> dict[str, str]:
            """返回连通性成功。"""
            return {"status": "ok", "provider": "qdrant"}

        async def close(self) -> None:
            """记录关闭顺序。"""
            close_events.append("qdrant")

    class _FakeRustFS:
        """模拟 RustFS 异步客户端。"""

        async def ping(self) -> bool:
            """返回连通性成功。"""
            return True

        async def close(self) -> None:
            """记录关闭顺序。"""
            close_events.append("rustfs")

    class _FakeModelGateway:
        """模拟模型网关异步客户端。"""

        async def probe_health(
            self,
            *,
            timeout_seconds: float = 1.5,
            required_models: tuple[str, ...] = (),
        ) -> ModelGatewayProbeResult:
            """返回健康的模型网关探测结果。"""
            del timeout_seconds, required_models
            return ModelGatewayProbeResult(
                state=ModelGatewayProbeState.AVAILABLE,
                is_healthy=True,
                detail="连接正常",
            )

        async def close(self) -> None:
            """记录关闭顺序。"""
            close_events.append("model_gateway")

    async def _fake_close_redis() -> None:
        """记录 Redis 关闭顺序。"""
        close_events.append("redis")

    async def _fake_close_db() -> None:
        """记录数据库关闭顺序。"""
        close_events.append("db")

    monkeypatch.setattr(lifespan, "create_redis_connection_pool", AsyncMock(return_value=_FakeRedis()))
    monkeypatch.setattr(lifespan, "close_redis_connection_pool", _fake_close_redis)
    monkeypatch.setattr(lifespan, "close_db", _fake_close_db)
    monkeypatch.setattr(lifespan.QdrantHybridVectorStore, "from_settings", classmethod(lambda cls, cfg: _FakeVectorStore()))
    monkeypatch.setattr(lifespan.RustFSClient, "from_settings", classmethod(lambda cls, cfg, sync_runner=None: _FakeRustFS()))
    monkeypatch.setattr(lifespan.ModelGatewayClient, "from_settings", classmethod(lambda cls, cfg, qos_governor=None: _FakeModelGateway()))

    app = create_app(
        BaseConfig(
            ENV="test",
            REDIS_ENABLED=True,
            QDRANT_ENABLED=True,
            RUSTFS_ENABLED=True,
            MODEL_GATEWAY_BASE_URL="http://model-gateway.local",
            EXECUTOR_SYNC_MAX_WORKERS=4,
        ),
    )

    with TestClient(app) as client:
        assert app.state.sync_executor is not None
        assert get_sync_executor() is app.state.sync_executor
        assert app.state.redis_client is not None
        assert app.state.vector_store is not None
        assert app.state.rustfs_client is not None
        assert app.state.model_gateway is not None
        assert app.state.qos_governor is not None

        resp = client.get("/v1/health")
        assert resp.status_code == 200
        components = resp.json()["data"]["components"]
        assert components["executor"]["enabled"] is True
        assert components["database"]["enabled"] is True
        assert components["redis"]["enabled"] is True
        assert components["qdrant"]["enabled"] is True
        assert components["rustfs"]["enabled"] is True
        assert components["model_gateway"]["enabled"] is True
        assert components["qos_governor"]["detail"] == "redis"

    # 验证退出后按逆序关闭全部资源并清空同步线程池
    assert close_events == [
        "model_gateway",
        "rustfs",
        "qdrant",
        "redis",
        "db",
    ]
    assert get_sync_executor() is None
    assert app.state.sync_executor is None
    assert app.state.model_gateway is None
    assert app.state.qos_governor is None
