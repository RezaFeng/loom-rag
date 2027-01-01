# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:46:00
# @Author  : yangyuexiong
# @File    : test_runtime.py
"""验证配置优先级、密钥守卫、启动失败逆序回收、表结构检查与有界同步线程池。"""

import asyncio
import io
import threading
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
from fastapi import Request
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient
from loguru import logger
from sqlalchemy import Column, Integer, Table
from sqlalchemy.ext.asyncio import create_async_engine

from app.core import config, executor, lifespan
from app.core.enums import AuthMode
from app.core.middleware import MAX_LOG_BODY_BYTES, mask_mapping
from app.core.response import api_response
from app.db import redis_client, session
from app.main import create_app
from app.models.base import Base
from app.schemas.common import ApiResponseOut
from app.schemas.system import RootHealthOut


def test_local_config_precedence(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """验证配置覆盖优先级：进程环境变量 > ENV_FILE > .env.local > .env，并拒绝非法环境名。"""
    monkeypatch.setattr(config, "BASE_DIR", tmp_path)
    monkeypatch.delenv("ENV_FILE", raising=False)
    monkeypatch.delenv("SECRET_KEY", raising=False)

    (tmp_path / ".env").write_text("SECRET_KEY=shared-env-secret\n", encoding="utf-8")
    (tmp_path / ".env.local").write_text("SECRET_KEY=local-override-secret\n", encoding="utf-8")
    files = config.resolve_env_files("development")
    assert config.BaseConfig(_env_file=files).SECRET_KEY == "local-override-secret"

    explicit_file = tmp_path / "custom.env"
    explicit_file.write_text("SECRET_KEY=explicit-file-secret\n", encoding="utf-8")
    monkeypatch.setenv("ENV_FILE", str(explicit_file))
    explicit_files = config.resolve_env_files("development")
    assert config.BaseConfig(_env_file=explicit_files).SECRET_KEY == "explicit-file-secret"

    monkeypatch.setenv("SECRET_KEY", "process-env-secret")
    assert config.BaseConfig(_env_file=explicit_files).SECRET_KEY == "process-env-secret"

    with pytest.raises(ValueError, match="不支持的运行环境"):
        config.resolve_env_files("invalid-env")


@pytest.mark.parametrize(
    ("raw_env", "expected"),
    [
        ("dev", "development"),
        ("testing", "test"),
        ("stage", "staging"),
        ("prod", "production"),
    ],
)
def test_normalize_env_aliases(raw_env: str, expected: str) -> None:
    """验证环境别名的规范化映射。"""
    assert config.normalize_env(raw_env) == expected


@pytest.mark.parametrize("environment", ["staging", "production"])
def test_weak_secret_rejected_in_protected_envs(environment: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """验证预发布与生产环境在连接外部服务前拒绝过短或空白的 SECRET_KEY。"""
    monkeypatch.setenv("ENV", environment)
    init_db_mock = AsyncMock()
    monkeypatch.setattr(lifespan, "_init_db", init_db_mock)

    app = create_app(config.BaseConfig(ENV=environment, SECRET_KEY="too-short-secret"))
    with pytest.raises(RuntimeError, match="SECRET_KEY"), TestClient(app):
        pass

    init_db_mock.assert_not_awaited()


@pytest.mark.parametrize("environment", ["staging", "production"])
def test_auth_startup_guard_rejects_dev_passthrough_and_missing_secrets(
    environment: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证预发布与生产环境启动守卫拒绝 dev_passthrough 及缺少必需密钥的 service_token/gateway_hmac 配置。"""
    monkeypatch.setenv("ENV", environment)
    init_db_mock = AsyncMock()
    monkeypatch.setattr(lifespan, "_init_db", init_db_mock)
    strong_secret = "s" * 40

    passthrough_app = create_app(
        config.BaseConfig(
            ENV=environment,
            SECRET_KEY=strong_secret,
            AUTH_MODE=AuthMode.DEV_PASSTHROUGH,
        ),
    )
    with pytest.raises(RuntimeError, match="dev_passthrough"), TestClient(passthrough_app):
        pass

    missing_token_app = create_app(
        config.BaseConfig(
            ENV=environment,
            SECRET_KEY=strong_secret,
            AUTH_MODE=AuthMode.SERVICE_TOKEN,
            AUTH_GATEWAY_TOKEN="",
            AUTH_SERVICE_CREDENTIALS_JSON="",
        ),
    )
    with pytest.raises(RuntimeError, match="AUTH_GATEWAY_TOKEN"), TestClient(missing_token_app):
        pass

    empty_json_app = create_app(
        config.BaseConfig(
            ENV=environment,
            SECRET_KEY=strong_secret,
            AUTH_MODE=AuthMode.SERVICE_TOKEN,
            AUTH_GATEWAY_TOKEN="",
            AUTH_SERVICE_CREDENTIALS_JSON="{}",
        ),
    )
    with pytest.raises(RuntimeError, match="AUTH_GATEWAY_TOKEN"), TestClient(empty_json_app):
        pass

    missing_hmac_app = create_app(
        config.BaseConfig(
            ENV=environment,
            SECRET_KEY=strong_secret,
            AUTH_MODE=AuthMode.GATEWAY_HMAC,
            AUTH_GATEWAY_HMAC_SECRET="",
        ),
    )
    with pytest.raises(RuntimeError, match="AUTH_GATEWAY_HMAC_SECRET"), TestClient(missing_hmac_app):
        pass

    bad_json_app = create_app(
        config.BaseConfig(
            ENV=environment,
            SECRET_KEY=strong_secret,
            AUTH_MODE=AuthMode.SERVICE_TOKEN,
            AUTH_SERVICE_CREDENTIALS_JSON="{not-valid-json",
        ),
    )
    with pytest.raises(RuntimeError, match="AUTH_SERVICE_CREDENTIALS_JSON"), TestClient(bad_json_app):
        pass

    # 受保护环境缺少 MCP_CURSOR_SECRET 或开启 DEBUG=True 必须拒绝启动
    cursor_secret = "mcp-cursor-secret-0123456789abcdef0123456789"
    with pytest.raises(RuntimeError, match="MCP_CURSOR_SECRET"):
        lifespan.validate_startup_security(
            config.BaseConfig(
                ENV=environment,
                SECRET_KEY=strong_secret,
                DEBUG=False,
                MCP_CURSOR_SECRET="",
                AUTH_MODE=AuthMode.SERVICE_TOKEN,
                AUTH_GATEWAY_TOKEN="valid-gw-token",
            ),
        )
    with pytest.raises(RuntimeError, match="DEBUG"):
        lifespan.validate_startup_security(
            config.BaseConfig(
                ENV=environment,
                SECRET_KEY=strong_secret,
                DEBUG=True,
                MCP_CURSOR_SECRET=cursor_secret,
                AUTH_MODE=AuthMode.SERVICE_TOKEN,
                AUTH_GATEWAY_TOKEN="valid-gw-token",
            ),
        )

    # 配置强密钥、MCP 游标密钥、关闭 DEBUG 与合法鉴权凭据时应通过启动安全守卫
    lifespan.validate_startup_security(
        config.BaseConfig(
            ENV=environment,
            SECRET_KEY=strong_secret,
            DEBUG=False,
            MCP_CURSOR_SECRET=cursor_secret,
            AUTH_MODE=AuthMode.SERVICE_TOKEN,
            AUTH_GATEWAY_TOKEN="valid-gw-token",
        ),
    )
    lifespan.validate_startup_security(
        config.BaseConfig(
            ENV=environment,
            SECRET_KEY=strong_secret,
            DEBUG=False,
            MCP_CURSOR_SECRET=cursor_secret,
            AUTH_MODE=AuthMode.GATEWAY_HMAC,
            AUTH_GATEWAY_HMAC_SECRET="valid-hmac-secret",
        ),
    )

    init_db_mock.assert_not_awaited()


def test_env_files_declare_rustfs_local_dir_and_protected_auth_mode(monkeypatch: pytest.MonkeyPatch) -> None:
    """验证内置环境预设声明 RUSTFS_LOCAL_DIR 与受保护默认鉴权模式，且仅保留两份样例模板。"""
    for env_key in (
        "AUTH_MODE",
        "RUSTFS_LOCAL_DIR",
        "AUTH_SERVICE_CREDENTIALS_JSON",
        "DB_BACKEND",
        "KB_ENABLE_CONSOLE",
        "ENV",
        "FAST_API_ENV",
        "DEBUG",
    ):
        monkeypatch.delenv(env_key, raising=False)

    dev_cfg = config.BaseConfig(ENV="development")
    test_cfg = config.BaseConfig(ENV="test")
    staging_cfg = config.BaseConfig(ENV="staging")
    prod_cfg = config.BaseConfig(ENV="production")

    assert dev_cfg.RUSTFS_LOCAL_DIR == ".loom_storage"
    assert test_cfg.RUSTFS_LOCAL_DIR == ".loom_storage"
    assert staging_cfg.RUSTFS_LOCAL_DIR == ".loom_storage"
    assert prod_cfg.RUSTFS_LOCAL_DIR == ".loom_storage"

    assert dev_cfg.DEBUG is False
    assert dev_cfg.AUTH_MODE == AuthMode.DEV_PASSTHROUGH
    assert dev_cfg.DB_BACKEND == "sqlite"
    assert test_cfg.DEBUG is False
    assert test_cfg.AUTH_MODE == AuthMode.DEV_PASSTHROUGH
    assert test_cfg.DB_BACKEND == "sqlite"
    assert test_cfg.SQLITE_DATABASE == "loom_rag_test.db"
    assert test_cfg.RUN_PORT == 8081

    assert staging_cfg.AUTH_MODE == AuthMode.SERVICE_TOKEN
    assert staging_cfg.DB_BACKEND == "postgresql"
    assert staging_cfg.KB_ENABLE_CONSOLE is False
    assert staging_cfg.ALLOW_ORIGINS == []
    assert prod_cfg.AUTH_MODE == AuthMode.SERVICE_TOKEN
    assert prod_cfg.DB_BACKEND == "postgresql"
    assert prod_cfg.KB_ENABLE_CONSOLE is False
    assert prod_cfg.ALLOW_ORIGINS == []
    assert prod_cfg.parse_service_credentials() == {}

    for retired in (".env.development", ".env.test", ".env.staging", ".env.production"):
        assert not (config.BASE_DIR / retired).exists()

    for template in (".env.example", ".env.compose.example"):
        template_path = config.BASE_DIR / template
        assert template_path.is_file()
        parsed = config.BaseConfig(_env_file=template_path)
        assert parsed.RUSTFS_LOCAL_DIR == ".loom_storage"


def test_partial_startup_reverse_cleanup(monkeypatch: pytest.MonkeyPatch) -> None:
    """验证中途启动失败时按初始化逆序回收已获取的全部外部资源。"""
    teardown_order: list[str] = []

    async def _close_executor(app: object) -> None:
        """记录线程池回收顺序。"""
        del app
        teardown_order.append("executor")

    async def _close_db() -> None:
        """记录数据库连接池回收顺序。"""
        teardown_order.append("db")

    async def _close_redis(app: object = None) -> None:
        """记录 Redis 连接池回收顺序。"""
        del app
        teardown_order.append("redis")

    async def _close_vector_store(app: object) -> None:
        """记录 Qdrant 客户端回收顺序。"""
        del app
        teardown_order.append("vector_store")

    monkeypatch.setattr(lifespan, "_init_executor", lambda cfg: object())
    monkeypatch.setattr(lifespan, "_init_db", AsyncMock())
    monkeypatch.setattr(lifespan, "_init_redis", AsyncMock(return_value=object()))
    monkeypatch.setattr(lifespan, "_init_vector_store", AsyncMock(side_effect=RuntimeError("qdrant startup failed")))
    monkeypatch.setattr(lifespan, "_shutdown_executor", _close_executor)
    monkeypatch.setattr(lifespan, "_shutdown_db", _close_db)
    monkeypatch.setattr(lifespan, "_shutdown_redis", _close_redis)
    monkeypatch.setattr(lifespan, "_shutdown_vector_store", _close_vector_store)

    app = create_app(
        config.BaseConfig(
            ENV="test",
            REDIS_ENABLED=True,
            QDRANT_ENABLED=True,
            QDRANT_URL="http://127.0.0.1:6333",
        ),
    )
    with pytest.raises(RuntimeError, match="qdrant startup failed"):
        asyncio.run(lifespan.startup_event(app))

    assert teardown_order == [
        "vector_store",
        "redis",
        "db",
        "executor",
    ]


def test_missing_schema_raises_actionable_hint(tmp_path: Path) -> None:
    """验证空库缺少映射表时抛出指向 alembic upgrade head 的可操作提示。"""
    dummy_table = Table(
        "kb_dummy_schema_check",
        Base.metadata,
        Column("id", Integer, primary_key=True),
    )
    empty_engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'empty.db'}")
    try:

        async def _verify() -> None:
            """在空连接上执行映射表检查。"""
            async with empty_engine.begin() as conn:
                await conn.run_sync(session.check_mapped_schema)

        with pytest.raises(RuntimeError, match="alembic upgrade head"):
            asyncio.run(_verify())
    finally:
        Base.metadata.remove(dummy_table)
        asyncio.run(empty_engine.dispose())


def test_bounded_sync_executor_runs_off_event_loop_thread() -> None:
    """验证有界同步线程池在独立工作线程执行阻塞函数并支持优雅关闭。"""
    executor.shutdown_sync_executor(wait=True)
    pool = executor.init_sync_executor(max_workers=2)
    try:
        assert executor.get_sync_executor() is pool

        async def _run() -> tuple[int, int, str]:
            """返回事件循环线程 ID、工作线程 ID 及线程名前缀。"""
            loop_tid = threading.get_ident()
            worker_tid, worker_name = await executor.run_in_sync_executor(
                lambda: (threading.get_ident(), threading.current_thread().name),
            )
            return loop_tid, worker_tid, worker_name

        loop_tid, worker_tid, worker_name = asyncio.run(_run())
        assert worker_tid != loop_tid
        assert worker_name.startswith("loom-sync")
    finally:
        executor.shutdown_sync_executor(wait=True)
        assert executor.get_sync_executor() is None


def test_build_async_engine_applies_pool_budget_for_postgresql_and_skips_for_sqlite(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证 PostgreSQL 异步引擎应用配置的连接池参数，且 SQLite 引擎可无冲突构建。"""
    custom_cfg = config.BaseConfig(
        ENV="test",
        DB_POOL_SIZE=7,
        DB_MAX_OVERFLOW=13,
        DB_POOL_TIMEOUT_SECONDS=25,
        DB_POOL_RECYCLE_SECONDS=1800,
    )
    monkeypatch.setattr(session, "get_config", lambda: custom_cfg)

    pg_engine = session.build_async_engine("postgresql+asyncpg://user:pass@127.0.0.1:5432/db", echo=False)
    sqlite_engine = session.build_async_engine("sqlite+aiosqlite:///:memory:", echo=False)
    try:
        assert pg_engine.pool.size() == 7
        assert pg_engine.pool._max_overflow == 13
        assert pg_engine.pool._timeout == 25
        assert pg_engine.pool._recycle == 1800
        assert sqlite_engine.url.drivername == "sqlite+aiosqlite"
    finally:
        asyncio.run(pg_engine.dispose())
        asyncio.run(sqlite_engine.dispose())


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

    dynamic_cfg = config.BaseConfig(
        ENV="test",
        REDIS_HOST="10.99.0.1",
        REDIS_PORT=6389,
        REDIS_DB=5,
        REDIS_PASSWORD="",
    )
    second_cfg = config.BaseConfig(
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
    app = create_app(config.BaseConfig(ENV="test", DEBUG=True, DOCS_ENABLE=True))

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
