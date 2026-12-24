# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:09:00
# @Author  : yangyuexiong
# @File    : test_runtime.py
"""验证配置优先级、生产密钥守卫、启动失败资源回收及表结构检查。"""

import asyncio
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import Column, Integer, Table
from sqlalchemy.ext.asyncio import create_async_engine

from app.core import config, lifespan
from app.db import session
from app.main import create_app
from app.models.base import Base


def test_local_config_precedence(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """验证开发者本地配置覆盖共享环境文件，且进程环境变量优先级最高。"""
    monkeypatch.setattr(config, "BASE_DIR", tmp_path)
    monkeypatch.delenv("ENV_FILE", raising=False)
    monkeypatch.delenv("SECRET_KEY", raising=False)

    (tmp_path / ".env.development").write_text("SECRET_KEY=shared-dev-secret\n", encoding="utf-8")
    (tmp_path / ".env.development.local").write_text("SECRET_KEY=local-override-secret\n", encoding="utf-8")

    files = config.resolve_env_files("development")
    assert config.BaseConfig(_env_file=files).SECRET_KEY == "local-override-secret"

    monkeypatch.setenv("SECRET_KEY", "process-env-secret")
    assert config.BaseConfig(_env_file=files).SECRET_KEY == "process-env-secret"


@pytest.mark.parametrize("environment", ["staging", "production"])
def test_weak_secret_rejected_in_protected_envs(environment: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """验证预发布与生产环境在连接外部服务前拒绝过短或空白的 SECRET_KEY。"""
    monkeypatch.setenv("ENV", environment)
    app = create_app(config.BaseConfig(ENV=environment, SECRET_KEY="too-short-secret"))
    with pytest.raises(RuntimeError, match="SECRET_KEY"), TestClient(app):
        pass


def test_partial_startup_cleanup(monkeypatch: pytest.MonkeyPatch) -> None:
    """验证 Redis 启动失败时会回收已初始化的数据库连接池。"""
    monkeypatch.setattr(lifespan, "_init_db", AsyncMock())
    monkeypatch.setattr(lifespan, "_init_redis", AsyncMock(side_effect=RuntimeError("redis startup failed")))
    close_db_mock = AsyncMock()
    close_redis_mock = AsyncMock()
    monkeypatch.setattr(lifespan, "_shutdown_db", close_db_mock)
    monkeypatch.setattr(lifespan, "_shutdown_redis", close_redis_mock)

    app = create_app(config.BaseConfig(ENV="test", REDIS_ENABLED=True))
    with pytest.raises(RuntimeError, match="redis startup failed"):
        asyncio.run(lifespan.startup_event(app))

    close_db_mock.assert_awaited_once()
    close_redis_mock.assert_awaited_once()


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
