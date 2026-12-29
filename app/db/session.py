# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:06:00
# @Author  : yangyuexiong
# @File    : session.py
"""异步 SQLAlchemy 2.0 引擎与请求级会话管理。"""

from collections.abc import AsyncGenerator
from typing import Any

from loguru import logger
from sqlalchemy import Connection, inspect, text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine

import app.models  # noqa: F401 - 注册所有 ORM 模型以校验数据库表结构。
from app.core.config import get_config
from app.models.base import Base


def build_async_engine(database_url: str | None = None, echo: bool | None = None) -> AsyncEngine:
    """构建异步 SQLAlchemy 数据库引擎。"""
    config = get_config()
    url = database_url or config.database_url
    enable_echo = config.DEBUG if echo is None else echo
    engine_kwargs: dict[str, Any] = {
        "pool_pre_ping": True,
        "echo": enable_echo,
        "hide_parameters": True,
    }
    if not url.startswith("sqlite"):
        engine_kwargs.update(
            {
                "pool_size": config.DB_POOL_SIZE,
                "max_overflow": config.DB_MAX_OVERFLOW,
                "pool_timeout": config.DB_POOL_TIMEOUT_SECONDS,
                "pool_recycle": config.DB_POOL_RECYCLE_SECONDS,
            },
        )
    return create_async_engine(url, **engine_kwargs)


engine = build_async_engine()
AsyncSessionLocal = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)


def configure_engine(new_engine: AsyncEngine) -> None:
    """替换当前模块级引擎与会话工厂，便于测试环境切换隔离数据库。"""
    global engine, AsyncSessionLocal
    engine = new_engine
    AsyncSessionLocal = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)


async def get_db_session() -> AsyncGenerator[AsyncSession, None]:
    """提供请求级异步数据库会话并在请求结束时关闭。"""
    async with AsyncSessionLocal() as session:
        yield session


def check_mapped_schema(connection: Connection) -> None:
    """启动时核对 ORM 映射所需的表和列是否已完成 Alembic 迁移。"""
    inspector = inspect(connection)
    existing_tables = set(inspector.get_table_names())
    for table in Base.metadata.sorted_tables:
        if table.name not in existing_tables:
            raise RuntimeError(f"数据库缺少表 {table.name}；请先执行 uv run alembic upgrade head")
        existing_columns = {column["name"] for column in inspector.get_columns(table.name)}
        missing_columns = {column.name for column in table.columns} - existing_columns
        if missing_columns:
            first_missing = sorted(missing_columns)[0]
            raise RuntimeError(f"数据库缺少列 {table.name}.{first_missing}；请先执行 uv run alembic upgrade head")


async def check_database_runtime(conn: AsyncConnection) -> None:
    """在迁移、启动和就绪检查时核实数据库运行版本。"""
    if conn.dialect.name == "sqlite":
        await conn.execute(text("SELECT 1"))
        return
    version = await conn.scalar(text("SHOW server_version_num"))
    if version != "190000":
        raise RuntimeError(f"需要 PostgreSQL 19.0，实际 server_version_num={version}")


async def init_db() -> None:
    """校验数据库连接可用性并核对已迁移表结构。"""
    async with engine.begin() as conn:
        await check_database_runtime(conn)
        await conn.run_sync(check_mapped_schema)
    logger.info(">>> 数据库连接池初始化完成")


async def close_db() -> None:
    """释放异步数据库引擎连接池。"""
    await engine.dispose()
    logger.info(">>> 数据库连接池已关闭")
