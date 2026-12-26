# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:08:00
# @Author  : yangyuexiong
# @File    : env.py
"""Alembic 异步数据库迁移环境配置。"""

import asyncio
from logging.config import fileConfig
from typing import Any

from alembic import context
from sqlalchemy import Connection
from sqlalchemy.ext.asyncio import create_async_engine

import app.models  # noqa: F401 - 注册业务 ORM 模型至 Base.metadata 供自动探测。
from app.core.config import get_config
from app.models.base import Base, ShanghaiDateTime

config = context.config
if config.config_file_name:
    fileConfig(config.config_file_name)

target_metadata = Base.metadata


def render_column_type(kind: str, item: Any, _context: Any) -> str | bool:
    """将自定义 ShanghaiDateTime 类型渲染为标准 SQLAlchemy DateTime(timezone=True)。"""
    if kind == "type" and isinstance(item, ShanghaiDateTime):
        return "sa.DateTime(timezone=True)"
    return False


def run_migrations_offline() -> None:
    """离线模式生成迁移 SQL，不建立实际数据库连接。"""
    context.configure(
        url=get_config().database_url,
        target_metadata=target_metadata,
        render_item=render_column_type,
        literal_binds=True,
        dialect_opts={
            "paramstyle": "named",
        },
    )
    with context.begin_transaction():
        context.run_migrations()


def run_sync_migrations(connection: Connection) -> None:
    """在已建立的同步连接事务上下文中执行迁移。"""
    context.configure(
        connection=connection,
        target_metadata=target_metadata,
        render_item=render_column_type,
    )
    with context.begin_transaction():
        context.run_migrations()


async def run_migrations_online() -> None:
    """创建异步数据库引擎执行迁移并在完成后释放连接池。"""
    engine = create_async_engine(get_config().database_url, pool_pre_ping=True)
    try:
        async with engine.connect() as connection:
            await connection.run_sync(run_sync_migrations)
    finally:
        await engine.dispose()


if context.is_offline_mode():
    run_migrations_offline()
else:
    asyncio.run(run_migrations_online())
