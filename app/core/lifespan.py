# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:06:00
# @Author  : yangyuexiong
# @File    : lifespan.py
"""应用启动与关闭生命周期管理。"""

import datetime
import os
import platform
import threading
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from loguru import logger

from app.core.config import BaseConfig, get_config, normalize_env
from app.core.enums import Environment
from app.db.redis_client import close_redis_connection_pool, create_redis_connection_pool
from app.db.session import close_db, init_db

project_config = get_config()


def _log_startup_info(config: BaseConfig) -> None:
    """记录应用启动时的环境、进程与线程信息。"""
    fast_api_env = os.getenv("FAST_API_ENV") or os.getenv("ENV") or config.ENV
    logger.info(">>> startup")
    logger.info(f"时间: {datetime.datetime.now()}")
    logger.info(f"操作系统: {platform.system()}")
    logger.info(f"当前环境: {fast_api_env} (config: {config.ENV_NAME})")
    logger.info(f"进程 PID: {os.getpid()} / 父进程 PPID: {os.getppid()} / 线程 ID: {threading.get_ident()}")


async def _init_db() -> None:
    """初始化数据库连接池并核对映射结构。"""
    await init_db()


async def _init_redis() -> None:
    """初始化 Redis 连接池并校验连通性。"""
    pool = await create_redis_connection_pool()
    await pool.ping()
    logger.info(">>> Redis 连接池初始化完成")


async def _shutdown_redis() -> None:
    """关闭 Redis 连接池并记录异常。"""
    try:
        await close_redis_connection_pool()
    except Exception:
        logger.exception(">>> Redis 连接池关闭失败")


async def _shutdown_db() -> None:
    """关闭数据库连接池并记录异常。"""
    try:
        await close_db()
    except Exception:
        logger.exception(">>> 数据库连接池关闭失败")


async def startup_event(app: FastAPI) -> None:
    """执行应用启动校验与外部资源初始化，失败时回收已获取资源。"""
    config: BaseConfig = getattr(app.state, "settings", None) or project_config
    _log_startup_info(config)

    protected_envs = {
        Environment.STAGING.value,
        Environment.PRODUCTION.value,
    }
    runtime_env = normalize_env(os.getenv("FAST_API_ENV") or os.getenv("ENV") or config.ENV_NAME)
    if (config.ENV_NAME in protected_envs or runtime_env in protected_envs) and len(config.SECRET_KEY.strip()) < 32:
        raise RuntimeError("生产和预发布环境必须配置至少 32 字符的 SECRET_KEY")

    try:
        app.state.project_config = config.model_dump()
        await _init_db()
        if config.REDIS_ENABLED:
            await _init_redis()
    except Exception:
        logger.exception("应用启动失败，开始回收已初始化资源")
        await _shutdown_redis()
        await _shutdown_db()
        raise


async def shutdown_event(app: FastAPI) -> None:
    """执行应用关闭资源清理。"""
    del app
    logger.info(">>> shutdown")
    await _shutdown_redis()
    await _shutdown_db()


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """FastAPI 应用生命周期上下文管理器。"""
    await startup_event(app)
    try:
        yield
    finally:
        await shutdown_event(app)
