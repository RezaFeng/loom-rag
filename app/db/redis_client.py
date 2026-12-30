# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:06:00
# @Author  : yangyuexiong
# @File    : redis_client.py
"""异步 Redis 连接池生命周期管理。"""

from loguru import logger
from redis.asyncio import Redis

from app.core.config import get_config

redis_pool: Redis | None = None


async def create_redis_connection_pool(force: bool = False) -> Redis:
    """返回共享 Redis 异步客户端，可按需重建连接池。"""
    global redis_pool
    if redis_pool and not force:
        return redis_pool
    if redis_pool and force:
        await close_redis_connection_pool()
    config = get_config()
    redis_pool = Redis.from_url(
        config.redis_url,
        socket_connect_timeout=0.5,
        socket_timeout=1.0,
        max_connections=64,
    )
    logger.info("Redis 连接池已创建")
    return redis_pool


async def close_redis_connection_pool() -> None:
    """关闭并清空共享 Redis 连接池。"""
    global redis_pool
    if redis_pool is not None:
        close_method = getattr(redis_pool, "aclose", None)
        if close_method is not None:
            await close_method()
        else:
            await redis_pool.close()
        redis_pool = None
        logger.info("Redis 连接池已关闭")


async def get_redis_pool() -> Redis:
    """获取已初始化的共享 Redis 客户端。"""
    if redis_pool is None:
        raise RuntimeError("Redis 连接池未初始化，请配置 REDIS_ENABLED=true 并启动服务")
    return redis_pool
