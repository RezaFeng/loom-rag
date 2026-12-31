# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:45:00
# @Author  : yangyuexiong
# @File    : lifespan.py
"""应用启动与关闭生命周期管理。"""

import os
import platform
import threading
from collections.abc import AsyncIterator, Awaitable, Callable
from concurrent.futures import ThreadPoolExecutor
from contextlib import AsyncExitStack, asynccontextmanager
from types import SimpleNamespace
from typing import Any

from fastapi import FastAPI
from loguru import logger

from app.components.builtin import ensure_builtin_operators_registered
from app.core.config import BaseConfig, get_config, normalize_env
from app.core.enums import AuthMode, Environment, ServiceStatus
from app.core.executor import (
    init_bulk_sync_executor,
    init_sync_executor,
    run_in_sync_executor,
    shutdown_bulk_sync_executor,
    shutdown_sync_executor,
)
from app.db.redis_client import close_redis_connection_pool, create_redis_connection_pool
from app.db.session import close_db, init_db
from app.integrations.model_gateway import ModelGatewayClient
from app.integrations.qdrant import QdrantHybridVectorStore, qdrant_session
from app.integrations.qos import QoSGovernor
from app.integrations.storage import RustFSClient
from app.integrations.vector_store import HybridVectorStore
from app.integrations.vision_spi import VisionProviderRegistry
from app.models.base import shanghai_now
from app.schemas.system import ComponentHealthOut
from app.services.health_service import MODEL_GATEWAY_CAPABILITIES, VISION_CAPABILITIES


def _log_startup_info(config: BaseConfig) -> None:
    """记录应用启动时的环境、进程与线程信息。"""
    fast_api_env = os.getenv("FAST_API_ENV") or os.getenv("ENV") or config.ENV
    logger.info(">>> startup")
    logger.info(f"时间: {shanghai_now()}")
    logger.info(f"操作系统: {platform.system()}")
    logger.info(f"当前环境: {fast_api_env} (config: {config.ENV_NAME})")
    logger.info(f"进程 PID: {os.getpid()} / 父进程 PPID: {os.getppid()} / 线程 ID: {threading.get_ident()}")


def _init_executor(config: BaseConfig) -> ThreadPoolExecutor:
    """初始化全局有界 P0 同步线程池。"""
    executor = init_sync_executor(config.EXECUTOR_SYNC_MAX_WORKERS)
    logger.info(f">>> 同步线程池初始化完成: max_workers={config.EXECUTOR_SYNC_MAX_WORKERS}")
    return executor


def _init_bulk_executor(config: BaseConfig) -> ThreadPoolExecutor:
    """初始化隔离批量/后台有界同步线程池。"""
    executor = init_bulk_sync_executor(config.EXECUTOR_BULK_SYNC_MAX_WORKERS)
    logger.info(f">>> 批量同步线程池初始化完成: max_workers={config.EXECUTOR_BULK_SYNC_MAX_WORKERS}")
    return executor


async def _shutdown_executor(app: FastAPI) -> None:
    """关闭隔离批量线程池与全局 P0 同步线程池并清理应用状态引用。"""
    try:
        shutdown_bulk_sync_executor(wait=True)
    except Exception:  # noqa: BLE001
        logger.exception(">>> 批量同步线程池关闭失败")
    finally:
        app.state.bulk_sync_executor = None
    try:
        shutdown_sync_executor(wait=True)
    except Exception:  # noqa: BLE001
        logger.exception(">>> 同步线程池关闭失败")
    finally:
        app.state.sync_executor = None


async def _init_db() -> None:
    """初始化数据库连接池并核对映射结构。"""
    await init_db()


async def _shutdown_db() -> None:
    """关闭数据库连接池并记录异常。"""
    try:
        await close_db()
    except Exception:  # noqa: BLE001
        logger.exception(">>> 数据库连接池关闭失败")


async def _init_redis() -> Any:
    """初始化 Redis 连接池并校验连通性。"""
    pool = await create_redis_connection_pool()
    await pool.ping()
    logger.info(">>> Redis 连接池初始化完成")
    return pool


async def _shutdown_redis(app: FastAPI | None = None) -> None:
    """关闭 Redis 连接池并记录异常。"""
    try:
        await close_redis_connection_pool()
    except Exception:  # noqa: BLE001
        logger.exception(">>> Redis 连接池关闭失败")
    finally:
        if app is not None:
            app.state.redis_client = None


async def _init_vector_store(config: BaseConfig) -> HybridVectorStore:
    """初始化 Qdrant 单引擎混合向量存储并探测节点连通性。"""
    store = QdrantHybridVectorStore.from_settings(config)
    try:
        await store.ping()
    except Exception as exc:
        await store.close()
        raise RuntimeError(f"Qdrant 检索引擎连通性探测失败: {exc}") from exc
    logger.info(">>> Qdrant 混合向量存储客户端初始化完成")
    return store


async def _shutdown_vector_store(app: FastAPI) -> None:
    """关闭 Qdrant 客户端连接池。"""
    store: HybridVectorStore | None = getattr(app.state, "vector_store", None)
    app.state.vector_store = None
    if store is None:
        return
    try:
        await store.close()
    except Exception:  # noqa: BLE001
        logger.exception(">>> Qdrant 客户端关闭失败")


async def _init_rustfs(config: BaseConfig) -> RustFSClient:
    """初始化 RustFS 对象存储客户端并探测服务连通性。"""
    client = RustFSClient.from_settings(config, sync_runner=run_in_sync_executor)
    if not await client.ping():
        await client.close()
        raise RuntimeError("RustFS 对象存储连通性探测失败")
    logger.info(">>> RustFS 客户端初始化完成")
    return client


async def _shutdown_rustfs(app: FastAPI) -> None:
    """关闭 RustFS 客户端连接池。"""
    client: RustFSClient | None = getattr(app.state, "rustfs_client", None)
    app.state.rustfs_client = None
    if client is None:
        return
    try:
        await client.close()
    except Exception:  # noqa: BLE001
        logger.exception(">>> RustFS 客户端关闭失败")


def _init_model_gateway(
    config: BaseConfig,
    qos_governor: QoSGovernor | None = None,
) -> ModelGatewayClient:
    """初始化共享模型网关 HTTP 客户端并接入全局 QoS 治理器。"""
    client = ModelGatewayClient.from_settings(config, qos_governor=qos_governor)
    logger.info(">>> 模型网关客户端初始化完成")
    return client


async def _shutdown_model_gateway(app: FastAPI) -> None:
    """关闭共享模型网关 HTTP 连接池并清理 QoS 与视觉注册中心引用。"""
    client: ModelGatewayClient | None = getattr(app.state, "model_gateway", None)
    app.state.model_gateway = None
    app.state.qos_governor = None
    app.state.vision_registry = None
    if client is None:
        return
    try:
        await client.close()
    except Exception:  # noqa: BLE001
        logger.exception(">>> 模型网关客户端关闭失败")


def _init_qos_governor(config: BaseConfig, redis_client: Any | None) -> QoSGovernor:
    """初始化全局 QoS 反压与熔断治理器。"""
    governor = QoSGovernor.from_settings(config, redis_client=redis_client)
    logger.info(">>> QoS 治理器初始化完成")
    return governor


def _init_vision_registry(
    config: BaseConfig,
    model_gateway: ModelGatewayClient | None,
    rustfs_client: RustFSClient | None,
    qos_governor: QoSGovernor | None = None,
) -> VisionProviderRegistry:
    """初始化可插拔视觉解析提供方注册中心、QoS 治理器与页面缓存。"""
    registry = VisionProviderRegistry.from_settings(
        config,
        gateway=model_gateway,
        storage=rustfs_client,
        qos_governor=qos_governor,
    )
    logger.info(f">>> 视觉提供方注册中心初始化完成: state={registry.state.value}")
    return registry


def _build_component_health(config: BaseConfig) -> dict[str, ComponentHealthOut]:
    """根据已成功启动的资源状态组装初始组件健康摘要。"""
    model_configured = bool(config.MODEL_GATEWAY_BASE_URL.strip())
    vision_providers = config.configured_vision_providers()
    vision_configured = bool(vision_providers)
    return {
        "executor": ComponentHealthOut(
            status=ServiceStatus.OK,
            enabled=True,
            required=True,
            detail=f"max_workers={config.EXECUTOR_SYNC_MAX_WORKERS}",
        ),
        "database": ComponentHealthOut(
            status=ServiceStatus.OK,
            enabled=True,
            required=True,
            detail=f"backend={config.DB_BACKEND}",
        ),
        "redis": ComponentHealthOut(
            status=ServiceStatus.OK,
            enabled=config.REDIS_ENABLED,
            required=config.REDIS_ENABLED,
            detail="连接正常" if config.REDIS_ENABLED else "未启用",
        ),
        "qdrant": ComponentHealthOut(
            status=ServiceStatus.OK,
            enabled=config.QDRANT_ENABLED,
            required=config.QDRANT_ENABLED,
            detail="连接正常" if config.QDRANT_ENABLED else "未启用",
        ),
        "rustfs": ComponentHealthOut(
            status=ServiceStatus.OK,
            enabled=config.RUSTFS_ENABLED,
            required=config.RUSTFS_ENABLED,
            detail="连接正常" if config.RUSTFS_ENABLED else f"local:{config.RUSTFS_LOCAL_DIR}",
        ),
        "model_gateway": ComponentHealthOut(
            status=ServiceStatus.DEGRADED if (config.KB_STRICT_INTEGRATION and not model_configured) else ServiceStatus.OK,
            enabled=model_configured,
            required=False,
            detail="连接池就绪" if model_configured else "未配置网关地址",
            impacted_capabilities=list(MODEL_GATEWAY_CAPABILITIES) if (config.KB_STRICT_INTEGRATION and not model_configured) else [],
        ),
        "vision": ComponentHealthOut(
            status=ServiceStatus.DEGRADED if (config.KB_STRICT_INTEGRATION and not vision_configured) else ServiceStatus.OK,
            enabled=vision_configured,
            required=False,
            detail=",".join(vision_providers) if vision_configured else "NO_VISION",
            impacted_capabilities=list(VISION_CAPABILITIES) if (config.KB_STRICT_INTEGRATION and not vision_configured) else [],
        ),
        "qos_governor": ComponentHealthOut(
            status=ServiceStatus.OK,
            enabled=True,
            required=False,
            detail="redis" if config.REDIS_ENABLED else "memory",
        ),
    }


async def _run_cleanups_reverse(cleanups: list[Callable[[], Awaitable[None]]]) -> None:
    """按初始化逆序执行全部资源回收回调。"""
    for cleanup in reversed(cleanups):
        try:
            await cleanup()
        except Exception:  # noqa: BLE001
            logger.exception(">>> 生命周期资源逆序回收异常")


def validate_startup_security(config: BaseConfig) -> None:
    """在连接外部资源前校验受保护环境密钥与多租户鉴权模式配置。"""
    protected_envs = {
        Environment.STAGING.value,
        Environment.PRODUCTION.value,
    }
    runtime_env = normalize_env(os.getenv("FAST_API_ENV") or os.getenv("ENV") or config.ENV_NAME)
    is_protected_env = config.ENV_NAME in protected_envs or runtime_env in protected_envs

    if is_protected_env and len(config.SECRET_KEY.strip()) < 32:
        raise RuntimeError("生产和预发布环境必须配置至少 32 字符的 SECRET_KEY")

    if is_protected_env and config.DEBUG:
        raise RuntimeError("生产和预发布环境禁止开启 DEBUG=True")

    if is_protected_env and config.AUTH_MODE == AuthMode.DEV_PASSTHROUGH:
        raise RuntimeError("生产和预发布环境禁止使用 AUTH_MODE=dev_passthrough，请配置 service_token 或 gateway_hmac")

    if config.AUTH_CLOCK_SKEW_SECONDS < 0:
        raise RuntimeError("AUTH_CLOCK_SKEW_SECONDS 不能为负数")

    if config.AUTH_MODE == AuthMode.SERVICE_TOKEN:
        try:
            credentials = config.parse_service_credentials()
        except ValueError as exc:
            raise RuntimeError(f"AUTH_SERVICE_CREDENTIALS_JSON 配置无效: {exc}") from exc
        if not config.AUTH_GATEWAY_TOKEN.strip() and not credentials:
            raise RuntimeError("AUTH_MODE=service_token 时必须配置 AUTH_GATEWAY_TOKEN 或 AUTH_SERVICE_CREDENTIALS_JSON")
    elif config.AUTH_MODE == AuthMode.GATEWAY_HMAC:
        if not config.AUTH_GATEWAY_HMAC_SECRET.strip():
            raise RuntimeError("AUTH_MODE=gateway_hmac 时必须配置 AUTH_GATEWAY_HMAC_SECRET")
    elif config.AUTH_SERVICE_CREDENTIALS_JSON.strip():
        try:
            config.parse_service_credentials()
        except ValueError as exc:
            raise RuntimeError(f"AUTH_SERVICE_CREDENTIALS_JSON 配置无效: {exc}") from exc

    if is_protected_env and len(config.MCP_CURSOR_SECRET.strip()) < 32:
        raise RuntimeError("生产和预发布环境必须配置至少 32 字符的 MCP_CURSOR_SECRET")


def _validate_kombu_redis_transport(config: BaseConfig) -> None:
    """校验 Kombu Redis 传输层与已安装 redis-py 驱动版本兼容，避免派发时才暴露 VersionMismatch。"""
    try:
        from kombu import Connection
        from kombu.transport.redis import Channel, Transport

        conn = Connection(config.celery_broker_url)
        transport = Transport(client=conn)
        driver_version = transport.driver_version()
        if not driver_version:
            raise RuntimeError("Kombu Redis 传输层未返回有效驱动版本")
        Channel.__dict__["_get_client"](SimpleNamespace(global_keyprefix=""))
    except Exception as exc:
        raise RuntimeError(f"Celery/Kombu Redis 传输驱动不兼容或不可用: {exc}") from exc


def validate_strict_integration_config(config: BaseConfig) -> None:
    """在严格集成模式下校验核心外部依赖配置完整性与 Kombu/Redis 驱动兼容性，禁止静默回退到本地替身。"""
    if not config.KB_STRICT_INTEGRATION:
        return

    missing: list[str] = []
    backend = (config.DB_BACKEND or "").strip().lower()
    if backend not in {"postgresql", "postgres", "opengauss"}:
        missing.append(f"DB_BACKEND={config.DB_BACKEND!r} (需为 postgresql/postgres/opengauss)")
    if not config.REDIS_ENABLED:
        missing.append("REDIS_ENABLED=False (需为 True)")
    if not config.RUSTFS_ENABLED:
        missing.append("RUSTFS_ENABLED=False (需为 True)")
    if not config.QDRANT_ENABLED or not config.QDRANT_URL.strip():
        missing.append("QDRANT_ENABLED=True 且 QDRANT_URL 非空 (需启用 Qdrant)")

    if missing:
        detail = "; ".join(missing)
        raise RuntimeError(f"KB_STRICT_INTEGRATION=True 时禁止静默回退，缺少必需外部集成依赖配置: {detail}")

    _validate_kombu_redis_transport(config)


async def startup_event(app: FastAPI) -> None:
    """执行应用启动校验与外部资源初始化，失败时按逆序回收已初始化资源。"""
    config: BaseConfig = getattr(app.state, "settings", None) or get_config()
    _log_startup_info(config)
    validate_startup_security(config)
    validate_strict_integration_config(config)

    app.state.project_config = config.model_dump()
    app.state.sync_executor = None
    app.state.bulk_sync_executor = None
    app.state.redis_client = None
    app.state.vector_store = None
    app.state.rustfs_client = None
    app.state.model_gateway = None
    app.state.qos_governor = None
    app.state.vision_registry = None
    app.state.component_health = {}

    cleanups: list[Callable[[], Awaitable[None]]] = []
    try:
        # 0. 幂等注册内置版本化流水线算子
        ensure_builtin_operators_registered()

        # 1. 有界同步线程池（P0 在线隔离舱 + 独立批量隔离舱）
        cleanups.append(lambda: _shutdown_executor(app))
        app.state.sync_executor = _init_executor(config)
        app.state.bulk_sync_executor = _init_bulk_executor(config)

        # 2. 异步数据库连接池
        cleanups.append(_shutdown_db)
        await _init_db()

        # 3. 可选 Redis 连接池
        redis_client: Any | None = None
        if config.REDIS_ENABLED:
            cleanups.append(lambda: _shutdown_redis(app))
            redis_client = await _init_redis()
            app.state.redis_client = redis_client

        # 4. 可选 Qdrant 混合向量存储客户端
        if config.QDRANT_ENABLED or config.QDRANT_URL.strip():
            cleanups.append(lambda: _shutdown_vector_store(app))
            app.state.vector_store = await _init_vector_store(config)

        # 5. RustFS 对象存储客户端（远端 S3 或本地持久化目录后端）
        cleanups.append(lambda: _shutdown_rustfs(app))
        app.state.rustfs_client = await _init_rustfs(config)

        # 6. QoS 治理器、共享模型网关与视觉注册中心
        cleanups.append(lambda: _shutdown_model_gateway(app))
        app.state.qos_governor = _init_qos_governor(config, redis_client)
        await app.state.qos_governor.prime_recovery_windows()
        app.state.model_gateway = _init_model_gateway(config, app.state.qos_governor)
        app.state.vision_registry = _init_vision_registry(
            config,
            app.state.model_gateway,
            app.state.rustfs_client,
            app.state.qos_governor,
        )

        app.state.component_health = _build_component_health(config)
    except Exception:
        logger.exception("应用启动失败，开始按逆序回收已初始化资源")
        await _run_cleanups_reverse(cleanups)
        raise


async def shutdown_event(app: FastAPI) -> None:
    """按启动逆序执行应用关闭资源清理。"""
    logger.info(">>> shutdown")
    await _run_cleanups_reverse(
        [
            lambda: _shutdown_executor(app),
            _shutdown_db,
            lambda: _shutdown_redis(app),
            lambda: _shutdown_vector_store(app),
            lambda: _shutdown_rustfs(app),
            lambda: _shutdown_model_gateway(app),
        ],
    )


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """FastAPI 应用生命周期上下文管理器。"""
    async with AsyncExitStack() as resources:
        await startup_event(app)
        try:
            config = app.state.settings
            if config.QDRANT_URL:
                await resources.enter_async_context(qdrant_session(config))
            yield
        finally:
            await shutdown_event(app)
