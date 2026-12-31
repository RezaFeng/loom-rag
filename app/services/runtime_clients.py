# -*- coding: utf-8 -*-
# @Time    : 2026-12-31 11:55:00
# @Author  : yangyuexiong
# @File    : runtime_clients.py
"""轻量进程级池化客户端容器：按 PID 惰性加载存储、模型、视觉、向量、QoS 与 Webhook 客户端。

控制面（如 ``pg-dispatcher``）仅需引用本模块即可复用 QoS 与 Webhook 连接池，
避免顶层导入 ``worker_runner``、解析算子、Haystack、Polars 或 Qdrant/NumPy 重型依赖。
"""

from __future__ import annotations

import contextlib
import os
import threading
from typing import TYPE_CHECKING, Any

import httpx

from app.core.config import BaseConfig, get_config

if TYPE_CHECKING:
    # 延迟导入：仅类型检查阶段引用重型集成客户端类型，运行期按需加载。
    from app.integrations.model_gateway import ModelGatewayClient

    # 延迟导入：仅类型检查阶段引用 Qdrant 类型。
    from app.integrations.qdrant import QdrantHybridVectorStore

    # 延迟导入：仅类型检查阶段引用 QoS 类型。
    from app.integrations.qos import QoSGovernor

    # 延迟导入：仅类型检查阶段引用对象存储类型。
    from app.integrations.storage import RustFSClient

    # 延迟导入：仅类型检查阶段引用视觉注册表类型。
    from app.integrations.vision_spi import VisionProviderRegistry


def _pool_config_signature(cfg: BaseConfig, redis_client: Any | None) -> tuple[Any, ...]:
    """构建进程级客户端池的配置指纹，确保配置或 Redis 池变化时重建客户端。"""
    return (
        os.getpid(),
        getattr(cfg, "RUSTFS_ENDPOINT_URL", ""),
        getattr(cfg, "RUSTFS_ACCESS_KEY", ""),
        getattr(cfg, "MODEL_GATEWAY_BASE_URL", ""),
        getattr(cfg, "QDRANT_URL", ""),
        bool(getattr(cfg, "QDRANT_ENABLED", False)),
        bool(getattr(cfg, "REDIS_ENABLED", False)),
        id(redis_client) if redis_client is not None else 0,
    )


class WorkerClientPool:
    """进程级池化客户端容器：按需惰性初始化对象存储、模型网关、视觉注册表、向量库、QoS 与 Webhook 客户端。"""

    def __init__(self, cfg: BaseConfig, *, redis_client: Any | None = None) -> None:
        """初始化进程级池化客户端容器。"""
        self._cfg = cfg
        self._redis_client = redis_client
        self._signature = _pool_config_signature(cfg, redis_client)
        self._storage: RustFSClient | None = None
        self._qos_governor: QoSGovernor | None = None
        self._model_gateway: ModelGatewayClient | None = None
        self._vision_registry: VisionProviderRegistry | None = None
        self._vector_store: QdrantHybridVectorStore | None = None
        self._webhook_http_client: httpx.AsyncClient | None = None

    @property
    def signature(self) -> tuple[Any, ...]:
        """返回当前客户端池的配置指纹。"""
        return self._signature

    def get_storage_client(self) -> RustFSClient:
        """懒创建并复用对象存储客户端。"""
        if self._storage is None:
            # 延迟导入：按需加载对象存储客户端，避免控制面启动拉起无关存储依赖。
            from app.integrations.storage import RustFSClient

            self._storage = RustFSClient.from_settings(self._cfg)
        return self._storage

    def get_qos_governor(self) -> QoSGovernor:
        """懒创建并复用 QoS 治理器。"""
        if self._qos_governor is None:
            # 延迟导入：按需加载 QoS 治理器。
            from app.integrations.qos import QoSGovernor

            self._qos_governor = QoSGovernor.from_settings(self._cfg, redis_client=self._redis_client)
        return self._qos_governor

    def get_model_gateway(self) -> ModelGatewayClient | None:
        """懒创建并复用模型网关客户端。"""
        if not getattr(self._cfg, "MODEL_GATEWAY_BASE_URL", ""):
            return None
        if self._model_gateway is None:
            # 延迟导入：按需加载模型网关客户端。
            from app.integrations.model_gateway import ModelGatewayClient

            self._model_gateway = ModelGatewayClient.from_settings(self._cfg, qos_governor=self.get_qos_governor())
        return self._model_gateway

    def get_vision_registry(self) -> VisionProviderRegistry:
        """懒创建并复用视觉提供方注册表。"""
        if self._vision_registry is None:
            # 延迟导入：按需加载视觉提供方注册表，避免控制面拉起视觉/解析依赖。
            from app.integrations.vision_spi import VisionProviderRegistry

            self._vision_registry = VisionProviderRegistry.from_settings(
                self._cfg,
                gateway=self.get_model_gateway(),
                storage=self.get_storage_client(),
                qos_governor=self.get_qos_governor(),
            )
        return self._vision_registry

    def get_vector_store(self) -> QdrantHybridVectorStore | None:
        """懒创建并复用混合向量存储客户端。"""
        if not (getattr(self._cfg, "QDRANT_ENABLED", False) or str(getattr(self._cfg, "QDRANT_URL", "")).strip()):
            return None
        if self._vector_store is None:
            # 延迟导入：按需加载 Qdrant 客户端，避免控制面拉起 qdrant_client/numpy。
            from app.integrations.qdrant import QdrantHybridVectorStore

            self._vector_store = QdrantHybridVectorStore.from_settings(self._cfg)
        return self._vector_store

    def get_webhook_http_client(self) -> httpx.AsyncClient:
        """懒创建并复用持久化 Webhook HTTP 客户端。"""
        if self._webhook_http_client is None or self._webhook_http_client.is_closed:
            self._webhook_http_client = httpx.AsyncClient(
                follow_redirects=False,
                trust_env=False,
                limits=httpx.Limits(max_connections=64, max_keepalive_connections=16),
            )
        return self._webhook_http_client

    async def aclose(self) -> None:
        """按安全顺序关闭本进程已创建的全部池化客户端。"""
        webhook_client = self._webhook_http_client
        vision_registry = self._vision_registry
        model_gateway = self._model_gateway
        vector_store = self._vector_store
        storage = self._storage
        self._webhook_http_client = None
        self._vision_registry = None
        self._model_gateway = None
        self._vector_store = None
        self._storage = None
        self._qos_governor = None

        if webhook_client is not None and not webhook_client.is_closed:
            with contextlib.suppress(Exception):
                await webhook_client.aclose()
        if vision_registry is not None:
            with contextlib.suppress(Exception):
                await vision_registry.aclose()
        if model_gateway is not None:
            with contextlib.suppress(Exception):
                await model_gateway.close()
        if vector_store is not None:
            with contextlib.suppress(Exception):
                await vector_store.close()
        if storage is not None:
            with contextlib.suppress(Exception):
                await storage.close()


_WORKER_POOL_LOCK = threading.Lock()
_WORKER_CLIENT_POOL: WorkerClientPool | None = None


def get_worker_client_pool(cfg: BaseConfig | None = None, *, redis_client: Any | None = None) -> WorkerClientPool:
    """获取当前进程（PID）的池化客户端实例，配置或 PID 变化时懒重建。"""
    global _WORKER_CLIENT_POOL
    resolved_cfg = cfg or get_config()
    expected_sig = _pool_config_signature(resolved_cfg, redis_client)
    with _WORKER_POOL_LOCK:
        if _WORKER_CLIENT_POOL is None or _WORKER_CLIENT_POOL.signature != expected_sig:
            _WORKER_CLIENT_POOL = WorkerClientPool(resolved_cfg, redis_client=redis_client)
        return _WORKER_CLIENT_POOL


def reset_worker_client_pool_after_fork() -> None:
    """Worker 子进程 fork 后丢弃父进程客户端引用，避免误关父进程底层套接字。"""
    global _WORKER_CLIENT_POOL
    with _WORKER_POOL_LOCK:
        _WORKER_CLIENT_POOL = None


async def close_worker_client_pool() -> None:
    """关闭并清空当前 Worker/派发进程的池化客户端。"""
    global _WORKER_CLIENT_POOL
    with _WORKER_POOL_LOCK:
        pool = _WORKER_CLIENT_POOL
        _WORKER_CLIENT_POOL = None
    if pool is not None:
        await pool.aclose()


__all__ = [
    "WorkerClientPool",
    "close_worker_client_pool",
    "get_worker_client_pool",
    "reset_worker_client_pool_after_fork",
]
