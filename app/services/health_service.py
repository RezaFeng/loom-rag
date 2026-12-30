# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 21:30:00
# @Author  : yangyuexiong
# @File    : health_service.py
"""API 进程存活探针与核心外部依赖主动就绪探测服务。"""

import asyncio
import os
import threading
import time
import weakref
from collections.abc import Sequence
from typing import Any, Protocol

from app.core.config import BaseConfig
from app.core.enums import ServiceStatus, SystemCapability
from app.db import session as db_session
from app.integrations.model_gateway import ModelGatewayProbeResult
from app.schemas.system import ComponentHealthOut, HealthStatusOut, LivenessStatusOut

HEALTH_SNAPSHOT_TTL_SECONDS: float = 3.0

_HealthCacheKey = tuple[int, int, int, int, int, int, int]
_HEALTH_SNAPSHOT_LOCK = threading.Lock()
_HEALTH_SNAPSHOT_CACHE: dict[_HealthCacheKey, tuple[float, HealthStatusOut]] = {}
_LOOP_SINGLEFLIGHT_LOCKS: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, dict[_HealthCacheKey, asyncio.Lock]] = weakref.WeakKeyDictionary()
_LOOP_INFLIGHT_TASKS: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, dict[_HealthCacheKey, asyncio.Task[HealthStatusOut]]] = weakref.WeakKeyDictionary()

_EMBEDDING_PARITY_LOCK = threading.Lock()
_VERIFIED_EMBEDDING_PARITY: weakref.WeakKeyDictionary[Any, set[tuple[str, str, int]]] = weakref.WeakKeyDictionary()
_VERIFIED_EMBEDDING_PARITY_FALLBACK: dict[int, set[tuple[str, str, int]]] = {}


def _is_embedding_parity_verified(model_gateway: Any, parity_key: tuple[str, str, int]) -> bool:
    """检查当前模型网关实例是否已完成指定 (base_url, model, dim) 维度一致性校验。"""
    with _EMBEDDING_PARITY_LOCK:
        try:
            verified = _VERIFIED_EMBEDDING_PARITY.get(model_gateway)
            return verified is not None and parity_key in verified
        except TypeError:
            verified = _VERIFIED_EMBEDDING_PARITY_FALLBACK.get(id(model_gateway))
            return verified is not None and parity_key in verified


def _mark_embedding_parity_verified(model_gateway: Any, parity_key: tuple[str, str, int]) -> None:
    """记忆当前模型网关实例已通过维度一致性校验，避免后续健康探针重复触发实跑前向。"""
    with _EMBEDDING_PARITY_LOCK:
        try:
            verified = _VERIFIED_EMBEDDING_PARITY.get(model_gateway)
            if verified is None:
                verified = set()
                _VERIFIED_EMBEDDING_PARITY[model_gateway] = verified
            verified.add(parity_key)
        except TypeError:
            _VERIFIED_EMBEDDING_PARITY_FALLBACK.setdefault(id(model_gateway), set()).add(parity_key)


def _clear_embedding_parity(model_gateway: Any) -> None:
    """当模型网关探活失败时清除其维度一致性记忆，确保恢复后重新核对。"""
    with _EMBEDDING_PARITY_LOCK:
        try:
            _VERIFIED_EMBEDDING_PARITY.pop(model_gateway, None)
        except TypeError:
            _VERIFIED_EMBEDDING_PARITY_FALLBACK.pop(id(model_gateway), None)


def clear_health_caches() -> None:
    """清空进程内健康快照与维度一致性记忆缓存。"""
    with _HEALTH_SNAPSHOT_LOCK:
        _HEALTH_SNAPSHOT_CACHE.clear()
    with _EMBEDDING_PARITY_LOCK:
        _VERIFIED_EMBEDDING_PARITY.clear()
        _VERIFIED_EMBEDDING_PARITY_FALLBACK.clear()


class ModelGatewayHealthProbe(Protocol):
    """模型网关主动健康探测协议。"""

    async def probe_health(
        self,
        *,
        timeout_seconds: float = 1.5,
        required_models: Sequence[str] = (),
    ) -> ModelGatewayProbeResult:
        """执行模型网关与必需模型可用性探测。"""
        ...


EXECUTOR_CAPABILITIES: tuple[SystemCapability, ...] = (
    SystemCapability.DOCUMENT_PARSE,
    SystemCapability.OBJECT_STORAGE_IO,
)
DATABASE_CAPABILITIES: tuple[SystemCapability, ...] = (
    SystemCapability.DOCUMENT_METADATA,
    SystemCapability.INGEST_STATE,
    SystemCapability.RELEASE_MANAGEMENT,
    SystemCapability.EVIDENCE_CITATION,
)
REDIS_CAPABILITIES: tuple[SystemCapability, ...] = (
    SystemCapability.TASK_DISPATCH,
    SystemCapability.QOS_DISTRIBUTED_LEASE,
)
QDRANT_CAPABILITIES: tuple[SystemCapability, ...] = (
    SystemCapability.HYBRID_RETRIEVAL,
    SystemCapability.INDEX_PUBLISH,
)
RUSTFS_CAPABILITIES: tuple[SystemCapability, ...] = (
    SystemCapability.RAW_OBJECT_STORAGE,
    SystemCapability.DOCPACK_ARCHIVE,
    SystemCapability.PARQUET_TABLE_STORAGE,
)
MODEL_GATEWAY_CAPABILITIES: tuple[SystemCapability, ...] = (
    SystemCapability.SEMANTIC_EMBEDDING,
    SystemCapability.RERANK,
    SystemCapability.LLM_TAGGING,
)
VISION_CAPABILITIES: tuple[SystemCapability, ...] = (
    SystemCapability.SCANNED_PDF_OCR,
    SystemCapability.IMAGE_VISION_PARSE,
)
QOS_CAPABILITIES: tuple[SystemCapability, ...] = (SystemCapability.QOS_DISTRIBUTED_LEASE,)


def evaluate_liveness(settings: BaseConfig) -> LivenessStatusOut:
    """评估当前 API 进程轻量存活状态，不依赖任何下游外部服务连通性。"""
    return LivenessStatusOut(
        status=ServiceStatus.OK,
        app_name=settings.APP_NAME,
        env=settings.ENV_NAME,
        pid=os.getpid(),
    )


async def _probe_database(settings: BaseConfig, timeout_seconds: float) -> ComponentHealthOut:
    """核对数据库连接和运行版本。"""

    async def _run_select() -> None:
        async with db_session.engine.connect() as conn:
            await db_session.check_database_runtime(conn)

    try:
        await asyncio.wait_for(_run_select(), timeout=timeout_seconds)
    except Exception as exc:  # noqa: BLE001
        return ComponentHealthOut(
            status=ServiceStatus.UNAVAILABLE,
            enabled=True,
            required=True,
            detail=f"数据库不可达: {type(exc).__name__}",
            impacted_capabilities=list(DATABASE_CAPABILITIES),
        )

    return ComponentHealthOut(
        status=ServiceStatus.OK,
        enabled=True,
        required=True,
        detail=f"backend={settings.DB_BACKEND}",
        impacted_capabilities=[],
    )


async def _probe_ping_component(
    *,
    enabled: bool,
    client: Any,
    disabled_detail: str,
    missing_detail: str,
    label: str,
    capabilities: Sequence[SystemCapability],
    timeout_seconds: float,
) -> ComponentHealthOut:
    """对启用状态下的必需外部依赖执行有界异步 ping 探测。"""
    if not enabled:
        return ComponentHealthOut(
            status=ServiceStatus.OK,
            enabled=False,
            required=False,
            detail=disabled_detail,
            impacted_capabilities=[],
        )

    if client is None:
        return ComponentHealthOut(
            status=ServiceStatus.UNAVAILABLE,
            enabled=True,
            required=True,
            detail=missing_detail,
            impacted_capabilities=list(capabilities),
        )

    try:
        ok = bool(await asyncio.wait_for(client.ping(), timeout=timeout_seconds))
    except Exception as exc:  # noqa: BLE001
        return ComponentHealthOut(
            status=ServiceStatus.UNAVAILABLE,
            enabled=True,
            required=True,
            detail=f"{label}探测失败: {type(exc).__name__}",
            impacted_capabilities=list(capabilities),
        )

    if not ok:
        return ComponentHealthOut(
            status=ServiceStatus.UNAVAILABLE,
            enabled=True,
            required=True,
            detail=f"{label}探活返回失败",
            impacted_capabilities=list(capabilities),
        )

    return ComponentHealthOut(
        status=ServiceStatus.OK,
        enabled=True,
        required=True,
        detail="连接正常",
        impacted_capabilities=[],
    )


async def _probe_model_gateway(
    settings: BaseConfig,
    model_gateway: ModelGatewayHealthProbe | None,
    timeout_seconds: float,
) -> ComponentHealthOut:
    """探测可选模型网关连通性与已配置模型加载状态，异常时标记为降级而非不可就绪。"""
    configured = bool(settings.MODEL_GATEWAY_BASE_URL.strip())
    if not configured:
        if settings.KB_STRICT_INTEGRATION:
            return ComponentHealthOut(
                status=ServiceStatus.DEGRADED,
                enabled=False,
                required=False,
                detail="未配置网关地址（可选模型降级）",
                impacted_capabilities=list(MODEL_GATEWAY_CAPABILITIES),
            )
        return ComponentHealthOut(
            status=ServiceStatus.OK,
            enabled=False,
            required=False,
            detail="未配置网关地址",
            impacted_capabilities=[],
        )

    if model_gateway is None:
        return ComponentHealthOut(
            status=ServiceStatus.DEGRADED,
            enabled=True,
            required=False,
            detail="模型网关客户端未初始化",
            impacted_capabilities=list(MODEL_GATEWAY_CAPABILITIES),
        )

    configured_models = tuple(
        model.strip()
        for model in (
            settings.MODEL_LLM_NAME,
            settings.MODEL_EMBEDDING_NAME,
            settings.MODEL_RERANKER_NAME,
        )
        if model and model.strip()
    )

    try:
        probe_result = await asyncio.wait_for(
            model_gateway.probe_health(
                timeout_seconds=timeout_seconds,
                required_models=configured_models,
            ),
            timeout=timeout_seconds + 0.5,
        )
    except Exception as exc:  # noqa: BLE001
        _clear_embedding_parity(model_gateway)
        return ComponentHealthOut(
            status=ServiceStatus.DEGRADED,
            enabled=True,
            required=False,
            detail=f"模型网关探测失败: {type(exc).__name__}",
            impacted_capabilities=list(MODEL_GATEWAY_CAPABILITIES),
        )

    if not probe_result.is_healthy:
        _clear_embedding_parity(model_gateway)
        return ComponentHealthOut(
            status=ServiceStatus.DEGRADED,
            enabled=True,
            required=False,
            detail=probe_result.detail,
            impacted_capabilities=list(MODEL_GATEWAY_CAPABILITIES),
        )

    # PR14/PR25: 已配置 Embedding 模型时在首次成功前校验维度一致性，成功后按 (base_url, model, expected_dim) 记忆
    embedding_model = (settings.MODEL_EMBEDDING_NAME or "").strip()
    embed_fn = getattr(model_gateway, "embeddings", None)
    if embedding_model and callable(embed_fn):
        expected_dim = max(1, int(settings.MODEL_EMBEDDING_DIMENSIONS))
        parity_key = (settings.MODEL_GATEWAY_BASE_URL.strip().rstrip("/"), embedding_model, expected_dim)
        if not _is_embedding_parity_verified(model_gateway, parity_key):
            try:
                emb_payload = await asyncio.wait_for(
                    embed_fn(
                        {"model": embedding_model, "input": ["healthcheck"]},
                        timeout_seconds=timeout_seconds,
                    ),
                    timeout=timeout_seconds + 0.5,
                )
            except Exception as exc:  # noqa: BLE001
                return ComponentHealthOut(
                    status=ServiceStatus.DEGRADED,
                    enabled=True,
                    required=False,
                    detail=f"Embedding 维度探针调用失败: {type(exc).__name__}",
                    impacted_capabilities=[SystemCapability.SEMANTIC_EMBEDDING],
                )
            raw_items = emb_payload.get("data") if isinstance(emb_payload, dict) else None
            first_vec = raw_items[0].get("embedding") if isinstance(raw_items, list) and raw_items and isinstance(raw_items[0], dict) else None
            if not isinstance(first_vec, list) or len(first_vec) != expected_dim:
                actual_dim = len(first_vec) if isinstance(first_vec, list) else 0
                return ComponentHealthOut(
                    status=ServiceStatus.UNAVAILABLE,
                    enabled=True,
                    required=True,
                    detail=f"Embedding 维度不匹配: 网关返回 {actual_dim}，索引契约要求 {expected_dim}",
                    impacted_capabilities=[SystemCapability.SEMANTIC_EMBEDDING, SystemCapability.INDEX_PUBLISH],
                )
            _mark_embedding_parity_verified(model_gateway, parity_key)

    return ComponentHealthOut(
        status=ServiceStatus.OK,
        enabled=True,
        required=False,
        detail=probe_result.detail,
        impacted_capabilities=[],
    )


def _evaluate_vision(
    settings: BaseConfig,
    model_gateway_health: ComponentHealthOut,
) -> ComponentHealthOut:
    """根据独立视觉算子配置（VISION_*_BASE_URL 或 KB_VISION_PROVIDERS）评估可选视觉解析能力。"""
    dedicated_providers = [
        name
        for name, url in (
            ("paddleocr", settings.VISION_PADDLEOCR_BASE_URL),
            ("mineru", settings.VISION_MINERU_BASE_URL),
            ("qwen_vlm", settings.VISION_QWEN_VLM_BASE_URL),
        )
        if url.strip()
    ]
    all_providers = settings.configured_vision_providers()

    if all_providers:
        providers = ",".join(all_providers)
        # 仅当所有视觉算子均依赖共享模型网关且网关不可达时标记降级；独立算子端点不受通用模型网关拖累
        if not dedicated_providers and model_gateway_health.status == ServiceStatus.DEGRADED:
            return ComponentHealthOut(
                status=ServiceStatus.DEGRADED,
                enabled=True,
                required=False,
                detail=f"{providers}（模型网关不可达）",
                impacted_capabilities=list(VISION_CAPABILITIES),
            )
        return ComponentHealthOut(
            status=ServiceStatus.OK,
            enabled=True,
            required=False,
            detail=providers,
            impacted_capabilities=[],
        )

    if settings.KB_STRICT_INTEGRATION:
        return ComponentHealthOut(
            status=ServiceStatus.DEGRADED,
            enabled=False,
            required=False,
            detail="NO_VISION",
            impacted_capabilities=list(VISION_CAPABILITIES),
        )

    return ComponentHealthOut(
        status=ServiceStatus.OK,
        enabled=False,
        required=False,
        detail="NO_VISION",
        impacted_capabilities=[],
    )


def _dedupe_capabilities(items: Sequence[SystemCapability]) -> list[SystemCapability]:
    """按首次出现顺序对受影响能力列表去重。"""
    seen: set[SystemCapability] = set()
    result: list[SystemCapability] = []
    for cap in items:
        if cap not in seen:
            seen.add(cap)
            result.append(cap)
    return result


async def _run_runtime_health_probes(
    *,
    settings: BaseConfig,
    sync_executor: Any,
    redis_client: Any,
    vector_store: Any,
    rustfs_client: Any,
    model_gateway: Any,
    probe_timeout_seconds: float,
) -> HealthStatusOut:
    """并发主动探测全部运行态基础设施与可选模型组件，输出就绪结论及受损能力清单。"""
    timeout = max(0.1, float(probe_timeout_seconds))

    executor_health = ComponentHealthOut(
        status=ServiceStatus.OK if sync_executor is not None else ServiceStatus.UNAVAILABLE,
        enabled=True,
        required=True,
        detail=f"max_workers={settings.EXECUTOR_SYNC_MAX_WORKERS}" if sync_executor is not None else "同步线程池未初始化",
        impacted_capabilities=[] if sync_executor is not None else list(EXECUTOR_CAPABILITIES),
    )

    qdrant_enabled = bool(settings.QDRANT_ENABLED or settings.QDRANT_URL.strip())
    database_health, redis_health, qdrant_health, rustfs_health, model_gateway_health = await asyncio.gather(
        _probe_database(settings, timeout),
        _probe_ping_component(
            enabled=settings.REDIS_ENABLED,
            client=redis_client,
            disabled_detail="未启用",
            missing_detail="Redis 客户端未初始化",
            label="Redis",
            capabilities=REDIS_CAPABILITIES,
            timeout_seconds=timeout,
        ),
        _probe_ping_component(
            enabled=qdrant_enabled,
            client=vector_store,
            disabled_detail="未启用",
            missing_detail="Qdrant 客户端未初始化",
            label="Qdrant",
            capabilities=QDRANT_CAPABILITIES,
            timeout_seconds=timeout,
        ),
        _probe_ping_component(
            enabled=settings.RUSTFS_ENABLED,
            client=rustfs_client,
            disabled_detail=f"local:{settings.RUSTFS_LOCAL_DIR}",
            missing_detail="RustFS 客户端未初始化",
            label="RustFS",
            capabilities=RUSTFS_CAPABILITIES,
            timeout_seconds=timeout,
        ),
        _probe_model_gateway(settings, model_gateway, timeout),
    )

    vision_health = _evaluate_vision(settings, model_gateway_health)
    if settings.REDIS_ENABLED and redis_health.status == ServiceStatus.UNAVAILABLE:
        qos_health = ComponentHealthOut(
            status=ServiceStatus.DEGRADED,
            enabled=True,
            required=False,
            detail="redis不可用，分布式租约降级",
            impacted_capabilities=list(QOS_CAPABILITIES),
        )
    else:
        qos_health = ComponentHealthOut(
            status=ServiceStatus.OK,
            enabled=True,
            required=False,
            detail="redis" if settings.REDIS_ENABLED else "memory",
            impacted_capabilities=[],
        )

    components: dict[str, ComponentHealthOut] = {
        "executor": executor_health,
        "database": database_health,
        "redis": redis_health,
        "qdrant": qdrant_health,
        "rustfs": rustfs_health,
        "model_gateway": model_gateway_health,
        "vision": vision_health,
        "qos_governor": qos_health,
    }

    impaired_raw: list[SystemCapability] = []
    degraded_raw: list[SystemCapability] = []
    ready = True
    has_degraded = False

    for comp in components.values():
        if comp.required and comp.status == ServiceStatus.UNAVAILABLE:
            ready = False
            impaired_raw.extend(comp.impacted_capabilities)
        elif comp.status in {ServiceStatus.DEGRADED, ServiceStatus.UNAVAILABLE}:
            has_degraded = True
            degraded_raw.extend(comp.impacted_capabilities)

    if not ready:
        overall_status = ServiceStatus.UNAVAILABLE
    elif has_degraded:
        overall_status = ServiceStatus.DEGRADED
    else:
        overall_status = ServiceStatus.OK

    return HealthStatusOut(
        status=overall_status,
        ready=ready,
        app_name=settings.APP_NAME,
        env=settings.ENV_NAME,
        pid=os.getpid(),
        impaired_capabilities=_dedupe_capabilities(impaired_raw),
        degraded_capabilities=_dedupe_capabilities(degraded_raw),
        components=components,
    )


async def evaluate_runtime_health(
    *,
    settings: BaseConfig,
    sync_executor: Any,
    redis_client: Any,
    vector_store: Any,
    rustfs_client: Any,
    model_gateway: Any,
    probe_timeout_seconds: float = 1.5,
    cache_ttl_seconds: float = 0.0,
) -> HealthStatusOut:
    """带单飞并发合并与可选短 TTL 快照缓存的运行态健康探测入口。"""
    cache_key: _HealthCacheKey = (
        id(settings),
        id(sync_executor),
        id(redis_client),
        id(vector_store),
        id(rustfs_client),
        id(model_gateway),
        id(db_session.engine),
    )
    ttl = max(0.0, float(cache_ttl_seconds))
    if ttl > 0.0:
        now = time.monotonic()
        with _HEALTH_SNAPSHOT_LOCK:
            cached = _HEALTH_SNAPSHOT_CACHE.get(cache_key)
            if cached is not None and cached[0] > now:
                return cached[1]

        loop = asyncio.get_running_loop()
        loop_locks = _LOOP_SINGLEFLIGHT_LOCKS.setdefault(loop, {})
        lock = loop_locks.get(cache_key)
        if lock is None:
            lock = asyncio.Lock()
            loop_locks[cache_key] = lock

        async with lock:
            now = time.monotonic()
            with _HEALTH_SNAPSHOT_LOCK:
                cached = _HEALTH_SNAPSHOT_CACHE.get(cache_key)
                if cached is not None and cached[0] > now:
                    return cached[1]
            result = await _run_runtime_health_probes(
                settings=settings,
                sync_executor=sync_executor,
                redis_client=redis_client,
                vector_store=vector_store,
                rustfs_client=rustfs_client,
                model_gateway=model_gateway,
                probe_timeout_seconds=probe_timeout_seconds,
            )
            with _HEALTH_SNAPSHOT_LOCK:
                if len(_HEALTH_SNAPSHOT_CACHE) >= 256:
                    expired = [k for k, (exp, _) in _HEALTH_SNAPSHOT_CACHE.items() if exp <= now]
                    for k in expired:
                        _HEALTH_SNAPSHOT_CACHE.pop(k, None)
                    if len(_HEALTH_SNAPSHOT_CACHE) >= 256:
                        _HEALTH_SNAPSHOT_CACHE.clear()
                _HEALTH_SNAPSHOT_CACHE[cache_key] = (time.monotonic() + ttl, result)
            return result

    loop = asyncio.get_running_loop()
    inflight_map = _LOOP_INFLIGHT_TASKS.setdefault(loop, {})
    existing_task = inflight_map.get(cache_key)
    if existing_task is not None and not existing_task.done():
        return await asyncio.shield(existing_task)

    task = asyncio.create_task(
        _run_runtime_health_probes(
            settings=settings,
            sync_executor=sync_executor,
            redis_client=redis_client,
            vector_store=vector_store,
            rustfs_client=rustfs_client,
            model_gateway=model_gateway,
            probe_timeout_seconds=probe_timeout_seconds,
        ),
    )
    inflight_map[cache_key] = task
    try:
        return await asyncio.shield(task)
    finally:
        if inflight_map.get(cache_key) is task:
            inflight_map.pop(cache_key, None)
