# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:39:00
# @Author  : yangyuexiong
# @File    : __init__.py
"""外部基础设施客户端与共享算力 QoS 治理导出入口（PEP 562 静态字面量惰性导出，避免子模块导入拉起 Qdrant/NumPy）。"""

# ruff: noqa: F401
from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    # 延迟导入：仅类型检查阶段导出外部基础设施客户端符号。
    from app.integrations.model_gateway import (
        HARD_RERANK_BUDGET_MS,
        ModelGatewayClient,
        ModelGatewayError,
        ModelGatewayHTTPError,
        ModelGatewayQoSRejectedError,
        ModelGatewayTimeoutError,
    )

    # 延迟导入：仅类型检查阶段导出 Qdrant 客户端符号。
    from app.integrations.qdrant import (
        DENSE_VECTOR_NAME,
        SPARSE_VECTOR_NAME,
        QdrantHybridVectorStore,
        qdrant_session,
    )

    # 延迟导入：仅类型检查阶段导出 QoS 治理符号。
    from app.integrations.qos import (
        LUA_ACQUIRE_LEASE,
        LUA_RELEASE_LEASE,
        WEIGHT_TEXT_UNIT,
        WEIGHT_VLM_PAGE,
        CircuitCompartment,
        CircuitState,
        CompartmentCircuitBreaker,
        LeaseToken,
        QoSGovernor,
        QoSPriority,
        WeightedLeaseSemaphore,
        WindowedMinRttAimd,
    )

    # 延迟导入：仅类型检查阶段导出对象存储客户端符号。
    from app.integrations.storage import (
        RustFSClient,
        build_docpack_key,
        build_parquet_key,
        build_raw_key,
    )

    # 延迟导入：仅类型检查阶段导出向量存储抽象符号。
    from app.integrations.vector_store import (
        ALLOWED_PAYLOAD_SCALAR_KEYS,
        DEFAULT_DENSE_VECTOR_DIM,
        PG_EVIDENCE_TARGET_NAME,
        HybridSearchBatchResult,
        HybridVectorPoint,
        HybridVectorStore,
        VectorCollectionTarget,
        freeze_vector_contract,
        normalize_tag_tokens,
        resolve_vector_target,
        try_resolve_vector_target,
    )

_MODEL_GATEWAY_NAMES = frozenset(
    {
        "HARD_RERANK_BUDGET_MS",
        "ModelGatewayClient",
        "ModelGatewayError",
        "ModelGatewayHTTPError",
        "ModelGatewayQoSRejectedError",
        "ModelGatewayTimeoutError",
    },
)
_QDRANT_NAMES = frozenset(
    {
        "DENSE_VECTOR_NAME",
        "SPARSE_VECTOR_NAME",
        "QdrantHybridVectorStore",
        "qdrant_session",
    },
)
_QOS_NAMES = frozenset(
    {
        "LUA_ACQUIRE_LEASE",
        "LUA_RELEASE_LEASE",
        "WEIGHT_TEXT_UNIT",
        "WEIGHT_VLM_PAGE",
        "CircuitCompartment",
        "CircuitState",
        "CompartmentCircuitBreaker",
        "LeaseToken",
        "QoSGovernor",
        "QoSPriority",
        "WeightedLeaseSemaphore",
        "WindowedMinRttAimd",
    },
)
_STORAGE_NAMES = frozenset(
    {
        "RustFSClient",
        "build_docpack_key",
        "build_parquet_key",
        "build_raw_key",
    },
)
_VECTOR_STORE_NAMES = frozenset(
    {
        "ALLOWED_PAYLOAD_SCALAR_KEYS",
        "DEFAULT_DENSE_VECTOR_DIM",
        "PG_EVIDENCE_TARGET_NAME",
        "HybridSearchBatchResult",
        "HybridVectorPoint",
        "HybridVectorStore",
        "VectorCollectionTarget",
        "freeze_vector_contract",
        "normalize_tag_tokens",
        "resolve_vector_target",
        "try_resolve_vector_target",
    },
)


def __getattr__(name: str) -> Any:
    if name in _MODEL_GATEWAY_NAMES:
        # 延迟导入：按需加载模型网关子模块。
        from app.integrations import model_gateway as _model_gateway_mod

        value = getattr(_model_gateway_mod, name)
    elif name in _QDRANT_NAMES:
        # 延迟导入：按需加载 Qdrant 向量子模块，避免控制面拉起 qdrant_client/numpy。
        from app.integrations import qdrant as _qdrant_mod

        value = getattr(_qdrant_mod, name)
    elif name in _QOS_NAMES:
        # 延迟导入：按需加载 QoS 治理子模块。
        from app.integrations import qos as _qos_mod

        value = getattr(_qos_mod, name)
    elif name in _STORAGE_NAMES:
        # 延迟导入：按需加载对象存储子模块。
        from app.integrations import storage as _storage_mod

        value = getattr(_storage_mod, name)
    elif name in _VECTOR_STORE_NAMES:
        # 延迟导入：按需加载向量契约子模块。
        from app.integrations import vector_store as _vector_store_mod

        value = getattr(_vector_store_mod, name)
    else:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    globals()[name] = value
    return value


__all__ = sorted(_MODEL_GATEWAY_NAMES | _QDRANT_NAMES | _QOS_NAMES | _STORAGE_NAMES | _VECTOR_STORE_NAMES)
