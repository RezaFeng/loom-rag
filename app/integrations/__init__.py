# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:39:00
# @Author  : yangyuexiong
# @File    : __init__.py
"""外部基础设施客户端与共享算力 QoS 治理导出入口。"""

from app.integrations.model_gateway import (
    DEFAULT_RERANK_TIMEOUT_MS,
    ModelGatewayClient,
    ModelGatewayError,
    ModelGatewayHTTPError,
    ModelGatewayQoSRejectedError,
    ModelGatewayTimeoutError,
)
from app.integrations.qdrant import (
    DENSE_VECTOR_NAME,
    SPARSE_VECTOR_NAME,
    QdrantHybridVectorStore,
    qdrant_session,
)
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
    RerankAdmissionController,
    RerankAdmissionDecision,
    WeightedLeaseSemaphore,
    WindowedMinRttAimd,
    compute_rerank_workload,
)
from app.integrations.storage import (
    RustFSClient,
    build_docpack_key,
    build_parquet_key,
    build_raw_key,
)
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

__all__ = [
    "ALLOWED_PAYLOAD_SCALAR_KEYS",
    "DEFAULT_DENSE_VECTOR_DIM",
    "DEFAULT_RERANK_TIMEOUT_MS",
    "DENSE_VECTOR_NAME",
    "LUA_ACQUIRE_LEASE",
    "LUA_RELEASE_LEASE",
    "PG_EVIDENCE_TARGET_NAME",
    "SPARSE_VECTOR_NAME",
    "WEIGHT_TEXT_UNIT",
    "WEIGHT_VLM_PAGE",
    "CircuitCompartment",
    "CircuitState",
    "CompartmentCircuitBreaker",
    "HybridSearchBatchResult",
    "HybridVectorPoint",
    "HybridVectorStore",
    "LeaseToken",
    "ModelGatewayClient",
    "ModelGatewayError",
    "ModelGatewayHTTPError",
    "ModelGatewayQoSRejectedError",
    "ModelGatewayTimeoutError",
    "QdrantHybridVectorStore",
    "QoSGovernor",
    "QoSPriority",
    "RerankAdmissionController",
    "RerankAdmissionDecision",
    "RustFSClient",
    "VectorCollectionTarget",
    "WeightedLeaseSemaphore",
    "WindowedMinRttAimd",
    "build_docpack_key",
    "build_parquet_key",
    "build_raw_key",
    "compute_rerank_workload",
    "freeze_vector_contract",
    "normalize_tag_tokens",
    "qdrant_session",
    "resolve_vector_target",
    "try_resolve_vector_target",
]
