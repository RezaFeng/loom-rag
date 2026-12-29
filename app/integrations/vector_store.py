# -*- coding: utf-8 -*-
"""引擎中立的混合向量存储网关契约（稠密 + 稀疏双路检索与零正文纯洁性约束）。"""

from __future__ import annotations

import hashlib
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Protocol, runtime_checkable

from app.core.config import BaseConfig, get_config
from app.core.custom_exception import CustomException

DEFAULT_DENSE_VECTOR_DIM = 1024
PG_EVIDENCE_TARGET_NAME = "pg:kb_chunk_evidences"
ALLOWED_PAYLOAD_SCALAR_KEYS = frozenset(
    {
        "tenant_id",
        "kb_id",
        "generation",
        "doc_uid",
        "doc_version",
        "build_uid",
        "chunk_index",
        "tags",
    }
)


def normalize_tag_tokens(facets: Sequence[str]) -> list[str]:
    """将受控标签分面规范化为支持全称与无前缀简写精确过滤的标量词表。"""
    tokens: set[str] = set()
    for raw in facets:
        cleaned = str(raw or "").strip()
        if not cleaned:
            continue
        tokens.add(cleaned)
        if ":" in cleaned:
            bare = cleaned.split(":", 1)[1].strip()
            if bare:
                tokens.add(bare)
    return sorted(tokens)


@dataclass(frozen=True, slots=True)
class VectorCollectionTarget:
    """单一租户、知识库与代际绑定的物理混合向量目标契约。"""

    tenant_id: str
    kb_id: str
    generation: int
    dimensions: int
    model: str
    allow_lexical_fallback: bool
    provider: str = "qdrant"

    @property
    def collection(self) -> str:
        """以原始租户与知识库标识哈希派生集合名，隔离规范化重名冲突。"""
        scope = hashlib.sha256(f"{self.tenant_id}\0{self.kb_id}".encode()).hexdigest()
        return f"ragpro_{scope}_g{self.generation}"

    @property
    def verified_targets(self) -> tuple[str, str]:
        """构建准入发布必须同时通过核验的双目标标识。"""
        return (f"{self.provider}:{self.collection}", PG_EVIDENCE_TARGET_NAME)


@dataclass(frozen=True, slots=True)
class HybridVectorPoint:
    """单条写入混合向量引擎的点记录（严禁包含任何切块正文、标题或坐标文本）。"""

    point_id: str
    dense_vector: list[float]
    sparse_vector: dict[int, float]
    tenant_id: str
    kb_id: str
    generation: int
    doc_uid: str
    doc_version: int
    build_uid: str
    chunk_index: int
    tags: list[str] = field(default_factory=list)

    def to_scalar_payload(self) -> dict[str, Any]:
        """导出仅含稳定标识与过滤标量的纯洁 Payload。"""
        return {
            "tenant_id": self.tenant_id,
            "kb_id": self.kb_id,
            "generation": int(self.generation),
            "doc_uid": self.doc_uid,
            "doc_version": int(self.doc_version),
            "build_uid": self.build_uid,
            "chunk_index": int(self.chunk_index),
            "tags": normalize_tag_tokens(self.tags),
        }


@dataclass(frozen=True, slots=True)
class HybridSearchBatchResult:
    """单次混合批查返回的无正文候选 ID 与归一化得分列表。"""

    dense_hits: list[tuple[str, float]] = field(default_factory=list)
    sparse_hits: list[tuple[str, float]] = field(default_factory=list)


@runtime_checkable
class HybridVectorStore(Protocol):
    """混合向量检索引擎统一协议（一期默认 Qdrant v1.21.0，预留分布式 Milvus 同构槽位）。"""

    async def ping(self) -> dict[str, Any]:
        """探测向量引擎健康状态与版本信息。"""

    async def close(self) -> None:
        """释放底层网络会话与连接池。"""

    async def ensure_target(self, target: VectorCollectionTarget) -> None:
        """幂等创建并校验集合稠密/稀疏配置及多租户过滤索引。"""

    async def recreate_target(self, target: VectorCollectionTarget) -> None:
        """删除并按契约重建目标代际集合（用于全量灾备重建）。"""

    async def upsert_points(
        self,
        target: VectorCollectionTarget,
        points: Sequence[HybridVectorPoint],
    ) -> None:
        """批量持久化写入稠密与稀疏向量点（仅标量 Payload，必须等待持久化落盘）。"""

    async def verify_build(
        self,
        target: VectorCollectionTarget,
        *,
        build_uid: str,
        doc_uid: str,
        doc_version: int,
        expected_chunks: Mapping[str, int],
        non_empty_sparse_ids: Collection[str],
    ) -> bool:
        """按确定性点 ID 回读核验数量、归属、稠密维度、稀疏非空及精确查询可见性。"""

    async def search_hybrid(
        self,
        target: VectorCollectionTarget,
        *,
        dense_vector: Sequence[float] | None,
        sparse_vector: Mapping[int, float] | None,
        limit: int,
        tag_filters: Sequence[str] = (),
        exclude_build_uids: Sequence[str] = (),
    ) -> HybridSearchBatchResult:
        """单次批查并发执行稠密与稀疏召回，严禁返回正文负载。"""

    async def update_tags(
        self,
        target: VectorCollectionTarget,
        *,
        build_uid: str,
        tag_facets: Sequence[str],
    ) -> None:
        """原地刷新活跃构建的过滤标量标签，不触及向量与正文。"""

    async def delete_build(
        self,
        target: VectorCollectionTarget,
        *,
        build_uid: str,
    ) -> int:
        """按构建唯一标识幂等删除点集并返回受影响数量估计。"""

    async def prune_page(
        self,
        target: VectorCollectionTarget,
        *,
        doc_uids: Sequence[str],
        retained_build_uids: Sequence[str],
    ) -> None:
        """在分页回填过程中清理指定文档页上非保留构建的残留点。"""

    async def count_points(
        self,
        target: VectorCollectionTarget,
        *,
        build_uid: str | None = None,
    ) -> int:
        """精确统计目标集合（或指定构建）当前可见点数。"""


def freeze_vector_contract(contract: dict[str, Any], settings: BaseConfig | None = None) -> dict[str, Any]:
    """创建或激活方案时校验并冻结向量契约，明确拒绝已退役或未启用的提供方。"""
    cfg = settings or get_config()
    raw_provider = contract.get("vector_provider")
    provider = str(raw_provider if raw_provider is not None else cfg.VECTOR_DEFAULT_PROVIDER).strip().lower()
    if provider != "qdrant":
        raise CustomException(
            status_code=422,
            detail=f"向量提供方未启用或已退役: {provider or 'unknown'}",
            custom_code=42214,
        )
    if cfg.KB_STRICT_INTEGRATION and (not cfg.QDRANT_ENABLED or not cfg.QDRANT_URL.strip()):
        raise CustomException(
            status_code=422,
            detail="严格集成模式下未启用 Qdrant 或未配置 QDRANT_URL",
            custom_code=42214,
        )
    embedding = contract.get("embedding")
    if not isinstance(embedding, dict) or str(embedding.get("metric", "")).strip().lower() != "cosine":
        raise CustomException(
            status_code=422,
            detail="Qdrant 方案需要 cosine 向量距离契约",
            custom_code=42214,
        )
    dim = embedding.get("dimensions")
    if type(dim) is not int or not 1 <= dim <= 8192 or not str(embedding.get("model", "")).strip():
        raise CustomException(
            status_code=422,
            detail="Qdrant 方案需要有效的向量模型名称与维度（1–8192）",
            custom_code=42214,
        )
    return {
        **contract,
        "vector_provider": "qdrant",
        "allow_lexical_fallback": contract.get("allow_lexical_fallback") is True,
    }


def try_resolve_vector_target(
    contract: Mapping[str, Any],
    *,
    tenant_id: str,
    kb_id: str,
    generation: int,
) -> VectorCollectionTarget | None:
    """解析方案对应的向量目标；对尚未切代的存量历史旧方案返回 None 以便清理或源代回读跳过。"""
    provider = str(contract.get("vector_provider", "qdrant") or "qdrant").strip().lower()
    if provider != "qdrant":
        return None
    embedding = contract.get("embedding")
    if isinstance(embedding, Mapping):
        raw_dim = embedding.get("dimensions", DEFAULT_DENSE_VECTOR_DIM)
        dim = int(raw_dim) if isinstance(raw_dim, int) and not isinstance(raw_dim, bool) and raw_dim > 0 else DEFAULT_DENSE_VECTOR_DIM
        model = str(embedding.get("model") or "embedding-default").strip() or "embedding-default"
    else:
        dim = DEFAULT_DENSE_VECTOR_DIM
        model = "embedding-default"
    return VectorCollectionTarget(
        tenant_id=tenant_id,
        kb_id=kb_id,
        generation=int(generation),
        dimensions=dim,
        model=model,
        allow_lexical_fallback=contract.get("allow_lexical_fallback") is True,
        provider="qdrant",
    )


def resolve_vector_target(
    contract: Mapping[str, Any],
    *,
    tenant_id: str,
    kb_id: str,
    generation: int,
) -> VectorCollectionTarget:
    """严格解析活跃/目标代际向量目标；遇到已退役或未知提供方时显式拒绝。"""
    target = try_resolve_vector_target(
        contract,
        tenant_id=tenant_id,
        kb_id=kb_id,
        generation=generation,
    )
    if target is None:
        provider = str(contract.get("vector_provider") or "unknown")
        raise CustomException(
            status_code=422,
            detail=f"该代际绑定了已退役或未启用的向量提供方({provider})，请通过方案回填切换至 Qdrant 代际",
            custom_code=42214,
        )
    return target


__all__ = [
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
]
