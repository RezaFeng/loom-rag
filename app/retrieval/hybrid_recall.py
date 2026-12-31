# -*- coding: utf-8 -*-
"""引擎中立的 Qdrant 混合召回与稀疏编码查询模块（PR23/PR25）。"""

from __future__ import annotations

import math
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import Any

from app.integrations.vector_store import (
    HybridSearchBatchResult,
    HybridVectorStore,
    VectorCollectionTarget,
)
from app.pipelines.contracts import ChunkRecord, QueryPlan, RecallHit
from app.utils.evidence_text import resolve_evidence_raw_text
from app.utils.sparse_encoder import encode_query_sparse_terms

EvidenceHydrateCallback = Callable[[Sequence[str]], Awaitable[dict[str, ChunkRecord]]]


def l2_normalize_query_vector(vector: Sequence[float]) -> list[float]:
    """对在线查询稠密向量执行 L2 单位归一化。"""
    values = [float(val) for val in vector]
    norm = math.sqrt(sum(v * v for v in values))
    if norm <= 1e-12:
        return values
    return [v / norm for v in values]


def hydrate_chunk_from_mapping(
    source: Mapping[str, Any],
    *,
    fallback_tenant_id: str,
    fallback_kb_id: str,
    fallback_chunk_uid: str = "",
) -> ChunkRecord | None:
    """将 PG kb_chunk_evidences 行或字典快照反序列化为标准 ChunkRecord。"""
    chunk_uid = str(source.get("chunk_uid") or fallback_chunk_uid).strip()
    doc_uid = str(source.get("doc_uid") or "").strip()
    build_uid = str(source.get("build_uid") or "").strip()
    if not chunk_uid or not doc_uid or not build_uid:
        return None
    raw_tags = source.get("tag_facets") if "tag_facets" in source else source.get("tag_facets_json")
    tag_facets = [str(item).strip() for item in raw_tags if str(item).strip()] if isinstance(raw_tags, list) else []
    raw_boxes = source.get("prov_boxes") if "prov_boxes" in source else source.get("prov_boxes_json")
    prov_boxes = [dict(item) for item in raw_boxes if isinstance(item, dict)] if isinstance(raw_boxes, list) else []
    raw_year = source.get("doc_year")
    doc_year = int(raw_year) if isinstance(raw_year, int) and not isinstance(raw_year, bool) else None
    raw_parent = source.get("parent_node_id")
    parent_node_id = str(raw_parent) if raw_parent is not None else None
    raw_std = source.get("std_code")
    std_code = str(raw_std).strip().upper() if raw_std and str(raw_std).strip() else None

    c_text = str(source.get("chunk_text") or "")
    raw_val = source.get("raw_text")
    raw_offset_val = source.get("raw_text_offset")
    resolved_offset = int(raw_offset_val) if isinstance(raw_offset_val, int) and not isinstance(raw_offset_val, bool) else 0
    resolved_raw = resolve_evidence_raw_text(
        c_text,
        str(raw_val) if raw_val is not None else None,
        resolved_offset,
    )

    return ChunkRecord(
        chunk_uid=chunk_uid,
        tenant_id=str(source.get("tenant_id") or fallback_tenant_id),
        kb_id=str(source.get("kb_id") or fallback_kb_id),
        doc_uid=doc_uid,
        doc_version=max(1, int(source.get("doc_version") or 1)),
        build_uid=build_uid,
        chunk_index=max(0, int(source.get("chunk_index") or 0)),
        node_id=str(source.get("node_id") or ""),
        parent_node_id=parent_node_id,
        doc_title=str(source.get("doc_title") or ""),
        heading_path=str(source.get("heading_path") or ""),
        chunk_text=c_text,
        raw_text=resolved_raw,
        page_start=max(1, int(source.get("page_start") or 1)),
        std_code=std_code,
        doc_year=doc_year,
        tag_facets=tag_facets,
        prov_boxes=prov_boxes,
        token_count=max(0, int(source.get("token_count") or 0)),
    )


def materialize_channel_hits(
    scored_ids: Sequence[tuple[str, float]],
    hydrated_map: Mapping[str, ChunkRecord],
    *,
    channel: str,
    limit: int,
) -> list[RecallHit]:
    """将无正文候选 ID 得分列表与 PG 回读的 ChunkRecord 组装为标准 RecallHit 列表。"""
    hits: list[RecallHit] = []
    capped = max(1, int(limit))
    for point_id, score in scored_ids:
        chunk = hydrated_map.get(point_id)
        if chunk is None:
            continue
        numeric_score = round(float(score), 6)
        hits.append(
            RecallHit(
                chunk=chunk,
                score=numeric_score,
                channel=channel,
                rank=len(hits) + 1,
                protected=False,
                channel_scores={channel: numeric_score},
            ),
        )
        if len(hits) >= capped:
            break
    return hits


async def run_hybrid_vector_batch_search(
    vector_store: HybridVectorStore,
    *,
    target: VectorCollectionTarget,
    query_plan: QueryPlan,
    dense_vector: Sequence[float] | None,
    include_sparse: bool,
    limit: int,
    tag_filters: Sequence[str] = (),
    exclude_build_uids: Sequence[str] = (),
) -> HybridSearchBatchResult:
    """将查询向量归一化并编码稀疏查询后，发起单次混合向量引擎批查。"""
    normalized_dense = l2_normalize_query_vector(dense_vector) if dense_vector is not None and len(dense_vector) > 0 else None
    sparse_query: dict[int, float] | None = None
    if include_sparse:
        sparse_query = encode_query_sparse_terms(
            query_plan.raw_query,
            expanded_terms=query_plan.expanded_terms,
            synonym_weights=query_plan.synonym_weights,
            enable_title_pinyin=True,
        )
    return await vector_store.search_hybrid(
        target,
        dense_vector=normalized_dense,
        sparse_vector=sparse_query,
        limit=max(1, int(limit)),
        tag_filters=tag_filters,
        exclude_build_uids=exclude_build_uids,
    )


__all__ = [
    "EvidenceHydrateCallback",
    "hydrate_chunk_from_mapping",
    "l2_normalize_query_vector",
    "materialize_channel_hits",
    "run_hybrid_vector_batch_search",
]
