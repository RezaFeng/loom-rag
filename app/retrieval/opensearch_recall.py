# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 20:20:00
# @Author  : yangyuexiong
# @File    : opensearch_recall.py
"""OpenSearch 3.x 在线多路召回（BM25、向量/语义兜底、精确锚点、统一混合召回）与零冷存储 _source 水化。"""

import math
from collections.abc import Sequence
from typing import Any

from app.integrations.opensearch import (
    DENSE_VECTOR_FIELD,
    OpenSearchGateway,
    build_chunk_index_mapping,
    build_chunk_index_name,
    ensure_chunk_index,
)
from app.pipelines.contracts import ChunkRecord, QueryPlan, RecallHit
from app.retrieval.index_backend import compute_sparse_vector


def _l2_normalize_vector(vector: Sequence[float]) -> list[float]:
    """对在线查询向量做 L2 单位归一化，保证 FAISS innerproduct 得分与余弦相似度一致。"""
    values = [float(val) for val in vector]
    norm = math.sqrt(sum(v * v for v in values))
    if norm <= 1e-12:
        return values
    return [v / norm for v in values]


_MULTI_MATCH_FIELDS: list[str] = [
    "doc_title^3.0",
    "heading_path^2.0",
    "chunk_text^1.0",
]


def _resolve_allowed_build_uids(
    allowed_build_uids: set[str] | Sequence[str] | None,
    query_plan: QueryPlan,
) -> set[str] | None:
    """解析生效构建白名单集合，优先采用显式入参，其次回落至查询计划。"""
    raw = allowed_build_uids if allowed_build_uids is not None else query_plan.allowed_build_uids
    if raw is None:
        return None
    return {str(uid).strip() for uid in raw if str(uid).strip()}


def _build_base_filters(
    tenant_id: str,
    kb_id: str,
    tag_filters: list[str] | None = None,
    allowed_build_uids: set[str] | Sequence[str] | None = None,
    generation: int | None = None,
) -> list[dict[str, Any]]:
    """构造租户、知识库、生效代际、生效构建白名单及可选标签分面的 OpenSearch bool.filter 条件列表。"""
    filters: list[dict[str, Any]] = [
        {
            "term": {
                "tenant_id": tenant_id,
            },
        },
        {
            "term": {
                "kb_id": kb_id,
            },
        },
    ]
    if generation is not None:
        filters.append(
            {
                "term": {
                    "generation": int(generation),
                },
            },
        )
    if allowed_build_uids is not None:
        sorted_uids = sorted({str(uid).strip() for uid in allowed_build_uids if str(uid).strip()})
        filters.append(
            {
                "terms": {
                    "build_uid": sorted_uids,
                },
            },
        )
    for raw_tag in tag_filters or []:
        cleaned = raw_tag.strip()
        if not cleaned:
            continue
        if ":" in cleaned:
            filters.append(
                {
                    "term": {
                        "tag_facets": cleaned,
                    },
                },
            )
        else:
            filters.append(
                {
                    "bool": {
                        "should": [
                            {
                                "term": {
                                    "tag_facets": cleaned,
                                },
                            },
                            {
                                "wildcard": {
                                    "tag_facets": f"*:{cleaned}",
                                },
                            },
                        ],
                        "minimum_should_match": 1,
                    },
                },
            )
    return filters


def _extract_raw_hits(response: dict[str, Any]) -> list[dict[str, Any]]:
    """从 OpenSearch search 响应字典中安全提取 hits.hits 列表。"""
    hits_block = response.get("hits")
    if not isinstance(hits_block, dict):
        return []
    raw_hits = hits_block.get("hits")
    if not isinstance(raw_hits, list):
        return []
    return [item for item in raw_hits if isinstance(item, dict)]


def hydrate_chunk_from_source(
    source: dict[str, Any],
    *,
    fallback_tenant_id: str,
    fallback_kb_id: str,
    fallback_chunk_uid: str = "",
) -> ChunkRecord | None:
    """直接从 OpenSearch 命中的 _source 字段水化 ChunkRecord（零 RustFS 读放大）。

    当 _source 未携带稀疏词频向量时，基于 derived_source 原则直接由 chunk_text
    现场计算 L2 归一化稀疏向量供后续 Cholesky DPP 与 MMR 多样性重排使用。

    Args:
        source: OpenSearch 单条命中的 ``_source`` 字典。
        fallback_tenant_id: 当 _source 缺少 tenant_id 时的回退租户标识。
        fallback_kb_id: 当 _source 缺少 kb_id 时的回退知识库标识。
        fallback_chunk_uid: 当 _source 缺少 chunk_uid 时的回退文档 _id。

    Returns:
        水化完成的 ``ChunkRecord``；缺少必要主键字段时返回 ``None``。
    """
    chunk_uid = str(source.get("chunk_uid") or fallback_chunk_uid or "").strip()
    doc_uid = str(source.get("doc_uid") or "").strip()
    if not chunk_uid or not doc_uid:
        return None

    raw_heading = source.get("heading_path")
    heading_path = " > ".join(str(part).strip() for part in raw_heading if str(part).strip()) if isinstance(raw_heading, list) else str(raw_heading or "")

    chunk_text = str(source.get("chunk_text") or source.get("content_text") or "")
    raw_text_val = source.get("raw_text")
    raw_text = str(raw_text_val) if raw_text_val is not None else chunk_text

    raw_tags = source.get("tag_facets")
    if not isinstance(raw_tags, list):
        raw_tags = source.get("tags_json")
    tag_facets = [str(tag) for tag in raw_tags] if isinstance(raw_tags, list) else []

    raw_boxes = source.get("prov_boxes")
    if not isinstance(raw_boxes, list):
        raw_boxes = source.get("bbox_json")
    prov_boxes = [dict(item) for item in raw_boxes if isinstance(item, dict)] if isinstance(raw_boxes, list) else []

    raw_vec = source.get("token_vector")
    if not isinstance(raw_vec, dict):
        raw_vec = source.get("token_vector_json")
    token_vector = {str(k): float(v) for k, v in raw_vec.items()} if isinstance(raw_vec, dict) and raw_vec else compute_sparse_vector(chunk_text)

    raw_parent = source.get("parent_node_id")
    raw_std = source.get("std_code") if source.get("std_code") is not None else source.get("doc_series")
    raw_year = source.get("doc_year")
    doc_year = int(raw_year) if raw_year is not None else None

    return ChunkRecord(
        chunk_uid=chunk_uid,
        tenant_id=str(source.get("tenant_id") or fallback_tenant_id),
        kb_id=str(source.get("kb_id") or fallback_kb_id),
        doc_uid=doc_uid,
        doc_version=int(source.get("doc_version") or 1),
        build_uid=str(source.get("build_uid") or ""),
        chunk_index=int(source.get("chunk_index") or 0),
        node_id=str(source.get("node_id") or ""),
        parent_node_id=str(raw_parent) if raw_parent is not None else None,
        doc_title=str(source.get("doc_title") or ""),
        heading_path=heading_path,
        chunk_text=chunk_text,
        raw_text=raw_text,
        page_start=int(source.get("page_start") or source.get("page_no") or 1),
        std_code=str(raw_std) if raw_std is not None else None,
        doc_year=doc_year,
        tag_facets=tag_facets,
        prov_boxes=prov_boxes,
        token_count=int(source.get("token_count") or 0),
        token_vector=token_vector,
    )


def _sparse_cosine(vec_a: dict[str, float], vec_b: dict[str, float]) -> float:
    """计算两个已归一化稀疏向量的余弦相似度。"""
    if not vec_a or not vec_b:
        return 0.0
    if len(vec_a) > len(vec_b):
        vec_a, vec_b = vec_b, vec_a
    score = 0.0
    for token, weight in vec_a.items():
        other = vec_b.get(token)
        if other is not None:
            score += weight * other
    return score


def _build_lexical_should_clauses(query_plan: QueryPlan) -> list[dict[str, Any]]:
    """构造多字段加权 BM25、短语提权、同义词扩展与历史碎词兼容子句。"""
    should_clauses: list[dict[str, Any]] = []
    cleaned_raw = query_plan.raw_query.strip()
    if cleaned_raw:
        should_clauses.append(
            {
                "multi_match": {
                    "query": cleaned_raw,
                    "fields": list(_MULTI_MATCH_FIELDS),
                    "type": "best_fields",
                    "boost": 1.0,
                },
            },
        )
        should_clauses.append(
            {
                "match_phrase": {
                    "chunk_text": {
                        "query": cleaned_raw,
                        "slop": 2,
                        "boost": 1.5,
                    },
                },
            },
        )
    for term in query_plan.expanded_terms:
        cleaned_term = term.strip()
        if not cleaned_term:
            continue
        syn_boost = float(query_plan.synonym_weights.get(cleaned_term, 0.75))
        should_clauses.append(
            {
                "multi_match": {
                    "query": cleaned_term,
                    "fields": list(_MULTI_MATCH_FIELDS),
                    "type": "best_fields",
                    "boost": syn_boost,
                },
            },
        )
    for part_a, part_b in query_plan.legacy_phrase_pairs:
        if not part_a.strip() or not part_b.strip():
            continue
        should_clauses.append(
            {
                "bool": {
                    "must": [
                        {
                            "match_phrase": {
                                "chunk_text": part_a,
                            },
                        },
                        {
                            "match_phrase": {
                                "chunk_text": part_b,
                            },
                        },
                    ],
                    "boost": 1.6,
                },
            },
        )
    return should_clauses


def _evaluate_anchor_match(chunk: ChunkRecord, query_plan: QueryPlan) -> tuple[bool, bool, bool]:
    """判定切块是否精确匹配查询计划中的文档系列编号、条款号与年份。"""
    target_std = query_plan.std_code.upper() if query_plan.std_code else None
    target_clause = query_plan.clause_no

    std_matched = False
    if target_std is not None:
        if chunk.std_code is not None:
            std_matched = chunk.std_code.upper() == target_std
        else:
            compact = target_std.replace("_", " ")
            upper_text = chunk.chunk_text.upper()
            upper_title = chunk.doc_title.upper()
            std_matched = target_std in upper_text or compact in upper_text or target_std in upper_title or compact in upper_title

    clause_matched = False
    if target_clause is not None:
        clause_matched = target_clause in chunk.heading_path or f"第{target_clause}条" in chunk.chunk_text or target_clause in chunk.chunk_text

    year_matched = query_plan.year is not None and chunk.doc_year == query_plan.year
    return (std_matched, clause_matched, year_matched)


async def search_opensearch_bm25(
    gateway: OpenSearchGateway,
    *,
    tenant_id: str,
    kb_id: str,
    query_plan: QueryPlan,
    limit: int = 60,
    tag_filters: list[str] | None = None,
    allowed_build_uids: set[str] | Sequence[str] | None = None,
    generation: int | None = None,
) -> list[RecallHit]:
    """通过 OpenSearch 3.x DSL 执行多字段加权 BM25 词法召回。

    Args:
        gateway: OpenSearch 异步网关实例。
        tenant_id: 租户标识。
        kb_id: 知识库标识。
        query_plan: 查询解析计划（含同义词扩展与历史碎词兼容对）。
        limit: 召回候选上限。
        tag_filters: 可选显式标签过滤条件列表。
        allowed_build_uids: 可选允许检索的生效构建标识集合；传入空集合时直接返回空列表。
        generation: 可选生效索引代际号过滤条件。

    Returns:
        按相关性降序排列的 BM25 命中列表。
    """
    if limit <= 0:
        return []
    allowed_set = _resolve_allowed_build_uids(allowed_build_uids, query_plan)
    if allowed_set is not None and not allowed_set:
        return []

    should_clauses = _build_lexical_should_clauses(query_plan)
    if not should_clauses:
        return []

    body: dict[str, Any] = {
        "size": limit,
        "query": {
            "bool": {
                "filter": _build_base_filters(
                    tenant_id,
                    kb_id,
                    tag_filters,
                    allowed_build_uids=allowed_set,
                    generation=generation,
                ),
                "should": should_clauses,
                "minimum_should_match": 1,
            },
        },
    }
    index_name = build_chunk_index_name(tenant_id, kb_id)
    response = await gateway.search_documents(index=index_name, body=body)
    raw_hits = _extract_raw_hits(response)

    results: list[RecallHit] = []
    for raw_hit in raw_hits:
        source = raw_hit.get("_source")
        if not isinstance(source, dict):
            continue
        chunk = hydrate_chunk_from_source(
            source,
            fallback_tenant_id=tenant_id,
            fallback_kb_id=kb_id,
            fallback_chunk_uid=str(raw_hit.get("_id") or ""),
        )
        if chunk is None:
            continue
        if allowed_set is not None and chunk.build_uid not in allowed_set:
            continue
        raw_score = float(raw_hit.get("_score") or 0.0)
        score = round(raw_score if raw_score > 0.0 else 0.01, 6)
        results.append(
            RecallHit(
                chunk=chunk,
                score=score,
                channel="bm25",
                rank=len(results) + 1,
                channel_scores={
                    "bm25": score,
                },
            ),
        )
        if len(results) >= limit:
            break
    return results


async def search_opensearch_dense(
    gateway: OpenSearchGateway,
    *,
    tenant_id: str,
    kb_id: str,
    query_plan: QueryPlan,
    limit: int = 60,
    tag_filters: list[str] | None = None,
    allowed_build_uids: set[str] | Sequence[str] | None = None,
    query_vector: list[float] | None = None,
    generation: int | None = None,
) -> list[RecallHit]:
    """通过 OpenSearch 3.x DSL 执行稠密 k-NN 或离线语义回退召回。

    Args:
        gateway: OpenSearch 异步网关实例。
        tenant_id: 租户标识。
        kb_id: 知识库标识。
        query_plan: 查询解析计划。
        limit: 召回候选上限。
        tag_filters: 可选显式标签过滤条件列表。
        allowed_build_uids: 可选允许检索的生效构建标识集合；传入空集合时直接返回空列表。
        query_vector: 可选稠密向量；为空时尝试读取查询计划向量或使用语义扩展 multi_match 兜底。
        generation: 可选生效索引代际号过滤条件。

    Returns:
        按语义相关性降序排列的 dense 通道命中列表。
    """
    if limit <= 0:
        return []
    allowed_set = _resolve_allowed_build_uids(allowed_build_uids, query_plan)
    if allowed_set is not None and not allowed_set:
        return []

    effective_vector = query_vector
    if effective_vector is None and isinstance(query_plan.query_vector, list) and query_plan.query_vector:
        effective_vector = query_plan.query_vector

    query_text = " ".join([query_plan.raw_query, *query_plan.expanded_terms]).strip()
    if not effective_vector and not query_text:
        return []

    filters = _build_base_filters(
        tenant_id,
        kb_id,
        tag_filters,
        allowed_build_uids=allowed_set,
        generation=generation,
    )
    if effective_vector:
        knn_clause: dict[str, Any] = {
            "vector": _l2_normalize_vector(effective_vector),
            "k": limit,
        }
        if filters:
            knn_clause["filter"] = {"bool": {"filter": filters}}
        body: dict[str, Any] = {
            "size": limit,
            "query": {
                "bool": {
                    "filter": filters,
                    "must": [
                        {
                            "knn": {
                                DENSE_VECTOR_FIELD: knn_clause,
                            },
                        },
                    ],
                },
            },
        }
    else:
        body = {
            "size": limit,
            "query": {
                "bool": {
                    "filter": filters,
                    "should": [
                        {
                            "multi_match": {
                                "query": query_text,
                                "fields": list(_MULTI_MATCH_FIELDS),
                                "type": "most_fields",
                            },
                        },
                    ],
                    "minimum_should_match": 1,
                },
            },
        }

    index_name = build_chunk_index_name(tenant_id, kb_id)
    response = await gateway.search_documents(index=index_name, body=body)
    raw_hits = _extract_raw_hits(response)
    if isinstance(query_plan.query_vector, dict) and query_plan.query_vector:
        query_sparse_vec = {str(k): float(v) for k, v in query_plan.query_vector.items()}
    else:
        query_sparse_vec = compute_sparse_vector(query_text) if query_text else {}

    scored: list[tuple[float, ChunkRecord]] = []
    for raw_hit in raw_hits:
        source = raw_hit.get("_source")
        if not isinstance(source, dict):
            continue
        chunk = hydrate_chunk_from_source(
            source,
            fallback_tenant_id=tenant_id,
            fallback_kb_id=kb_id,
            fallback_chunk_uid=str(raw_hit.get("_id") or ""),
        )
        if chunk is None:
            continue
        if allowed_set is not None and chunk.build_uid not in allowed_set:
            continue
        raw_score = float(raw_hit.get("_score") or 0.0)
        if effective_vector and raw_score > 0.0:
            score = raw_score
        else:
            sim = _sparse_cosine(query_sparse_vec, chunk.token_vector)
            score = sim if sim > 0.0 else (raw_score if raw_score > 0.0 else 0.01)
        scored.append((round(score, 6), chunk))

    scored.sort(key=lambda item: (-item[0], item[1].chunk_uid))
    return [
        RecallHit(
            chunk=chunk,
            score=score,
            channel="dense",
            rank=idx,
            channel_scores={
                "dense": score,
            },
        )
        for idx, (score, chunk) in enumerate(scored[:limit], start=1)
    ]


async def search_opensearch_anchor(
    gateway: OpenSearchGateway,
    *,
    tenant_id: str,
    kb_id: str,
    query_plan: QueryPlan,
    limit: int = 20,
    tag_filters: list[str] | None = None,
    allowed_build_uids: set[str] | Sequence[str] | None = None,
    generation: int | None = None,
) -> list[RecallHit]:
    """通过 OpenSearch 3.x DSL 执行精确文号与条款号锚点召回。

    Args:
        gateway: OpenSearch 异步网关实例。
        tenant_id: 租户标识。
        kb_id: 知识库标识。
        query_plan: 查询解析计划。
        limit: 召回候选上限。
        tag_filters: 可选显式标签过滤条件列表。
        allowed_build_uids: 可选允许检索的生效构建标识集合；传入空集合时直接返回空列表。
        generation: 可选生效索引代际号过滤条件。

    Returns:
        携带 ``protected`` 保送标记的锚点命中列表。
    """
    if (query_plan.std_code is None and query_plan.clause_no is None) or limit <= 0:
        return []
    allowed_set = _resolve_allowed_build_uids(allowed_build_uids, query_plan)
    if allowed_set is not None and not allowed_set:
        return []

    must_clauses: list[dict[str, Any]] = []
    should_clauses: list[dict[str, Any]] = []

    if query_plan.std_code is not None:
        compact_std = query_plan.std_code.replace("_", " ")
        std_should: list[dict[str, Any]] = [
            {
                "term": {
                    "std_code": query_plan.std_code,
                },
            },
            {
                "term": {
                    "std_code": query_plan.std_code.upper(),
                },
            },
            {
                "match_phrase": {
                    "chunk_text": query_plan.std_code,
                },
            },
            {
                "match_phrase": {
                    "chunk_text": compact_std,
                },
            },
            {
                "match_phrase": {
                    "doc_title": compact_std,
                },
            },
        ]
        must_clauses.append(
            {
                "bool": {
                    "should": std_should,
                    "minimum_should_match": 1,
                    "boost": 2.0,
                },
            },
        )

    if query_plan.clause_no is not None:
        clause_clause: dict[str, Any] = {
            "bool": {
                "should": [
                    {
                        "match_phrase": {
                            "heading_path": query_plan.clause_no,
                        },
                    },
                    {
                        "match_phrase": {
                            "chunk_text": f"第{query_plan.clause_no}条",
                        },
                    },
                    {
                        "match_phrase": {
                            "chunk_text": query_plan.clause_no,
                        },
                    },
                ],
                "minimum_should_match": 1,
                "boost": 1.5,
            },
        }
        if query_plan.std_code is not None:
            should_clauses.append(clause_clause)
        else:
            must_clauses.append(clause_clause)

    if query_plan.year is not None:
        should_clauses.append(
            {
                "term": {
                    "doc_year": query_plan.year,
                },
            },
        )

    bool_query: dict[str, Any] = {
        "filter": _build_base_filters(
            tenant_id,
            kb_id,
            tag_filters,
            allowed_build_uids=allowed_set,
            generation=generation,
        ),
        "must": must_clauses,
    }
    if should_clauses:
        bool_query["should"] = should_clauses

    body: dict[str, Any] = {
        "size": limit,
        "query": {
            "bool": bool_query,
        },
    }
    index_name = build_chunk_index_name(tenant_id, kb_id)
    response = await gateway.search_documents(index=index_name, body=body)
    raw_hits = _extract_raw_hits(response)

    target_std = query_plan.std_code.upper() if query_plan.std_code else None
    target_clause = query_plan.clause_no

    scored: list[tuple[float, bool, ChunkRecord]] = []
    for raw_hit in raw_hits:
        source = raw_hit.get("_source")
        if not isinstance(source, dict):
            continue
        chunk = hydrate_chunk_from_source(
            source,
            fallback_tenant_id=tenant_id,
            fallback_kb_id=kb_id,
            fallback_chunk_uid=str(raw_hit.get("_id") or ""),
        )
        if chunk is None:
            continue
        if allowed_set is not None and chunk.build_uid not in allowed_set:
            continue

        std_matched, clause_matched, year_matched = _evaluate_anchor_match(chunk, query_plan)

        if target_std is not None and target_clause is not None:
            if std_matched and clause_matched:
                score = 1.0 if year_matched or query_plan.year is None else 0.92
                scored.append((score, True, chunk))
            elif std_matched:
                scored.append((0.75, False, chunk))
        elif target_std is not None and std_matched:
            score = 0.95 if year_matched or query_plan.year is None else 0.85
            scored.append((score, True, chunk))
        elif target_clause is not None and clause_matched:
            scored.append((0.88, True, chunk))
        else:
            raw_score = float(raw_hit.get("_score") or 0.5)
            scored.append((round(raw_score, 6), False, chunk))

    scored.sort(key=lambda item: (-item[0], item[2].chunk_uid))
    return [
        RecallHit(
            chunk=chunk,
            score=round(score, 6),
            channel="anchor",
            rank=idx,
            protected=is_protected,
            channel_scores={
                "anchor": round(score, 6),
            },
        )
        for idx, (score, is_protected, chunk) in enumerate(scored[:limit], start=1)
    ]


async def search_opensearch_hybrid(
    gateway: OpenSearchGateway,
    *,
    tenant_id: str,
    kb_id: str,
    query_plan: QueryPlan,
    limit: int = 60,
    tag_filters: list[str] | None = None,
    allowed_build_uids: set[str] | Sequence[str] | None = None,
    query_vector: list[float] | None = None,
    generation: int | None = None,
) -> list[RecallHit]:
    """通过单次 OpenSearch 3.x 统一混合查询融合词法 BM25、同义词/碎词、精确锚点与向量提权。

    Args:
        gateway: OpenSearch 异步网关实例。
        tenant_id: 租户标识。
        kb_id: 知识库标识。
        query_plan: 查询解析计划。
        limit: 召回候选上限。
        tag_filters: 可选显式标签过滤条件列表。
        allowed_build_uids: 可选允许检索的生效构建标识集合；传入空集合时直接返回空列表。
        query_vector: 可选稠密向量；为空时自动叠加稀疏向量余弦相似度提权。
        generation: 可选生效索引代际号过滤条件。

    Returns:
        按保送优先与综合得分降序排列的统一混合召回命中列表。
    """
    if limit <= 0:
        return []
    allowed_set = _resolve_allowed_build_uids(allowed_build_uids, query_plan)
    if allowed_set is not None and not allowed_set:
        return []

    effective_vector = query_vector
    if effective_vector is None and isinstance(query_plan.query_vector, list) and query_plan.query_vector:
        effective_vector = query_plan.query_vector

    should_clauses = _build_lexical_should_clauses(query_plan)

    if query_plan.std_code is not None:
        compact_std = query_plan.std_code.replace("_", " ")
        should_clauses.append(
            {
                "bool": {
                    "should": [
                        {
                            "term": {
                                "std_code": query_plan.std_code,
                            },
                        },
                        {
                            "term": {
                                "std_code": query_plan.std_code.upper(),
                            },
                        },
                        {
                            "match_phrase": {
                                "doc_title": compact_std,
                            },
                        },
                        {
                            "match_phrase": {
                                "chunk_text": compact_std,
                            },
                        },
                    ],
                    "minimum_should_match": 1,
                    "boost": 3.0,
                },
            },
        )

    if query_plan.clause_no is not None:
        should_clauses.append(
            {
                "bool": {
                    "should": [
                        {
                            "match_phrase": {
                                "heading_path": query_plan.clause_no,
                            },
                        },
                        {
                            "match_phrase": {
                                "chunk_text": f"第{query_plan.clause_no}条",
                            },
                        },
                        {
                            "match_phrase": {
                                "chunk_text": query_plan.clause_no,
                            },
                        },
                    ],
                    "minimum_should_match": 1,
                    "boost": 2.0,
                },
            },
        )

    if query_plan.year is not None:
        should_clauses.append(
            {
                "term": {
                    "doc_year": {
                        "value": query_plan.year,
                        "boost": 1.2,
                    },
                },
            },
        )

    base_filters = _build_base_filters(
        tenant_id,
        kb_id,
        tag_filters,
        allowed_build_uids=allowed_set,
        generation=generation,
    )
    if effective_vector:
        stat_knn_clause: dict[str, Any] = {
            "vector": _l2_normalize_vector(effective_vector),
            "k": limit,
            "boost": 2.0,
        }
        if base_filters:
            stat_knn_clause["filter"] = {"bool": {"filter": base_filters}}
        should_clauses.append(
            {
                "knn": {
                    DENSE_VECTOR_FIELD: stat_knn_clause,
                },
            },
        )

    if not should_clauses:
        return []

    body: dict[str, Any] = {
        "size": limit,
        "query": {
            "bool": {
                "filter": base_filters,
                "should": should_clauses,
                "minimum_should_match": 1,
            },
        },
    }
    index_name = build_chunk_index_name(tenant_id, kb_id)
    response = await gateway.search_documents(index=index_name, body=body)
    raw_hits = _extract_raw_hits(response)

    query_text = " ".join([query_plan.raw_query, *query_plan.expanded_terms]).strip()
    if isinstance(query_plan.query_vector, dict) and query_plan.query_vector:
        query_sparse_vec = {str(k): float(v) for k, v in query_plan.query_vector.items()}
    else:
        query_sparse_vec = compute_sparse_vector(query_text) if query_text else {}

    scored: list[tuple[float, bool, float, float, ChunkRecord]] = []
    for raw_hit in raw_hits:
        source = raw_hit.get("_source")
        if not isinstance(source, dict):
            continue
        chunk = hydrate_chunk_from_source(
            source,
            fallback_tenant_id=tenant_id,
            fallback_kb_id=kb_id,
            fallback_chunk_uid=str(raw_hit.get("_id") or ""),
        )
        if chunk is None:
            continue
        if allowed_set is not None and chunk.build_uid not in allowed_set:
            continue

        raw_score = float(raw_hit.get("_score") or 0.0)
        base_score = raw_score if raw_score > 0.0 else 0.01
        sparse_sim = _sparse_cosine(query_sparse_vec, chunk.token_vector)

        std_matched, clause_matched, year_matched = _evaluate_anchor_match(chunk, query_plan)
        is_protected = False
        anchor_bonus = 0.0
        if query_plan.std_code is not None and query_plan.clause_no is not None:
            if std_matched and clause_matched:
                is_protected = True
                anchor_bonus = 1.0 if year_matched or query_plan.year is None else 0.8
            elif std_matched:
                anchor_bonus = 0.35
        elif query_plan.std_code is not None and std_matched:
            is_protected = True
            anchor_bonus = 0.85 if year_matched or query_plan.year is None else 0.65
        elif query_plan.clause_no is not None and clause_matched:
            is_protected = True
            anchor_bonus = 0.75

        combined_score = round(base_score + sparse_sim * 0.5 + anchor_bonus, 6)
        scored.append((combined_score, is_protected, round(base_score, 6), round(sparse_sim, 6), chunk))

    scored.sort(key=lambda item: (not item[1], -item[0], item[4].chunk_uid))
    results: list[RecallHit] = []
    for idx, (combined_score, is_protected, lexical_score, sparse_sim, chunk) in enumerate(scored[:limit], start=1):
        ch_scores: dict[str, float] = {
            "opensearch_hybrid": combined_score,
            "bm25": lexical_score,
        }
        if sparse_sim > 0.0:
            ch_scores["sparse"] = sparse_sim
        if is_protected:
            ch_scores["anchor"] = 1.0
        results.append(
            RecallHit(
                chunk=chunk,
                score=combined_score,
                channel="opensearch_hybrid",
                rank=idx,
                protected=is_protected,
                channel_scores=ch_scores,
            ),
        )
    return results


__all__ = [
    "DENSE_VECTOR_FIELD",
    "build_chunk_index_mapping",
    "ensure_chunk_index",
    "hydrate_chunk_from_source",
    "search_opensearch_anchor",
    "search_opensearch_bm25",
    "search_opensearch_dense",
    "search_opensearch_hybrid",
]
