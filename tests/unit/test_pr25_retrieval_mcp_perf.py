# -*- coding: utf-8 -*-
"""PR25 检索算法向量化、2-gram 同义词索引与 Qdrant 客户端批处理/缓存回归与性能测试。"""

from __future__ import annotations

import asyncio
import math
import random
import time
from collections.abc import Mapping, Sequence
from types import SimpleNamespace
from typing import Any

import grpc
import pytest
from qdrant_client import models
from qdrant_client.http.exceptions import UnexpectedResponse

from app.core.config import BaseConfig
from app.integrations import qdrant as qdrant_mod
from app.integrations.qdrant import (
    DENSE_VECTOR_NAME,
    SPARSE_VECTOR_NAME,
    QdrantHybridVectorStore,
)
from app.integrations.vector_store import (
    HybridSearchBatchResult,
    HybridVectorPoint,
    VectorCollectionTarget,
)
from app.pipelines.contracts import ChunkRecord, QueryPlan, RecallHit
from app.retrieval.fusion_dpp import rerank_cholesky_dpp
from app.retrieval.query_ops import CompiledSynonymMatcher, analyze_query
from app.retrieval.rerank_multihop import (
    _compute_local_cross_interaction_score,
    _ordered_bigram_proximity_ratio,
    rerank_cross_encoder,
    rerank_mmr,
)
from app.retrieval.text_tokens import compute_lexical_tf, tokenize_text

# ---------------------------------------------------------------------------
# Reference implementations (verbatim old algorithms)
# ---------------------------------------------------------------------------


def _ref_sparse_cosine(vec_a: dict[str, float], vec_b: dict[str, float]) -> float:
    if not vec_a or not vec_b:
        return 0.0
    if len(vec_a) > len(vec_b):
        vec_a, vec_b = vec_b, vec_a
    dot = 0.0
    for key, val in vec_a.items():
        other = vec_b.get(key)
        if other is not None:
            dot += val * other
    return min(1.0, max(0.0, dot))


def _ref_clone_hit(hit: RecallHit, *, score: float | None = None, rank: int | None = None) -> RecallHit:
    return RecallHit(
        chunk=hit.chunk,
        score=hit.score if score is None else score,
        channel=hit.channel,
        rank=hit.rank if rank is None else rank,
        protected=hit.protected,
        is_amendment=hit.is_amendment,
        amendment_of_doc_uid=hit.amendment_of_doc_uid,
        is_ref_walk=hit.is_ref_walk,
        channel_scores=dict(hit.channel_scores),
    )


def _ref_rerank_mmr(
    hits: list[RecallHit],
    *,
    top_k: int = 8,
    lambda_mult: float = 0.75,
) -> list[RecallHit]:
    if top_k <= 0 or not hits:
        return []

    lam = min(1.0, max(0.0, float(lambda_mult)))
    pinned = [_ref_clone_hit(hit) for hit in hits if hit.is_amendment or hit.protected]
    pinned.sort(key=lambda item: (not item.is_amendment, not item.protected, -item.score, item.chunk.chunk_uid))
    candidates = [_ref_clone_hit(hit) for hit in hits if not (hit.is_amendment or hit.protected)]

    if len(pinned) >= top_k or not candidates:
        trimmed = pinned[:top_k]
        for rank_idx, hit in enumerate(trimmed, start=1):
            hit.rank = rank_idx
        return trimmed

    scores = [hit.score for hit in candidates]
    min_score = min(scores)
    max_score = max(scores)
    span = max_score - min_score
    rel_norms = [(s - min_score) / span if span > 1e-12 else 1.0 for s in scores]

    pinned_vecs = [compute_lexical_tf(hit.chunk.chunk_text) for hit in pinned]
    cand_vecs = [compute_lexical_tf(hit.chunk.chunk_text) for hit in candidates]

    selected_vecs: list[dict[str, float]] = list(pinned_vecs)
    selected_candidates: list[RecallHit] = []
    remaining_indices = list(range(len(candidates)))
    slots = min(top_k - len(pinned), len(candidates))

    for _ in range(slots):
        best_idx = -1
        best_key: tuple[float, float, str] | None = None
        for idx in remaining_indices:
            max_sim = max((_ref_sparse_cosine(cand_vecs[idx], sv) for sv in selected_vecs), default=0.0)
            mmr_val = lam * rel_norms[idx] - (1.0 - lam) * max_sim
            candidate_key = (mmr_val, candidates[idx].score, candidates[idx].chunk.chunk_uid)
            if best_key is None or (
                candidate_key[0] > best_key[0]
                or (candidate_key[0] == best_key[0] and candidate_key[1] > best_key[1])
                or (candidate_key[0] == best_key[0] and candidate_key[1] == best_key[1] and candidate_key[2] < best_key[2])
            ):
                best_key = candidate_key
                best_idx = idx
        if best_idx < 0:
            break
        remaining_indices.remove(best_idx)
        selected_candidates.append(candidates[best_idx])
        selected_vecs.append(cand_vecs[best_idx])

    final_hits = [*pinned, *selected_candidates]
    for rank_idx, hit in enumerate(final_hits, start=1):
        hit.rank = rank_idx
    return final_hits


def _ref_rerank_cholesky_dpp(
    hits: list[RecallHit],
    top_k: int = 8,
    relevance_weight: float = 0.75,
) -> list[RecallHit]:
    if top_k <= 0 or not hits:
        return []
    if len(hits) <= 1:
        single = _ref_clone_hit(hits[0], rank=1)
        return [single]

    pinned = [_ref_clone_hit(hit) for hit in hits if hit.protected or hit.is_amendment]
    candidates = [_ref_clone_hit(hit) for hit in hits if not (hit.protected or hit.is_amendment)]

    if len(pinned) >= top_k or not candidates:
        trimmed = pinned[:top_k]
        for idx, hit in enumerate(trimmed, start=1):
            hit.rank = idx
        return trimmed

    remaining_slots = min(top_k - len(pinned), len(candidates))
    n = len(candidates)
    clamped_alpha = min(1.0, max(0.1, relevance_weight))
    qualities = [max(hit.score, 1e-6) ** clamped_alpha for hit in candidates]
    vectors = [compute_lexical_tf(hit.chunk.chunk_text) for hit in candidates]

    cholesky_rows: list[list[float]] = [[] for _ in range(n)]
    di2 = [q * q for q in qualities]
    selected_indices: list[int] = []
    selected_set: set[int] = set()

    for _ in range(remaining_slots):
        best_idx = -1
        best_gain = -1.0
        for i in range(n):
            if i in selected_set:
                continue
            if di2[i] > best_gain:
                best_gain = di2[i]
                best_idx = i

        if best_idx < 0:
            break
        if best_gain <= 1e-12:
            fallback_rest = [i for i in range(n) if i not in selected_set]
            fallback_rest.sort(key=lambda i: (-candidates[i].score, candidates[i].chunk.chunk_uid))
            needed = remaining_slots - len(selected_indices)
            selected_indices.extend(fallback_rest[:needed])
            break

        selected_indices.append(best_idx)
        selected_set.add(best_idx)

        sqrt_diag = math.sqrt(best_gain)
        c_best = cholesky_rows[best_idx]
        q_best = qualities[best_idx]
        vec_best = vectors[best_idx]

        for i in range(n):
            if i in selected_set:
                continue
            sim = _ref_sparse_cosine(vectors[i], vec_best)
            kernel_val = qualities[i] * sim * q_best
            dot_c = sum(a * b for a, b in zip(cholesky_rows[i], c_best, strict=True))
            e_val = (kernel_val - dot_c) / sqrt_diag
            cholesky_rows[i].append(e_val)
            di2[i] = max(di2[i] - e_val * e_val, 0.0)

    final_hits = [*pinned, *(candidates[i] for i in selected_indices)]
    for idx, hit in enumerate(final_hits, start=1):
        hit.rank = idx
    return final_hits


def _ref_ordered_bigram_proximity_ratio(query_tokens: list[str], doc_tokens: list[str], max_window: int = 4) -> float:
    if len(query_tokens) < 2 or not doc_tokens:
        return 0.0

    positions: dict[str, list[int]] = {}
    for pos, tok in enumerate(doc_tokens):
        positions.setdefault(tok, []).append(pos)

    bigrams = [(query_tokens[i], query_tokens[i + 1]) for i in range(len(query_tokens) - 1)]
    matched = 0
    for first, second in bigrams:
        pos_a = positions.get(first)
        pos_b = positions.get(second)
        if not pos_a or not pos_b:
            continue
        found = False
        for idx_a in pos_a:
            for idx_b in pos_b:
                if 0 < idx_b - idx_a <= max_window:
                    found = True
                    break
            if found:
                break
        if found:
            matched += 1
    return matched / len(bigrams)


def _ref_compute_local_cross_interaction_score(query_plan: QueryPlan, hit: RecallHit) -> float:
    chunk = hit.chunk
    base_score = max(hit.score, 0.0)
    interaction_bonus = 0.0

    query_lower = query_plan.raw_query.strip().lower()
    text_lower = chunk.chunk_text.lower()
    heading_lower = chunk.heading_path.lower()
    title_lower = chunk.doc_title.lower()

    if len(query_lower) >= 2:
        if query_lower in text_lower:
            interaction_bonus += 0.35
        if query_lower in heading_lower:
            interaction_bonus += 0.25
        if query_lower in title_lower:
            interaction_bonus += 0.20

    query_tokens = tokenize_text(query_plan.raw_query)
    if query_tokens:
        doc_tokens = tokenize_text(f"{chunk.doc_title} {chunk.heading_path} {chunk.chunk_text}")
        doc_token_set = set(doc_tokens)
        unique_q = set(query_tokens)
        overlap_ratio = len(unique_q & doc_token_set) / len(unique_q)
        interaction_bonus += 0.25 * overlap_ratio

        proximity_ratio = _ref_ordered_bigram_proximity_ratio(query_tokens, doc_tokens)
        interaction_bonus += 0.30 * proximity_ratio

        heading_tokens = set(tokenize_text(chunk.heading_path))
        if heading_tokens:
            heading_overlap = len(unique_q & heading_tokens) / len(unique_q)
            interaction_bonus += 0.15 * heading_overlap

    if query_plan.std_code is not None:
        target_std = query_plan.std_code.upper()
        compact_std = target_std.replace("_", " ")
        if (
            (chunk.std_code is not None and chunk.std_code.upper() == target_std)
            or target_std in chunk.doc_title.upper()
            or compact_std in chunk.doc_title.upper()
            or target_std in chunk.chunk_text.upper()
            or compact_std in chunk.chunk_text.upper()
        ):
            interaction_bonus += 0.30

    if query_plan.clause_no is not None:
        clause = query_plan.clause_no
        if clause in chunk.heading_path:
            interaction_bonus += 0.35
        elif f"第{clause}条" in chunk.chunk_text:
            interaction_bonus += 0.25
        elif clause in chunk.chunk_text:
            interaction_bonus += 0.15

    return round(base_score + interaction_bonus, 6)


def _ref_expand_synonyms(cleaned: str, synonyms: dict[str, list[str]]) -> tuple[list[str], dict[str, float]]:
    expanded_terms: list[str] = []
    synonym_weights: dict[str, float] = {}
    for term, aliases in synonyms.items():
        if term and term in cleaned:
            for alias in aliases:
                if alias and alias not in expanded_terms and alias != term:
                    expanded_terms.append(alias)
                    synonym_weights[alias] = 0.75
    return expanded_terms, synonym_weights


# ---------------------------------------------------------------------------
# Fixture builders
# ---------------------------------------------------------------------------

_VOCAB_POOL = [
    "消防",
    "喷淋",
    "耐火",
    "疏散",
    "报警",
    "防烟",
    "排烟",
    "电缆",
    "配电",
    "接地",
    "电梯",
    "水泵",
    "阀门",
    "压力",
    "温度",
    "通风",
    "照明",
    "通道",
    "防火门",
    "消火栓",
    "alpha",
    "beta",
    "gamma",
    "delta",
    "sensor",
    "pump",
    "valve",
    "alarm",
    "relay",
    "panel",
]


def _make_hit(
    idx: int,
    text: str,
    score: float,
    *,
    protected: bool = False,
    is_amendment: bool = False,
    heading: str = "",
    doc_title: str = "测试规范",
    std_code: str | None = None,
) -> RecallHit:
    chunk = ChunkRecord(
        chunk_uid=f"chk-{idx:04d}",
        tenant_id="t1",
        kb_id="kb-1",
        doc_uid=f"doc-{idx % 10}",
        doc_version=1,
        build_uid="bld-1",
        chunk_index=idx,
        node_id=f"node-{idx:04d}",
        parent_node_id=None,
        doc_title=doc_title,
        heading_path=heading or f"第{idx % 5 + 1}章 > 第{idx % 9 + 1}.1条",
        chunk_text=text,
        raw_text=text,
        page_start=1,
        std_code=std_code,
        doc_year=2025,
        tag_facets=[],
        prov_boxes=[],
        token_count=max(1, len(text.split())),
    )
    return RecallHit(
        chunk=chunk,
        score=score,
        channel="hybrid",
        rank=idx + 1,
        protected=protected,
        is_amendment=is_amendment,
        channel_scores={"hybrid": score},
    )


def _generate_random_hits(seed: int, n: int, *, include_pinned: bool = True, duplicate_clusters: bool = True) -> list[RecallHit]:
    rng = random.Random(seed)  # noqa: S311
    hits: list[RecallHit] = []
    cluster_texts = [" ".join(rng.choices(_VOCAB_POOL, k=rng.randint(8, 18))) for _ in range(max(3, n // 8))]
    for i in range(n):
        if duplicate_clusters and i % 5 == 0:
            text = cluster_texts[i % len(cluster_texts)]
        elif i % 17 == 0:
            text = ""
        else:
            text = " ".join(rng.choices(_VOCAB_POOL, k=rng.randint(10, 28)))
        score = round(rng.uniform(0.1, 1.0), 4)
        protected = include_pinned and i == 1
        is_amendment = include_pinned and i == 2
        hits.append(_make_hit(i, text, score, protected=protected, is_amendment=is_amendment))
    return hits


# ---------------------------------------------------------------------------
# 1. MMR & Cholesky DPP equivalence tests
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("seed", [1, 7, 42, 99])
@pytest.mark.parametrize("lambda_mult", [0.0, 0.5, 0.75, 1.0])
def test_mmr_matches_reference_ordering(seed: int, lambda_mult: float) -> None:
    """验证 NumPy 增量向量化 MMR 与参考实现排序及分数一致。"""
    hits = _generate_random_hits(seed, n=40, include_pinned=True)
    ref = _ref_rerank_mmr(hits, top_k=12, lambda_mult=lambda_mult)
    got = rerank_mmr(hits, top_k=12, lambda_mult=lambda_mult)
    assert [h.chunk.chunk_uid for h in got] == [h.chunk.chunk_uid for h in ref]
    assert [h.rank for h in got] == [h.rank for h in ref]
    for g, r in zip(got, ref, strict=True):
        assert math.isclose(g.score, r.score, abs_tol=1e-9)


def test_mmr_tie_breaking_and_edge_cases() -> None:
    """验证 MMR 平局决胜与空输入边界。"""
    hits = [
        _make_hit(3, "消防 喷淋 阀门", 0.8),
        _make_hit(1, "消防 喷淋 阀门", 0.8),
        _make_hit(2, "消防 喷淋 阀门", 0.8),
        _make_hit(4, "", 0.8),
    ]
    ref = _ref_rerank_mmr(hits, top_k=4, lambda_mult=0.75)
    got = rerank_mmr(hits, top_k=4, lambda_mult=0.75)
    assert [h.chunk.chunk_uid for h in got] == [h.chunk.chunk_uid for h in ref]
    assert rerank_mmr([], top_k=5) == []
    assert rerank_mmr(hits, top_k=0) == []


@pytest.mark.parametrize("seed", [3, 19, 77, 123])
@pytest.mark.parametrize("relevance_weight", [0.25, 0.75, 1.0])
def test_cholesky_dpp_matches_reference_ordering(seed: int, relevance_weight: float) -> None:
    """验证 NumPy BLAS Cholesky DPP 与参考实现排序一致。"""
    hits = _generate_random_hits(seed, n=45, include_pinned=True)
    ref = _ref_rerank_cholesky_dpp([_ref_clone_hit(h) for h in hits], top_k=12, relevance_weight=relevance_weight)
    got = rerank_cholesky_dpp([_ref_clone_hit(h) for h in hits], top_k=12, relevance_weight=relevance_weight)
    assert [h.chunk.chunk_uid for h in got] == [h.chunk.chunk_uid for h in ref]
    assert [h.rank for h in got] == [h.rank for h in ref]


def test_cholesky_dpp_collinear_fallback_matches_reference() -> None:
    """验证 Cholesky DPP 高度共线时的回退排序与参考实现一致。"""
    identical_text = "消防 喷淋 报警 系统 耐火 电缆"
    hits = [_make_hit(i, identical_text, score=round(0.9 - 0.05 * i, 4)) for i in range(8)]
    ref = _ref_rerank_cholesky_dpp([_ref_clone_hit(h) for h in hits], top_k=6, relevance_weight=0.75)
    got = rerank_cholesky_dpp([_ref_clone_hit(h) for h in hits], top_k=6, relevance_weight=0.75)
    assert [h.chunk.chunk_uid for h in got] == [h.chunk.chunk_uid for h in ref]


# ---------------------------------------------------------------------------
# 2. Local cross interaction & two-pointer proximity tests
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("seed", [5, 17, 64])
def test_ordered_bigram_proximity_two_pointer_exact_parity(seed: int) -> None:
    """验证双指针有序二元组近邻比例与参考实现逐值一致。"""
    rng = random.Random(seed)  # noqa: S311
    alphabet = [f"t{i}" for i in range(12)]
    for _ in range(30):
        q_tokens = rng.choices(alphabet, k=rng.randint(1, 8))
        d_tokens = rng.choices(alphabet, k=rng.randint(0, 80))
        for window in (1, 2, 4, 8):
            expected = _ref_ordered_bigram_proximity_ratio(q_tokens, d_tokens, max_window=window)
            actual = _ordered_bigram_proximity_ratio(q_tokens, d_tokens, max_window=window)
            assert math.isclose(actual, expected, abs_tol=1e-12)


def test_local_cross_interaction_and_rerank_parity() -> None:
    """验证预计算查询特征的离线交叉交互打分与参考实现完全一致。"""
    plan = QueryPlan(
        raw_query="GB 50016 第4.2.1条 消防 喷淋 压力",
        expanded_terms=[],
        std_code="GB_50016",
        clause_no="4.2.1",
    )
    hits = [
        _make_hit(
            1,
            "依据 GB 50016 第4.2.1条 规定，消防 喷淋 系统 压力 不应低于标准要求",
            0.55,
            heading="第4.2.1条 消防喷淋",
            doc_title="建筑设计防火规范 GB 50016",
            std_code="GB_50016",
        ),
        _make_hit(
            2,
            "常规 压力 测试 记录 与 喷淋 维护 4.2.1",
            0.62,
            heading="维护手册",
            doc_title="通用运维指南",
        ),
        _make_hit(
            3,
            "第4.2.1条 涉及 报警 联动 与 疏散 通道",
            0.48,
            heading="联动控制",
            doc_title="GB_50016 补充说明",
        ),
    ]
    for hit in hits:
        assert _compute_local_cross_interaction_score(plan, hit) == _ref_compute_local_cross_interaction_score(plan, hit)

    reranked = asyncio.run(rerank_cross_encoder(plan, hits, limit=3))
    expected_scores = {hit.chunk.chunk_uid: _ref_compute_local_cross_interaction_score(plan, hit) for hit in hits}
    for item in reranked:
        assert item.score == expected_scores[item.chunk.chunk_uid]
        assert item.channel_scores["cross_encoder"] == expected_scores[item.chunk.chunk_uid]


# ---------------------------------------------------------------------------
# 3. CompiledSynonymMatcher & analyze_query tests
# ---------------------------------------------------------------------------


def test_compiled_synonym_matcher_preserves_order_and_single_chars() -> None:
    """验证 2-gram 同义词匹配器保持原词典插入顺序与单字词条语义。"""
    synonyms = {
        "": ["ignored"],
        "火": ["火灾", "火警"],
        "喷淋": ["自动喷水", "喷淋", "喷头"],
        "消防栓": ["消火栓", "室内消火栓", "喷头"],
        "A": ["Alpha", "A"],
        "GB": ["国标"],
        "报警器": ["探测器", "火灾报警"],
    }
    queries = [
        "消防栓与喷淋联动火警报警器A类GB标准",
        "火",
        "无匹配词汇测试",
        "",
        "喷淋系统检查",
    ]
    matcher = CompiledSynonymMatcher(synonyms)
    for query in queries:
        ref_terms, ref_weights = _ref_expand_synonyms(query, synonyms)
        got_terms, got_weights = matcher.expand(query)
        assert got_terms == ref_terms
        assert got_weights == ref_weights

        plan_via_dict = analyze_query(query, synonyms=synonyms)
        plan_via_matcher = analyze_query(query, synonym_matcher=matcher)
        assert plan_via_dict.expanded_terms == ref_terms
        assert plan_via_dict.synonym_weights == ref_weights
        assert plan_via_matcher.expanded_terms == ref_terms
        assert plan_via_matcher.synonym_weights == ref_weights


# ---------------------------------------------------------------------------
# 4. QdrantHybridVectorStore unit tests with fake AsyncQdrantClient
# ---------------------------------------------------------------------------


class _FakeGrpcNotFoundError(Exception):
    def code(self) -> grpc.StatusCode:
        return grpc.StatusCode.NOT_FOUND


class _FakeGrpcUnavailableError(Exception):
    def code(self) -> grpc.StatusCode:
        return grpc.StatusCode.UNAVAILABLE


class _FakeAsyncQdrantClient:
    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.collections: dict[str, dict[str, Any]] = {}
        self.points: dict[str, dict[str, models.PointStruct]] = {}
        self.search_error: Exception | None = None
        self.count_error: Exception | None = None
        self.upsert_wait_flags: list[bool] = []
        self.upsert_batch_sizes: list[int] = []
        self.force_last_upsert_status: models.UpdateStatus | None = None
        self.drop_from_query_ids: set[str] = set()

    async def collection_exists(self, collection_name: str) -> bool:
        self.calls.append(("collection_exists", {"collection_name": collection_name}))
        return collection_name in self.collections

    async def create_collection(
        self,
        *,
        collection_name: str,
        vectors_config: Any,
        sparse_vectors_config: Any,
        hnsw_config: Any,
    ) -> bool:
        self.calls.append(
            (
                "create_collection",
                {
                    "collection_name": collection_name,
                    "vectors_config": vectors_config,
                    "sparse_vectors_config": sparse_vectors_config,
                    "hnsw_config": hnsw_config,
                },
            )
        )
        self.collections[collection_name] = {
            "vectors": vectors_config,
            "sparse_vectors": sparse_vectors_config,
            "hnsw_config": hnsw_config,
            "payload_schema": {},
        }
        self.points.setdefault(collection_name, {})
        return True

    async def delete_collection(self, *, collection_name: str) -> bool:
        self.calls.append(("delete_collection", {"collection_name": collection_name}))
        self.collections.pop(collection_name, None)
        self.points.pop(collection_name, None)
        return True

    async def get_collection(self, collection_name: str) -> Any:
        self.calls.append(("get_collection", {"collection_name": collection_name}))
        col = self.collections[collection_name]
        return SimpleNamespace(
            config=SimpleNamespace(
                params=SimpleNamespace(
                    vectors=col["vectors"],
                    sparse_vectors=col["sparse_vectors"],
                ),
                hnsw_config=col["hnsw_config"],
            ),
            payload_schema=col["payload_schema"],
        )

    async def create_payload_index(
        self,
        *,
        collection_name: str,
        field_name: str,
        field_schema: Any,
        wait: bool = True,
    ) -> Any:
        self.calls.append(("create_payload_index", {"collection_name": collection_name, "field_name": field_name, "wait": wait}))
        data_type = field_schema if isinstance(field_schema, models.PayloadSchemaType) else models.PayloadSchemaType.KEYWORD
        self.collections[collection_name]["payload_schema"][field_name] = SimpleNamespace(data_type=data_type)
        return SimpleNamespace(status=models.UpdateStatus.COMPLETED)

    async def upsert(
        self,
        *,
        collection_name: str,
        points: Sequence[models.PointStruct],
        wait: bool = True,
    ) -> Any:
        self.calls.append(("upsert", {"collection_name": collection_name, "count": len(points), "wait": wait}))
        self.upsert_wait_flags.append(wait)
        self.upsert_batch_sizes.append(len(points))
        bucket = self.points.setdefault(collection_name, {})
        for pt in points:
            bucket[str(pt.id)] = pt
        if wait and self.force_last_upsert_status is not None:
            return SimpleNamespace(status=self.force_last_upsert_status)
        status = models.UpdateStatus.COMPLETED if wait else models.UpdateStatus.ACKNOWLEDGED
        return SimpleNamespace(status=status)

    async def count(
        self,
        *,
        collection_name: str,
        count_filter: Any = None,
        exact: bool = True,
    ) -> Any:
        self.calls.append(("count", {"collection_name": collection_name, "exact": exact}))
        if self.count_error is not None:
            raise self.count_error
        if collection_name not in self.collections:
            raise UnexpectedResponse(status_code=404, reason_phrase="Not Found", content=b"not found", headers={})
        return SimpleNamespace(count=len(self.points.get(collection_name, {})))

    async def retrieve(
        self,
        *,
        collection_name: str,
        ids: Sequence[str],
        with_vectors: Any = False,
        with_payload: Any = True,
        consistency: Any = None,
    ) -> list[Any]:
        self.calls.append(
            (
                "retrieve",
                {
                    "collection_name": collection_name,
                    "ids": list(ids),
                    "with_vectors": with_vectors,
                    "with_payload": with_payload,
                    "consistency": consistency,
                },
            )
        )
        bucket = self.points.get(collection_name, {})
        rows: list[Any] = []
        for pid in ids:
            pt = bucket.get(str(pid))
            if pt is None:
                continue
            payload = dict(pt.payload or {}) if with_payload else None
            vector: Any = None
            if with_vectors is True and isinstance(pt.vector, Mapping):
                vector = dict(pt.vector)
            elif isinstance(with_vectors, Sequence) and not isinstance(with_vectors, str) and isinstance(pt.vector, Mapping):
                vector = {name: pt.vector[name] for name in with_vectors if name in pt.vector}
            rows.append(SimpleNamespace(id=pt.id, payload=payload, vector=vector))
        return rows

    async def query_points(
        self,
        *,
        collection_name: str,
        query: Any,
        using: str,
        query_filter: Any,
        limit: int,
        consistency: Any = None,
        search_params: Any = None,
        with_payload: bool = False,
        with_vectors: bool = False,
    ) -> Any:
        self.calls.append(("query_points", {"collection_name": collection_name, "limit": limit}))
        bucket = self.points.get(collection_name, {})
        pts = [SimpleNamespace(id=pid, score=0.9) for pid in bucket if pid not in self.drop_from_query_ids][:limit]
        return SimpleNamespace(points=pts)

    async def query_batch_points(
        self,
        *,
        collection_name: str,
        requests: Sequence[Any],
        consistency: Any = None,
    ) -> list[Any]:
        self.calls.append(("query_batch_points", {"collection_name": collection_name, "count": len(requests)}))
        if self.search_error is not None:
            raise self.search_error
        return [SimpleNamespace(points=[SimpleNamespace(id="pt-1", score=0.8)]) for _ in requests]


def _make_store_and_target(monkeypatch: pytest.MonkeyPatch, fake_client: _FakeAsyncQdrantClient) -> tuple[QdrantHybridVectorStore, VectorCollectionTarget]:
    qdrant_mod._verified_targets.clear()
    settings = BaseConfig(QDRANT_URL="http://qdrant.local:6333")
    store = QdrantHybridVectorStore(settings=settings)
    monkeypatch.setattr(store, "_get_client", lambda: fake_client)
    target = VectorCollectionTarget(
        tenant_id="t1",
        kb_id="kb1",
        generation=1,
        dimensions=4,
        model="bge-m3",
        allow_lexical_fallback=False,
    )
    return store, target


def _make_vector_points(target: VectorCollectionTarget, count: int, *, build_uid: str = "bld-1", doc_uid: str = "doc-1") -> list[HybridVectorPoint]:
    return [
        HybridVectorPoint(
            point_id=f"pt-{i:04d}",
            dense_vector=[1.0, 0.2, 0.1, 0.05],
            sparse_vector={10 + i: 1.5},
            tenant_id=target.tenant_id,
            kb_id=target.kb_id,
            generation=target.generation,
            doc_uid=doc_uid,
            doc_version=1,
            build_uid=build_uid,
            chunk_index=i,
            tags=["scope:fire"],
        )
        for i in range(count)
    ]


def test_qdrant_search_hybrid_skips_collection_exists_and_maps_not_found(monkeypatch: pytest.MonkeyPatch) -> None:
    """验证 search_hybrid 不再调用 collection_exists 并正确映射 404/NOT_FOUND。"""
    fake = _FakeAsyncQdrantClient()
    store, target = _make_store_and_target(monkeypatch, fake)

    async def _run() -> None:
        res = await store.search_hybrid(target, dense_vector=[1.0, 0.0, 0.0, 0.0], sparse_vector={1: 1.0}, limit=5)
        assert res.dense_hits == [("pt-1", 0.9)]
        assert res.sparse_hits == [("pt-1", 0.8)]
        assert all(name != "collection_exists" for name, _ in fake.calls)

        fake.search_error = UnexpectedResponse(status_code=404, reason_phrase="Not Found", content=b"missing", headers={})
        assert await store.search_hybrid(target, dense_vector=[1.0, 0.0, 0.0, 0.0], sparse_vector=None, limit=5) == HybridSearchBatchResult()

        fake.search_error = _FakeGrpcNotFoundError("not found")
        assert await store.search_hybrid(target, dense_vector=[1.0, 0.0, 0.0, 0.0], sparse_vector=None, limit=5) == HybridSearchBatchResult()

        fake.search_error = ValueError("Collection ragpro_x not found")
        assert await store.search_hybrid(target, dense_vector=[1.0, 0.0, 0.0, 0.0], sparse_vector=None, limit=5) == HybridSearchBatchResult()

        fake.search_error = UnexpectedResponse(status_code=500, reason_phrase="Server Error", content=b"boom", headers={})
        with pytest.raises(UnexpectedResponse):
            await store.search_hybrid(target, dense_vector=[1.0, 0.0, 0.0, 0.0], sparse_vector=None, limit=5)

        fake.search_error = _FakeGrpcUnavailableError("unavailable")
        with pytest.raises(_FakeGrpcUnavailableError):
            await store.search_hybrid(target, dense_vector=[1.0, 0.0, 0.0, 0.0], sparse_vector=None, limit=5)

    asyncio.run(_run())


def test_qdrant_ensure_target_hnsw_and_process_cache_invalidation(monkeypatch: pytest.MonkeyPatch) -> None:
    """验证 ensure_target HNSW 常驻内存配置、进程级缓存及 recreate_target 缓存失效。"""
    fake = _FakeAsyncQdrantClient()
    store, target = _make_store_and_target(monkeypatch, fake)

    async def _run() -> None:
        await store.ensure_target(target)
        create_calls = [payload for name, payload in fake.calls if name == "create_collection"]
        assert len(create_calls) == 1
        hnsw = create_calls[0]["hnsw_config"]
        assert hnsw.m == 16
        assert hnsw.ef_construct == 128
        assert hnsw.on_disk is False
        assert create_calls[0]["vectors_config"][DENSE_VECTOR_NAME].on_disk is True

        before_count = len(fake.calls)
        await store.ensure_target(target)
        assert len(fake.calls) == before_count

        await store.recreate_target(target)
        get_calls = [name for name, _ in fake.calls[before_count:] if name == "get_collection"]
        assert len(get_calls) == 1

    asyncio.run(_run())


def test_qdrant_upsert_512_batching_and_wait_flags(monkeypatch: pytest.MonkeyPatch) -> None:
    """验证 upsert_points 按 512 分批，中间批 wait=False、末批 wait=True 且校对 COMPLETED。"""
    fake = _FakeAsyncQdrantClient()
    store, target = _make_store_and_target(monkeypatch, fake)

    async def _run() -> None:
        await store.ensure_target(target)

        points = _make_vector_points(target, 1100)
        await store.upsert_points(target, points)
        assert fake.upsert_batch_sizes == [512, 512, 76]
        assert fake.upsert_wait_flags == [False, False, True]

        fake.force_last_upsert_status = models.UpdateStatus.ACKNOWLEDGED
        with pytest.raises(RuntimeError, match="持久化写入未完成"):
            await store.upsert_points(target, points[:10])

    asyncio.run(_run())


def test_qdrant_verify_build_success_and_negatives(monkeypatch: pytest.MonkeyPatch) -> None:
    """验证 verify_build 跳过 collection_exists、按批核验并在各失败反例下返回 False。"""
    fake = _FakeAsyncQdrantClient()
    store, target = _make_store_and_target(monkeypatch, fake)

    async def _run() -> None:
        await store.ensure_target(target)

        points = _make_vector_points(target, 5)
        await store.upsert_points(target, points)
        expected_chunks = {pt.point_id: pt.chunk_index for pt in points}
        non_empty_sparse = [pt.point_id for pt in points[:3]]

        fake.calls.clear()
        ok = await store.verify_build(
            target,
            build_uid="bld-1",
            doc_uid="doc-1",
            doc_version=1,
            expected_chunks=expected_chunks,
            non_empty_sparse_ids=non_empty_sparse,
        )
        assert ok is True
        assert all(name != "collection_exists" for name, _ in fake.calls)
        retrieve_calls = [payload for name, payload in fake.calls if name == "retrieve"]
        assert any(call["with_vectors"] is False and call["with_payload"] is True for call in retrieve_calls)
        assert sum(1 for call in retrieve_calls if call["with_vectors"] is True and len(call["ids"]) == 1) == 1
        assert any(call["with_vectors"] == [SPARSE_VECTOR_NAME] for call in retrieve_calls)

        fake.count_error = _FakeGrpcNotFoundError("not found")
        assert (
            await store.verify_build(
                target,
                build_uid="bld-1",
                doc_uid="doc-1",
                doc_version=1,
                expected_chunks=expected_chunks,
                non_empty_sparse_ids=non_empty_sparse,
            )
            is False
        )
        fake.count_error = None

        removed = fake.points[target.collection].pop("pt-0004")
        assert (
            await store.verify_build(
                target,
                build_uid="bld-1",
                doc_uid="doc-1",
                doc_version=1,
                expected_chunks=expected_chunks,
                non_empty_sparse_ids=non_empty_sparse,
            )
            is False
        )
        fake.points[target.collection]["pt-0004"] = removed

        orig_payload = dict(fake.points[target.collection]["pt-0001"].payload or {})
        fake.points[target.collection]["pt-0001"].payload["build_uid"] = "bld-other"
        assert (
            await store.verify_build(
                target,
                build_uid="bld-1",
                doc_uid="doc-1",
                doc_version=1,
                expected_chunks=expected_chunks,
                non_empty_sparse_ids=non_empty_sparse,
            )
            is False
        )
        fake.points[target.collection]["pt-0001"].payload = orig_payload

        orig_sparse = fake.points[target.collection]["pt-0002"].vector[SPARSE_VECTOR_NAME]
        fake.points[target.collection]["pt-0002"].vector[SPARSE_VECTOR_NAME] = models.SparseVector(indices=[], values=[])
        assert (
            await store.verify_build(
                target,
                build_uid="bld-1",
                doc_uid="doc-1",
                doc_version=1,
                expected_chunks=expected_chunks,
                non_empty_sparse_ids=non_empty_sparse,
            )
            is False
        )
        fake.points[target.collection]["pt-0002"].vector[SPARSE_VECTOR_NAME] = orig_sparse

        fake.drop_from_query_ids.add("pt-0003")
        assert (
            await store.verify_build(
                target,
                build_uid="bld-1",
                doc_uid="doc-1",
                doc_version=1,
                expected_chunks=expected_chunks,
                non_empty_sparse_ids=non_empty_sparse,
            )
            is False
        )

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# 5. Micro-benchmarks (print before/after ratios)
# ---------------------------------------------------------------------------


def test_pr25_retrieval_algo_microbenchmarks() -> None:
    """运行 MMR/DPP/双指针近邻/5k 同义词微基准并打印加速比。"""
    # Benchmark 1: MMR (N=200, K=20)
    mmr_hits = _generate_random_hits(seed=2026, n=200, include_pinned=True)
    t0 = time.perf_counter()
    for _ in range(3):
        ref_mmr = _ref_rerank_mmr(mmr_hits, top_k=20, lambda_mult=0.75)
    mmr_old_s = time.perf_counter() - t0

    t0 = time.perf_counter()
    for _ in range(3):
        new_mmr = rerank_mmr(mmr_hits, top_k=20, lambda_mult=0.75)
    mmr_new_s = time.perf_counter() - t0
    mmr_ratio = mmr_old_s / max(mmr_new_s, 1e-9)
    assert [h.chunk.chunk_uid for h in new_mmr] == [h.chunk.chunk_uid for h in ref_mmr]

    # Benchmark 2: Cholesky DPP (N=200, K=20)
    dpp_hits = _generate_random_hits(seed=2027, n=200, include_pinned=True)
    t0 = time.perf_counter()
    for _ in range(3):
        ref_dpp = _ref_rerank_cholesky_dpp([_ref_clone_hit(h) for h in dpp_hits], top_k=20, relevance_weight=0.75)
    dpp_old_s = time.perf_counter() - t0

    t0 = time.perf_counter()
    for _ in range(3):
        new_dpp = rerank_cholesky_dpp([_ref_clone_hit(h) for h in dpp_hits], top_k=20, relevance_weight=0.75)
    dpp_new_s = time.perf_counter() - t0
    dpp_ratio = dpp_old_s / max(dpp_new_s, 1e-9)
    assert [h.chunk.chunk_uid for h in new_dpp] == [h.chunk.chunk_uid for h in ref_dpp]

    # Benchmark 3: Ordered bigram proximity on repeated tokens
    q_tokens = ["a", "b", "c", "d", "e", "f"]
    doc_tokens = ["a", "x", "x", "x", "x", "x", "b", "x", "c", "x", "d", "x", "e", "x", "f"] * 400
    t0 = time.perf_counter()
    for _ in range(5):
        ref_prox = _ref_ordered_bigram_proximity_ratio(q_tokens, doc_tokens, max_window=4)
    prox_old_s = time.perf_counter() - t0

    t0 = time.perf_counter()
    for _ in range(5):
        new_prox = _ordered_bigram_proximity_ratio(q_tokens, doc_tokens, max_window=4)
    prox_new_s = time.perf_counter() - t0
    prox_ratio = prox_old_s / max(prox_new_s, 1e-9)
    assert math.isclose(new_prox, ref_prox, abs_tol=1e-12)

    # Benchmark 4: CompiledSynonymMatcher with 5,000 terms
    synonyms_5k = {f"术语{i:04d}词": [f"别名{i:04d}甲", f"别名{i:04d}乙"] for i in range(5000)}
    query_str = "查询术语0123词与术语4567词在标准中的适用范围"
    matcher = CompiledSynonymMatcher(synonyms_5k)

    t0 = time.perf_counter()
    for _ in range(200):
        ref_syn = _ref_expand_synonyms(query_str, synonyms_5k)
    syn_old_s = time.perf_counter() - t0

    t0 = time.perf_counter()
    for _ in range(200):
        new_syn = matcher.expand(query_str)
    syn_new_s = time.perf_counter() - t0
    syn_ratio = syn_old_s / max(syn_new_s, 1e-9)
    assert new_syn == ref_syn

    print(  # noqa: T201
        f"\n[PR25 retrieval-algo bench] "
        f"MMR(N=200,K=20)={mmr_old_s * 1000:.2f}ms->{mmr_new_s * 1000:.2f}ms ({mmr_ratio:.2f}x) | "
        f"DPP(N=200,K=20)={dpp_old_s * 1000:.2f}ms->{dpp_new_s * 1000:.2f}ms ({dpp_ratio:.2f}x) | "
        f"Proximity={prox_old_s * 1000:.2f}ms->{prox_new_s * 1000:.2f}ms ({prox_ratio:.2f}x) | "
        f"Synonym(5k)={syn_old_s * 1000:.2f}ms->{syn_new_s * 1000:.2f}ms ({syn_ratio:.2f}x)"
    )
    assert mmr_ratio > 1.0
    assert dpp_ratio > 1.0
    assert prox_ratio > 1.0
    assert syn_ratio > 1.0


# ---------------------------------------------------------------------------
# Evidence domain (visibility, tables, search, reader, evaluation) & MCP tests
# ---------------------------------------------------------------------------


def _build_minimal_parquet_blob(rows: list[dict[str, Any]]) -> bytes:
    """构造最小真实 Apache Parquet 字节流用于测试结构化表格 LRU 缓存与查询。"""
    import io

    import pyarrow as pa
    import pyarrow.parquet as pq

    table = pa.Table.from_pylist(rows)
    buf = io.BytesIO()
    pq.write_table(table, buf)
    return buf.getvalue()


class _CountingFakeStorage:
    """内存对象存储计数替身，用于断言缓存命中、跳过 exists() 与零 DocPack 读取。"""

    def __init__(self) -> None:
        self.bucket_raw = "raw"
        self.bucket_docpack = "docpack"
        self.bucket_parquet = "parquet"
        self._objects: dict[tuple[str, str], bytes] = {}
        self.get_calls: list[tuple[str, str]] = []
        self.exists_calls: list[tuple[str, str]] = []
        self.range_calls: list[tuple[str, str, int, int]] = []

    def put_sync(self, bucket: str, key: str, data: bytes) -> None:
        self._objects[(bucket, key)] = data

    async def exists(self, bucket: str, key: str) -> bool:
        self.exists_calls.append((bucket, key))
        return (bucket, key) in self._objects

    async def get_object(self, bucket: str, key: str) -> bytes:
        self.get_calls.append((bucket, key))
        if (bucket, key) not in self._objects:
            raise FileNotFoundError(key)
        return self._objects[(bucket, key)]

    async def head_object(self, bucket: str, key: str) -> dict[str, Any]:
        if (bucket, key) not in self._objects:
            raise FileNotFoundError(key)
        return {"size_bytes": len(self._objects[(bucket, key)])}

    async def get_object_range(self, bucket: str, key: str, offset: int, length: int) -> bytes:
        self.range_calls.append((bucket, key, offset, length))
        if (bucket, key) not in self._objects:
            raise FileNotFoundError(key)
        data = self._objects[(bucket, key)]
        return data[offset : offset + length]

    async def put_object(self, bucket: str, key: str, data: bytes, content_type: str = "") -> None:
        del content_type
        self._objects[(bucket, key)] = data

    async def close(self) -> None:
        return None


class _CountingFakeModelGateway:
    """记录 embeddings 调用次数的模型网关替身。"""

    def __init__(self, dim: int = 8) -> None:
        self.base_url = "http://fake-gateway.local"
        self.read_timeout_seconds = 2.0
        self.rerank_timeout_seconds = 2.0
        self.dim = dim
        self.embedding_calls: list[list[str]] = []

    async def embeddings(
        self,
        *,
        payload: dict[str, Any],
        priority: Any = None,
        timeout_seconds: float | None = None,
    ) -> dict[str, Any]:
        del priority, timeout_seconds
        inputs = list(payload.get("input") or [])
        self.embedding_calls.append([str(x) for x in inputs])
        vec = [0.25] * self.dim
        return {"data": [{"index": i, "embedding": list(vec)} for i in range(len(inputs))]}

    async def close(self) -> None:
        return None


def test_list_structured_tables_beyond_16383_docs_and_visibility_negatives(
    tmp_path: Any,
) -> None:
    """验证 list_structured_tables 在 >16,383 篇文档下通过单次 JOIN+LIMIT 正常返回，且绝不泄露已删/旧构建/跨租户表格。"""
    asyncio.run(_run_test_list_structured_tables_beyond_16383(tmp_path))


async def _run_test_list_structured_tables_beyond_16383(tmp_path: Any) -> None:
    from sqlalchemy import insert
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

    from app.core.custom_exception import CustomException
    from app.core.enums import DocumentLifecycleStatus
    from app.models.base import Base
    from app.models.document import KbActivePointer, KbDocument
    from app.models.taxonomy import KbTableMeta
    from app.services.evidence.tables import list_structured_tables
    from app.services.evidence.visibility import query_visible_documents_batch

    db_path = tmp_path / "pr25_tables_16k.db"
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    session_factory = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)
    try:
        async with session_factory() as session:
            # 批量插入 16,500 篇生效文档（超过 asyncpg 32767 / 2 = 16,383 双 IN 列表上限）
            doc_rows = [
                {
                    "tenant_id": "t1",
                    "kb_id": "kb1",
                    "doc_uid": f"d_{i:05d}",
                    "client_doc_id": f"c_{i:05d}",
                    "title": f"Doc {i}",
                    "mime_type": "text/markdown",
                    "doc_sha256": "a" * 64,
                    "raw_object_key": "raw/doc.md",
                    "latest_version": 1,
                    "active_version": 1,
                    "active_build_uid": f"b_{i:05d}",
                    "lifecycle_status": DocumentLifecycleStatus.ACTIVE.value,
                    "ingest_status": "COMPLETED",
                }
                for i in range(16500)
            ]
            # 额外插入：1 篇已删除文档、1 篇跨租户文档
            doc_rows.append(
                {
                    "tenant_id": "t1",
                    "kb_id": "kb1",
                    "doc_uid": "d_deleted",
                    "client_doc_id": "c_deleted",
                    "title": "Deleted Doc",
                    "mime_type": "text/markdown",
                    "doc_sha256": "a" * 64,
                    "raw_object_key": "raw/doc.md",
                    "latest_version": 1,
                    "active_version": 1,
                    "active_build_uid": "b_deleted",
                    "lifecycle_status": DocumentLifecycleStatus.DELETED.value,
                    "ingest_status": "COMPLETED",
                }
            )
            doc_rows.append(
                {
                    "tenant_id": "t2",
                    "kb_id": "kb1",
                    "doc_uid": "d_other_tenant",
                    "client_doc_id": "c_other_tenant",
                    "title": "Other Tenant Doc",
                    "mime_type": "text/markdown",
                    "doc_sha256": "a" * 64,
                    "raw_object_key": "raw/doc.md",
                    "latest_version": 1,
                    "active_version": 1,
                    "active_build_uid": "b_other_tenant",
                    "lifecycle_status": DocumentLifecycleStatus.ACTIVE.value,
                    "ingest_status": "COMPLETED",
                }
            )
            for start in range(0, len(doc_rows), 2000):
                await session.execute(insert(KbDocument), doc_rows[start : start + 2000])

            # 仅插入 3 张生效表 + 1 张旧构建表 + 1 张已删文档表 + 1 张跨租户表
            session.add_all(
                [
                    KbActivePointer(tenant_id="t1", kb_id="kb1", doc_uid="d_00001", generation=1, active_doc_version=1, active_build_uid="b_00001"),
                    KbTableMeta(
                        table_uid="tbl_ok_1",
                        tenant_id="t1",
                        kb_id="kb1",
                        doc_uid="d_00001",
                        doc_version=1,
                        build_uid="b_00001",
                        table_title="Active Table 1",
                        schema_json={"column_names": ["k", "v"]},
                        row_count=5,
                        parquet_object_key="p/1.parquet",
                    ),
                    KbTableMeta(
                        table_uid="tbl_stale",
                        tenant_id="t1",
                        kb_id="kb1",
                        doc_uid="d_00001",
                        doc_version=1,
                        build_uid="b_00001_old",
                        table_title="Stale Build Table",
                        schema_json={"column_names": ["k", "v"]},
                        row_count=5,
                        parquet_object_key="p/stale.parquet",
                    ),
                    KbTableMeta(
                        table_uid="tbl_ok_2",
                        tenant_id="t1",
                        kb_id="kb1",
                        doc_uid="d_16499",
                        doc_version=1,
                        build_uid="b_16499",
                        table_title="Active Table Last",
                        schema_json={"column_names": ["a"]},
                        row_count=2,
                        parquet_object_key="p/2.parquet",
                    ),
                    KbTableMeta(
                        table_uid="tbl_deleted",
                        tenant_id="t1",
                        kb_id="kb1",
                        doc_uid="d_deleted",
                        doc_version=1,
                        build_uid="b_deleted",
                        table_title="Deleted Doc Table",
                        schema_json={"column_names": ["a"]},
                        row_count=1,
                        parquet_object_key="p/del.parquet",
                    ),
                    KbTableMeta(
                        table_uid="tbl_other_tenant",
                        tenant_id="t2",
                        kb_id="kb1",
                        doc_uid="d_other_tenant",
                        doc_version=1,
                        build_uid="b_other_tenant",
                        table_title="Other Tenant Table",
                        schema_json={"column_names": ["a"]},
                        row_count=1,
                        parquet_object_key="p/t2.parquet",
                    ),
                ]
            )
            await session.commit()

        async with session_factory() as session:
            tables = await list_structured_tables(
                session,
                tenant_id="t1",
                kb_id="kb1",
                authorized_kb_ids=frozenset({"kb1"}),
                limit=50,
            )
            assert [t["table_uid"] for t in tables] == ["tbl_ok_1", "tbl_ok_2"]
            assert all(t["active_build_uid"] == t["build_uid"] for t in tables)

            # 越权 KB 拒绝 403
            with pytest.raises(CustomException) as exc_info:
                await list_structured_tables(
                    session,
                    tenant_id="t1",
                    kb_id="kb1",
                    authorized_kb_ids=frozenset({"kb_other"}),
                )
            assert exc_info.value.status_code == 403

            # 单次 JOIN visibility 批查询同样屏蔽已删/跨租户文档
            vis = await query_visible_documents_batch(
                session,
                tenant_id="t1",
                kb_id="kb1",
                doc_uids=["d_00001", "d_deleted", "d_other_tenant"],
                authorized_kb_ids=frozenset({"kb1"}),
            )
            assert list(vis.keys()) == ["d_00001"]
    finally:
        await engine.dispose()


def test_query_structured_table_lru_cache_and_revocation_negatives(
    tmp_path: Any,
) -> None:
    """验证 query_structured_table 的 128MB LRU 缓存命中，以及撤权/删除/换版后绝不返回陈旧缓存。"""
    asyncio.run(_run_test_query_structured_table_lru_cache(tmp_path))


async def _run_test_query_structured_table_lru_cache(tmp_path: Any) -> None:
    from sqlalchemy import update
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

    from app.core.custom_exception import CustomException
    from app.core.enums import DocumentLifecycleStatus
    from app.models.base import Base
    from app.models.document import KbActivePointer, KbDocument
    from app.models.taxonomy import KbTableMeta
    from app.services.evidence.tables import clear_arrow_table_cache, query_structured_table

    clear_arrow_table_cache()
    db_path = tmp_path / "pr25_table_cache.db"
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    storage = _CountingFakeStorage()
    parquet_blob = _build_minimal_parquet_blob([{"item": "bolt", "qty": 10}, {"item": "nut", "qty": 25}])
    storage.put_sync(storage.bucket_parquet, "t1/kb1/tbl1.parquet", parquet_blob)

    session_factory = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)
    try:
        async with session_factory() as session:
            session.add_all(
                [
                    KbDocument(
                        tenant_id="t1",
                        kb_id="kb1",
                        doc_uid="doc_tbl",
                        client_doc_id="c_tbl",
                        title="Spec Table Doc",
                        mime_type="text/markdown",
                        doc_sha256="a" * 64,
                        raw_object_key="raw/tbl.md",
                        latest_version=1,
                        active_version=1,
                        active_build_uid="build_v1",
                        lifecycle_status=DocumentLifecycleStatus.ACTIVE.value,
                        ingest_status="COMPLETED",
                    ),
                    KbActivePointer(
                        tenant_id="t1",
                        kb_id="kb1",
                        doc_uid="doc_tbl",
                        generation=1,
                        active_doc_version=1,
                        active_build_uid="build_v1",
                    ),
                    KbTableMeta(
                        table_uid="tbl_cached",
                        tenant_id="t1",
                        kb_id="kb1",
                        doc_uid="doc_tbl",
                        doc_version=1,
                        build_uid="build_v1",
                        table_title="Fasteners",
                        schema_json={"column_names": ["item", "qty"]},
                        row_count=2,
                        parquet_object_key="t1/kb1/tbl1.parquet",
                    ),
                ]
            )
            await session.commit()

        async with session_factory() as session:
            res1 = await query_structured_table(
                session,
                tenant_id="t1",
                kb_id="kb1",
                table_uid="tbl_cached",
                query_spec={"limit": 10},
                storage_client=storage,  # type: ignore[arg-type]
                authorized_kb_ids=frozenset({"kb1"}),
            )
            assert len(res1["rows"]) == 2
            assert len(storage.get_calls) == 1

            # 第二次命中缓存，不再访问对象存储
            res2 = await query_structured_table(
                session,
                tenant_id="t1",
                kb_id="kb1",
                table_uid="tbl_cached",
                query_spec={"limit": 10},
                storage_client=storage,  # type: ignore[arg-type]
                authorized_kb_ids=frozenset({"kb1"}),
            )
            assert res2["rows"] == res1["rows"]
            assert len(storage.get_calls) == 1

            # 撤权反例：即使表已在缓存中，未授权 KB 必须立即 403
            with pytest.raises(CustomException) as exc_unauth:
                await query_structured_table(
                    session,
                    tenant_id="t1",
                    kb_id="kb1",
                    table_uid="tbl_cached",
                    query_spec={"limit": 10},
                    storage_client=storage,  # type: ignore[arg-type]
                    authorized_kb_ids=frozenset({"kb_other"}),
                )
            assert exc_unauth.value.status_code == 403

        # 换版反例：active_build_uid 切换至 build_v2 后，旧表 tbl_cached (build_v1) 必须 404
        async with session_factory() as session:
            await session.execute(
                update(KbActivePointer).where(KbActivePointer.doc_uid == "doc_tbl").values(active_build_uid="build_v2", active_doc_version=2),
            )
            await session.commit()

        async with session_factory() as session:
            with pytest.raises(CustomException) as exc_stale:
                await query_structured_table(
                    session,
                    tenant_id="t1",
                    kb_id="kb1",
                    table_uid="tbl_cached",
                    query_spec={"limit": 10},
                    storage_client=storage,  # type: ignore[arg-type]
                    authorized_kb_ids=frozenset({"kb1"}),
                )
            assert exc_stale.value.status_code == 404
    finally:
        clear_arrow_table_cache()
        await engine.dispose()


def test_evidence_reader_search_and_evaluation_perf_paths(
    tmp_path: Any,
) -> None:
    """验证 evidence/search 两步水合与 B-Tree 锚点、reader SQL 分页/块分页/Range 读、以及 evaluation 去重嵌入。"""
    asyncio.run(_run_test_evidence_reader_search_and_eval(tmp_path))


async def _run_test_evidence_reader_search_and_eval(tmp_path: Any) -> None:
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

    from app.core.enums import DocumentLifecycleStatus
    from app.models.base import Base
    from app.models.document import KbActivePointer, KbChunkEvidence, KbDocBuild, KbDocTree, KbDocument
    from app.pipelines.contracts import QueryPlan
    from app.services.evidence.evaluation import EvalOperatorConfig, EvalQueryCase, run_retrieval_evaluation
    from app.services.evidence.reader import (
        get_document_page_preview,
        get_document_raw_file_range,
        list_document_chunks,
        list_documents,
        stream_document_raw_file,
    )
    from app.services.evidence.search import _hydrate_evidences_from_pg, _recall_anchors_from_pg
    from tests.fakes.vector_store_fake import InMemoryHybridVectorStore

    db_path = tmp_path / "pr25_reader_eval.db"
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    storage = _CountingFakeStorage()
    raw_content = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"
    storage.put_sync(storage.bucket_raw, "raw/doc1.bin", raw_content)
    # 预置合法 PNG 缓存，验证 preview 跳过 storage.exists()
    png_bytes = b"\x89PNG\r\n\x1a\n" + b"\x00" * 32
    storage.put_sync(storage.bucket_docpack, "previews/doc1/build1/v1/page_1.png", png_bytes)

    session_factory = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)
    try:
        async with session_factory() as session:
            session.add_all(
                [
                    KbDocument(
                        tenant_id="t1",
                        kb_id="kb1",
                        doc_uid="doc1",
                        client_doc_id="c1",
                        title="GB/T 50065-2011 接地规范",
                        mime_type="application/pdf",
                        doc_sha256="a" * 64,
                        latest_version=1,
                        active_version=1,
                        active_build_uid="build1",
                        raw_object_key="raw/doc1.bin",
                        lifecycle_status=DocumentLifecycleStatus.ACTIVE.value,
                        ingest_status="COMPLETED",
                    ),
                    KbActivePointer(tenant_id="t1", kb_id="kb1", doc_uid="doc1", generation=1, active_doc_version=1, active_build_uid="build1"),
                    KbDocBuild(
                        tenant_id="t1",
                        kb_id="kb1",
                        doc_uid="doc1",
                        doc_version=1,
                        generation=1,
                        build_uid="build1",
                        run_uid="run1",
                        run_epoch=1,
                        build_status="ACTIVE",
                        raw_object_key="raw/doc1.bin",
                        chunk_count=3,
                    ),
                    KbDocTree(
                        tenant_id="t1",
                        kb_id="kb1",
                        doc_uid="doc1",
                        doc_version=1,
                        build_uid="build1",
                        total_tokens=120,
                        tree_json={"page_probes": [{"p": 1}, {"p": 2}, {"p": 3}]},
                        warnings_json=[{"code": "W1"}, {"code": "W2"}],
                    ),
                    KbChunkEvidence(
                        tenant_id="t1",
                        kb_id="kb1",
                        doc_uid="doc1",
                        doc_version=1,
                        generation=1,
                        build_uid="build1",
                        point_id="pt-1",
                        chunk_uid="chk-1",
                        chunk_index=0,
                        node_id="n1",
                        parent_node_id=None,
                        doc_title="GB/T 50065-2011 接地规范",
                        heading_path="第4.2.1条",
                        chunk_text="保护接地电阻限值 5 欧姆",
                        raw_text="保护接地电阻限值 5 欧姆",
                        page_start=1,
                        std_code="GB/T 50065-2011",
                        clause_no="4.2.1",
                        token_count=20,
                    ),
                    KbChunkEvidence(
                        tenant_id="t1",
                        kb_id="kb1",
                        doc_uid="doc1",
                        doc_version=1,
                        generation=1,
                        build_uid="build1",
                        point_id="pt-2",
                        chunk_uid="chk-2",
                        chunk_index=1,
                        node_id="n2",
                        parent_node_id="n1",
                        doc_title="GB/T 50065-2011 接地规范",
                        heading_path="第4.2.2条",
                        chunk_text="跨步电位差限值",
                        raw_text="跨步电位差限值",
                        page_start=2,
                        std_code="GB/T 50065-2011",
                        clause_no="4.2.2",
                        token_count=15,
                    ),
                ]
            )
            await session.commit()

        async with session_factory() as session:
            # 1. list_documents SQL 分页 + 标量 JSONB 长度投影
            listed = await list_documents(session, tenant_id="t1", kb_id="kb1", authorized_kb_ids={"kb1"}, page=1, size=10)
            assert listed["total"] == 1
            rec = listed["records"][0]
            assert rec["page_count"] == 3
            assert rec["warnings_count"] == 2
            assert rec["total_tokens"] == 120

            # 2. list_document_chunks 从 PG 分页读取，不访问对象存储
            chunks_page = await list_document_chunks(
                session,
                tenant_id="t1",
                kb_id="kb1",
                doc_uid="doc1",
                page=1,
                size=1,
                authorized_kb_ids=frozenset({"kb1"}),
                storage_client=storage,  # type: ignore[arg-type]
            )
            assert chunks_page["total"] == 2
            assert len(chunks_page["records"]) == 1
            assert chunks_page["records"][0]["chunk_uid"] == "chk-1"
            assert len(storage.get_calls) == 0

            # 3. Range 读与流式读
            ranged = await get_document_raw_file_range(
                session,
                tenant_id="t1",
                kb_id="kb1",
                doc_uid="doc1",
                start_byte=10,
                end_byte=15,
                authorized_kb_ids=frozenset({"kb1"}),
                storage_client=storage,  # type: ignore[arg-type]
            )
            assert ranged["content"] == b"ABCDEF"
            assert ranged["total_size"] == len(raw_content)

            streamed = b"".join([chunk async for chunk in stream_document_raw_file(storage, raw_object_key="raw/doc1.bin", start_byte=0, end_byte=9)])  # type: ignore[arg-type]
            assert streamed == b"0123456789"

            # 4. Preview 跳过 storage.exists() 直接命中缓存
            prev = await get_document_page_preview(
                session,
                tenant_id="t1",
                kb_id="kb1",
                doc_uid="doc1",
                page_no=1,
                authorized_kb_ids=frozenset({"kb1"}),
                storage_client=storage,  # type: ignore[arg-type]
            )
            assert prev["content"] == png_bytes
            assert len(storage.exists_calls) == 0

            # 5. 两步水合：先 point_id 再 chunk_uid
            hydrated = await _hydrate_evidences_from_pg(session, tenant_id="t1", kb_id="kb1", point_ids=["pt-1", "chk-2"])
            assert "pt-1" in hydrated
            assert hydrated["pt-1"].chunk_uid == "chk-1"
            assert "chk-2" in hydrated
            assert hydrated["chk-2"].chunk_uid == "chk-2"

            # 6. B-Tree 精确锚点召回
            anchors = await _recall_anchors_from_pg(
                session,
                tenant_id="t1",
                kb_id="kb1",
                generation=1,
                query_plan=QueryPlan(raw_query="第4.2.1条", expanded_terms=[], clause_no="4.2.1", intent="ExactAnchor"),
                limit=5,
                tag_filters=(),
                exclude_build_uids=(),
            )
            assert anchors
            assert anchors[0].chunk.chunk_uid == "chk-1"

            # 7. run_retrieval_evaluation 对唯一查询去重嵌入并在多组配置间复用
            gw = _CountingFakeModelGateway(dim=8)
            vs = InMemoryHybridVectorStore()
            eval_report = await run_retrieval_evaluation(
                session,
                tenant_id="t1",
                kb_id="kb1",
                doc_uid_to_key={"doc1": "doc1"},
                configs=[
                    EvalOperatorConfig(config_id="c1", profile="default", description="cfg1", top_k=5),
                    EvalOperatorConfig(config_id="c2", profile="default", description="cfg2", top_k=5),
                ],
                queries=[
                    EvalQueryCase(query_id="q1", query="第4.2.1条 保护接地电阻", language="zh", relevant_doc_grades={"doc1": 2}),
                    EvalQueryCase(query_id="q2", query="第4.2.1条 保护接地电阻", language="zh", relevant_doc_grades={"doc1": 2}),
                ],
                authorized_kb_ids=frozenset({"kb1"}),
                vector_store=vs,
                model_gateway=gw,  # type: ignore[arg-type]
            )
            assert len(eval_report["configs"]) == 2
            # 2 个相同查询 x 2 组配置 -> 仅 1 次嵌入调用
            assert len(gw.embedding_calls) == 1
    finally:
        await engine.dispose()


def test_mcp_six_tool_cap_stateless_fast_path_parity_and_bench() -> None:
    """验证 MCP 6 工具硬上限、冻结元组复用、无状态快路径与 StreamableHTTPServerTransport 严格等价及性能比。"""
    asyncio.run(_run_test_mcp_fast_path_parity_and_bench())


async def _run_test_mcp_fast_path_parity_and_bench() -> None:
    import json

    from app.integrations.mcp_server import (
        build_mcp_call_tool_result,
        build_mcp_protocol_error,
        create_loom_mcp_server,
        handle_mcp_streamable_http_request,
    )
    from app.schemas.mcp import get_frozen_mcp_tool_descriptors, get_mcp_tool_descriptors

    descriptors = get_mcp_tool_descriptors()
    frozen = get_frozen_mcp_tool_descriptors()
    assert len(descriptors) == 6
    assert len(frozen) == 6
    tool_names = [item["name"] for item in descriptors]
    assert "kb_list_docs" not in tool_names
    assert frozen is get_frozen_mcp_tool_descriptors()

    async def _fake_executor(name: str, arguments: dict[str, Any]) -> Any:
        if name == "fail_proto":
            raise build_mcp_protocol_error(-32601, "unknown tool")
        return build_mcp_call_tool_result(
            text=f"called:{name}",
            structured_content={"tool": name, "args": arguments},
            is_error=False,
        )

    server = create_loom_mcp_server(descriptors, _fake_executor)
    scope = {
        "type": "http",
        "method": "POST",
        "path": "/mcp",
        "headers": [(b"accept", b"application/json"), (b"content-type", b"application/json")],
    }
    cases = [
        {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-03-26"}},
        {"jsonrpc": "2.0", "method": "notifications/initialized"},
        {"jsonrpc": "2.0", "id": 2, "method": "ping"},
        {"jsonrpc": "2.0", "id": 3, "method": "tools/list"},
        {"jsonrpc": "2.0", "id": 4, "method": "tools/call", "params": {"name": "kb_list_kbs", "arguments": {"keyword": "std"}}},
        {"jsonrpc": "2.0", "id": 5, "method": "tools/call", "params": {"name": "fail_proto", "arguments": {}}},
    ]

    for payload in cases:
        raw = json.dumps(payload).encode("utf-8")
        fast_resp = await handle_mcp_streamable_http_request(server, scope=scope, raw_body=raw, use_fast_path=True)
        sdk_resp = await handle_mcp_streamable_http_request(server, scope=scope, raw_body=raw, use_fast_path=False)
        assert fast_resp.status_code == sdk_resp.status_code
        if sdk_resp.body:
            assert json.loads(fast_resp.body.decode("utf-8")) == json.loads(sdk_resp.body.decode("utf-8"))
        else:
            assert fast_resp.body == b""

    # Micro-benchmark: stateless fast path vs StreamableHTTPServerTransport (ping + tools/list)
    ping_raw = json.dumps({"jsonrpc": "2.0", "id": 10, "method": "ping"}).encode("utf-8")
    list_raw = json.dumps({"jsonrpc": "2.0", "id": 11, "method": "tools/list"}).encode("utf-8")
    iters = 40

    t0 = time.perf_counter()
    for _ in range(iters):
        await handle_mcp_streamable_http_request(server, scope=scope, raw_body=ping_raw, use_fast_path=False)
        await handle_mcp_streamable_http_request(server, scope=scope, raw_body=list_raw, use_fast_path=False)
    sdk_s = time.perf_counter() - t0

    t0 = time.perf_counter()
    for _ in range(iters):
        await handle_mcp_streamable_http_request(server, scope=scope, raw_body=ping_raw, use_fast_path=True)
        await handle_mcp_streamable_http_request(server, scope=scope, raw_body=list_raw, use_fast_path=True)
    fast_s = time.perf_counter() - t0

    mcp_ratio = sdk_s / max(fast_s, 1e-9)
    print(  # noqa: T201
        f"\n[PR25 mcp fast-path bench] ping+tools/list x{iters}: {sdk_s * 1000:.2f}ms->{fast_s * 1000:.2f}ms ({mcp_ratio:.2f}x)"
    )
    assert mcp_ratio > 1.0


def test_mcp_search_shared_embedding_and_kb_read_pg_cursor(
    tmp_path: Any,
) -> None:
    """验证 kb_search 多库共享单次查询嵌入与独立会话并发，以及 kb_read 直接从 PG 证据游标分页。"""
    asyncio.run(_run_test_mcp_search_and_kb_read(tmp_path))


async def _run_test_mcp_search_and_kb_read(tmp_path: Any) -> None:
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

    from app.core.enums import DocumentLifecycleStatus
    from app.models.base import Base
    from app.models.document import KbActivePointer, KbChunkEvidence, KbDocTree, KbDocument
    from app.schemas.mcp import McpReadArgs, McpSearchArgs
    from app.services.mcp_service import execute_mcp_read, execute_mcp_search
    from tests.fakes.vector_store_fake import InMemoryHybridVectorStore

    db_path = tmp_path / "pr25_mcp_multi_kb.db"
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    storage = _CountingFakeStorage()
    session_factory = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)
    try:
        async with session_factory() as session:
            for kid in ("kb_a", "kb_b"):
                session.add_all(
                    [
                        KbDocument(
                            tenant_id="t1",
                            kb_id=kid,
                            doc_uid=f"doc_{kid}",
                            client_doc_id=f"c_{kid}",
                            title=f"Standard {kid}",
                            mime_type="text/markdown",
                            doc_sha256="a" * 64,
                            raw_object_key=f"raw/{kid}.md",
                            latest_version=1,
                            active_version=1,
                            active_build_uid=f"b_{kid}",
                            lifecycle_status=DocumentLifecycleStatus.ACTIVE.value,
                            ingest_status="COMPLETED",
                        ),
                        KbActivePointer(
                            tenant_id="t1",
                            kb_id=kid,
                            doc_uid=f"doc_{kid}",
                            generation=1,
                            active_doc_version=1,
                            active_build_uid=f"b_{kid}",
                        ),
                        KbDocTree(
                            tenant_id="t1",
                            kb_id=kid,
                            doc_uid=f"doc_{kid}",
                            doc_version=1,
                            build_uid=f"b_{kid}",
                            total_tokens=200,
                            tree_json={"root_nodes": []},
                            warnings_json=[],
                        ),
                        KbChunkEvidence(
                            tenant_id="t1",
                            kb_id=kid,
                            doc_uid=f"doc_{kid}",
                            doc_version=1,
                            generation=1,
                            build_uid=f"b_{kid}",
                            point_id=f"pt_{kid}_0",
                            chunk_uid=f"chk_{kid}_0",
                            chunk_index=0,
                            node_id="n0",
                            parent_node_id=None,
                            doc_title=f"Standard {kid}",
                            heading_path="第1条",
                            chunk_text="接地电阻限值 5 欧姆 " * 20,
                            raw_text="接地电阻限值 5 欧姆 " * 20,
                            page_start=1,
                            std_code="GB/T 50065-2011",
                            clause_no="1",
                            token_count=120,
                        ),
                        KbChunkEvidence(
                            tenant_id="t1",
                            kb_id=kid,
                            doc_uid=f"doc_{kid}",
                            doc_version=1,
                            generation=1,
                            build_uid=f"b_{kid}",
                            point_id=f"pt_{kid}_1",
                            chunk_uid=f"chk_{kid}_1",
                            chunk_index=1,
                            node_id="n1",
                            parent_node_id="n0",
                            doc_title=f"Standard {kid}",
                            heading_path="第2条",
                            chunk_text="跨步电位差校验 " * 20,
                            raw_text="跨步电位差校验 " * 20,
                            page_start=2,
                            std_code="GB/T 50065-2011",
                            clause_no="2",
                            token_count=120,
                        ),
                    ]
                )
            await session.commit()

        async with session_factory() as session:
            gw = _CountingFakeModelGateway(dim=8)
            vs = InMemoryHybridVectorStore()
            res = await execute_mcp_search(
                session,
                tenant_id="t1",
                default_kb_id="kb_a",
                authorized_kb_ids=frozenset({"kb_a", "kb_b"}),
                allow_historical=False,
                args=McpSearchArgs(query="第1条 接地电阻", kb_ids=["kb_a", "kb_b"], top_k=5),
                storage_client=storage,  # type: ignore[arg-type]
                vector_store=vs,
                model_gateway=gw,  # type: ignore[arg-type]
            )
            assert res["kb_ids"] == ["kb_a", "kb_b"]
            # 多库搜索仅调用 1 次查询嵌入
            assert len(gw.embedding_calls) == 1

            # kb_read 直接从 PG 游标分页读取，零对象存储读取
            page1 = await execute_mcp_read(
                session,
                tenant_id="t1",
                default_kb_id="kb_a",
                authorized_kb_ids=frozenset({"kb_a"}),
                allow_historical=False,
                args=McpReadArgs(doc_uid="doc_kb_a", kb_id="kb_a", max_tokens=180),
                storage_client=storage,  # type: ignore[arg-type]
            )
            assert page1["total_items"] == 2
            assert page1["has_more"] is True
            assert page1["next_cursor"]
            assert len(storage.get_calls) == 0

            page2 = await execute_mcp_read(
                session,
                tenant_id="t1",
                default_kb_id="kb_a",
                authorized_kb_ids=frozenset({"kb_a"}),
                allow_historical=False,
                args=McpReadArgs(cursor=page1["next_cursor"]),
                storage_client=storage,  # type: ignore[arg-type]
            )
            assert page2["offset"] == page1["next_offset"]
            assert len(storage.get_calls) == 0
    finally:
        await engine.dispose()
