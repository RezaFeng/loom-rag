# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:28:00
# @Author  : yangyuexiong
# @File    : fusion_dpp.py
"""多路融合（RRF / 自适应 DBSF 3-Sigma + QuDAR）与贪心 Cholesky DPP 多样性重排。"""

import math
from collections.abc import Mapping
from typing import Any

import numpy as np

from app.pipelines.contracts import ChunkRecord, RecallHit
from app.retrieval.text_tokens import compute_lexical_tf_cached

_SOFT_BOOST_FACTOR = 1.2
_MIN_MARGIN_FLOOR = 0.05


def _hit_dedup_key(hit: RecallHit) -> tuple[str, str, int, str, str]:
    """构造融合去重复合主键。"""
    chunk = hit.chunk
    return (
        chunk.kb_id,
        chunk.doc_uid,
        chunk.doc_version,
        chunk.build_uid,
        chunk.chunk_uid,
    )


def _has_tag_overlap(chunk: ChunkRecord, detected_tags: list[str] | None) -> bool:
    """判断切块分面标签是否与查询识别标签存在交集。"""
    if not detected_tags or not chunk.tag_facets:
        return False
    chunk_tags = {tag.lower() for tag in chunk.tag_facets}
    for tag in detected_tags:
        lower_tag = tag.lower().strip()
        tail = lower_tag.split(":", 1)[-1]
        if lower_tag in chunk_tags or tail in chunk_tags:
            return True
    return False


def fuse_rrf(ranked_lists: list[list[RecallHit]], k: int = 60) -> list[RecallHit]:
    """执行经典倒数排名融合（Reciprocal Rank Fusion）。

    Args:
        ranked_lists: 多路召回结果列表。
        k: RRF 平滑常数，默认 60。

    Returns:
        去重并按融合分数降序排列的候选命中列表。
    """
    merged: dict[tuple[str, str, int, str, str], RecallHit] = {}
    scores: dict[tuple[str, str, int, str, str], float] = {}

    for channel_hits in ranked_lists:
        for rank_idx, hit in enumerate(channel_hits, start=1):
            key = _hit_dedup_key(hit)
            rrf_delta = 1.0 / (k + rank_idx)
            scores[key] = scores.get(key, 0.0) + rrf_delta

            existing = merged.get(key)
            if existing is None:
                channel_scores = dict(hit.channel_scores) if hit.channel_scores else {hit.channel: hit.score}
                merged[key] = RecallHit(
                    chunk=hit.chunk,
                    score=rrf_delta,
                    channel="rrf",
                    protected=hit.protected,
                    is_amendment=hit.is_amendment,
                    amendment_of_doc_uid=hit.amendment_of_doc_uid,
                    is_ref_walk=hit.is_ref_walk,
                    channel_scores=channel_scores,
                )
            else:
                existing.protected = existing.protected or hit.protected
                existing.is_amendment = existing.is_amendment or hit.is_amendment
                if existing.amendment_of_doc_uid is None and hit.amendment_of_doc_uid is not None:
                    existing.amendment_of_doc_uid = hit.amendment_of_doc_uid
                existing.is_ref_walk = existing.is_ref_walk or hit.is_ref_walk
                if hit.channel_scores:
                    existing.channel_scores.update(hit.channel_scores)
                else:
                    existing.channel_scores[hit.channel] = hit.score

    results: list[RecallHit] = []
    for key, hit in merged.items():
        hit.score = round(scores[key], 6)
        results.append(hit)

    results.sort(key=lambda item: (not item.protected, -item.score, item.chunk.chunk_uid))
    for idx, hit in enumerate(results, start=1):
        hit.rank = idx
    return results


def fuse_adaptive_dbsf(
    ranked_lists: list[list[RecallHit]],
    detected_tags: list[str] | None = None,
    k: int = 60,
) -> tuple[list[RecallHit], dict[str, Any]]:
    """执行自适应 DBSF 3-Sigma 归一化 + QuDAR 头部陡峭度动态加权融合。

    当任意非空召回通道候选数少于 2 条或分数方差为零时，自动平滑回退至 RRF，
    同时保留精确锚点 ``protected`` 保送与标签软提权（``× 1.2``）。

    Args:
        ranked_lists: 多路召回结果列表。
        detected_tags: 查询侧自动识别出的领域/规格标签。
        k: 回退至 RRF 时的平滑常数。

    Returns:
        二元组 ``(fused_hits, fusion_metrics)``。
    """
    non_empty = [channel_hits for channel_hits in ranked_lists if channel_hits]
    if not non_empty:
        return (
            [],
            {
                "method": "empty",
                "fallback_rrf": False,
                "channel_weights": {},
            },
        )

    channel_stats: list[tuple[str, list[RecallHit], float, float]] = []
    should_fallback = False

    for idx, channel_hits in enumerate(non_empty):
        channel_name = channel_hits[0].channel or f"channel_{idx}"
        if len(channel_hits) < 2:
            should_fallback = True
            break
        raw_scores = [hit.score for hit in channel_hits]
        mean_val = sum(raw_scores) / len(raw_scores)
        variance = sum((val - mean_val) ** 2 for val in raw_scores) / len(raw_scores)
        std_val = math.sqrt(variance)
        if std_val <= 1e-12:
            should_fallback = True
            break
        channel_stats.append((channel_name, channel_hits, mean_val, std_val))

    if should_fallback:
        rrf_hits = fuse_rrf(non_empty, k=k)
        if detected_tags:
            for hit in rrf_hits:
                if _has_tag_overlap(hit.chunk, detected_tags):
                    hit.score = round(hit.score * _SOFT_BOOST_FACTOR, 6)
            rrf_hits.sort(key=lambda item: (not item.protected, -item.score, item.chunk.chunk_uid))
            for idx, hit in enumerate(rrf_hits, start=1):
                hit.rank = idx
        return (
            rrf_hits,
            {
                "method": "rrf",
                "fallback_rrf": True,
                "reason": "insufficient_samples_or_zero_variance",
                "channel_weights": {},
            },
        )

    normalized_channels: list[tuple[str, list[tuple[RecallHit, float]], float]] = []
    for channel_name, channel_hits, mean_val, std_val in channel_stats:
        low_bound = mean_val - 3.0 * std_val
        span = 6.0 * std_val
        norm_pairs: list[tuple[RecallHit, float]] = []
        for hit in channel_hits:
            norm_score = min(1.0, max(0.0, (hit.score - low_bound) / span))
            norm_pairs.append((hit, norm_score))
        sorted_norm = sorted((val for _, val in norm_pairs), reverse=True)
        tail_idx = min(9, len(sorted_norm) - 1)
        delta = max(sorted_norm[0] - sorted_norm[tail_idx], _MIN_MARGIN_FLOOR)
        normalized_channels.append((channel_name, norm_pairs, delta))

    total_delta = sum(delta for _, _, delta in normalized_channels)
    channel_weights: dict[str, float] = {}
    channel_deltas: dict[str, float] = {}
    merged: dict[tuple[str, str, int, str, str], RecallHit] = {}
    fused_scores: dict[tuple[str, str, int, str, str], float] = {}

    for channel_name, norm_pairs, delta in normalized_channels:
        weight = delta / total_delta if total_delta > 0.0 else (1.0 / len(normalized_channels))
        channel_weights[channel_name] = round(weight, 6)
        channel_deltas[channel_name] = round(delta, 6)

        for hit, norm_score in norm_pairs:
            key = _hit_dedup_key(hit)
            fused_scores[key] = fused_scores.get(key, 0.0) + weight * norm_score

            existing = merged.get(key)
            if existing is None:
                c_scores = dict(hit.channel_scores) if hit.channel_scores else {channel_name: hit.score}
                merged[key] = RecallHit(
                    chunk=hit.chunk,
                    score=0.0,
                    channel="dbsf",
                    protected=hit.protected,
                    is_amendment=hit.is_amendment,
                    amendment_of_doc_uid=hit.amendment_of_doc_uid,
                    is_ref_walk=hit.is_ref_walk,
                    channel_scores=c_scores,
                )
            else:
                existing.protected = existing.protected or hit.protected
                existing.is_amendment = existing.is_amendment or hit.is_amendment
                if existing.amendment_of_doc_uid is None and hit.amendment_of_doc_uid is not None:
                    existing.amendment_of_doc_uid = hit.amendment_of_doc_uid
                existing.is_ref_walk = existing.is_ref_walk or hit.is_ref_walk
                if hit.channel_scores:
                    existing.channel_scores.update(hit.channel_scores)
                else:
                    existing.channel_scores[channel_name] = hit.score

    results: list[RecallHit] = []
    boosted_count = 0
    for key, hit in merged.items():
        score = fused_scores[key]
        if _has_tag_overlap(hit.chunk, detected_tags):
            score *= _SOFT_BOOST_FACTOR
            boosted_count += 1
        hit.score = round(score, 6)
        results.append(hit)

    results.sort(key=lambda item: (not item.protected, -item.score, item.chunk.chunk_uid))
    for idx, hit in enumerate(results, start=1):
        hit.rank = idx

    metrics: dict[str, Any] = {
        "method": "dbsf",
        "fallback_rrf": False,
        "channel_weights": channel_weights,
        "channel_deltas": channel_deltas,
        "soft_boosted_count": boosted_count,
    }
    return results, metrics


def _sparse_cosine(vec_a: Mapping[str, float], vec_b: Mapping[str, float]) -> float:
    """计算两个归一化稀疏向量的余弦相似度，结果截断至 [0, 1]。"""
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


def rerank_cholesky_dpp(
    hits: list[RecallHit],
    top_k: int = 8,
    relevance_weight: float = 0.75,
) -> list[RecallHit]:
    """纯 Python 贪心 Cholesky DPP 多样性重排，抑制雷同段落同时保护锚点与修订项。

    Args:
        hits: 融合或精排后的候选命中列表。
        top_k: 最终保留的候选上限。
        relevance_weight: 相关性质量项指数权重（取值范围 ``(0, 1]``）。

    Returns:
        多样性重排后的候选命中列表。
    """
    if top_k <= 0 or not hits:
        return []
    if len(hits) <= 1:
        single = hits[0]
        single.rank = 1
        return [single]

    pinned = [hit for hit in hits if hit.protected or hit.is_amendment]
    candidates = [hit for hit in hits if not (hit.protected or hit.is_amendment)]

    if len(pinned) >= top_k or not candidates:
        trimmed = pinned[:top_k]
        for idx, hit in enumerate(trimmed, start=1):
            hit.rank = idx
        return trimmed

    remaining_slots = min(top_k - len(pinned), len(candidates))
    n = len(candidates)
    clamped_alpha = min(1.0, max(0.1, relevance_weight))
    q_arr = np.asarray([max(hit.score, 1e-6) ** clamped_alpha for hit in candidates], dtype=np.float64)

    # 单次调用内按原文去重词频计算，再批量构造特征矩阵 X 并用 BLAS 计算 S = clip(X @ X.T, 0, 1)
    tf_memo: dict[str, Mapping[str, float]] = {}
    vectors: list[Mapping[str, float]] = []
    for hit in candidates:
        text = hit.chunk.chunk_text
        vec = tf_memo.get(text)
        if vec is None:
            vec = compute_lexical_tf_cached(text)
            tf_memo[text] = vec
        vectors.append(vec)

    vocab: dict[str, int] = {}
    vocab_setdefault = vocab.setdefault
    rows: list[int] = []
    cols: list[int] = []
    vals: list[float] = []
    for row_idx, vec in enumerate(vectors):
        if not vec:
            continue
        for tok, weight in vec.items():
            rows.append(row_idx)
            cols.append(vocab_setdefault(tok, len(vocab)))
            vals.append(weight)

    v = len(vocab)
    sim_mat: np.ndarray | None = None
    if v > 0:
        mat = np.zeros((n, v), dtype=np.float64)
        mat[rows, cols] = vals
        sim_mat = np.clip(mat @ mat.T, 0.0, 1.0)

    # NumPy BLAS 贪心 Cholesky 因子维护（Chen et al., Fast Greedy MAP Inference for DPP）
    chol = np.zeros((n, remaining_slots), dtype=np.float64)
    di2 = q_arr * q_arr
    selected_mask = np.zeros(n, dtype=bool)
    selected_indices: list[int] = []

    for step in range(remaining_slots):
        max_idx = int(np.argmax(di2))
        max_gain = float(di2[max_idx])
        if max_gain < 0.0:
            break
        if max_gain <= 1e-12:
            # 剩余候选与已选集合高度共线时按原相关性补齐
            fallback_rest = [i for i in range(n) if not selected_mask[i]]
            fallback_rest.sort(key=lambda i: (-candidates[i].score, candidates[i].chunk.chunk_uid))
            needed = remaining_slots - len(selected_indices)
            selected_indices.extend(fallback_rest[:needed])
            break

        tied = np.flatnonzero(di2 >= max_gain - 1e-13)
        best_idx = int(tied[0])
        best_gain = float(di2[best_idx])

        selected_indices.append(best_idx)
        selected_mask[best_idx] = True

        if step + 1 < remaining_slots:
            sqrt_diag = math.sqrt(best_gain)
            sims = sim_mat[:, best_idx] if sim_mat is not None else np.zeros(n, dtype=np.float64)
            kernel_col = q_arr * sims * q_arr[best_idx]
            if step == 0:
                e_vec = kernel_col / sqrt_diag
            else:
                dot_c = chol[:, :step] @ chol[best_idx, :step]
                e_vec = (kernel_col - dot_c) / sqrt_diag
            chol[:, step] = e_vec
            di2 = np.maximum(di2 - e_vec * e_vec, 0.0)
            di2[selected_mask] = -1.0

    final_hits = [*pinned, *(candidates[i] for i in selected_indices)]
    for idx, hit in enumerate(final_hits, start=1):
        hit.rank = idx
    return final_hits


__all__ = [
    "fuse_adaptive_dbsf",
    "fuse_rrf",
    "rerank_cholesky_dpp",
]
