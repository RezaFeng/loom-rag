# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 23:10:00
# @Author  : yangyuexiong
# @File    : rerank_multihop.py
"""统计多跳扩展（高 IDF 实体短语抽取）、交叉编码器精排与 MMR 多样性重排。"""

import math
import re
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

import numpy as np

from app.integrations.model_gateway import ModelGatewayClient
from app.pipelines.contracts import QueryPlan, RecallHit
from app.retrieval.text_tokens import compute_lexical_tf_cached, tokenize_text

_DEFAULT_RERANKER_MODEL = "cross-encoder-default"
_MAX_REMOTE_RERANK_CANDIDATES = 32
_MAX_REMOTE_RERANK_DOC_CHARS = 1200
_ASCII_PHRASE_PATTERN = re.compile(r"[A-Za-z][A-Za-z0-9_./-]{2,}")
_CJK_SPAN_PATTERN = re.compile(r"[\u4e00-\u9fff]{2,}")

_STOP_TERMS: frozenset[str] = frozenset(
    {
        "the",
        "and",
        "for",
        "with",
        "that",
        "this",
        "from",
        "are",
        "was",
        "were",
        "have",
        "has",
        "had",
        "not",
        "but",
        "can",
        "may",
        "shall",
        "should",
        "must",
        "规定",
        "要求",
        "标准",
        "条款",
        "应当",
        "应该",
        "可以",
        "按照",
        "根据",
        "依据",
        "相关",
        "进行",
        "以及",
        "或者",
        "其他",
        "以下",
        "以上",
        "本条",
        "本款",
        "其中",
        "包括",
        "需要",
        "不得",
        "必须",
        "采用",
        "符合",
        "满足",
        "确定",
        "情况",
        "内容",
        "方法",
        "工作",
        "系统",
        "管理",
        "说明",
        "附则",
        "总则",
    },
)
_CJK_EDGE_STOP_CHARS: frozenset[str] = frozenset(
    {
        "的",
        "了",
        "和",
        "与",
        "或",
        "在",
        "为",
        "是",
        "对",
        "应",
        "可",
        "及",
        "等",
        "中",
        "按",
        "由",
        "向",
        "将",
        "被",
        "于",
        "以",
        "其",
        "该",
        "本",
        "第",
        "条",
        "款",
        "项",
        "之",
        "并",
        "且",
        "但",
        "而",
        "若",
        "当",
        "如",
        "各",
        "每",
        "不",
        "无",
        "有",
    },
)


def _clone_hit(hit: RecallHit, *, score: float | None = None, rank: int | None = None) -> RecallHit:
    """浅拷贝命中记录并独立复制通道分字典，避免原地修改污染降级回退快照。"""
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


def _sparse_cosine(vec_a: dict[str, float], vec_b: dict[str, float]) -> float:
    """计算两个归一化稀疏向量的余弦相似度并截断至 [0, 1]。"""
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


def _extract_candidate_phrases(text: str) -> list[str]:
    """从文本中抽取候选英文术语与中文 2-4 字短语。"""
    phrases: list[str] = []
    for match in _ASCII_PHRASE_PATTERN.finditer(text):
        token = match.group(0).strip("._/-")
        lower = token.lower()
        if len(lower) >= 3 and lower not in _STOP_TERMS and not lower.isdigit():
            phrases.append(token)

    for match in _CJK_SPAN_PATTERN.finditer(text):
        span = match.group(0)
        if 2 <= len(span) <= 4:
            if span not in _STOP_TERMS and span[0] not in _CJK_EDGE_STOP_CHARS and span[-1] not in _CJK_EDGE_STOP_CHARS:
                phrases.append(span)
            continue
        max_n = min(4, len(span))
        for n_len in range(2, max_n + 1):
            for start in range(len(span) - n_len + 1):
                gram = span[start : start + n_len]
                if gram in _STOP_TERMS:
                    continue
                if gram[0] in _CJK_EDGE_STOP_CHARS or gram[-1] in _CJK_EDGE_STOP_CHARS:
                    continue
                phrases.append(gram)
    return phrases


def extract_high_idf_expansion_terms(
    query_plan: QueryPlan,
    seed_hits: Sequence[RecallHit],
    *,
    max_terms: int = 4,
) -> list[str]:
    """零 LLM 统计多跳扩展：从首轮高分种子命中中抽取高区分度 IDF 实体短语。

    Args:
        query_plan: 当前查询解析计划。
        seed_hits: 首轮检索返回的种子候选命中序列。
        max_terms: 最多返回的扩展词条数。

    Returns:
        按统计区分度降序排列的新增扩展短语列表。
    """
    if max_terms <= 0 or not seed_hits:
        return []

    seeds = list(seed_hits[:10])
    query_lower = " ".join([query_plan.raw_query, *query_plan.expanded_terms]).lower()
    query_token_set = set(tokenize_text(query_lower))

    term_tf_score: dict[str, float] = {}
    term_df: dict[str, int] = {}
    term_display: dict[str, str] = {}

    for seed_idx, hit in enumerate(seeds):
        rank_weight = 1.0 / math.log2(seed_idx + 2.0)
        heading_phrases = _extract_candidate_phrases(hit.chunk.heading_path)
        body_phrases = _extract_candidate_phrases(hit.chunk.chunk_text)

        seen_in_seed: set[str] = set()
        for phrase in heading_phrases:
            norm = phrase.lower()
            if norm in query_token_set or norm in query_lower:
                continue
            term_display.setdefault(norm, phrase)
            term_tf_score[norm] = term_tf_score.get(norm, 0.0) + 1.5 * rank_weight
            seen_in_seed.add(norm)

        for phrase in body_phrases:
            norm = phrase.lower()
            if norm in query_token_set or norm in query_lower:
                continue
            term_display.setdefault(norm, phrase)
            term_tf_score[norm] = term_tf_score.get(norm, 0.0) + 1.0 * rank_weight
            seen_in_seed.add(norm)

        for norm in seen_in_seed:
            term_df[norm] = term_df.get(norm, 0) + 1

    if not term_tf_score:
        return []

    num_seeds = len(seeds)
    scored: list[tuple[float, str, str]] = []
    for norm, tf_weight in term_tf_score.items():
        df = term_df.get(norm, 1)
        idf = math.log(1.0 + (num_seeds + 1.0) / (df + 0.5))
        length_bonus = 1.15 if len(norm) >= 3 else 1.0
        final_score = tf_weight * idf * length_bonus
        scored.append((final_score, norm, term_display[norm]))

    scored.sort(key=lambda item: (-item[0], item[1]))

    selected: list[str] = []
    selected_norms: list[str] = []
    for _, norm, display in scored:
        if any(norm in existing or existing in norm for existing in selected_norms):
            continue
        selected.append(display)
        selected_norms.append(norm)
        if len(selected) >= max_terms:
            break
    return selected


def should_trigger_stat_multihop(
    query_plan: QueryPlan,
    hits: Sequence[RecallHit],
    *,
    confidence_threshold: float = 0.55,
    force: bool = False,
) -> bool:
    """判断是否应触发第二轮零 LLM 统计多跳补查。

    仅在存在种子候选时评估：``force=True`` 时强制触发；常规模式下仅针对
    ``DeepMultiHop`` 意图且首轮最高分低于置信阈值时触发。

    Args:
        query_plan: 当前查询解析计划。
        hits: 首轮检索候选命中序列。
        confidence_threshold: 触发补查的置信度上限阈值，默认 ``0.55``。
        force: 是否强制触发（忽略意图与阈值判断）。

    Returns:
        需要执行第二轮统计多跳补查时返回 ``True``，否则返回 ``False``。
    """
    if not hits:
        return False
    if force:
        return True
    if query_plan.intent != "DeepMultiHop":
        return False
    top_score = max(hit.score for hit in hits)
    return top_score < confidence_threshold


def _parse_remote_rerank_scores(response: dict[str, Any], candidate_count: int) -> dict[int, float]:
    """解析常见 /v1/rerank 响应格式为 ``{candidate_index: score}`` 映射。"""
    index_scores: dict[int, float] = {}

    entries: Any = response.get("results")
    if not isinstance(entries, list):
        entries = response.get("data")
    if isinstance(entries, list):
        for pos, item in enumerate(entries):
            if not isinstance(item, dict):
                continue
            raw_idx = item.get("index", pos)
            raw_score = item.get("relevance_score")
            if raw_score is None:
                raw_score = item.get("score")
            if raw_score is None:
                continue
            idx = int(raw_idx)
            if 0 <= idx < candidate_count:
                index_scores[idx] = float(raw_score)
        return index_scores

    flat_scores = response.get("scores")
    if isinstance(flat_scores, list):
        for idx, raw_score in enumerate(flat_scores):
            if idx >= candidate_count:
                break
            if isinstance(raw_score, (int, float)):
                index_scores[idx] = float(raw_score)
    return index_scores


@dataclass(frozen=True, slots=True)
class _PreparedQueryInteraction:
    """预计算的查询侧交互特征，避免在候选命中循环内重复分词与大小写规范化。"""

    query_lower: str
    query_tokens: list[str]
    unique_q: frozenset[str]
    bigrams: tuple[tuple[str, str], ...]
    target_std: str | None
    compact_std: str | None
    clause_no: str | None
    clause_marker: str | None


def _prepare_query_interaction(query_plan: QueryPlan) -> _PreparedQueryInteraction:
    """提取单次查询的共享交互特征供整批候选命中复用。"""
    query_lower = query_plan.raw_query.strip().lower()
    query_tokens = tokenize_text(query_plan.raw_query)
    unique_q = frozenset(query_tokens)
    bigrams = tuple((query_tokens[i], query_tokens[i + 1]) for i in range(len(query_tokens) - 1))
    target_std = query_plan.std_code.upper() if query_plan.std_code is not None else None
    compact_std = target_std.replace("_", " ") if target_std is not None else None
    clause_no = query_plan.clause_no
    clause_marker = f"第{clause_no}条" if clause_no is not None else None
    return _PreparedQueryInteraction(
        query_lower=query_lower,
        query_tokens=query_tokens,
        unique_q=unique_q,
        bigrams=bigrams,
        target_std=target_std,
        compact_std=compact_std,
        clause_no=clause_no,
        clause_marker=clause_marker,
    )


def _ordered_bigram_proximity_ratio(
    query_tokens: list[str],
    doc_tokens: list[str],
    max_window: int = 4,
    *,
    query_token_set: frozenset[str] | None = None,
    bigrams: tuple[tuple[str, str], ...] | None = None,
) -> float:
    """O(|A|+|B|) 双指针计算查询相邻词二元组在文档词序列中的有序近邻命中比例。"""
    if len(query_tokens) < 2 or not doc_tokens:
        return 0.0

    q_set = query_token_set if query_token_set is not None else frozenset(query_tokens)
    positions: dict[str, list[int]] = {}
    for pos, tok in enumerate(doc_tokens):
        if tok in q_set:
            positions.setdefault(tok, []).append(pos)

    pairs = bigrams if bigrams is not None else tuple((query_tokens[i], query_tokens[i + 1]) for i in range(len(query_tokens) - 1))
    matched = 0
    for first, second in pairs:
        pos_a = positions.get(first)
        pos_b = positions.get(second)
        if not pos_a or not pos_b:
            continue
        idx_a = 0
        idx_b = 0
        len_a = len(pos_a)
        len_b = len(pos_b)
        found = False
        while idx_a < len_a and idx_b < len_b:
            diff = pos_b[idx_b] - pos_a[idx_a]
            if diff <= 0:
                idx_b += 1
            elif diff <= max_window:
                found = True
                break
            else:
                idx_a += 1
        if found:
            matched += 1
    return matched / len(pairs)


def _compute_local_cross_interaction_score(
    query_plan: QueryPlan,
    hit: RecallHit,
    *,
    prepared: _PreparedQueryInteraction | None = None,
) -> float:
    """计算离线确定性交叉交互精排分数（短语匹配 + 有序近邻二元组 + 文号/条款/标题对齐）。"""
    feat = prepared if prepared is not None else _prepare_query_interaction(query_plan)
    chunk = hit.chunk
    base_score = max(hit.score, 0.0)
    interaction_bonus = 0.0

    query_lower = feat.query_lower
    if len(query_lower) >= 2:
        if query_lower in chunk.chunk_text.lower():
            interaction_bonus += 0.35
        if query_lower in chunk.heading_path.lower():
            interaction_bonus += 0.25
        if query_lower in chunk.doc_title.lower():
            interaction_bonus += 0.20

    if feat.query_tokens:
        doc_tokens = tokenize_text(f"{chunk.doc_title} {chunk.heading_path} {chunk.chunk_text}")
        doc_token_set = set(doc_tokens)
        unique_q = feat.unique_q
        overlap_ratio = len(unique_q & doc_token_set) / len(unique_q)
        interaction_bonus += 0.25 * overlap_ratio

        proximity_ratio = _ordered_bigram_proximity_ratio(
            feat.query_tokens,
            doc_tokens,
            query_token_set=unique_q,
            bigrams=feat.bigrams,
        )
        interaction_bonus += 0.30 * proximity_ratio

        heading_tokens = set(tokenize_text(chunk.heading_path))
        if heading_tokens:
            heading_overlap = len(unique_q & heading_tokens) / len(unique_q)
            interaction_bonus += 0.15 * heading_overlap

    if feat.target_std is not None and feat.compact_std is not None:
        doc_title_upper = chunk.doc_title.upper()
        chunk_text_upper = chunk.chunk_text.upper()
        if (
            (chunk.std_code is not None and chunk.std_code.upper() == feat.target_std)
            or feat.target_std in doc_title_upper
            or feat.compact_std in doc_title_upper
            or feat.target_std in chunk_text_upper
            or feat.compact_std in chunk_text_upper
        ):
            interaction_bonus += 0.30

    if feat.clause_no is not None and feat.clause_marker is not None:
        if feat.clause_no in chunk.heading_path:
            interaction_bonus += 0.35
        elif feat.clause_marker in chunk.chunk_text:
            interaction_bonus += 0.25
        elif feat.clause_no in chunk.chunk_text:
            interaction_bonus += 0.15

    return round(base_score + interaction_bonus, 6)


async def rerank_cross_encoder(
    query_plan: QueryPlan | None,
    hits: list[RecallHit],
    *,
    limit: int = 50,
    model_gateway: ModelGatewayClient | None = None,
    reranker_model: str = "",
) -> list[RecallHit]:
    """执行交叉编码器精排：配置远端模型网关时调用 ``/v1/rerank``，否则使用离线交叉交互打分。

    当远端模型网关调用发生超时或异常时直接向上抛出，交由流水线执行器的
    ``timeout_ms`` 与 ``on_unavailable`` 降级策略接管。

    Args:
        query_plan: 查询解析计划（为空时仅保留优先级并截断）。
        hits: 待精排候选命中列表。
        limit: 精排后保留的最大候选数。
        model_gateway: 可选内网模型网关客户端。
        reranker_model: 可选精排模型标识。

    Returns:
        保持 ``is_amendment`` 与 ``protected`` 优先的精排命中列表。
    """
    if limit <= 0 or not hits:
        return []

    candidates = list(hits)
    has_query = query_plan is not None and bool(query_plan.raw_query.strip())
    use_remote = model_gateway is not None and bool(model_gateway.base_url.strip()) and has_query

    if use_remote and model_gateway is not None and query_plan is not None:
        effective_model = reranker_model.strip() or _DEFAULT_RERANKER_MODEL
        remote_batch_size = min(len(candidates), max(limit, 1), _MAX_REMOTE_RERANK_CANDIDATES)
        remote_candidates = candidates[:remote_batch_size]
        tail_candidates = candidates[remote_batch_size:]
        payload: dict[str, Any] = {
            "model": effective_model,
            "query": query_plan.raw_query,
            "documents": [
                f"{hit.chunk.doc_title} {hit.chunk.heading_path} {hit.chunk.chunk_text}".strip()[:_MAX_REMOTE_RERANK_DOC_CHARS] for hit in remote_candidates
            ],
            "top_n": min(limit, len(remote_candidates)),
        }
        try:
            response = await model_gateway.post_json(
                "/v1/rerank",
                payload=payload,
                timeout_seconds=model_gateway.rerank_timeout_seconds,
            )
        except Exception as exc:
            raise RuntimeError(f"rerank_gateway_failed:{type(exc).__name__}") from exc
        remote_scores = _parse_remote_rerank_scores(response, len(remote_candidates))

        reranked: list[RecallHit] = []
        for idx, hit in enumerate(remote_candidates):
            updated = _clone_hit(hit)
            new_score = round(remote_scores[idx], 6) if idx in remote_scores else round(hit.score, 6)
            updated.score = new_score
            updated.channel_scores["cross_encoder"] = new_score
            reranked.append(updated)
        min_remote_score = min((item.score for item in reranked), default=0.0)
        for idx, hit in enumerate(tail_candidates, start=1):
            updated = _clone_hit(hit)
            updated.score = round(min_remote_score - 1e-4 * idx, 6)
            reranked.append(updated)
    else:
        prepared = _prepare_query_interaction(query_plan) if query_plan is not None and has_query else None
        reranked = []
        for hit in candidates:
            updated = _clone_hit(hit)
            if query_plan is not None and prepared is not None:
                new_score = _compute_local_cross_interaction_score(query_plan, hit, prepared=prepared)
                updated.score = new_score
                updated.channel_scores["cross_encoder"] = new_score
            reranked.append(updated)

    reranked.sort(key=lambda item: (not item.is_amendment, not item.protected, -item.score, item.chunk.chunk_uid))
    trimmed = reranked[:limit]
    for rank_idx, hit in enumerate(trimmed, start=1):
        hit.rank = rank_idx
    return trimmed


def rerank_mmr(
    hits: list[RecallHit],
    *,
    top_k: int = 8,
    lambda_mult: float = 0.75,
) -> list[RecallHit]:
    """执行最大边际相关性（MMR）多样性重排，同时强制保送修订与精确锚点命中。

    Args:
        hits: 融合或精排后的候选命中列表。
        top_k: 最终保留的候选上限。
        lambda_mult: 相关性与多样性权衡系数（取值范围 ``[0.0, 1.0]``，越大越偏重相关性）。

    Returns:
        按保送优先与 MMR 边际增益排序后的候选命中列表。
    """
    if top_k <= 0 or not hits:
        return []

    lam = min(1.0, max(0.0, float(lambda_mult)))
    pinned = [_clone_hit(hit) for hit in hits if hit.is_amendment or hit.protected]
    pinned.sort(key=lambda item: (not item.is_amendment, not item.protected, -item.score, item.chunk.chunk_uid))
    candidates = [_clone_hit(hit) for hit in hits if not (hit.is_amendment or hit.protected)]

    if len(pinned) >= top_k or not candidates:
        trimmed = pinned[:top_k]
        for rank_idx, hit in enumerate(trimmed, start=1):
            hit.rank = rank_idx
        return trimmed

    scores = [hit.score for hit in candidates]
    min_score = min(scores)
    max_score = max(scores)
    span = max_score - min_score
    rel_arr = np.asarray([(s - min_score) / span if span > 1e-12 else 1.0 for s in scores], dtype=np.float64)

    pinned_vecs = [compute_lexical_tf_cached(hit.chunk.chunk_text) for hit in pinned]
    cand_vecs = [compute_lexical_tf_cached(hit.chunk.chunk_text) for hit in candidates]

    vocab: dict[str, int] = {}
    for vec in cand_vecs:
        for tok in vec:
            if tok not in vocab:
                vocab[tok] = len(vocab)
    for vec in pinned_vecs:
        for tok in vec:
            if tok not in vocab:
                vocab[tok] = len(vocab)

    n = len(candidates)
    v = len(vocab)
    max_sim = np.zeros(n, dtype=np.float64)
    cand_mat: np.ndarray | None = None
    if v > 0:
        cand_mat = np.zeros((n, v), dtype=np.float64)
        for row_idx, vec in enumerate(cand_vecs):
            for tok, weight in vec.items():
                cand_mat[row_idx, vocab[tok]] = weight
        if pinned_vecs:
            pinned_mat = np.zeros((len(pinned_vecs), v), dtype=np.float64)
            for row_idx, vec in enumerate(pinned_vecs):
                for tok, weight in vec.items():
                    pinned_mat[row_idx, vocab[tok]] = weight
            pinned_sims = np.clip(cand_mat @ pinned_mat.T, 0.0, 1.0)
            max_sim = pinned_sims.max(axis=1)

    selected_mask = np.zeros(n, dtype=bool)
    selected_candidates: list[RecallHit] = []
    cand_scores = scores
    cand_uids = [hit.chunk.chunk_uid for hit in candidates]
    slots = min(top_k - len(pinned), n)
    one_minus_lam = 1.0 - lam
    lam_rel = lam * rel_arr

    for step in range(slots):
        mmr_vals = lam_rel - one_minus_lam * max_sim
        mmr_vals[selected_mask] = -np.inf
        max_mmr = float(np.max(mmr_vals))
        if not math.isfinite(max_mmr):
            break
        tied = np.flatnonzero(mmr_vals >= max_mmr - 1e-13)
        best_idx = int(tied[0]) if len(tied) == 1 else min((int(idx) for idx in tied), key=lambda idx: (-cand_scores[idx], cand_uids[idx]))
        selected_mask[best_idx] = True
        selected_candidates.append(candidates[best_idx])
        if step + 1 < slots and cand_mat is not None:
            sims = np.clip(cand_mat @ cand_mat[best_idx], 0.0, 1.0)
            np.maximum(max_sim, sims, out=max_sim)

    final_hits = [*pinned, *selected_candidates]
    for rank_idx, hit in enumerate(final_hits, start=1):
        hit.rank = rank_idx
    return final_hits


__all__ = [
    "extract_high_idf_expansion_terms",
    "rerank_cross_encoder",
    "rerank_mmr",
    "should_trigger_stat_multihop",
]
