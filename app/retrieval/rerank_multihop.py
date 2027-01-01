# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 23:10:00
# @Author  : yangyuexiong
# @File    : rerank_multihop.py
"""统计多跳扩展（高区分度 ASCII 标识与书名/引号实体抽取）、40 窗口 3 段配额精排与 MMR 多样性重排。"""

import math
import re
from collections.abc import Sequence
from typing import Any

from app.integrations.model_gateway import ModelGatewayClient
from app.pipelines.contracts import ChunkRecord, QueryPlan, RecallHit
from app.retrieval.text_tokens import compute_lexical_tf, tokenize_text

_DEFAULT_RERANKER_MODEL = "cross-encoder-default"
_HARD_MAX_REMOTE_RERANK_CANDIDATES = 64
_MAX_REMOTE_RERANK_DOC_CHARS = 1200
_ASCII_PHRASE_PATTERN = re.compile(r"[A-Za-z][A-Za-z0-9_./-]{2,}")
_QUOTED_ENTITY_PATTERN = re.compile(r"《([^《》\n]{2,32})》|“([^“”\n]{2,24})”|\"([^\"\n]{2,24})\"")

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
    """仅抽取高区分度 ASCII 标识符与书名/引号实体，弃用盲目中文 2-4 字滑窗。"""
    phrases: list[str] = []
    for match in _ASCII_PHRASE_PATTERN.finditer(text):
        token = match.group(0).strip("._/-")
        lower = token.lower()
        if len(lower) >= 3 and lower not in _STOP_TERMS and not lower.isdigit():
            phrases.append(token)

    for match in _QUOTED_ENTITY_PATTERN.finditer(text):
        entity = (match.group(1) or match.group(2) or match.group(3) or "").strip()
        if len(entity) >= 2 and entity.lower() not in _STOP_TERMS:
            phrases.append(entity)
    return phrases


def extract_high_idf_expansion_terms(
    query_plan: QueryPlan,
    seed_hits: Sequence[RecallHit],
    *,
    max_terms: int = 4,
) -> list[str]:
    """零 LLM 统计多跳扩展：从首轮高分种子命中中抽取高区分度 ASCII 标识与书名/引号实体。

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
        body_phrases = _extract_candidate_phrases(hit.chunk.raw_text or hit.chunk.chunk_text)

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
    """判断是否应触发第二轮零 LLM 统计多跳补查（兼容 DBSF 与 RRF 分数尺度）。

    仅在存在种子候选时评估：``force=True`` 时强制触发；常规模式下仅针对
    ``DeepMultiHop`` 意图且首轮融合置信度不足时触发。
    """
    if not hits:
        return False
    if force:
        return True
    if query_plan.intent != "DeepMultiHop":
        return False

    primary = [h for h in hits if not h.is_ref_walk and not h.is_amendment and h.channel != "stat_multihop"] or list(hits)
    top_score = max(hit.score for hit in primary)
    is_rrf = any(hit.channel == "rrf" for hit in primary)
    if is_rrf:
        # RRF 尺度下 2 路 top-1 最大约 2/61 ≈ 0.0328，避免被 DBSF 阈值 0.55 恒真触发
        rrf_threshold = confidence_threshold if confidence_threshold < 0.1 else 0.022
        return top_score < rrf_threshold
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


def _ordered_bigram_proximity_ratio(query_tokens: list[str], doc_tokens: list[str], max_window: int = 4) -> float:
    """计算查询相邻词二元组在文档词序列中的有序近邻命中比例。"""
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


def _build_rerank_document_text(chunk: ChunkRecord) -> str:
    """构建去重后的精排输入文本：优先使用纯正文 raw_text，仅拼接一次标题与路径前缀。"""
    raw_body = (chunk.raw_text or "").strip()
    body = raw_body or (chunk.chunk_text or "").strip()
    title = (chunk.doc_title or "").strip()
    heading = (chunk.heading_path or "").strip()

    prefix_parts: list[str] = []
    if title and (not heading or not heading.lower().startswith(title.lower())):
        prefix_parts.append(title)
    if heading:
        prefix_parts.append(heading)

    if not raw_body and body:
        body_lower = body.lower()
        joined_prefix = " ".join(prefix_parts).strip()
        if joined_prefix and body_lower.startswith(joined_prefix.lower()):
            prefix_parts = []
        else:
            prefix_parts = [part for part in prefix_parts if not body_lower.startswith(part.lower())]

    prefix = " ".join(prefix_parts).strip()
    if prefix and body:
        return f"{prefix}\n{body}"
    return prefix or body


def _compute_local_cross_interaction_score(query_plan: QueryPlan, hit: RecallHit) -> float:
    """计算离线确定性交叉交互精排分数（短语匹配 + 通用词元覆盖率 + 有序近邻二元组 + 标题对齐）。"""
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
        doc_tokens = tokenize_text(_build_rerank_document_text(chunk))
        doc_token_set = set(doc_tokens)
        unique_q = set(query_tokens)
        overlap_ratio = len(unique_q & doc_token_set) / len(unique_q)
        interaction_bonus += 0.25 * overlap_ratio

        proximity_ratio = _ordered_bigram_proximity_ratio(query_tokens, doc_tokens)
        interaction_bonus += 0.30 * proximity_ratio

        heading_tokens = set(tokenize_text(chunk.heading_path))
        if heading_tokens:
            heading_overlap = len(unique_q & heading_tokens) / len(unique_q)
            interaction_bonus += 0.15 * heading_overlap

    return round(base_score + interaction_bonus, 6)


def _select_rerank_window(candidates: Sequence[RecallHit], window_size: int) -> tuple[list[tuple[int, RecallHit]], list[tuple[int, RecallHit]]]:
    """按 3 段不重项保底配额组装精排窗口 ``W``，并保留各候选原始上游索引 ``orig_idx``。

    1) ``is_amendment`` 全保 + ``protected`` 最多占 ``W // 2``；
    2) ``is_ref_walk`` / ``channel == 'stat_multihop'`` 扩展项保底 ``min(len(expanded), max(4, W // 4))``；
    3) 主召回高分项补满 ``W``。
    """
    if window_size <= 0 or not candidates:
        return [], list(enumerate(candidates))
    if len(candidates) <= window_size:
        return list(enumerate(candidates)), []

    selected_indices: list[int] = []
    selected_set: set[int] = set()

    def _take(idx: int) -> None:
        if idx not in selected_set and len(selected_indices) < window_size:
            selected_set.add(idx)
            selected_indices.append(idx)

    # 1) is_amendment 全保 + protected 最多占 W // 2
    for idx, hit in enumerate(candidates):
        if hit.is_amendment:
            _take(idx)
    protected_cap = window_size // 2
    protected_taken = 0
    for idx, hit in enumerate(candidates):
        if protected_taken >= protected_cap or len(selected_indices) >= window_size:
            break
        if hit.protected and idx not in selected_set:
            _take(idx)
            protected_taken += 1

    # 2) is_ref_walk / stat_multihop 扩展项保底 min(len(expanded), max(4, W // 4))
    expanded_indices = [idx for idx, hit in enumerate(candidates) if idx not in selected_set and (hit.is_ref_walk or hit.channel == "stat_multihop")]
    expanded_quota = min(len(expanded_indices), max(4, window_size // 4))
    for idx in expanded_indices[:expanded_quota]:
        _take(idx)

    # 3) 主召回高分项补满 W
    for idx in range(len(candidates)):
        if len(selected_indices) >= window_size:
            break
        _take(idx)

    remote_candidates = [(idx, candidates[idx]) for idx in selected_indices]
    tail_candidates = [(idx, candidates[idx]) for idx in range(len(candidates)) if idx not in selected_set]
    return remote_candidates, tail_candidates


async def rerank_cross_encoder(
    query_plan: QueryPlan | None,
    hits: list[RecallHit],
    *,
    limit: int = 40,
    model_gateway: ModelGatewayClient | None = None,
    reranker_model: str = "",
) -> list[RecallHit]:
    """执行交叉编码器精排：尊重 ``limit``（硬上限 ``64``）并按 3 段配额保底送审扩展证据。

    当远端模型网关调用发生超时或异常时直接向上抛出，交由流水线执行器的
    ``timeout_ms`` 与 ``on_unavailable`` 降级策略接管。
    """
    if limit <= 0 or not hits:
        return []

    candidates = list(hits)
    has_query = query_plan is not None and bool(query_plan.raw_query.strip())
    use_remote = model_gateway is not None and bool(model_gateway.base_url.strip()) and has_query

    reranked_pairs: list[tuple[int, RecallHit]] = []
    if use_remote and model_gateway is not None and query_plan is not None:
        effective_model = reranker_model.strip() or _DEFAULT_RERANKER_MODEL
        window_size = min(len(candidates), max(limit, 1), _HARD_MAX_REMOTE_RERANK_CANDIDATES)
        remote_candidates, tail_candidates = _select_rerank_window(candidates, window_size)
        payload: dict[str, Any] = {
            "model": effective_model,
            "query": query_plan.raw_query,
            "documents": [_build_rerank_document_text(hit.chunk)[:_MAX_REMOTE_RERANK_DOC_CHARS] for _orig_idx, hit in remote_candidates],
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

        for pos, (orig_idx, hit) in enumerate(remote_candidates):
            updated = _clone_hit(hit)
            new_score = round(remote_scores[pos], 6) if pos in remote_scores else round(hit.score, 6)
            updated.score = new_score
            updated.channel_scores["cross_encoder"] = new_score
            reranked_pairs.append((orig_idx, updated))
        min_remote_score = min((item.score for _idx, item in reranked_pairs), default=0.0)
        for tail_offset, (orig_idx, hit) in enumerate(tail_candidates, start=1):
            updated = _clone_hit(hit)
            updated.score = round(min_remote_score - 1e-4 * tail_offset, 6)
            reranked_pairs.append((orig_idx, updated))
    else:
        for orig_idx, hit in enumerate(candidates):
            updated = _clone_hit(hit)
            if query_plan is not None and has_query:
                new_score = _compute_local_cross_interaction_score(query_plan, hit)
                updated.score = new_score
                updated.channel_scores["cross_encoder"] = new_score
            reranked_pairs.append((orig_idx, updated))

    reranked_pairs.sort(key=lambda pair: (not pair[1].is_amendment, not pair[1].protected, -pair[1].score, pair[0], pair[1].chunk.chunk_uid))
    trimmed = [hit for _orig_idx, hit in reranked_pairs[:limit]]
    for rank_idx, hit in enumerate(trimmed, start=1):
        hit.rank = rank_idx
    return trimmed


def rerank_mmr(
    hits: list[RecallHit],
    *,
    top_k: int = 8,
    lambda_mult: float = 0.75,
) -> list[RecallHit]:
    """执行最大边际相关性（MMR）多样性重排，同时强制保送修订与保护项。"""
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
    rel_norms = [(s - min_score) / span if span > 1e-12 else 1.0 for s in scores]

    pinned_vecs = [compute_lexical_tf(hit.chunk.raw_text or hit.chunk.chunk_text) for hit in pinned]
    cand_vecs = [compute_lexical_tf(hit.chunk.raw_text or hit.chunk.chunk_text) for hit in candidates]

    selected_vecs: list[dict[str, float]] = list(pinned_vecs)
    selected_candidates: list[RecallHit] = []
    remaining_indices = list(range(len(candidates)))
    slots = min(top_k - len(pinned), len(candidates))

    for _ in range(slots):
        best_idx = -1
        best_key: tuple[float, float, str] | None = None
        for idx in remaining_indices:
            max_sim = max((_sparse_cosine(cand_vecs[idx], sv) for sv in selected_vecs), default=0.0)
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


__all__ = [
    "extract_high_idf_expansion_terms",
    "rerank_cross_encoder",
    "rerank_mmr",
    "should_trigger_stat_multihop",
]
