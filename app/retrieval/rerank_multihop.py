# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 23:10:00
# @Author  : yangyuexiong
# @File    : rerank_multihop.py
"""统计多跳扩展（高区分度 ASCII 标识与书名/引号实体抽取）、查询锚定选窗严格精排与 MMR 多样性重排。"""

import math
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from app.core.enums import QoSPriority
from app.integrations.model_gateway import (
    ModelGatewayClient,
    ModelGatewayHTTPError,
    ModelGatewayInvalidResponseError,
    ModelGatewayQoSRejectedError,
    ModelGatewayTimeoutError,
)
from app.integrations.qos import compute_rerank_workload
from app.pipelines.contracts import ChunkRecord, QueryPlan, RecallHit
from app.retrieval.text_tokens import compute_lexical_tf, tokenize_text
from app.utils.deadline import RequestDeadline

_DEFAULT_RERANKER_MODEL = "cross-encoder-default"
_HARD_MAX_REMOTE_RERANK_CANDIDATES = 64
_DEFAULT_RERANK_MAX_PAIR_TOKENS = 512
_DEFAULT_RERANK_MAX_QUERY_TOKENS = 128
_SPECIAL_RERANK_TOKENS = 4
_MIN_RERANK_DOC_TOKENS = 64
_TOKEN_ESTIMATE_PATTERN = re.compile(r"[A-Za-z0-9_]+|[\u3400-\u4dbf\u4e00-\u9fff]|[^\sA-Za-z0-9_\u3400-\u4dbf\u4e00-\u9fff]")
_WINDOW_UNIT_PATTERN = re.compile(r"[A-Za-z0-9_](?:[A-Za-z0-9_./-]*[A-Za-z0-9_])?|[\u3400-\u4dbf\u4e00-\u9fff]|[^\sA-Za-z0-9_\u3400-\u4dbf\u4e00-\u9fff]")
_ASCII_PHRASE_PATTERN = re.compile(r"[A-Za-z][A-Za-z0-9_./-]{2,}")
_QUOTED_ENTITY_PATTERN = re.compile(r"《([^《》\n]{2,32})》|“([^“”\n]{2,24})”|\"([^\"\n]{2,24})\"")


class RerankInvalidResponseError(ModelGatewayInvalidResponseError):
    """远端 /v1/rerank 响应违反 A-05 完整性双射、截断 JSON 或有限实数契约异常。"""

    def __init__(self, message: str, *, reason: str = "invalid_response") -> None:
        """保存协议违规描述与结构化原因码。"""
        super().__init__(message, reason=reason)


@dataclass(frozen=True, slots=True)
class RerankWindowSelection:
    """查询锚定连续精排窗口选择结果。"""

    text: str
    window_start: int
    window_end: int
    estimated_tokens: int
    matched_weight: float


@dataclass(frozen=True, slots=True)
class _WindowUnit:
    """正文滑动窗口切分的单个自然词元/标点单元。"""

    text: str
    start: int
    end: int
    tokens: int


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


def _validate_rerank_score(raw_score: Any) -> float:
    """校验单条远端精排分值必须为非布尔有限实数。"""
    if isinstance(raw_score, bool) or not isinstance(raw_score, (int, float)):
        raise RerankInvalidResponseError(f"invalid_response:non_numeric_score:{type(raw_score).__name__}")
    val = float(raw_score)
    if not math.isfinite(val):
        raise RerankInvalidResponseError(f"invalid_response:non_finite_score:{val}")
    return val


def _validate_rerank_index(raw_idx: Any, candidate_count: int) -> int:
    """校验单条远端精排索引必须为落入 ``[0, candidate_count)`` 的严格整数。"""
    if isinstance(raw_idx, bool) or not isinstance(raw_idx, int):
        raise RerankInvalidResponseError(f"invalid_response:invalid_index_type:{type(raw_idx).__name__}")
    if raw_idx < 0 or raw_idx >= candidate_count:
        raise RerankInvalidResponseError(f"invalid_response:out_of_range_index:{raw_idx}")
    return raw_idx


def parse_remote_rerank_scores(response: Any, candidate_count: int) -> dict[int, float]:
    """按 A-05 完整性契约解析 /v1/rerank 响应，强制返回索引构成 ``{0..W-1}`` 精确双射且全为有限实数。"""
    if candidate_count <= 0:
        return {}
    if not isinstance(response, dict):
        raise RerankInvalidResponseError("invalid_response:non_dict_payload")

    index_scores: dict[int, float] = {}
    has_entries_key = "results" in response or "data" in response
    if has_entries_key:
        entries: Any = response.get("results")
        if entries is None and "data" in response:
            entries = response.get("data")
        if not isinstance(entries, list):
            raise RerankInvalidResponseError("invalid_response:entries_not_list")
        for item in entries:
            if not isinstance(item, dict):
                raise RerankInvalidResponseError("invalid_response:entry_not_dict")
            if "index" not in item:
                raise RerankInvalidResponseError("invalid_response:missing_index")
            idx = _validate_rerank_index(item["index"], candidate_count)
            if idx in index_scores:
                raise RerankInvalidResponseError(f"invalid_response:duplicate_index:{idx}")
            raw_score = item["relevance_score"] if ("relevance_score" in item and item["relevance_score"] is not None) else item.get("score")
            index_scores[idx] = _validate_rerank_score(raw_score)
        if len(index_scores) != candidate_count:
            raise RerankInvalidResponseError(
                f"invalid_response:incomplete_indices:expected={candidate_count},actual={len(index_scores)}",
            )
        return index_scores

    if "scores" in response:
        flat_scores = response.get("scores")
        if not isinstance(flat_scores, list):
            raise RerankInvalidResponseError("invalid_response:scores_not_list")
        if len(flat_scores) != candidate_count:
            raise RerankInvalidResponseError(
                f"invalid_response:scores_length_mismatch:expected={candidate_count},actual={len(flat_scores)}",
            )
        for idx, raw_score in enumerate(flat_scores):
            index_scores[idx] = _validate_rerank_score(raw_score)
        return index_scores

    raise RerankInvalidResponseError("invalid_response:missing_results_and_scores")


def estimate_rerank_tokens(text: str) -> int:
    """保守估算精排输入文本子词 Token 数（中日韩表意字计 1、ASCII 片段计 ceil(len/3)、标点符号计 1）。"""
    if not text:
        return 0
    total = 0
    for match in _TOKEN_ESTIMATE_PATTERN.finditer(text):
        token = match.group(0)
        first = token[0]
        if first.isascii() and (first.isalnum() or first == "_"):
            total += (len(token) + 2) // 3
        else:
            total += 1
    return total


def truncate_text_to_token_budget(text: str, max_tokens: int) -> str:
    """在不突破 ``max_tokens`` 估算上限的前提下安全截断文本副本。"""
    cleaned = text.strip()
    if max_tokens <= 0 or not cleaned:
        return ""
    used = 0
    end_pos = 0
    for match in _TOKEN_ESTIMATE_PATTERN.finditer(cleaned):
        token = match.group(0)
        first = token[0]
        is_ascii_word = first.isascii() and (first.isalnum() or first == "_")
        tok_cost = (len(token) + 2) // 3 if is_ascii_word else 1
        if used + tok_cost <= max_tokens:
            used += tok_cost
            end_pos = match.end()
            continue
        if is_ascii_word and used < max_tokens:
            rem_tokens = max_tokens - used
            end_pos = match.start() + rem_tokens * 3
        break
    return cleaned[:end_pos].strip()


def _is_identifier_term(term: str) -> bool:
    """判断词元是否含数字、连字符、斜杠或下划线等高区分度编码特征。"""
    return any(ch.isdigit() or ch in "-/_" for ch in term)


def _split_rerank_prefix_and_body(chunk: ChunkRecord) -> tuple[str, str]:
    """拆分去重后的标题/路径前缀与正文（优先使用 ``raw_text``，严禁修改原 ``ChunkRecord``）。"""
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

    return (" ".join(prefix_parts).strip(), body)


def _segment_window_units(body: str, max_unit_tokens: int) -> list[_WindowUnit]:
    """将正文切分为带精确字符偏移与估算 Token 数的自然单元列表。

    常规词项/短标识符在不超过 ``max_unit_tokens`` 时保持完整以匹配复合编码；超长串（如长 URL/斜杠路径或连续编码串）
    退化为与 ``estimate_rerank_tokens`` 完全同构的词元切分单元，严格保证单单元与任意滑窗均不突破 Token 预算。
    """
    cap = max(1, int(max_unit_tokens))
    slice_tokens = min(cap, 16)
    slice_chars = slice_tokens * 3
    units: list[_WindowUnit] = []
    for match in _WINDOW_UNIT_PATTERN.finditer(body):
        seg = match.group(0)
        seg_start = match.start()
        seg_end = match.end()
        seg_tokens = estimate_rerank_tokens(seg)
        if seg_tokens <= cap:
            units.append(_WindowUnit(text=seg, start=seg_start, end=seg_end, tokens=seg_tokens))
            continue

        # 超长复合串（含 / . - 长路径等）使用与 estimate_rerank_tokens 完全一致的原子切分。
        for atom in _TOKEN_ESTIMATE_PATTERN.finditer(seg):
            atom_text = atom.group(0)
            atom_start = seg_start + atom.start()
            atom_end = seg_start + atom.end()
            atom_tokens = estimate_rerank_tokens(atom_text)
            if atom_tokens <= cap:
                units.append(_WindowUnit(text=atom_text, start=atom_start, end=atom_end, tokens=atom_tokens))
                continue
            # 仅纯 [A-Za-z0-9_]+ 超长串可能超 cap，按 3 字符对齐切分以保持精确可加性。
            cursor = 0
            while cursor < len(atom_text):
                piece = atom_text[cursor : cursor + slice_chars]
                piece_tokens = (len(piece) + 2) // 3
                units.append(
                    _WindowUnit(
                        text=piece,
                        start=atom_start + cursor,
                        end=atom_start + cursor + len(piece),
                        tokens=piece_tokens,
                    ),
                )
                cursor += len(piece)
    return units


def select_query_anchored_rerank_window(
    chunk: ChunkRecord,
    query_plan: QueryPlan,
    candidate_df: Mapping[str, int],
    candidate_count: int,
    doc_token_budget: int,
) -> RerankWindowSelection:
    """在保留标题前缀的前提下，沿正文选择查询词项 IDF+标识符权重最大的连续字符窗口。

    不会修改 ``chunk.raw_text``、``chunk.chunk_text`` 或 ``query_plan.raw_query``。
    """
    effective_doc_budget = max(0, int(doc_token_budget))
    if effective_doc_budget == 0:
        return RerankWindowSelection(
            text="",
            window_start=0,
            window_end=0,
            estimated_tokens=0,
            matched_weight=0.0,
        )
    prefix, body = _split_rerank_prefix_and_body(chunk)
    prefix_budget = effective_doc_budget // 4
    trimmed_prefix = truncate_text_to_token_budget(prefix, prefix_budget) if (prefix and prefix_budget > 0) else ""
    prefix_tokens = estimate_rerank_tokens(trimmed_prefix)
    body_budget = max(0, effective_doc_budget - prefix_tokens)

    if not body or body_budget == 0:
        return RerankWindowSelection(
            text=trimmed_prefix,
            window_start=0,
            window_end=0,
            estimated_tokens=prefix_tokens,
            matched_weight=0.0,
        )

    full_body_tokens = estimate_rerank_tokens(body)
    if full_body_tokens <= body_budget:
        final_text = f"{trimmed_prefix}\n{body}" if trimmed_prefix else body
        return RerankWindowSelection(
            text=final_text,
            window_start=0,
            window_end=len(body),
            estimated_tokens=prefix_tokens + full_body_tokens,
            matched_weight=0.0,
        )

    units = _segment_window_units(body, body_budget)
    if not units:
        return RerankWindowSelection(
            text=trimmed_prefix,
            window_start=0,
            window_end=0,
            estimated_tokens=prefix_tokens,
            matched_weight=0.0,
        )

    query_terms = set(tokenize_text(query_plan.raw_query))
    pool_size = max(1, int(candidate_count))
    term_weights: dict[str, float] = {
        term: 1.0 + math.log((pool_size + 1.0) / (max(0, int(candidate_df.get(term, 0))) + 1.0)) + (1.0 if _is_identifier_term(term) else 0.0)
        for term in query_terms
    }

    unit_matched_terms: list[tuple[str, ...]] = []
    pair_matched_terms: list[tuple[str, ...]] = [()]
    for idx, unit in enumerate(units):
        u_terms = tuple(dict.fromkeys(tok for tok in tokenize_text(unit.text) if tok in term_weights)) if term_weights else ()
        unit_matched_terms.append(u_terms)
        if idx > 0:
            prev = units[idx - 1]
            if term_weights and prev.end == unit.start:
                existing = set(unit_matched_terms[idx - 1]) | set(u_terms)
                boundary_terms = tuple(
                    dict.fromkeys(tok for tok in tokenize_text(f"{prev.text}{unit.text}") if tok in term_weights and tok not in existing),
                )
                pair_matched_terms.append(boundary_terms)
            else:
                pair_matched_terms.append(())

    term_counts: dict[str, int] = {}
    term_last_start: dict[str, int] = {}
    term_last_end: dict[str, int] = {}
    current_weight = 0.0
    window_tokens = 0
    left = 0

    best_weight = 0.0
    best_core_span = math.inf
    best_core_start_char = math.inf
    best_core_l = 0
    best_core_r = 0

    def _add_terms(terms: tuple[str, ...], start_idx: int, end_idx: int) -> None:
        nonlocal current_weight
        for term in terms:
            prev_cnt = term_counts.get(term, 0)
            if prev_cnt == 0:
                current_weight += term_weights[term]
            term_counts[term] = prev_cnt + 1
            term_last_start[term] = start_idx
            term_last_end[term] = end_idx

    def _remove_terms(terms: tuple[str, ...]) -> None:
        nonlocal current_weight
        for term in terms:
            prev_cnt = term_counts.get(term, 0)
            if prev_cnt <= 1:
                term_counts.pop(term, None)
                term_last_start.pop(term, None)
                term_last_end.pop(term, None)
                if prev_cnt == 1:
                    current_weight -= term_weights[term]
            else:
                term_counts[term] = prev_cnt - 1

    for right, unit in enumerate(units):
        window_tokens += unit.tokens
        if right > left and pair_matched_terms[right]:
            _add_terms(pair_matched_terms[right], right - 1, right)
        if unit_matched_terms[right]:
            _add_terms(unit_matched_terms[right], right, right)

        while window_tokens > body_budget and left < right:
            _remove_terms(unit_matched_terms[left])
            if left + 1 <= right and pair_matched_terms[left + 1]:
                _remove_terms(pair_matched_terms[left + 1])
            window_tokens -= units[left].tokens
            left += 1

        if current_weight > 0.0 and current_weight >= best_weight - 1e-12 and term_counts:
            core_l = max(left, min(term_last_start[t] for t in term_counts))
            core_r = min(right, max(term_last_end[t] for t in term_counts))
            core_start_char = float(units[core_l].start)
            core_span = float(units[core_r].end - units[core_l].start)
            is_better = current_weight > best_weight + 1e-12 or (
                abs(current_weight - best_weight) <= 1e-12
                and (core_span < best_core_span or (core_span == best_core_span and core_start_char < best_core_start_char))
            )
            if is_better:
                best_weight = current_weight
                best_core_span = core_span
                best_core_start_char = core_start_char
                best_core_l = core_l
                best_core_r = core_r

    if best_weight <= 0.0:
        win_l = 0
        win_r = 0
        win_tokens = units[0].tokens
        while win_r + 1 < len(units) and win_tokens + units[win_r + 1].tokens <= body_budget:
            win_r += 1
            win_tokens += units[win_r].tokens
    else:
        win_l = best_core_l
        win_r = best_core_r
        win_tokens = sum(u.tokens for u in units[win_l : win_r + 1])
        expanded = True
        while expanded:
            expanded = False
            if win_r + 1 < len(units) and win_tokens + units[win_r + 1].tokens <= body_budget:
                win_r += 1
                win_tokens += units[win_r].tokens
                expanded = True
            if win_l > 0 and win_tokens + units[win_l - 1].tokens <= body_budget:
                win_l -= 1
                win_tokens += units[win_l].tokens
                expanded = True

    c_start = units[win_l].start
    c_end = units[win_r].end
    selected_body = body[c_start:c_end]
    final_text = f"{trimmed_prefix}\n{selected_body}" if trimmed_prefix else selected_body
    return RerankWindowSelection(
        text=final_text,
        window_start=c_start,
        window_end=c_end,
        estimated_tokens=prefix_tokens + win_tokens,
        matched_weight=round(best_weight, 6),
    )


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
    prefix, body = _split_rerank_prefix_and_body(chunk)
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


def compute_global_lexical_interaction_scores(
    query: str,
    hits: Sequence[RecallHit],
) -> list[float]:
    """基于统一分词器在跨库全池范围内计算可比的确定性词法与交互打分（区间 ``[0, 1]``）。

    融合全池文档频率加权词元覆盖率、有序二元组近邻、完整短语命中与标题/路径对齐，
    绝不依赖任何单库局部均值或方差归一化。
    """
    if not hits:
        return []
    cleaned_query = query.strip()
    if not cleaned_query:
        return [0.0 for _ in hits]

    query_lower = cleaned_query.lower()
    query_tokens = tokenize_text(cleaned_query)
    unique_q = list(dict.fromkeys(query_tokens))
    unique_q_set = set(unique_q)

    doc_texts = [_build_rerank_document_text(hit.chunk) for hit in hits]
    doc_tokens_list = [tokenize_text(text) for text in doc_texts]
    doc_token_sets = [set(tokens) for tokens in doc_tokens_list]

    pool_size = len(hits)
    term_weights: dict[str, float] = {}
    if unique_q_set:
        df_pool: dict[str, int] = {}
        for token_set in doc_token_sets:
            for term in unique_q_set & token_set:
                df_pool[term] = df_pool.get(term, 0) + 1
        for term in unique_q_set:
            idf = 1.0 + math.log((pool_size + 1.0) / (df_pool.get(term, 0) + 1.0))
            id_bonus = 0.5 if _is_identifier_term(term) else 0.0
            term_weights[term] = idf + id_bonus
    total_q_weight = sum(term_weights.values())

    scores: list[float] = []
    for hit, doc_text, doc_tokens, doc_token_set in zip(hits, doc_texts, doc_tokens_list, doc_token_sets, strict=True):
        chunk = hit.chunk
        text_lower = doc_text.lower()
        heading_lower = chunk.heading_path.lower()
        title_lower = chunk.doc_title.lower()

        phrase_score = 0.0
        if len(query_lower) >= 2 and (query_lower in text_lower or query_lower in heading_lower or query_lower in title_lower):
            phrase_score = 1.0

        cov_score = 0.0
        if total_q_weight > 0.0:
            matched_weight = sum(term_weights[term] for term in (unique_q_set & doc_token_set))
            cov_score = matched_weight / total_q_weight

        prox_score = _ordered_bigram_proximity_ratio(query_tokens, doc_tokens) if len(query_tokens) >= 2 else cov_score

        title_score = 0.0
        if unique_q_set:
            header_tokens = set(tokenize_text(f"{chunk.doc_title} {chunk.heading_path}"))
            if header_tokens:
                title_score = len(unique_q_set & header_tokens) / len(unique_q_set)

        combined = 0.45 * cov_score + 0.25 * prox_score + 0.15 * phrase_score + 0.15 * title_score
        scores.append(round(min(1.0, max(0.0, combined)), 6))
    return scores


def select_global_rerank_window(
    candidates: Sequence[RecallHit],
    window_size: int,
) -> tuple[list[tuple[int, RecallHit]], list[tuple[int, RecallHit]]]:
    """构造跨库单一全局送审窗口 ``W``：保护修订与受保护项，并允许每个非空库至少 1 条最高分候选进入送审窗。

    仅作用于送审窗口 ``W`` 以避免异库低分被完全遮蔽，严禁在最终 TopK 施加按库强制配额。
    """
    remote_candidates, tail_candidates = _select_rerank_window(candidates, window_size)
    if not tail_candidates or len(remote_candidates) <= 1:
        return remote_candidates, tail_candidates

    kb_counts: dict[str, int] = {}
    for _orig_idx, hit in remote_candidates:
        kb_counts[hit.chunk.kb_id] = kb_counts.get(hit.chunk.kb_id, 0) + 1

    missing_kbs = sorted({hit.chunk.kb_id for _idx, hit in tail_candidates if kb_counts.get(hit.chunk.kb_id, 0) == 0})
    if not missing_kbs:
        return remote_candidates, tail_candidates

    remote_list = list(remote_candidates)
    tail_list = list(tail_candidates)
    for kb_id in missing_kbs:
        tail_pos = next((pos for pos, (_idx, h) in enumerate(tail_list) if h.chunk.kb_id == kb_id), None)
        if tail_pos is None:
            continue
        victim_pos = next(
            (
                pos
                for pos in range(len(remote_list) - 1, -1, -1)
                if not remote_list[pos][1].is_amendment and not remote_list[pos][1].protected and kb_counts.get(remote_list[pos][1].chunk.kb_id, 0) >= 2
            ),
            None,
        )
        if victim_pos is None:
            break
        promoted = tail_list.pop(tail_pos)
        demoted = remote_list[victim_pos]
        remote_list[victim_pos] = promoted
        tail_list.append(demoted)
        kb_counts[demoted[1].chunk.kb_id] -= 1
        kb_counts[promoted[1].chunk.kb_id] = kb_counts.get(promoted[1].chunk.kb_id, 0) + 1

    tail_list.sort(key=lambda item: item[0])
    return remote_list, tail_list


async def rerank_cross_encoder(
    query_plan: QueryPlan | None,
    hits: list[RecallHit],
    *,
    limit: int = 40,
    model_gateway: ModelGatewayClient | None = None,
    reranker_model: str = "",
    request_deadline: RequestDeadline | None = None,
    window_size: int | None = None,
    max_pair_tokens: int = _DEFAULT_RERANK_MAX_PAIR_TOKENS,
    max_query_tokens: int = _DEFAULT_RERANK_MAX_QUERY_TOKENS,
    reserve_delivery_ms: float = 0.0,
    operator_timeout_ms: float | None = None,
    diagnostics_sink: dict[str, Any] | None = None,
    preserve_kb_diversity: bool = False,
) -> list[RecallHit]:
    """执行纯净单调交叉编码器精排（查询锚定选窗、联合 Token 预算、A-05 完整双射校验与截止时间传播）。

    任意远端响应违例、超时或事前准入拒绝均向上抛出，由流水线执行器触发整批原子回退，严禁混排 DBSF 与精排分。
    """
    if limit <= 0 or not hits:
        return []

    candidates = list(hits)
    has_query = query_plan is not None and bool(query_plan.raw_query.strip())
    use_remote = model_gateway is not None and bool(model_gateway.base_url.strip()) and has_query

    # (orig_idx, hit, is_tail, raw_sort_score)
    reranked_entries: list[tuple[int, RecallHit, bool, float]] = []
    if use_remote and model_gateway is not None and query_plan is not None:
        effective_model = reranker_model.strip() or _DEFAULT_RERANKER_MODEL
        requested_window = limit if window_size is None else int(window_size)
        effective_window = min(len(candidates), max(1, requested_window), _HARD_MAX_REMOTE_RERANK_CANDIDATES)
        window_selector = select_global_rerank_window if preserve_kb_diversity else _select_rerank_window
        remote_candidates, tail_candidates = window_selector(candidates, effective_window)

        effective_pair_tokens = max(_MIN_RERANK_DOC_TOKENS + _SPECIAL_RERANK_TOKENS + 1, int(max_pair_tokens))
        query_token_cap = min(
            max(1, int(max_query_tokens)),
            max(1, effective_pair_tokens - _MIN_RERANK_DOC_TOKENS - _SPECIAL_RERANK_TOKENS),
        )
        rerank_query = truncate_text_to_token_budget(query_plan.raw_query, query_token_cap)
        query_tokens = estimate_rerank_tokens(rerank_query)
        doc_token_budget = max(
            _MIN_RERANK_DOC_TOKENS,
            effective_pair_tokens - query_tokens - _SPECIAL_RERANK_TOKENS,
        )

        query_term_set = set(tokenize_text(query_plan.raw_query))
        candidate_df: dict[str, int] = {}
        if query_term_set:
            for _orig_idx, hit in remote_candidates:
                _prefix, body_text = _split_rerank_prefix_and_body(hit.chunk)
                doc_terms = set(tokenize_text(body_text)) & query_term_set
                for term in doc_terms:
                    candidate_df[term] = candidate_df.get(term, 0) + 1

        selections: list[RerankWindowSelection] = [
            select_query_anchored_rerank_window(
                hit.chunk,
                query_plan,
                candidate_df,
                len(remote_candidates),
                doc_token_budget,
            )
            for _orig_idx, hit in remote_candidates
        ]
        pair_token_lengths = [query_tokens + sel.estimated_tokens + _SPECIAL_RERANK_TOKENS for sel in selections]
        workload_bucket, workload_score = compute_rerank_workload(effective_model, pair_token_lengths)

        if diagnostics_sink is not None:
            diagnostics_sink["window_size"] = len(remote_candidates)
            diagnostics_sink["workload_score"] = workload_score
            diagnostics_sink["query_tokens"] = query_tokens
            diagnostics_sink["max_pair_tokens"] = effective_pair_tokens
            diagnostics_sink["windows"] = [
                {
                    "chunk_uid": hit.chunk.chunk_uid,
                    "rerank_window_start": sel.window_start,
                    "rerank_window_end": sel.window_end,
                    "estimated_tokens": sel.estimated_tokens,
                }
                for (_orig_idx, hit), sel in zip(remote_candidates, selections, strict=True)
            ]

        payload: dict[str, Any] = {
            "model": effective_model,
            "query": rerank_query,
            "documents": [sel.text for sel in selections],
            "top_n": len(remote_candidates),
        }
        gw_rerank_timeout_ms = getattr(model_gateway, "rerank_timeout_ms", None)
        timeout_caps_ms: list[float] = []
        if isinstance(gw_rerank_timeout_ms, int) and not isinstance(gw_rerank_timeout_ms, bool) and gw_rerank_timeout_ms > 0:
            timeout_caps_ms.append(float(gw_rerank_timeout_ms))
        if operator_timeout_ms is not None and operator_timeout_ms > 0:
            timeout_caps_ms.append(float(operator_timeout_ms))
        timeout_override = min(timeout_caps_ms) / 1000.0 if timeout_caps_ms else None
        try:
            response = await model_gateway.rerank(
                payload=payload,
                priority=QoSPriority.P0_ONLINE,
                timeout_seconds=timeout_override,
                request_deadline=request_deadline,
                reserve_delivery_ms=reserve_delivery_ms,
                workload_bucket=workload_bucket,
                workload_score=workload_score,
                diagnostics_sink=diagnostics_sink,
            )
        except ModelGatewayInvalidResponseError as exc:
            if diagnostics_sink is not None:
                diagnostics_sink["skip_reason"] = "invalid_response"
            raise RerankInvalidResponseError(str(exc), reason="invalid_response") from exc
        except (ModelGatewayTimeoutError, ModelGatewayQoSRejectedError, ModelGatewayHTTPError):
            raise
        except Exception as exc:
            if diagnostics_sink is not None and not diagnostics_sink.get("skip_reason"):
                diagnostics_sink["skip_reason"] = f"gateway_error:{type(exc).__name__}"
            raise RuntimeError(f"rerank_gateway_failed:{type(exc).__name__}") from exc

        try:
            remote_scores = parse_remote_rerank_scores(response, len(remote_candidates))
        except RerankInvalidResponseError:
            if diagnostics_sink is not None:
                diagnostics_sink["skip_reason"] = "invalid_response"
            raise

        for pos, (orig_idx, hit) in enumerate(remote_candidates):
            updated = _clone_hit(hit)
            raw_score = remote_scores[pos]
            updated.score = raw_score
            updated.channel_scores["cross_encoder"] = raw_score
            reranked_entries.append((orig_idx, updated, False, raw_score))

        min_remote_score = min(remote_scores.values())
        for tail_offset, (orig_idx, hit) in enumerate(tail_candidates, start=1):
            updated = _clone_hit(hit)
            tail_score = min_remote_score - 1e-4 * tail_offset
            updated.score = tail_score
            reranked_entries.append((orig_idx, updated, True, tail_score))
    else:
        for orig_idx, hit in enumerate(candidates):
            updated = _clone_hit(hit)
            raw_score = updated.score
            if query_plan is not None and has_query:
                raw_score = _compute_local_cross_interaction_score(query_plan, hit)
                updated.score = raw_score
                updated.channel_scores["cross_encoder"] = raw_score
            reranked_entries.append((orig_idx, updated, False, raw_score))

    reranked_entries.sort(
        key=lambda entry: (
            not entry[1].is_amendment,
            not entry[1].protected,
            entry[2],
            -entry[3],
            entry[0],
            entry[1].chunk.chunk_uid,
        ),
    )
    trimmed: list[RecallHit] = []
    for rank_idx, (_orig_idx, hit, is_tail, raw_score) in enumerate(reranked_entries[:limit], start=1):
        rounded = round(raw_score, 6)
        hit.score = rounded
        if not is_tail and "cross_encoder" in hit.channel_scores:
            hit.channel_scores["cross_encoder"] = rounded
        hit.rank = rank_idx
        trimmed.append(hit)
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
    "RerankInvalidResponseError",
    "RerankWindowSelection",
    "compute_global_lexical_interaction_scores",
    "estimate_rerank_tokens",
    "extract_high_idf_expansion_terms",
    "parse_remote_rerank_scores",
    "rerank_cross_encoder",
    "rerank_mmr",
    "select_global_rerank_window",
    "select_query_anchored_rerank_window",
    "should_trigger_stat_multihop",
    "truncate_text_to_token_budget",
]
