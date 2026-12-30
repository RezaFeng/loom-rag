# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:28:00
# @Author  : yangyuexiong
# @File    : query_ops.py
"""在线查询分析与零 LLM 四级意图路由器（100% 行业中立，零硬编码前缀与文档类别触发词）。"""

import re
from collections import OrderedDict
from collections.abc import Iterable, Mapping, Sequence

from app.pipelines.contracts import QueryPlan
from app.utils.doc_code_parser import extract_primary_doc_series, iter_universal_doc_series

_SYNONYM_MATCHER_CACHE_LIMIT = 32

_CLAUSE_PATTERN = re.compile(r"第?\s*(?P<multi>\d+(?:\.\d+)+)\s*条?|第\s*(?P<single>\d+)\s*条")
_YEAR_HINT_PATTERN = re.compile(r"(?:^|[^\d])((?:19|20)\d{2})\s*(?:年|版)")
_SPEC_TAG_PATTERN = re.compile(
    r"\b\d+(?:\.\d+)?\s*(?:TB|GB|MB|KB|ms|mm|cm|kg|Hz|MHz|GHz)\b|\bv\d+(?:\.\d+)*\b",
    re.IGNORECASE,
)

_TABULAR_CUES: tuple[str, ...] = (
    "表格",
    "参数表",
    "对照表",
    "清单",
    "列表",
    "汇总",
    "统计",
    "最大值",
    "最小值",
    "平均值",
    "多少条",
    "有哪些项",
)

_MULTIHOP_CUES: tuple[str, ...] = (
    "为什么",
    "原因",
    "归因",
    "如何导致",
    "关联",
    "依据哪些",
    "对比",
    "差异",
    "区别",
    "影响范围",
)


def route_query_intent(plan: QueryPlan) -> str:
    """基于零 LLM 规则将查询计划分流至四类检索意图。

    Args:
        plan: 查询解析计划。

    Returns:
        四级意图标识之一：``ExactAnchor``、``TabularQuery``、``DeepMultiHop`` 或 ``StandardHybrid``。
    """
    if plan.std_code is not None or plan.clause_no is not None:
        return "ExactAnchor"
    if any(cue in plan.raw_query for cue in _TABULAR_CUES):
        return "TabularQuery"
    if any(cue in plan.raw_query for cue in _MULTIHOP_CUES):
        return "DeepMultiHop"
    return "StandardHybrid"


class CompiledSynonymMatcher:
    """基于最小频次 2-gram 倒排索引的同义词匹配器，严格保持原始词典插入顺序与权重语义。"""

    __slots__ = ("_bigram_index", "_entries", "_single_char_index")

    def __init__(self, synonyms: Mapping[str, Sequence[str]]) -> None:
        """编译同义词映射表为稀有 2-gram 索引与单字索引。"""
        entries: list[tuple[str, tuple[str, ...]]] = []
        bigram_freq: dict[str, int] = {}

        for term, aliases in synonyms.items():
            if not term:
                continue
            entries.append((term, tuple(aliases)))
            if len(term) >= 2:
                for pos in range(len(term) - 1):
                    bg = term[pos : pos + 2]
                    bigram_freq[bg] = bigram_freq.get(bg, 0) + 1

        bigram_index: dict[str, list[tuple[int, str]]] = {}
        single_char_index: dict[str, list[int]] = {}
        for entry_idx, (term, _) in enumerate(entries):
            if len(term) == 1:
                single_char_index.setdefault(term, []).append(entry_idx)
            elif len(term) == 2:
                bigram_index.setdefault(term, []).append((entry_idx, term))
            else:
                rarest_bg = min((term[pos : pos + 2] for pos in range(len(term) - 1)), key=bigram_freq.__getitem__)
                bigram_index.setdefault(rarest_bg, []).append((entry_idx, term))

        self._entries = tuple(entries)
        self._bigram_index = bigram_index
        self._single_char_index = single_char_index

    def expand(self, text: str) -> tuple[list[str], dict[str, float]]:
        """按原词典顺序匹配查询文本中的同义词并返回扩展词列表与权重映射。"""
        if not text or not self._entries:
            return [], {}

        matched_indices: list[int] = []
        if self._single_char_index:
            for ch in set(text):
                bucket = self._single_char_index.get(ch)
                if bucket:
                    matched_indices.extend(bucket)

        if self._bigram_index and len(text) >= 2:
            seen_bigrams = {text[i : i + 2] for i in range(len(text) - 1)}
            for bg in seen_bigrams:
                bigram_bucket = self._bigram_index.get(bg)
                if not bigram_bucket:
                    continue
                for entry_idx, term in bigram_bucket:
                    if len(term) == 2 or term in text:
                        matched_indices.append(entry_idx)

        if not matched_indices:
            return [], {}

        matched_indices.sort()
        expanded_terms: list[str] = []
        seen_expanded: set[str] = set()
        synonym_weights: dict[str, float] = {}
        for entry_idx in matched_indices:
            term, aliases = self._entries[entry_idx]
            for alias in aliases:
                if alias and alias not in seen_expanded and alias != term:
                    seen_expanded.add(alias)
                    expanded_terms.append(alias)
                    synonym_weights[alias] = 0.75
        return expanded_terms, synonym_weights


_synonym_matcher_cache: OrderedDict[int, tuple[Mapping[str, Sequence[str]], int, CompiledSynonymMatcher]] = OrderedDict()


def _get_compiled_synonym_matcher(synonyms: Mapping[str, Sequence[str]]) -> CompiledSynonymMatcher:
    """按同义词映射对象身份缓存编译后的 2-gram 匹配器。"""
    cache_key = id(synonyms)
    cached = _synonym_matcher_cache.get(cache_key)
    current_len = len(synonyms)
    if cached is not None and cached[0] is synonyms and cached[1] == current_len:
        _synonym_matcher_cache.move_to_end(cache_key)
        return cached[2]
    matcher = CompiledSynonymMatcher(synonyms)
    _synonym_matcher_cache[cache_key] = (synonyms, current_len, matcher)
    _synonym_matcher_cache.move_to_end(cache_key)
    while len(_synonym_matcher_cache) > _SYNONYM_MATCHER_CACHE_LIMIT:
        _synonym_matcher_cache.popitem(last=False)
    return matcher


def analyze_query(
    raw_query: str,
    synonyms: dict[str, list[str]] | None = None,
    *,
    known_prefixes: Iterable[str] = (),
    synonym_matcher: CompiledSynonymMatcher | None = None,
) -> QueryPlan:
    """执行在线查询解析：跨行业通用文号/发文字号提取、条款/年份解析、受控同义词扩展与意图路由。

    Args:
        raw_query: 用户原始查询语句。
        synonyms: 租户知识库隔离的同义词映射表。
        known_prefixes: 可选的知识库已登记标准系列前缀集合（用于补充复核无斜杠前缀）。
        synonym_matcher: 可选预编译同义词匹配器，传入时跳过字典级缓存查找。

    Returns:
        填充完毕且已完成意图路由的 ``QueryPlan`` 对象。
    """
    cleaned = raw_query.strip()
    prefix_tuple = tuple(known_prefixes)
    std_code, year = extract_primary_doc_series(cleaned, extra_prefixes=prefix_tuple)

    if year is None:
        year_match = _YEAR_HINT_PATTERN.search(cleaned)
        if year_match is not None:
            year = int(year_match.group(1))

    clause_no: str | None = None
    series_matches = iter_universal_doc_series(cleaned, extra_prefixes=prefix_tuple)
    if series_matches:
        masked_chars = list(cleaned)
        for start, end, _, _ in series_matches:
            for pos in range(start, end):
                masked_chars[pos] = " "
        clause_search_text = "".join(masked_chars)
    else:
        clause_search_text = cleaned
    clause_match = _CLAUSE_PATTERN.search(clause_search_text)
    if clause_match is not None:
        clause_no = clause_match.group("multi") or clause_match.group("single")

    expanded_terms: list[str] = []
    synonym_weights: dict[str, float] = {}
    if synonym_matcher is not None:
        expanded_terms, synonym_weights = synonym_matcher.expand(cleaned)
    elif synonyms:
        matcher = _get_compiled_synonym_matcher(synonyms)
        expanded_terms, synonym_weights = matcher.expand(cleaned)

    detected_tags: list[str] = []
    for spec_match in _SPEC_TAG_PATTERN.finditer(cleaned):
        normalized = re.sub(r"\s+", "", spec_match.group(0))
        if normalized not in detected_tags:
            detected_tags.append(normalized)

    plan = QueryPlan(
        raw_query=cleaned,
        expanded_terms=expanded_terms,
        std_code=std_code,
        clause_no=clause_no,
        year=year,
        detected_tags=detected_tags,
        synonym_weights=synonym_weights,
    )
    plan.intent = route_query_intent(plan)
    return plan


__all__ = [
    "CompiledSynonymMatcher",
    "analyze_query",
    "route_query_intent",
]
