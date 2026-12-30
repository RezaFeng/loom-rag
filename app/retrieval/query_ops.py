# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:28:00
# @Author  : yangyuexiong
# @File    : query_ops.py
"""在线查询分析与零 LLM 四级意图路由器（100% 行业中立，零硬编码前缀与文档类别触发词）。"""

import re
from collections.abc import Iterable

from app.pipelines.contracts import QueryPlan
from app.utils.doc_code_parser import extract_primary_doc_series, iter_universal_doc_series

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


def analyze_query(
    raw_query: str,
    synonyms: dict[str, list[str]] | None = None,
    *,
    known_prefixes: Iterable[str] = (),
) -> QueryPlan:
    """执行在线查询解析：跨行业通用文号/发文字号提取、条款/年份解析、受控同义词扩展与意图路由。

    Args:
        raw_query: 用户原始查询语句。
        synonyms: 租户知识库隔离的同义词映射表。
        known_prefixes: 可选的知识库已登记标准系列前缀集合（用于补充复核无斜杠前缀）。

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
    if synonyms:
        for term, aliases in synonyms.items():
            if term and term in cleaned:
                for alias in aliases:
                    if alias and alias not in expanded_terms and alias != term:
                        expanded_terms.append(alias)
                        synonym_weights[alias] = 0.75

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
    "analyze_query",
    "route_query_intent",
]
