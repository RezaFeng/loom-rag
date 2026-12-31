# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:28:00
# @Author  : yangyuexiong
# @File    : query_ops.py
"""在线查询分析与零 LLM 三级意图路由器（100% 行业中立，无规则特权锚点通道）。"""

import re

from app.pipelines.contracts import QueryPlan
from app.utils.term_match import term_appears_in_query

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
    """基于零 LLM 规则将查询计划分流至三类检索意图。

    Args:
        plan: 查询解析计划。

    Returns:
        三级意图标识之一：``TabularQuery``、``DeepMultiHop`` 或 ``StandardHybrid``。
    """
    if any(cue in plan.raw_query for cue in _TABULAR_CUES):
        return "TabularQuery"
    if any(cue in plan.raw_query for cue in _MULTIHOP_CUES):
        return "DeepMultiHop"
    return "StandardHybrid"


def analyze_query(
    raw_query: str,
    synonyms: dict[str, list[str]] | None = None,
) -> QueryPlan:
    """执行在线查询解析：大小写不敏感词边界受控同义词扩展与三级意图路由。

    Args:
        raw_query: 用户原始查询语句。
        synonyms: 租户知识库隔离的同义词映射表。

    Returns:
        填充完毕且已完成意图路由的 ``QueryPlan`` 对象。
    """
    cleaned = raw_query.strip()
    cleaned_lower = cleaned.lower()

    expanded_terms: list[str] = []
    synonym_weights: dict[str, float] = {}
    if synonyms:
        for term, aliases in synonyms.items():
            if term and term_appears_in_query(term, cleaned_lower):
                for alias in aliases:
                    if alias and alias not in expanded_terms and alias.lower() != term.strip().lower():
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
        detected_tags=detected_tags,
        synonym_weights=synonym_weights,
    )
    plan.intent = route_query_intent(plan)
    return plan


__all__ = [
    "analyze_query",
    "route_query_intent",
]
