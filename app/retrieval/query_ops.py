# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:28:00
# @Author  : yangyuexiong
# @File    : query_ops.py
"""在线查询分析与零 LLM 四级意图路由器。"""

import re

from app.pipelines.contracts import QueryPlan

_STD_CODE_PATTERN = re.compile(
    r"(?<![A-Za-z0-9/])(?P<prefix>[A-Za-z]{2,8}(?:[/-][A-Za-z]{1,6})?)\s*[-—–]?\s*"
    r"(?P<number>\d+(?:\.\d+)*)(?:\s*[-—–]\s*(?P<year>(?:19|20)\d{2}))?(?![A-Za-z0-9])",
)
_KNOWN_PREFIXES: frozenset[str] = frozenset(
    {
        "ANSI",
        "AQ",
        "AQ/T",
        "ASTM",
        "CORP",
        "GB",
        "GB/T",
        "GB/Z",
        "IEC",
        "IEEE",
        "ISO",
        "ISO/IEC",
        "IT",
        "NIST",
        "POLICY",
        "RFC",
        "SOP",
        "STD",
    },
)
_CLAUSE_PATTERN = re.compile(r"第?\s*(?P<multi>\d+(?:\.\d+)+)\s*条?|第\s*(?P<single>\d+)\s*条")
_YEAR_HINT_PATTERN = re.compile(r"(?:^|[^\d])((?:19|20)\d{2})\s*(?:年|版)")
_SPEC_TAG_PATTERN = re.compile(
    r"\b\d+(?:\.\d+)?\s*(?:TB|GB|MB|KB|ms|mm|cm|kg|Hz|MHz|GHz)\b|\bv\d+(?:\.\d+)*\b",
    re.IGNORECASE,
)

_DOC_TYPE_CUES: tuple[str, ...] = (
    "技术标准",
    "修订单",
    "操作手册",
    "管理制度",
    "检测报告",
    "信息安全",
    "数据合规",
    "质量管理",
    "运维管理",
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


def _extract_query_series(raw_query: str) -> tuple[str | None, int | None]:
    """从查询文本中提取规范化文档系列编号与年份。"""
    for match in _STD_CODE_PATTERN.finditer(raw_query):
        prefix = match.group("prefix")
        number = match.group("number")
        year_str = match.group("year")
        upper_prefix = prefix.upper()
        if upper_prefix not in _KNOWN_PREFIXES and "/" not in upper_prefix and "-" not in upper_prefix and year_str is None:
            continue
        clean_prefix = re.sub(r"\s+", "", upper_prefix)
        clean_number = re.sub(r"\s+", "", number).strip(".")
        std_code = f"{clean_prefix}_{clean_number}"
        year = int(year_str) if year_str is not None else None
        return std_code, year
    return None, None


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
    legacy_subtokens: dict[str, tuple[str, str]] | None = None,
) -> QueryPlan:
    """执行在线查询解析：提取文号/条款/年份、扩展租户同义词、构造历史碎词对并识别标签与意图。

    Args:
        raw_query: 用户原始查询语句。
        synonyms: 租户知识库隔离的同义词映射表。
        legacy_subtokens: 热更新分词词条对应的历史碎词二元组映射。

    Returns:
        填充完毕且已完成意图路由的 ``QueryPlan`` 对象。
    """
    cleaned = raw_query.strip()
    std_code, year = _extract_query_series(cleaned)

    if year is None:
        year_match = _YEAR_HINT_PATTERN.search(cleaned)
        if year_match is not None:
            year = int(year_match.group(1))

    clause_no: str | None = None
    clause_search_text = _STD_CODE_PATTERN.sub(" ", cleaned)
    clause_match = _CLAUSE_PATTERN.search(clause_search_text)
    if clause_match is not None:
        clause_no = clause_match.group("multi") or clause_match.group("single")

    expanded_terms: list[str] = []
    if synonyms:
        for term, aliases in synonyms.items():
            if term and term in cleaned:
                for alias in aliases:
                    if alias and alias not in expanded_terms and alias != term:
                        expanded_terms.append(alias)

    legacy_phrase_pairs: list[tuple[str, str]] = []
    if legacy_subtokens:
        for term, pair in legacy_subtokens.items():
            if term and term in cleaned and pair not in legacy_phrase_pairs:
                legacy_phrase_pairs.append(pair)

    detected_tags: list[str] = []
    for spec_match in _SPEC_TAG_PATTERN.finditer(cleaned):
        normalized = re.sub(r"\s+", "", spec_match.group(0))
        if normalized not in detected_tags:
            detected_tags.append(normalized)
    for cue in _DOC_TYPE_CUES:
        if cue in cleaned and cue not in detected_tags:
            detected_tags.append(cue)

    plan = QueryPlan(
        raw_query=cleaned,
        expanded_terms=expanded_terms,
        legacy_phrase_pairs=legacy_phrase_pairs,
        std_code=std_code,
        clause_no=clause_no,
        year=year,
        detected_tags=detected_tags,
    )
    plan.intent = route_query_intent(plan)
    return plan


__all__ = [
    "analyze_query",
    "route_query_intent",
]
