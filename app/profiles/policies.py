# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:27:00
# @Author  : yangyuexiong
# @File    : policies.py
"""通用可插拔发布策略常量与跨文档血缘关系抽取器。"""

import re

from app.core.enums import DocRelationType
from app.pipelines.contracts import ExtractedRelation
from app.utils.doc_code_parser import iter_universal_doc_series, normalize_doc_series_code

POLICY_CURRENT_VERSION = "current-version@1"
POLICY_SOURCE_REQUIRED = "source-required@1"
POLICY_AMENDS_CO_RECALL = "amends-co-recall@1"

_DRAFT_KEYWORDS: tuple[str, ...] = (
    "草案",
    "征求意见稿",
    "送审稿",
)
_DRAFT_ENGLISH_PATTERN = re.compile(r"\bDRAFT\b", re.IGNORECASE)

_CLAUSE_PATTERN = re.compile(r"第?\s*(?P<clause>\d+(?:\.\d+)+)\s*条?|第\s*(?P<single_clause>\d+)\s*条")
_SENTENCE_TOKEN_PATTERN = re.compile(r"[^。；;，,！!？?\n]+")
_HAS_DIGIT_PATTERN = re.compile(r"\d")
_YEAR_HINT_PATTERN = re.compile(r"[〔\[（(]?\s*((?:19|20)\d{2})\s*[〕\]）)年]")

_RELATION_RULES: tuple[tuple[DocRelationType, re.Pattern[str]], ...] = (
    (
        DocRelationType.SUPERSEDES,
        re.compile(r"(?:代替|替代|废止|取代|supersedes?|replaces?)", re.IGNORECASE),
    ),
    (
        DocRelationType.AMENDS,
        re.compile(r"(?:局部修订|修订单|补遗|修改|修订|amends?|addendum)", re.IGNORECASE),
    ),
    (
        DocRelationType.CITES,
        re.compile(r"(?:引用|依据|参照|详见|见|按|cites?|refer(?:s|ence)?\s+to)", re.IGNORECASE),
    ),
)


def normalize_doc_series(prefix: str, number: str) -> str:
    """规范化文档系列编号键，委托跨行业通用文号解析器统一格式化。

    Args:
        prefix: 文档代号前缀（如 ``ISO/IEC``、``GB/T``、``SH/T``、``YY/T``、``CORP-SEC``）。
        number: 文档主编号及可选分册号（如 ``27001.1``、``3005``、``001``）。

    Returns:
        规范化后的文档系列键（如 ``ISO/IEC_27001.1``、``SH/T_3005``、``CORP-SEC_001``）。
    """
    return normalize_doc_series_code(prefix, number)


def _iter_series_matches(text: str) -> list[tuple[int, int, str, int | None]]:
    """从文本中按出现顺序提取所有合法文档系列编号（委托行业中立通用文号语法）。"""
    return iter_universal_doc_series(text)


def extract_doc_series_metadata(text: str) -> tuple[str | None, int | None, bool]:
    """从文本中提取通用文档系列键、年份及草稿态标识。

    支持国际/国家标准（如 ``ISO/IEC 27001-2022``、``GB/T 19001-2016``）、
    企业制度/SOP（如 ``CORP-SEC-001-2025``、``SOP-IT-12-2024``）及中文发文字号
    （如 ``企管〔2025〕18号``），并保留 ``.1/.2`` 分册号。当文本包含
    ``草案``、``征求意见稿``、``送审稿`` 或 ``DRAFT`` 时返回 ``is_draft=True``。

    Args:
        text: 待解析的文档标题或正文文本。

    Returns:
        三元组 ``(std_series_key, std_year, is_draft)``。
    """
    is_draft = any(keyword in text for keyword in _DRAFT_KEYWORDS) or bool(_DRAFT_ENGLISH_PATTERN.search(text))
    if _HAS_DIGIT_PATTERN.search(text) is None:
        return None, None, is_draft

    fallback_series: str | None = None
    fallback_year: int | None = None

    for _, _, series_key, year_val in _iter_series_matches(text):
        if year_val is not None:
            return series_key, year_val, is_draft
        if fallback_series is None:
            fallback_series = series_key

    if fallback_series is not None:
        year_hint = _YEAR_HINT_PATTERN.search(text)
        if year_hint is not None:
            fallback_year = int(year_hint.group(1))
    return fallback_series, fallback_year, is_draft


def _extract_clause_near(sentence: str, start_pos: int) -> str | None:
    """从文档编号之后的邻近文本中提取条款号。"""
    window = sentence[start_pos : start_pos + 32]
    match = _CLAUSE_PATTERN.search(window)
    if match is None:
        return None
    return match.group("clause") or match.group("single_clause")


def extract_document_relations(
    text: str,
    self_series_key: str | None,
    self_year: int | None,
) -> list[ExtractedRelation]:
    """从文档正文中提取跨文档的替代、修订与引用关系边。

    Args:
        text: 文档全文或段落文本。
        self_series_key: 当前文档自身的系列键，用于过滤自指边。
        self_year: 当前文档自身的发布年份。

    Returns:
        去重后的跨文档关系列表。
    """
    relations: list[ExtractedRelation] = []
    seen: set[tuple[DocRelationType, str, int | None, str | None]] = set()

    if _HAS_DIGIT_PATTERN.search(text) is None:
        return relations

    for sentence_match in _SENTENCE_TOKEN_PATTERN.finditer(text):
        clean_sentence = sentence_match.group(0).strip()
        if not clean_sentence or _HAS_DIGIT_PATTERN.search(clean_sentence) is None:
            continue

        matched_rel: DocRelationType | None = None
        rel_pos = -1
        for rel_type, pattern in _RELATION_RULES:
            rel_match = pattern.search(clean_sentence)
            if rel_match is not None:
                matched_rel = rel_type
                rel_pos = rel_match.start()
                break
        if matched_rel is None:
            continue

        for _, end_pos, dst_series, dst_year in _iter_series_matches(clean_sentence):
            if (
                end_pos <= rel_pos
                and matched_rel in (DocRelationType.SUPERSEDES, DocRelationType.AMENDS)
                and dst_series == self_series_key
                and dst_year == self_year
            ):
                continue

            dst_clause = _extract_clause_near(clean_sentence, end_pos)
            if dst_series == self_series_key and dst_year == self_year and dst_clause is None:
                continue

            dedup_key = (matched_rel, dst_series, dst_year, dst_clause)
            if dedup_key in seen:
                continue
            seen.add(dedup_key)
            relations.append(
                ExtractedRelation(
                    rel_type=matched_rel,
                    dst_std_key=dst_series,
                    dst_year=dst_year,
                    dst_clause=dst_clause,
                ),
            )

    return relations


__all__ = [
    "POLICY_AMENDS_CO_RECALL",
    "POLICY_CURRENT_VERSION",
    "POLICY_SOURCE_REQUIRED",
    "extract_doc_series_metadata",
    "extract_document_relations",
    "normalize_doc_series",
]
