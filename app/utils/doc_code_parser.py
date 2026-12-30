# -*- coding: utf-8 -*-
# @Time    : 2026-12-29 16:00:00
# @Author  : yangyuexiong
# @File    : doc_code_parser.py
"""跨行业通用标准文号、企业编号与中文红头发文字号解析器（零行业前缀硬编码）。"""

from __future__ import annotations

import bisect
import re
from collections.abc import Collection

_WHITESPACE_PATTERN = re.compile(r"\s+")

_SLASH_CODE_PATTERN = re.compile(
    r"(?<![A-Za-z0-9/])"
    r"(?P<prefix>[A-Za-z]{1,8}/[A-Za-z]{1,8})"
    r"\s*[-—–]?\s*"
    r"(?P<number>\d+(?:\.\d+)*)"
    r"(?:\s*[-—–:]\s*(?P<year>(?:19|20)\d{2}))?"
    r"(?![A-Za-z0-9])",
)

_ALPHA_CODE_PATTERN = re.compile(
    r"(?<![A-Za-z0-9/-])"
    r"(?P<prefix>[A-Za-z]{2,10}(?:-[A-Za-z]{2,10})?)"
    r"(?:\s+|[-—–]\s*)"
    r"(?P<number>\d+(?:\.\d+)*)"
    r"(?:\s*[-—–:]\s*(?P<year>(?:19|20)\d{2}))?"
    r"(?![A-Za-z0-9])",
)

_CN_ISSUANCE_PATTERN = re.compile(
    r"(?P<prefix>[\u4e00-\u9fff]{2,12})"
    r"\s*[〔\[（(【]\s*"
    r"(?P<year>(?:19|20)\d{2})"
    r"\s*[〕\]）)】]\s*第?\s*"
    r"(?P<number>\d+)\s*号",
)

_CN_LEADING_NOISE_PATTERN = re.compile(
    r"^(?:本文件|本办法|本规定|本通知|详见|参见|参照|依据|根据|按照|关于印发|关于发布|印发|发布|转发|替代|代替|废止|修订|修改|引用|查询|查找|检索|查看|见|按)+",
)

_TRAILING_UNIT_OR_MODEL_PATTERN = re.compile(
    r"(?:"
    r"\s*(?:kV|MVA|MW|kW|MHz|GHz|Hz|GB|MB|TB|KB|mm|cm|kg|ms|V|A)(?![A-Za-z0-9])"
    r"|\s*[-—–]\s*[A-Za-z][A-Za-z0-9]*"
    r")",
)

_IMMEDIATE_UNIT_LETTERS_PATTERN = re.compile(
    r"(?:kV|MVA|MW|kW|MHz|GHz|Hz|GB|MB|TB|KB|mm|cm|kg|ms|V|A|s|m)(?![A-Za-z])",
    re.IGNORECASE,
)


def normalize_doc_series_code(prefix: str, number: str) -> str:
    """规范化文档系列编号键：去除空白、前缀转大写并剔除编号首尾多余点号。

    Args:
        prefix: 文档代号前缀（如 ``GB/T``、``SH/T``、``YY/T``、``ISO/IEC``、``企管``）。
        number: 文档主编号及可选分册号（如 ``50001``、``47013.2``、``18``）。

    Returns:
        规范化后的系列编号键（如 ``GB/T_50001``、``NB/T_47013.2``、``国网运检_18``）。
    """
    clean_prefix = (_WHITESPACE_PATTERN.sub("", prefix) if (" " in prefix or "\t" in prefix or "\n" in prefix) else prefix).upper()
    clean_number = (_WHITESPACE_PATTERN.sub("", number) if (" " in number or "\t" in number or "\n" in number) else number).strip(".")
    return f"{clean_prefix}_{clean_number}"


def _has_equipment_or_unit_suffix(text: str, end_pos: int, *, has_year: bool) -> bool:
    """检查编号紧随其后是否为物理量纲单位或设备型号后缀（如 ``kV``、``GB``、``-LW30``）。"""
    if end_pos >= len(text):
        return False
    end_limit = end_pos + 48
    if _IMMEDIATE_UNIT_LETTERS_PATTERN.match(text, end_pos, end_limit):
        return True
    return bool(not has_year and _TRAILING_UNIT_OR_MODEL_PATTERN.match(text, end_pos, end_limit))


def _clean_cn_issuance_prefix(prefix: str, start_pos: int) -> tuple[str, int]:
    """剥离中文红头发文字号前误吞的句首动词/介词（如『依据』『替代』），保留完整发文机关代字。"""
    noise = _CN_LEADING_NOISE_PATTERN.match(prefix)
    if noise is None:
        return prefix, start_pos
    remainder = prefix[noise.end() :]
    if len(remainder) >= 2:
        return remainder, start_pos + noise.end()
    return prefix, start_pos


def iter_universal_doc_series(
    text: str,
    *,
    extra_prefixes: Collection[str] = (),
) -> list[tuple[int, int, str, int | None]]:
    """以行业中立通用语法按出现顺序提取文本中的标准文号、企业编号与红头发文字号。

    支持三类通用语法：
    1. 斜杠限定型编号（如 ``GB/T 50001-2024``、``SH/T 3005-2016``、``YY/T 0287-2017``、``ISO/IEC 27001-2022``）；
    2. 字母/连字符型编号（如 ``GB 26860-2011``、``HJ 2.2-2018``、``CORP-SEC-001-2025``、``RFC 9110``），
       自动排除 ``SF6-252kV-LW30``、``AC 220V``、``CPU 16GB`` 等设备型号与量纲规格；
    3. 中文红头发文字号（如 ``国网运检〔2025〕18号``、``企管[2025]18号``、``卫医发（2023）5号``）。

    Args:
        text: 待解析文本。
        extra_prefixes: 当前知识库已登记的可选额外合法前缀集合（大小写不敏感）。

    Returns:
        按起始字符位置排序、去重重叠跨度后的 ``(start_pos, end_pos, series_key, year)`` 列表。
    """
    if not text:
        return []

    upper_extra: frozenset[str] = (
        frozenset(_WHITESPACE_PATTERN.sub("", str(item)).upper() for item in extra_prefixes if str(item).strip()) if extra_prefixes else frozenset()
    )
    # tuple: (priority, start, end, series_key, year) — priority 2 = slash, 1 = cn/alpha
    candidates: list[tuple[int, int, int, str, int | None]] = []

    for match in _SLASH_CODE_PATTERN.finditer(text):
        prefix = match.group("prefix")
        number = match.group("number")
        year_str = match.group("year")
        if _has_equipment_or_unit_suffix(text, match.end(), has_year=year_str is not None):
            continue
        series_key = normalize_doc_series_code(prefix, number)
        year_val = int(year_str) if year_str is not None else None
        candidates.append((2, match.start(), match.end(), series_key, year_val))

    for match in _ALPHA_CODE_PATTERN.finditer(text):
        prefix = match.group("prefix")
        number = match.group("number")
        year_str = match.group("year")
        has_year = year_str is not None
        upper_prefix = prefix.upper()
        lead_num = number.split(".", 1)[0]
        is_valid = has_year or ("-" in prefix) or (upper_prefix in upper_extra) or (prefix == upper_prefix and len(lead_num) >= 3)
        if not is_valid:
            continue
        if _has_equipment_or_unit_suffix(text, match.end(), has_year=has_year):
            continue
        series_key = normalize_doc_series_code(prefix, number)
        year_val = int(year_str) if year_str is not None else None
        candidates.append((1, match.start(), match.end(), series_key, year_val))

    for match in _CN_ISSUANCE_PATTERN.finditer(text):
        raw_prefix = match.group("prefix")
        clean_prefix, adj_start = _clean_cn_issuance_prefix(raw_prefix, match.start())
        number = match.group("number")
        year_val = int(match.group("year"))
        series_key = normalize_doc_series_code(clean_prefix, number)
        candidates.append((1, adj_start, match.end(), series_key, year_val))

    if not candidates:
        return []

    # 优先保留高优先级（斜杠限定型）与更长跨度，使用有序不交区间二分剔除重叠低优先级命中
    candidates.sort(key=lambda item: (-item[0], -(item[2] - item[1]), item[1]))
    selected: list[tuple[int, int, str, int | None]] = []
    occ_starts: list[int] = []
    occ_ends: list[int] = []
    for _prio, start, end, series_key, year_val in candidates:
        idx = bisect.bisect_right(occ_starts, start)
        if idx > 0 and occ_ends[idx - 1] > start:
            continue
        if idx < len(occ_starts) and occ_starts[idx] < end:
            continue
        occ_starts.insert(idx, start)
        occ_ends.insert(idx, end)
        selected.append((start, end, series_key, year_val))

    selected.sort(key=lambda item: item[0])
    return selected


def extract_primary_doc_series(
    text: str,
    *,
    extra_prefixes: Collection[str] = (),
) -> tuple[str | None, int | None]:
    """提取文本中的主文档系列编号与发布年份（优先返回携带年份的首个命中）。

    Args:
        text: 待解析文档标题或正文文本。
        extra_prefixes: 可选额外合法前缀集合。

    Returns:
        二元组 ``(series_key, year)``；未命中时返回 ``(None, None)``。
    """
    matches = iter_universal_doc_series(text, extra_prefixes=extra_prefixes)
    if not matches:
        return (None, None)
    for _, _, series_key, year_val in matches:
        if year_val is not None:
            return (series_key, year_val)
    _, _, first_series, first_year = matches[0]
    return (first_series, first_year)


__all__ = [
    "extract_primary_doc_series",
    "iter_universal_doc_series",
    "normalize_doc_series_code",
]
