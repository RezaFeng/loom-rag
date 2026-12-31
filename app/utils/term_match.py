# -*- coding: utf-8 -*-
"""查询词项匹配工具（大小写不敏感 + 纯英文/数字词边界保护）。"""

from __future__ import annotations

import re


def term_appears_in_query(term: str, query_lower: str) -> bool:
    """判断单个词条是否在查询语句中命中（对纯 ASCII 字母数字词条施加词边界保护）。"""
    needle = term.strip().lower()
    if not needle:
        return False
    if needle.isascii() and needle.isalnum():
        return bool(re.search(rf"(?<![a-z0-9]){re.escape(needle)}(?![a-z0-9])", query_lower))
    return needle in query_lower


__all__ = ["term_appears_in_query"]
