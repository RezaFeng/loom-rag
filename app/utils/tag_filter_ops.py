# -*- coding: utf-8 -*-
# @Time    : 2026-12-29 16:02:00
# @Author  : yangyuexiong
# @File    : tag_filter_ops.py
"""同维度多值 OR、跨维度 AND 布尔标签分面过滤工具。"""

from __future__ import annotations

from collections.abc import Sequence


def _normalize_facet_token(raw: str) -> str:
    """规整单个标签分面词元，消除维度冒号两侧多余空白。"""
    cleaned = str(raw).strip()
    if not cleaned:
        return ""
    if ":" in cleaned:
        dim, val = cleaned.split(":", 1)
        clean_dim = dim.strip()
        clean_val = val.strip()
        if clean_dim and clean_val:
            return f"{clean_dim}:{clean_val}"
        return clean_val or clean_dim
    return cleaned


def group_boolean_tag_filters(tag_filters: Sequence[str]) -> tuple[dict[str, list[str]], list[str]]:
    """将 ``["dim:val", ...]`` 过滤条件按维度分组为布尔筛选结构。

    同一维度下的多个值构成 OR 集合，不同维度之间构成 AND 关系；
    不含冒号的裸标签值收集至 ``bare_tokens`` 列表并保持输入去重顺序。

    Args:
        tag_filters: 原始标签过滤词元序列。

    Returns:
        二元组 ``(grouped_by_dim, bare_tokens)``，其中 ``grouped_by_dim`` 将每个
        ``dim`` 映射到去重保序的 ``["dim:val", ...]`` 列表。
    """
    grouped: dict[str, list[str]] = {}
    bare_tokens: list[str] = []
    seen_bare: set[str] = set()

    for raw in tag_filters:
        cleaned = str(raw).strip()
        if not cleaned:
            continue
        if ":" in cleaned:
            dim, val = cleaned.split(":", 1)
            clean_dim = dim.strip()
            clean_val = val.strip()
            if not clean_dim and clean_val:
                if clean_val not in seen_bare:
                    seen_bare.add(clean_val)
                    bare_tokens.append(clean_val)
                continue
            if not clean_dim or not clean_val:
                continue
            normalized_facet = f"{clean_dim}:{clean_val}"
            bucket = grouped.setdefault(clean_dim, [])
            if normalized_facet not in bucket:
                bucket.append(normalized_facet)
        else:
            if cleaned not in seen_bare:
                seen_bare.add(cleaned)
                bare_tokens.append(cleaned)

    return grouped, bare_tokens


def matches_boolean_tag_filters(chunk_facets: Sequence[str], tag_filters: Sequence[str]) -> bool:
    """判断单条切块/文档的标签分面集合是否满足跨维度 AND、同维度 OR 过滤条件。

    规则：
    - 过滤条件为空时返回 ``True``；
    - 每个维度分组内至少命中一个允许的 ``dim:val``（OR），所有维度分组必须同时满足（AND）；
    - 每个裸标签词元必须精确匹配某分面或以 ``:{bare}`` 结尾（AND）；
    - 传入不存在的标签值将严格返回 ``False``，绝不静默退化。

    Args:
        chunk_facets: 切块或文档当前携带的 ``tag_facets`` 序列。
        tag_filters: 待校验的标签过滤条件序列。

    Returns:
        满足全部布尔过滤条件时返回 ``True``，否则返回 ``False``。
    """
    if not tag_filters:
        return True

    grouped, bare_tokens = group_boolean_tag_filters(tag_filters)
    if not grouped and not bare_tokens:
        # 若调用方传入了非空但格式残缺的过滤值（如 "doc_type:"），绝不静默放行
        has_non_blank = any(str(item).strip() for item in tag_filters)
        return not has_non_blank

    facet_set: set[str] = set()
    for raw_facet in chunk_facets:
        normalized = _normalize_facet_token(raw_facet)
        if normalized:
            facet_set.add(normalized)
        raw_clean = str(raw_facet).strip()
        if raw_clean:
            facet_set.add(raw_clean)

    for allowed_facets in grouped.values():
        if not any(target in facet_set for target in allowed_facets):
            return False

    for bare in bare_tokens:
        suffix = f":{bare}"
        if not any(facet == bare or facet.endswith(suffix) for facet in facet_set):
            return False

    return True


__all__ = [
    "group_boolean_tag_filters",
    "matches_boolean_tag_filters",
]
