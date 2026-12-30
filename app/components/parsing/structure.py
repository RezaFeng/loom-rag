# -*- coding: utf-8 -*-
"""表格规范化算子（table.normalize@1.0.0）与文档结构修复算子（structure.repair@1.0.0）。"""

from __future__ import annotations

import re
from collections.abc import Callable, Sequence
from typing import Any

from app.core.custom_exception import CustomException
from app.core.enums import ContentLayer
from app.documents.structure_analyzer import repair_dom_structure
from app.documents.window_runner import split_kv_header_and_detail_grid
from app.pipelines.contracts import DOMNode, UnifiedDOM

_FURNITURE_MAX_CHARS = 60
_DIGIT_NORM_PATTERN = re.compile(r"\d+")
_WHITESPACE_PATTERN = re.compile(r"\s+")
_TOKEN_ESTIMATE_PATTERN = re.compile(r"[\u4e00-\u9fff]|[A-Za-z0-9_./-]+")


def _normalize_furniture_key(text: str) -> str:
    """对短段落文本执行空白折叠与数字归一化以识别跨页重复页眉页脚。"""
    collapsed = _WHITESPACE_PATTERN.sub(" ", text.strip())
    return _DIGIT_NORM_PATTERN.sub("#", collapsed)


def _collect_existing_node_ids(nodes: list[DOMNode]) -> set[str]:
    """遍历收集 DOM 树内已使用的全部节点标识。"""
    ids: set[str] = set()

    def _walk(items: list[DOMNode]) -> None:
        for node in items:
            ids.add(node.node_id)
            if node.children:
                _walk(node.children)

    _walk(nodes)
    return ids


def demote_running_furniture(
    dom: UnifiedDOM,
    *,
    min_repeat_pages: int = 3,
) -> int:
    """将跨多页重复出现的短页眉/页脚正文段落降级至 ``ContentLayer.FURNITURE`` 层。"""
    pages_by_norm: dict[str, set[int]] = {}

    def _scan(nodes: list[DOMNode]) -> None:
        for node in nodes:
            if node.layer == ContentLayer.BODY and node.kind == "paragraph":
                stripped = node.text.strip()
                if stripped:
                    if "\n" not in stripped and len(stripped) <= _FURNITURE_MAX_CHARS:
                        norm = _normalize_furniture_key(stripped)
                        if norm:
                            pages_by_norm.setdefault(norm, set()).add(node.page_no)
                    else:
                        lines = [line.strip() for line in stripped.splitlines() if line.strip()]
                        if lines:
                            for edge_line in (lines[0], lines[-1]):
                                if len(edge_line) <= _FURNITURE_MAX_CHARS:
                                    norm = _normalize_furniture_key(edge_line)
                                    if norm:
                                        pages_by_norm.setdefault(norm, set()).add(node.page_no)
            if node.children:
                _scan(node.children)

    _scan(dom.root_nodes)
    repeating_keys = {key for key, pages in pages_by_norm.items() if len(pages) >= min_repeat_pages}
    if not repeating_keys:
        return 0

    used_ids = _collect_existing_node_ids(dom.root_nodes)
    synth_counter = 1
    demoted_count = 0

    def _next_furniture_id() -> str:
        nonlocal synth_counter
        while f"nf{synth_counter}" in used_ids:
            synth_counter += 1
        candidate = f"nf{synth_counter}"
        used_ids.add(candidate)
        synth_counter += 1
        return candidate

    def _rewrite_list(nodes: list[DOMNode]) -> list[DOMNode]:
        nonlocal demoted_count
        rewritten: list[DOMNode] = []
        for node in nodes:
            if node.children:
                node.children = _rewrite_list(node.children)

            if node.layer == ContentLayer.BODY and node.kind == "paragraph":
                stripped = node.text.strip()
                if stripped and "\n" not in stripped and len(stripped) <= _FURNITURE_MAX_CHARS:
                    if _normalize_furniture_key(stripped) in repeating_keys:
                        node.layer = ContentLayer.FURNITURE
                        demoted_count += 1
                    rewritten.append(node)
                    continue

                if stripped and "\n" in stripped:
                    lines = [line.strip() for line in stripped.splitlines() if line.strip()]
                    leading_furniture: list[str] = []
                    trailing_furniture: list[str] = []

                    while lines and len(lines[0]) <= _FURNITURE_MAX_CHARS and _normalize_furniture_key(lines[0]) in repeating_keys:
                        leading_furniture.append(lines.pop(0))
                    while lines and len(lines[-1]) <= _FURNITURE_MAX_CHARS and _normalize_furniture_key(lines[-1]) in repeating_keys:
                        trailing_furniture.insert(0, lines.pop())

                    if leading_furniture or trailing_furniture:
                        if not lines:
                            node.layer = ContentLayer.FURNITURE
                            demoted_count += len(leading_furniture) + len(trailing_furniture)
                            rewritten.append(node)
                            continue

                        for furn_text in leading_furniture:
                            rewritten.append(
                                DOMNode(
                                    node_id=_next_furniture_id(),
                                    parent_id=node.parent_id,
                                    kind="paragraph",
                                    title="",
                                    text=furn_text,
                                    level=node.level,
                                    layer=ContentLayer.FURNITURE,
                                    page_no=node.page_no,
                                    bbox=list(node.bbox),
                                    precision=node.precision,
                                ),
                            )
                            demoted_count += 1

                        node.text = "\n".join(lines)
                        rewritten.append(node)

                        for furn_text in trailing_furniture:
                            rewritten.append(
                                DOMNode(
                                    node_id=_next_furniture_id(),
                                    parent_id=node.parent_id,
                                    kind="paragraph",
                                    title="",
                                    text=furn_text,
                                    level=node.level,
                                    layer=ContentLayer.FURNITURE,
                                    page_no=node.page_no,
                                    bbox=list(node.bbox),
                                    precision=node.precision,
                                ),
                            )
                            demoted_count += 1
                        continue

            rewritten.append(node)
        return rewritten

    dom.root_nodes = _rewrite_list(dom.root_nodes)
    return demoted_count


def _rows_equal(row_a: Sequence[str], row_b: Sequence[str]) -> bool:
    """判断两行表格单元格内容在去除首尾空白后是否完全一致。"""
    if len(row_a) != len(row_b):
        return False
    return all(a.strip() == b.strip() for a, b in zip(row_a, row_b, strict=True))


def stitch_cross_page_tables(dom: UnifiedDOM) -> int:
    """在相邻连续页间基于 ``TableGrid.append_grid`` 拼接续表并剥离重复表头。"""
    stitched_count = 0

    def _stitch_list(nodes: list[DOMNode]) -> list[DOMNode]:
        nonlocal stitched_count
        result: list[DOMNode] = []
        active_table: DOMNode | None = None
        active_last_page = 0
        active_dirty = False

        def _flush_active_table() -> None:
            nonlocal active_dirty
            if active_dirty and active_table is not None and active_table.table_grid is not None:
                active_table.text = "\n".join(" | ".join(row) for row in active_table.table_grid.to_expanded_rows())
            active_dirty = False

        for node in nodes:
            if node.children:
                node.children = _stitch_list(node.children)

            if node.layer != ContentLayer.BODY:
                result.append(node)
                continue

            if node.kind == "table" and node.table_grid is not None:
                active_grid = active_table.table_grid if active_table is not None else None
                if active_table is not None and active_grid is not None and active_last_page <= node.page_no <= active_last_page + 1:
                    prev_header = active_grid.header_row_expanded()
                    next_header = node.table_grid.header_row_expanded()
                    repeats_header = bool(prev_header and next_header and _rows_equal(prev_header, next_header))
                    is_continuation_title = node.title.strip().startswith("续表")
                    if prev_header and next_header and (is_continuation_title or repeats_header):
                        active_table.table_grid = active_grid.append_grid(
                            node.table_grid,
                            skip_leading_rows=1 if repeats_header else 0,
                            page_no=node.page_no,
                        )
                        active_dirty = True
                        active_last_page = node.page_no
                        stitched_count += 1
                        continue

                _flush_active_table()
                active_table = node
                active_last_page = node.page_no
                result.append(node)
            else:
                _flush_active_table()
                active_table = None
                result.append(node)

        _flush_active_table()
        return result

    dom.root_nodes = _stitch_list(dom.root_nodes)
    return stitched_count


def split_kv_headers_in_dom(dom: UnifiedDOM) -> int:
    """将尚未拆分的顶部 2 列键值表头与多列明细表解耦为 ``kv_header`` 与剩余 ``TableGrid``。"""
    split_count = 0

    def _walk(nodes: list[DOMNode]) -> None:
        nonlocal split_count
        for node in nodes:
            grid = node.table_grid
            if node.kind == "table" and node.kv_header is None and grid is not None:
                kv_header, sliced = split_kv_header_and_detail_grid(grid)
                if kv_header and sliced is not grid:
                    node.kv_header = kv_header
                    node.table_grid = sliced
                    node.text = "\n".join(" | ".join(row) for row in sliced.to_expanded_rows())
                    split_count += 1
            if node.children:
                _walk(node.children)

    _walk(dom.root_nodes)
    return split_count


def drop_empty_tables_in_dom(dom: UnifiedDOM) -> int:
    """清理单元格内容全为空白的无效 ``table`` 节点，返回清理数量。"""
    dropped = 0

    def _filter(nodes: list[DOMNode]) -> list[DOMNode]:
        nonlocal dropped
        kept: list[DOMNode] = []
        for node in nodes:
            if node.children:
                node.children = _filter(node.children)
            if node.kind == "table" and node.layer == ContentLayer.BODY:
                grid = node.table_grid
                has_grid_text = grid is not None and any(cell.text.strip() for cell in grid.cells)
                if not has_grid_text and not node.text.strip() and not node.kv_header:
                    dropped += 1
                    continue
            kept.append(node)
        return kept

    dom.root_nodes = _filter(dom.root_nodes)
    return dropped


def normalize_dom_tables(
    dom: UnifiedDOM,
    *,
    split_kv_headers: bool = True,
    stitch_cross_page_tables_enabled: bool = True,
    drop_empty_tables: bool = False,
) -> dict[str, int]:
    """统一执行 DOM 表格规范化（KV 表头拆分、跨页续表拼接、可选空表清理）。"""
    kv_split_tables = split_kv_headers_in_dom(dom) if split_kv_headers else 0
    stitched_tables = stitch_cross_page_tables(dom) if stitch_cross_page_tables_enabled else 0
    dropped_empty_tables = drop_empty_tables_in_dom(dom) if drop_empty_tables else 0
    return {
        "kv_split_tables": kv_split_tables,
        "stitched_tables": stitched_tables,
        "dropped_empty_tables": dropped_empty_tables,
    }


def normalize_heading_levels(dom: UnifiedDOM) -> int:
    """修复跳级标题（如根节点直接为 level=3 或父子标题跨级跳跃）。"""
    normalized_count = 0

    def _walk(nodes: list[DOMNode], parent_heading_level: int) -> None:
        nonlocal normalized_count
        prev_sibling_level = 0
        for node in nodes:
            if node.kind == "heading":
                if parent_heading_level == 0:
                    if prev_sibling_level == 0:
                        if node.level != 1:
                            node.level = 1
                            normalized_count += 1
                    elif node.level > prev_sibling_level + 1:
                        node.level = prev_sibling_level + 1
                        normalized_count += 1
                    elif node.level < 1:
                        node.level = 1
                        normalized_count += 1
                    prev_sibling_level = node.level
                else:
                    expected_level = parent_heading_level + 1
                    if node.level > expected_level or node.level <= parent_heading_level:
                        node.level = expected_level
                        normalized_count += 1
                if node.children:
                    _walk(node.children, node.level)
            elif node.children:
                _walk(node.children, parent_heading_level)

    _walk(dom.root_nodes, 0)
    return normalized_count


def recompute_body_total_tokens(dom: UnifiedDOM) -> int:
    """仅统计 ``ContentLayer.BODY`` 层节点的 Token 总量并更新 ``UnifiedDOM.total_tokens``。"""
    text_parts: list[str] = []

    def _walk(nodes: list[DOMNode]) -> None:
        for node in nodes:
            if node.layer == ContentLayer.BODY:
                if node.kind == "heading" and node.title.strip():
                    text_parts.append(node.title.strip())
                if node.text.strip():
                    text_parts.append(node.text.strip())
            if node.children:
                _walk(node.children)

    _walk(dom.root_nodes)
    combined = "\n".join(text_parts)
    dom.total_tokens = len(_TOKEN_ESTIMATE_PATTERN.findall(combined))
    return dom.total_tokens


def make_table_normalize_handler() -> Callable[..., Any]:
    """构造 ``table.normalize@1.0.0`` 独立表格规范化算子。"""

    def _handle_table_normalize(
        node_input: UnifiedDOM,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> UnifiedDOM:
        if not isinstance(node_input, UnifiedDOM):
            raise CustomException(
                status_code=500,
                detail="table.normalize@1.0.0 缺少合法的 UnifiedDOM 输入",
                custom_code=50023,
            )
        metrics = normalize_dom_tables(
            node_input,
            split_kv_headers=bool(params.get("split_kv_headers", True)),
            stitch_cross_page_tables_enabled=bool(params.get("stitch_cross_page_tables", True)),
            drop_empty_tables=bool(params.get("drop_empty_tables", False)),
        )
        recompute_body_total_tokens(node_input)
        node_input.metrics["table_normalize"] = dict(metrics)
        context["_table_normalize_metrics"] = dict(metrics)
        return node_input

    return _handle_table_normalize


def make_structure_repair_handler() -> Callable[..., Any]:
    """构造 ``structure.repair@1.0.0`` 文档结构与目录修复算子。"""

    def _handle_structure_repair(
        node_input: UnifiedDOM,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> UnifiedDOM:
        if not isinstance(node_input, UnifiedDOM):
            raise CustomException(
                status_code=500,
                detail="structure.repair@1.0.0 缺少合法的 UnifiedDOM 输入",
                custom_code=50023,
            )

        structure_stats = repair_dom_structure(
            node_input,
            demote_toc_blocks=bool(params.get("demote_toc_blocks", True)),
            veto_pseudo_headings=bool(params.get("veto_pseudo_headings", True)),
            merge_broken_headings=bool(params.get("merge_broken_headings", True)),
            calibrate_outline_from_toc=bool(params.get("calibrate_outline_from_toc", True)),
            demote_leaf_clause_headings=bool(params.get("demote_leaf_clause_headings", True)),
        )

        furniture_demoted = (
            demote_running_furniture(
                node_input,
                min_repeat_pages=int(params.get("furniture_min_repeat_pages", 3)),
            )
            if bool(params.get("demote_running_furniture", True))
            else 0
        )

        normalized_headings = int(structure_stats.get("normalized_headings", 0))
        if bool(params.get("normalize_heading_levels", True)):
            normalized_headings += normalize_heading_levels(node_input)

        recompute_body_total_tokens(node_input)

        repair_metrics: dict[str, int] = {
            "furniture_demoted": furniture_demoted,
            "normalized_headings": normalized_headings,
            "toc_demoted": int(structure_stats.get("toc_demoted", 0)),
            "pseudo_headings_demoted": int(structure_stats.get("pseudo_headings_demoted", 0)),
            "leaf_clauses_demoted": int(structure_stats.get("leaf_clauses_demoted", 0)),
            "broken_headings_merged": int(structure_stats.get("broken_headings_merged", 0)),
            "toc_calibrated_headings": int(structure_stats.get("toc_calibrated_headings", 0)),
        }
        node_input.metrics["repair"] = dict(repair_metrics)
        context["_repair_metrics"] = repair_metrics
        return node_input

    return _handle_structure_repair


__all__ = [
    "demote_running_furniture",
    "drop_empty_tables_in_dom",
    "make_structure_repair_handler",
    "make_table_normalize_handler",
    "normalize_dom_tables",
    "normalize_heading_levels",
    "recompute_body_total_tokens",
    "split_kv_headers_in_dom",
    "stitch_cross_page_tables",
]
