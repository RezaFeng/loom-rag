# -*- coding: utf-8 -*-
# @Time    : 2026-12-25 22:00:00
# @Author  : yangyuexiong
# @File    : table_span.py
"""结构化表格跨行合并（rowspan / ``^``）元数据解耦、逻辑前向填充、多级表头展平与 safeCut 分片工具。"""

from __future__ import annotations

import re
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass

CARET_ROWSPAN_SENTINEL = "^"

_MARKDOWN_SEP_CELL_PATTERN = re.compile(r"^:?-{2,}:?$")
_PURE_NUMERIC_LIKE_PATTERN = re.compile(
    r"^[+-]?(?:US\$|HK\$|CNY|RMB|USD|EUR|GBP|￥|¥|\$|€|£)?\s*(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?(?:\s*[%％‰A-Za-z℃℉°/²³]+)?$",
)
_INLINE_WHITESPACE_PATTERN = re.compile(r"[\r\n\t]+")


@dataclass(frozen=True, slots=True)
class RowspanGroup:
    """不可跨块切断的表格纵向合并行组（半开区间 ``[start_row, end_row)``）。"""

    start_row: int
    end_row: int
    inner_cut_offsets: tuple[int, ...] = ()


@dataclass(frozen=True, slots=True)
class LogicalTableGrid:
    """解耦 ``rowspan`` 分组结构与前向填充逻辑值后的规范化表格网格。"""

    header_row: list[str]
    logical_rows: list[list[str]]
    raw_data_rows: list[list[str]]
    num_cols: int
    header_row_count: int
    span_through: tuple[int, ...]
    rowspan_groups: tuple[RowspanGroup, ...]
    merged_col_indices: tuple[int, ...]


def is_markdown_separator_row(row: Sequence[str]) -> bool:
    """判断一行单元格是否全部由 Markdown 表格分隔符（如 ``---``、``:---:``）组成。"""
    if not row:
        return False
    non_empty = [str(cell).strip() for cell in row if str(cell).strip()]
    return bool(non_empty) and all(bool(_MARKDOWN_SEP_CELL_PATTERN.fullmatch(cell)) for cell in non_empty)


def sanitize_table_cell(text: str, *, escape_pipes: bool = False) -> str:
    """清理单元格内的换行制表符，并按需转义管道符以保证 Markdown 表格列对齐。"""
    cleaned = _INLINE_WHITESPACE_PATTERN.sub(" ", str(text)).strip()
    if escape_pipes and "|" in cleaned:
        cleaned = cleaned.replace("|", "｜")
    return cleaned


def count_common_leading_header_rows(
    prev_rows: Sequence[Sequence[str]],
    next_rows: Sequence[Sequence[str]],
    *,
    max_rows: int = 3,
) -> int:
    """计算两张表格的最长公共前导表头行数 ``k in 0..detected_header_rows``（防误吞首行相同数据行）。"""
    if not prev_rows or not next_rows or max_rows <= 0:
        return 0
    # TableGrid.to_expanded_rows() 会将纵向合并表头展开为上下同值单元格，先识别同列重复作为 vmerge_coords
    inferred_vmerge: set[tuple[int, int]] = set()
    scan_rows = min(int(max_rows), len(prev_rows))
    for r_idx in range(1, scan_rows):
        cur_row = prev_rows[r_idx]
        above_row = prev_rows[r_idx - 1]
        for c_idx in range(min(len(cur_row), len(above_row))):
            cur_val = sanitize_table_cell(cur_row[c_idx])
            above_val = sanitize_table_cell(above_row[c_idx])
            if not cur_val or cur_val == CARET_ROWSPAN_SENTINEL or (above_val and cur_val == above_val):
                inferred_vmerge.add((r_idx, c_idx))
    detected_max = _detect_header_row_count(
        prev_rows,
        max_header_rows=int(max_rows),
        explicit_header_rows=None,
        vmerge_coords=inferred_vmerge,
    )
    limit = min(int(max_rows), detected_max, len(prev_rows), len(next_rows))
    matched = 0
    for idx in range(limit):
        left = prev_rows[idx]
        right = next_rows[idx]
        if not left or len(left) != len(right):
            break
        norm_left = [re.sub(r"\s+", " ", sanitize_table_cell(cell)).lower() for cell in left]
        norm_right = [re.sub(r"\s+", " ", sanitize_table_cell(cell)).lower() for cell in right]
        if not any(norm_left) or norm_left != norm_right:
            break
        non_empty = [cell for cell in norm_left if cell]
        if non_empty and all(_PURE_NUMERIC_LIKE_PATTERN.match(cell) for cell in non_empty):
            break
        matched += 1
    return matched


def record_table_page_bbox(meta: dict[str, object], page_no: int, bbox: Sequence[int] | None) -> None:
    """将某页真实表框写入 ``meta['page_bboxes'][str(page_no)]``（同页多段取外接并集框）。"""
    if bbox is None or len(bbox) != 4:
        return
    box = [int(bbox[0]), int(bbox[1]), int(bbox[2]), int(bbox[3])]
    raw_map = meta.get("page_bboxes")
    if not isinstance(raw_map, dict):
        raw_map = {}
        meta["page_bboxes"] = raw_map
    key = str(int(page_no))
    existing = raw_map.get(key)
    if isinstance(existing, (list, tuple)) and len(existing) == 4:
        raw_map[key] = [
            min(int(existing[0]), box[0]),
            min(int(existing[1]), box[1]),
            max(int(existing[2]), box[2]),
            max(int(existing[3]), box[3]),
        ]
    else:
        raw_map[key] = box


def _has_horizontal_colspan(row: Sequence[str]) -> set[int]:
    """检测表头行中因横向合并展开产生的相邻重复非空列名列索引集合。"""
    spanned_cols: set[int] = set()
    width = len(row)
    for col_idx in range(width - 1):
        left = row[col_idx].strip()
        right = row[col_idx + 1].strip()
        if left and left != CARET_ROWSPAN_SENTINEL and left == right:
            spanned_cols.add(col_idx)
            spanned_cols.add(col_idx + 1)
    return spanned_cols


def _detect_header_row_count(
    rows: Sequence[Sequence[str]],
    *,
    max_header_rows: int,
    explicit_header_rows: int | None,
    vmerge_coords: Collection[tuple[int, int]] | None,
    allow_caret_sentinel: bool = True,
) -> int:
    """识别复合多级表头行数（兼顾横向合并父表头与纵向 ``^`` 合并表头列，绝不误吞数据行）。"""
    total_rows = len(rows)
    if total_rows <= 1:
        return total_rows

    capped_max = max(1, min(int(max_header_rows), total_rows - 1))
    if explicit_header_rows is not None:
        return max(1, min(int(explicit_header_rows), capped_max))

    coord_set = set(vmerge_coords) if vmerge_coords is not None else None
    header_count = 1
    accumulated_hspan_cols = _has_horizontal_colspan(rows[0])

    while header_count < capped_max and accumulated_hspan_cols:
        candidate = rows[header_count]
        width = len(candidate)
        has_sub_header_label = False
        outside_all_merged = True

        for col_idx in range(width):
            cell_val = candidate[col_idx].strip()
            is_vmerge = (coord_set is not None and (header_count, col_idx) in coord_set) or (allow_caret_sentinel and cell_val == CARET_ROWSPAN_SENTINEL)
            if col_idx in accumulated_hspan_cols:
                if cell_val and not is_vmerge:
                    if _PURE_NUMERIC_LIKE_PATTERN.match(cell_val):
                        outside_all_merged = False
                        break
                    has_sub_header_label = True
            elif cell_val and not is_vmerge:
                outside_all_merged = False
                break

        if not (has_sub_header_label and outside_all_merged):
            break

        accumulated_hspan_cols = accumulated_hspan_cols | _has_horizontal_colspan(candidate)
        header_count += 1

    return header_count


def _flatten_header_rows(
    header_rows: Sequence[Sequence[str]],
    num_cols: int,
    *,
    vmerge_coords: Collection[tuple[int, int]] | None,
    allow_caret_sentinel: bool = True,
) -> list[str]:
    """将单行或多行复合表头展平为单行规范列名（如 ``允许偏差(mm)/立杆``），彻底剔除合并占位符。"""
    coord_set = set(vmerge_coords) if vmerge_coords is not None else None
    flattened: list[str] = []
    for col_idx in range(num_cols):
        segments: list[str] = []
        for row_idx, row in enumerate(header_rows):
            raw_val = sanitize_table_cell(row[col_idx]) if col_idx < len(row) else ""
            is_vmerge = (coord_set is not None and (row_idx, col_idx) in coord_set) or (allow_caret_sentinel and raw_val == CARET_ROWSPAN_SENTINEL)
            if not raw_val or is_vmerge:
                continue
            if not segments or segments[-1] != raw_val:
                segments.append(raw_val)
        flattened.append("/".join(segments))
    return flattened


def compile_logical_table(
    raw_rows: Sequence[Sequence[str]],
    *,
    max_header_rows: int = 3,
    explicit_header_rows: int | None = None,
    vmerge_coords: Collection[tuple[int, int]] | None = None,
    allow_caret_sentinel: bool | None = None,
) -> LogicalTableGrid | None:
    """将含 ``^`` 续行标记或显式 ``vmerge_coords`` 的二维表编译为逻辑前向填充网格与 ``safeCut`` 行组。

    当显式提供 ``vmerge_coords``（即使为空集合）且未覆盖 ``allow_caret_sentinel`` 时，
    仅将 ``vmerge_coords`` 内的单元格视作纵向合并续行，原样保留普通字符 ``^``。
    """
    filtered_rows: list[list[str]] = []
    orig_to_filtered_row: dict[int, int] = {}

    for orig_idx, row in enumerate(raw_rows):
        if not row:
            continue
        cells = [sanitize_table_cell(str(cell)) for cell in row]
        if not any(cells) or is_markdown_separator_row(cells):
            continue
        orig_to_filtered_row[orig_idx] = len(filtered_rows)
        filtered_rows.append(cells)

    if not filtered_rows:
        return None

    num_cols = max(len(row) for row in filtered_rows)
    if num_cols < 1:
        return None

    padded_rows = [row + [""] * (num_cols - len(row)) for row in filtered_rows]
    remapped_coords: set[tuple[int, int]] | None = None
    if vmerge_coords is not None:
        remapped_coords = {(orig_to_filtered_row[r_idx], c_idx) for r_idx, c_idx in vmerge_coords if r_idx in orig_to_filtered_row and 0 <= c_idx < num_cols}
    use_caret_sentinel = (remapped_coords is None) if allow_caret_sentinel is None else bool(allow_caret_sentinel)

    header_row_count = _detect_header_row_count(
        padded_rows,
        max_header_rows=max_header_rows,
        explicit_header_rows=explicit_header_rows,
        vmerge_coords=remapped_coords,
        allow_caret_sentinel=use_caret_sentinel,
    )
    header_row = _flatten_header_rows(
        padded_rows[:header_row_count],
        num_cols,
        vmerge_coords=remapped_coords,
        allow_caret_sentinel=use_caret_sentinel,
    )
    raw_data_rows = [list(row) for row in padded_rows[header_row_count:]]
    data_count = len(raw_data_rows)

    if data_count == 0:
        return LogicalTableGrid(
            header_row=header_row,
            logical_rows=[],
            raw_data_rows=[],
            num_cols=num_cols,
            header_row_count=header_row_count,
            span_through=(),
            rowspan_groups=(),
            merged_col_indices=(),
        )

    def _is_data_vmerge(data_row_idx: int, col_idx: int) -> bool:
        full_row_idx = data_row_idx + header_row_count
        if remapped_coords is not None and (full_row_idx, col_idx) in remapped_coords:
            return True
        return use_caret_sentinel and raw_data_rows[data_row_idx][col_idx].strip() == CARET_ROWSPAN_SENTINEL

    logical_rows: list[list[str]] = []
    last_anchor_by_col = [""] * num_cols
    merged_cols_set: set[int] = set()
    row_has_any_vmerge: list[bool] = [False] * data_count
    row_has_inner_vmerge: list[bool] = [False] * data_count

    for r_idx in range(data_count):
        logical_row: list[str] = []
        for c_idx in range(num_cols):
            cell_raw = raw_data_rows[r_idx][c_idx].strip()
            if _is_data_vmerge(r_idx, c_idx):
                merged_cols_set.add(c_idx)
                if r_idx > 0:
                    row_has_any_vmerge[r_idx] = True
                    if c_idx >= 1:
                        row_has_inner_vmerge[r_idx] = True
                filled_val = last_anchor_by_col[c_idx]
                logical_row.append(filled_val)
            else:
                last_anchor_by_col[c_idx] = cell_raw
                logical_row.append(cell_raw)
        logical_rows.append(logical_row)

    groups: list[RowspanGroup] = []
    span_through_list = list(range(data_count))
    grp_start = 0

    while grp_start < data_count:
        grp_end = grp_start + 1
        inner_cuts: list[int] = []
        while grp_end < data_count and row_has_any_vmerge[grp_end]:
            if not row_has_inner_vmerge[grp_end]:
                inner_cuts.append(grp_end)
            grp_end += 1
        for member_idx in range(grp_start, grp_end):
            span_through_list[member_idx] = grp_end - 1
        groups.append(
            RowspanGroup(
                start_row=grp_start,
                end_row=grp_end,
                inner_cut_offsets=tuple(inner_cuts),
            ),
        )
        grp_start = grp_end

    return LogicalTableGrid(
        header_row=header_row,
        logical_rows=logical_rows,
        raw_data_rows=raw_data_rows,
        num_cols=num_cols,
        header_row_count=header_row_count,
        span_through=tuple(span_through_list),
        rowspan_groups=tuple(groups),
        merged_col_indices=tuple(sorted(merged_cols_set)),
    )


def _slice_oversized_rowspan_group(
    grid: LogicalTableGrid,
    group: RowspanGroup,
    max_rows_per_chunk: int,
) -> list[list[list[str]]]:
    """当单个顶层合并行组超出 ``max_rows_per_chunk`` 时，优先沿次级内列边界安全切分前向填充行。"""
    cap = max(1, int(max_rows_per_chunk))
    boundaries = [group.start_row, *group.inner_cut_offsets, group.end_row]
    sub_units: list[list[list[str]]] = []

    for idx in range(len(boundaries) - 1):
        seg_start = boundaries[idx]
        seg_end = boundaries[idx + 1]
        seg_rows = grid.logical_rows[seg_start:seg_end]
        if len(seg_rows) <= cap:
            sub_units.append(seg_rows)
        else:
            sub_units.extend(seg_rows[offset : offset + cap] for offset in range(0, len(seg_rows), cap))

    batches: list[list[list[str]]] = []
    current: list[list[str]] = []
    for unit in sub_units:
        if current and len(current) + len(unit) > cap:
            batches.append(current)
            current = list(unit)
        else:
            current.extend(unit)
    if current:
        batches.append(current)
    return batches


def partition_table_rows_safecut(
    grid: LogicalTableGrid,
    max_rows_per_chunk: int = 12,
) -> list[list[list[str]]]:
    """按 ``safeCut`` 合并组边界切分前向填充后的逻辑数据行，防止 ``rowspan`` 跨块断裂或巨型行组撑爆窗口。"""
    if not grid.logical_rows:
        return []

    cap = max(1, int(max_rows_per_chunk))
    batches: list[list[list[str]]] = []
    current_rows: list[list[str]] = []

    for group in grid.rowspan_groups:
        group_len = group.end_row - group.start_row
        group_rows = grid.logical_rows[group.start_row : group.end_row]
        if group_len > cap:
            if current_rows:
                batches.append(current_rows)
                current_rows = []
            batches.extend(_slice_oversized_rowspan_group(grid, group, cap))
            continue

        if current_rows and len(current_rows) + group_len > cap:
            batches.append(current_rows)
            current_rows = list(group_rows)
        else:
            current_rows.extend(group_rows)

    if current_rows:
        batches.append(current_rows)
    return batches


def format_table_str_lines(
    header_row: Sequence[str],
    rows: Sequence[Sequence[str]],
    *,
    row_offset: int = 1,
    allow_caret_sentinel: bool = True,
) -> str:
    """将前向填充后的表格数据行线性化为无管道符的 ``列名=值`` STR 行记录文本。"""
    if not rows:
        return ""

    clean_headers = [sanitize_table_cell(col, escape_pipes=True) or f"列{idx + 1}" for idx, col in enumerate(header_row)]
    lines: list[str] = ["表格行记录:"]
    for idx, row in enumerate(rows, start=max(1, int(row_offset))):
        pairs: list[str] = []
        for col_idx, cell in enumerate(row):
            val = sanitize_table_cell(cell, escape_pipes=True)
            if not val or (allow_caret_sentinel and val == CARET_ROWSPAN_SENTINEL):
                continue
            col_name = clean_headers[col_idx] if col_idx < len(clean_headers) else f"列{col_idx + 1}"
            pairs.append(f"{col_name}={val}")
        if pairs:
            lines.append(f"- 第{idx}行: " + "；".join(pairs))
    return "\n".join(lines) if len(lines) > 1 else ""


def format_table_markdown(
    header_row: Sequence[str],
    rows: Sequence[Sequence[str]],
    *,
    kv_header: Mapping[str, str] | None = None,
    include_str_lines: bool = False,
    row_offset: int = 1,
    allow_caret_sentinel: bool = True,
) -> str:
    """渲染克隆表头与 KV 上下文的 Markdown 表格片段，确保单元格内管道符安全转义并按需保留普通字符 ``^``。"""
    width = max(
        len(header_row),
        *(len(row) for row in rows),
        1,
    )
    padded_header = [sanitize_table_cell(header_row[idx], escape_pipes=True) if idx < len(header_row) else "" for idx in range(width)]
    cleaned_header = ["" if (allow_caret_sentinel and val == CARET_ROWSPAN_SENTINEL) else val for val in padded_header]

    lines: list[str] = []
    if kv_header:
        kv_pairs = [
            f"{sanitize_table_cell(key, escape_pipes=True)}: {sanitize_table_cell(val, escape_pipes=True)}"
            for key, val in kv_header.items()
            if str(key).strip()
        ]
        if kv_pairs:
            lines.append("表格上下文: " + " | ".join(kv_pairs))

    lines.append("| " + " | ".join(cleaned_header) + " |")
    lines.append("| " + " | ".join("---" for _ in range(width)) + " |")

    sanitized_rows: list[list[str]] = []
    last_vals = [""] * width
    for row in rows:
        rendered_cells: list[str] = []
        for col_idx in range(width):
            raw_cell = sanitize_table_cell(row[col_idx], escape_pipes=True) if col_idx < len(row) else ""
            if allow_caret_sentinel and raw_cell == CARET_ROWSPAN_SENTINEL:
                cell_val = last_vals[col_idx]
            else:
                cell_val = raw_cell
                last_vals[col_idx] = cell_val
            rendered_cells.append(cell_val)
        sanitized_rows.append(rendered_cells)
        lines.append("| " + " | ".join(rendered_cells) + " |")

    markdown_block = "\n".join(lines)
    if include_str_lines and sanitized_rows:
        str_block = format_table_str_lines(
            cleaned_header,
            sanitized_rows,
            row_offset=row_offset,
            allow_caret_sentinel=allow_caret_sentinel,
        )
        if str_block:
            return f"{markdown_block}\n\n{str_block}"
    return markdown_block


__all__ = [
    "CARET_ROWSPAN_SENTINEL",
    "LogicalTableGrid",
    "RowspanGroup",
    "compile_logical_table",
    "format_table_markdown",
    "format_table_str_lines",
    "is_markdown_separator_row",
    "partition_table_rows_safecut",
    "sanitize_table_cell",
]
