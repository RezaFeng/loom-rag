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
_TABLE_ASCII_TOKEN_PATTERN = re.compile(r"#?\d+(?:\.\d+)*[A-Za-z]*|[A-Za-z][A-Za-z0-9_./-]*")
_TABLE_CJK_RUN_PATTERN = re.compile(r"[\u4e00-\u9fff]+")


def _estimate_table_token_count(text: str) -> int:
    """估算表格文本片段 Token 数（与切块器保持同口径）。"""
    cjk_count = sum(len(m.group(0)) for m in _TABLE_CJK_RUN_PATTERN.finditer(text))
    ascii_count = len(_TABLE_ASCII_TOKEN_PATTERN.findall(text))
    return max(cjk_count + ascii_count, 1)


def _estimate_table_row_tokens(row: Sequence[str]) -> int:
    """估算单行逻辑表格渲染为 Markdown 行后的 Token 成本。"""
    return _estimate_table_token_count(" ".join(str(cell) for cell in row))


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
    banner_title: str = ""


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

    while header_count < capped_max:
        candidate = rows[header_count]
        width = len(candidate)
        row_has_explicit_vmerge = coord_set is not None and any((header_count, col_idx) in coord_set for col_idx in range(width))
        if not accumulated_hspan_cols and not row_has_explicit_vmerge:
            break

        has_sub_header_label = False
        outside_all_merged = True

        for col_idx in range(width):
            cell_val = candidate[col_idx].strip()
            is_vmerge = (coord_set is not None and (header_count, col_idx) in coord_set) or (allow_caret_sentinel and cell_val == CARET_ROWSPAN_SENTINEL)
            if col_idx in accumulated_hspan_cols or row_has_explicit_vmerge:
                if cell_val and not is_vmerge:
                    if not row_has_explicit_vmerge and _PURE_NUMERIC_LIKE_PATTERN.match(cell_val):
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


def _extract_leading_banner_title(header_rows: Sequence[Sequence[str]], num_cols: int) -> tuple[str, int]:
    """检测并剥离前导全宽单值横幅行（避免数十字符横幅重复拼接到每一列列名）。"""
    if len(header_rows) < 2 or num_cols < 2:
        return "", 0
    first_cells = [sanitize_table_cell(header_rows[0][c]) if c < len(header_rows[0]) else "" for c in range(num_cols)]
    if not all(first_cells):
        return "", 0
    distinct_first = set(first_cells)
    if len(distinct_first) != 1:
        return "", 0
    second_distinct = {
        sanitize_table_cell(header_rows[1][c])
        for c in range(num_cols)
        if c < len(header_rows[1]) and sanitize_table_cell(header_rows[1][c]) and sanitize_table_cell(header_rows[1][c]) != CARET_ROWSPAN_SENTINEL
    }
    if len(second_distinct) < 2:
        return "", 0
    return first_cells[0], 1


def _flatten_header_rows(
    header_rows: Sequence[Sequence[str]],
    num_cols: int,
    *,
    vmerge_coords: Collection[tuple[int, int]] | None,
    allow_caret_sentinel: bool = True,
    start_row_idx: int = 0,
) -> list[str]:
    """将单行或多行复合表头展平为单行规范列名（如 ``允许偏差(mm)/立杆``），彻底剔除合并占位符。"""
    coord_set = set(vmerge_coords) if vmerge_coords is not None else None
    flattened: list[str] = []
    for col_idx in range(num_cols):
        segments: list[str] = []
        for row_idx in range(start_row_idx, len(header_rows)):
            row = header_rows[row_idx]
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
    header_rows_slice = padded_rows[:header_row_count]
    banner_title, banner_offset = _extract_leading_banner_title(header_rows_slice, num_cols)
    header_row = _flatten_header_rows(
        header_rows_slice,
        num_cols,
        vmerge_coords=remapped_coords,
        allow_caret_sentinel=use_caret_sentinel,
        start_row_idx=banner_offset,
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
            banner_title=banner_title,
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
        banner_title=banner_title,
    )


def _slice_oversized_rowspan_group(
    grid: LogicalTableGrid,
    group: RowspanGroup,
    max_rows_per_chunk: int,
    *,
    max_tokens_per_chunk: int | None = None,
    row_tokens: Sequence[int] | None = None,
) -> list[list[list[str]]]:
    """当单个顶层合并行组超出 ``max_rows_per_chunk`` 或 Token 预算时，优先沿次级内列边界安全切分前向填充行。"""
    cap = max(1, int(max_rows_per_chunk))
    boundaries = [group.start_row, *group.inner_cut_offsets, group.end_row]
    sub_units: list[tuple[list[list[str]], int]] = []

    def _row_tok(idx: int) -> int:
        if row_tokens is not None and 0 <= idx < len(row_tokens):
            return row_tokens[idx]
        return _estimate_table_row_tokens(grid.logical_rows[idx])

    for idx in range(len(boundaries) - 1):
        seg_start = boundaries[idx]
        seg_end = boundaries[idx + 1]
        seg_rows = grid.logical_rows[seg_start:seg_end]
        seg_toks = [_row_tok(r_i) for r_i in range(seg_start, seg_end)]
        seg_total_tok = sum(seg_toks)
        fits_rows = len(seg_rows) <= cap
        fits_tokens = max_tokens_per_chunk is None or seg_total_tok <= max_tokens_per_chunk
        if fits_rows and fits_tokens:
            sub_units.append((seg_rows, seg_total_tok))
            continue

        unit_rows: list[list[str]] = []
        unit_tok = 0
        for row, r_tok in zip(seg_rows, seg_toks, strict=True):
            exceeds_rows = len(unit_rows) >= cap
            exceeds_tok = max_tokens_per_chunk is not None and unit_rows and (unit_tok + r_tok > max_tokens_per_chunk)
            if exceeds_rows or exceeds_tok:
                sub_units.append((unit_rows, unit_tok))
                unit_rows = [row]
                unit_tok = r_tok
            else:
                unit_rows.append(row)
                unit_tok += r_tok
        if unit_rows:
            sub_units.append((unit_rows, unit_tok))

    batches: list[list[list[str]]] = []
    current: list[list[str]] = []
    current_tok = 0
    for unit_rows, unit_tok in sub_units:
        exceeds_rows = bool(current) and (len(current) + len(unit_rows) > cap)
        exceeds_tok = bool(current) and max_tokens_per_chunk is not None and (current_tok + unit_tok > max_tokens_per_chunk)
        if exceeds_rows or exceeds_tok:
            batches.append(current)
            current = list(unit_rows)
            current_tok = unit_tok
        else:
            current.extend(unit_rows)
            current_tok += unit_tok
    if current:
        batches.append(current)
    return batches


def partition_table_rows_safecut(
    grid: LogicalTableGrid,
    max_rows_per_chunk: int = 12,
    *,
    max_tokens_per_chunk: int | None = None,
    header_tokens: int = 0,
) -> list[list[list[str]]]:
    """按 ``safeCut`` 合并组边界及行数+Token 双预算切分前向填充后的逻辑数据行，防止跨块断裂或巨型宽表撑爆窗口。"""
    if not grid.logical_rows:
        return []

    cap = max(1, int(max_rows_per_chunk))
    row_token_budget: int | None = None
    if max_tokens_per_chunk is not None:
        row_token_budget = max(16, int(max_tokens_per_chunk) - max(0, int(header_tokens)))
    row_tokens = [_estimate_table_row_tokens(row) for row in grid.logical_rows] if row_token_budget is not None else None

    batches: list[list[list[str]]] = []
    current_rows: list[list[str]] = []
    current_tokens = 0

    for group in grid.rowspan_groups:
        group_len = group.end_row - group.start_row
        group_rows = grid.logical_rows[group.start_row : group.end_row]
        group_tokens = sum(row_tokens[group.start_row : group.end_row]) if row_tokens is not None else 0

        exceeds_single_group = group_len > cap or (row_token_budget is not None and group_len > 1 and group_tokens > row_token_budget)
        if exceeds_single_group:
            if current_rows:
                batches.append(current_rows)
                current_rows = []
                current_tokens = 0
            batches.extend(
                _slice_oversized_rowspan_group(
                    grid,
                    group,
                    cap,
                    max_tokens_per_chunk=row_token_budget,
                    row_tokens=row_tokens,
                ),
            )
            continue

        exceeds_batch_rows = bool(current_rows) and (len(current_rows) + group_len > cap)
        exceeds_batch_tokens = bool(current_rows) and row_token_budget is not None and (current_tokens + group_tokens > row_token_budget)
        if exceeds_batch_rows or exceeds_batch_tokens:
            batches.append(current_rows)
            current_rows = list(group_rows)
            current_tokens = group_tokens
        else:
            current_rows.extend(group_rows)
            current_tokens += group_tokens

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
    banner_title: str = "",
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
    kv_line = ""
    if kv_header:
        kv_pairs = [
            f"{sanitize_table_cell(key, escape_pipes=True)}: {sanitize_table_cell(val, escape_pipes=True)}"
            for key, val in kv_header.items()
            if str(key).strip()
        ]
        if kv_pairs:
            kv_line = "表格上下文: " + " | ".join(kv_pairs)
            lines.append(kv_line)

    cleaned_banner = sanitize_table_cell(banner_title, escape_pipes=True) if banner_title else ""
    if cleaned_banner and cleaned_banner not in kv_line:
        lines.append(f"表格标题: {cleaned_banner}")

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
