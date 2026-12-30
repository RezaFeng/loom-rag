# -*- coding: utf-8 -*-
"""数字 PDF 布局分析与原生增强：XY-Cut 多栏排序、字号/加粗抽取、三线表二阶段检出与 XObject 抽图。"""

from __future__ import annotations

import contextlib
import ctypes
import io
import itertools
import math
import re
import statistics
import warnings
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

import pikepdf
import pypdfium2.raw as pdfium_raw
from loguru import logger

from app.core.enums import BBoxPrecision
from app.utils.html_table import TableCellSpec, TableGrid

FULL_WIDTH_MIN_SPAN = 620
PAGE_CENTER_LEFT = 420
PAGE_CENTER_RIGHT = 580
GUTTER_MIN_WIDTH = 35
GUTTER_SEARCH_LEFT = 220
GUTTER_SEARCH_RIGHT = 780
GUTTER_MIN_SIDE_ITEMS = 3
GUTTER_MAX_CROSSING_RATIO = 0.05

_FORCE_BOLD_FLAG = 0x40000
_BOLD_FONT_NAME_RE = re.compile(
    r"(?:bold|heavy|black|demi|semibold|extrabold|ultrabold|simhei|heiti|fzhei)",
    re.IGNORECASE,
)
_SENTENCE_PUNCT_TOKENS: tuple[str, ...] = ("。", "！", "？", ". ", "! ", "? ")

_DEFAULT_MAX_XOBJECT_IMAGES_PER_PAGE = 16
_DEFAULT_MIN_XOBJECT_DIM_PX = 48
_DEFAULT_MAX_XOBJECT_PIXELS = 25_000_000


@dataclass(frozen=True)
class _IndexedEntry[T]:
    bbox: tuple[int, int, int, int]
    tie_order: int
    seq_index: int
    node: T


def _sanitize_norm_bbox(raw_bbox: Sequence[int]) -> tuple[int, int, int, int]:
    """将输入归一化坐标安全整理为 ``(x0, y0, x1, y1)`` 且保证 ``x0 <= x1, y0 <= y1``。"""
    if len(raw_bbox) != 4:
        return (0, 0, 1000, 1000)
    x0 = max(0, min(1000, int(raw_bbox[0])))
    y0 = max(0, min(1000, int(raw_bbox[1])))
    x1 = max(0, min(1000, int(raw_bbox[2])))
    y1 = max(0, min(1000, int(raw_bbox[3])))
    return (min(x0, x1), min(y0, y1), max(x0, x1), max(y0, y1))


def _is_full_width_entry(bbox: tuple[int, int, int, int]) -> bool:
    """判断元素是否跨越页中心且宽度达到通栏阈值（如通栏标题、通栏表、页眉页脚）。"""
    x0, _y0, x1, _y1 = bbox
    return (x1 - x0) >= FULL_WIDTH_MIN_SPAN and x0 <= PAGE_CENTER_LEFT and x1 >= PAGE_CENTER_RIGHT


def _find_best_vertical_gutter[T](
    items: list[_IndexedEntry[T]],
) -> tuple[int, int, float, list[_IndexedEntry[T]], list[_IndexedEntry[T]], list[_IndexedEntry[T]]] | None:
    """在非通栏带内通过竖向投影寻找最宽且最居中的有效垂直空白槽。"""
    n = len(items)
    if n < GUTTER_MIN_SIDE_ITEMS * 2:
        return None
    max_crossing = max(0, math.ceil(n * GUTTER_MAX_CROSSING_RATIO) - 1)

    diff = [0] * 1002
    region_x0 = 1000
    region_x1 = 0
    for entry in items:
        x0, _y0, x1, _y1 = entry.bbox
        region_x0 = min(region_x0, x0)
        region_x1 = max(region_x1, x1)
        diff[x0] += 1
        diff[min(1001, x1 + 1)] -= 1

    occ = [0] * 1001
    running = 0
    for x in range(1001):
        running += diff[x]
        occ[x] = running

    search_lo = max(GUTTER_SEARCH_LEFT, region_x0 + 1)
    search_hi = min(GUTTER_SEARCH_RIGHT, region_x1 - 1)
    if search_hi - search_lo + 1 < GUTTER_MIN_WIDTH:
        return None

    candidate_spans: list[tuple[int, int]] = []
    in_gap = False
    gap_start = 0
    for x in range(search_lo, search_hi + 1):
        if occ[x] <= max_crossing:
            if not in_gap:
                in_gap = True
                gap_start = x
        elif in_gap:
            in_gap = False
            if (x - gap_start) >= GUTTER_MIN_WIDTH:
                candidate_spans.append((gap_start, x - 1))
    if in_gap and (search_hi - gap_start + 1) >= GUTTER_MIN_WIDTH:
        candidate_spans.append((gap_start, search_hi))

    if not candidate_spans:
        return None

    region_center = (region_x0 + region_x1) / 2.0
    best_result: tuple[int, int, float, list[_IndexedEntry[T]], list[_IndexedEntry[T]], list[_IndexedEntry[T]]] | None = None
    best_score: tuple[int, float] | None = None

    for g_start, g_end in candidate_spans:
        split_x = (g_start + g_end) / 2.0
        left_items: list[_IndexedEntry[T]] = []
        right_items: list[_IndexedEntry[T]] = []
        crossing_items: list[_IndexedEntry[T]] = []
        for entry in items:
            x0, _y0, x1, _y1 = entry.bbox
            if x0 < g_start and x1 > g_end:
                crossing_items.append(entry)
            elif (x0 + x1) / 2.0 <= split_x:
                left_items.append(entry)
            else:
                right_items.append(entry)

        if len(left_items) < GUTTER_MIN_SIDE_ITEMS or len(right_items) < GUTTER_MIN_SIDE_ITEMS:
            continue
        if (len(crossing_items) / n) >= GUTTER_MAX_CROSSING_RATIO:
            continue

        gutter_width = g_end - g_start + 1
        score = (gutter_width, -abs(split_x - region_center))
        if best_score is None or score > best_score:
            best_score = score
            best_result = (g_start, g_end, split_x, left_items, right_items, crossing_items)

    return best_result


def _order_band_xycut[T](
    items: list[_IndexedEntry[T]],
    *,
    depth: int,
    max_depth: int,
) -> list[_IndexedEntry[T]]:
    """对单个非通栏水平带执行有界递归 XY-Cut 排序（最多支持 3 栏）。"""
    if len(items) <= 1 or depth >= max_depth:
        return sorted(items, key=lambda e: (e.bbox[1], e.bbox[0], e.tie_order, e.seq_index))

    gutter = _find_best_vertical_gutter(items)
    if gutter is None:
        return sorted(items, key=lambda e: (e.bbox[1], e.bbox[0], e.tie_order, e.seq_index))

    _g_start, _g_end, _split_x, left_items, right_items, crossing_items = gutter
    if not crossing_items:
        ordered_left = _order_band_xycut(left_items, depth=depth + 1, max_depth=max_depth)
        ordered_right = _order_band_xycut(right_items, depth=depth + 1, max_depth=max_depth)
        return ordered_left + ordered_right

    # 存在少量 (<5%) 跨槽元素时，以跨槽元素为水平分界将上下两段分别递归排栏
    sorted_cross = sorted(crossing_items, key=lambda e: (e.bbox[1], e.bbox[0], e.tie_order, e.seq_index))
    non_cross = left_items + right_items
    result: list[_IndexedEntry[T]] = []
    remaining = list(non_cross)
    for cross in sorted_cross:
        cross_cy = (cross.bbox[1] + cross.bbox[3]) / 2.0
        above: list[_IndexedEntry[T]] = []
        below: list[_IndexedEntry[T]] = []
        for entry in remaining:
            entry_cy = (entry.bbox[1] + entry.bbox[3]) / 2.0
            if entry_cy < cross_cy:
                above.append(entry)
            else:
                below.append(entry)
        if above:
            result.extend(_order_band_xycut(above, depth=depth, max_depth=max_depth))
        result.append(cross)
        remaining = below
    if remaining:
        result.extend(_order_band_xycut(remaining, depth=depth, max_depth=max_depth))
    return result


def order_pdf_entries_xycut[T](
    entries: Sequence[tuple[list[int], int, T]],
    *,
    max_columns: int = 3,
) -> list[T]:
    """使用递归 XY-Cut 算法对 PDF 单页正文元素排序，兼容通栏带与最多 3 栏布局。

    Args:
        entries: ``(bbox_norm, tie_order, node)`` 序列，``bbox_norm`` 为 ``[0, 1000]`` 归一化坐标。
        max_columns: 最大支持栏数（默认 3，对应最大递归深度 2）。

    Returns:
        按自然阅读顺序排列的节点列表。
    """
    if len(entries) <= 1:
        return [entry[2] for entry in entries]

    indexed = [
        _IndexedEntry(
            bbox=_sanitize_norm_bbox(raw_bbox),
            tie_order=int(tie_order),
            seq_index=idx,
            node=node,
        )
        for idx, (raw_bbox, tie_order, node) in enumerate(entries)
    ]

    full_width_items: list[_IndexedEntry[T]] = []
    narrow_items: list[_IndexedEntry[T]] = []
    for entry in indexed:
        if _is_full_width_entry(entry.bbox):
            full_width_items.append(entry)
        else:
            narrow_items.append(entry)

    max_depth = max(0, int(max_columns) - 1)
    if not full_width_items:
        ordered = _order_band_xycut(narrow_items, depth=0, max_depth=max_depth)
        return [entry.node for entry in ordered]

    full_width_items.sort(key=lambda e: (e.bbox[1], e.bbox[0], e.tie_order, e.seq_index))
    ordered_all: list[_IndexedEntry[T]] = []
    remaining = narrow_items
    for fw in full_width_items:
        fw_cy = (fw.bbox[1] + fw.bbox[3]) / 2.0
        above: list[_IndexedEntry[T]] = []
        below: list[_IndexedEntry[T]] = []
        for entry in remaining:
            entry_cy = (entry.bbox[1] + entry.bbox[3]) / 2.0
            if entry_cy < fw_cy:
                above.append(entry)
            else:
                below.append(entry)
        if above:
            ordered_all.extend(_order_band_xycut(above, depth=0, max_depth=max_depth))
        ordered_all.append(fw)
        remaining = below

    if remaining:
        ordered_all.extend(_order_band_xycut(remaining, depth=0, max_depth=max_depth))
    return [entry.node for entry in ordered_all]


# ---------------------------------------------------------------------------
# 数字 PDF 字符级字号与加粗信号抽取（基于 pypdfium2 原生 C API）
# ---------------------------------------------------------------------------


def extract_pdfium_char_style_buckets(
    textpage: Any,
    page_w: float,
    page_h: float,
) -> dict[int, list[tuple[float, float, float, bool]]]:
    """从已打开的 ``pypdfium2`` 文本页单遍采样可见字符的归一化坐标、字号（pt）与加粗标志。

    返回按 ``int(cy_norm) // 16`` 分桶的 ``(cx_norm, cy_norm, font_size_pt, is_bold)`` 映射，
    供行级字号/粗体聚合 O(1) 查询；遇到替身对象或底层异常时安全降级返回空字典。
    """
    if page_w <= 0 or page_h <= 0:
        return {}
    tp_raw = getattr(textpage, "raw", None)
    if tp_raw is None:
        return {}
    try:
        char_count = int(pdfium_raw.FPDFText_CountChars(tp_raw))
    except Exception:  # noqa: BLE001
        return {}
    if char_count <= 0:
        return {}

    has_font_weight = hasattr(pdfium_raw, "FPDFText_GetFontWeight")
    has_font_info = hasattr(pdfium_raw, "FPDFText_GetFontInfo")
    has_font_size = hasattr(pdfium_raw, "FPDFText_GetFontSize")
    if not has_font_size:
        return {}

    buckets: dict[int, list[tuple[float, float, float, bool]]] = {}
    font_name_buf = ctypes.create_string_buffer(128)
    flags_out = ctypes.c_int(0)
    bold_name_cache: dict[str, bool] = {}

    left_c = ctypes.c_double(0.0)
    right_c = ctypes.c_double(0.0)
    bottom_c = ctypes.c_double(0.0)
    top_c = ctypes.c_double(0.0)
    get_unicode = pdfium_raw.FPDFText_GetUnicode
    get_charbox = pdfium_raw.FPDFText_GetCharBox
    get_font_size = pdfium_raw.FPDFText_GetFontSize
    get_font_weight = pdfium_raw.FPDFText_GetFontWeight if has_font_weight else None
    get_font_info = pdfium_raw.FPDFText_GetFontInfo if has_font_info else None

    try:
        for idx in range(char_count):
            codepoint = int(get_unicode(tp_raw, idx))
            if codepoint <= 32:
                continue
            if not get_charbox(tp_raw, idx, ctypes.byref(left_c), ctypes.byref(right_c), ctypes.byref(bottom_c), ctypes.byref(top_c)):
                continue
            cx_norm = ((left_c.value + right_c.value) * 0.5 / page_w) * 1000.0
            cy_norm = ((page_h - (bottom_c.value + top_c.value) * 0.5) / page_h) * 1000.0
            if not (0.0 <= cx_norm <= 1000.0 and 0.0 <= cy_norm <= 1000.0):
                cx_norm = max(0.0, min(1000.0, cx_norm))
                cy_norm = max(0.0, min(1000.0, cy_norm))

            raw_size = float(get_font_size(tp_raw, idx))
            font_size_pt = round(raw_size, 2) if raw_size > 0 else 0.0

            is_bold = False
            if get_font_weight is not None:
                weight = int(get_font_weight(tp_raw, idx))
                if weight >= 600:
                    is_bold = True

            if not is_bold and get_font_info is not None:
                flags_out.value = 0
                copied = int(get_font_info(tp_raw, idx, font_name_buf, 128, ctypes.byref(flags_out)))
                if flags_out.value & _FORCE_BOLD_FLAG:
                    is_bold = True
                elif copied > 1:
                    font_name = font_name_buf.value.decode("utf-8", errors="ignore")
                    if font_name:
                        cached_bold = bold_name_cache.get(font_name)
                        if cached_bold is None:
                            cached_bold = bool(_BOLD_FONT_NAME_RE.search(font_name))
                            bold_name_cache[font_name] = cached_bold
                        is_bold = cached_bold

            bucket_key = int(cy_norm) // 16
            buckets.setdefault(bucket_key, []).append((cx_norm, cy_norm, font_size_pt, is_bold))
    except Exception:  # noqa: BLE001
        return buckets
    return buckets


def resolve_line_font_style(
    bbox_norm: Sequence[int],
    char_buckets: dict[int, list[tuple[float, float, float, bool]]],
) -> tuple[float | None, bool]:
    """根据行级归一化 BBox 从字符分桶中聚合该行的主字号（众数/中位）与加粗标志。"""
    if not char_buckets or len(bbox_norm) != 4:
        return None, False
    x0, y0, x1, y1 = _sanitize_norm_bbox(bbox_norm)
    b_start = max(0, (y0 - 4) // 16)
    b_end = min(63, (y1 + 4) // 16)

    sizes: list[float] = []
    bold_count = 0
    total_count = 0
    for b_key in range(b_start, b_end + 1):
        samples = char_buckets.get(b_key)
        if not samples:
            continue
        for cx, cy, fsize, is_bold in samples:
            if (x0 - 4) <= cx <= (x1 + 4) and (y0 - 4) <= cy <= (y1 + 4):
                total_count += 1
                if fsize > 0:
                    sizes.append(fsize)
                if is_bold:
                    bold_count += 1

    if total_count == 0:
        return None, False

    font_size_pt: float | None = None
    if sizes:
        counts = Counter(sizes)
        top_count = max(counts.values())
        top_sizes = [sz for sz, cnt in counts.items() if cnt == top_count]
        font_size_pt = round(top_sizes[0], 2) if len(top_sizes) == 1 else round(float(statistics.median(sizes)), 2)

    is_bold_line = (bold_count * 2) >= total_count
    return font_size_pt, is_bold_line


# ---------------------------------------------------------------------------
# 数字 PDF 无竖线三线表有界二阶段检出与防误报护栏
# ---------------------------------------------------------------------------


def _bbox_overlap_ratio(
    cand: tuple[float, float, float, float],
    other: tuple[float, float, float, float],
) -> float:
    """计算候选框与另一框的交集面积占候选框面积之比。"""
    cand_area = max(0.0, cand[2] - cand[0]) * max(0.0, cand[3] - cand[1])
    if cand_area <= 1e-6:
        return 0.0
    ix0 = max(cand[0], other[0])
    iy0 = max(cand[1], other[1])
    ix1 = min(cand[2], other[2])
    iy1 = min(cand[3], other[3])
    if ix1 <= ix0 or iy1 <= iy0:
        return 0.0
    return ((ix1 - ix0) * (iy1 - iy0)) / cand_area


def _collect_uncovered_horizontal_rules(
    plumber_page: Any,
    *,
    existing_table_bboxes_pts: Sequence[tuple[float, float, float, float]],
    page_width: float,
) -> list[tuple[float, float, float]]:
    """收集未落入已有线框表内的水平规则线，返回去重后的 ``(x0, x1, y_mid)`` 列表。"""
    min_rule_width = page_width * 0.25
    raw_rules: list[tuple[float, float, float]] = []

    for line in getattr(plumber_page, "lines", None) or ():
        try:
            lx0 = float(line["x0"])
            lx1 = float(line["x1"])
            ltop = float(line["top"])
            lbot = float(line["bottom"])
        except (KeyError, TypeError, ValueError):
            continue
        if abs(lbot - ltop) <= 3.0 and abs(lx1 - lx0) >= min_rule_width:
            raw_rules.append((min(lx0, lx1), max(lx0, lx1), (ltop + lbot) * 0.5))

    for rect in getattr(plumber_page, "rects", None) or ():
        try:
            rx0 = float(rect["x0"])
            rx1 = float(rect["x1"])
            rtop = float(rect["top"])
            rbot = float(rect["bottom"])
        except (KeyError, TypeError, ValueError):
            continue
        if abs(rbot - rtop) <= 3.0 and abs(rx1 - rx0) >= min_rule_width:
            raw_rules.append((min(rx0, rx1), max(rx0, rx1), (rtop + rbot) * 0.5))

    if not raw_rules:
        return []

    raw_rules.sort(key=lambda r: (r[2], r[0]))
    deduped: list[tuple[float, float, float]] = []
    for x0, x1, y_mid in raw_rules:
        cx = (x0 + x1) * 0.5
        if any((tb[0] - 2.0) <= cx <= (tb[2] + 2.0) and (tb[1] - 2.0) <= y_mid <= (tb[3] + 2.0) for tb in existing_table_bboxes_pts):
            continue
        merged = False
        for idx, (ex0, ex1, ey) in enumerate(deduped):
            if abs(y_mid - ey) <= 1.5 and min(x1, ex1) - max(x0, ex0) > 0:
                deduped[idx] = (min(x0, ex0), max(x1, ex1), (y_mid + ey) * 0.5)
                merged = True
                break
        if not merged:
            deduped.append((x0, x1, y_mid))
    return deduped


def _count_rules_covering_bbox(
    bbox_pts: tuple[float, float, float, float],
    rules: Sequence[tuple[float, float, float]],
) -> int:
    """统计落入候选表垂直范围且水平重叠充分的真实水平规则线条数。"""
    tx0, ttop, tx1, tbot = bbox_pts
    t_width = max(1.0, tx1 - tx0)
    matched = 0
    for rx0, rx1, ry in rules:
        if not ((ttop - 6.0) <= ry <= (tbot + 6.0)):
            continue
        overlap_w = min(tx1, rx1) - max(tx0, rx0)
        rule_w = max(1.0, rx1 - rx0)
        if overlap_w >= min(rule_w, t_width) * 0.5:
            matched += 1
    return matched


def _cluster_horizontal_rules(
    rules: Sequence[tuple[float, float, float]],
) -> list[list[tuple[float, float, float]]]:
    """将水平对齐的未覆盖规则线按 x 重叠度分组，返回每组 ``>= 3`` 条线的三线表候选簇。"""
    clusters: list[list[tuple[float, float, float]]] = []
    for rx0, rx1, ry in sorted(rules, key=lambda r: r[2]):
        rw = max(1.0, rx1 - rx0)
        placed = False
        for cluster in clusters:
            cx0 = min(item[0] for item in cluster)
            cx1 = max(item[1] for item in cluster)
            cw = max(1.0, cx1 - cx0)
            overlap = min(rx1, cx1) - max(rx0, cx0)
            if overlap >= min(rw, cw) * 0.7:
                cluster.append((rx0, rx1, ry))
                placed = True
                break
        if not placed:
            clusters.append([(rx0, rx1, ry)])
    return [cluster for cluster in clusters if len(cluster) >= 3]


def _normalize_cell_text(raw_text: str) -> str:
    """折叠单元格内多余换行与空白。"""
    return re.sub(r"\s+", " ", raw_text or "").strip()


def _build_pruned_table_grid_from_plumber(
    table_obj: Any,
    *,
    textpage: Any,
    page_width: float,
    page_height: float,
    page_no: int,
    override_bbox_pts: tuple[float, float, float, float] | None = None,
) -> tuple[TableGrid, tuple[float, float, float, float], list[int]] | None:
    """从 pdfplumber 表格构造 TableGrid 并剔除纯空白间隔行（用于三线表二阶段回退）。"""
    raw_cells = [tuple(float(v) for v in cell) for cell in getattr(table_obj, "cells", []) if isinstance(cell, (tuple, list)) and len(cell) == 4]
    if not raw_cells:
        return None
    xs = sorted({coord for cell in raw_cells for coord in (cell[0], cell[2])})
    ys = sorted({coord for cell in raw_cells for coord in (cell[1], cell[3])})
    if len(xs) < 2 or len(ys) < 2:
        return None

    x_index = {val: idx for idx, val in enumerate(xs)}
    y_index = {val: idx for idx, val in enumerate(ys)}
    num_raw_rows = len(ys) - 1
    num_cols = len(xs) - 1

    raw_specs: list[TableCellSpec] = []
    non_empty_rows: set[int] = set()
    for x0, top, x1, bottom in raw_cells:
        if x0 not in x_index or x1 not in x_index or top not in y_index or bottom not in y_index:
            continue
        c0, c1 = x_index[x0], x_index[x1]
        r0, r1 = y_index[top], y_index[bottom]
        if c1 <= c0 or r1 <= r0:
            continue
        cell_text = ""
        try:
            cell_h = bottom - top
            y_inset = min(2.0, cell_h * 0.18) if cell_h > 4.0 else 0.0
            cell_text = str(
                textpage.get_text_bounded(
                    left=x0,
                    bottom=page_height - (bottom - y_inset),
                    right=x1,
                    top=page_height - (top + y_inset),
                )
                or "",
            )
        except Exception:  # noqa: BLE001
            cell_text = ""
        cleaned = _normalize_cell_text(cell_text)
        if cleaned:
            for r in range(r0, r1):
                non_empty_rows.add(r)
        raw_specs.append(
            TableCellSpec(
                row=r0,
                col=c0,
                row_span=r1 - r0,
                col_span=c1 - c0,
                text=cleaned,
                is_header=r0 == 0,
            ),
        )

    if not raw_specs or not non_empty_rows:
        return None

    # 仅在全部单元格均为单行跨度时安全剔除全空分隔行，避免破坏纵向合并单元格拓扑
    has_rowspan = any(spec.row_span > 1 for spec in raw_specs)
    if not has_rowspan and len(non_empty_rows) < num_raw_rows:
        kept_rows = sorted(non_empty_rows)
        row_remap = {old_r: new_r for new_r, old_r in enumerate(kept_rows)}
        final_specs = [
            TableCellSpec(
                row=row_remap[spec.row],
                col=spec.col,
                row_span=1,
                col_span=spec.col_span,
                text=spec.text,
                is_header=row_remap[spec.row] == 0,
            )
            for spec in raw_specs
            if spec.row in row_remap
        ]
        final_num_rows = len(kept_rows)
    else:
        final_specs = raw_specs
        final_num_rows = num_raw_rows

    if final_num_rows < 2 or num_cols < 2:
        return None

    grid = TableGrid(
        num_rows=final_num_rows,
        num_cols=num_cols,
        cells=tuple(final_specs),
        row_pages=tuple([page_no] * final_num_rows),
    )
    raw_bbox = getattr(table_obj, "bbox", None)
    if isinstance(raw_bbox, (tuple, list)) and len(raw_bbox) == 4:
        bbox_pts = (float(raw_bbox[0]), float(raw_bbox[1]), float(raw_bbox[2]), float(raw_bbox[3]))
    else:
        bbox_pts = (
            min(c[0] for c in raw_cells),
            min(c[1] for c in raw_cells),
            max(c[2] for c in raw_cells),
            max(c[3] for c in raw_cells),
        )
    if override_bbox_pts is not None:
        bbox_pts = (
            min(bbox_pts[0], override_bbox_pts[0]),
            min(bbox_pts[1], override_bbox_pts[1]),
            max(bbox_pts[2], override_bbox_pts[2]),
            max(bbox_pts[3], override_bbox_pts[3]),
        )

    bbox_norm = [
        max(0, min(1000, round(bbox_pts[0] / page_width * 1000.0))),
        max(0, min(1000, round(bbox_pts[1] / page_height * 1000.0))),
        max(0, min(1000, round(bbox_pts[2] / page_width * 1000.0))),
        max(0, min(1000, round(bbox_pts[3] / page_height * 1000.0))),
    ]
    return grid, bbox_pts, bbox_norm


def _validate_three_line_table_candidate(
    grid: TableGrid,
    bbox_pts: tuple[float, float, float, float],
    *,
    uncovered_rules: Sequence[tuple[float, float, float]],
    occupied_bboxes_pts: Sequence[tuple[float, float, float, float]],
) -> bool:
    """三线表二阶段防误报护栏：重叠去重 + 至少 2 条真实横线 + 行列下限 + 非长段落伪表。"""
    if grid.num_rows < 2 or grid.num_cols < 2:
        return False
    if any(_bbox_overlap_ratio(bbox_pts, existing) > 0.3 for existing in occupied_bboxes_pts):
        return False
    if _count_rules_covering_bbox(bbox_pts, uncovered_rules) < 2:
        return False

    non_empty_cells = [cell for cell in grid.cells if cell.text.strip()]
    if len(non_empty_cells) < 3:
        return False

    non_empty_rows = {cell.row for cell in non_empty_cells}
    non_empty_cols = {cell.col for cell in non_empty_cells}
    if len(non_empty_rows) < 2 or len(non_empty_cols) < 2:
        return False

    texts = [cell.text.strip() for cell in non_empty_cells]
    avg_len = sum(len(t) for t in texts) / len(texts)
    if avg_len > 80.0:
        return False

    long_prose_cells = sum(1 for t in texts if len(t) > 60 and any(tok in t for tok in _SENTENCE_PUNCT_TOKENS))
    if (long_prose_cells / len(texts)) > 0.5:
        return False

    # 整行长句与断词伪表检测：防止 vertical_strategy="text" 将双栏长段落从词中切裂成伪列
    cells_by_row: dict[int, list[TableCellSpec]] = {}
    for cell in non_empty_cells:
        cells_by_row.setdefault(cell.row, []).append(cell)

    prose_row_count = 0
    midword_split_count = 0
    for row_cells in cells_by_row.values():
        row_cells.sort(key=lambda c: c.col)
        joined = " ".join(c.text.strip() for c in row_cells)
        if len(joined) > 90 and any(tok in joined for tok in _SENTENCE_PUNCT_TOKENS):
            prose_row_count += 1
        for left_cell, right_cell in itertools.pairwise(row_cells):
            lt = left_cell.text.strip()
            rt = right_cell.text.strip()
            if lt and rt and lt[-1].isascii() and lt[-1].isalpha() and rt[0].isascii() and rt[0].islower():
                midword_split_count += 1

    if prose_row_count > 0 and (prose_row_count / len(cells_by_row)) >= 0.5:
        return False
    return midword_split_count < 2


def extract_pdf_three_line_tables(
    plumber_page: Any,
    *,
    existing_table_bboxes_pts: Sequence[tuple[float, float, float, float]],
    textpage: Any,
    page_width: float,
    page_height: float,
    page_no: int,
) -> list[tuple[TableGrid, list[int]]]:
    """对存在 ``>= 3`` 条未覆盖水平规则线的数字 PDF 页执行有界三线表二阶段回退检出。"""
    if page_width <= 0 or page_height <= 0:
        return []
    uncovered_rules = _collect_uncovered_horizontal_rules(
        plumber_page,
        existing_table_bboxes_pts=existing_table_bboxes_pts,
        page_width=page_width,
    )
    if len(uncovered_rules) < 3:
        return []

    occupied: list[tuple[float, float, float, float]] = list(existing_table_bboxes_pts)
    accepted: list[tuple[TableGrid, list[int]]] = []

    # 2a: 先在整页执行 horizontal_strategy="lines" + vertical_strategy="text"
    try:
        line_guided_tables = plumber_page.find_tables(
            table_settings={
                "vertical_strategy": "text",
                "horizontal_strategy": "lines",
                "snap_y_tolerance": 4,
                "intersection_y_tolerance": 5,
            },
        )
    except Exception as exc:  # noqa: BLE001
        logger.debug("pdfplumber 三线表 lines 回退第 {} 页失败: {}", page_no, exc)
        line_guided_tables = []

    for table_obj in line_guided_tables:
        built = _build_pruned_table_grid_from_plumber(
            table_obj,
            textpage=textpage,
            page_width=page_width,
            page_height=page_height,
            page_no=page_no,
        )
        if built is None:
            continue
        grid, bbox_pts, bbox_norm = built
        if _validate_three_line_table_candidate(
            grid,
            bbox_pts,
            uncovered_rules=uncovered_rules,
            occupied_bboxes_pts=occupied,
        ):
            occupied.append(bbox_pts)
            accepted.append((grid, bbox_norm))

    # 2b: 对未被覆盖的 >=3 条对齐横线簇（经典顶/表头/底三线表，数据行间无横线且留白大于容差），
    # 严格限定在规则线簇裁剪框内执行文本列对齐抽取
    remaining_rules = [
        rule
        for rule in uncovered_rules
        if not any((tb[0] - 2.0) <= ((rule[0] + rule[1]) * 0.5) <= (tb[2] + 2.0) and (tb[1] - 4.0) <= rule[2] <= (tb[3] + 4.0) for tb in occupied)
    ]
    for cluster in _cluster_horizontal_rules(remaining_rules):
        cx0 = max(0.0, min(r[0] for r in cluster) - 2.0)
        cx1 = min(page_width, max(r[1] for r in cluster) + 2.0)
        cy_top = max(0.0, min(r[2] for r in cluster) - 2.0)
        cy_bot = min(page_height, max(r[2] for r in cluster) + 2.0)
        if cx1 - cx0 < page_width * 0.25 or cy_bot - cy_top < 12.0:
            continue
        cluster_bbox = (cx0, cy_top, cx1, cy_bot)
        if any(_bbox_overlap_ratio(cluster_bbox, ex) > 0.3 for ex in occupied):
            continue
        try:
            cropped = plumber_page.within_bbox(cluster_bbox)
            crop_tables = cropped.find_tables(
                table_settings={
                    "vertical_strategy": "text",
                    "horizontal_strategy": "text",
                    "min_words_vertical": 2,
                    "min_words_horizontal": 1,
                    "snap_y_tolerance": 4,
                    "intersection_y_tolerance": 5,
                },
            )
        except Exception as exc:  # noqa: BLE001
            logger.debug("pdfplumber 三线表簇裁剪回退第 {} 页失败: {}", page_no, exc)
            continue

        for table_obj in crop_tables:
            built = _build_pruned_table_grid_from_plumber(
                table_obj,
                textpage=textpage,
                page_width=page_width,
                page_height=page_height,
                page_no=page_no,
                override_bbox_pts=cluster_bbox,
            )
            if built is None:
                continue
            grid, bbox_pts, bbox_norm = built
            if _validate_three_line_table_candidate(
                grid,
                bbox_pts,
                uncovered_rules=cluster,
                occupied_bboxes_pts=occupied,
            ):
                occupied.append(bbox_pts)
                accepted.append((grid, bbox_norm))

    return accepted


# ---------------------------------------------------------------------------
# 数字 PDF 内嵌 XObject 图片抽取
# ---------------------------------------------------------------------------


def _match_plumber_image_bbox(
    *,
    xobj_name: str,
    width: int,
    height: int,
    plumber_images: Sequence[dict[str, Any]],
    used_indices: set[int],
    page_width: float,
    page_height: float,
) -> tuple[list[int] | None, BBoxPrecision]:
    """按 XObject 名称、原始像素尺寸、宽高比与顺序匹配 pdfplumber 图像归一化 BBox。"""
    if not plumber_images or page_width <= 0 or page_height <= 0:
        return None, BBoxPrecision.PAGE_ANCHOR

    clean_name = xobj_name.lstrip("/")
    matched_idx: int | None = None

    # 1) 精确 XObject 名称匹配
    for idx, im in enumerate(plumber_images):
        if idx in used_indices:
            continue
        im_name = str(im.get("name") or "").lstrip("/")
        if clean_name and im_name == clean_name:
            matched_idx = idx
            break

    # 2) 精确 srcsize 像素尺寸匹配
    if matched_idx is None:
        for idx, im in enumerate(plumber_images):
            if idx in used_indices:
                continue
            srcsize = im.get("srcsize")
            if isinstance(srcsize, (tuple, list)) and len(srcsize) == 2 and int(srcsize[0]) == width and int(srcsize[1]) == height:
                matched_idx = idx
                break

    # 3) 宽高比近似匹配
    if matched_idx is None and height > 0:
        target_ratio = width / float(height)
        best_diff = 0.2
        for idx, im in enumerate(plumber_images):
            if idx in used_indices:
                continue
            pw = float(im.get("width") or 0.0)
            ph = float(im.get("height") or 0.0)
            if pw > 0 and ph > 0:
                diff = abs((pw / ph) - target_ratio)
                if diff <= best_diff:
                    best_diff = diff
                    matched_idx = idx

    # 4) 顺序回退
    if matched_idx is None:
        for idx in range(len(plumber_images)):
            if idx not in used_indices:
                matched_idx = idx
                break

    if matched_idx is None:
        return None, BBoxPrecision.PAGE_ANCHOR

    used_indices.add(matched_idx)
    im = plumber_images[matched_idx]
    try:
        x0 = float(im["x0"])
        top = float(im["top"])
        x1 = float(im["x1"])
        bottom = float(im["bottom"])
    except (KeyError, TypeError, ValueError):
        return None, BBoxPrecision.PAGE_ANCHOR

    nx0 = max(0, min(1000, round((x0 / page_width) * 1000.0)))
    ny0 = max(0, min(1000, round((top / page_height) * 1000.0)))
    nx1 = max(0, min(1000, round((x1 / page_width) * 1000.0)))
    ny1 = max(0, min(1000, round((bottom / page_height) * 1000.0)))
    bbox_norm = [min(nx0, nx1), min(ny0, ny1), max(nx0, nx1), max(ny0, ny1)]
    return bbox_norm, BBoxPrecision.EXACT_ELEMENT


def extract_pdf_page_embedded_images(
    pikepdf_page: Any,
    *,
    plumber_images: Sequence[dict[str, Any]] | None,
    page_width: float,
    page_height: float,
    max_images: int = _DEFAULT_MAX_XOBJECT_IMAGES_PER_PAGE,
    min_dim_px: int = _DEFAULT_MIN_XOBJECT_DIM_PX,
    max_pixels: int = _DEFAULT_MAX_XOBJECT_PIXELS,
) -> list[tuple[bytes, list[int] | None, BBoxPrecision, dict[str, Any]]]:
    """从非扫描数字 PDF 单页提取合法内嵌图像 XObject 并编码为 PNG 字节流。

    跳过软蒙版、1px 装饰条、小于 ``48x48`` px 或超过 2500 万像素的图像，单页上限 16 张。
    """
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecationWarning)
        try:
            raw_images = dict(pikepdf_page.images.items())
        except Exception:  # noqa: BLE001
            return []

    if not raw_images:
        return []

    # 收集被引用为软蒙版/遮罩的对象，避免将蒙版流当作内容插图抽取
    mask_objgens: set[tuple[int, int]] = set()
    for raw_obj in raw_images.values():
        for mask_key in ("/SMask", "/Mask"):
            mask_ref = raw_obj.get(mask_key)
            if mask_ref is not None:
                objgen = getattr(mask_ref, "objgen", None)
                if isinstance(objgen, tuple) and objgen != (0, 0):
                    mask_objgens.add(objgen)

    plumber_list = list(plumber_images) if plumber_images else []
    used_plumber_indices: set[int] = set()
    results: list[tuple[bytes, list[int] | None, BBoxPrecision, dict[str, Any]]] = []

    for xobj_name, raw_obj in raw_images.items():
        if len(results) >= max_images:
            break
        try:
            objgen = getattr(raw_obj, "objgen", None)
            if isinstance(objgen, tuple) and objgen in mask_objgens:
                continue
            if bool(raw_obj.get("/ImageMask", False)):
                continue
            declared_w = int(raw_obj.get("/Width", 0) or 0)
            declared_h = int(raw_obj.get("/Height", 0) or 0)
            if declared_w < min_dim_px or declared_h < min_dim_px:
                continue
            if declared_w * declared_h > max_pixels:
                continue

            pdf_img = pikepdf.PdfImage(raw_obj)
            pil_img = pdf_img.as_pil_image()
            try:
                img_w, img_h = pil_img.size
                if img_w < min_dim_px or img_h < min_dim_px or (img_w * img_h) > max_pixels:
                    continue
                if pil_img.mode not in ("RGB", "RGBA", "L"):
                    pil_img = pil_img.convert("RGB")
                buf = io.BytesIO()
                pil_img.save(buf, format="PNG")
                png_bytes = buf.getvalue()
            finally:
                with contextlib.suppress(Exception):
                    pil_img.close()
        except Exception as exc:  # noqa: BLE001
            logger.debug("跳过无法解码的 PDF XObject 图像 {}: {}", xobj_name, exc)
            continue

        bbox_norm, precision = _match_plumber_image_bbox(
            xobj_name=str(xobj_name),
            width=img_w,
            height=img_h,
            plumber_images=plumber_list,
            used_indices=used_plumber_indices,
            page_width=page_width,
            page_height=page_height,
        )
        img_meta: dict[str, Any] = {
            "pdf_xobject_name": str(xobj_name).lstrip("/"),
            "pixel_width": img_w,
            "pixel_height": img_h,
        }
        results.append((png_bytes, bbox_norm, precision, img_meta))

    return results


__all__ = [
    "extract_pdf_page_embedded_images",
    "extract_pdf_three_line_tables",
    "extract_pdfium_char_style_buckets",
    "order_pdf_entries_xycut",
    "resolve_line_font_style",
]
