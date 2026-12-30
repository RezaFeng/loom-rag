# -*- coding: utf-8 -*-
# @Time    : 2026-12-28 15:10:00
# @Author  : yangyuexiong
# @File    : html_table.py
"""统一 HTML 表格二维网格解析/无损渲染器与红章淡化掩码辅助工具（PR15/PR16 共享）。"""

from __future__ import annotations

import html
import io
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from lxml import html as lxml_html
from PIL import Image, ImageChops

_SEAL_R_MASK_LUT: tuple[int, ...] = tuple(255 if v >= 140 else 0 for v in range(256))
_SEAL_DIFF_MASK_LUT: tuple[int, ...] = tuple(255 if v >= 55 else 0 for v in range(256))
_SEAL_MAXGB_MASK_LUT: tuple[int, ...] = tuple(255 if v < 175 else 0 for v in range(256))
_SEAL_LIFT_LUT: tuple[int, ...] = tuple(min(255, int(v * 0.92 + 20)) for v in range(256))


def _parse_positive_span(raw_val: Any) -> int:
    """将 HTML rowspan/colspan 属性规范化为正整数（非法或超出安全上限时收口）。"""
    if raw_val is None:
        return 1
    try:
        parsed = int(str(raw_val).strip())
    except ValueError:
        return 1
    return max(1, min(parsed, 128))


def _escape_md_cell(text: str) -> str:
    """对 Markdown 单元格文本执行换行折叠与管道符转义。"""
    collapsed = text.replace("\r\n", " ").replace("\r", " ").replace("\n", " ").strip()
    return collapsed.replace("|", r"\|")


@dataclass(frozen=True, slots=True)
class TableCellSpec:
    """单个逻辑表格单元格及其跨行/跨列拓扑。"""

    row: int
    col: int
    row_span: int = 1
    col_span: int = 1
    text: str = ""
    is_header: bool = False


@dataclass(frozen=True, slots=True)
class TableGrid:
    """无损二维合并单元格表格结构，支持向下导出展开矩阵、span_meta、HTML 与 Markdown。"""

    num_rows: int
    num_cols: int
    cells: tuple[TableCellSpec, ...]
    title: str = ""
    row_pages: tuple[int, ...] = ()
    explicit_vmerge_only: bool = False

    def to_dict(self) -> dict[str, Any]:
        """导出可直接落盘 JSON 的无损 TableGrid 字典表示。"""
        payload: dict[str, Any] = {
            "num_rows": self.num_rows,
            "num_cols": self.num_cols,
            "cells": [
                {
                    "row": cell.row,
                    "col": cell.col,
                    "row_span": cell.row_span,
                    "col_span": cell.col_span,
                    "text": cell.text,
                    "is_header": cell.is_header,
                }
                for cell in self.cells
            ],
        }
        if self.title:
            payload["title"] = self.title
        if self.row_pages:
            payload["row_pages"] = list(self.row_pages)
        if self.explicit_vmerge_only:
            payload["explicit_vmerge_only"] = True
        return payload

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any] | None, *, title: str = "") -> TableGrid | None:
        """从持久化字典还原 ``TableGrid``，非法或空拓扑返回 ``None``。"""
        if not isinstance(payload, Mapping):
            return None
        raw_cells = payload.get("cells")
        if not isinstance(raw_cells, list) or not raw_cells:
            return None
        specs: list[TableCellSpec] = []
        max_r = max(0, int(payload.get("num_rows") or 0))
        max_c = max(0, int(payload.get("num_cols") or 0))
        for item in raw_cells:
            if not isinstance(item, Mapping):
                continue
            r = max(0, int(item.get("row", 0)))
            c = max(0, int(item.get("col", 0)))
            rs = max(1, int(item.get("row_span", item.get("rowspan", 1))))
            cs = max(1, int(item.get("col_span", item.get("colspan", 1))))
            specs.append(
                TableCellSpec(
                    row=r,
                    col=c,
                    row_span=rs,
                    col_span=cs,
                    text=str(item.get("text", "")),
                    is_header=bool(item.get("is_header", r == 0)),
                ),
            )
            max_r = max(max_r, r + rs)
            max_c = max(max_c, c + cs)
        if not specs or max_r <= 0 or max_c <= 0:
            return None
        raw_pages = payload.get("row_pages")
        row_pages = tuple(int(p) for p in raw_pages if isinstance(p, (int, float))) if isinstance(raw_pages, list) else ()
        raw_title = payload.get("title")
        effective_title = title or (raw_title.strip() if isinstance(raw_title, str) else "")
        return cls(
            num_rows=max_r,
            num_cols=max_c,
            cells=tuple(specs),
            title=effective_title,
            row_pages=row_pages,
            explicit_vmerge_only=bool(payload.get("explicit_vmerge_only", False)),
        )

    def compile_inputs(self) -> tuple[list[list[str]], int | None, set[tuple[int, int]], bool]:
        """导出 ``compile_logical_table`` 所需的展开行、显式表头行数、纵向合并坐标与哨兵开关。"""
        rows = self.to_expanded_rows()
        vmerge: set[tuple[int, int]] = set()
        for cell in self.cells:
            if cell.row_span <= 1:
                continue
            for r in range(cell.row + 1, min(self.num_rows, cell.row + cell.row_span)):
                for c in range(cell.col, min(self.num_cols, cell.col + cell.col_span)):
                    vmerge.add((r, c))
        if not self.explicit_vmerge_only:
            for r_idx, row in enumerate(rows):
                for c_idx, val in enumerate(row):
                    if val.strip() == "^":
                        vmerge.add((r_idx, c_idx))
        leading_header_rows = 0
        cells_by_row: dict[int, list[TableCellSpec]] = {}
        for cell in self.cells:
            cells_by_row.setdefault(cell.row, []).append(cell)
        for r_idx in range(self.num_rows):
            row_cells = cells_by_row.get(r_idx, [])
            if row_cells and any(cell.is_header for cell in row_cells):
                leading_header_rows = r_idx + 1
            else:
                break
        explicit_header_rows = leading_header_rows if leading_header_rows > 0 else None
        return rows, explicit_header_rows, vmerge, False

    def slice_rows(self, start_row: int) -> TableGrid | None:
        """裁剪前 ``start_row`` 行并保持剩余跨行/跨列拓扑与行页映射。"""
        if start_row <= 0:
            return self
        if start_row >= self.num_rows:
            return None
        new_cells: list[TableCellSpec] = []
        for cell in self.cells:
            if cell.row + cell.row_span <= start_row:
                continue
            new_row = max(cell.row, start_row) - start_row
            row_span = cell.row_span - max(0, start_row - cell.row)
            new_cells.append(
                TableCellSpec(
                    row=new_row,
                    col=cell.col,
                    row_span=max(1, row_span),
                    col_span=cell.col_span,
                    text=cell.text,
                    is_header=cell.is_header,
                ),
            )
        if not new_cells:
            return None
        return TableGrid(
            num_rows=self.num_rows - start_row,
            num_cols=self.num_cols,
            cells=tuple(new_cells),
            title=self.title,
            row_pages=self.row_pages[start_row:] if len(self.row_pages) >= self.num_rows else self.row_pages,
            explicit_vmerge_only=self.explicit_vmerge_only,
        )

    def truncate_rows(self, max_rows: int) -> TableGrid | None:
        """截断至最多 ``max_rows`` 行，保留被截断单元格拓扑完整性的最小裁剪。"""
        if max_rows <= 0:
            return None
        if max_rows >= self.num_rows:
            return self
        kept = self.slice_rows(0)
        if kept is None:
            return None
        cells: list[TableCellSpec] = []
        for cell in kept.cells:
            if cell.row >= max_rows:
                continue
            row_span = min(cell.row_span, max_rows - cell.row)
            cells.append(
                TableCellSpec(
                    row=cell.row,
                    col=cell.col,
                    row_span=max(1, row_span),
                    col_span=cell.col_span,
                    text=cell.text,
                    is_header=cell.is_header,
                ),
            )
        if not cells:
            return None
        return TableGrid(
            num_rows=max_rows,
            num_cols=kept.num_cols,
            cells=tuple(cells),
            title=kept.title,
            row_pages=kept.row_pages[:max_rows] if kept.row_pages else (),
            explicit_vmerge_only=kept.explicit_vmerge_only,
        )

    def header_row_expanded(self) -> list[str]:
        """以 O(C) 复杂度返回表格第 0 行展开后的单元格文本列表，避免整表矩阵分配。"""
        if self.num_rows <= 0 or self.num_cols <= 0:
            return []
        row0 = [""] * self.num_cols
        seen_cols = [False] * self.num_cols
        covered = 0
        for cell in self.cells:
            if cell.row != 0:
                if covered >= self.num_cols:
                    break
                continue
            end_col = min(self.num_cols, cell.col + cell.col_span)
            for c in range(cell.col, end_col):
                if not seen_cols[c]:
                    seen_cols[c] = True
                    covered += 1
                if not row0[c]:
                    row0[c] = cell.text
            if covered >= self.num_cols:
                break
        return row0

    def append_grid(self, other: TableGrid, *, skip_leading_rows: int = 0, page_no: int = 1) -> TableGrid:
        """将后续续表网格拼接至当前网格并保留合并拓扑与逐行页码。

        跨页续表首列常以 ``^`` 延续上一页锚点；拼接时把这类续行折叠回上一页锚点的
        ``row_span``（并保留其跨行范围与页码映射），确保 13 行跨页纵向合并组无重行漏行。
        """
        skip = max(0, min(skip_leading_rows, other.num_rows))
        base_cells: list[TableCellSpec] = list(self.cells)
        incoming: list[TableCellSpec] = []
        has_caret = False
        for cell in other.cells:
            if cell.row + cell.row_span <= skip:
                continue
            new_row = self.num_rows + max(cell.row, skip) - skip
            row_span = cell.row_span - max(0, skip - cell.row)
            if cell.text.strip() == "^":
                has_caret = True
            incoming.append(
                TableCellSpec(
                    row=new_row,
                    col=cell.col,
                    row_span=max(1, row_span),
                    col_span=cell.col_span,
                    text=cell.text,
                    is_header=cell.is_header,
                ),
            )
        incoming.sort(key=lambda item: (item.row, item.col))
        if not has_caret:
            base_cells.extend(incoming)
        else:
            pos_to_idx: dict[tuple[int, int], int] = {}
            seam_row = self.num_rows - 1
            if seam_row >= 0:
                covered_seam = 0
                for idx in range(len(base_cells) - 1, -1, -1):
                    cell = base_cells[idx]
                    if cell.row <= seam_row < cell.row + cell.row_span:
                        for c in range(cell.col, min(self.num_cols, cell.col + cell.col_span)):
                            if (seam_row, c) not in pos_to_idx:
                                pos_to_idx[(seam_row, c)] = idx
                                covered_seam += 1
                        if covered_seam >= self.num_cols:
                            break
            for cell in incoming:
                if cell.text.strip() == "^":
                    anchor_idx: int | None = None
                    for c in range(cell.col, cell.col + cell.col_span):
                        candidate = pos_to_idx.get((cell.row - 1, c))
                        if candidate is None:
                            anchor_idx = None
                            break
                        candidate_cell = base_cells[candidate]
                        if candidate_cell.text.strip() == "^" or candidate_cell.row + candidate_cell.row_span != cell.row:
                            anchor_idx = None
                            break
                        if anchor_idx is not None and anchor_idx != candidate:
                            anchor_idx = None
                            break
                        anchor_idx = candidate
                    if anchor_idx is not None:
                        anchor = base_cells[anchor_idx]
                        extended = TableCellSpec(
                            row=anchor.row,
                            col=anchor.col,
                            row_span=anchor.row_span + 1,
                            col_span=anchor.col_span,
                            text=anchor.text,
                            is_header=anchor.is_header,
                        )
                        base_cells[anchor_idx] = extended
                        new_bottom = extended.row + extended.row_span - 1
                        for c in range(extended.col, extended.col + extended.col_span):
                            pos_to_idx[(new_bottom, c)] = anchor_idx
                        continue
                new_idx = len(base_cells)
                base_cells.append(cell)
                for r in range(cell.row, cell.row + cell.row_span):
                    for c in range(cell.col, cell.col + cell.col_span):
                        pos_to_idx[(r, c)] = new_idx
        base_pages = list(self.row_pages) if len(self.row_pages) >= self.num_rows else [page_no] * self.num_rows
        other_pages = list(other.row_pages) if len(other.row_pages) >= other.num_rows else [page_no] * other.num_rows
        merged_pages = tuple(base_pages[: self.num_rows] + other_pages[skip : other.num_rows])
        return TableGrid(
            num_rows=self.num_rows + other.num_rows - skip,
            num_cols=max(self.num_cols, other.num_cols),
            cells=tuple(base_cells),
            title=self.title or other.title,
            row_pages=merged_pages,
            explicit_vmerge_only=self.explicit_vmerge_only and other.explicit_vmerge_only,
        )

    def strip_caret_spans(self) -> TableGrid:
        """将连续的显式 ``^`` 续行单元格折叠为上方锚点单元格的完整 ``row_span``。"""
        non_caret = [cell for cell in self.cells if cell.text.strip() != "^"]
        caret_cells = sorted((cell for cell in self.cells if cell.text.strip() == "^"), key=lambda item: (item.row, item.col))
        if not caret_cells:
            return self
        working: list[TableCellSpec] = list(non_caret)
        pos_to_idx: dict[tuple[int, int], int] = {}
        for idx, cell in enumerate(working):
            for r in range(cell.row, min(self.num_rows, cell.row + cell.row_span)):
                for c in range(cell.col, min(self.num_cols, cell.col + cell.col_span)):
                    pos_to_idx[(r, c)] = idx
        for caret in caret_cells:
            if caret.row <= 0:
                working.append(caret)
                continue
            anchor_idx: int | None = None
            for c in range(caret.col, caret.col + caret.col_span):
                candidate = pos_to_idx.get((caret.row - 1, c))
                if candidate is None:
                    anchor_idx = None
                    break
                candidate_cell = working[candidate]
                if candidate_cell.text.strip() == "^" or candidate_cell.row + candidate_cell.row_span != caret.row:
                    anchor_idx = None
                    break
                if anchor_idx is not None and anchor_idx != candidate:
                    anchor_idx = None
                    break
                anchor_idx = candidate
            if anchor_idx is None:
                working.append(caret)
                continue
            anchor = working[anchor_idx]
            extended = TableCellSpec(
                row=anchor.row,
                col=anchor.col,
                row_span=anchor.row_span + 1,
                col_span=anchor.col_span,
                text=anchor.text,
                is_header=anchor.is_header,
            )
            working[anchor_idx] = extended
            new_bottom = extended.row + extended.row_span - 1
            for c in range(extended.col, min(self.num_cols, extended.col + extended.col_span)):
                pos_to_idx[(new_bottom, c)] = anchor_idx
        working.sort(key=lambda item: (item.row, item.col))
        return TableGrid(
            num_rows=self.num_rows,
            num_cols=self.num_cols,
            cells=tuple(working),
            title=self.title,
            row_pages=self.row_pages,
            explicit_vmerge_only=self.explicit_vmerge_only,
        )

    def to_expanded_rows(self) -> list[list[str]]:
        """将合并单元格展开为等宽二维字符串矩阵（供检索切块、Parquet 与 DuckDB 消费）。"""
        if self.num_rows <= 0 or self.num_cols <= 0:
            return []
        matrix: list[list[str]] = [["" for _ in range(self.num_cols)] for _ in range(self.num_rows)]
        for cell in self.cells:
            for r in range(cell.row, min(self.num_rows, cell.row + cell.row_span)):
                for c in range(cell.col, min(self.num_cols, cell.col + cell.col_span)):
                    if not matrix[r][c]:
                        matrix[r][c] = cell.text
        return matrix

    def to_span_meta(self) -> dict[str, Any]:
        """导出可持久化与跨算子传输的无损单元格拓扑字典。"""
        return {
            "num_rows": self.num_rows,
            "num_cols": self.num_cols,
            "cells": [
                {
                    "row": cell.row,
                    "col": cell.col,
                    "row_span": cell.row_span,
                    "col_span": cell.col_span,
                    "text": cell.text,
                    "is_header": cell.is_header,
                }
                for cell in self.cells
            ],
        }

    def to_html(self) -> str:
        """渲染包含精确 rowspan/colspan 与 html.escape 防 XSS 转义的完整 HTML 表格。"""
        if self.num_rows <= 0 or self.num_cols <= 0:
            return "<table></table>\n"
        cells_by_row: dict[int, list[TableCellSpec]] = {}
        for cell in sorted(self.cells, key=lambda item: (item.row, item.col)):
            cells_by_row.setdefault(cell.row, []).append(cell)

        row_fragments: list[str] = []
        for r in range(self.num_rows):
            row_cells = cells_by_row.get(r, [])
            if not row_cells:
                continue
            cell_html_parts: list[str] = []
            for cell in row_cells:
                tag = "th" if (cell.is_header or r == 0) else "td"
                attrs: list[str] = []
                if cell.row_span > 1:
                    attrs.append(f'rowspan="{cell.row_span}"')
                if cell.col_span > 1:
                    attrs.append(f'colspan="{cell.col_span}"')
                attr_str = (" " + " ".join(attrs)) if attrs else ""
                escaped_text = html.escape(cell.text, quote=True)
                cell_html_parts.append(f"<{tag}{attr_str}>{escaped_text}</{tag}>")
            row_fragments.append("<tr>" + "".join(cell_html_parts) + "</tr>")

        caption_html = f"<caption>{html.escape(self.title, quote=True)}</caption>\n" if self.title.strip() else ""
        return f"<table>\n{caption_html}" + "\n".join(row_fragments) + "\n</table>\n"

    def to_markdown(self) -> str:
        """将表格渲染为管道符安全转义的 Markdown 表格。"""
        rows = self.to_expanded_rows()
        if not rows:
            return ""
        col_count = max(len(r) for r in rows)
        if col_count <= 0:
            return ""
        lines: list[str] = []
        if self.title.strip():
            lines.append(f"### {self.title.strip()}")
        padded = [[_escape_md_cell(c) for c in row] + [""] * (col_count - len(row)) for row in rows]
        lines.append("| " + " | ".join(padded[0]) + " |")
        lines.append("| " + " | ".join("---" for _ in range(col_count)) + " |")
        lines.extend("| " + " | ".join(row) + " |" for row in padded[1:])
        return "\n".join(lines)


def parse_html_table_to_grid(html_fragment: str, *, title: str = "") -> TableGrid | None:
    """使用 lxml 解析 HTML ``<table>`` 片段为保留 ``rowspan``/``colspan`` 的 ``TableGrid``。"""
    cleaned = (html_fragment or "").strip()
    if not cleaned or "<table" not in cleaned.lower():
        return None
    try:
        root = lxml_html.fragment_fromstring(cleaned, create_parent="div")
    except Exception:  # noqa: BLE001
        return None

    tables = root.xpath(".//table")
    if not tables:
        return None
    table_el = tables[0]

    extracted_title = title.strip()
    if not extracted_title:
        captions = table_el.xpath("./caption")
        if captions:
            extracted_title = " ".join("".join(captions[0].itertext()).split()).strip()

    tr_elements = table_el.xpath("./thead/tr | ./tbody/tr | ./tfoot/tr | ./tr")
    if not tr_elements:
        return None

    occupied: dict[tuple[int, int], bool] = {}
    cells: list[TableCellSpec] = []
    max_cols = 0
    max_rows = 0

    for row_idx, tr in enumerate(tr_elements):
        cell_elements = tr.xpath("./th | ./td")
        if not cell_elements:
            continue
        col_idx = 0
        for cell_el in cell_elements:
            while occupied.get((row_idx, col_idx), False):
                col_idx += 1
            row_span = _parse_positive_span(cell_el.get("rowspan"))
            col_span = _parse_positive_span(cell_el.get("colspan"))
            raw_text = " ".join("".join(cell_el.itertext()).split()).strip()
            tag_name = str(cell_el.tag).lower()
            is_header = tag_name == "th" or (tr.getparent() is not None and str(tr.getparent().tag).lower() == "thead")
            cells.append(
                TableCellSpec(
                    row=row_idx,
                    col=col_idx,
                    row_span=row_span,
                    col_span=col_span,
                    text=raw_text,
                    is_header=is_header,
                ),
            )
            for dr in range(row_span):
                for dc in range(col_span):
                    occupied[(row_idx + dr, col_idx + dc)] = True
            max_cols = max(max_cols, col_idx + col_span)
            max_rows = max(max_rows, row_idx + row_span)
            col_idx += col_span

    if not cells or max_rows <= 0 or max_cols <= 0:
        return None
    return TableGrid(
        num_rows=max_rows,
        num_cols=max_cols,
        cells=tuple(cells),
        title=extracted_title,
    )


def parse_bs4_table_to_grid(table_tag: Any, *, title: str = "", page_no: int = 1, explicit_vmerge_only: bool = True) -> TableGrid | None:
    """直接遍历 BeautifulSoup ``<table>`` 节点生成 ``TableGrid``，避免 ``str(table_tag)`` 序列化回环与二次解析。"""
    if table_tag is None:
        return None

    extracted_title = title.strip()
    tr_entries: list[tuple[Any, bool]] = []
    for child in getattr(table_tag, "children", ()):
        child_name = getattr(child, "name", None)
        if not isinstance(child_name, str):
            continue
        lower_name = child_name.lower()
        if lower_name == "caption" and not extracted_title:
            extracted_title = " ".join(child.get_text().split()).strip()
        elif lower_name == "tr":
            tr_entries.append((child, False))
        elif lower_name in ("thead", "tbody", "tfoot"):
            in_thead = lower_name == "thead"
            for sub in getattr(child, "children", ()):
                sub_name = getattr(sub, "name", None)
                if isinstance(sub_name, str) and sub_name.lower() == "tr":
                    tr_entries.append((sub, in_thead))

    if not tr_entries:
        return None

    occupied: dict[tuple[int, int], bool] = {}
    cells: list[TableCellSpec] = []
    max_cols = 0
    max_rows = 0

    for row_idx, (tr, in_thead) in enumerate(tr_entries):
        cell_elements = [cell for cell in getattr(tr, "children", ()) if isinstance(getattr(cell, "name", None), str) and cell.name.lower() in ("th", "td")]
        if not cell_elements:
            continue
        col_idx = 0
        for cell_el in cell_elements:
            while occupied.get((row_idx, col_idx), False):
                col_idx += 1
            row_span = _parse_positive_span(cell_el.get("rowspan"))
            col_span = _parse_positive_span(cell_el.get("colspan"))
            raw_text = " ".join(cell_el.get_text().split()).strip()
            is_header = cell_el.name.lower() == "th" or in_thead
            cells.append(
                TableCellSpec(
                    row=row_idx,
                    col=col_idx,
                    row_span=row_span,
                    col_span=col_span,
                    text=raw_text,
                    is_header=is_header,
                ),
            )
            for dr in range(row_span):
                for dc in range(col_span):
                    occupied[(row_idx + dr, col_idx + dc)] = True
            max_cols = max(max_cols, col_idx + col_span)
            max_rows = max(max_rows, row_idx + row_span)
            col_idx += col_span

    if not cells or max_rows <= 0 or max_cols <= 0:
        return None
    return TableGrid(
        num_rows=max_rows,
        num_cols=max_cols,
        cells=tuple(cells),
        title=extracted_title,
        row_pages=tuple([page_no] * max_rows),
        explicit_vmerge_only=explicit_vmerge_only,
    )


def table_grid_from_rows_and_meta(
    rows: Sequence[Sequence[str]] | None,
    span_meta: Mapping[str, Any] | None = None,
    *,
    title: str = "",
) -> TableGrid | None:
    """从视觉提供方行矩阵与无损单元格拓扑元数据还原 ``TableGrid``，不使用 Markdown 反拆。"""
    if isinstance(span_meta, Mapping):
        raw_cells = span_meta.get("cells")
        if isinstance(raw_cells, list) and raw_cells:
            specs: list[TableCellSpec] = []
            max_r = int(span_meta.get("num_rows") or 0)
            max_c = int(span_meta.get("num_cols") or 0)
            for item in raw_cells:
                if not isinstance(item, Mapping):
                    continue
                r = max(0, int(item.get("row", 0)))
                c = max(0, int(item.get("col", 0)))
                rs = max(1, int(item.get("row_span", item.get("rowspan", 1))))
                cs = max(1, int(item.get("col_span", item.get("colspan", 1))))
                specs.append(
                    TableCellSpec(
                        row=r,
                        col=c,
                        row_span=rs,
                        col_span=cs,
                        text=str(item.get("text", "")),
                        is_header=bool(item.get("is_header", r == 0)),
                    ),
                )
                max_r = max(max_r, r + rs)
                max_c = max(max_c, c + cs)
            if specs and max_r > 0 and max_c > 0:
                return TableGrid(num_rows=max_r, num_cols=max_c, cells=tuple(specs), title=title)

    if not rows:
        return None
    normalized_rows = [[str(cell) for cell in row] for row in rows if isinstance(row, Sequence) and not isinstance(row, (str, bytes))]
    if not normalized_rows:
        return None
    num_cols = max((len(r) for r in normalized_rows), default=0)
    if num_cols <= 0:
        return None
    specs = []
    for r_idx, row in enumerate(normalized_rows):
        padded = row + [""] * (num_cols - len(row))
        for c_idx, val in enumerate(padded):
            specs.append(
                TableCellSpec(
                    row=r_idx,
                    col=c_idx,
                    row_span=1,
                    col_span=1,
                    text=val,
                    is_header=(r_idx == 0),
                ),
            )
    return TableGrid(
        num_rows=len(normalized_rows),
        num_cols=num_cols,
        cells=tuple(specs),
        title=title,
    )


def fade_red_seal_for_ocr(image_bytes: bytes) -> bytes:
    """轻量白底浅红印泥淡化掩码（Pillow C 层 ImageChops + 256-LUT + Image.composite，零逐像素 Python 循环）。

    在红章压盖黑字/表线的纯 OCR 场景下，将强红色像素（高 R、低 G/B）替换为接近纸底的浅灰白，
    同时完整保留黑色印刷文字与表格线框。
    """
    if not image_bytes:
        return image_bytes
    try:
        with Image.open(io.BytesIO(image_bytes)) as img:
            rgb = img.convert("RGB")
            r_band, g_band, b_band = rgb.split()
            max_gb = ImageChops.lighter(g_band, b_band)
            mask_r = r_band.point(_SEAL_R_MASK_LUT)
            mask_diff = ImageChops.subtract(r_band, max_gb).point(_SEAL_DIFF_MASK_LUT)
            mask_gb = max_gb.point(_SEAL_MAXGB_MASK_LUT)
            mask = ImageChops.darker(ImageChops.darker(mask_r, mask_diff), mask_gb)
            if mask.getbbox() is None:
                return image_bytes
            lifted_l = r_band.point(_SEAL_LIFT_LUT)
            lifted_rgb = Image.merge("RGB", (lifted_l, lifted_l, lifted_l))
            merged = Image.composite(lifted_rgb, rgb, mask)
            out = io.BytesIO()
            merged.save(out, format="PNG")
            return out.getvalue()
    except Exception:  # noqa: BLE001
        return image_bytes


__all__ = [
    "TableCellSpec",
    "TableGrid",
    "fade_red_seal_for_ocr",
    "parse_bs4_table_to_grid",
    "parse_html_table_to_grid",
    "table_grid_from_rows_and_meta",
]
