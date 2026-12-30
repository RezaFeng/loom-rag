# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 20:20:00
# @Author  : yangyuexiong
# @File    : window_runner.py
"""32 页窗口化文档解析执行器（WindowedPassRunner）与跨窗状态归并器（PR16 统一 2D 原始 IR 消费）。"""

from __future__ import annotations

import asyncio
import inspect
import re
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import asdict, dataclass, field, replace
from typing import Any

from app.core.custom_exception import CustomException
from app.core.enums import BBoxPrecision, ContentLayer
from app.documents.decoders import DocumentFormat
from app.documents.precheck import probe_text_garbled
from app.documents.structure_analyzer import detect_heading_multisignal
from app.pipelines.contracts import DocumentPage, DOMNode, PageProbeReport, SourceRef, UnifiedDOM
from app.profiles.policies import extract_doc_series_metadata, extract_document_relations
from app.utils.html_table import TableCellSpec, TableGrid

_MD_HEADING_PATTERN = re.compile(r"^(?P<hashes>#{1,6})\s+(?P<title>.+?)\s*$")
_TABLE_SEP_PATTERN = re.compile(r"^\|?\s*:?-{2,}:?\s*(?:\|\s*:?-{2,}:?\s*)+\|?$")
_CONTINUATION_CAPTION_PATTERN = re.compile(r"^(?:#{1,6}\s+)?续表.*$")
_SPEC_TAG_PATTERN = re.compile(
    r"\b\d+(?:\.\d+)?\s*(?:TB|GB|MB|KB|ms|mm|cm|kg|Hz|MHz|GHz)\b|\bv\d+(?:\.\d+)*\b",
    re.IGNORECASE,
)
_TOKEN_ESTIMATE_PATTERN = re.compile(r"[\u4e00-\u9fff]|[A-Za-z0-9_./-]+")

_IMAGE_MIME_BY_FORMAT: dict[DocumentFormat, str] = {
    DocumentFormat.PNG: "image/png",
    DocumentFormat.JPEG: "image/jpeg",
    DocumentFormat.TIFF: "image/tiff",
    DocumentFormat.GIF: "image/gif",
    DocumentFormat.WEBP: "image/webp",
}


@dataclass(frozen=True)
class WindowBudgetConfig:
    """窗口化解析预算配置（默认 32 页、8 MiB 字节与 64M 像素上限）。"""

    max_window_pages: int = 32
    max_window_bytes: int = 8 * 1024 * 1024
    max_window_pixels: int = 64_000_000
    default_scan_page_pixels: int = 1240 * 1754

    def __post_init__(self) -> None:
        """校验窗口预算参数均为合法正值。"""
        if self.max_window_pages < 1:
            raise ValueError("max_window_pages 必须大于等于 1")
        if self.max_window_bytes < 1:
            raise ValueError("max_window_bytes 必须大于等于 1")
        if self.max_window_pixels < 1:
            raise ValueError("max_window_pixels 必须大于等于 1")
        if self.default_scan_page_pixels < 0:
            raise ValueError("default_scan_page_pixels 不能为负数")


@dataclass(frozen=True)
class PageWindowPlan:
    """单个解析窗口的页码范围、资源估算与收缩原因。"""

    window_index: int
    page_start: int
    page_end: int
    page_nos: list[int]
    est_bytes: int
    est_pixels: int
    shrink_reason: str | None

    def to_dict(self) -> dict[str, Any]:
        """导出可序列化的窗口计划字典。"""
        return {
            "window_index": self.window_index,
            "page_start": self.page_start,
            "page_end": self.page_end,
            "page_nos": list(self.page_nos),
            "est_bytes": self.est_bytes,
            "est_pixels": self.est_pixels,
            "shrink_reason": self.shrink_reason,
        }


@dataclass
class VisionResolvedPage:
    """异步视觉解析回调返回的单页结构化 2D DOMNode 节点与定位精度。"""

    page_no: int
    text: str = ""
    tables: list[list[list[str]]] = field(default_factory=list)
    nodes: list[DOMNode] = field(default_factory=list)
    bbox_precision: BBoxPrecision = BBoxPrecision.PAGE_ANCHOR
    degraded: bool = False
    provider_kind: str = ""
    cached: bool = False
    confidence: float | None = None

    @property
    def has_content(self) -> bool:
        """判断当前视觉解析结果是否携带节点或文本/表格回退内容。"""
        return bool(self.nodes or self.text.strip() or self.tables)


PageVisionResolver = Callable[[int, bytes, str], Awaitable[VisionResolvedPage | None]]
WindowCheckpointSink = Callable[[dict[str, Any]], Awaitable[None]]
WindowCheckpointSaver = Callable[[int, dict[str, Any]], Awaitable[None]]
WindowCheckpointLoader = Callable[[], Awaitable[dict[str, Any] | None]]
CancelCheckCallback = Callable[[], Awaitable[bool] | bool]


class RunCancelledError(CustomException):
    """合作式取消中断异常：在窗口边界检测到取消信号时安全中止解析。"""

    def __init__(self, detail: str = "入库执行已被协作取消", *, custom_code: int = 40999) -> None:
        """初始化取消中断异常。"""
        super().__init__(status_code=409, detail=detail, custom_code=custom_code)


async def check_run_cancelled(
    is_cancelled: CancelCheckCallback | None,
    *,
    stage: str = "window_runner",
    window_index: int | None = None,
) -> None:
    """检查协作取消回调，若已触发取消则立即抛出 ``RunCancelledError``。"""
    if is_cancelled is None:
        return
    raw_flag = is_cancelled()
    cancelled = bool(await raw_flag) if inspect.isawaitable(raw_flag) else bool(raw_flag)
    if cancelled:
        suffix = f"（stage={stage}, window_index={window_index}）" if window_index is not None else f"（stage={stage}）"
        raise RunCancelledError(f"入库执行在窗口边界检测到取消信号并已中止{suffix}")


def _deserialize_dom_node(payload: dict[str, Any]) -> DOMNode:
    """将检查点中的节点字典递归反序列化为 ``DOMNode`` 实例（含 ``table_grid`` 无损还原）。"""
    raw_layer = str(payload.get("layer") or ContentLayer.BODY.value)
    try:
        layer = ContentLayer(raw_layer)
    except ValueError:
        layer = ContentLayer.BODY

    raw_precision = str(payload.get("precision") or BBoxPrecision.EXACT_ELEMENT.value)
    try:
        precision = BBoxPrecision(raw_precision)
    except ValueError:
        precision = BBoxPrecision.PAGE_ANCHOR

    raw_bbox = payload.get("bbox")
    bbox = [int(v) for v in raw_bbox] if isinstance(raw_bbox, list) and len(raw_bbox) == 4 else [0, 0, 1000, 1000]

    raw_kv = payload.get("kv_header")
    kv_header: dict[str, str] | None = {str(k): str(v) for k, v in raw_kv.items()} if isinstance(raw_kv, dict) else None

    raw_children = payload.get("children")
    children = [_deserialize_dom_node(child) for child in raw_children if isinstance(child, dict)] if isinstance(raw_children, list) else []

    raw_parent = payload.get("parent_id")
    raw_asset_ref = payload.get("asset_ref")
    raw_meta = payload.get("meta")
    raw_body_bbox = payload.get("body_bbox")
    body_bbox = [int(v) for v in raw_body_bbox] if isinstance(raw_body_bbox, list) and len(raw_body_bbox) == 4 else None
    raw_group_bbox = payload.get("group_bbox")
    group_bbox = [int(v) for v in raw_group_bbox] if isinstance(raw_group_bbox, list) and len(raw_group_bbox) == 4 else None
    raw_polygon = payload.get("polygon")
    polygon = (
        [[int(pt[0]), int(pt[1])] for pt in raw_polygon if isinstance(pt, list) and len(pt) == 2]
        if isinstance(raw_polygon, list) and len(raw_polygon) >= 3
        else None
    )
    raw_font_size = payload.get("font_size_pt")
    font_size_pt = float(raw_font_size) if isinstance(raw_font_size, (int, float)) else None
    title_raw = str(payload.get("title") or "")
    table_grid = TableGrid.from_dict(payload.get("table_grid"))

    return DOMNode(
        node_id=str(payload.get("node_id") or ""),
        parent_id=str(raw_parent) if raw_parent is not None else None,
        kind=str(payload.get("kind") or "paragraph"),
        title=title_raw,
        text=str(payload.get("text") or ""),
        level=int(payload.get("level") or 0),
        layer=layer,
        page_no=int(payload.get("page_no") or 1),
        bbox=bbox,
        body_bbox=body_bbox,
        group_bbox=group_bbox,
        polygon=polygon,
        precision=precision,
        table_grid=table_grid,
        kv_header=kv_header,
        asset_ref=str(raw_asset_ref) if raw_asset_ref else None,
        style_name=str(payload.get("style_name") or ""),
        font_size_pt=font_size_pt,
        is_bold=bool(payload.get("is_bold", False)),
        meta=dict(raw_meta) if isinstance(raw_meta, dict) else {},
        children=children,
    )


def _index_dom_nodes(nodes: Sequence[DOMNode]) -> dict[str, DOMNode]:
    """遍历 DOM 节点树并建立 ``node_id -> DOMNode`` 索引映射。"""
    index: dict[str, DOMNode] = {}

    def _walk(items: Sequence[DOMNode]) -> None:
        for node in items:
            index[node.node_id] = node
            if node.children:
                _walk(node.children)

    _walk(nodes)
    return index


def _deserialize_page_probe(payload: dict[str, Any]) -> PageProbeReport:
    """将检查点中的单页探针字典反序列化为 ``PageProbeReport``。"""
    raw_provider = payload.get("vision_provider")
    return PageProbeReport(
        page_no=int(payload.get("page_no") or 1),
        visible_chars=int(payload.get("visible_chars") or 0),
        bad_char_ratio=float(payload.get("bad_char_ratio") or 0.0),
        cjk_coverage=float(payload.get("cjk_coverage") or 1.0),
        is_garbled=bool(payload.get("is_garbled", False)),
        needs_vision=bool(payload.get("needs_vision", False)),
        has_red_seal=bool(payload.get("has_red_seal", False)),
        vision_provider=str(raw_provider) if raw_provider is not None else None,
        bbox_precision=str(payload.get("bbox_precision") or ""),
    )


@dataclass
class CrossWindowState:
    """跨解析窗口持久化的 DOM 构建上下文状态。"""

    heading_stack: list[DOMNode] = field(default_factory=list)
    open_table: DOMNode | None = None
    open_table_last_page: int = 0
    node_counter: int = 0

    def to_dict(self) -> dict[str, Any]:
        """将跨窗口状态序列化为可持久化 JSON 字典。"""
        return {
            "heading_stack_node_ids": [node.node_id for node in self.heading_stack],
            "active_heading_path": [node.title for node in self.heading_stack if node.title],
            "open_table_node_id": self.open_table.node_id if self.open_table is not None else None,
            "open_table_last_page": int(self.open_table_last_page),
            "node_counter": int(self.node_counter),
        }

    @classmethod
    def from_dict(cls, payload: dict[str, Any], nodes_by_id: dict[str, DOMNode]) -> CrossWindowState:
        """基于反序列化后的节点索引还原 ``CrossWindowState`` 对象引用。"""
        raw_stack_ids = payload.get("heading_stack_node_ids")
        heading_stack: list[DOMNode] = []
        if isinstance(raw_stack_ids, list):
            for raw_id in raw_stack_ids:
                matched = nodes_by_id.get(str(raw_id))
                if matched is not None:
                    heading_stack.append(matched)

        raw_open_table_id = payload.get("open_table_node_id")
        open_table = nodes_by_id.get(str(raw_open_table_id)) if isinstance(raw_open_table_id, str) and raw_open_table_id else None
        return cls(
            heading_stack=heading_stack,
            open_table=open_table,
            open_table_last_page=int(payload.get("open_table_last_page") or 0),
            node_counter=int(payload.get("node_counter") or 0),
        )


def _estimate_node_bytes(node: DOMNode) -> int:
    """估算单个原始 DOMNode 的 UTF-8 文本字节体积（避免展开整张 TableGrid 矩阵）。"""
    total = len(node.title.encode("utf-8")) + len(node.text.encode("utf-8"))
    if not node.text and node.table_grid is not None:
        total += sum(len(cell.text.encode("utf-8")) for cell in node.table_grid.cells)
    return total


def _estimate_page_bytes(page: DocumentPage, page_nodes: Sequence[DOMNode] | None = None) -> int:
    """估算单页文本、2D 节点及可选内嵌图像字节数。"""
    raw_text_bytes = len(page.raw_text.encode("utf-8"))
    body_bytes = 0
    extra_layer_bytes = 0
    for node in page_nodes or ():
        node_bytes = _estimate_node_bytes(node)
        if node.layer == ContentLayer.BODY:
            body_bytes += node_bytes
        else:
            extra_layer_bytes += node_bytes
    image_bytes = page.image_bytes
    img_len = len(image_bytes) if isinstance(image_bytes, (bytes, bytearray)) else 0
    return max(raw_text_bytes, body_bytes) + extra_layer_bytes + img_len


def _estimate_page_pixels(page: DocumentPage, budget: WindowBudgetConfig) -> int:
    """估算单页像素开销，扫描页统一按 ``default_scan_page_pixels`` 计费以覆盖视觉渲染成本。"""
    if page.is_scan_page:
        return budget.default_scan_page_pixels
    if page.width > 0 and page.height > 0:
        return page.width * page.height
    return 0


def plan_page_windows(
    pages: Sequence[DocumentPage],
    budget: WindowBudgetConfig | None = None,
    *,
    nodes_by_page: dict[int, list[DOMNode]] | None = None,
) -> list[PageWindowPlan]:
    """按页数、字节预算与像素预算动态规划解析窗口，每窗至少包含 1 页。

    Args:
        pages: 原始解码得到的有序 ``DocumentPage`` 列表。
        budget: 可选窗口预算配置，缺省使用 ``WindowBudgetConfig()``。
        nodes_by_page: 可选按页码索引的原始 DOMNode 列表，用于精确估算节点字节体积。

    Returns:
        有序的 ``PageWindowPlan`` 列表。
    """
    if not pages:
        return []

    cfg = budget or WindowBudgetConfig()
    plans: list[PageWindowPlan] = []

    first_page = pages[0]
    cur_pages: list[DocumentPage] = [first_page]
    cur_bytes = _estimate_page_bytes(first_page, (nodes_by_page or {}).get(first_page.page_no))
    cur_pixels = _estimate_page_pixels(first_page, cfg)

    for page in pages[1:]:
        next_bytes = _estimate_page_bytes(page, (nodes_by_page or {}).get(page.page_no))
        next_pixels = _estimate_page_pixels(page, cfg)

        shrink_reason: str | None = None
        if len(cur_pages) >= cfg.max_window_pages:
            shrink_reason = "page_limit"
        elif cur_bytes + next_bytes > cfg.max_window_bytes:
            shrink_reason = "byte_budget"
        elif cur_pixels + next_pixels > cfg.max_window_pixels:
            shrink_reason = "pixel_budget"

        if shrink_reason is not None:
            plans.append(
                PageWindowPlan(
                    window_index=len(plans),
                    page_start=cur_pages[0].page_no,
                    page_end=cur_pages[-1].page_no,
                    page_nos=[item.page_no for item in cur_pages],
                    est_bytes=cur_bytes,
                    est_pixels=cur_pixels,
                    shrink_reason=shrink_reason,
                ),
            )
            cur_pages = [page]
            cur_bytes = next_bytes
            cur_pixels = next_pixels
        else:
            cur_pages.append(page)
            cur_bytes += next_bytes
            cur_pixels += next_pixels

    plans.append(
        PageWindowPlan(
            window_index=len(plans),
            page_start=cur_pages[0].page_no,
            page_end=cur_pages[-1].page_no,
            page_nos=[item.page_no for item in cur_pages],
            est_bytes=cur_bytes,
            est_pixels=cur_pixels,
            shrink_reason=None,
        ),
    )
    return plans


def coalesce_page_ranges(page_nos: Sequence[int]) -> list[tuple[int, int]]:
    """将待视觉解析的离散页码去重排序并合并为连续闭区间 ``(start, end)``。"""
    if not page_nos:
        return []

    sorted_unique = sorted(set(page_nos))
    ranges: list[tuple[int, int]] = []
    range_start = sorted_unique[0]
    range_end = sorted_unique[0]

    for page_no in sorted_unique[1:]:
        if page_no == range_end + 1:
            range_end = page_no
        else:
            ranges.append((range_start, range_end))
            range_start = page_no
            range_end = page_no

    ranges.append((range_start, range_end))
    return ranges


def _detect_heading(line: str, *, style_name: str = "", raw_level: int = 0, heading_source: str = "") -> tuple[int, str] | None:
    """基于多信号标题分类器与伪标题否决规则识别 Markdown 及中英文规范章节标题。"""
    detected = detect_heading_multisignal(line, style_name=style_name, heading_source=heading_source, raw_level=raw_level)
    if detected is None:
        return None
    level, title, _source = detected
    return level, title


def _is_continuation_caption(line: str) -> bool:
    """判断单行文本是否为以 ``续表`` 开头的续表标题提示。"""
    return bool(_CONTINUATION_CAPTION_PATTERN.match(line.strip()))


def _is_markdown_table_line(line: str) -> bool:
    """判断单行文本是否符合管道分隔表格行特征。"""
    stripped = line.strip()
    return "|" in stripped and stripped.count("|") >= 2


def _parse_table_row(line: str) -> list[str]:
    """解析单行管道分隔表格为单元格列表。"""
    stripped = line.strip()
    if stripped.startswith("|"):
        stripped = stripped[1:]
    if stripped.endswith("|"):
        stripped = stripped[:-1]
    return [cell.strip() for cell in stripped.split("|")]


def _rows_equal(row_a: Sequence[str], row_b: Sequence[str]) -> bool:
    """比较两行表格单元格内容是否在去空白后完全一致。"""
    if len(row_a) != len(row_b):
        return False
    return all(cell_a.strip() == cell_b.strip() for cell_a, cell_b in zip(row_a, row_b, strict=True))


def _pipe_table_rows_from_node(node: DOMNode) -> list[list[str]] | None:
    """若段落节点的全部非空行均为管道表格行，则返回解析后的二维行矩阵。"""
    if node.kind != "paragraph" or node.table_grid is not None:
        return None
    lines = [line.strip() for line in node.text.splitlines() if line.strip()]
    if not lines or not all(_is_markdown_table_line(line) for line in lines):
        return None
    rows = [_parse_table_row(line) for line in lines if not _TABLE_SEP_PATTERN.match(line)]
    cleaned = [row for row in rows if any(cell for cell in row)]
    return cleaned or None


def _prepend_grid_rows(grid: TableGrid, rows: Sequence[Sequence[str]], *, page_no: int) -> TableGrid:
    """在既有 ``TableGrid`` 顶部追加预置行并保留原有单元格跨行/跨列拓扑与行页映射。"""
    extra = len(rows)
    num_cols = max([grid.num_cols, *(len(row) for row in rows)])
    cells: list[TableCellSpec] = []
    for r_idx, row in enumerate(rows):
        padded = list(row) + [""] * (num_cols - len(row))
        for c_idx, text in enumerate(padded):
            cells.append(TableCellSpec(row=r_idx, col=c_idx, row_span=1, col_span=1, text=str(text), is_header=False))
    cells.extend(
        TableCellSpec(
            row=cell.row + extra,
            col=cell.col,
            row_span=cell.row_span,
            col_span=cell.col_span,
            text=cell.text,
            is_header=cell.is_header,
        )
        for cell in grid.cells
    )
    return TableGrid(
        num_rows=extra + grid.num_rows,
        num_cols=num_cols,
        cells=tuple(cells),
        title=grid.title,
        row_pages=tuple([page_no] * extra) + grid.row_pages,
        explicit_vmerge_only=grid.explicit_vmerge_only,
    )


def _coalesce_pipe_table_paragraphs(nodes: Sequence[DOMNode], page_no: int) -> list[DOMNode]:
    """将 Markdown 管道表格段落与其后紧邻的表格节点合并为单一 ``TableGrid`` 节点。"""
    normalized: list[DOMNode] = []
    pending_rows: list[list[str]] | None = None
    pending_source: DOMNode | None = None
    for node in nodes:
        pipe_rows = _pipe_table_rows_from_node(node)
        if pipe_rows is not None:
            if pending_rows is None:
                pending_rows = []
                pending_source = node
            pending_rows.extend(pipe_rows)
            continue
        if node.kind == "table" and node.table_grid is not None:
            if pending_rows:
                normalized.append(replace(node, table_grid=_prepend_grid_rows(node.table_grid, pending_rows, page_no=page_no)))
                pending_rows = None
                pending_source = None
            else:
                normalized.append(node)
            continue
        if pending_rows and pending_source is not None:
            grid = _grid_from_rows(pending_rows, page_no=page_no)
            if grid is not None:
                normalized.append(
                    replace(
                        pending_source,
                        kind="table",
                        title="",
                        text="\n".join(" | ".join(row) for row in grid.to_expanded_rows()),
                        level=0,
                        table_grid=grid,
                        asset_ref=None,
                    ),
                )
            pending_rows = None
            pending_source = None
        normalized.append(node)
    if pending_rows and pending_source is not None:
        grid = _grid_from_rows(pending_rows, page_no=page_no)
        if grid is not None:
            normalized.append(
                replace(
                    pending_source,
                    kind="table",
                    title="",
                    text="\n".join(" | ".join(row) for row in grid.to_expanded_rows()),
                    level=0,
                    table_grid=grid,
                    asset_ref=None,
                ),
            )
    return normalized


def _grid_from_rows(
    rows: Sequence[Sequence[str]],
    *,
    page_no: int,
    explicit_vmerge_only: bool = True,
    fold_caret_spans: bool = True,
) -> TableGrid | None:
    """将纯文本/回退二维行矩阵构造为显式 TableGrid（默认折叠 ``^`` 续行标记）。"""
    cleaned_rows: list[list[str]] = []
    for row in rows:
        if not isinstance(row, (list, tuple)):
            continue
        cells = [str(cell).strip() for cell in row]
        if any(cells):
            cleaned_rows.append(cells)
    if not cleaned_rows:
        return None
    num_cols = max(len(row) for row in cleaned_rows)
    if num_cols <= 0:
        return None
    padded = [row + [""] * (num_cols - len(row)) for row in cleaned_rows]
    specs = tuple(
        TableCellSpec(row=r_idx, col=c_idx, row_span=1, col_span=1, text=str(cell), is_header=r_idx == 0)
        for r_idx, row in enumerate(padded)
        for c_idx, cell in enumerate(row)
    )
    grid = TableGrid(
        num_rows=len(padded),
        num_cols=num_cols,
        cells=specs,
        row_pages=tuple([page_no] * len(padded)),
        explicit_vmerge_only=explicit_vmerge_only,
    )
    return grid.strip_caret_spans() if fold_caret_spans else grid


def _ensure_grid_row_pages(grid: TableGrid, page_no: int) -> TableGrid:
    """确保 TableGrid 具备与行数等长的逐行页码映射。"""
    if len(grid.row_pages) >= grid.num_rows and grid.num_rows > 0:
        return grid
    return TableGrid(
        num_rows=grid.num_rows,
        num_cols=grid.num_cols,
        cells=grid.cells,
        title=grid.title,
        row_pages=tuple([page_no] * grid.num_rows),
        explicit_vmerge_only=grid.explicit_vmerge_only,
    )


def _grid_vmerge_coords(grid: TableGrid) -> set[tuple[int, int]]:
    """计算 TableGrid 中所有纵向合并续行坐标集合（含未折叠的 ``^`` 哨兵）。"""
    coords: set[tuple[int, int]] = set()
    for cell in grid.cells:
        if cell.row_span <= 1:
            continue
        for r_idx in range(cell.row + 1, min(grid.num_rows, cell.row + cell.row_span)):
            for c_idx in range(cell.col, min(grid.num_cols, cell.col + cell.col_span)):
                coords.add((r_idx, c_idx))
    if not grid.explicit_vmerge_only:
        for r_idx, row in enumerate(grid.to_expanded_rows()):
            for c_idx, val in enumerate(row):
                if val.strip() == "^":
                    coords.add((r_idx, c_idx))
    return coords


def _extract_kv_pair_from_row(
    row: list[str],
    *,
    row_index: int,
    span_cells_by_row: dict[int, list[dict[str, Any]]] | None = None,
) -> tuple[str, str] | None:
    """从原始 2 列行或 ``colspan`` 已展开行中提取单个 ``(key, value)`` 对。"""
    if len(row) == 2 and row[0].strip():
        return row[0].strip().rstrip(":："), row[1].strip()

    if span_cells_by_row is not None:
        row_cells = span_cells_by_row.get(row_index)
        if row_cells and len(row_cells) == 2:
            c0 = str(row_cells[0].get("text") or "").strip().rstrip(":：")
            c1 = str(row_cells[1].get("text") or "").strip()
            has_span = int(row_cells[0].get("colspan", 1)) > 1 or int(row_cells[1].get("colspan", 1)) > 1
            if c0 and has_span:
                return c0, c1

    if len(row) >= 3 and row[0].strip():
        key = row[0].strip().rstrip(":：")
        tail = [cell.strip() for cell in row[1:]]
        non_empty_tail = [cell for cell in tail if cell]
        if len(non_empty_tail) == 1:
            return key, non_empty_tail[0]
        if len(non_empty_tail) >= 2 and len(set(non_empty_tail)) == 1:
            return key, non_empty_tail[0]
        if not non_empty_tail:
            return key, ""
    return None


def _serialize_dom_node_compact(
    node: DOMNode,
    *,
    cache: dict[str, dict[str, Any]],
    dirty_ids: set[str],
) -> dict[str, Any]:
    """将 DOMNode 增量序列化为紧凑检查点字典（省略默认值字段并复用未变更子树缓存）。"""
    if node.node_id not in dirty_ids:
        cached = cache.get(node.node_id)
        if cached is not None:
            return cached

    payload: dict[str, Any] = {
        "node_id": node.node_id,
        "kind": node.kind,
    }
    if node.parent_id is not None:
        payload["parent_id"] = node.parent_id
    if node.title:
        payload["title"] = node.title
    if node.text:
        payload["text"] = node.text
    if node.level:
        payload["level"] = node.level
    if node.layer != ContentLayer.BODY:
        payload["layer"] = str(node.layer)
    if node.page_no != 1:
        payload["page_no"] = node.page_no
    eff_bbox = node.body_bbox if node.body_bbox is not None else node.bbox
    if eff_bbox != [0, 0, 1000, 1000]:
        payload["bbox"] = list(eff_bbox)
    if node.body_bbox is not None:
        payload["body_bbox"] = list(node.body_bbox)
    if node.group_bbox is not None:
        payload["group_bbox"] = list(node.group_bbox)
    if node.polygon is not None:
        payload["polygon"] = [list(pt) for pt in node.polygon]
    if node.precision != BBoxPrecision.EXACT_ELEMENT:
        payload["precision"] = str(node.precision)
    if node.table_grid is not None:
        payload["table_grid"] = node.table_grid.to_dict()
    if node.kv_header is not None:
        payload["kv_header"] = dict(node.kv_header)
    if node.asset_ref:
        payload["asset_ref"] = node.asset_ref
    if node.style_name:
        payload["style_name"] = node.style_name
    if node.font_size_pt is not None:
        payload["font_size_pt"] = float(node.font_size_pt)
    if node.is_bold:
        payload["is_bold"] = True
    if node.meta:
        payload["meta"] = dict(node.meta)
    if node.children:
        payload["children"] = [_serialize_dom_node_compact(child, cache=cache, dirty_ids=dirty_ids) for child in node.children]

    cache[node.node_id] = payload
    return payload


def _split_kv_header_full_fallback(grid: TableGrid) -> tuple[dict[str, str] | None, TableGrid]:
    """对单元格无序的 TableGrid 回退全量展开方式检测 KV 表头与明细表变点。"""
    rows = grid.to_expanded_rows()
    grouped: dict[int, list[dict[str, Any]]] = {}
    for cell in grid.cells:
        grouped.setdefault(cell.row, []).append(
            {
                "row": cell.row,
                "col": cell.col,
                "text": cell.text,
                "colspan": cell.col_span,
                "rowspan": cell.row_span,
            },
        )
    span_cells_by_row = {row_idx: sorted(cells, key=lambda item: int(item["col"])) for row_idx, cells in grouped.items()}

    kv_pairs: list[tuple[str, str]] = []
    kv_end = 0
    for idx, row in enumerate(rows):
        pair = _extract_kv_pair_from_row(row, row_index=idx, span_cells_by_row=span_cells_by_row)
        if pair is None:
            break
        kv_pairs.append(pair)
        kv_end += 1

    remaining_rows = rows[kv_end:]
    if kv_end >= 1 and len(remaining_rows) >= 2 and all(len(row) >= 3 for row in remaining_rows):
        header_distinct = {cell.strip() for cell in remaining_rows[0] if cell.strip()}
        if len(header_distinct) >= 3:
            kv_header: dict[str, str] = {clean_key: value for clean_key, value in kv_pairs if clean_key}
            remaining_grid = grid.slice_rows(kv_end)
            if remaining_grid is not None:
                return kv_header, remaining_grid
    return None, grid


def split_kv_header_and_detail_grid(grid: TableGrid) -> tuple[dict[str, str] | None, TableGrid]:
    """基于显式 TableGrid 从第 0 行起惰性检测表单 KV 表头与多列明细表变点并解耦（非 KV 大表 O(C) 早停）。"""
    if grid.num_rows < 3 or grid.num_cols < 3:
        return None, grid

    num_cols = grid.num_cols
    cells = grid.cells
    total_cells = len(cells)

    # 先惰性展开第 0 行（O(C) 早停），若第 0 行非 KV 立即返回
    row0 = [""] * num_cols
    row0_seen = [False] * num_cols
    row0_covered = 0
    row0_specs: list[TableCellSpec] = []
    for cell in cells:
        if cell.row != 0:
            if row0_covered >= num_cols:
                break
            continue
        row0_specs.append(cell)
        for c in range(cell.col, min(num_cols, cell.col + cell.col_span)):
            if not row0_seen[c]:
                row0_seen[c] = True
                row0_covered += 1
            if not row0[c]:
                row0[c] = cell.text
        if row0_covered >= num_cols:
            break

    row0_span_map = {
        0: [{"row": c.row, "col": c.col, "text": c.text, "colspan": c.col_span, "rowspan": c.row_span} for c in sorted(row0_specs, key=lambda item: item.col)],
    }
    first_pair = _extract_kv_pair_from_row(row0, row_index=0, span_cells_by_row=row0_span_map)
    if first_pair is None:
        return None, grid

    # 第 0 行为 KV 时按行游标惰性扫描至变点行（不展开剩余数万明细行）
    active_vspans: list[TableCellSpec] = []
    cell_cursor = 0
    kv_pairs: list[tuple[str, str]] = []
    kv_end = 0
    header_row_at_break: list[str] | None = None

    for r_idx in range(grid.num_rows):
        row_vals = [""] * num_cols
        still_active: list[TableCellSpec] = []
        for span_cell in active_vspans:
            if span_cell.row + span_cell.row_span > r_idx:
                for c in range(span_cell.col, min(num_cols, span_cell.col + span_cell.col_span)):
                    if not row_vals[c]:
                        row_vals[c] = span_cell.text
                if span_cell.row + span_cell.row_span > r_idx + 1:
                    still_active.append(span_cell)
        active_vspans = still_active

        row_specs: list[TableCellSpec] = []
        while cell_cursor < total_cells and cells[cell_cursor].row <= r_idx:
            cur_cell = cells[cell_cursor]
            if cur_cell.row < r_idx:
                return _split_kv_header_full_fallback(grid)
            row_specs.append(cur_cell)
            for c in range(cur_cell.col, min(num_cols, cur_cell.col + cur_cell.col_span)):
                if not row_vals[c]:
                    row_vals[c] = cur_cell.text
            if cur_cell.row + cur_cell.row_span > r_idx + 1:
                active_vspans.append(cur_cell)
            cell_cursor += 1

        if cell_cursor < total_cells and cells[cell_cursor].row < r_idx:
            return _split_kv_header_full_fallback(grid)

        row_span_map = {
            r_idx: [
                {"row": c.row, "col": c.col, "text": c.text, "colspan": c.col_span, "rowspan": c.row_span} for c in sorted(row_specs, key=lambda item: item.col)
            ],
        }
        pair = _extract_kv_pair_from_row(row_vals, row_index=r_idx, span_cells_by_row=row_span_map)
        if pair is None:
            header_row_at_break = row_vals
            break
        kv_pairs.append(pair)
        kv_end += 1

    if kv_end >= 1 and (grid.num_rows - kv_end) >= 2 and header_row_at_break is not None:
        header_distinct = {cell.strip() for cell in header_row_at_break if cell.strip()}
        if len(header_distinct) >= 3:
            kv_header: dict[str, str] = {clean_key: value for clean_key, value in kv_pairs if clean_key}
            remaining_grid = grid.slice_rows(kv_end)
            if remaining_grid is not None:
                return kv_header, remaining_grid
    return None, grid


def _estimate_tokens(text: str) -> int:
    """估算文本 Token 数量。"""
    return len(_TOKEN_ESTIMATE_PATTERN.findall(text))


def _sniff_image_mime(image_bytes: bytes) -> str:
    """根据图像字节流魔数推导 MIME 类型。"""
    if image_bytes.startswith(b"\x89PNG\r\n\x1a\n"):
        return "image/png"
    if image_bytes.startswith(b"\xff\xd8\xff"):
        return "image/jpeg"
    if image_bytes.startswith((b"II*\x00", b"MM\x00*", b"II+\x00", b"MM\x00+")):
        return "image/tiff"
    if image_bytes.startswith((b"GIF87a", b"GIF89a")):
        return "image/gif"
    if len(image_bytes) >= 12 and image_bytes[:4] == b"RIFF" and image_bytes[8:12] == b"WEBP":
        return "image/webp"
    return "image/png"


def _build_vision_page_payload(page: DocumentPage, raw_dom: UnifiedDOM, source: SourceRef) -> tuple[bytes, str]:
    """构造传入视觉解析回调的页面原始字节流与 MIME 类型。"""
    page_image_bytes = page.image_bytes
    if isinstance(page_image_bytes, (bytes, bytearray)) and len(page_image_bytes) > 0:
        raw_page_bytes = bytes(page_image_bytes)
        explicit_mime = page.image_mime_type.strip()
        return raw_page_bytes, explicit_mime or _sniff_image_mime(raw_page_bytes)

    doc_format: DocumentFormat | None = None
    if raw_dom.doc_format:
        try:
            doc_format = DocumentFormat(raw_dom.doc_format)
        except ValueError:
            doc_format = None
    page_mime = (_IMAGE_MIME_BY_FORMAT.get(doc_format) if doc_format is not None else None) or source.mime_type or "image/png"
    return source.raw_bytes, page_mime


def _normalize_vision_table(raw_table: Any) -> tuple[list[list[str]], str]:
    """规范化视觉回调回退表格结构为二维字符串矩阵及可选标题。"""
    title = ""
    rows_source: Any = raw_table
    if isinstance(raw_table, dict):
        raw_title = raw_table.get("title")
        if isinstance(raw_title, str):
            title = raw_title.strip()
        rows_source = raw_table.get("rows", [])

    if not isinstance(rows_source, list):
        return [], title

    normalized_rows: list[list[str]] = []
    for row in rows_source:
        if isinstance(row, (list, tuple)):
            cells = [str(cell).strip() for cell in row]
            if any(cells):
                normalized_rows.append(cells)
    return normalized_rows, title


def _resolve_node_bbox(bbox: list[int] | None) -> list[int]:
    """返回规范化 [0, 1000] 边界框拷贝；缺失或格式非法时回退至整页框 [0, 0, 1000, 1000]。"""
    if bbox is not None and len(bbox) == 4:
        return [int(v) for v in bbox]
    return [0, 0, 1000, 1000]


def _merge_bboxes(bboxes: Sequence[list[int] | None]) -> list[int] | None:
    """计算多个可选 [0, 1000] 边界框的最小外接并集；若全部为空则返回 None。"""
    valid = [box for box in bboxes if box is not None and len(box) == 4]
    if not valid:
        return None
    return [
        min(int(box[0]) for box in valid),
        min(int(box[1]) for box in valid),
        max(int(box[2]) for box in valid),
        max(int(box[3]) for box in valid),
    ]


class _WindowedDOMAccumulator:
    """维护跨窗口共享状态的统一 DOM 增量构建器（直接消费原始 2D DOMNode 与 DocumentPage）。"""

    def __init__(
        self,
        raw_dom: UnifiedDOM,
        *,
        source: SourceRef,
        doc_title: str | None = None,
        allow_partial_vision: bool = False,
    ) -> None:
        """初始化跨窗口状态与文档级输出容器。"""
        self.raw_dom = raw_dom
        self.source = source
        self.allow_partial_vision = allow_partial_vision
        self.state = CrossWindowState()
        self.root_nodes: list[DOMNode] = []
        self.page_probes: list[PageProbeReport] = []
        self.warnings: list[dict[str, Any]] = [dict(item) for item in raw_dom.warnings]
        self.body_text_parts: list[str] = []
        self.window_plans: list[dict[str, Any]] = []
        self.inferred_title: str | None = doc_title if doc_title is not None else (raw_dom.doc_title or None)
        self.vision_applied = False
        self._window_emitted_nodes: list[dict[str, Any]] = []
        self._dirty_open_table: DOMNode | None = None
        self._serialized_cache: dict[str, dict[str, Any]] = {}
        self._dirty_node_ids: set[str] = set()
        self._nodes_by_page: dict[int, list[DOMNode]] = {}
        for raw_node in raw_dom.root_nodes:
            self._nodes_by_page.setdefault(raw_node.page_no, []).append(raw_node)

    def begin_window(self) -> None:
        """重置当前窗口的增量节点记录，避免检查点导出阶段重复全树扫描。"""
        self._window_emitted_nodes = []

    def record_window_plan(self, plan: PageWindowPlan) -> None:
        """记录已执行的窗口计划供最终 UnifiedDOM 追溯。"""
        self.window_plans.append(plan.to_dict())

    def _next_node_id(self) -> str:
        """分配单调递增的节点唯一标识。"""
        self.state.node_counter += 1
        return f"n{self.state.node_counter}"

    def _record_emitted(self, node: DOMNode) -> None:
        """记录窗口增量节点摘要供检查点持久化。"""
        self._window_emitted_nodes.append(
            {
                "node_id": node.node_id,
                "parent_id": node.parent_id,
                "kind": node.kind,
                "title": node.title,
                "page_no": node.page_no,
                "layer": str(node.layer),
            },
        )

    def _mark_node_dirty(self, node: DOMNode) -> None:
        """标记节点及当前标题栈上的全部祖先为脏节点，以支持增量检查点子树缓存复用。"""
        self._dirty_node_ids.add(node.node_id)
        for ancestor in self.state.heading_stack:
            self._dirty_node_ids.add(ancestor.node_id)

    def _flush_open_table_text(self) -> None:
        """延迟刷新已拼接续表的展示文本（避免每拼接一页重渲染整表）。"""
        table_node = self._dirty_open_table
        if table_node is not None and table_node.table_grid is not None:
            table_node.text = "\n".join(" | ".join(row) for row in table_node.table_grid.to_expanded_rows())
            self._mark_node_dirty(table_node)
        self._dirty_open_table = None

    def _attach_node(self, node: DOMNode) -> None:
        """将新节点挂载至当前活动标题栈顶或根节点列表。"""
        if self.state.heading_stack:
            parent = self.state.heading_stack[-1]
            node.parent_id = parent.node_id
            parent.children.append(node)
        else:
            node.parent_id = None
            self.root_nodes.append(node)
        self._mark_node_dirty(node)
        self._record_emitted(node)

    def _append_isolated_node(self, node: DOMNode) -> None:
        """将隔离层节点直接挂载至根节点列表并记录增量摘要。"""
        node.parent_id = None
        self.root_nodes.append(node)
        self._dirty_node_ids.add(node.node_id)
        self._record_emitted(node)

    def _clear_open_table(self) -> None:
        """关闭当前跨页开放表格上下文并按需刷新延迟渲染的表文本。"""
        self._flush_open_table_text()
        self.state.open_table = None

    def _push_heading(
        self,
        level: int,
        heading_title: str,
        page_no: int,
        *,
        precision: BBoxPrecision = BBoxPrecision.EXACT_ELEMENT,
        bbox: list[int] | None = None,
        group_bbox: list[int] | None = None,
        polygon: list[list[int]] | None = None,
        heading_source: str = "",
        style_name: str = "",
        font_size_pt: float | None = None,
        is_bold: bool = False,
        meta: dict[str, Any] | None = None,
    ) -> None:
        """向标题栈压入标题节点，并结束之前可能开放的跨页表格。"""
        self._clear_open_table()
        if self.inferred_title is None and level == 1:
            self.inferred_title = heading_title
        while self.state.heading_stack and self.state.heading_stack[-1].level >= level:
            self.state.heading_stack.pop()
        node_meta: dict[str, Any] = dict(meta) if meta else {}
        if heading_source:
            node_meta["heading_source"] = heading_source
        has_box = bbox is not None and len(bbox) == 4 and precision != BBoxPrecision.PAGE_ANCHOR
        resolved_bbox = _resolve_node_bbox(bbox) if has_box else [0, 0, 1000, 1000]
        heading_node = DOMNode(
            node_id=self._next_node_id(),
            parent_id=None,
            kind="heading",
            title=heading_title,
            text="",
            level=level,
            layer=ContentLayer.BODY,
            page_no=page_no,
            bbox=resolved_bbox,
            body_bbox=[int(v) for v in bbox] if has_box and bbox is not None else None,
            group_bbox=list(group_bbox) if group_bbox is not None and len(group_bbox) == 4 else None,
            polygon=polygon,
            precision=precision,
            style_name=style_name,
            font_size_pt=font_size_pt,
            is_bold=is_bold,
            meta=node_meta,
        )
        self._attach_node(heading_node)
        self.state.heading_stack.append(heading_node)

    def _attach_figure(
        self,
        *,
        text: str,
        page_no: int,
        asset_ref: str = "",
        caption: str = "",
        table_grid: TableGrid | None = None,
        precision: BBoxPrecision = BBoxPrecision.REGION_BAND,
        bbox: list[int] | None = None,
        group_bbox: list[int] | None = None,
        polygon: list[list[int]] | None = None,
        meta: dict[str, Any] | None = None,
    ) -> None:
        """原位挂载文档内嵌图表/示意图节点到当前章节并保留资产引用与题注元数据。"""
        self._clear_open_table()
        merged_meta: dict[str, Any] = dict(meta) if meta else {}
        if caption and "caption" not in merged_meta:
            merged_meta["caption"] = caption
        has_box = bbox is not None and len(bbox) == 4 and precision != BBoxPrecision.PAGE_ANCHOR
        fig_node = DOMNode(
            node_id=self._next_node_id(),
            parent_id=None,
            kind="figure",
            title=caption,
            text=text,
            level=(self.state.heading_stack[-1].level + 1) if self.state.heading_stack else 1,
            layer=ContentLayer.BODY,
            page_no=page_no,
            bbox=_resolve_node_bbox(bbox) if has_box else [0, 0, 1000, 1000],
            body_bbox=[int(v) for v in bbox] if has_box and bbox is not None else None,
            group_bbox=list(group_bbox) if group_bbox is not None and len(group_bbox) == 4 else None,
            polygon=polygon,
            precision=precision if has_box else BBoxPrecision.PAGE_ANCHOR,
            table_grid=table_grid,
            asset_ref=asset_ref or None,
            meta=merged_meta,
        )
        self._attach_node(fig_node)

    def _try_stitch_continuation_grid(
        self,
        detail_grid: TableGrid,
        page_no: int,
        *,
        explicit_title: str = "",
        is_continuation_hint: bool = False,
    ) -> bool:
        """当当前表格为上一页/上一窗口开放表格的续表时使用 TableGrid 拓扑拼接并剥离重复表头。"""
        open_table = self.state.open_table
        if open_table is None or open_table.table_grid is None or open_table.table_grid.num_rows <= 0:
            return False
        if page_no > self.state.open_table_last_page + 1:
            self._clear_open_table()
            return False

        prev_grid = open_table.table_grid
        prev_header = prev_grid.header_row_expanded()
        detail_header = detail_grid.header_row_expanded()
        if not prev_header or not detail_header:
            return False

        explicit_continuation = is_continuation_hint or _is_continuation_caption(explicit_title)
        first_row_repeats_header = len(detail_header) == len(prev_header) and _rows_equal(detail_header, prev_header)
        has_row0_caret = (bool(detail_header) and detail_header[0].strip() == "^") or (
            not detail_grid.explicit_vmerge_only and any(val.strip() == "^" for val in detail_header)
        )
        first_row_continues_vmerge = len(detail_header) == len(prev_header) and has_row0_caret
        if not explicit_continuation and not first_row_repeats_header and not first_row_continues_vmerge:
            return False

        start_idx = 1 if first_row_repeats_header else 0
        if start_idx < detail_grid.num_rows:
            open_table.table_grid = _ensure_grid_row_pages(prev_grid.append_grid(detail_grid, skip_leading_rows=start_idx, page_no=page_no), page_no)
            self._dirty_open_table = open_table
            self._mark_node_dirty(open_table)
        self.state.open_table_last_page = page_no
        return True

    def _attach_table_grid(
        self,
        grid: TableGrid,
        page_no: int,
        *,
        explicit_title: str = "",
        is_continuation_hint: bool = False,
        precision: BBoxPrecision = BBoxPrecision.EXACT_ELEMENT,
        bbox: list[int] | None = None,
        group_bbox: list[int] | None = None,
        polygon: list[list[int]] | None = None,
        vision_provider: str | None = None,
        raw_node: DOMNode | None = None,
    ) -> None:
        """挂载显式 TableGrid 表格节点；命中跨页/跨窗续表条件时直接拼接既有表格拓扑。"""
        if grid.num_rows <= 0 or not grid.cells:
            return
        normalized_grid = _ensure_grid_row_pages(grid, page_no)
        kv_header, detail_grid = split_kv_header_and_detail_grid(normalized_grid)
        if detail_grid.num_rows <= 0 or not detail_grid.cells:
            return

        if kv_header is None and self._try_stitch_continuation_grid(
            detail_grid,
            page_no,
            explicit_title=explicit_title,
            is_continuation_hint=is_continuation_hint,
        ):
            return

        table_text = "\n".join(" | ".join(row) for row in detail_grid.to_expanded_rows())
        fallback_title = self.state.heading_stack[-1].title if self.state.heading_stack else "表格"
        has_box = bbox is not None and len(bbox) == 4 and precision != BBoxPrecision.PAGE_ANCHOR
        effective_box = group_bbox if (group_bbox is not None and len(group_bbox) == 4) else bbox
        resolved_bbox = _resolve_node_bbox(effective_box) if has_box else [0, 0, 1000, 1000]
        node_meta: dict[str, Any] = dict(raw_node.meta) if raw_node is not None else {}
        if vision_provider:
            node_meta["vision_provider"] = vision_provider
        table_node = DOMNode(
            node_id=self._next_node_id(),
            parent_id=None,
            kind="table",
            title=explicit_title or fallback_title,
            text=table_text,
            level=(self.state.heading_stack[-1].level + 1) if self.state.heading_stack else 1,
            layer=ContentLayer.BODY,
            page_no=page_no,
            bbox=resolved_bbox,
            body_bbox=[int(v) for v in bbox] if has_box and bbox is not None else None,
            group_bbox=list(group_bbox) if group_bbox is not None and len(group_bbox) == 4 else None,
            polygon=polygon,
            precision=precision if has_box else BBoxPrecision.PAGE_ANCHOR,
            table_grid=detail_grid,
            kv_header=kv_header,
            style_name=raw_node.style_name if raw_node is not None else "",
            font_size_pt=raw_node.font_size_pt if raw_node is not None else None,
            is_bold=raw_node.is_bold if raw_node is not None else False,
            meta=node_meta,
        )
        self._attach_node(table_node)
        self.state.open_table = table_node
        self.state.open_table_last_page = page_no

    def _attach_paragraph(
        self,
        text: str,
        page_no: int,
        *,
        precision: BBoxPrecision = BBoxPrecision.EXACT_ELEMENT,
        bbox: list[int] | None = None,
        group_bbox: list[int] | None = None,
        polygon: list[list[int]] | None = None,
        kind: str = "paragraph",
        title: str = "",
        meta: dict[str, Any] | None = None,
        table_grid: TableGrid | None = None,
        asset_ref: str | None = None,
        style_name: str = "",
        font_size_pt: float | None = None,
        is_bold: bool = False,
    ) -> None:
        """挂载正文段落/公式/印章/图件节点，并结束之前可能开放的跨页表格。"""
        cleaned = text.strip()
        if not cleaned and table_grid is None and not asset_ref:
            return
        self._clear_open_table()
        has_box = precision != BBoxPrecision.PAGE_ANCHOR
        effective_box = group_bbox or bbox
        resolved_bbox = _resolve_node_bbox(effective_box) if has_box else [0, 0, 1000, 1000]
        para_node = DOMNode(
            node_id=self._next_node_id(),
            parent_id=None,
            kind=kind,
            title=title,
            text=cleaned,
            level=(self.state.heading_stack[-1].level + 1) if self.state.heading_stack else 1,
            layer=ContentLayer.BODY,
            page_no=page_no,
            bbox=resolved_bbox,
            body_bbox=[int(v) for v in bbox] if has_box and bbox is not None and len(bbox) == 4 else None,
            group_bbox=list(group_bbox) if group_bbox is not None and len(group_bbox) == 4 else None,
            polygon=polygon,
            precision=precision if has_box else BBoxPrecision.PAGE_ANCHOR,
            table_grid=table_grid,
            asset_ref=asset_ref or None,
            style_name=style_name,
            font_size_pt=font_size_pt,
            is_bold=is_bold,
            meta=dict(meta) if meta else {},
        )
        self._attach_node(para_node)

    def _parse_lines_into_dom(
        self,
        page_text: str,
        page_no: int,
        *,
        precision: BBoxPrecision = BBoxPrecision.EXACT_ELEMENT,
        has_following_tables: bool = False,
        bbox: list[int] | None = None,
    ) -> str | None:
        """按行解析正文文本为标题、段落与表格（管道表格直接构造显式 TableGrid）。"""
        lines = page_text.splitlines()
        idx = 0
        paragraph_buffer: list[str] = []
        pending_continuation_caption: str | None = None

        def _flush_paragraph() -> None:
            if not paragraph_buffer:
                return
            merged = "\n".join(paragraph_buffer).strip()
            paragraph_buffer.clear()
            if merged:
                self._attach_paragraph(merged, page_no, precision=precision, bbox=bbox)

        def _next_nonempty_line(start_idx: int) -> str | None:
            probe = start_idx
            while probe < len(lines):
                candidate = lines[probe].strip()
                if candidate:
                    return candidate
                probe += 1
            return None

        while idx < len(lines):
            stripped = lines[idx].strip()
            if not stripped:
                _flush_paragraph()
                idx += 1
                continue

            if _is_markdown_table_line(stripped):
                _flush_paragraph()
                raw_table_rows: list[list[str]] = []
                while idx < len(lines):
                    row_line = lines[idx].strip()
                    if not row_line or "|" not in row_line:
                        break
                    if not _TABLE_SEP_PATTERN.match(row_line):
                        parsed_row = _parse_table_row(row_line)
                        if any(cell for cell in parsed_row):
                            raw_table_rows.append(parsed_row)
                    idx += 1
                caption = pending_continuation_caption or ""
                pending_continuation_caption = None
                grid = _grid_from_rows(raw_table_rows, page_no=page_no)
                if grid is not None:
                    self._attach_table_grid(
                        grid,
                        page_no,
                        explicit_title=caption,
                        is_continuation_hint=bool(caption),
                        precision=precision,
                        bbox=bbox,
                    )
                continue

            if _is_continuation_caption(stripped):
                upcoming = _next_nonempty_line(idx + 1)
                if (upcoming is not None and _is_markdown_table_line(upcoming)) or (upcoming is None and has_following_tables):
                    _flush_paragraph()
                    pending_continuation_caption = stripped
                    idx += 1
                    continue

            heading_info = _detect_heading(stripped)
            if heading_info is not None:
                _flush_paragraph()
                pending_continuation_caption = None
                level, heading_title = heading_info
                self._push_heading(level, heading_title, page_no, precision=precision, bbox=bbox)
                idx += 1
                continue

            pending_continuation_caption = None
            paragraph_buffer.append(stripped)
            idx += 1

        _flush_paragraph()
        return pending_continuation_caption

    def _attach_raw_nodes(self, nodes: Sequence[DOMNode], page_no: int) -> None:
        """将页面正文层原始 2D DOMNode 流挂载到统一 DOM 树并保留样式/坐标/表格拓扑。"""
        nodes = _coalesce_pipe_table_paragraphs(nodes, page_no)
        pending_continuation_caption: str | None = None
        total = len(nodes)

        def _next_is_table(idx: int) -> bool:
            probe = idx + 1
            return probe < total and nodes[probe].kind == "table"

        for idx, node in enumerate(nodes):
            if node.kind == "table":
                grid = node.table_grid
                if grid is None:
                    continue
                explicit_title = node.title or pending_continuation_caption or ""
                is_hint = bool(pending_continuation_caption) or _is_continuation_caption(explicit_title)
                pending_continuation_caption = None
                self._attach_table_grid(
                    grid,
                    page_no,
                    explicit_title=explicit_title,
                    is_continuation_hint=is_hint,
                    precision=node.precision,
                    bbox=node.body_bbox if node.body_bbox is not None else node.bbox,
                    group_bbox=node.group_bbox,
                    polygon=node.polygon,
                    vision_provider=str(node.meta.get("vision_provider") or "") or None,
                    raw_node=node,
                )
                continue

            if node.kind == "heading":
                heading_title = (node.title or node.text).strip()
                if not heading_title:
                    continue
                if _is_continuation_caption(heading_title) and _next_is_table(idx):
                    pending_continuation_caption = heading_title
                    continue
                pending_continuation_caption = None
                self._push_heading(
                    node.level or 1,
                    heading_title,
                    page_no,
                    precision=node.precision,
                    bbox=node.body_bbox if node.body_bbox is not None else node.bbox,
                    group_bbox=node.group_bbox,
                    polygon=node.polygon,
                    heading_source=str(node.meta.get("heading_source") or "") or "native",
                    style_name=node.style_name,
                    font_size_pt=node.font_size_pt,
                    is_bold=node.is_bold,
                    meta=node.meta,
                )
                continue

            if node.kind == "figure":
                fig_text = node.text.strip()
                caption = node.title.strip()
                if not (fig_text or node.asset_ref or node.table_grid or caption):
                    continue
                self._attach_figure(
                    text=fig_text,
                    page_no=page_no,
                    asset_ref=node.asset_ref or "",
                    caption=caption,
                    table_grid=node.table_grid,
                    precision=node.precision,
                    bbox=node.body_bbox if node.body_bbox is not None else node.bbox,
                    group_bbox=node.group_bbox,
                    polygon=node.polygon,
                    meta=node.meta,
                )
                continue

            para_text = node.text.strip()
            if not para_text:
                if node.table_grid is not None or node.asset_ref:
                    self._attach_paragraph(
                        "",
                        page_no,
                        precision=node.precision,
                        bbox=node.body_bbox,
                        group_bbox=node.group_bbox,
                        polygon=node.polygon,
                        kind=node.kind,
                        title=node.title,
                        meta=node.meta,
                        table_grid=node.table_grid,
                        asset_ref=node.asset_ref,
                        style_name=node.style_name,
                        font_size_pt=node.font_size_pt,
                        is_bold=node.is_bold,
                    )
                continue
            para_lines = [line.strip() for line in para_text.splitlines() if line.strip()]
            if "\n" not in para_text:
                if _is_continuation_caption(para_text) and _next_is_table(idx):
                    pending_continuation_caption = para_text
                    continue
                heading_source = str(node.meta.get("heading_source") or "")
                if heading_source != "list_item":
                    heading_info = _detect_heading(
                        para_text,
                        style_name=node.style_name,
                        raw_level=node.level,
                        heading_source=heading_source,
                    )
                    if heading_info is not None:
                        pending_continuation_caption = None
                        self._push_heading(
                            heading_info[0],
                            heading_info[1],
                            page_no,
                            precision=node.precision,
                            bbox=node.body_bbox if node.body_bbox is not None else node.bbox,
                            group_bbox=node.group_bbox,
                            polygon=node.polygon,
                            heading_source="regex",
                            style_name=node.style_name,
                            font_size_pt=node.font_size_pt,
                            is_bold=node.is_bold,
                            meta=node.meta,
                        )
                        continue
                pending_continuation_caption = None
                self._attach_paragraph(
                    para_text,
                    page_no,
                    precision=node.precision,
                    bbox=node.body_bbox if node.body_bbox is not None else node.bbox,
                    group_bbox=node.group_bbox,
                    polygon=node.polygon,
                    kind=node.kind,
                    title=node.title,
                    meta=node.meta,
                    table_grid=node.table_grid,
                    asset_ref=node.asset_ref,
                    style_name=node.style_name,
                    font_size_pt=node.font_size_pt,
                    is_bold=node.is_bold,
                )
            elif any(
                _detect_heading(line, style_name=node.style_name) is not None or _is_continuation_caption(line) or _is_markdown_table_line(line)
                for line in para_lines
            ):
                trailing = self._parse_lines_into_dom(
                    para_text,
                    page_no,
                    precision=node.precision,
                    has_following_tables=_next_is_table(idx),
                    bbox=node.body_bbox if node.body_bbox is not None else node.bbox,
                )
                if trailing:
                    pending_continuation_caption = trailing
            else:
                self._attach_paragraph(
                    para_text,
                    page_no,
                    precision=node.precision,
                    bbox=node.body_bbox if node.body_bbox is not None else node.bbox,
                    group_bbox=node.group_bbox,
                    polygon=node.polygon,
                    kind=node.kind,
                    title=node.title,
                    meta=node.meta,
                    table_grid=node.table_grid,
                    asset_ref=node.asset_ref,
                    style_name=node.style_name,
                    font_size_pt=node.font_size_pt,
                    is_bold=node.is_bold,
                )

    def _attach_isolated_layer_node(self, node: DOMNode, page_no: int, *, source_label: str = "") -> None:
        """将非正文层（不可见/备注/页眉页脚）节点隔离挂载至根节点列表并保留全部属性。"""
        default_titles = {
            ContentLayer.INVISIBLE: f"第{page_no}页不可见文本层",
            ContentLayer.NOTES: f"第{page_no}页备注",
            ContentLayer.FURNITURE: f"第{page_no}页页眉页脚",
        }
        title = node.title.strip() or default_titles.get(node.layer, node.kind)
        meta: dict[str, Any] = dict(node.meta)
        if source_label:
            meta.setdefault("vision_provider", source_label)
        isolated = DOMNode(
            node_id=self._next_node_id(),
            parent_id=None,
            kind=node.kind,
            title=title,
            text=node.text.strip(),
            level=node.level or 1,
            layer=node.layer,
            page_no=page_no,
            bbox=list(node.bbox),
            body_bbox=list(node.body_bbox) if node.body_bbox is not None else None,
            group_bbox=list(node.group_bbox) if node.group_bbox is not None else None,
            polygon=node.polygon,
            precision=node.precision,
            table_grid=node.table_grid,
            asset_ref=node.asset_ref,
            style_name=node.style_name,
            font_size_pt=node.font_size_pt,
            is_bold=node.is_bold,
            meta=meta,
        )
        self._append_isolated_node(isolated)

    def _attach_isolated_layers(self, page_no: int) -> None:
        """隔离挂载页面原始非正文层节点（PDF 隐形层、演讲备注层与页眉页脚 FURNITURE 层）。"""
        for node in self._nodes_by_page.get(page_no, ()):
            if node.layer == ContentLayer.BODY:
                continue
            if not (node.text.strip() or node.title.strip() or node.table_grid is not None or node.asset_ref):
                continue
            self._attach_isolated_layer_node(node, page_no)

    def _apply_vision_resolution(self, page: DocumentPage, resolved: VisionResolvedPage) -> bool:
        """应用单页结构化 2D 视觉解析节点、记录降级告警并挂载精确块级坐标节点。"""
        page_index = page.page_no
        if resolved.degraded:
            self.warnings.append(
                {
                    "code": "VISION_DEGRADED",
                    "page_no": page_index,
                    "provider": resolved.provider_kind,
                    "precision": resolved.bbox_precision.value,
                    "message": (
                        f"第 {page_index} 页视觉解析发生降级（provider={resolved.provider_kind or 'unknown'}, precision={resolved.bbox_precision.value}）"
                    ),
                },
            )

        if resolved.nodes:
            active_nodes = [node for node in resolved.nodes if not bool(node.meta.get("failed"))]
            body_fragments: list[str] = []
            for node in active_nodes:
                if node.layer == ContentLayer.FURNITURE or node.kind == "furniture":
                    continue
                if node.table_grid is not None:
                    body_fragments.append("\n".join(" | ".join(row) for row in node.table_grid.to_expanded_rows()))
                elif node.kind == "heading":
                    heading_text = (node.title or node.text).strip()
                    if heading_text:
                        body_fragments.append(heading_text)
                elif node.text.strip():
                    body_fragments.append(node.text.strip())
            combined_text = "\n".join(part for part in body_fragments if part)
            has_figure_like = any(node.kind in {"figure", "chart"} for node in active_nodes)
            if not combined_text and not has_figure_like and not active_nodes:
                return False
            if not combined_text and not has_figure_like and all(node.layer == ContentLayer.FURNITURE or node.kind == "furniture" for node in active_nodes):
                return False

            is_garbled, bad_ratio, cjk_cov = probe_text_garbled(combined_text)
            visible_chars = len(re.sub(r"\s+", "", combined_text))
            self.page_probes.append(
                PageProbeReport(
                    page_no=page_index,
                    visible_chars=visible_chars,
                    bad_char_ratio=bad_ratio,
                    cjk_coverage=cjk_cov,
                    is_garbled=is_garbled,
                    needs_vision=is_garbled,
                    has_red_seal=page.has_red_seal or any(node.kind == "seal" for node in active_nodes),
                    vision_provider=resolved.provider_kind or None,
                    bbox_precision=resolved.bbox_precision.value,
                ),
            )
            if combined_text:
                self.body_text_parts.append(combined_text)

            pending_caption = ""
            for node in resolved.nodes:
                if bool(node.meta.get("failed")):
                    self.warnings.append(
                        {
                            "code": "VISION_BLOCK_FAILED",
                            "page_no": page_index,
                            "kind": node.kind or "paragraph",
                            "provider": resolved.provider_kind,
                            "message": f"第 {page_index} 页单视觉块解析失败，已隔离保留其余块",
                        },
                    )
                    continue

                if node.layer != ContentLayer.BODY or node.kind == "furniture":
                    self._attach_isolated_layer_node(node, page_index, source_label=resolved.provider_kind)
                    continue

                block_precision = (
                    BBoxPrecision.PAGE_ANCHOR
                    if resolved.bbox_precision == BBoxPrecision.PAGE_ANCHOR
                    else (node.precision if node.body_bbox is not None else BBoxPrecision.PAGE_ANCHOR)
                )
                block_bbox = node.body_bbox if node.body_bbox is not None else node.bbox
                block_text = node.text.strip()
                block_title = node.title.strip()

                if node.kind == "heading":
                    if pending_caption:
                        self._attach_paragraph(pending_caption, page_index, precision=block_precision, bbox=block_bbox)
                        pending_caption = ""
                    heading_title = (block_title or block_text).lstrip("#").strip()
                    if heading_title:
                        self._push_heading(
                            max(1, min(6, node.level or 2)),
                            heading_title,
                            page_index,
                            precision=block_precision,
                            bbox=block_bbox,
                            group_bbox=node.group_bbox,
                            polygon=node.polygon,
                            heading_source=f"vision:{resolved.provider_kind or 'layout'}",
                            style_name=node.style_name,
                            font_size_pt=node.font_size_pt,
                            is_bold=node.is_bold,
                            meta=node.meta,
                        )
                    continue

                if node.kind == "caption":
                    if block_text or block_title:
                        pending_caption = block_text or block_title
                    continue

                if node.kind == "table" or node.table_grid is not None:
                    caption = block_title or pending_caption
                    pending_caption = ""
                    if node.table_grid is not None:
                        self._attach_table_grid(
                            node.table_grid,
                            page_index,
                            explicit_title=caption,
                            is_continuation_hint=bool(caption and _is_continuation_caption(caption)),
                            precision=block_precision,
                            bbox=block_bbox,
                            group_bbox=node.group_bbox,
                            polygon=node.polygon,
                            vision_provider=resolved.provider_kind or None,
                            raw_node=node,
                        )
                    elif block_text:
                        self._attach_paragraph(
                            block_text,
                            page_index,
                            precision=block_precision,
                            bbox=block_bbox,
                            group_bbox=node.group_bbox,
                            polygon=node.polygon,
                            kind="table",
                            title=caption,
                            meta=node.meta,
                            style_name=node.style_name,
                            font_size_pt=node.font_size_pt,
                            is_bold=node.is_bold,
                        )
                    continue

                if node.kind in {"formula", "seal", "chart", "figure"}:
                    node_meta: dict[str, Any] = dict(node.meta)
                    if resolved.provider_kind:
                        node_meta["vision_provider"] = resolved.provider_kind
                    caption = block_title or pending_caption
                    pending_caption = ""
                    if block_text or caption or node.asset_ref or node.table_grid is not None:
                        self._attach_paragraph(
                            block_text or caption,
                            page_index,
                            precision=block_precision,
                            bbox=block_bbox,
                            group_bbox=node.group_bbox,
                            polygon=node.polygon,
                            kind=node.kind,
                            title=caption,
                            meta=node_meta,
                            table_grid=node.table_grid,
                            asset_ref=node.asset_ref,
                            style_name=node.style_name,
                            font_size_pt=node.font_size_pt,
                            is_bold=node.is_bold,
                        )
                    continue

                if block_text:
                    if pending_caption:
                        self._attach_paragraph(pending_caption, page_index, precision=block_precision, bbox=block_bbox)
                        pending_caption = ""
                    if resolved.bbox_precision == BBoxPrecision.PAGE_ANCHOR and ("\n" in block_text or block_text.startswith("#")):
                        self._parse_lines_into_dom(block_text, page_index, precision=block_precision, bbox=block_bbox)
                    else:
                        self._attach_paragraph(
                            block_text,
                            page_index,
                            precision=block_precision,
                            bbox=block_bbox,
                            group_bbox=node.group_bbox,
                            polygon=node.polygon,
                            kind=node.kind,
                            title=block_title,
                            meta=node.meta,
                            table_grid=node.table_grid,
                            asset_ref=node.asset_ref,
                            style_name=node.style_name,
                            font_size_pt=node.font_size_pt,
                            is_bold=node.is_bold,
                        )

            if pending_caption:
                self._attach_paragraph(pending_caption, page_index, precision=resolved.bbox_precision)
            self.vision_applied = True
            return True

        cleaned_text = resolved.text.strip()
        normalized_tables: list[tuple[list[list[str]], str]] = []
        for raw_tbl in resolved.tables:
            rows, tbl_title = _normalize_vision_table(raw_tbl)
            if rows:
                normalized_tables.append((rows, tbl_title))
        if not cleaned_text and not normalized_tables:
            return False

        table_text_fragments = ["\n".join(" | ".join(row) for row in rows) for rows, _ in normalized_tables]
        combined_text = "\n".join(part for part in [cleaned_text, *table_text_fragments] if part)
        is_garbled, bad_ratio, cjk_cov = probe_text_garbled(combined_text)
        visible_chars = len(re.sub(r"\s+", "", combined_text))
        self.page_probes.append(
            PageProbeReport(
                page_no=page_index,
                visible_chars=visible_chars,
                bad_char_ratio=bad_ratio,
                cjk_coverage=cjk_cov,
                is_garbled=is_garbled,
                needs_vision=is_garbled,
                has_red_seal=page.has_red_seal,
                vision_provider=resolved.provider_kind or None,
                bbox_precision=resolved.bbox_precision.value,
            ),
        )
        self.body_text_parts.append(combined_text)

        trailing_caption: str | None = None
        if cleaned_text:
            trailing_caption = self._parse_lines_into_dom(
                cleaned_text,
                page_index,
                precision=resolved.bbox_precision,
                has_following_tables=bool(normalized_tables),
            )
        for tbl_idx, (rows, tbl_title) in enumerate(normalized_tables):
            caption = tbl_title or (trailing_caption if tbl_idx == 0 and trailing_caption else "")
            grid = _grid_from_rows(rows, page_no=page_index)
            if grid is not None:
                self._attach_table_grid(
                    grid,
                    page_index,
                    explicit_title=caption,
                    is_continuation_hint=bool(caption and _is_continuation_caption(caption)),
                    precision=resolved.bbox_precision,
                    vision_provider=resolved.provider_kind or None,
                )
        self.vision_applied = True
        return True

    def process_page(
        self,
        page: DocumentPage,
        *,
        vision_texts: dict[int, str] | None = None,
        vision_precisions: dict[int, BBoxPrecision] | None = None,
        vision_providers: dict[int, str] | None = None,
        resolved_vision: VisionResolvedPage | None = None,
    ) -> None:
        """处理单个 DocumentPage 并增量更新 DOM 节点树、探针报告与跨页状态。"""
        page_index = page.page_no
        if self.state.open_table is not None and page_index > self.state.open_table_last_page + 1:
            self._clear_open_table()

        ocr_text = vision_texts.get(page_index, "").strip() if vision_texts else ""
        page_precision = (vision_precisions or {}).get(page_index, BBoxPrecision.EXACT_ELEMENT)
        page_provider = (vision_providers or {}).get(page_index) or None

        if page.is_scan_page:
            if resolved_vision is not None and resolved_vision.nodes and self._apply_vision_resolution(page, resolved_vision):
                pass
            elif ocr_text:
                is_garbled, bad_ratio, cjk_cov = probe_text_garbled(ocr_text)
                visible_chars = len(re.sub(r"\s+", "", ocr_text))
                self.page_probes.append(
                    PageProbeReport(
                        page_no=page_index,
                        visible_chars=visible_chars,
                        bad_char_ratio=bad_ratio,
                        cjk_coverage=cjk_cov,
                        is_garbled=is_garbled,
                        needs_vision=is_garbled,
                        has_red_seal=page.has_red_seal,
                        vision_provider=page_provider,
                        bbox_precision=page_precision.value,
                    ),
                )
                self.body_text_parts.append(ocr_text)
                self._parse_lines_into_dom(ocr_text, page_index, precision=page_precision)
            elif resolved_vision is not None and self._apply_vision_resolution(page, resolved_vision):
                pass
            else:
                self.page_probes.append(
                    PageProbeReport(
                        page_no=page_index,
                        visible_chars=0,
                        bad_char_ratio=0.0,
                        cjk_coverage=1.0,
                        is_garbled=False,
                        needs_vision=True,
                        has_red_seal=page.has_red_seal,
                        vision_provider=None,
                        bbox_precision=BBoxPrecision.PAGE_ANCHOR.value,
                    ),
                )
                if self.allow_partial_vision:
                    self._clear_open_table()
                    skip_node = DOMNode(
                        node_id=self._next_node_id(),
                        parent_id=None,
                        kind="NodeVisionSkip",
                        title=f"第{page_index}页扫描页占位",
                        text=f"[第{page_index}页为扫描页，当前无可用视觉解析服务，已跳过该页识别]",
                        level=1,
                        layer=ContentLayer.BODY,
                        page_no=page_index,
                        precision=BBoxPrecision.PAGE_ANCHOR,
                    )
                    self._attach_node(skip_node)
                    self.warnings.append(
                        {
                            "code": "VISION_SKIP_PAGE",
                            "page_no": page_index,
                            "node_id": skip_node.node_id,
                            "message": f"第 {page_index} 页为扫描页，已插入 NodeVisionSkip 占位符",
                        },
                    )
        else:
            page_text = page.raw_text
            if page.probe is not None:
                is_garbled = page.probe.is_garbled
                bad_ratio = page.probe.bad_char_ratio
                cjk_cov = page.probe.cjk_coverage
                cached_visible_chars: int | None = page.probe.visible_chars
            else:
                is_garbled, bad_ratio, cjk_cov = probe_text_garbled(page_text)
                cached_visible_chars = None
            if is_garbled and resolved_vision is not None and resolved_vision.nodes and self._apply_vision_resolution(page, resolved_vision):
                pass
            elif is_garbled and ocr_text:
                ocr_garbled, ocr_bad_ratio, ocr_cjk_cov = probe_text_garbled(ocr_text)
                self.page_probes.append(
                    PageProbeReport(
                        page_no=page_index,
                        visible_chars=len(re.sub(r"\s+", "", ocr_text)),
                        bad_char_ratio=ocr_bad_ratio,
                        cjk_coverage=ocr_cjk_cov,
                        is_garbled=ocr_garbled,
                        needs_vision=ocr_garbled,
                        has_red_seal=page.has_red_seal,
                        vision_provider=page_provider,
                        bbox_precision=page_precision.value,
                    ),
                )
                self.body_text_parts.append(ocr_text)
                self._parse_lines_into_dom(ocr_text, page_index, precision=page_precision)
            elif is_garbled and resolved_vision is not None and self._apply_vision_resolution(page, resolved_vision):
                pass
            else:
                visible_chars = cached_visible_chars if cached_visible_chars is not None else len(re.sub(r"\s+", "", page_text))
                self.page_probes.append(
                    PageProbeReport(
                        page_no=page_index,
                        visible_chars=visible_chars,
                        bad_char_ratio=bad_ratio,
                        cjk_coverage=cjk_cov,
                        is_garbled=is_garbled,
                        needs_vision=is_garbled,
                        has_red_seal=page.has_red_seal,
                        vision_provider="native",
                        bbox_precision=page_precision.value,
                    ),
                )
                if is_garbled:
                    self.warnings.append(
                        {
                            "code": "GARBLED_TEXT_DETECTED",
                            "page_no": page_index,
                            "bad_char_ratio": bad_ratio,
                            "cjk_coverage": cjk_cov,
                            "message": f"第 {page_index} 页检测到乱码特征，建议启用视觉 OCR 复核",
                        },
                    )
                if page_text.strip():
                    self.body_text_parts.append(page_text)

                raw_body_nodes = [node for node in self._nodes_by_page.get(page_index, ()) if node.layer == ContentLayer.BODY]
                if raw_body_nodes and self.raw_dom.doc_format != DocumentFormat.TEXT.value:
                    self._attach_raw_nodes(raw_body_nodes, page_index)
                else:
                    self._parse_lines_into_dom(page_text, page_index, precision=page_precision)

        self._attach_isolated_layers(page_index)

    def build_window_checkpoint(
        self,
        plan: PageWindowPlan,
        *,
        coalesced_vision_ranges: list[tuple[int, int]],
        nodes_before: int,
    ) -> dict[str, Any]:
        """构造单窗口执行结束后的可序列化检查点摘要字典。"""
        return {
            "window_index": plan.window_index,
            "page_start": plan.page_start,
            "page_end": plan.page_end,
            "page_count": len(plan.page_nos),
            "shrink_reason": plan.shrink_reason,
            "coalesced_vision_ranges": [[start, end] for start, end in coalesced_vision_ranges],
            "active_heading_path": [node.title for node in self.state.heading_stack if node.title],
            "open_table_node_id": self.state.open_table.node_id if self.state.open_table is not None else None,
            "emitted_nodes": self.state.node_counter - nodes_before,
        }

    def export_checkpoint_state(
        self,
        plan: PageWindowPlan,
        *,
        checkpoint_summary: dict[str, Any],
        checkpoints: Sequence[dict[str, Any]],
        nodes_before: int,
    ) -> dict[str, Any]:
        """导出完整可续跑的紧凑增量窗口检查点快照（复用未变更子树缓存并省略默认值字段）。"""
        self._flush_open_table_text()
        window_page_set = set(plan.page_nos)
        emitted_window_nodes = list(self._window_emitted_nodes)
        if not emitted_window_nodes and self.state.node_counter > nodes_before:
            emitted_window_nodes.extend(
                {
                    "node_id": node.node_id,
                    "parent_id": node.parent_id,
                    "kind": node.kind,
                    "title": node.title,
                    "page_no": node.page_no,
                    "layer": str(node.layer),
                }
                for node in self.root_nodes
                if node.page_no in window_page_set
            )
        emitted_pages = [asdict(probe) for probe in self.page_probes if probe.page_no in window_page_set]
        compact_roots = [_serialize_dom_node_compact(node, cache=self._serialized_cache, dirty_ids=self._dirty_node_ids) for node in self.root_nodes]
        self._dirty_node_ids.clear()
        return {
            "schema_version": "window_checkpoint/v1",
            "window_idx": plan.window_index,
            "page_start": plan.page_start,
            "page_end": plan.page_end,
            "page_nos": list(plan.page_nos),
            "cross_window_state": self.state.to_dict(),
            "inferred_title": self.inferred_title,
            "root_nodes": compact_roots,
            "page_probes": [asdict(probe) for probe in self.page_probes],
            "warnings": list(self.warnings),
            "body_text_parts": list(self.body_text_parts),
            "window_plans": list(self.window_plans),
            "emitted_window_nodes": emitted_window_nodes,
            "emitted_pages": emitted_pages,
            "summary": dict(checkpoint_summary),
            "checkpoints": [dict(item) for item in checkpoints],
        }

    def restore_checkpoint_state(self, payload: dict[str, Any]) -> list[dict[str, Any]]:
        """从持久化的窗口检查点快照完整恢复累积器状态与历史窗口摘要列表。"""
        self._dirty_open_table = None
        self._serialized_cache.clear()
        self._dirty_node_ids.clear()
        raw_root_nodes = payload.get("root_nodes")
        if isinstance(raw_root_nodes, list):
            self.root_nodes = [_deserialize_dom_node(item) for item in raw_root_nodes if isinstance(item, dict)]
        else:
            self.root_nodes = []

        nodes_by_id = _index_dom_nodes(self.root_nodes)
        raw_state = payload.get("cross_window_state")
        if isinstance(raw_state, dict):
            self.state = CrossWindowState.from_dict(raw_state, nodes_by_id)
        else:
            self.state = CrossWindowState(node_counter=len(nodes_by_id))

        raw_probes = payload.get("page_probes")
        if isinstance(raw_probes, list):
            self.page_probes = [_deserialize_page_probe(item) for item in raw_probes if isinstance(item, dict)]
        else:
            self.page_probes = []

        raw_warnings = payload.get("warnings")
        if isinstance(raw_warnings, list):
            self.warnings = [dict(item) for item in raw_warnings if isinstance(item, dict)]

        raw_body_parts = payload.get("body_text_parts")
        if isinstance(raw_body_parts, list):
            self.body_text_parts = [str(part) for part in raw_body_parts]
        else:
            self.body_text_parts = []

        raw_window_plans = payload.get("window_plans")
        if isinstance(raw_window_plans, list):
            self.window_plans = [dict(item) for item in raw_window_plans if isinstance(item, dict)]

        raw_title = payload.get("inferred_title")
        if isinstance(raw_title, str) and raw_title.strip():
            self.inferred_title = raw_title

        raw_checkpoints = payload.get("checkpoints")
        if isinstance(raw_checkpoints, list):
            return [dict(item) for item in raw_checkpoints if isinstance(item, dict)]
        raw_summary = payload.get("summary")
        if isinstance(raw_summary, dict):
            return [dict(raw_summary)]
        return []

    def finalize(self) -> UnifiedDOM:
        """汇总全文通用结构元数据、跨文档血缘关系并输出最终 ``UnifiedDOM``（零硬编码业务标签）。"""
        self._flush_open_table_text()
        body_full_text = "\n".join(part for part in self.body_text_parts if part)
        final_title = self.inferred_title or self.source.filename or "未命名文档"
        metadata_text = f"{final_title}\n{body_full_text}"
        std_series_key, std_year, is_draft = extract_doc_series_metadata(metadata_text)
        relations = extract_document_relations(body_full_text, std_series_key, std_year)
        total_tokens = _estimate_tokens(body_full_text)

        return UnifiedDOM(
            doc_title=final_title,
            std_series_key=std_series_key,
            std_year=std_year,
            is_draft=is_draft,
            root_nodes=self.root_nodes,
            relations=relations,
            tags={},
            page_probes=self.page_probes,
            warnings=self.warnings,
            outline=list(self.raw_dom.outline),
            total_tokens=total_tokens,
            schema_version=self.raw_dom.schema_version,
            source=self.source,
            input_family=self.raw_dom.input_family,
            doc_format=self.raw_dom.doc_format,
            pages=list(self.raw_dom.pages),
            media_count=self.raw_dom.media_count,
            has_signatures=self.raw_dom.has_signatures,
            is_encrypted=self.raw_dom.is_encrypted,
            probed=self.raw_dom.probed,
            vision_resolved=bool(self.raw_dom.vision_resolved or self.vision_applied),
            window_plans=list(self.window_plans),
            metrics=dict(self.raw_dom.metrics),
            assets=dict(self.raw_dom.assets),
            decoder_tool=self.raw_dom.decoder_tool,
            decoder_version=self.raw_dom.decoder_version,
            signature_metadata=list(self.raw_dom.signature_metadata),
        )


def _find_window_vision_pages(window_pages: Sequence[DocumentPage]) -> list[int]:
    """筛选窗口内需要视觉解析（扫描页或乱码页）的页码列表（优先复用 ``page.probe`` 结果）。"""
    return [
        page.page_no
        for page in window_pages
        if page.is_scan_page or (page.probe.is_garbled if page.probe is not None else probe_text_garbled(page.raw_text)[0])
    ]


class WindowedPassRunner:
    """32 页窗口化文档解析执行器，支持动态预算收缩、跨窗标题栈/续表拼接及检查点持久化。"""

    def __init__(self, budget: WindowBudgetConfig | None = None) -> None:
        """初始化窗口化解析执行器及其预算上限配置。"""
        self.budget = budget or WindowBudgetConfig()

    async def run(
        self,
        raw_dom: UnifiedDOM,
        *,
        source: SourceRef,
        doc_title: str | None = None,
        allow_partial_vision: bool = False,
        vision_texts: dict[int, str] | None = None,
        vision_precisions: dict[int, BBoxPrecision] | None = None,
        vision_providers: dict[int, str] | None = None,
        vision_resolved_pages: dict[int, VisionResolvedPage] | None = None,
        vision_resolver: PageVisionResolver | None = None,
        on_window_checkpoint: WindowCheckpointSink | None = None,
        save_window_checkpoint: WindowCheckpointSaver | None = None,
        load_latest_window_checkpoint: WindowCheckpointLoader | None = None,
        is_cancelled: CancelCheckCallback | None = None,
    ) -> tuple[UnifiedDOM, list[dict[str, Any]]]:
        """按动态窗口异步执行文档解析、连续扫描页视觉回调、断点续跑与协作取消检查。"""
        await check_run_cancelled(is_cancelled, stage="window_runner.start")
        nodes_by_page: dict[int, list[DOMNode]] = {}
        for raw_node in raw_dom.root_nodes:
            nodes_by_page.setdefault(raw_node.page_no, []).append(raw_node)
        plans = plan_page_windows(raw_dom.pages, self.budget, nodes_by_page=nodes_by_page)
        pages_by_no: dict[int, DocumentPage] = {page.page_no: page for page in raw_dom.pages}
        accumulator = _WindowedDOMAccumulator(
            raw_dom,
            source=source,
            doc_title=doc_title,
            allow_partial_vision=allow_partial_vision,
        )
        checkpoints: list[dict[str, Any]] = []
        start_window_idx = 0

        if load_latest_window_checkpoint is not None:
            loaded_state = await load_latest_window_checkpoint()
            if isinstance(loaded_state, dict) and loaded_state.get("window_idx") is not None:
                loaded_window_idx = int(loaded_state["window_idx"])
                if loaded_window_idx >= 0:
                    checkpoints = accumulator.restore_checkpoint_state(loaded_state)
                    start_window_idx = loaded_window_idx + 1

        for plan in plans:
            if plan.window_index < start_window_idx:
                continue

            await check_run_cancelled(
                is_cancelled,
                stage="window_runner.before_window",
                window_index=plan.window_index,
            )

            nodes_before = accumulator.state.node_counter
            accumulator.begin_window()
            accumulator.record_window_plan(plan)
            window_pages = [pages_by_no[page_no] for page_no in plan.page_nos]
            vision_page_nos = _find_window_vision_pages(window_pages)
            coalesced_ranges = coalesce_page_ranges(vision_page_nos)

            resolved_by_page: dict[int, VisionResolvedPage] = dict(vision_resolved_pages) if vision_resolved_pages else {}
            if vision_resolver is not None and coalesced_ranges:
                pending_vision_pages: list[tuple[int, DocumentPage]] = []
                for range_start, range_end in coalesced_ranges:
                    for page_no in range(range_start, range_end + 1):
                        if page_no in resolved_by_page or (vision_texts and vision_texts.get(page_no, "").strip()):
                            continue
                        page_obj = pages_by_no.get(page_no)
                        if page_obj is not None:
                            pending_vision_pages.append((page_no, page_obj))

                if pending_vision_pages:
                    resolver_sem = asyncio.Semaphore(8)

                    async def _resolve_window_page(
                        target_page_no: int,
                        target_page_obj: DocumentPage,
                        *,
                        sem: asyncio.Semaphore = resolver_sem,
                    ) -> tuple[int, VisionResolvedPage | None]:
                        async with sem:
                            page_bytes, page_mime = _build_vision_page_payload(target_page_obj, raw_dom, source)
                            resolved = await vision_resolver(target_page_no, page_bytes, page_mime)
                            target_page_obj.image_bytes = None
                            return target_page_no, resolved

                    resolved_items = await asyncio.gather(*(_resolve_window_page(pno, pobj) for pno, pobj in pending_vision_pages))
                    resolved_by_page.update({page_no: resolved for page_no, resolved in resolved_items if resolved is not None})

            for page in window_pages:
                accumulator.process_page(
                    page,
                    vision_texts=vision_texts,
                    vision_precisions=vision_precisions,
                    vision_providers=vision_providers,
                    resolved_vision=resolved_by_page.get(page.page_no),
                )

            checkpoint = accumulator.build_window_checkpoint(
                plan,
                coalesced_vision_ranges=coalesced_ranges,
                nodes_before=nodes_before,
            )
            checkpoints.append(checkpoint)
            if save_window_checkpoint is not None:
                state_payload = accumulator.export_checkpoint_state(
                    plan,
                    checkpoint_summary=checkpoint,
                    checkpoints=checkpoints,
                    nodes_before=nodes_before,
                )
                await save_window_checkpoint(plan.window_index, state_payload)
            if on_window_checkpoint is not None:
                await on_window_checkpoint(checkpoint)

        await check_run_cancelled(is_cancelled, stage="window_runner.finalize")
        return accumulator.finalize(), checkpoints

    def run_sync(
        self,
        raw_dom: UnifiedDOM,
        *,
        source: SourceRef,
        doc_title: str | None = None,
        allow_partial_vision: bool = False,
        vision_texts: dict[int, str] | None = None,
        vision_precisions: dict[int, BBoxPrecision] | None = None,
        vision_providers: dict[int, str] | None = None,
    ) -> tuple[UnifiedDOM, list[dict[str, Any]]]:
        """以纯同步方式执行窗口化解析与跨窗归并，不依赖事件循环。"""
        nodes_by_page: dict[int, list[DOMNode]] = {}
        for raw_node in raw_dom.root_nodes:
            nodes_by_page.setdefault(raw_node.page_no, []).append(raw_node)
        plans = plan_page_windows(raw_dom.pages, self.budget, nodes_by_page=nodes_by_page)
        pages_by_no: dict[int, DocumentPage] = {page.page_no: page for page in raw_dom.pages}
        accumulator = _WindowedDOMAccumulator(
            raw_dom,
            source=source,
            doc_title=doc_title,
            allow_partial_vision=allow_partial_vision,
        )
        checkpoints: list[dict[str, Any]] = []

        for plan in plans:
            nodes_before = accumulator.state.node_counter
            accumulator.begin_window()
            accumulator.record_window_plan(plan)
            window_pages = [pages_by_no[page_no] for page_no in plan.page_nos]
            vision_page_nos = _find_window_vision_pages(window_pages)
            coalesced_ranges = coalesce_page_ranges(vision_page_nos)

            for page in window_pages:
                accumulator.process_page(
                    page,
                    vision_texts=vision_texts,
                    vision_precisions=vision_precisions,
                    vision_providers=vision_providers,
                )

            checkpoint = accumulator.build_window_checkpoint(
                plan,
                coalesced_vision_ranges=coalesced_ranges,
                nodes_before=nodes_before,
            )
            checkpoints.append(checkpoint)

        return accumulator.finalize(), checkpoints


__all__ = [
    "CancelCheckCallback",
    "CrossWindowState",
    "PageVisionResolver",
    "PageWindowPlan",
    "RunCancelledError",
    "VisionResolvedPage",
    "WindowBudgetConfig",
    "WindowCheckpointLoader",
    "WindowCheckpointSaver",
    "WindowCheckpointSink",
    "WindowedPassRunner",
    "check_run_cancelled",
    "coalesce_page_ranges",
    "plan_page_windows",
]
