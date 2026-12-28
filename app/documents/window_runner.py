# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 20:20:00
# @Author  : yangyuexiong
# @File    : window_runner.py
"""32 页窗口化文档解析执行器（WindowedPassRunner）与跨窗状态归并器。"""

from __future__ import annotations

import inspect
import re
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import asdict, dataclass, field
from typing import Any

from app.core.custom_exception import CustomException
from app.core.enums import BBoxPrecision, ContentLayer, TagDimension
from app.documents.decoders import DecodedBlock, DecodedDocument, DecodedPage, DocumentFormat
from app.documents.precheck import probe_text_garbled
from app.documents.structure_analyzer import detect_heading_multisignal
from app.pipelines.contracts import DOMNode, PageProbeReport, SourceRef, UnifiedDOM
from app.profiles.policies import extract_doc_series_metadata, extract_document_relations

_MD_HEADING_PATTERN = re.compile(r"^(?P<hashes>#{1,6})\s+(?P<title>.+?)\s*$")
_CN_PART_CHAPTER_PATTERN = re.compile(r"^第[一二三四五六七八九十百千\d]+[篇章]\s*.*$")
_CN_SECTION_PATTERN = re.compile(r"^第[一二三四五六七八九十百千\d]+节\s*.*$")
_CN_CLAUSE_PATTERN = re.compile(r"^第[\d.一二三四五六七八九十百千]+条\s*.*$")
_NUM_CLAUSE_L3_PATTERN = re.compile(r"^\d+\.\d+\.\d+(?:\.\d+)*\s+\S+.*$")
_NUM_CLAUSE_L2_PATTERN = re.compile(r"^\d+\.\d+\s+\S+.*$")
_TABLE_SEP_PATTERN = re.compile(r"^\|?\s*:?-{2,}:?\s*(?:\|\s*:?-{2,}:?\s*)+\|?$")
_CONTINUATION_CAPTION_PATTERN = re.compile(r"^(?:#{1,6}\s+)?续表.*$")

_SPEC_TAG_PATTERN = re.compile(
    r"\b\d+(?:\.\d+)?\s*(?:TB|GB|MB|KB|ms|mm|cm|kg|Hz|MHz|GHz)\b|\bv\d+(?:\.\d+)*\b",
    re.IGNORECASE,
)
_TOKEN_ESTIMATE_PATTERN = re.compile(r"[\u4e00-\u9fff]|[A-Za-z0-9_./-]+")

_SINGLE_PAGE_IMAGE_FORMATS: frozenset[DocumentFormat] = frozenset(
    {
        DocumentFormat.PNG,
        DocumentFormat.JPEG,
        DocumentFormat.GIF,
        DocumentFormat.WEBP,
    },
)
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


@dataclass
class VisionResolvedPage:
    """异步视觉解析回调返回的单页结构化 2D 内容与定位精度。"""

    page_no: int
    text: str = ""
    tables: list[list[list[str]]] = field(default_factory=list)
    blocks: list[dict[str, Any]] = field(default_factory=list)
    bbox_precision: BBoxPrecision = BBoxPrecision.PAGE_ANCHOR
    degraded: bool = False
    provider_kind: str = ""
    cached: bool = False


PageVisionResolver = Callable[[int, bytes, str], Awaitable[VisionResolvedPage | None]]
WindowCheckpointSink = Callable[[dict[str, Any]], Awaitable[None]]
WindowCheckpointSaver = Callable[[int, dict[str, Any]], Awaitable[None]]
WindowCheckpointLoader = Callable[[], Awaitable[dict[str, Any] | None]]
CancelCheckCallback = Callable[[], Awaitable[bool] | bool]


class RunCancelledError(CustomException):
    """合作式取消中断异常：在窗口边界检测到取消信号时安全中止解析。"""

    def __init__(
        self,
        detail: str = "入库执行已被协作取消",
        *,
        custom_code: int = 40999,
    ) -> None:
        """初始化取消中断异常。"""
        super().__init__(
            status_code=409,
            detail=detail,
            custom_code=custom_code,
        )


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
    """将检查点中的节点字典递归反序列化为 ``DOMNode`` 实例。"""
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

    raw_table_rows = payload.get("table_rows")
    table_rows: list[list[str]] | None = None
    if isinstance(raw_table_rows, list):
        table_rows = [[str(cell) for cell in row] for row in raw_table_rows if isinstance(row, list)]

    raw_kv = payload.get("kv_header")
    kv_header: dict[str, str] | None = None
    if isinstance(raw_kv, dict):
        kv_header = {str(k): str(v) for k, v in raw_kv.items()}

    raw_children = payload.get("children")
    children = [_deserialize_dom_node(child) for child in raw_children if isinstance(child, dict)] if isinstance(raw_children, list) else []

    raw_parent = payload.get("parent_id")
    raw_asset_ref = payload.get("asset_ref")
    raw_meta = payload.get("meta")
    raw_table_span_meta = payload.get("table_span_meta")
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

    return DOMNode(
        node_id=str(payload.get("node_id") or ""),
        parent_id=str(raw_parent) if raw_parent is not None else None,
        kind=str(payload.get("kind") or "paragraph"),
        title=str(payload.get("title") or ""),
        text=str(payload.get("text") or ""),
        level=int(payload.get("level") or 0),
        layer=layer,
        page_no=int(payload.get("page_no") or 1),
        bbox=bbox,
        body_bbox=body_bbox,
        group_bbox=group_bbox,
        polygon=polygon,
        precision=precision,
        table_rows=table_rows,
        kv_header=kv_header,
        asset_ref=str(raw_asset_ref) if raw_asset_ref else None,
        style_name=str(payload.get("style_name") or ""),
        font_size_pt=font_size_pt,
        is_bold=bool(payload.get("is_bold", False)),
        meta=dict(raw_meta) if isinstance(raw_meta, dict) else {},
        table_span_meta=dict(raw_table_span_meta) if isinstance(raw_table_span_meta, dict) else None,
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
    def from_dict(
        cls,
        payload: dict[str, Any],
        nodes_by_id: dict[str, DOMNode],
    ) -> CrossWindowState:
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


def _estimate_block_bytes(blocks: Sequence[DecodedBlock]) -> int:
    """估算结构化块列表所占 UTF-8 字节数。"""
    total = 0
    for block in blocks:
        if block.title:
            total += len(block.title.encode("utf-8"))
        if block.text:
            total += len(block.text.encode("utf-8"))
        elif block.table_rows:
            for row in block.table_rows:
                total += sum(len(cell.encode("utf-8")) for cell in row)
    return total


def _estimate_page_bytes(page: DecodedPage) -> int:
    """估算单页文本、结构化块及可选内嵌图像字节数。"""
    raw_text_bytes = len(page.raw_text.encode("utf-8"))
    body_block_bytes = _estimate_block_bytes(page.blocks)
    extra_layer_bytes = _estimate_block_bytes(page.invisible_blocks) + _estimate_block_bytes(page.notes_blocks) + _estimate_block_bytes(page.furniture_blocks)
    image_bytes = getattr(page, "image_bytes", None)
    img_len = len(image_bytes) if isinstance(image_bytes, (bytes, bytearray)) else 0
    return max(raw_text_bytes, body_block_bytes) + extra_layer_bytes + img_len


def _estimate_page_pixels(page: DecodedPage, budget: WindowBudgetConfig) -> int:
    """估算单页像素开销，扫描页缺省按 ``default_scan_page_pixels`` 计费。"""
    explicit_pixels = getattr(page, "pixel_count", None)
    if isinstance(explicit_pixels, int) and explicit_pixels > 0:
        return explicit_pixels
    width = getattr(page, "width", None)
    height = getattr(page, "height", None)
    if isinstance(width, int) and isinstance(height, int) and width > 0 and height > 0:
        return width * height
    if page.is_scan_page:
        return budget.default_scan_page_pixels
    return 0


def plan_page_windows(
    pages: Sequence[DecodedPage],
    budget: WindowBudgetConfig | None = None,
) -> list[PageWindowPlan]:
    """按页数、字节预算与像素预算动态规划解析窗口，每窗至少包含 1 页。

    当追加下一页会超出 ``max_window_pages``、``max_window_bytes`` 或
    ``max_window_pixels`` 时提前截断当前窗口，并记录对应的 ``shrink_reason``
    （``"page_limit"`` / ``"byte_budget"`` / ``"pixel_budget"``）。

    Args:
        pages: 解码得到的有序页面列表。
        budget: 可选窗口预算配置，缺省使用 ``WindowBudgetConfig()``。

    Returns:
        有序的 ``PageWindowPlan`` 列表。
    """
    if not pages:
        return []

    cfg = budget or WindowBudgetConfig()
    plans: list[PageWindowPlan] = []

    first_page = pages[0]
    cur_pages: list[DecodedPage] = [first_page]
    cur_bytes = _estimate_page_bytes(first_page)
    cur_pixels = _estimate_page_pixels(first_page, cfg)

    for page in pages[1:]:
        next_bytes = _estimate_page_bytes(page)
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
    """将待视觉解析的离散页码去重排序并合并为连续闭区间 ``(start, end)``。

    Args:
        page_nos: 待合并的页码序列。

    Returns:
        升序排列的连续页码闭区间列表。
    """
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


def _detect_heading(line: str) -> tuple[int, str] | None:
    """基于多信号标题分类器与伪标题否决规则识别 Markdown 及中英文规范章节标题。"""
    detected = detect_heading_multisignal(line)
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

    # 无 span 元数据时，兼容已被 colspan 展开为 [Key, Val, Val, ...] 或 [Key, Val, "", ""] 的复合表头行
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


def _split_kv_header_and_detail(
    rows: list[list[str]],
    table_span_meta: dict[str, Any] | None = None,
) -> tuple[dict[str, str] | None, list[list[str]]]:
    """检测结构化表单的 KV 表头与多列明细表变点并解耦（支持 ``colspan`` 展开后的复合表）。

    当表格顶部为连续的 2 列 ``Key | Value`` 行（或 ``colspan`` 已展开为等宽的单值/空填充行），
    且其后紧跟至少 2 行 ``>= 3`` 列明细行（首行含至少 3 个互异有效列头）时，
    将顶部 KV 行抽取为 ``kv_header`` 字典并挂载到明细表节点。
    """
    span_cells_by_row: dict[int, list[dict[str, Any]]] | None = None
    if isinstance(table_span_meta, dict) and isinstance(table_span_meta.get("cells"), list):
        grouped: dict[int, list[dict[str, Any]]] = {}
        for cell in table_span_meta["cells"]:
            if isinstance(cell, dict) and "row" in cell:
                grouped.setdefault(int(cell["row"]), []).append(cell)
        span_cells_by_row = {row_idx: sorted(cells, key=lambda c: int(c.get("col", 0))) for row_idx, cells in grouped.items()}

    kv_pairs: list[tuple[str, str]] = []
    kv_end = 0
    for idx, row in enumerate(rows):
        pair = _extract_kv_pair_from_row(row, row_index=idx, span_cells_by_row=span_cells_by_row)
        if pair is not None:
            kv_pairs.append(pair)
            kv_end += 1
        else:
            break

    remaining = rows[kv_end:]
    if kv_end >= 1 and len(remaining) >= 2 and all(len(row) >= 3 for row in remaining):
        header_distinct = {c.strip() for c in remaining[0] if c.strip()}
        if len(header_distinct) >= 3:
            kv_header: dict[str, str] = {clean_key: value for clean_key, value in kv_pairs if clean_key}
            return kv_header, remaining

    return None, rows


def _extract_rule_tags(
    doc_title: str,
    full_text: str,
    std_series_key: str | None,
) -> dict[str, list[str]]:
    """基于零预置行业词表的通用规则提取文档级标签（避免把正文海量物理尺寸数字广播成全书标签）。"""
    tags: dict[str, list[str]] = {}
    header_scope = f"{doc_title}\n{full_text[:800]}"

    doc_types: list[str] = []
    if any(kw in header_scope for kw in ("修订单", "局部修订", "补遗")):
        doc_types.append("修订单")
    elif any(kw in header_scope for kw in ("施工方案", "技术方案", "专项方案", "实施方案")):
        doc_types.append("技术方案")
    elif any(kw in header_scope for kw in ("检测报告", "测试报告", "审计报告")):
        doc_types.append("检测报告")
    elif any(kw in header_scope for kw in ("操作手册", "作业指导书", "SOP")):
        doc_types.append("操作手册")
    elif any(kw in header_scope for kw in ("管理规范", "管理制度", "政策")):
        doc_types.append("管理制度")
    elif std_series_key is not None:
        doc_types.append("技术标准")
    else:
        doc_types.append("技术文档")
    tags[TagDimension.DOC_TYPE.value] = doc_types

    org_domains: list[str] = []
    for kw in ("信息安全", "数据合规", "质量管理", "运维管理", "财务内控", "研发工程"):
        if kw in header_scope and kw not in org_domains:
            org_domains.append(kw)
    if org_domains:
        tags[TagDimension.ORG_DOMAIN.value] = org_domains

    return tags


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


def _build_vision_page_payload(
    page: DecodedPage,
    decoded: DecodedDocument,
    source: SourceRef,
) -> tuple[bytes, str]:
    """构造传入视觉解析回调的页面原始字节流与 MIME 类型（不篡改字节，由 page_no 区分页缓存键）。"""
    page_image_bytes = getattr(page, "image_bytes", None)
    if isinstance(page_image_bytes, (bytes, bytearray)) and len(page_image_bytes) > 0:
        raw_page_bytes = bytes(page_image_bytes)
        explicit_mime = getattr(page, "image_mime_type", None)
        page_mime = explicit_mime.strip() if isinstance(explicit_mime, str) and explicit_mime.strip() else _sniff_image_mime(raw_page_bytes)
        return raw_page_bytes, page_mime

    page_mime = _IMAGE_MIME_BY_FORMAT.get(decoded.doc_format) or source.mime_type or "image/png"
    return source.raw_bytes, page_mime


def _normalize_vision_table(raw_table: Any) -> tuple[list[list[str]], str]:
    """规范化视觉回调返回的表格结构为二维字符串矩阵及可选标题。"""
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
    """维护跨窗口共享状态的统一 DOM 增量构建器。"""

    def __init__(
        self,
        decoded: DecodedDocument,
        *,
        source: SourceRef,
        doc_title: str | None = None,
        allow_partial_vision: bool = False,
    ) -> None:
        """初始化跨窗口状态与文档级输出容器。"""
        self.decoded = decoded
        self.source = source
        self.allow_partial_vision = allow_partial_vision
        self.state = CrossWindowState()
        self.root_nodes: list[DOMNode] = []
        self.page_probes: list[PageProbeReport] = []
        self.warnings: list[dict[str, Any]] = list(decoded.warnings)
        self.body_text_parts: list[str] = []
        self.inferred_title: str | None = doc_title
        self._window_emitted_nodes: list[dict[str, Any]] = []

    def begin_window(self) -> None:
        """重置当前窗口的增量节点记录，避免检查点导出阶段重复全树扫描。"""
        self._window_emitted_nodes = []

    def _next_node_id(self) -> str:
        """分配单调递增的节点唯一标识。"""
        self.state.node_counter += 1
        return f"n{self.state.node_counter}"

    def _attach_node(self, node: DOMNode) -> None:
        """将新节点挂载至当前活动标题栈顶或根节点列表。"""
        if self.state.heading_stack:
            parent = self.state.heading_stack[-1]
            node.parent_id = parent.node_id
            parent.children.append(node)
        else:
            node.parent_id = None
            self.root_nodes.append(node)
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

    def _clear_open_table(self) -> None:
        """关闭当前跨页开放表格上下文。"""
        self.state.open_table = None

    def _push_heading(
        self,
        level: int,
        heading_title: str,
        page_no: int,
        *,
        precision: BBoxPrecision = BBoxPrecision.EXACT_ELEMENT,
        bbox: list[int] | None = None,
        polygon: list[list[int]] | None = None,
        heading_source: str = "",
        style_name: str = "",
    ) -> None:
        """向标题栈压入标题节点，并结束之前可能开放的跨页表格。"""
        self._clear_open_table()
        if self.inferred_title is None and level == 1:
            self.inferred_title = heading_title
        while self.state.heading_stack and self.state.heading_stack[-1].level >= level:
            self.state.heading_stack.pop()
        node_meta: dict[str, Any] = {}
        if heading_source:
            node_meta["heading_source"] = heading_source
        if style_name:
            node_meta["style_name"] = style_name
        resolved_bbox = [0, 0, 1000, 1000] if precision == BBoxPrecision.PAGE_ANCHOR else _resolve_node_bbox(bbox)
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
            body_bbox=list(bbox) if bbox is not None and len(bbox) == 4 else None,
            polygon=polygon,
            precision=precision,
            style_name=style_name,
            meta=node_meta,
        )
        self._attach_node(heading_node)
        self.state.heading_stack.append(heading_node)

    def _attach_figure(
        self,
        *,
        text: str,
        page_no: int,
        asset_id: str = "",
        caption: str = "",
        table_rows: list[list[str]] | None = None,
        precision: BBoxPrecision = BBoxPrecision.REGION_BAND,
        bbox: list[int] | None = None,
    ) -> None:
        """原位挂载文档内嵌图表/示意图节点到当前章节并保留资产引用与题注元数据。"""
        self._clear_open_table()
        meta: dict[str, Any] = {}
        if caption:
            meta["caption"] = caption
        if asset_id:
            meta["asset_id"] = asset_id
        fig_node = DOMNode(
            node_id=self._next_node_id(),
            parent_id=None,
            kind="figure",
            title=caption,
            text=text,
            level=(self.state.heading_stack[-1].level + 1) if self.state.heading_stack else 1,
            layer=ContentLayer.BODY,
            page_no=page_no,
            bbox=_resolve_node_bbox(bbox),
            precision=precision,
            table_rows=table_rows,
            asset_ref=asset_id or None,
            meta=meta,
        )
        self._attach_node(fig_node)

    def _try_stitch_continuation_table(
        self,
        detail_rows: list[list[str]],
        page_no: int,
        *,
        explicit_title: str = "",
        is_continuation_hint: bool = False,
        incoming_span_meta: dict[str, Any] | None = None,
    ) -> bool:
        """当当前表格为上一页/上一窗口开放表格的续表时直接拼接数据行、剥离重复表头并保留合并范围与原页行坐标。"""
        open_table = self.state.open_table
        if open_table is None or not open_table.table_rows:
            return False
        if page_no > self.state.open_table_last_page + 1:
            self._clear_open_table()
            return False

        prev_header = open_table.table_rows[0]
        if not prev_header or not detail_rows:
            return False

        explicit_continuation = is_continuation_hint or _is_continuation_caption(explicit_title)
        first_row_repeats_header = len(detail_rows[0]) == len(prev_header) and _rows_equal(detail_rows[0], prev_header)
        incoming_vmerge: list[tuple[int, int]] = []
        if isinstance(incoming_span_meta, dict) and isinstance(incoming_span_meta.get("vmerge_coords"), list):
            incoming_vmerge = [
                (int(pair[0]), int(pair[1])) for pair in incoming_span_meta["vmerge_coords"] if isinstance(pair, (list, tuple)) and len(pair) == 2
            ]
        first_row_continues_vmerge = len(detail_rows[0]) == len(prev_header) and (
            (bool(detail_rows[0]) and detail_rows[0][0].strip() == "^") or any(r_idx == 0 for r_idx, _c_idx in incoming_vmerge)
        )

        if not explicit_continuation and not first_row_repeats_header and not first_row_continues_vmerge:
            return False

        existing_row_count = len(open_table.table_rows)
        start_idx = 1 if first_row_repeats_header else 0
        rows_to_append = detail_rows[start_idx:]
        if rows_to_append:
            open_table.table_rows.extend([list(row) for row in rows_to_append])
            open_table.text = "\n".join(" | ".join(row) for row in open_table.table_rows)

            span_meta = dict(open_table.table_span_meta) if isinstance(open_table.table_span_meta, dict) else {}
            existing_pages = [int(p) for p in span_meta.get("page_nos", [open_table.page_no]) if isinstance(p, int)]
            if page_no not in existing_pages:
                existing_pages.append(page_no)
            span_meta["page_nos"] = sorted(set(existing_pages))

            row_pages = list(span_meta.get("row_pages") or [])
            if not row_pages:
                row_pages = [{"page_no": open_table.page_no, "local_row": idx} for idx in range(existing_row_count)]
            for local_offset in range(len(rows_to_append)):
                row_pages.append({"page_no": page_no, "local_row": start_idx + local_offset})
            span_meta["row_pages"] = row_pages

            if incoming_vmerge:
                merged_vmerge = [
                    [int(pair[0]), int(pair[1])] for pair in (span_meta.get("vmerge_coords") or []) if isinstance(pair, (list, tuple)) and len(pair) == 2
                ]
                for r_idx, c_idx in incoming_vmerge:
                    if r_idx < start_idx:
                        continue
                    shifted_row = existing_row_count + (r_idx - start_idx)
                    merged_vmerge.append([shifted_row, c_idx])
                span_meta["vmerge_coords"] = merged_vmerge

            open_table.table_span_meta = span_meta

        self.state.open_table_last_page = page_no
        return True

    def _attach_table(
        self,
        raw_table_rows: list[list[str]],
        page_no: int,
        *,
        explicit_title: str = "",
        is_continuation_hint: bool = False,
        precision: BBoxPrecision = BBoxPrecision.EXACT_ELEMENT,
        bbox: list[int] | None = None,
        group_bbox: list[int] | None = None,
        polygon: list[list[int]] | None = None,
        table_span_meta: dict[str, Any] | None = None,
        vision_provider: str | None = None,
    ) -> None:
        """挂载表格节点；命中跨页/跨窗续表条件时直接拼接至既有表格节点。"""
        if not raw_table_rows:
            return
        kv_header, detail_rows = _split_kv_header_and_detail(raw_table_rows, table_span_meta=table_span_meta)
        if not detail_rows:
            return

        if kv_header is None and self._try_stitch_continuation_table(
            detail_rows,
            page_no,
            explicit_title=explicit_title,
            is_continuation_hint=is_continuation_hint,
            incoming_span_meta=table_span_meta,
        ):
            return

        copied_rows = [list(row) for row in detail_rows]
        table_text = "\n".join(" | ".join(row) for row in copied_rows)
        fallback_title = self.state.heading_stack[-1].title if self.state.heading_stack else "表格"
        effective_box = group_bbox if (group_bbox is not None and len(group_bbox) == 4) else bbox
        resolved_bbox = [0, 0, 1000, 1000] if precision == BBoxPrecision.PAGE_ANCHOR else _resolve_node_bbox(effective_box)
        merged_span_meta: dict[str, Any] = dict(table_span_meta) if isinstance(table_span_meta, dict) else {}
        merged_span_meta.setdefault("page_nos", [page_no])
        merged_span_meta.setdefault(
            "row_pages",
            [{"page_no": page_no, "local_row": idx} for idx in range(len(copied_rows))],
        )
        node_meta: dict[str, Any] = {}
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
            body_bbox=list(bbox) if bbox is not None and len(bbox) == 4 else None,
            group_bbox=list(group_bbox) if group_bbox is not None and len(group_bbox) == 4 else None,
            polygon=polygon,
            precision=precision,
            table_rows=copied_rows,
            kv_header=kv_header,
            meta=node_meta,
            table_span_meta=merged_span_meta,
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
    ) -> None:
        """挂载正文段落/公式/印章节点，并结束之前可能开放的跨页表格。"""
        cleaned = text.strip()
        if not cleaned:
            return
        self._clear_open_table()
        resolved_bbox = [0, 0, 1000, 1000] if precision == BBoxPrecision.PAGE_ANCHOR else _resolve_node_bbox(group_bbox or bbox)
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
            body_bbox=list(bbox) if bbox is not None and len(bbox) == 4 else None,
            group_bbox=list(group_bbox) if group_bbox is not None and len(group_bbox) == 4 else None,
            polygon=polygon,
            precision=precision,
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
        """按行解析正文文本为标题、段落与表格，支持识别 ``续表`` 前置标题。

        Args:
            page_text: 页面正文文本。
            page_no: 当前页码（1 基）。
            precision: 创建 DOM 节点的定位精度。
            has_following_tables: 当前页后续是否紧跟结构化视觉表格列表。
            bbox: 可选归一化 [0, 1000] 边界框，用于回传至生成的 DOM 节点。

        Returns:
            若页面末尾存在尚未消费的 ``续表`` 提示行且 ``has_following_tables=True``，返回该提示文本。
        """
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
                self._attach_table(
                    raw_table_rows,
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

    def _attach_structured_blocks(
        self,
        blocks: Sequence[DecodedBlock],
        page_no: int,
        *,
        precision: BBoxPrecision = BBoxPrecision.EXACT_ELEMENT,
    ) -> None:
        """将结构化文档块（PDF/DOCX/XLSX/PPTX/OFD/HTML/Markdown/CSV/传统 Office）挂载到 DOM 并保留 BBox。"""
        pending_continuation_caption: str | None = None
        pending_pipe_rows: list[list[str]] = []
        pending_pipe_bboxes: list[list[int] | None] = []
        total = len(blocks)

        def _is_pipe_table_block(candidate: DecodedBlock) -> bool:
            if candidate.kind == "table":
                return bool(candidate.table_rows)
            if candidate.kind == "heading":
                return False
            lines = [line.strip() for line in candidate.text.splitlines() if line.strip()]
            return bool(lines) and all(_is_markdown_table_line(line) for line in lines)

        def _flush_pending_pipe_table() -> None:
            nonlocal pending_continuation_caption
            if not pending_pipe_rows:
                return
            rows_to_emit = list(pending_pipe_rows)
            merged_bbox = _merge_bboxes(pending_pipe_bboxes)
            pending_pipe_rows.clear()
            pending_pipe_bboxes.clear()
            caption = pending_continuation_caption or ""
            pending_continuation_caption = None
            self._attach_table(
                rows_to_emit,
                page_no,
                explicit_title=caption,
                is_continuation_hint=bool(caption),
                precision=precision,
                bbox=merged_bbox,
            )

        for idx, block in enumerate(blocks):
            if block.is_toc or block.layer == ContentLayer.FURNITURE:
                _flush_pending_pipe_table()
                toc_text = (block.text or block.title).strip()
                if toc_text:
                    self.root_nodes.append(
                        DOMNode(
                            node_id=self._next_node_id(),
                            parent_id=None,
                            kind="toc" if block.is_toc else "furniture",
                            title="",
                            text=toc_text,
                            level=0,
                            layer=ContentLayer.FURNITURE,
                            page_no=page_no,
                            bbox=_resolve_node_bbox(block.bbox),
                            precision=precision,
                        ),
                    )
                continue

            if block.kind == "figure":
                _flush_pending_pipe_table()
                fig_text = (block.text or block.caption or block.title).strip()
                if fig_text or block.asset_id or block.table_rows:
                    self._attach_figure(
                        text=fig_text,
                        page_no=page_no,
                        asset_id=block.asset_id,
                        caption=block.caption or block.title,
                        table_rows=block.table_rows,
                        precision=precision,
                        bbox=block.bbox,
                    )
                continue

            if block.kind == "heading":
                _flush_pending_pipe_table()
                heading_title = (block.title or block.text).strip()
                if heading_title:
                    next_is_table = idx + 1 < total and _is_pipe_table_block(blocks[idx + 1])
                    if _is_continuation_caption(heading_title) and next_is_table:
                        pending_continuation_caption = heading_title
                        continue
                    pending_continuation_caption = None
                    self._push_heading(
                        block.level,
                        heading_title,
                        page_no,
                        precision=precision,
                        bbox=block.bbox,
                        heading_source=block.heading_source,
                        style_name=block.style_name,
                    )
            elif block.kind == "table" and block.table_rows:
                combined_rows = [*pending_pipe_rows, *block.table_rows] if pending_pipe_rows else list(block.table_rows)
                merged_bbox = _merge_bboxes([*pending_pipe_bboxes, block.bbox]) if pending_pipe_rows else block.bbox
                pending_pipe_rows.clear()
                pending_pipe_bboxes.clear()
                explicit_title = block.title or pending_continuation_caption or ""
                is_hint = bool(pending_continuation_caption) or _is_continuation_caption(explicit_title)
                pending_continuation_caption = None
                self._attach_table(
                    combined_rows,
                    page_no,
                    explicit_title=explicit_title,
                    is_continuation_hint=is_hint,
                    precision=precision,
                    bbox=merged_bbox,
                    table_span_meta=getattr(block, "table_span_meta", None),
                )
            else:
                para_text = block.text.strip()
                if not para_text:
                    continue
                para_lines = [line.strip() for line in para_text.splitlines() if line.strip()]
                if para_lines and all(_is_markdown_table_line(line) for line in para_lines):
                    for row_line in para_lines:
                        if not _TABLE_SEP_PATTERN.match(row_line):
                            parsed_row = _parse_table_row(row_line)
                            if any(cell for cell in parsed_row):
                                pending_pipe_rows.append(parsed_row)
                    pending_pipe_bboxes.append(block.bbox)
                    continue

                _flush_pending_pipe_table()
                next_is_table = idx + 1 < total and _is_pipe_table_block(blocks[idx + 1])
                if _is_continuation_caption(para_text) and next_is_table:
                    pending_continuation_caption = para_text
                    continue
                pending_continuation_caption = None

                if "\n" not in para_text:
                    if block.heading_source != "list_item":
                        heading_info = _detect_heading(para_text)
                        if heading_info is not None:
                            self._push_heading(
                                heading_info[0],
                                heading_info[1],
                                page_no,
                                precision=precision,
                                bbox=block.bbox,
                                heading_source="regex",
                            )
                            continue
                    self._attach_paragraph(para_text, page_no, precision=precision, bbox=block.bbox)
                elif any(_detect_heading(line) is not None or _is_continuation_caption(line) or _is_markdown_table_line(line) for line in para_lines):
                    trailing = self._parse_lines_into_dom(
                        para_text,
                        page_no,
                        precision=precision,
                        has_following_tables=next_is_table,
                        bbox=block.bbox,
                    )
                    if trailing:
                        pending_continuation_caption = trailing
                else:
                    self._attach_paragraph(para_text, page_no, precision=precision, bbox=block.bbox)

        _flush_pending_pipe_table()

    def _apply_vision_resolution(
        self,
        page: DecodedPage,
        resolved: VisionResolvedPage,
    ) -> bool:
        """应用单页结构化 2D 视觉解析结果、记录降级告警并挂载精确块级坐标节点。"""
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

        # 优先消费原生 2D VisionBlock 列表，保留精确块级 bbox / group_bbox / polygon / table_span_meta
        if resolved.blocks:
            body_fragments: list[str] = []
            for blk in resolved.blocks:
                if not isinstance(blk, dict) or blk.get("failed"):
                    continue
                bkind = str(blk.get("kind") or "paragraph")
                if bkind == "furniture":
                    continue
                brows = blk.get("table_rows")
                btext = str(blk.get("text") or "").strip()
                if isinstance(brows, list) and brows:
                    body_fragments.append("\n".join(" | ".join(str(c) for c in row) for row in brows if isinstance(row, list)))
                elif btext:
                    body_fragments.append(btext)

            combined_text = "\n".join(part for part in body_fragments if part)
            if not combined_text and not any(isinstance(b, dict) and b.get("kind") in {"figure", "chart"} for b in resolved.blocks):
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
                    has_red_seal=page.has_red_seal or any(isinstance(b, dict) and b.get("kind") == "seal" for b in resolved.blocks),
                    vision_provider=resolved.provider_kind or None,
                    bbox_precision=resolved.bbox_precision.value,
                ),
            )
            if combined_text:
                self.body_text_parts.append(combined_text)

            pending_caption: str = ""
            for blk in resolved.blocks:
                if not isinstance(blk, dict):
                    continue
                if blk.get("failed"):
                    self.warnings.append(
                        {
                            "code": "VISION_BLOCK_FAILED",
                            "page_no": page_index,
                            "kind": str(blk.get("kind") or "paragraph"),
                            "provider": resolved.provider_kind,
                            "message": f"第 {page_index} 页单视觉块解析失败，已隔离保留其余块",
                        },
                    )
                    continue

                bkind = str(blk.get("kind") or "paragraph")
                btext = str(blk.get("text") or "").strip()
                btitle = str(blk.get("title") or "").strip()
                raw_bbox = blk.get("bbox")
                bbox = [int(v) for v in raw_bbox] if isinstance(raw_bbox, list) and len(raw_bbox) == 4 else None
                raw_gbox = blk.get("group_bbox")
                group_bbox = [int(v) for v in raw_gbox] if isinstance(raw_gbox, list) and len(raw_gbox) == 4 else None
                raw_poly = blk.get("polygon")
                polygon = (
                    [[int(pt[0]), int(pt[1])] for pt in raw_poly if isinstance(pt, list) and len(pt) == 2]
                    if isinstance(raw_poly, list) and len(raw_poly) >= 3
                    else None
                )
                block_precision = (
                    BBoxPrecision.PAGE_ANCHOR
                    if resolved.bbox_precision == BBoxPrecision.PAGE_ANCHOR
                    else (BBoxPrecision.EXACT_ELEMENT if bbox is not None else BBoxPrecision.PAGE_ANCHOR)
                )

                if bkind == "furniture":
                    if btext:
                        self.root_nodes.append(
                            DOMNode(
                                node_id=self._next_node_id(),
                                parent_id=None,
                                kind="furniture",
                                title=f"第{page_index}页页眉页脚",
                                text=btext,
                                level=1,
                                layer=ContentLayer.FURNITURE,
                                page_no=page_index,
                                bbox=_resolve_node_bbox(bbox),
                                body_bbox=bbox,
                                polygon=polygon,
                                precision=block_precision,
                            ),
                        )
                    continue

                if bkind == "heading":
                    heading_title = (btitle or btext).lstrip("#").strip()
                    if heading_title:
                        lvl = max(1, min(6, int(blk.get("level") or 2)))
                        self._push_heading(
                            lvl,
                            heading_title,
                            page_index,
                            precision=block_precision,
                            bbox=bbox,
                            polygon=polygon,
                            heading_source=f"vision:{resolved.provider_kind or 'layout'}",
                        )
                        pending_caption = ""
                    continue

                if bkind == "caption":
                    if btext:
                        pending_caption = btext
                    continue

                if bkind == "table" or (isinstance(blk.get("table_rows"), list) and blk.get("table_rows")):
                    raw_rows = blk.get("table_rows")
                    rows = [[str(c).strip() for c in r] for r in raw_rows if isinstance(r, list)] if isinstance(raw_rows, list) else []
                    caption = btitle or pending_caption
                    pending_caption = ""
                    if rows:
                        span_meta = blk.get("table_span_meta")
                        self._attach_table(
                            rows,
                            page_index,
                            explicit_title=caption,
                            is_continuation_hint=bool(caption and _is_continuation_caption(caption)),
                            precision=block_precision,
                            bbox=bbox,
                            group_bbox=group_bbox,
                            polygon=polygon,
                            table_span_meta=span_meta if isinstance(span_meta, dict) else None,
                            vision_provider=resolved.provider_kind or None,
                        )
                    elif btext:
                        self._attach_paragraph(
                            btext,
                            page_index,
                            precision=block_precision,
                            bbox=bbox,
                            group_bbox=group_bbox,
                            polygon=polygon,
                            kind="table",
                            title=caption,
                        )
                    continue

                if bkind in {"formula", "seal", "chart", "figure"}:
                    node_meta: dict[str, Any] = {}
                    if resolved.provider_kind:
                        node_meta["vision_provider"] = resolved.provider_kind
                    if blk.get("angle") is not None:
                        node_meta["angle"] = int(blk["angle"])
                    caption = btitle or pending_caption
                    pending_caption = ""
                    if btext or caption:
                        self._attach_paragraph(
                            btext or caption,
                            page_index,
                            precision=block_precision,
                            bbox=bbox,
                            group_bbox=group_bbox,
                            polygon=polygon,
                            kind=bkind,
                            title=caption,
                            meta=node_meta,
                        )
                    continue

                if btext:
                    if pending_caption:
                        self._attach_paragraph(pending_caption, page_index, precision=block_precision, bbox=bbox)
                        pending_caption = ""
                    # 若仅 Qwen-VL 返回了整页 Markdown（含多行标题/表格），允许行解析保留结构
                    if resolved.bbox_precision == BBoxPrecision.PAGE_ANCHOR and ("\n" in btext or btext.startswith("#")):
                        self._parse_lines_into_dom(btext, page_index, precision=block_precision, bbox=bbox)
                    else:
                        self._attach_paragraph(
                            btext,
                            page_index,
                            precision=block_precision,
                            bbox=bbox,
                            group_bbox=group_bbox,
                            polygon=polygon,
                        )

            if pending_caption:
                self._attach_paragraph(pending_caption, page_index, precision=resolved.bbox_precision)
            return True

        # 回退路径：供测试桩或外部简化回调直接提供 text / tables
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
            self._attach_table(
                rows,
                page_index,
                explicit_title=caption,
                is_continuation_hint=bool(caption and _is_continuation_caption(caption)),
                precision=resolved.bbox_precision,
                vision_provider=resolved.provider_kind or None,
            )

        return True

    def _attach_isolated_layers(self, page: DecodedPage) -> None:
        """隔离挂载非正文层（PDF 3/7 Tr 不可见层、PPTX 演讲备注层与页眉页脚 FURNITURE 层）。"""
        page_index = page.page_no
        for inv_block in page.invisible_blocks:
            if not inv_block.text.strip():
                continue
            self.root_nodes.append(
                DOMNode(
                    node_id=self._next_node_id(),
                    parent_id=None,
                    kind="invisible_text",
                    title=f"第{page_index}页不可见文本层",
                    text=inv_block.text.strip(),
                    level=1,
                    layer=ContentLayer.INVISIBLE,
                    page_no=page_index,
                    bbox=_resolve_node_bbox(inv_block.bbox),
                    precision=BBoxPrecision.EXACT_ELEMENT if inv_block.bbox is not None else BBoxPrecision.PAGE_ANCHOR,
                ),
            )

        for note_block in page.notes_blocks:
            if not note_block.text.strip():
                continue
            self.root_nodes.append(
                DOMNode(
                    node_id=self._next_node_id(),
                    parent_id=None,
                    kind="notes",
                    title=note_block.title or f"第{page_index}页备注",
                    text=note_block.text.strip(),
                    level=1,
                    layer=ContentLayer.NOTES,
                    page_no=page_index,
                    bbox=_resolve_node_bbox(note_block.bbox),
                    precision=BBoxPrecision.EXACT_ELEMENT if note_block.bbox is not None else BBoxPrecision.PAGE_ANCHOR,
                ),
            )

        for furn_block in page.furniture_blocks:
            if not furn_block.text.strip():
                continue
            self.root_nodes.append(
                DOMNode(
                    node_id=self._next_node_id(),
                    parent_id=None,
                    kind="furniture",
                    title=furn_block.title or f"第{page_index}页页眉页脚",
                    text=furn_block.text.strip(),
                    level=1,
                    layer=ContentLayer.FURNITURE,
                    page_no=page_index,
                    bbox=_resolve_node_bbox(furn_block.bbox),
                    precision=BBoxPrecision.EXACT_ELEMENT if furn_block.bbox is not None else BBoxPrecision.PAGE_ANCHOR,
                ),
            )

    def process_page(
        self,
        page: DecodedPage,
        *,
        vision_texts: dict[int, str] | None = None,
        vision_precisions: dict[int, BBoxPrecision] | None = None,
        vision_providers: dict[int, str] | None = None,
        resolved_vision: VisionResolvedPage | None = None,
    ) -> None:
        """处理单个解码页面并增量更新 DOM 节点树、探针报告与跨页状态。"""
        page_index = page.page_no
        if self.state.open_table is not None and page_index > self.state.open_table_last_page + 1:
            self._clear_open_table()

        ocr_text = vision_texts.get(page_index, "").strip() if vision_texts else ""
        page_precision = (vision_precisions or {}).get(page_index, BBoxPrecision.EXACT_ELEMENT)
        page_provider = (vision_providers or {}).get(page_index) or None

        if page.is_scan_page:
            if resolved_vision is not None and resolved_vision.blocks and self._apply_vision_resolution(page, resolved_vision):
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
            is_garbled, bad_ratio, cjk_cov = probe_text_garbled(page_text)
            if is_garbled and resolved_vision is not None and resolved_vision.blocks and self._apply_vision_resolution(page, resolved_vision):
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
                visible_chars = len(re.sub(r"\s+", "", page_text))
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

                if page.blocks and self.decoded.doc_format != DocumentFormat.TEXT:
                    self._attach_structured_blocks(page.blocks, page_index, precision=page_precision)
                else:
                    self._parse_lines_into_dom(page_text, page_index, precision=page_precision)

        self._attach_isolated_layers(page)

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
        """导出完整可续跑的窗口检查点快照（含跨窗状态、节点树与本窗增量节点/页）。"""
        window_page_set = set(plan.page_nos)
        emitted_window_nodes = list(self._window_emitted_nodes)
        if not emitted_window_nodes and self.state.node_counter > nodes_before:
            # 兜底覆盖未经过 _attach_node 直接挂载到 root_nodes 的隔离层节点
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

        return {
            "schema_version": "window_checkpoint/v1",
            "window_idx": plan.window_index,
            "page_start": plan.page_start,
            "page_end": plan.page_end,
            "page_nos": list(plan.page_nos),
            "cross_window_state": self.state.to_dict(),
            "inferred_title": self.inferred_title,
            "root_nodes": [node.to_tree_dict() for node in self.root_nodes],
            "page_probes": [asdict(probe) for probe in self.page_probes],
            "warnings": list(self.warnings),
            "body_text_parts": list(self.body_text_parts),
            "emitted_window_nodes": emitted_window_nodes,
            "emitted_pages": emitted_pages,
            "summary": dict(checkpoint_summary),
            "checkpoints": [dict(item) for item in checkpoints],
        }

    def restore_checkpoint_state(self, payload: dict[str, Any]) -> list[dict[str, Any]]:
        """从持久化的窗口检查点快照完整恢复累积器状态与历史窗口摘要列表。"""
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
        """汇总全文元数据、文档关系、五维规则标签并输出最终 ``UnifiedDOM``。"""
        body_full_text = "\n".join(part for part in self.body_text_parts if part)
        final_title = self.inferred_title or self.source.filename or "未命名文档"
        metadata_text = f"{final_title}\n{body_full_text}"
        std_series_key, std_year, is_draft = extract_doc_series_metadata(metadata_text)
        relations = extract_document_relations(body_full_text, std_series_key, std_year)
        tags = _extract_rule_tags(final_title, body_full_text, std_series_key)
        total_tokens = _estimate_tokens(body_full_text)

        return UnifiedDOM(
            doc_title=final_title,
            std_series_key=std_series_key,
            std_year=std_year,
            is_draft=is_draft,
            root_nodes=self.root_nodes,
            relations=relations,
            tags=tags,
            page_probes=self.page_probes,
            warnings=self.warnings,
            total_tokens=total_tokens,
        )


def _find_window_vision_pages(window_pages: Sequence[DecodedPage]) -> list[int]:
    """筛选窗口内需要视觉解析（扫描页或乱码页）的页码列表。"""
    return [page.page_no for page in window_pages if page.is_scan_page or probe_text_garbled(page.raw_text)[0]]


class WindowedPassRunner:
    """32 页窗口化文档解析执行器，支持动态预算收缩、跨窗标题栈/续表拼接及检查点持久化。"""

    def __init__(self, budget: WindowBudgetConfig | None = None) -> None:
        """初始化窗口化解析执行器及其预算上限配置。"""
        self.budget = budget or WindowBudgetConfig()

    async def run(
        self,
        decoded: DecodedDocument,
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
        plans = plan_page_windows(decoded.pages, self.budget)
        pages_by_no: dict[int, DecodedPage] = {page.page_no: page for page in decoded.pages}
        accumulator = _WindowedDOMAccumulator(
            decoded,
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
            window_pages = [pages_by_no[page_no] for page_no in plan.page_nos]
            vision_page_nos = _find_window_vision_pages(window_pages)
            coalesced_ranges = coalesce_page_ranges(vision_page_nos)

            resolved_by_page: dict[int, VisionResolvedPage] = dict(vision_resolved_pages) if vision_resolved_pages else {}
            if vision_resolver is not None and coalesced_ranges:
                for range_start, range_end in coalesced_ranges:
                    for page_no in range(range_start, range_end + 1):
                        if page_no in resolved_by_page or (vision_texts and vision_texts.get(page_no, "").strip()):
                            continue
                        page_obj = pages_by_no.get(page_no)
                        if page_obj is None:
                            continue
                        page_bytes, page_mime = _build_vision_page_payload(page_obj, decoded, source)
                        resolved = await vision_resolver(page_no, page_bytes, page_mime)
                        if resolved is not None:
                            resolved_by_page[page_no] = resolved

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
        decoded: DecodedDocument,
        *,
        source: SourceRef,
        doc_title: str | None = None,
        allow_partial_vision: bool = False,
        vision_texts: dict[int, str] | None = None,
        vision_precisions: dict[int, BBoxPrecision] | None = None,
        vision_providers: dict[int, str] | None = None,
    ) -> tuple[UnifiedDOM, list[dict[str, Any]]]:
        """以纯同步方式执行窗口化解析与跨窗归并，不依赖事件循环。"""
        plans = plan_page_windows(decoded.pages, self.budget)
        pages_by_no: dict[int, DecodedPage] = {page.page_no: page for page in decoded.pages}
        accumulator = _WindowedDOMAccumulator(
            decoded,
            source=source,
            doc_title=doc_title,
            allow_partial_vision=allow_partial_vision,
        )
        checkpoints: list[dict[str, Any]] = []

        for plan in plans:
            nodes_before = accumulator.state.node_counter
            accumulator.begin_window()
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
