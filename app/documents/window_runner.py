# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 20:20:00
# @Author  : yangyuexiong
# @File    : window_runner.py
"""32 页窗口化文档解析执行器（WindowedPassRunner）与跨窗状态归并器。"""

from __future__ import annotations

import re
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from typing import Any

from app.core.enums import BBoxPrecision, ContentLayer, TagDimension
from app.documents.decoders import DecodedBlock, DecodedDocument, DecodedPage, DocumentFormat
from app.documents.precheck import probe_text_garbled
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
    },
)
_IMAGE_MIME_BY_FORMAT: dict[DocumentFormat, str] = {
    DocumentFormat.PNG: "image/png",
    DocumentFormat.JPEG: "image/jpeg",
    DocumentFormat.TIFF: "image/tiff",
    DocumentFormat.GIF: "image/gif",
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
    """异步视觉解析回调返回的单页结构化内容与定位精度。"""

    page_no: int
    text: str
    tables: list[list[list[str]]] = field(default_factory=list)
    bbox_precision: BBoxPrecision = BBoxPrecision.PAGE_ANCHOR
    degraded: bool = False
    provider_kind: str = ""
    cached: bool = False


PageVisionResolver = Callable[[int, bytes, str], Awaitable[VisionResolvedPage | None]]
WindowCheckpointSink = Callable[[dict[str, Any]], Awaitable[None]]


@dataclass
class CrossWindowState:
    """跨解析窗口持久化的 DOM 构建上下文状态。"""

    heading_stack: list[DOMNode] = field(default_factory=list)
    open_table: DOMNode | None = None
    open_table_last_page: int = 0
    node_counter: int = 0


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
    extra_layer_bytes = _estimate_block_bytes(page.invisible_blocks) + _estimate_block_bytes(page.notes_blocks)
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
    """识别 Markdown 标题及中英文规范条款标题，返回 ``(level, title)``。"""
    md_match = _MD_HEADING_PATTERN.match(line)
    if md_match is not None:
        return len(md_match.group("hashes")), md_match.group("title").strip()

    if len(line) <= 80:
        if _CN_PART_CHAPTER_PATTERN.match(line):
            return 1, line
        if _CN_SECTION_PATTERN.match(line):
            return 2, line
        if _CN_CLAUSE_PATTERN.match(line):
            return 3, line
        if _NUM_CLAUSE_L3_PATTERN.match(line):
            return 3, line
        if _NUM_CLAUSE_L2_PATTERN.match(line):
            return 2, line

    return None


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


def _split_kv_header_and_detail(
    rows: list[list[str]],
) -> tuple[dict[str, str] | None, list[list[str]]]:
    """检测结构化表单的 KV 表头与多列明细表变点并解耦。

    当表格顶部为连续的 2 列 ``Key | Value`` 行，其后紧跟至少 2 行
    ``>= 3`` 列明细行时，将顶部 KV 行抽取为 ``kv_header`` 字典并挂载到明细表节点。

    Args:
        rows: 原始解析出的二维表格行。

    Returns:
        二元组 ``(kv_header, detail_rows)``。
    """
    kv_end = 0
    for row in rows:
        if len(row) == 2 and row[0].strip():
            kv_end += 1
        else:
            break

    remaining = rows[kv_end:]
    if kv_end >= 1 and len(remaining) >= 2 and all(len(row) >= 3 for row in remaining):
        kv_header: dict[str, str] = {}
        for key, value in rows[:kv_end]:
            clean_key = key.strip().rstrip(":：")
            if clean_key:
                kv_header[clean_key] = value.strip()
        return kv_header, remaining

    return None, rows


def _extract_rule_tags(
    doc_title: str,
    full_text: str,
    std_series_key: str | None,
) -> dict[str, list[str]]:
    """基于零预置行业词表的通用规则提取五维文档标签。"""
    tags: dict[str, list[str]] = {}

    doc_types: list[str] = []
    if any(kw in full_text for kw in ("修订单", "局部修订", "补遗")):
        doc_types.append("修订单")
    elif any(kw in full_text for kw in ("检测报告", "测试报告", "审计报告")):
        doc_types.append("检测报告")
    elif any(kw in doc_title or kw in full_text[:300] for kw in ("操作手册", "作业指导书", "SOP")):
        doc_types.append("操作手册")
    elif any(kw in doc_title or kw in full_text[:300] for kw in ("管理规范", "管理制度", "政策")):
        doc_types.append("管理制度")
    elif std_series_key is not None:
        doc_types.append("技术标准")
    else:
        doc_types.append("技术文档")
    tags[TagDimension.DOC_TYPE.value] = doc_types

    spec_params: list[str] = []
    for match in _SPEC_TAG_PATTERN.finditer(full_text):
        normalized = re.sub(r"\s+", "", match.group(0))
        if normalized not in spec_params:
            spec_params.append(normalized)
    if spec_params:
        tags[TagDimension.SPEC_PARAM.value] = spec_params

    org_domains: list[str] = []
    for kw in ("信息安全", "数据合规", "质量管理", "运维管理", "财务内控", "研发工程"):
        if kw in full_text and kw not in org_domains:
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
    return "image/png"


def _build_vision_page_payload(
    page: DecodedPage,
    decoded: DecodedDocument,
    source: SourceRef,
) -> tuple[bytes, str]:
    """构造传入视觉解析回调的页面字节流与 MIME 类型。"""
    page_image_bytes = getattr(page, "image_bytes", None)
    if isinstance(page_image_bytes, (bytes, bytearray)) and len(page_image_bytes) > 0:
        raw_page_bytes = bytes(page_image_bytes)
        explicit_mime = getattr(page, "image_mime_type", None)
        page_mime = explicit_mime.strip() if isinstance(explicit_mime, str) and explicit_mime.strip() else _sniff_image_mime(raw_page_bytes)
        return raw_page_bytes, page_mime

    is_single_page_image = decoded.doc_format in _SINGLE_PAGE_IMAGE_FORMATS or (decoded.doc_format == DocumentFormat.TIFF and len(decoded.pages) <= 1)
    if is_single_page_image:
        return source.raw_bytes, _IMAGE_MIME_BY_FORMAT[decoded.doc_format]

    page_bytes = source.raw_bytes + f"#page={page.page_no}".encode()
    page_mime = _IMAGE_MIME_BY_FORMAT.get(decoded.doc_format) or source.mime_type or "image/png"
    return page_bytes, page_mime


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
    ) -> None:
        """向标题栈压入标题节点，并结束之前可能开放的跨页表格。"""
        self._clear_open_table()
        if self.inferred_title is None and level == 1:
            self.inferred_title = heading_title
        while self.state.heading_stack and self.state.heading_stack[-1].level >= level:
            self.state.heading_stack.pop()
        heading_node = DOMNode(
            node_id=self._next_node_id(),
            parent_id=None,
            kind="heading",
            title=heading_title,
            text="",
            level=level,
            layer=ContentLayer.BODY,
            page_no=page_no,
            precision=precision,
        )
        self._attach_node(heading_node)
        self.state.heading_stack.append(heading_node)

    def _try_stitch_continuation_table(
        self,
        detail_rows: list[list[str]],
        page_no: int,
        *,
        explicit_title: str = "",
        is_continuation_hint: bool = False,
    ) -> bool:
        """当当前表格为上一页/上一窗口开放表格的续表时直接拼接数据行并剥离重复表头。"""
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

        if not explicit_continuation and not first_row_repeats_header:
            return False

        rows_to_append = detail_rows[1:] if first_row_repeats_header else detail_rows
        if rows_to_append:
            open_table.table_rows.extend([list(row) for row in rows_to_append])
            open_table.text = "\n".join(" | ".join(row) for row in open_table.table_rows)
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
    ) -> None:
        """挂载表格节点；命中跨页/跨窗续表条件时直接拼接至既有表格节点。"""
        if not raw_table_rows:
            return
        kv_header, detail_rows = _split_kv_header_and_detail(raw_table_rows)
        if not detail_rows:
            return

        if kv_header is None and self._try_stitch_continuation_table(
            detail_rows,
            page_no,
            explicit_title=explicit_title,
            is_continuation_hint=is_continuation_hint,
        ):
            return

        copied_rows = [list(row) for row in detail_rows]
        table_text = "\n".join(" | ".join(row) for row in copied_rows)
        fallback_title = self.state.heading_stack[-1].title if self.state.heading_stack else "表格"
        table_node = DOMNode(
            node_id=self._next_node_id(),
            parent_id=None,
            kind="table",
            title=explicit_title or fallback_title,
            text=table_text,
            level=(self.state.heading_stack[-1].level + 1) if self.state.heading_stack else 1,
            layer=ContentLayer.BODY,
            page_no=page_no,
            precision=precision,
            table_rows=copied_rows,
            kv_header=kv_header,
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
    ) -> None:
        """挂载正文段落节点，并结束之前可能开放的跨页表格。"""
        cleaned = text.strip()
        if not cleaned:
            return
        self._clear_open_table()
        para_node = DOMNode(
            node_id=self._next_node_id(),
            parent_id=None,
            kind="paragraph",
            title="",
            text=cleaned,
            level=(self.state.heading_stack[-1].level + 1) if self.state.heading_stack else 1,
            layer=ContentLayer.BODY,
            page_no=page_no,
            precision=precision,
        )
        self._attach_node(para_node)

    def _parse_lines_into_dom(
        self,
        page_text: str,
        page_no: int,
        *,
        precision: BBoxPrecision = BBoxPrecision.EXACT_ELEMENT,
        has_following_tables: bool = False,
    ) -> str | None:
        """按行解析正文文本为标题、段落与表格，支持识别 ``续表`` 前置标题。

        Args:
            page_text: 页面正文文本。
            page_no: 当前页码（1 基）。
            precision: 创建 DOM 节点的定位精度。
            has_following_tables: 当前页后续是否紧跟结构化视觉表格列表。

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
                self._attach_paragraph(merged, page_no, precision=precision)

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
                self._push_heading(level, heading_title, page_no, precision=precision)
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
        """将结构化文档块（DOCX/XLSX/PPTX/OFD/HTML/CSV/传统 Office）挂载到 DOM。"""
        pending_continuation_caption: str | None = None
        total = len(blocks)

        for idx, block in enumerate(blocks):
            if block.kind == "heading":
                heading_title = (block.title or block.text).strip()
                if heading_title:
                    next_is_table = idx + 1 < total and blocks[idx + 1].kind == "table"
                    if _is_continuation_caption(heading_title) and next_is_table:
                        pending_continuation_caption = heading_title
                        continue
                    pending_continuation_caption = None
                    self._push_heading(block.level, heading_title, page_no, precision=precision)
            elif block.kind == "table" and block.table_rows:
                explicit_title = block.title or pending_continuation_caption or ""
                is_hint = bool(pending_continuation_caption) or _is_continuation_caption(explicit_title)
                pending_continuation_caption = None
                self._attach_table(
                    block.table_rows,
                    page_no,
                    explicit_title=explicit_title,
                    is_continuation_hint=is_hint,
                    precision=precision,
                )
            else:
                para_text = block.text.strip()
                if not para_text:
                    continue
                next_is_table = idx + 1 < total and blocks[idx + 1].kind == "table"
                if _is_continuation_caption(para_text) and next_is_table:
                    pending_continuation_caption = para_text
                    continue
                pending_continuation_caption = None
                if "\n" not in para_text:
                    heading_info = _detect_heading(para_text)
                    if heading_info is not None:
                        self._push_heading(heading_info[0], heading_info[1], page_no, precision=precision)
                        continue
                self._attach_paragraph(para_text, page_no, precision=precision)

    def _apply_vision_resolution(
        self,
        page: DecodedPage,
        resolved: VisionResolvedPage,
    ) -> bool:
        """应用单页视觉解析回调结果、记录降级告警并挂载精确精度节点。

        Returns:
            当本次视觉解析产出了有效正文或表格时返回 ``True``，否则返回 ``False``。
        """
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
            )

        return True

    def _attach_isolated_layers(self, page: DecodedPage) -> None:
        """隔离挂载非正文层（PDF 3/7 Tr 不可见层与 PPTX 演讲备注层）。"""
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
                    precision=BBoxPrecision.PAGE_ANCHOR,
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
                    precision=BBoxPrecision.PAGE_ANCHOR,
                ),
            )

    def process_page(
        self,
        page: DecodedPage,
        *,
        vision_texts: dict[int, str] | None = None,
        vision_precisions: dict[int, BBoxPrecision] | None = None,
        resolved_vision: VisionResolvedPage | None = None,
    ) -> None:
        """处理单个解码页面并增量更新 DOM 节点树、探针报告与跨页状态。"""
        page_index = page.page_no
        if self.state.open_table is not None and page_index > self.state.open_table_last_page + 1:
            self._clear_open_table()

        ocr_text = vision_texts.get(page_index, "").strip() if vision_texts else ""
        page_precision = (vision_precisions or {}).get(page_index, BBoxPrecision.EXACT_ELEMENT)

        if page.is_scan_page:
            if ocr_text:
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
            if is_garbled and ocr_text:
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

                if page.blocks and self.decoded.doc_format not in (
                    DocumentFormat.MARKDOWN,
                    DocumentFormat.TEXT,
                    DocumentFormat.PDF,
                ):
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
        """构造单窗口执行结束后的可序列化检查点字典。"""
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
        vision_resolver: PageVisionResolver | None = None,
        on_window_checkpoint: WindowCheckpointSink | None = None,
    ) -> tuple[UnifiedDOM, list[dict[str, Any]]]:
        """按动态窗口异步执行文档解析、连续扫描页视觉回调与跨窗 DOM 归并。

        Args:
            decoded: 多格式解码器输出的页面集合。
            source: 只读源文件引用。
            doc_title: 可选显式文档标题。
            allow_partial_vision: 无可用视觉解析时是否插入 ``NodeVisionSkip`` 占位符。
            vision_texts: 可选预置页码到视觉文本的映射（优先于回调）。
            vision_precisions: 可选预置页码到边界框精度的映射。
            vision_resolver: 可选异步单页视觉解析回调。
            on_window_checkpoint: 可选异步窗口检查点持久化回调。

        Returns:
            二元组 ``(unified_dom, window_checkpoints)``。
        """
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
            window_pages = [pages_by_no[page_no] for page_no in plan.page_nos]
            vision_page_nos = _find_window_vision_pages(window_pages)
            coalesced_ranges = coalesce_page_ranges(vision_page_nos)

            resolved_by_page: dict[int, VisionResolvedPage] = {}
            if vision_resolver is not None and coalesced_ranges:
                for range_start, range_end in coalesced_ranges:
                    for page_no in range(range_start, range_end + 1):
                        if vision_texts and vision_texts.get(page_no, "").strip():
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
                    resolved_vision=resolved_by_page.get(page.page_no),
                )

            checkpoint = accumulator.build_window_checkpoint(
                plan,
                coalesced_vision_ranges=coalesced_ranges,
                nodes_before=nodes_before,
            )
            checkpoints.append(checkpoint)
            if on_window_checkpoint is not None:
                await on_window_checkpoint(checkpoint)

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
    ) -> tuple[UnifiedDOM, list[dict[str, Any]]]:
        """以纯同步方式执行窗口化解析与跨窗归并，不依赖事件循环。

        Args:
            decoded: 多格式解码器输出的页面集合。
            source: 只读源文件引用。
            doc_title: 可选显式文档标题。
            allow_partial_vision: 无可用视觉解析时是否插入 ``NodeVisionSkip`` 占位符。
            vision_texts: 可选预置页码到视觉文本的映射。
            vision_precisions: 可选预置页码到边界框精度的映射。

        Returns:
            二元组 ``(unified_dom, window_checkpoints)``。
        """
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
            window_pages = [pages_by_no[page_no] for page_no in plan.page_nos]
            vision_page_nos = _find_window_vision_pages(window_pages)
            coalesced_ranges = coalesce_page_ranges(vision_page_nos)

            for page in window_pages:
                accumulator.process_page(
                    page,
                    vision_texts=vision_texts,
                    vision_precisions=vision_precisions,
                )

            checkpoint = accumulator.build_window_checkpoint(
                plan,
                coalesced_vision_ranges=coalesced_ranges,
                nodes_before=nodes_before,
            )
            checkpoints.append(checkpoint)

        return accumulator.finalize(), checkpoints


__all__ = [
    "CrossWindowState",
    "PageVisionResolver",
    "PageWindowPlan",
    "VisionResolvedPage",
    "WindowBudgetConfig",
    "WindowCheckpointSink",
    "WindowedPassRunner",
    "coalesce_page_ranges",
    "plan_page_windows",
]
