# -*- coding: utf-8 -*-
# @Time    : 2026-12-25 11:00:00
# @Author  : yangyuexiong
# @File    : docling_adapter.py
"""离线 Docling 文档转换与统一页面/单元流（DecodedPage / UnitStream）适配器。"""

from __future__ import annotations

import hashlib
import io
import os
import re
from dataclasses import dataclass, field
from enum import StrEnum
from functools import lru_cache
from pathlib import Path
from typing import Any

# 严禁 Docling/HuggingFace 在离线环境发起外网下载请求，必须在导入 docling 前设置
os.environ.setdefault("HF_HUB_OFFLINE", "1")
os.environ.setdefault("TRANSFORMERS_OFFLINE", "1")

from docling.backend.pypdfium2_backend import PyPdfiumDocumentBackend
from docling.datamodel.base_models import DocumentStream, InputFormat
from docling.datamodel.document import InputDocument
from docling.datamodel.pipeline_options import PdfPipelineOptions
from docling.document_converter import DocumentConverter, PdfFormatOption
from docling_core.types.doc import (
    BoundingBox,
    CoordOrigin,
    DocItemLabel,
    DoclingDocument,
    InlineGroup,
    ListItem,
    PictureItem,
    ProvenanceItem,
    RichTableCell,
    SectionHeaderItem,
    Size,
    TableItem,
    TextItem,
)

from app.core.enums import ContentLayer
from app.pipelines.contracts import MediaAsset, SourceRef, UnitPage, UnitStream

_SUPPORTED_DOCLING_FORMATS: dict[str, tuple[InputFormat, str]] = {
    "docx": (InputFormat.DOCX, ".docx"),
    "pptx": (InputFormat.PPTX, ".pptx"),
    "html": (InputFormat.HTML, ".html"),
    "md": (InputFormat.MD, ".md"),
    "markdown": (InputFormat.MD, ".md"),
    "pdf": (InputFormat.PDF, ".pdf"),
}


class DocumentFormat(StrEnum):
    """基于魔数与容器内部结构识别出的统一文档格式枚举。"""

    PNG = "png"
    JPEG = "jpeg"
    TIFF = "tiff"
    GIF = "gif"
    WEBP = "webp"
    PDF = "pdf"
    DOC = "doc"
    XLS = "xls"
    PPT = "ppt"
    XLSB = "xlsb"
    DOCX = "docx"
    XLSX = "xlsx"
    PPTX = "pptx"
    OFD = "ofd"
    ZIP = "zip"
    HTML = "html"
    CSV = "csv"
    MARKDOWN = "markdown"
    TEXT = "text"


@dataclass(frozen=True)
class DecodedBlock:
    """解码生成的单条结构化内容块（含可选归一化 [0, 1000] 边界框、图资产引用与标题来源元数据）。"""

    kind: str
    text: str = ""
    level: int = 1
    layer: ContentLayer = ContentLayer.BODY
    table_rows: list[list[str]] | None = None
    title: str = ""
    bbox: list[int] | None = None
    asset_id: str = ""
    caption: str = ""
    style_name: str = ""
    heading_source: str = ""
    is_toc: bool = False
    list_marker: str = ""
    table_span_meta: dict[str, Any] | None = None


@dataclass(frozen=True)
class DecodedPage:
    """单页解码结果，包含正文层、不可见层、备注层、页眉页脚层与视觉探针元数据。"""

    page_no: int
    blocks: list[DecodedBlock] = field(default_factory=list)
    invisible_blocks: list[DecodedBlock] = field(default_factory=list)
    notes_blocks: list[DecodedBlock] = field(default_factory=list)
    furniture_blocks: list[DecodedBlock] = field(default_factory=list)
    raw_text: str = ""
    is_scan_page: bool = False
    has_red_seal: bool = False
    visible_char_count: int = 0
    image_bytes: bytes | None = None
    image_mime_type: str = "image/png"
    skew_angle: float = 0.0
    needs_deskew: bool = False
    vector_path_count: int = 0
    vector_oom_guard_triggered: bool = False


def _count_visible_chars(text: str) -> int:
    """统计去除空白后的可见字符数量。"""
    return len(re.sub(r"\s+", "", text))


def _clamp_1000(value: float) -> int:
    """将坐标值裁剪并四舍五入至 [0, 1000] 整数区间。"""
    return max(0, min(1000, round(value)))


def normalize_docling_bbox(
    bbox: BoundingBox | None,
    page_width: float,
    page_height: float,
) -> list[int] | None:
    """将 Docling ``BoundingBox``（支持 TOPLEFT / BOTTOMLEFT 坐标系）归一化至 ``[0, 1000]``。"""
    if bbox is None or page_width <= 0.0 or page_height <= 0.0:
        return None

    x0 = (float(bbox.l) / page_width) * 1000.0
    x1 = (float(bbox.r) / page_width) * 1000.0
    if bbox.coord_origin == CoordOrigin.BOTTOMLEFT:
        top_y = page_height - float(bbox.t)
        bottom_y = page_height - float(bbox.b)
    else:
        top_y = float(bbox.t)
        bottom_y = float(bbox.b)

    y0 = (min(top_y, bottom_y) / page_height) * 1000.0
    y1 = (max(top_y, bottom_y) / page_height) * 1000.0
    nx0, nx1 = _clamp_1000(min(x0, x1)), _clamp_1000(max(x0, x1))
    ny0, ny1 = _clamp_1000(min(y0, y1)), _clamp_1000(max(y0, y1))
    return [nx0, ny0, nx1, ny1]


@lru_cache(maxsize=4)
def build_offline_docling_converter(artifacts_path: str | None = None) -> DocumentConverter:
    """构造 100% 离线本地后端的 Docling ``DocumentConverter`` 单例。

    支持 DOCX、PPTX、HTML、Markdown 及基于 ``PyPdfiumDocumentBackend`` 的零 ML 权重 PDF 管线。
    """
    os.environ.setdefault("HF_HUB_OFFLINE", "1")
    os.environ.setdefault("TRANSFORMERS_OFFLINE", "1")

    pdf_options = PdfPipelineOptions(
        do_ocr=False,
        do_table_structure=False,
        artifacts_path=Path(artifacts_path) if artifacts_path else None,
    )
    return DocumentConverter(
        allowed_formats=[
            InputFormat.DOCX,
            InputFormat.PPTX,
            InputFormat.HTML,
            InputFormat.MD,
            InputFormat.PDF,
        ],
        format_options={
            InputFormat.PDF: PdfFormatOption(
                pipeline_options=pdf_options,
                backend=PyPdfiumDocumentBackend,
            ),
        },
    )


def _convert_pdf_via_pypdfium_backend(raw_bytes: bytes, stream_name: str) -> DoclingDocument:
    """使用 Docling 内置 ``PyPdfiumDocumentBackend`` 纯本地零权重构建 ``DoclingDocument``。"""
    in_doc = InputDocument(
        path_or_stream=io.BytesIO(raw_bytes),
        format=InputFormat.PDF,
        backend=PyPdfiumDocumentBackend,
        filename=stream_name,
    )
    backend = in_doc._backend  # noqa: SLF001
    if not isinstance(backend, PyPdfiumDocumentBackend) or not backend.is_valid():
        raise ValueError("PyPdfiumDocumentBackend 无法打开输入 PDF 字节流")

    docling_doc = DoclingDocument(name=stream_name)
    try:
        total_pages = int(backend.page_count())
        for page_idx in range(total_pages):
            page_no = page_idx + 1
            page_backend = backend.load_page(page_idx)
            try:
                page_size = page_backend.get_size()
                width = float(page_size.width) if page_size.width > 0 else 595.0
                height = float(page_size.height) if page_size.height > 0 else 842.0
                docling_doc.add_page(page_no=page_no, size=Size(width=width, height=height))

                segmented = page_backend.get_segmented_page()
                if segmented is None:
                    continue
                for cell in segmented.textline_cells:
                    text_val = (cell.text or "").strip()
                    if not text_val:
                        continue
                    rect = cell.rect
                    bbox = BoundingBox(
                        l=min(rect.r_x0, rect.r_x1, rect.r_x2, rect.r_x3),
                        t=min(rect.r_y0, rect.r_y1, rect.r_y2, rect.r_y3),
                        r=max(rect.r_x0, rect.r_x1, rect.r_x2, rect.r_x3),
                        b=max(rect.r_y0, rect.r_y1, rect.r_y2, rect.r_y3),
                        coord_origin=rect.coord_origin,
                    )
                    docling_doc.add_text(
                        label=DocItemLabel.TEXT,
                        text=text_val,
                        prov=ProvenanceItem(
                            page_no=page_no,
                            bbox=bbox,
                            charspan=(0, len(text_val)),
                        ),
                    )
            finally:
                page_backend.unload()
    finally:
        backend.unload()

    return docling_doc


def convert_bytes_with_docling(
    raw_bytes: bytes,
    filename: str,
    doc_format: DocumentFormat | str,
    *,
    artifacts_path: str | None = None,
) -> DoclingDocument:
    """将原始字节流在绝对离线环境下经由 Docling 转换为标准 ``DoclingDocument``。

    Args:
        raw_bytes: 文档原始字节流。
        filename: 原始文件名（用于保留名称与扩展名）。
        doc_format: 文档格式（支持 ``docx``、``pptx``、``html``、``md``/``markdown``、``pdf``）。
        artifacts_path: 可选本地离线 Docling 模型目录；PDF 未提供该目录时直走零权重 ``PyPdfiumDocumentBackend``。

    Returns:
        结构化的 ``DoclingDocument`` 实例。

    Raises:
        ValueError: 当格式不受 Docling 本地离线后端支持或文档损坏无法解析时抛出。
    """
    os.environ.setdefault("HF_HUB_OFFLINE", "1")
    os.environ.setdefault("TRANSFORMERS_OFFLINE", "1")

    fmt_key = doc_format.value.lower() if isinstance(doc_format, DocumentFormat) else str(doc_format).strip().lower()
    mapping = _SUPPORTED_DOCLING_FORMATS.get(fmt_key)
    if mapping is None:
        raise ValueError(f"Docling 离线适配器不支持该格式: {doc_format}")

    input_format, suffix = mapping
    base_name = Path(filename).name if filename else f"document{suffix}"
    if not base_name.lower().endswith(suffix):
        base_name = f"{base_name}{suffix}"

    if input_format == InputFormat.PDF:
        if artifacts_path and Path(artifacts_path).exists():
            try:
                converter = build_offline_docling_converter(artifacts_path=artifacts_path)
                result = converter.convert(DocumentStream(name=base_name, stream=io.BytesIO(raw_bytes)))
                return result.document
            except Exception:  # noqa: BLE001
                return _convert_pdf_via_pypdfium_backend(raw_bytes, base_name)
        return _convert_pdf_via_pypdfium_backend(raw_bytes, base_name)

    converter = build_offline_docling_converter(artifacts_path=artifacts_path)
    result = converter.convert(DocumentStream(name=base_name, stream=io.BytesIO(raw_bytes)))
    return result.document


def _collect_subtree_refs(
    docling_doc: DoclingDocument,
    node: Any,
    excluded: set[str],
    *,
    include_self: bool = False,
) -> None:
    """递归收集节点子树内全部 ``self_ref``，用于阻止 ``RichTableCell`` / ``InlineGroup`` / 题注重复吐出。"""
    if node is None:
        return
    self_ref = getattr(node, "self_ref", None)
    if include_self and isinstance(self_ref, str) and self_ref:
        if self_ref in excluded:
            return
        excluded.add(self_ref)
    for child_ref in getattr(node, "children", None) or []:
        cref = getattr(child_ref, "cref", None)
        if isinstance(cref, str) and cref:
            if cref in excluded:
                continue
            excluded.add(cref)
        resolve_fn = getattr(child_ref, "resolve", None)
        if callable(resolve_fn):
            try:
                child_node = resolve_fn(docling_doc)
            except Exception:  # noqa: BLE001
                child_node = None
            if child_node is not None:
                _collect_subtree_refs(docling_doc, child_node, excluded, include_self=True)


def _collect_node_text_in_order(
    docling_doc: DoclingDocument,
    node: Any,
    *,
    join_sep: str = "",
) -> str:
    """按阅读顺序收集节点（如 ``InlineGroup`` 或 ``RichTableCell`` 目标组）内的全部子文本。"""
    parts: list[str] = []

    def _visit(curr: Any) -> None:
        if curr is None:
            return
        marker = str(getattr(curr, "marker", "") or "").strip() if isinstance(curr, ListItem) else ""
        own_text = str(getattr(curr, "text", "") or "")
        if marker and own_text and not own_text.lstrip().startswith(marker):
            parts.append(f"{marker} {own_text}")
        elif own_text:
            parts.append(own_text)
        elif marker:
            parts.append(f"{marker} ")
        for child_ref in getattr(curr, "children", None) or []:
            resolve_fn = getattr(child_ref, "resolve", None)
            if callable(resolve_fn):
                try:
                    child_node = resolve_fn(docling_doc)
                except Exception:  # noqa: BLE001
                    child_node = None
                if child_node is not None:
                    _visit(child_node)

    _visit(node)
    joined = join_sep.join(parts)
    return re.sub(r"[ \t\r\n]+", " ", joined).strip()


def _extract_docling_table_rows(
    table_item: TableItem,
    docling_doc: DoclingDocument | None = None,
) -> list[list[str]]:
    """从 Docling ``TableItem`` 提取二维表格行，保留跨行（``^``）语义并解析 ``RichTableCell`` 富文本。"""
    data = getattr(table_item, "data", None)
    if data is None:
        return []

    num_rows = int(getattr(data, "num_rows", 0) or 0)
    num_cols = int(getattr(data, "num_cols", 0) or 0)
    table_cells = getattr(data, "table_cells", None) or []

    if num_rows > 0 and num_cols > 0 and table_cells:
        grid: list[list[str]] = [["" for _ in range(num_cols)] for _ in range(num_rows)]
        for cell in table_cells:
            r_start = max(0, int(getattr(cell, "start_row_offset_idx", 0)))
            r_end = min(num_rows, int(getattr(cell, "end_row_offset_idx", r_start + 1)))
            c_start = max(0, int(getattr(cell, "start_col_offset_idx", 0)))
            c_end = min(num_cols, int(getattr(cell, "end_col_offset_idx", c_start + 1)))
            cell_text = " ".join(str(getattr(cell, "text", "") or "").split())
            if isinstance(cell, RichTableCell) and docling_doc is not None and getattr(cell, "ref", None) is not None:
                try:
                    resolved_node = cell.ref.resolve(docling_doc)
                    rich_text = _collect_node_text_in_order(docling_doc, resolved_node, join_sep=" ")
                    if len(rich_text) > len(cell_text):
                        cell_text = rich_text
                except Exception:  # noqa: BLE001
                    cell_text = cell_text
            for r in range(r_start, r_end):
                for c in range(c_start, c_end):
                    if r > r_start:
                        grid[r][c] = "^"
                    else:
                        grid[r][c] = cell_text
        return [row for row in grid if any(val.strip() for val in row)]

    raw_grid = getattr(data, "grid", None) or []
    rows: list[list[str]] = []
    for row in raw_grid:
        vals = [" ".join(str(getattr(cell, "text", "") or "").split()) for cell in row]
        if any(val.strip() for val in vals):
            rows.append(vals)
    return rows


def _extract_native_chart_rows(picture_item: PictureItem) -> list[list[str]] | None:
    """从 Docling ``PictureItem.meta.tabular_chart`` 零成本提取 Word 原生图表数据行。"""
    meta = getattr(picture_item, "meta", None)
    if meta is None:
        return None
    tabular_chart = getattr(meta, "tabular_chart", None)
    if tabular_chart is None:
        return None
    chart_data = getattr(tabular_chart, "chart_data", None) or tabular_chart
    table_cells = getattr(chart_data, "table_cells", None) or []
    num_rows = int(getattr(chart_data, "num_rows", 0) or 0)
    num_cols = int(getattr(chart_data, "num_cols", 0) or 0)
    if num_rows > 0 and num_cols > 0 and table_cells:
        grid = [["" for _ in range(num_cols)] for _ in range(num_rows)]
        for cell in table_cells:
            rs = max(0, int(getattr(cell, "start_row_offset_idx", 0)))
            cs = max(0, int(getattr(cell, "start_col_offset_idx", 0)))
            if rs < num_rows and cs < num_cols:
                grid[rs][cs] = " ".join(str(getattr(cell, "text", "") or "").split())
        rows = [row for row in grid if any(v.strip() for v in row)]
        return rows or None
    return None


def _extract_picture_asset(
    docling_doc: DoclingDocument,
    picture_item: PictureItem,
    assets: dict[str, MediaAsset],
) -> tuple[str, str, list[list[str]] | None]:
    """从 ``PictureItem`` 提取去重 ``MediaAsset``、题注与原生图表行，返回 ``(asset_id, caption, chart_rows)``。"""
    caption = ""
    try:
        caption = str(picture_item.caption_text(docling_doc) or "").strip()
    except Exception:  # noqa: BLE001
        caption = ""
    chart_rows = _extract_native_chart_rows(picture_item)

    img_bytes = b""
    mime_type = "image/png"
    width = 0
    height = 0
    try:
        pil_img = picture_item.get_image(docling_doc)
        if pil_img is not None:
            width, height = pil_img.size
            buf = io.BytesIO()
            if pil_img.mode == "RGB" and width * height > 250_000:
                mime_type = "image/jpeg"
                pil_img.save(buf, format="JPEG", quality=88)
            else:
                if pil_img.mode not in ("RGB", "RGBA", "L"):
                    pil_img = pil_img.convert("RGB")
                pil_img.save(buf, format="PNG")
                mime_type = "image/png"
            img_bytes = buf.getvalue()
    except Exception:  # noqa: BLE001
        img_bytes = b""

    if not img_bytes and chart_rows:
        seed = "\n".join("|".join(r) for r in chart_rows).encode("utf-8")
        digest = hashlib.sha256(seed).hexdigest()
        asset_id = f"chart_{digest[:16]}"
        if asset_id in assets:
            assets[asset_id].occurrence_count += 1
        else:
            assets[asset_id] = MediaAsset(
                asset_id=asset_id,
                sha256=digest,
                mime_type="application/vnd.ooxml.chart",
                image_bytes=b"",
                native_chart_rows=chart_rows,
            )
        return asset_id, caption, chart_rows

    if not img_bytes:
        return "", caption, chart_rows

    digest = hashlib.sha256(img_bytes).hexdigest()
    asset_id = f"img_{digest[:16]}"
    if asset_id in assets:
        assets[asset_id].occurrence_count += 1
        if chart_rows and assets[asset_id].native_chart_rows is None:
            assets[asset_id].native_chart_rows = chart_rows
    else:
        ext = "jpg" if mime_type == "image/jpeg" else "png"
        assets[asset_id] = MediaAsset(
            asset_id=asset_id,
            sha256=digest,
            mime_type=mime_type,
            image_bytes=img_bytes,
            filename=f"{asset_id}.{ext}",
            width=width,
            height=height,
            native_chart_rows=chart_rows,
        )
    return asset_id, caption, chart_rows


def adapt_docling_document_to_pages_and_assets(
    docling_doc: DoclingDocument,
    *,
    default_page_no: int = 1,
) -> tuple[list[DecodedPage], dict[str, MediaAsset]]:
    """将 ``DoclingDocument`` 转换为带有 ``[0, 1000]`` BBox、原位图文资产与图层隔离的 ``(pages, assets)``。

    关键修复：
    1. 预扫描 ``TableItem`` 与 ``RichTableCell.ref`` 子树 ``self_ref``，杜绝表内单元格被二次吐出为散落段落；
    2. 合并 ``InlineGroup`` 内的多 Run 碎片文本并保留 ``ListItem.marker``，消除标题/段落中间被劈断问题；
    3. 原位捕获 ``PictureItem`` / ``CHART`` / ``FORMULA``，按 SHA-256 去重登记到 ``assets`` 并绑定题注；
    4. 无原生页码时按图文高度加权分页并加入冒号引导句防断页守卫。
    """
    page_sizes: dict[int, tuple[float, float]] = {}
    for pno, page_item in getattr(docling_doc, "pages", {}).items():
        size = getattr(page_item, "size", None)
        if size is not None:
            page_sizes[int(pno)] = (float(size.width), float(size.height))

    # 1. 预扫描所有表格子树与 RichTableCell 目标引用，防止 iterate_items 二次吐出表内文本
    excluded_refs: set[str] = set()
    for tbl in getattr(docling_doc, "tables", None) or []:
        _collect_subtree_refs(docling_doc, tbl, excluded_refs, include_self=False)
        data = getattr(tbl, "data", None)
        for cell in getattr(data, "table_cells", None) or []:
            cell_ref = getattr(cell, "ref", None)
            if cell_ref is not None:
                cref = getattr(cell_ref, "cref", None)
                if isinstance(cref, str) and cref:
                    excluded_refs.add(cref)
                resolve_fn = getattr(cell_ref, "resolve", None)
                if callable(resolve_fn):
                    try:
                        resolved_cell_node = resolve_fn(docling_doc)
                    except Exception:  # noqa: BLE001
                        resolved_cell_node = None
                    if resolved_cell_node is not None:
                        _collect_subtree_refs(docling_doc, resolved_cell_node, excluded_refs, include_self=True)

    # 同时收集图片已绑定题注的 cref，避免题注既挂在 figure 又重复输出为普通段落
    for pic in getattr(docling_doc, "pictures", None) or []:
        for cap_ref in getattr(pic, "captions", None) or []:
            cref = getattr(cap_ref, "cref", None)
            if isinstance(cref, str) and cref:
                excluded_refs.add(cref)

    assets: dict[str, MediaAsset] = {}
    blocks_by_page: dict[int, list[DecodedBlock]] = {}
    furniture_by_page: dict[int, list[DecodedBlock]] = {}
    texts_by_page: dict[int, list[str]] = {}

    has_native_pages = bool(page_sizes)
    flow_page_no = default_page_no
    flow_page_chars = 0
    flow_page_budget = 1400
    last_block_ended_with_colon = False

    for pno in sorted(page_sizes.keys()):
        blocks_by_page.setdefault(pno, [])
        furniture_by_page.setdefault(pno, [])
        texts_by_page.setdefault(pno, [])

    def _resolve_target_page(
        first_prov_obj: object | None,
        *,
        block_chars: int,
        is_major_heading: bool = False,
    ) -> int:
        nonlocal flow_page_no, flow_page_chars
        if has_native_pages or first_prov_obj is not None:
            return int(getattr(first_prov_obj, "page_no", default_page_no) or default_page_no)
        # 冒号引导句后延迟换页（放宽至 1850 字符），避免把前提条件与紧跟列表人为切成两页
        effective_budget = flow_page_budget + 450 if last_block_ended_with_colon else flow_page_budget
        if blocks_by_page.get(flow_page_no) and (
            (flow_page_chars >= 350 and flow_page_chars + block_chars > effective_budget)
            or (is_major_heading and flow_page_chars >= 850 and not last_block_ended_with_colon)
        ):
            flow_page_no += 1
            flow_page_chars = 0
        flow_page_chars += block_chars
        return flow_page_no

    for item, tree_level in docling_doc.iterate_items(with_groups=True):
        self_ref = getattr(item, "self_ref", None)
        if isinstance(self_ref, str) and self_ref in excluded_refs:
            continue

        prov_list = getattr(item, "prov", None) or []
        first_prov = prov_list[0] if prov_list else None
        raw_bbox = getattr(first_prov, "bbox", None)
        label = getattr(item, "label", None)

        # 2. 合并 InlineGroup 多 Run 碎片（修复标题/段落被字体切换劈断）
        if isinstance(item, InlineGroup):
            merged_inline = _collect_node_text_in_order(docling_doc, item, join_sep="")
            _collect_subtree_refs(docling_doc, item, excluded_refs, include_self=True)
            if not merged_inline:
                continue
            text_chars = _count_visible_chars(merged_inline)
            page_no = _resolve_target_page(first_prov, block_chars=text_chars)
            p_w, p_h = page_sizes.get(page_no, (0.0, 0.0))
            norm_bbox = normalize_docling_bbox(raw_bbox, p_w, p_h)
            blocks_by_page.setdefault(page_no, [])
            furniture_by_page.setdefault(page_no, [])
            texts_by_page.setdefault(page_no, [])
            blocks_by_page[page_no].append(
                DecodedBlock(
                    kind="paragraph",
                    text=merged_inline,
                    layer=ContentLayer.BODY,
                    bbox=norm_bbox,
                ),
            )
            texts_by_page[page_no].append(merged_inline)
            last_block_ended_with_colon = merged_inline.rstrip().endswith(("：", ":"))
            continue

        # 3. 保留 ListItem 编号前缀并合并其子 InlineGroup
        if isinstance(item, ListItem) or label == DocItemLabel.LIST_ITEM:
            marker = str(getattr(item, "marker", "") or "").strip()
            own_text = str(getattr(item, "text", "") or "").strip()
            if not own_text and getattr(item, "children", None):
                own_text = _collect_node_text_in_order(docling_doc, item, join_sep="")
                _collect_subtree_refs(docling_doc, item, excluded_refs, include_self=False)
            combined_list_text = own_text
            if marker and own_text and not own_text.startswith(marker):
                combined_list_text = f"{marker} {own_text}"
            if not combined_list_text:
                continue
            text_chars = _count_visible_chars(combined_list_text)
            page_no = _resolve_target_page(first_prov, block_chars=text_chars)
            p_w, p_h = page_sizes.get(page_no, (0.0, 0.0))
            norm_bbox = normalize_docling_bbox(raw_bbox, p_w, p_h)
            blocks_by_page.setdefault(page_no, [])
            furniture_by_page.setdefault(page_no, [])
            texts_by_page.setdefault(page_no, [])
            blocks_by_page[page_no].append(
                DecodedBlock(
                    kind="paragraph",
                    text=combined_list_text,
                    layer=ContentLayer.BODY,
                    bbox=norm_bbox,
                    heading_source="list_item",
                    list_marker=marker,
                ),
            )
            texts_by_page[page_no].append(combined_list_text)
            last_block_ended_with_colon = combined_list_text.rstrip().endswith(("：", ":"))
            continue

        # 4. 表格提取（含 RichTableCell 富文本还原）
        if isinstance(item, TableItem) or label == DocItemLabel.TABLE:
            table_rows = _extract_docling_table_rows(item, docling_doc) if isinstance(item, TableItem) else []
            if not table_rows:
                continue
            table_text = "\n".join(" | ".join(row) for row in table_rows)
            page_no = _resolve_target_page(first_prov, block_chars=max(120, _count_visible_chars(table_text)))
            p_w, p_h = page_sizes.get(page_no, (0.0, 0.0))
            norm_bbox = normalize_docling_bbox(raw_bbox, p_w, p_h)
            blocks_by_page.setdefault(page_no, [])
            furniture_by_page.setdefault(page_no, [])
            texts_by_page.setdefault(page_no, [])
            blocks_by_page[page_no].append(
                DecodedBlock(
                    kind="table",
                    text=table_text,
                    table_rows=table_rows,
                    layer=ContentLayer.BODY,
                    bbox=norm_bbox,
                ),
            )
            texts_by_page[page_no].append(table_text)
            last_block_ended_with_colon = False
            continue

        # 5. 原位捕获内嵌图片与 Word 原生图表
        if isinstance(item, PictureItem) or label in (DocItemLabel.PICTURE, DocItemLabel.CHART):
            if isinstance(item, PictureItem):
                asset_id, caption, chart_rows = _extract_picture_asset(docling_doc, item, assets)
            else:
                asset_id, caption, chart_rows = "", "", None
            if not asset_id and not caption and not chart_rows:
                continue
            asset_obj = assets.get(asset_id) if asset_id else None
            # 图文高度加权分页预算：按图片高宽比计入页面视觉占位
            fig_budget = 360
            if asset_obj is not None and asset_obj.width > 0 and asset_obj.height > 0:
                fig_budget = max(220, min(750, round((asset_obj.height / asset_obj.width) * 520)))
            page_no = _resolve_target_page(first_prov, block_chars=fig_budget)
            p_w, p_h = page_sizes.get(page_no, (0.0, 0.0))
            norm_bbox = normalize_docling_bbox(raw_bbox, p_w, p_h)
            blocks_by_page.setdefault(page_no, [])
            furniture_by_page.setdefault(page_no, [])
            texts_by_page.setdefault(page_no, [])
            figure_text = caption or (f"[图表: {asset_id}]" if asset_id else "")
            blocks_by_page[page_no].append(
                DecodedBlock(
                    kind="figure",
                    title=caption,
                    text=figure_text,
                    caption=caption,
                    asset_id=asset_id,
                    table_rows=chart_rows,
                    layer=ContentLayer.BODY,
                    bbox=norm_bbox,
                ),
            )
            if caption:
                texts_by_page[page_no].append(caption)
            last_block_ended_with_colon = False
            continue

        # 跳过纯容器 Group（非 InlineGroup 且无文本）
        raw_text = str(getattr(item, "text", "") or "").strip()
        if not raw_text:
            continue

        if label in (DocItemLabel.PAGE_HEADER, DocItemLabel.PAGE_FOOTER):
            page_no = int(getattr(first_prov, "page_no", flow_page_no) or flow_page_no)
            p_w, p_h = page_sizes.get(page_no, (0.0, 0.0))
            norm_bbox = normalize_docling_bbox(raw_bbox, p_w, p_h)
            blocks_by_page.setdefault(page_no, [])
            furniture_by_page.setdefault(page_no, [])
            texts_by_page.setdefault(page_no, [])
            furniture_by_page[page_no].append(
                DecodedBlock(
                    kind="furniture",
                    text=raw_text,
                    layer=ContentLayer.FURNITURE,
                    bbox=norm_bbox,
                ),
            )
            continue

        text_chars = _count_visible_chars(raw_text)
        is_heading_item = label == DocItemLabel.TITLE or isinstance(item, SectionHeaderItem) or label == DocItemLabel.SECTION_HEADER
        raw_level = 1 if label == DocItemLabel.TITLE else int(getattr(item, "level", tree_level or 1) or 1)
        heading_level = max(1, min(6, raw_level))
        page_no = _resolve_target_page(
            first_prov,
            block_chars=text_chars,
            is_major_heading=(is_heading_item and heading_level <= 2),
        )
        p_w, p_h = page_sizes.get(page_no, (0.0, 0.0))
        norm_bbox = normalize_docling_bbox(raw_bbox, p_w, p_h)
        blocks_by_page.setdefault(page_no, [])
        furniture_by_page.setdefault(page_no, [])
        texts_by_page.setdefault(page_no, [])

        if label == DocItemLabel.TITLE:
            blocks_by_page[page_no].append(
                DecodedBlock(
                    kind="heading",
                    title=raw_text,
                    text=raw_text,
                    level=1,
                    layer=ContentLayer.BODY,
                    bbox=norm_bbox,
                    heading_source="title",
                ),
            )
            texts_by_page[page_no].append(raw_text)
            last_block_ended_with_colon = False
            continue

        if isinstance(item, SectionHeaderItem) or label == DocItemLabel.SECTION_HEADER:
            blocks_by_page[page_no].append(
                DecodedBlock(
                    kind="heading",
                    title=raw_text,
                    text=raw_text,
                    level=heading_level,
                    layer=ContentLayer.BODY,
                    bbox=norm_bbox,
                    heading_source="outline_lvl",
                ),
            )
            texts_by_page[page_no].append(raw_text)
            last_block_ended_with_colon = False
            continue

        if label == DocItemLabel.CAPTION:
            blocks_by_page[page_no].append(
                DecodedBlock(
                    kind="caption",
                    text=raw_text,
                    layer=ContentLayer.BODY,
                    bbox=norm_bbox,
                ),
            )
            texts_by_page[page_no].append(raw_text)
            last_block_ended_with_colon = False
            continue

        if label == DocItemLabel.FOOTNOTE:
            blocks_by_page[page_no].append(
                DecodedBlock(
                    kind="footnote",
                    text=raw_text,
                    layer=ContentLayer.BODY,
                    bbox=norm_bbox,
                ),
            )
            texts_by_page[page_no].append(raw_text)
            last_block_ended_with_colon = False
            continue

        if isinstance(item, TextItem) or raw_text:
            blocks_by_page[page_no].append(
                DecodedBlock(
                    kind="paragraph",
                    text=raw_text,
                    layer=ContentLayer.BODY,
                    bbox=norm_bbox,
                ),
            )
            texts_by_page[page_no].append(raw_text)
            last_block_ended_with_colon = raw_text.rstrip().endswith(("：", ":"))

    if not blocks_by_page:
        return (
            [
                DecodedPage(
                    page_no=default_page_no,
                    blocks=[],
                    furniture_blocks=[],
                    raw_text="",
                    is_scan_page=False,
                    visible_char_count=0,
                ),
            ],
            assets,
        )

    pages: list[DecodedPage] = []
    for page_no in sorted(blocks_by_page.keys()):
        page_text = "\n".join(texts_by_page.get(page_no, []))
        visible_chars = _count_visible_chars(page_text)
        raw_page_blocks = blocks_by_page[page_no]
        if not has_native_pages and raw_page_blocks:
            weights = [max(24, len(b.text) if b.kind != "figure" else 260) for b in raw_page_blocks]
            total_w = max(1, sum(weights))
            y_cursor = 45.0
            span_h = 910.0
            final_blocks: list[DecodedBlock] = []
            for blk, w in zip(raw_page_blocks, weights, strict=True):
                y0 = max(45, min(945, round(y_cursor)))
                y_cursor += (w / total_w) * span_h
                y1 = max(y0 + 10, min(955, round(y_cursor)))
                final_blocks.append(
                    DecodedBlock(
                        kind=blk.kind,
                        text=blk.text,
                        level=blk.level,
                        layer=blk.layer,
                        table_rows=blk.table_rows,
                        title=blk.title,
                        bbox=blk.bbox if blk.bbox is not None else [48, y0, 952, y1],
                        asset_id=blk.asset_id,
                        caption=blk.caption,
                        style_name=blk.style_name,
                        heading_source=blk.heading_source,
                        is_toc=blk.is_toc,
                        list_marker=blk.list_marker,
                    ),
                )
        else:
            final_blocks = raw_page_blocks
        pages.append(
            DecodedPage(
                page_no=page_no,
                blocks=final_blocks,
                furniture_blocks=furniture_by_page.get(page_no, []),
                raw_text=page_text,
                is_scan_page=visible_chars == 0,
                visible_char_count=visible_chars,
            ),
        )
    return pages, assets


def adapt_docling_document_to_pages(
    docling_doc: DoclingDocument,
    *,
    default_page_no: int = 1,
) -> list[DecodedPage]:
    """将 ``DoclingDocument`` 转换为带有归一化 ``[0, 1000]`` BBox 与图层隔离的 ``DecodedPage`` 列表。"""
    pages, _assets = adapt_docling_document_to_pages_and_assets(
        docling_doc,
        default_page_no=default_page_no,
    )
    return pages


def adapt_docling_document_to_unit_stream(
    docling_doc: DoclingDocument,
    *,
    source: SourceRef,
    doc_format: DocumentFormat | str,
    input_family: str = "office",
) -> UnitStream:
    """将 ``DoclingDocument`` 直接适配为流水线 ``UnitStream`` 契约对象（含去重图资产表）。"""
    decoded_pages, assets = adapt_docling_document_to_pages_and_assets(docling_doc)
    fmt_str = doc_format.value if isinstance(doc_format, DocumentFormat) else str(doc_format)
    unit_pages = [
        UnitPage(
            page_no=page.page_no,
            raw_text=page.raw_text,
            blocks=list(page.blocks),
            invisible_blocks=list(page.invisible_blocks),
            notes_blocks=list(page.notes_blocks),
            furniture_blocks=list(page.furniture_blocks),
            is_scan_page=page.is_scan_page,
            has_red_seal=page.has_red_seal,
            skew_angle=page.skew_angle,
            needs_deskew=page.needs_deskew,
            visible_char_count=page.visible_char_count,
            image_bytes=page.image_bytes,
            image_mime_type=page.image_mime_type,
        )
        for page in decoded_pages
    ]
    return UnitStream(
        source=source,
        input_family=input_family,
        doc_format=fmt_str,
        pages=unit_pages,
        assets=assets,
        media_count=len(assets),
        metrics={
            "adapter": "docling",
            "page_count": len(unit_pages),
            "unique_asset_count": len(assets),
            "furniture_blocks": sum(len(page.furniture_blocks) for page in decoded_pages),
        },
    )


__all__ = [
    "DecodedBlock",
    "DecodedPage",
    "DocumentFormat",
    "adapt_docling_document_to_pages",
    "adapt_docling_document_to_pages_and_assets",
    "adapt_docling_document_to_unit_stream",
    "build_offline_docling_converter",
    "convert_bytes_with_docling",
    "normalize_docling_bbox",
]
