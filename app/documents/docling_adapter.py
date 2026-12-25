# -*- coding: utf-8 -*-
# @Time    : 2026-12-25 11:00:00
# @Author  : yangyuexiong
# @File    : docling_adapter.py
"""离线 Docling 文档转换与统一页面/单元流（DecodedPage / UnitStream）适配器。"""

from __future__ import annotations

import io
import os
import re
from dataclasses import dataclass, field
from enum import StrEnum
from functools import lru_cache
from pathlib import Path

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
    ProvenanceItem,
    SectionHeaderItem,
    Size,
    TableItem,
    TextItem,
)

from app.core.enums import ContentLayer
from app.pipelines.contracts import SourceRef, UnitPage, UnitStream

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
    """解码生成的单条结构化内容块（含可选归一化 [0, 1000] 边界框）。"""

    kind: str
    text: str = ""
    level: int = 1
    layer: ContentLayer = ContentLayer.BODY
    table_rows: list[list[str]] | None = None
    title: str = ""
    bbox: list[int] | None = None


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


def _extract_docling_table_rows(table_item: TableItem) -> list[list[str]]:
    """从 Docling ``TableItem`` 提取二维表格行并保留跨行（``^``）与跨列合并语义。"""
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


def adapt_docling_document_to_pages(
    docling_doc: DoclingDocument,
    *,
    default_page_no: int = 1,
) -> list[DecodedPage]:
    """将 ``DoclingDocument`` 转换为带有归一化 ``[0, 1000]`` BBox 与图层隔离的 ``DecodedPage`` 列表。

    保留标题（Heading）、正文段落（Paragraph）、合并单元格表格（Table）、题注/脚注（Caption/Footnote）
    以及归入 ``ContentLayer.FURNITURE`` 的页眉页脚块。
    """
    page_sizes: dict[int, tuple[float, float]] = {}
    for pno, page_item in getattr(docling_doc, "pages", {}).items():
        size = getattr(page_item, "size", None)
        if size is not None:
            page_sizes[int(pno)] = (float(size.width), float(size.height))

    blocks_by_page: dict[int, list[DecodedBlock]] = {}
    furniture_by_page: dict[int, list[DecodedBlock]] = {}
    texts_by_page: dict[int, list[str]] = {}

    has_native_pages = bool(page_sizes)
    flow_page_no = default_page_no
    flow_page_chars = 0
    flow_page_budget = 1400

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
        if blocks_by_page.get(flow_page_no) and (
            (flow_page_chars >= 350 and flow_page_chars + block_chars > flow_page_budget)
            or (is_major_heading and flow_page_chars >= 850)
        ):
            flow_page_no += 1
            flow_page_chars = 0
        flow_page_chars += block_chars
        return flow_page_no

    for item, tree_level in docling_doc.iterate_items():
        prov_list = getattr(item, "prov", None) or []
        first_prov = prov_list[0] if prov_list else None
        raw_bbox = getattr(first_prov, "bbox", None)

        label = getattr(item, "label", None)

        if isinstance(item, TableItem) or label == DocItemLabel.TABLE:
            table_rows = _extract_docling_table_rows(item) if isinstance(item, TableItem) else []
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
            continue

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
                ),
            )
            texts_by_page[page_no].append(raw_text)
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
                ),
            )
            texts_by_page[page_no].append(raw_text)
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

    if not blocks_by_page:
        return [
            DecodedPage(
                page_no=default_page_no,
                blocks=[],
                furniture_blocks=[],
                raw_text="",
                is_scan_page=False,
                visible_char_count=0,
            ),
        ]

    pages: list[DecodedPage] = []
    for page_no in sorted(blocks_by_page.keys()):
        page_text = "\n".join(texts_by_page.get(page_no, []))
        visible_chars = _count_visible_chars(page_text)
        raw_page_blocks = blocks_by_page[page_no]
        if not has_native_pages and raw_page_blocks:
            weights = [max(24, len(b.text)) for b in raw_page_blocks]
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
    return pages


def adapt_docling_document_to_unit_stream(
    docling_doc: DoclingDocument,
    *,
    source: SourceRef,
    doc_format: DocumentFormat | str,
    input_family: str = "office",
) -> UnitStream:
    """将 ``DoclingDocument`` 直接适配为流水线 ``UnitStream`` 契约对象。"""
    decoded_pages = adapt_docling_document_to_pages(docling_doc)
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
        metrics={
            "adapter": "docling",
            "page_count": len(unit_pages),
            "furniture_blocks": sum(len(page.furniture_blocks) for page in decoded_pages),
        },
    )


__all__ = [
    "DecodedBlock",
    "DecodedPage",
    "DocumentFormat",
    "adapt_docling_document_to_pages",
    "adapt_docling_document_to_unit_stream",
    "build_offline_docling_converter",
    "convert_bytes_with_docling",
    "normalize_docling_bbox",
]
