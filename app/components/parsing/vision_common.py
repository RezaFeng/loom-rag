# -*- coding: utf-8 -*-
"""视觉算子公共数据适配与图像渲染辅助函数。"""

from __future__ import annotations

import hashlib
import inspect
import io
from collections.abc import Callable, Sequence
from typing import Any

from loguru import logger
from PIL import Image

from app.components.parsing.context import IMAGE_MIME_BY_FORMAT, document_format_from_dom
from app.core.enums import BBoxPrecision, ContentLayer
from app.documents.decoders import DocumentFormat, render_pdf_page_png
from app.documents.window_runner import VisionResolvedPage
from app.integrations.vision_spi import VisionPageResult
from app.pipelines.contracts import DocumentPage, DOMNode, MediaAsset, UnifiedDOM
from app.utils.html_table import TableCellSpec, TableGrid, parse_html_table_to_grid, table_grid_from_rows_and_meta

_CROP_ELIGIBLE_KINDS: frozenset[str] = frozenset({"figure", "chart", "image"})
_MIN_CROP_AREA_NORM = 15_000
_MAX_CROP_AREA_NORM = 900_000
_MIN_CROP_DIM_PX = 48


def sniff_image_mime(image_bytes: bytes) -> str:
    """按图像字节魔数推断 MIME 类型。"""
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


def rasterize_pdf_page_png(raw_pdf_bytes: bytes, page_no: int, *, dpi: int = 150) -> bytes | None:
    """使用 ``pypdfium2`` 按需将指定 PDF 单页光栅化为 PNG 字节流。"""
    if not raw_pdf_bytes or page_no < 1:
        return None
    try:
        return render_pdf_page_png(raw_pdf_bytes, page_no, dpi=dpi)
    except Exception:  # noqa: BLE001
        return None


def build_page_vision_payload(page: DocumentPage, dom: UnifiedDOM) -> tuple[bytes, str]:
    """构造传入视觉解析提供方的单页图像字节流与 MIME 类型。"""
    if isinstance(page.image_bytes, (bytes, bytearray)) and len(page.image_bytes) > 0:
        raw_image = bytes(page.image_bytes)
        page_mime = page.image_mime_type.strip() if page.image_mime_type.strip() else sniff_image_mime(raw_image)
        return raw_image, page_mime

    doc_format = document_format_from_dom(dom)
    source = dom.source
    if doc_format == DocumentFormat.PDF and source is not None and source.raw_bytes:
        rendered_png = rasterize_pdf_page_png(source.raw_bytes, page.page_no, dpi=150)
        if rendered_png:
            page.image_bytes = rendered_png
            page.image_mime_type = "image/png"
            return rendered_png, "image/png"

    page_mime = IMAGE_MIME_BY_FORMAT.get(doc_format) or (source.mime_type if source is not None else "") or "image/png"
    return (source.raw_bytes if source is not None else b""), page_mime


def vision_block_to_dom_node(
    block: Any,
    *,
    page_no: int,
    index: int,
    precision: BBoxPrecision,
) -> DOMNode:
    """将视觉提供方 ``VisionBlock`` 契约映射为统一 2D ``DOMNode``（含显式 ``TableGrid``）。"""
    kind = str(getattr(block, "kind", "") or "paragraph")
    layer = ContentLayer.FURNITURE if kind == "furniture" else ContentLayer.BODY
    raw_bbox = getattr(block, "bbox", None)
    has_bbox = isinstance(raw_bbox, list) and len(raw_bbox) == 4
    bbox = [int(v) for v in raw_bbox] if has_bbox and raw_bbox is not None else [0, 0, 1000, 1000]
    body_bbox = list(bbox) if has_bbox else None
    raw_group_bbox = getattr(block, "group_bbox", None)
    group_bbox = [int(v) for v in raw_group_bbox] if isinstance(raw_group_bbox, list) and len(raw_group_bbox) == 4 else None
    raw_polygon = getattr(block, "polygon", None)
    polygon = (
        [[int(pt[0]), int(pt[1])] for pt in raw_polygon if isinstance(pt, list) and len(pt) == 2]
        if isinstance(raw_polygon, list) and len(raw_polygon) >= 3
        else None
    )

    title = str(getattr(block, "title", "") or "")
    rows = getattr(block, "table_rows", None)
    span_meta = getattr(block, "table_span_meta", None)
    raw_html = str(getattr(block, "html", "") or "")
    table_grid: TableGrid | None = None
    if kind == "table" or rows or raw_html:
        table_grid = table_grid_from_rows_and_meta(rows, span_meta, title=title)
        if table_grid is None and raw_html:
            table_grid = parse_html_table_to_grid(raw_html, title=title)

    meta: dict[str, Any] = {"confidence": float(getattr(block, "confidence", 0.9) or 0.0)}
    raw_angle = getattr(block, "angle", None)
    if isinstance(raw_angle, int):
        meta["angle"] = raw_angle
    if bool(getattr(block, "failed", False)):
        meta["failed"] = True

    return DOMNode(
        node_id=f"vision-p{page_no}-{index}",
        parent_id=None,
        kind=kind,
        title=title,
        text=str(getattr(block, "text", "") or ""),
        level=int(getattr(block, "level", 0) or 0),
        layer=layer,
        page_no=page_no,
        bbox=bbox,
        body_bbox=body_bbox,
        group_bbox=group_bbox,
        polygon=polygon,
        precision=precision,
        table_grid=table_grid,
        meta=meta,
    )


def vision_page_result_to_resolved(vision_result: VisionPageResult) -> VisionResolvedPage:
    """将结构化 2D ``VisionPageResult`` 转换为窗口运行器消费的 ``VisionResolvedPage``。"""
    nodes = [
        vision_block_to_dom_node(
            block,
            page_no=vision_result.page_no,
            index=idx,
            precision=vision_result.bbox_precision,
        )
        for idx, block in enumerate(vision_result.blocks, start=1)
    ]
    return VisionResolvedPage(
        page_no=vision_result.page_no,
        text=vision_result.plain_text(),
        tables=[blk.table_rows for blk in vision_result.table_blocks() if blk.table_rows],
        nodes=nodes,
        bbox_precision=vision_result.bbox_precision,
        degraded=vision_result.degraded,
        provider_kind=vision_result.provider_kind.value,
        cached=vision_result.cached,
        confidence=float(vision_result.confidence),
    )


def build_vision_resolver_kwargs(
    resolver: Callable[..., Any],
    *,
    prefer_layout: bool,
    model_ver: str,
    has_red_seal: bool = False,
    needs_deskew: bool = False,
) -> dict[str, Any]:
    """按视觉回调签名构造可选关键字参数。"""
    kwargs: dict[str, Any] = {}
    try:
        sig = inspect.signature(resolver)
    except (TypeError, ValueError):
        return kwargs
    has_var_kw = any(param.kind == inspect.Parameter.VAR_KEYWORD for param in sig.parameters.values())
    if has_var_kw or "prefer_layout" in sig.parameters:
        kwargs["prefer_layout"] = prefer_layout
    if has_var_kw or "model_ver" in sig.parameters:
        kwargs["model_ver"] = model_ver
    if has_red_seal and (has_var_kw or "has_red_seal" in sig.parameters):
        kwargs["has_red_seal"] = True
    if needs_deskew and (has_var_kw or "needs_deskew" in sig.parameters):
        kwargs["needs_deskew"] = True
    return kwargs


def format_vision_tables_markdown(tables: Sequence[list[list[str]]]) -> str:
    """将视觉解析返回的二维表格列表渲染为 Markdown 表格文本片段。"""
    fragments: list[str] = []
    for table in tables:
        cleaned_rows = [[str(cell).strip() for cell in row] for row in table if row and any(str(cell).strip() for cell in row)]
        if not cleaned_rows:
            continue
        col_count = max(len(row) for row in cleaned_rows)
        padded = [row + [""] * (col_count - len(row)) for row in cleaned_rows]
        lines = [
            "| " + " | ".join(padded[0]) + " |",
            "| " + " | ".join("---" for _ in range(col_count)) + " |",
        ]
        lines.extend("| " + " | ".join(row) + " |" for row in padded[1:])
        fragments.append("\n".join(lines))
    return "\n\n".join(fragments)


def table_grid_from_rows(rows: Sequence[Sequence[str]], *, page_no: int, title: str = "") -> TableGrid | None:
    """将二维字符串行矩阵构造为带显式单元格拓扑的 ``TableGrid``。"""
    cleaned = [[str(cell) for cell in row] for row in rows if isinstance(row, (list, tuple))]
    if not cleaned:
        return None
    num_cols = max((len(row) for row in cleaned), default=0)
    if num_cols <= 0:
        return None
    padded = [row + [""] * (num_cols - len(row)) for row in cleaned]
    specs = tuple(
        TableCellSpec(
            row=row_idx,
            col=col_idx,
            row_span=1,
            col_span=1,
            text=cell,
            is_header=row_idx == 0,
        )
        for row_idx, row in enumerate(padded)
        for col_idx, cell in enumerate(row)
    )
    return TableGrid(
        num_rows=len(padded),
        num_cols=num_cols,
        cells=specs,
        title=title,
        row_pages=tuple([page_no] * len(padded)),
    )


def crop_vision_page_figures(page: DocumentPage, dom: UnifiedDOM) -> int:
    """在释放扫描页整页图像前，按视觉检出框裁切 ``figure``/``chart``/``image`` 子图并写入 ``dom.assets``。

    仅裁切归一化面积位于 ``[1.5%, 90%]`` 且像素宽高均 ``>= 48`` px 的图框，按 SHA-256 去重注册为
    ``MediaAsset``，并将节点 ``kind`` 规范为 ``"figure"``（原类型记入 ``meta["vision_block_kind"]``），
    使下游 ``dom.assemble`` 与 ``vision.figure_parse@1.0.0`` 自动接手 VLM 语义解读。
    """
    candidates: list[tuple[DOMNode, int, int, int, int]] = []
    for node in page.vision_nodes:
        if node.kind not in _CROP_ELIGIBLE_KINDS or node.asset_ref:
            continue
        raw_bbox = node.body_bbox if (isinstance(node.body_bbox, list) and len(node.body_bbox) == 4) else node.bbox
        if not isinstance(raw_bbox, list) or len(raw_bbox) != 4:
            continue
        x0 = max(0, min(1000, int(raw_bbox[0])))
        y0 = max(0, min(1000, int(raw_bbox[1])))
        x1 = max(0, min(1000, int(raw_bbox[2])))
        y1 = max(0, min(1000, int(raw_bbox[3])))
        x0, x1 = min(x0, x1), max(x0, x1)
        y0, y1 = min(y0, y1), max(y0, y1)
        area_norm = (x1 - x0) * (y1 - y0)
        if area_norm < _MIN_CROP_AREA_NORM or area_norm > _MAX_CROP_AREA_NORM:
            continue
        candidates.append((node, x0, y0, x1, y1))

    if not candidates:
        return 0

    raw_page_bytes = bytes(page.image_bytes) if isinstance(page.image_bytes, (bytes, bytearray)) and len(page.image_bytes) > 0 else b""
    if not raw_page_bytes:
        raw_page_bytes, _mime = build_page_vision_payload(page, dom)
    if not raw_page_bytes:
        return 0

    cropped_count = 0
    try:
        with Image.open(io.BytesIO(raw_page_bytes)) as src_img:
            img_w, img_h = src_img.size
            if img_w <= 0 or img_h <= 0:
                return 0
            rgb_img = src_img.convert("RGB") if src_img.mode not in ("RGB", "RGBA") else src_img
            try:
                for node, x0, y0, x1, y1 in candidates:
                    px0 = max(0, min(img_w, round(x0 * img_w / 1000.0)))
                    py0 = max(0, min(img_h, round(y0 * img_h / 1000.0)))
                    px1 = max(0, min(img_w, round(x1 * img_w / 1000.0)))
                    py1 = max(0, min(img_h, round(y1 * img_h / 1000.0)))
                    crop_w = px1 - px0
                    crop_h = py1 - py0
                    if crop_w < _MIN_CROP_DIM_PX or crop_h < _MIN_CROP_DIM_PX:
                        continue
                    sub_img = rgb_img.crop((px0, py0, px1, py1))
                    try:
                        out_buf = io.BytesIO()
                        sub_img.save(out_buf, format="PNG")
                        png_bytes = out_buf.getvalue()
                    finally:
                        sub_img.close()

                    digest = hashlib.sha256(png_bytes).hexdigest()
                    asset_id = f"img_{digest[:16]}"
                    existing = dom.assets.get(asset_id)
                    if existing is not None:
                        existing.occurrence_count += 1
                        asset = existing
                    else:
                        asset = MediaAsset(
                            asset_id=asset_id,
                            sha256=digest,
                            mime_type="image/png",
                            image_bytes=png_bytes,
                            filename=f"{asset_id}.png",
                            width=crop_w,
                            height=crop_h,
                            in_furniture_layer=node.layer == ContentLayer.FURNITURE,
                        )
                        dom.assets[asset_id] = asset

                    if node.kind != "figure":
                        node.meta["vision_block_kind"] = node.kind
                        node.kind = "figure"
                    asset_ref = f"assets/{asset.filename}"
                    node.asset_ref = asset_ref
                    node.meta["asset_id"] = asset_id
                    node.meta["asset_path"] = asset_ref
                    node.meta["cropped_from_vision_page"] = True
                    cropped_count += 1
            finally:
                if rgb_img is not src_img:
                    rgb_img.close()
    except Exception as exc:  # noqa: BLE001
        logger.debug("第 {} 页视觉插图框裁切降级跳过: {}", page.page_no, exc)
        return cropped_count

    if cropped_count > 0:
        dom.media_count = max(dom.media_count, len(dom.assets))
    return cropped_count


__all__ = [
    "build_page_vision_payload",
    "build_vision_resolver_kwargs",
    "crop_vision_page_figures",
    "format_vision_tables_markdown",
    "rasterize_pdf_page_png",
    "sniff_image_mime",
    "table_grid_from_rows",
    "vision_block_to_dom_node",
    "vision_page_result_to_resolved",
]
