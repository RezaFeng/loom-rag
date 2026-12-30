# -*- coding: utf-8 -*-
"""五大输入族与通用解码算子实现（pdf/image/office/sheet/text/doc.decode@1.0.0）。"""

from __future__ import annotations

import io
import re
import zipfile
from collections.abc import Callable
from typing import Any

from app.components.parsing.context import (
    IMAGE_FORMATS,
    MARKUP_TEXT_FORMATS,
    OFFICE_FORMATS,
    SPREADSHEET_FORMATS,
    IngestRuntimeDeps,
    coerce_source_ref,
    finalize_raw_dom,
)
from app.components.parsing.specs import (
    DEFAULT_IMAGE_MAX_INPUT_BYTES,
    DEFAULT_IMAGE_MAX_PAGES,
    DEFAULT_MAX_INPUT_BYTES,
    DEFAULT_MAX_PAGES,
    DEFAULT_MAX_ROWS_PER_SHEET,
    DEFAULT_TEXT_MAX_INPUT_BYTES,
)
from app.core.custom_exception import CustomException
from app.core.enums import ContentLayer
from app.documents.decoders import (
    DocumentFormat,
    decode_csv,
    decode_html,
    decode_image,
    decode_ofd,
    decode_office,
    decode_pdf,
    decode_spreadsheet,
    decode_text_or_markdown,
    detect_document_format,
)
from app.pipelines.contracts import SourceRef, UnifiedDOM

_ZIP_SIGNATURES: tuple[bytes, ...] = (b"PK\x03\x04", b"PK\x05\x06", b"PK\x07\x08")
_SCAN_PAGE_MARKERS: tuple[bytes, ...] = (b"---SCAN_PAGE---", b"<!--SCAN_PAGE-->", b"[SCAN_PAGE]")
_WHITESPACE_PATTERN = re.compile(r"\s+")


def _validate_source_budget(source: SourceRef, max_input_bytes: int) -> None:
    """校验源字节流非空且不超过单算子输入字节预算。"""
    if not source.raw_bytes:
        raise CustomException(
            status_code=400,
            detail="输入文档内容不能为空",
            custom_code=40030,
        )
    if len(source.raw_bytes) > max_input_bytes:
        raise CustomException(
            status_code=413,
            detail=f"文档体积 {len(source.raw_bytes)} 字节超出算子预算上限 {max_input_bytes} 字节",
            custom_code=41301,
        )


def _validate_zip_safety(raw_bytes: bytes) -> None:
    """校验 ZIP 容器完整性并阻断路径穿越（Zip Slip）。"""
    try:
        with zipfile.ZipFile(io.BytesIO(raw_bytes)) as archive:
            for member_name in archive.namelist():
                normalized = member_name.replace("\\", "/")
                parts = normalized.split("/")
                has_drive_prefix = bool(parts and ":" in parts[0])
                if normalized.startswith("/") or ".." in parts or has_drive_prefix:
                    raise CustomException(
                        status_code=422,
                        detail=f"ERR_ZIP_SLIP: 检测到非法压缩包路径穿越条目 {member_name}",
                        custom_code=42203,
                    )
    except zipfile.BadZipFile as exc:
        raise CustomException(
            status_code=422,
            detail="ERR_BAD_ZIP: 容器文件损坏，无法解压",
            custom_code=42204,
        ) from exc


def _validate_pdf_structure(raw_bytes: bytes) -> None:
    """校验 PDF 字节流是否具备基本 PDF 头部/对象结构或测试分页标记。"""
    if b"/Encrypt" in raw_bytes:
        return
    if b"---PAGE---" in raw_bytes or any(marker in raw_bytes for marker in _SCAN_PAGE_MARKERS):
        return
    has_pdf_header = b"%PDF-" in raw_bytes[:1024]
    has_pdf_body = b"obj" in raw_bytes or b"%%EOF" in raw_bytes or b"BT" in raw_bytes
    if not (has_pdf_header and has_pdf_body):
        raise CustomException(
            status_code=422,
            detail="ERR_CORRUPT_PDF: PDF 文件头缺失或对象结构损坏，无法解析",
            custom_code=42204,
        )


def _validate_image_magic(raw_bytes: bytes, doc_format: DocumentFormat) -> None:
    """校验图像字节流魔数与最小长度，拦截伪造扩展名或截断损坏图像。"""
    valid = False
    if doc_format == DocumentFormat.PNG:
        valid = raw_bytes.startswith(b"\x89PNG\r\n\x1a\n") and len(raw_bytes) >= 16
    elif doc_format == DocumentFormat.JPEG:
        valid = raw_bytes.startswith(b"\xff\xd8\xff") and len(raw_bytes) >= 4
    elif doc_format == DocumentFormat.TIFF:
        valid = raw_bytes.startswith((b"II*\x00", b"MM\x00*", b"II+\x00", b"MM\x00+")) and len(raw_bytes) >= 8
    elif doc_format == DocumentFormat.GIF:
        valid = raw_bytes.startswith((b"GIF87a", b"GIF89a")) and len(raw_bytes) >= 10
    elif doc_format == DocumentFormat.WEBP:
        valid = len(raw_bytes) >= 12 and raw_bytes[:4] == b"RIFF" and raw_bytes[8:12] == b"WEBP"

    if not valid:
        raise CustomException(
            status_code=422,
            detail=f"ERR_CORRUPT_IMAGE: {doc_format.value.upper()} 图像魔数校验失败或字节流损坏",
            custom_code=42204,
        )


def decode_pdf_ofd_to_dom(
    source: SourceRef,
    *,
    max_input_bytes: int,
    max_pages: int | None,
) -> UnifiedDOM:
    """执行 PDF 与 OFD 输入族的安全校验与原始 2D IR 解码。"""
    _validate_source_budget(source, max_input_bytes)
    doc_format = detect_document_format(source.filename, source.raw_bytes, mime_type=source.mime_type)

    if doc_format == DocumentFormat.OFD:
        _validate_zip_safety(source.raw_bytes)
        try:
            dom = decode_ofd(source.raw_bytes)
        except CustomException:
            raise
        except Exception as exc:
            raise CustomException(
                status_code=422,
                detail="ERR_CORRUPT_OFD: OFD 容器结构损坏或包含非法 XML",
                custom_code=42204,
            ) from exc
    elif doc_format == DocumentFormat.PDF:
        _validate_pdf_structure(source.raw_bytes)
        try:
            dom = decode_pdf(source.raw_bytes)
        except CustomException:
            raise
        except Exception as exc:
            raise CustomException(
                status_code=422,
                detail="ERR_CORRUPT_PDF: PDF 对象流损坏，无法解析",
                custom_code=42204,
            ) from exc
    else:
        if source.raw_bytes.startswith(_ZIP_SIGNATURES):
            _validate_zip_safety(source.raw_bytes)
        raise CustomException(
            status_code=422,
            detail=f"ERR_CORRUPT_PDF: 无法按 PDF/OFD 格式解码（识别类型: {doc_format.value}）",
            custom_code=42204,
        )

    if dom.is_encrypted:
        raise CustomException(
            status_code=422,
            detail=f"ERR_ENCRYPTED_DOCUMENT: 检测到加密 {doc_format.value.upper()} 文档，请先解除密码保护",
            custom_code=42202,
        )
    return finalize_raw_dom(source, dom, input_family="pdf_ofd", max_pages=max_pages)


def decode_image_to_dom(
    source: SourceRef,
    *,
    max_input_bytes: int,
    max_pages: int | None,
) -> UnifiedDOM:
    """执行 PNG/JPEG/多页 TIFF/GIF/WEBP 图像族解码并保留逐页位图与质量探针元数据。"""
    _validate_source_budget(source, max_input_bytes)
    doc_format = detect_document_format(source.filename, source.raw_bytes, mime_type=source.mime_type)
    if doc_format not in IMAGE_FORMATS:
        raise CustomException(
            status_code=422,
            detail=f"ERR_CORRUPT_IMAGE: 不支持或已损坏的图像格式（识别类型: {doc_format.value}）",
            custom_code=42204,
        )
    _validate_image_magic(source.raw_bytes, doc_format)
    try:
        dom = decode_image(source.raw_bytes, doc_format, filename=source.filename)
    except CustomException:
        raise
    except Exception as exc:
        raise CustomException(
            status_code=422,
            detail=f"ERR_CORRUPT_IMAGE: {doc_format.value.upper()} 图像解码失败或字节流损坏",
            custom_code=42204,
        ) from exc

    red_seal_pages = [page.page_no for page in dom.pages if page.has_red_seal]
    deskew_pages = [{"page_no": page.page_no, "skew_angle": page.skew_angle} for page in dom.pages if page.needs_deskew]
    metrics: dict[str, Any] = dict(dom.metrics)
    metrics.update(
        {
            "red_seal_pages": red_seal_pages,
            "deskew_pages": deskew_pages,
            "page_skew_angles": {page.page_no: page.skew_angle for page in dom.pages},
            "needs_deskew": bool(deskew_pages),
        },
    )
    dom.metrics = metrics
    return finalize_raw_dom(source, dom, input_family="image", max_pages=max_pages)


def decode_office_to_dom(
    source: SourceRef,
    *,
    max_input_bytes: int,
    max_pages: int | None,
) -> UnifiedDOM:
    """执行微软 Office 文档的 ``office-oxide`` 单轨解码与容器/加密/损坏校验。"""
    _validate_source_budget(source, max_input_bytes)
    doc_format = detect_document_format(source.filename, source.raw_bytes, mime_type=source.mime_type)

    if source.raw_bytes.startswith(_ZIP_SIGNATURES):
        _validate_zip_safety(source.raw_bytes)
    if doc_format not in OFFICE_FORMATS:
        raise CustomException(
            status_code=422,
            detail=f"ERR_CORRUPT_OFFICE: 无法按 Office 格式解码（识别类型: {doc_format.value}）",
            custom_code=42204,
        )
    try:
        dom = decode_office(source.raw_bytes, doc_format)
    except CustomException:
        raise
    except Exception as exc:
        raise CustomException(
            status_code=422,
            detail=f"ERR_CORRUPT_OFFICE: {doc_format.value.upper()} 文档结构损坏或包含非法内容",
            custom_code=42204,
        ) from exc

    if dom.is_encrypted:
        raise CustomException(
            status_code=422,
            detail=f"ERR_ENCRYPTED_DOCUMENT: 检测到加密 {doc_format.value.upper()} 文档，请先解除密码保护",
            custom_code=42202,
        )
    return finalize_raw_dom(source, dom, input_family="office_doc", max_pages=max_pages)


def _apply_sheet_row_budget(
    dom: UnifiedDOM,
    max_rows_per_sheet: int,
) -> tuple[UnifiedDOM, list[dict[str, Any]]]:
    """按单工作表行数预算裁剪超长 ``TableGrid`` 并生成截断告警，保持显式合并拓扑无损。"""
    truncation_warnings: list[dict[str, Any]] = []
    affected_pages: set[int] = set()
    for node in dom.root_nodes:
        grid = node.table_grid
        if node.kind != "table" or grid is None or grid.num_rows <= max_rows_per_sheet:
            continue
        original_rows = grid.num_rows
        truncated = grid.truncate_rows(max_rows_per_sheet)
        if truncated is None:
            continue
        node.table_grid = truncated
        node.text = "\n".join(" | ".join(row) for row in truncated.to_expanded_rows())
        sheet_label = node.title or f"Sheet{node.page_no}"
        affected_pages.add(node.page_no)
        truncation_warnings.append(
            {
                "code": "SHEET_ROW_BUDGET_TRUNCATED",
                "page_no": node.page_no,
                "sheet": sheet_label,
                "original_rows": original_rows,
                "kept_rows": max_rows_per_sheet,
                "message": f"工作表 {sheet_label} 共 {original_rows} 行，超出预算 {max_rows_per_sheet} 行并已截断",
            },
        )
    if not truncation_warnings:
        return dom, []

    for page in dom.pages:
        if page.page_no not in affected_pages:
            continue
        parts: list[str] = []
        for node in dom.root_nodes:
            if node.page_no != page.page_no or node.layer != ContentLayer.BODY:
                continue
            if node.kind == "heading" and node.title.strip():
                parts.append(node.title.strip())
            if node.text.strip():
                parts.append(node.text.strip())
        page.raw_text = "\n".join(parts)
        page.visible_char_count = len(_WHITESPACE_PATTERN.sub("", page.raw_text))
    return dom, truncation_warnings


def decode_sheet_to_dom(
    source: SourceRef,
    *,
    max_input_bytes: int,
    max_rows_per_sheet: int,
) -> UnifiedDOM:
    """执行电子表格族解码：XLSX/XLS 走 office-oxide，XLSB/ODS 走 python-calamine，CSV 走标准库。"""
    _validate_source_budget(source, max_input_bytes)
    doc_format = detect_document_format(source.filename, source.raw_bytes, mime_type=source.mime_type)

    if source.raw_bytes.startswith(_ZIP_SIGNATURES):
        _validate_zip_safety(source.raw_bytes)
    if doc_format not in SPREADSHEET_FORMATS:
        raise CustomException(
            status_code=422,
            detail=f"ERR_CORRUPT_SPREADSHEET: 无法按表格格式解码（识别类型: {doc_format.value}）",
            custom_code=42204,
        )
    try:
        if doc_format in (DocumentFormat.XLSX, DocumentFormat.XLS):
            dom = decode_office(source.raw_bytes, doc_format, max_rows_per_sheet=max_rows_per_sheet)
        elif doc_format in (DocumentFormat.XLSB, DocumentFormat.ODS):
            dom = decode_spreadsheet(source.raw_bytes, doc_format, max_rows_per_sheet=max_rows_per_sheet)
        else:
            dom = decode_csv(source.raw_bytes, max_rows_per_sheet=max_rows_per_sheet)
    except CustomException:
        raise
    except Exception as exc:
        raise CustomException(
            status_code=422,
            detail=f"ERR_CORRUPT_SPREADSHEET: {doc_format.value.upper()} 工作簿结构损坏或解析失败",
            custom_code=42204,
        ) from exc

    if dom.is_encrypted:
        raise CustomException(
            status_code=422,
            detail=f"ERR_ENCRYPTED_DOCUMENT: 检测到加密 {doc_format.value.upper()} 工作簿，请先解除密码保护",
            custom_code=42202,
        )
    bounded_dom, row_warnings = _apply_sheet_row_budget(dom, max_rows_per_sheet)
    return finalize_raw_dom(
        source,
        bounded_dom,
        input_family="spreadsheet",
        extra_warnings=row_warnings,
    )


def _normalize_text_encoding(raw_bytes: bytes, encoding_fallback: str) -> bytes:
    """按 UTF-8 优先与配置回退字符集解码并规范化为 UTF-8 字节流。"""
    try:
        raw_bytes.decode("utf-8-sig")
    except UnicodeDecodeError:
        decoded_text = raw_bytes.decode(encoding_fallback, errors="replace")
        return decoded_text.encode("utf-8")
    return raw_bytes


def decode_universal_to_dom(
    source: SourceRef,
    *,
    max_input_bytes: int,
    max_pages: int | None,
    max_rows_per_sheet: int,
    encoding_fallback: str = "gb18030",
) -> UnifiedDOM:
    """跨五大输入族自动识别格式并派发至对应家族解码器输出统一 2D 原始 IR。"""
    _validate_source_budget(source, max_input_bytes)
    doc_format = detect_document_format(source.filename, source.raw_bytes, mime_type=source.mime_type)

    if doc_format in (DocumentFormat.PDF, DocumentFormat.OFD):
        return decode_pdf_ofd_to_dom(source, max_input_bytes=max_input_bytes, max_pages=max_pages)
    if doc_format in IMAGE_FORMATS:
        return decode_image_to_dom(source, max_input_bytes=max_input_bytes, max_pages=max_pages)
    if doc_format in OFFICE_FORMATS:
        return decode_office_to_dom(source, max_input_bytes=max_input_bytes, max_pages=max_pages)
    if doc_format in SPREADSHEET_FORMATS:
        return decode_sheet_to_dom(source, max_input_bytes=max_input_bytes, max_rows_per_sheet=max_rows_per_sheet)

    normalized_bytes = _normalize_text_encoding(source.raw_bytes, encoding_fallback)
    dom = decode_html(normalized_bytes) if doc_format == DocumentFormat.HTML else decode_text_or_markdown(normalized_bytes, doc_format)
    return finalize_raw_dom(source, dom, input_family="markup_text", max_pages=max_pages)


def decode_text_to_dom(
    source: SourceRef,
    *,
    max_input_bytes: int,
    encoding_fallback: str,
) -> UnifiedDOM:
    """解码 HTML/Markdown/TXT 文本族；若传入其他二进制格式则派发通用解码器。"""
    _validate_source_budget(source, max_input_bytes)
    doc_format = detect_document_format(source.filename, source.raw_bytes, mime_type=source.mime_type)
    if doc_format not in MARKUP_TEXT_FORMATS:
        return decode_universal_to_dom(
            source,
            max_input_bytes=max_input_bytes,
            max_pages=None,
            max_rows_per_sheet=DEFAULT_MAX_ROWS_PER_SHEET,
            encoding_fallback=encoding_fallback,
        )

    normalized_bytes = _normalize_text_encoding(source.raw_bytes, encoding_fallback)
    dom = decode_html(normalized_bytes) if doc_format == DocumentFormat.HTML else decode_text_or_markdown(normalized_bytes, doc_format)
    return finalize_raw_dom(source, dom, input_family="markup_text")


def make_decode_handlers(deps: IngestRuntimeDeps) -> dict[str, Callable[..., Any]]:
    """构造全部 6 个解码算子的可执行处理函数映射表。"""
    del deps

    def _handle_pdf_decode(node_input: SourceRef, params: dict[str, Any], context: dict[str, Any]) -> UnifiedDOM:
        del context
        return decode_pdf_ofd_to_dom(
            coerce_source_ref(node_input),
            max_input_bytes=int(params.get("max_input_bytes", DEFAULT_MAX_INPUT_BYTES)),
            max_pages=int(params.get("max_pages", DEFAULT_MAX_PAGES)),
        )

    def _handle_image_decode(node_input: SourceRef, params: dict[str, Any], context: dict[str, Any]) -> UnifiedDOM:
        del context
        return decode_image_to_dom(
            coerce_source_ref(node_input),
            max_input_bytes=int(params.get("max_input_bytes", DEFAULT_IMAGE_MAX_INPUT_BYTES)),
            max_pages=int(params.get("max_pages", DEFAULT_IMAGE_MAX_PAGES)),
        )

    def _handle_office_decode(node_input: SourceRef, params: dict[str, Any], context: dict[str, Any]) -> UnifiedDOM:
        del context
        return decode_office_to_dom(
            coerce_source_ref(node_input),
            max_input_bytes=int(params.get("max_input_bytes", DEFAULT_MAX_INPUT_BYTES)),
            max_pages=int(params.get("max_pages", DEFAULT_MAX_PAGES)),
        )

    def _handle_sheet_decode(node_input: SourceRef, params: dict[str, Any], context: dict[str, Any]) -> UnifiedDOM:
        del context
        return decode_sheet_to_dom(
            coerce_source_ref(node_input),
            max_input_bytes=int(params.get("max_input_bytes", DEFAULT_MAX_INPUT_BYTES)),
            max_rows_per_sheet=int(params.get("max_rows_per_sheet", DEFAULT_MAX_ROWS_PER_SHEET)),
        )

    def _handle_text_decode(node_input: SourceRef, params: dict[str, Any], context: dict[str, Any]) -> UnifiedDOM:
        del context
        return decode_text_to_dom(
            coerce_source_ref(node_input),
            max_input_bytes=int(params.get("max_input_bytes", DEFAULT_TEXT_MAX_INPUT_BYTES)),
            encoding_fallback=str(params.get("encoding_fallback", "gb18030")),
        )

    def _handle_doc_decode(node_input: SourceRef, params: dict[str, Any], context: dict[str, Any]) -> UnifiedDOM:
        del context
        return decode_universal_to_dom(
            coerce_source_ref(node_input),
            max_input_bytes=int(params.get("max_input_bytes", DEFAULT_MAX_INPUT_BYTES)),
            max_pages=int(params.get("max_pages", DEFAULT_MAX_PAGES)),
            max_rows_per_sheet=int(params.get("max_rows_per_sheet", DEFAULT_MAX_ROWS_PER_SHEET)),
            encoding_fallback=str(params.get("encoding_fallback", "gb18030")),
        )

    return {
        "pdf.decode@1.0.0": _handle_pdf_decode,
        "image.decode@1.0.0": _handle_image_decode,
        "office.decode@1.0.0": _handle_office_decode,
        "sheet.decode@1.0.0": _handle_sheet_decode,
        "text.decode@1.0.0": _handle_text_decode,
        "doc.decode@1.0.0": _handle_doc_decode,
    }


__all__ = [
    "decode_image_to_dom",
    "decode_office_to_dom",
    "decode_pdf_ofd_to_dom",
    "decode_sheet_to_dom",
    "decode_text_to_dom",
    "decode_universal_to_dom",
    "make_decode_handlers",
]
