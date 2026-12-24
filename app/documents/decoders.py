# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 18:10:00
# @Author  : yangyuexiong
# @File    : decoders.py
"""多模态文档魔数识别与 Python 标准库零依赖解码器集合。"""

from __future__ import annotations

import csv
import io
import re
import struct
import xml.etree.ElementTree as ET
import zipfile
import zlib
from dataclasses import dataclass, field
from enum import StrEnum
from html.parser import HTMLParser
from typing import Any

from app.core.enums import ContentLayer

_W_NS = "http://schemas.openxmlformats.org/wordprocessingml/2006/main"
_X_NS = "http://schemas.openxmlformats.org/spreadsheetml/2006/main"
_P_NS = "http://schemas.openxmlformats.org/presentationml/2006/main"
_A_NS = "http://schemas.openxmlformats.org/drawingml/2006/main"
_R_NS = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"
_PKG_REL_NS = "http://schemas.openxmlformats.org/package/2006/relationships"

_PNG_SIGNATURE = b"\x89PNG\r\n\x1a\n"
_JPEG_SIGNATURE = b"\xff\xd8\xff"
_TIFF_LE_SIGNATURE = b"II*\x00"
_TIFF_BE_SIGNATURE = b"MM\x00*"
_BIGTIFF_LE_SIGNATURE = b"II+\x00"
_BIGTIFF_BE_SIGNATURE = b"MM\x00+"
_GIF_SIGNATURES: tuple[bytes, ...] = (b"GIF87a", b"GIF89a")
_ZIP_SIGNATURES: tuple[bytes, ...] = (b"PK\x03\x04", b"PK\x05\x06", b"PK\x07\x08")

_SCAN_PAGE_MARKERS: tuple[bytes, ...] = (
    b"---SCAN_PAGE---",
    b"<!--SCAN_PAGE-->",
    b"[SCAN_PAGE]",
)
_IMAGE_EXTENSIONS: frozenset[str] = frozenset(
    {
        ".png",
        ".jpg",
        ".jpeg",
        ".gif",
        ".bmp",
        ".tif",
        ".tiff",
        ".webp",
        ".emf",
        ".wmf",
        ".jb2",
        ".jp2",
    },
)

_XML_UNSAFE_DECL_PATTERN = re.compile(rb"<!(?:DOCTYPE|ENTITY)\b", re.IGNORECASE)
_PDF_ENCRYPT_PATTERN = re.compile(rb"/Encrypt\b")
_PDF_OBJ_PATTERN = re.compile(rb"(\d+)\s+(\d+)\s+obj\b")
_PDF_LENGTH_DIRECT_PATTERN = re.compile(rb"/Length\s+(\d+)(?!\s+\d+\s+R\b)")
_PDF_FLATE_PATTERN = re.compile(rb"/FlateDecode\b")
_PDF_IMAGE_SUBTYPE_PATTERN = re.compile(rb"/Subtype\s*/Image\b")
_PDF_PAGE_TYPE_PATTERN = re.compile(rb"/Type\s*/Page(?![A-Za-z])")
_PDF_PAGES_TYPE_PATTERN = re.compile(rb"/Type\s*/Pages(?![A-Za-z])")
_PDF_ROOT_REF_PATTERN = re.compile(rb"/Root\s+(\d+)\s+(\d+)\s+R\b")
_PDF_PAGES_REF_PATTERN = re.compile(rb"/Pages\s+(\d+)\s+(\d+)\s+R\b")
_PDF_KIDS_ARRAY_PATTERN = re.compile(rb"/Kids\s*\[([^\]]*)\]", re.DOTALL)
_PDF_CONTENTS_ARRAY_PATTERN = re.compile(rb"/Contents\s*\[([^\]]*)\]", re.DOTALL)
_PDF_CONTENTS_REF_PATTERN = re.compile(rb"/Contents\s+(\d+)\s+(\d+)\s+R\b")
_PDF_REF_PATTERN = re.compile(rb"(\d+)\s+(\d+)\s+R\b")
_PDF_DELIMITERS = frozenset(b" \t\r\n\f\x00()<>[]{}/%")

_DOCX_HEADING_STYLE_PATTERN = re.compile(r"^(?:heading\s*|标题\s*)([1-6])$", re.IGNORECASE)
_CELL_REF_PATTERN = re.compile(r"^([A-Za-z]+)(\d+)$")
_NATURAL_NUM_PATTERN = re.compile(r"(\d+)")
_HTML_SNIFF_PATTERN = re.compile(r"^\s*(?:<!doctype\s+html|<html\b|<head\b|<body\b)", re.IGNORECASE)
_HTML_TABLE_PATTERN = re.compile(r"<table\b[^>]*>.*?</table>", re.IGNORECASE | re.DOTALL)

_MAX_TIFF_IFD_PAGES = 10_000
_MIN_PDF_IMAGE_PAGE_CHARS = 10


class DocumentFormat(StrEnum):
    """基于魔数与容器内部结构识别出的统一文档格式枚举。"""

    PNG = "png"
    JPEG = "jpeg"
    TIFF = "tiff"
    GIF = "gif"
    PDF = "pdf"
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
    """解码生成的单条结构化内容块。"""

    kind: str
    text: str = ""
    level: int = 1
    layer: ContentLayer = ContentLayer.BODY
    table_rows: list[list[str]] | None = None
    title: str = ""


@dataclass(frozen=True)
class DecodedPage:
    """单页解码结果，包含正文层、不可见层与备注层。"""

    page_no: int
    blocks: list[DecodedBlock] = field(default_factory=list)
    invisible_blocks: list[DecodedBlock] = field(default_factory=list)
    notes_blocks: list[DecodedBlock] = field(default_factory=list)
    raw_text: str = ""
    is_scan_page: bool = False
    has_red_seal: bool = False
    visible_char_count: int = 0


@dataclass(frozen=True)
class DecodedDocument:
    """多格式统一解码输出结构。"""

    doc_format: DocumentFormat
    pages: list[DecodedPage] = field(default_factory=list)
    full_text: str = ""
    media_count: int = 0
    has_signatures: bool = False
    is_encrypted: bool = False
    page_count: int = 0
    warnings: list[dict[str, Any]] = field(default_factory=list)


@dataclass(frozen=True)
class PDFPageSample:
    """PDF 单页采样分析结果。"""

    page_no: int
    visible_chars: int
    invisible_chars: int
    has_image_op: bool
    is_scan_page: bool


@dataclass(frozen=True)
class PDFSampleResult:
    """PDF 分层采样预检聚合结果。"""

    total_pages: int
    sampled_pages: list[PDFPageSample]
    digital_pages: int
    scan_pages: int
    is_encrypted: bool


def _local_tag(tag: str) -> str:
    """剥离 XML 命名空间前缀，返回本地标签名。"""
    if "}" in tag:
        return tag.rsplit("}", 1)[1]
    return tag


def _natural_sort_key(text: str) -> list[int | str]:
    """生成用于文件名自然排序的键（如 slide2 排在 slide10 之前）。"""
    parts = _NATURAL_NUM_PATTERN.split(text)
    return [int(part) if part.isdigit() else part.lower() for part in parts]


def _parse_xml_safe(xml_bytes: bytes) -> ET.Element:
    """安全解析 XML 字节流，阻断 DOCTYPE 与 ENTITY 实体展开风险。"""
    if _XML_UNSAFE_DECL_PATTERN.search(xml_bytes):
        raise ValueError("XML 包含禁止的 DOCTYPE 或 ENTITY 声明")
    return ET.fromstring(xml_bytes)  # noqa: S314


def decode_text_bytes(raw_bytes: bytes) -> str:
    """按 UTF-8（去 BOM）优先、GB18030 兜底解码文本字节流。"""
    try:
        return raw_bytes.decode("utf-8-sig")
    except UnicodeDecodeError:
        return raw_bytes.decode("gb18030", errors="replace")


def _count_visible_chars(text: str) -> int:
    """统计去除空白后的可见字符数量。"""
    return len(re.sub(r"\s+", "", text))


def count_tiff_pages(raw_bytes: bytes) -> int:
    """解析 TIFF/BigTIFF 多 IFD 链表并返回页数。

    Args:
        raw_bytes: TIFF 原始字节流。

    Returns:
        解析得到的图像页数（合法 TIFF 至少返回 1）。
    """
    if len(raw_bytes) < 8:
        return 1

    byte_order = raw_bytes[:2]
    if byte_order == b"II":
        endian = "<"
    elif byte_order == b"MM":
        endian = ">"
    else:
        return 1

    magic = struct.unpack_from(f"{endian}H", raw_bytes, 2)[0]
    visited: set[int] = set()
    pages = 0

    if magic == 42:
        offset = struct.unpack_from(f"{endian}I", raw_bytes, 4)[0]
        while offset != 0 and offset not in visited and pages < _MAX_TIFF_IFD_PAGES:
            if offset + 2 > len(raw_bytes):
                break
            visited.add(offset)
            entry_count = struct.unpack_from(f"{endian}H", raw_bytes, offset)[0]
            pages += 1
            next_pos = offset + 2 + entry_count * 12
            if next_pos + 4 > len(raw_bytes):
                break
            offset = struct.unpack_from(f"{endian}I", raw_bytes, next_pos)[0]
        return max(pages, 1)

    if magic == 43 and len(raw_bytes) >= 16:
        offset_size = struct.unpack_from(f"{endian}H", raw_bytes, 4)[0]
        if offset_size != 8:
            return 1
        offset = struct.unpack_from(f"{endian}Q", raw_bytes, 8)[0]
        while offset != 0 and offset not in visited and pages < _MAX_TIFF_IFD_PAGES:
            if offset + 8 > len(raw_bytes):
                break
            visited.add(offset)
            entry_count = struct.unpack_from(f"{endian}Q", raw_bytes, offset)[0]
            pages += 1
            next_pos = offset + 8 + entry_count * 20
            if next_pos + 8 > len(raw_bytes):
                break
            offset = struct.unpack_from(f"{endian}Q", raw_bytes, next_pos)[0]
        return max(pages, 1)

    return 1


def _detect_zip_container_format(raw_bytes: bytes) -> DocumentFormat:
    """根据 ZIP 内部特征条目区分 DOCX、XLSX、PPTX、OFD 或普通 ZIP。"""
    try:
        with zipfile.ZipFile(io.BytesIO(raw_bytes)) as archive:
            names = {name.replace("\\", "/").lstrip("/") for name in archive.namelist()}
    except zipfile.BadZipFile:
        return DocumentFormat.ZIP

    lower_names = {name.lower() for name in names}
    if "word/document.xml" in lower_names:
        return DocumentFormat.DOCX
    if "xl/workbook.xml" in lower_names:
        return DocumentFormat.XLSX
    if "ppt/presentation.xml" in lower_names:
        return DocumentFormat.PPTX
    if "ofd.xml" in lower_names:
        return DocumentFormat.OFD
    return DocumentFormat.ZIP


def detect_document_format(
    filename: str,
    raw_bytes: bytes,
    mime_type: str = "",
) -> DocumentFormat:
    """结合魔数签名、ZIP 容器内条目、MIME 类型与扩展名识别文档格式。

    Args:
        filename: 原始文件名（可为空）。
        raw_bytes: 文档原始字节流。
        mime_type: 可选 MIME 类型字符串。

    Returns:
        识别出的 ``DocumentFormat`` 枚举值。
    """
    if raw_bytes.startswith(_PNG_SIGNATURE):
        return DocumentFormat.PNG
    if raw_bytes.startswith(_JPEG_SIGNATURE):
        return DocumentFormat.JPEG
    if raw_bytes.startswith((_TIFF_LE_SIGNATURE, _TIFF_BE_SIGNATURE, _BIGTIFF_LE_SIGNATURE, _BIGTIFF_BE_SIGNATURE)):
        return DocumentFormat.TIFF
    if raw_bytes.startswith(_GIF_SIGNATURES):
        return DocumentFormat.GIF
    if b"%PDF-" in raw_bytes[:1024]:
        return DocumentFormat.PDF
    if raw_bytes.startswith(_ZIP_SIGNATURES):
        return _detect_zip_container_format(raw_bytes)

    normalized_mime = mime_type.lower().strip()
    lower_name = filename.lower().strip()

    if normalized_mime == "image/png" or lower_name.endswith(".png"):
        return DocumentFormat.PNG
    if normalized_mime in ("image/jpeg", "image/jpg") or lower_name.endswith((".jpg", ".jpeg")):
        return DocumentFormat.JPEG
    if normalized_mime == "image/tiff" or lower_name.endswith((".tif", ".tiff")):
        return DocumentFormat.TIFF
    if normalized_mime == "image/gif" or lower_name.endswith(".gif"):
        return DocumentFormat.GIF
    if normalized_mime.startswith("image/"):
        return DocumentFormat.PNG

    if normalized_mime == "application/pdf" or lower_name.endswith(".pdf"):
        return DocumentFormat.PDF

    if normalized_mime == "application/vnd.openxmlformats-officedocument.wordprocessingml.document" or lower_name.endswith(".docx"):
        return DocumentFormat.DOCX
    if normalized_mime == "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet" or lower_name.endswith(".xlsx"):
        return DocumentFormat.XLSX
    if normalized_mime == "application/vnd.openxmlformats-officedocument.presentationml.presentation" or lower_name.endswith(".pptx"):
        return DocumentFormat.PPTX
    if normalized_mime == "application/ofd" or lower_name.endswith(".ofd"):
        return DocumentFormat.OFD
    if normalized_mime in ("application/zip", "application/x-zip-compressed") or lower_name.endswith(".zip"):
        return DocumentFormat.ZIP

    if normalized_mime in ("text/html", "application/xhtml+xml") or lower_name.endswith((".html", ".htm", ".xhtml")):
        return DocumentFormat.HTML
    if normalized_mime in ("text/csv", "application/csv") or lower_name.endswith(".csv"):
        return DocumentFormat.CSV
    if normalized_mime in ("text/markdown", "text/x-markdown") or lower_name.endswith((".md", ".markdown", ".mdown")):
        return DocumentFormat.MARKDOWN

    head_sample = decode_text_bytes(raw_bytes[:512])
    if _HTML_SNIFF_PATTERN.match(head_sample):
        return DocumentFormat.HTML

    return DocumentFormat.TEXT


# ---------------------------------------------------------------------------
# PDF 解析与 16 页分层采样器
# ---------------------------------------------------------------------------


def _decode_pdf_bytes_to_str(raw_data: bytes) -> str:
    """将 PDF 字符串原始字节按 UTF-16BE / UTF-8 / Latin-1 解码为文本。"""
    if raw_data.startswith(b"\xfe\xff"):
        return raw_data[2:].decode("utf-16-be", errors="replace")
    if raw_data.startswith(b"\xff\xfe"):
        return raw_data[2:].decode("utf-16-le", errors="replace")
    try:
        return raw_data.decode("utf-8")
    except UnicodeDecodeError:
        return raw_data.decode("latin-1", errors="replace")


def _parse_pdf_literal_string(data: bytes, start: int) -> tuple[str, int]:
    """从 ``(`` 位置解析 PDF 字面量字符串（支持嵌套括号与转义序列）。"""
    pos = start + 1
    length = len(data)
    depth = 1
    out = bytearray()

    while pos < length and depth > 0:
        ch = data[pos]
        if ch == 0x5C:  # backslash
            pos += 1
            if pos >= length:
                break
            esc = data[pos]
            if esc == ord("n"):
                out.append(0x0A)
                pos += 1
            elif esc == ord("r"):
                out.append(0x0D)
                pos += 1
            elif esc == ord("t"):
                out.append(0x09)
                pos += 1
            elif esc == ord("b"):
                out.append(0x08)
                pos += 1
            elif esc == ord("f"):
                out.append(0x0C)
                pos += 1
            elif esc in (ord("("), ord(")"), 0x5C):
                out.append(esc)
                pos += 1
            elif esc == 0x0D:
                pos += 1
                if pos < length and data[pos] == 0x0A:
                    pos += 1
            elif esc == 0x0A:
                pos += 1
            elif ord("0") <= esc <= ord("7"):
                oct_digits = bytearray([esc])
                pos += 1
                for _ in range(2):
                    if pos < length and ord("0") <= data[pos] <= ord("7"):
                        oct_digits.append(data[pos])
                        pos += 1
                    else:
                        break
                out.append(int(oct_digits.decode("ascii"), 8) & 0xFF)
            else:
                out.append(esc)
                pos += 1
        elif ch == ord("("):
            depth += 1
            out.append(ch)
            pos += 1
        elif ch == ord(")"):
            depth -= 1
            if depth > 0:
                out.append(ch)
            pos += 1
        else:
            out.append(ch)
            pos += 1

    return _decode_pdf_bytes_to_str(bytes(out)), pos


def _parse_pdf_hex_string(data: bytes, start: int) -> tuple[str, int]:
    """从 ``<`` 位置解析 PDF 十六进制字符串。"""
    end = data.find(b">", start + 1)
    if end == -1:
        return "", len(data)
    hex_raw = re.sub(rb"\s+", b"", data[start + 1 : end])
    if len(hex_raw) % 2 == 1:
        hex_raw += b"0"
    try:
        decoded_bytes = bytes.fromhex(hex_raw.decode("ascii"))
    except ValueError:
        return "", end + 1
    return _decode_pdf_bytes_to_str(decoded_bytes), end + 1


def _skip_pdf_dict(data: bytes, start: int) -> int:
    """跳过内容流中的内联字典 ``<< ... >>``。"""
    pos = start + 2
    length = len(data)
    depth = 1
    while pos < length and depth > 0:
        if data[pos : pos + 2] == b"<<":
            depth += 1
            pos += 2
        elif data[pos : pos + 2] == b">>":
            depth -= 1
            pos += 2
        elif data[pos] == ord("("):
            _, pos = _parse_pdf_literal_string(data, pos)
        else:
            pos += 1
    return pos


def _parse_pdf_array(data: bytes, start: int) -> tuple[list[str], int]:
    """解析 PDF 内容流中的数组 ``[...]``，收集其中的文本片段。"""
    pos = start + 1
    length = len(data)
    items: list[str] = []

    while pos < length:
        ch = data[pos]
        if ch in b" \t\r\n\f\x00":
            pos += 1
            continue
        if ch == ord("]"):
            return items, pos + 1
        if ch == ord("("):
            text, pos = _parse_pdf_literal_string(data, pos)
            items.append(text)
            continue
        if ch == ord("<"):
            if data[pos : pos + 2] == b"<<":
                pos = _skip_pdf_dict(data, pos)
            else:
                text, pos = _parse_pdf_hex_string(data, pos)
                items.append(text)
            continue
        if ch == ord("["):
            nested, pos = _parse_pdf_array(data, pos)
            items.extend(nested)
            continue
        if ch == ord("%"):
            nl = data.find(b"\n", pos)
            pos = length if nl == -1 else nl + 1
            continue
        while pos < length and data[pos] not in _PDF_DELIMITERS:
            pos += 1

    return items, pos


def _extract_pdf_stream_layers(stream_bytes: bytes) -> tuple[str, str, bool]:
    """解析 PDF 内容流算子，按文本渲染模式分离正文层与 3 Tr / 7 Tr 不可见层。

    Args:
        stream_bytes: 解压后的 PDF 内容流字节。

    Returns:
        三元组 ``(body_text, invisible_text, has_image_op)``。
    """
    pos = 0
    length = len(stream_bytes)
    operands: list[tuple[str, Any]] = []
    tr_stack: list[int] = []
    current_tr = 0
    body_parts: list[str] = []
    invisible_parts: list[str] = []
    has_image_op = False

    def _record_text(fragment: str) -> None:
        cleaned = fragment.strip()
        if not cleaned:
            return
        if current_tr in (3, 7):
            invisible_parts.append(cleaned)
        else:
            body_parts.append(cleaned)

    while pos < length:
        ch = stream_bytes[pos]
        if ch in b" \t\r\n\f\x00":
            pos += 1
            continue
        if ch == ord("%"):
            nl = stream_bytes.find(b"\n", pos)
            pos = length if nl == -1 else nl + 1
            continue
        if ch == ord("("):
            text, pos = _parse_pdf_literal_string(stream_bytes, pos)
            operands.append(("str", text))
            continue
        if ch == ord("<"):
            if stream_bytes[pos : pos + 2] == b"<<":
                pos = _skip_pdf_dict(stream_bytes, pos)
            else:
                text, pos = _parse_pdf_hex_string(stream_bytes, pos)
                operands.append(("str", text))
            continue
        if ch == ord("["):
            arr_items, pos = _parse_pdf_array(stream_bytes, pos)
            operands.append(("arr", arr_items))
            continue
        if ch == ord("/"):
            pos += 1
            name_start = pos
            while pos < length and stream_bytes[pos] not in _PDF_DELIMITERS:
                pos += 1
            operands.append(("name", stream_bytes[name_start:pos]))
            continue
        if ch in (ord(")"), ord(">"), ord("]"), ord("{"), ord("}")):
            pos += 1
            continue

        tok_start = pos
        while pos < length and stream_bytes[pos] not in _PDF_DELIMITERS:
            pos += 1
        token = stream_bytes[tok_start:pos]
        if not token:
            continue

        # 判断是否为数值操作数
        if (token[0] in b"+-.0123456789") and token not in (b"+", b"-", b"."):
            try:
                num_val = float(token)
            except ValueError:
                num_val = None
            if num_val is not None:
                operands.append(("num", num_val))
                continue

        if token == b"q":
            tr_stack.append(current_tr)
            operands.clear()
        elif token == b"Q":
            if tr_stack:
                current_tr = tr_stack.pop()
            operands.clear()
        elif token == b"Tr":
            if operands and operands[-1][0] == "num":
                current_tr = int(operands[-1][1])
            operands.clear()
        elif token in (b"Tj", b"'", b'"'):
            for kind, value in reversed(operands):
                if kind == "str":
                    _record_text(value)
                    break
            operands.clear()
        elif token == b"TJ":
            for kind, value in reversed(operands):
                if kind == "arr":
                    _record_text("".join(value))
                    break
            operands.clear()
        elif token == b"Do":
            has_image_op = True
            operands.clear()
        elif token == b"BI":
            has_image_op = True
            operands.clear()
            ei_pos = stream_bytes.find(b"EI", pos)
            if ei_pos != -1:
                pos = ei_pos + 2
        else:
            operands.clear()

    return "\n".join(body_parts), "\n".join(invisible_parts), has_image_op


def _decompress_pdf_stream(dict_bytes: bytes, stream_bytes: bytes) -> bytes:
    """对声明 ``/FlateDecode`` 的 PDF 流执行 zlib 解压。"""
    if not _PDF_FLATE_PATTERN.search(dict_bytes):
        return stream_bytes
    stripped = stream_bytes.strip(b"\r\n")
    for candidate in (stream_bytes, stripped):
        try:
            return zlib.decompress(candidate)
        except zlib.error:
            try:
                return zlib.decompress(candidate, -zlib.MAX_WBITS)
            except zlib.error:
                continue
    return stream_bytes


def _parse_pdf_objects(raw_bytes: bytes) -> list[tuple[tuple[int, int], bytes, bytes | None]]:
    """按顺序扫描 PDF 间接对象，提取对象字典及可选的解压流数据。"""
    objects: list[tuple[tuple[int, int], bytes, bytes | None]] = []
    pos = 0
    length = len(raw_bytes)

    while pos < length:
        match = _PDF_OBJ_PATTERN.search(raw_bytes, pos)
        if match is None:
            break
        obj_key = (int(match.group(1)), int(match.group(2)))
        body_start = match.end()

        endobj_pos = raw_bytes.find(b"endobj", body_start)
        stream_pos = raw_bytes.find(b"stream", body_start)

        if stream_pos != -1 and (endobj_pos == -1 or stream_pos < endobj_pos):
            dict_bytes = raw_bytes[body_start:stream_pos]
            data_start = stream_pos + 6
            if raw_bytes[data_start : data_start + 2] == b"\r\n":
                data_start += 2
            elif raw_bytes[data_start : data_start + 1] == b"\n":
                data_start += 1

            raw_stream: bytes | None = None
            next_pos = data_start
            length_match = _PDF_LENGTH_DIRECT_PATTERN.search(dict_bytes)
            if length_match is not None:
                declared_len = int(length_match.group(1))
                candidate_end = data_start + declared_len
                if candidate_end <= length:
                    lookahead = raw_bytes[candidate_end : candidate_end + 32]
                    rel_endstream = lookahead.find(b"endstream")
                    if rel_endstream != -1:
                        raw_stream = raw_bytes[data_start:candidate_end]
                        next_pos = candidate_end + rel_endstream + 9

            if raw_stream is None:
                endstream_pos = raw_bytes.find(b"endstream", data_start)
                if endstream_pos == -1:
                    break
                raw_stream = raw_bytes[data_start:endstream_pos]
                if raw_stream.endswith(b"\r\n"):
                    raw_stream = raw_stream[:-2]
                elif raw_stream.endswith(b"\n"):
                    raw_stream = raw_stream[:-1]
                next_pos = endstream_pos + 9

            if _PDF_IMAGE_SUBTYPE_PATTERN.search(dict_bytes):
                decompressed: bytes | None = b""
            else:
                decompressed = _decompress_pdf_stream(dict_bytes, raw_stream)
            objects.append((obj_key, dict_bytes, decompressed))

            after_endobj = raw_bytes.find(b"endobj", next_pos)
            pos = after_endobj + 6 if after_endobj != -1 else next_pos
        else:
            if endobj_pos == -1:
                dict_bytes = raw_bytes[body_start:]
                objects.append((obj_key, dict_bytes, None))
                break
            dict_bytes = raw_bytes[body_start:endobj_pos]
            objects.append((obj_key, dict_bytes, None))
            pos = endobj_pos + 6

    return objects


def _extract_pdf_page_streams(raw_bytes: bytes) -> list[tuple[bytes, bool]]:
    """按页面顺序提取 PDF 每页的内容流字节及扫描页标记。

    返回列表元素为 ``(content_stream_bytes, is_explicit_scan_marker)``。
    """
    if b"---PAGE---" in raw_bytes or any(marker in raw_bytes for marker in _SCAN_PAGE_MARKERS):
        result: list[tuple[bytes, bool]] = []
        for segment in raw_bytes.split(b"---PAGE---"):
            is_scan = any(marker in segment for marker in _SCAN_PAGE_MARKERS)
            result.append((segment, is_scan))
        return result

    objects = _parse_pdf_objects(raw_bytes)
    obj_map: dict[tuple[int, int], tuple[bytes, bytes | None]] = {obj_key: (dict_bytes, stream_bytes) for obj_key, dict_bytes, stream_bytes in objects}

    ordered_page_keys: list[tuple[int, int]] = []
    visited_tree: set[tuple[int, int]] = set()

    def _collect_kids(node_key: tuple[int, int]) -> None:
        if node_key in visited_tree or node_key not in obj_map:
            return
        visited_tree.add(node_key)
        node_dict, _ = obj_map[node_key]
        if _PDF_PAGES_TYPE_PATTERN.search(node_dict):
            kids_match = _PDF_KIDS_ARRAY_PATTERN.search(node_dict)
            if kids_match is not None:
                for ref_match in _PDF_REF_PATTERN.finditer(kids_match.group(1)):
                    _collect_kids((int(ref_match.group(1)), int(ref_match.group(2))))
        elif _PDF_PAGE_TYPE_PATTERN.search(node_dict):
            ordered_page_keys.append(node_key)

    root_match = _PDF_ROOT_REF_PATTERN.search(raw_bytes)
    if root_match is not None:
        catalog_key = (int(root_match.group(1)), int(root_match.group(2)))
        catalog_entry = obj_map.get(catalog_key)
        if catalog_entry is not None:
            pages_ref = _PDF_PAGES_REF_PATTERN.search(catalog_entry[0])
            if pages_ref is not None:
                _collect_kids((int(pages_ref.group(1)), int(pages_ref.group(2))))

    if not ordered_page_keys:
        for obj_key, dict_bytes, _ in objects:
            if _PDF_PAGE_TYPE_PATTERN.search(dict_bytes):
                ordered_page_keys.append(obj_key)

    if ordered_page_keys:
        page_streams: list[tuple[bytes, bool]] = []
        for page_key in ordered_page_keys:
            page_dict, _ = obj_map[page_key]
            content_refs: list[tuple[int, int]] = []
            arr_match = _PDF_CONTENTS_ARRAY_PATTERN.search(page_dict)
            if arr_match is not None:
                content_refs.extend((int(m.group(1)), int(m.group(2))) for m in _PDF_REF_PATTERN.finditer(arr_match.group(1)))
            else:
                single_match = _PDF_CONTENTS_REF_PATTERN.search(page_dict)
                if single_match is not None:
                    content_refs.append((int(single_match.group(1)), int(single_match.group(2))))

            merged_chunks: list[bytes] = []
            for ref_key in content_refs:
                ref_entry = obj_map.get(ref_key)
                if ref_entry is not None and ref_entry[1]:
                    merged_chunks.append(ref_entry[1])
            page_streams.append((b"\n".join(merged_chunks), False))
        return page_streams

    # 兜底：存在流对象但缺少 /Type /Page 元数据时，汇总非图像流对象
    non_empty_streams = [stream_bytes for _, dict_bytes, stream_bytes in objects if stream_bytes and not _PDF_IMAGE_SUBTYPE_PATTERN.search(dict_bytes)]
    if non_empty_streams:
        return [(stream_bytes, False) for stream_bytes in non_empty_streams]

    return [(raw_bytes, False)]


def sample_pdf_pages(raw_bytes: bytes, max_samples: int = 16) -> PDFSampleResult:
    """对 PDF 执行最多 ``max_samples`` 页的分层采样，解压 FlateDecode 并剥离 3 Tr / 7 Tr 不可见文本。

    Args:
        raw_bytes: PDF 原始字节流。
        max_samples: 最大采样页数（默认 16 页）。

    Returns:
        包含总页数、各采样页可见字数、数字页数与扫描页数的 ``PDFSampleResult``。
    """
    is_encrypted = bool(_PDF_ENCRYPT_PATTERN.search(raw_bytes))
    if is_encrypted:
        return PDFSampleResult(
            total_pages=0,
            sampled_pages=[],
            digital_pages=0,
            scan_pages=0,
            is_encrypted=True,
        )

    page_streams = _extract_pdf_page_streams(raw_bytes)
    total_pages = len(page_streams)
    if total_pages == 0:
        return PDFSampleResult(
            total_pages=0,
            sampled_pages=[],
            digital_pages=0,
            scan_pages=0,
            is_encrypted=False,
        )

    if total_pages <= max_samples or max_samples <= 1:
        indices = list(range(total_pages))
    else:
        raw_indices = [round(i * (total_pages - 1) / (max_samples - 1)) for i in range(max_samples)]
        indices = sorted(set(raw_indices))

    samples: list[PDFPageSample] = []
    digital_pages = 0
    scan_pages = 0

    for idx in indices:
        stream_bytes, explicit_scan = page_streams[idx]
        if explicit_scan:
            samples.append(
                PDFPageSample(
                    page_no=idx + 1,
                    visible_chars=0,
                    invisible_chars=0,
                    has_image_op=True,
                    is_scan_page=True,
                ),
            )
            scan_pages += 1
            continue

        body_text, invisible_text, has_image_op = _extract_pdf_stream_layers(stream_bytes)
        visible_chars = _count_visible_chars(body_text)
        invisible_chars = _count_visible_chars(invisible_text)
        is_scan = visible_chars == 0 or (has_image_op and visible_chars < _MIN_PDF_IMAGE_PAGE_CHARS)

        samples.append(
            PDFPageSample(
                page_no=idx + 1,
                visible_chars=visible_chars,
                invisible_chars=invisible_chars,
                has_image_op=has_image_op,
                is_scan_page=is_scan,
            ),
        )
        if is_scan:
            scan_pages += 1
        else:
            digital_pages += 1

    return PDFSampleResult(
        total_pages=total_pages,
        sampled_pages=samples,
        digital_pages=digital_pages,
        scan_pages=scan_pages,
        is_encrypted=False,
    )


def decode_pdf(raw_bytes: bytes) -> DecodedDocument:
    """使用标准库解析 PDF 文档，提取逐页正文与 3 Tr / 7 Tr 不可见层文本。"""
    is_encrypted = bool(_PDF_ENCRYPT_PATTERN.search(raw_bytes))
    if is_encrypted:
        return DecodedDocument(
            doc_format=DocumentFormat.PDF,
            pages=[],
            full_text="",
            is_encrypted=True,
            page_count=0,
        )

    page_streams = _extract_pdf_page_streams(raw_bytes)
    pages: list[DecodedPage] = []
    body_texts: list[str] = []

    for page_no, (stream_bytes, explicit_scan) in enumerate(page_streams, start=1):
        if explicit_scan:
            pages.append(
                DecodedPage(
                    page_no=page_no,
                    blocks=[],
                    invisible_blocks=[],
                    raw_text="",
                    is_scan_page=True,
                    visible_char_count=0,
                ),
            )
            continue

        body_text, invisible_text, has_image_op = _extract_pdf_stream_layers(stream_bytes)
        visible_chars = _count_visible_chars(body_text)
        is_scan = visible_chars == 0 or (has_image_op and visible_chars < _MIN_PDF_IMAGE_PAGE_CHARS)

        blocks: list[DecodedBlock] = []
        if body_text.strip():
            blocks.extend(
                DecodedBlock(
                    kind="paragraph",
                    text=line.strip(),
                    layer=ContentLayer.BODY,
                )
                for line in body_text.splitlines()
                if line.strip()
            )
            body_texts.append(body_text)

        invisible_blocks: list[DecodedBlock] = []
        if invisible_text.strip():
            invisible_blocks.append(
                DecodedBlock(
                    kind="invisible_text",
                    text=invisible_text.strip(),
                    layer=ContentLayer.INVISIBLE,
                ),
            )

        pages.append(
            DecodedPage(
                page_no=page_no,
                blocks=blocks,
                invisible_blocks=invisible_blocks,
                raw_text=body_text,
                is_scan_page=is_scan,
                visible_char_count=visible_chars,
            ),
        )

    return DecodedDocument(
        doc_format=DocumentFormat.PDF,
        pages=pages,
        full_text="\n".join(body_texts),
        is_encrypted=False,
        page_count=len(pages),
    )


# ---------------------------------------------------------------------------
# DOCX 解码器
# ---------------------------------------------------------------------------


def _extract_docx_paragraph_text(p_elem: ET.Element) -> str:
    """提取 Word 段落节点中的完整文本（含制表符与显式换行）。"""
    parts: list[str] = []
    for elem in p_elem.iter():
        tag = _local_tag(elem.tag)
        if tag == "t" and elem.text:
            parts.append(elem.text)
        elif tag == "tab":
            parts.append("\t")
        elif tag in ("br", "cr"):
            parts.append("\n")
    return "".join(parts).strip()


def _detect_docx_heading_level(p_elem: ET.Element) -> int | None:
    """识别 Word 段落的 Heading1..6 样式或 outlineLvl 大纲级别。"""
    p_pr = p_elem.find(f"{{{_W_NS}}}pPr")
    if p_pr is None:
        return None

    p_style = p_pr.find(f"{{{_W_NS}}}pStyle")
    if p_style is not None:
        style_val = p_style.attrib.get(f"{{{_W_NS}}}val", "").strip()
        match = _DOCX_HEADING_STYLE_PATTERN.match(style_val)
        if match is not None:
            return int(match.group(1))

    outline = p_pr.find(f"{{{_W_NS}}}outlineLvl")
    if outline is not None:
        val_str = outline.attrib.get(f"{{{_W_NS}}}val", "").strip()
        if val_str.isdigit():
            level = int(val_str) + 1
            if 1 <= level <= 6:
                return level

    return None


def _parse_docx_table(tbl_elem: ET.Element) -> list[list[str]]:
    """解析 Word 表格，展开 ``w:gridSpan`` 跨列并将 ``w:vMerge`` 续行标记为 ``^``。"""
    rows: list[list[str]] = []
    for tr in tbl_elem.findall(f"{{{_W_NS}}}tr"):
        row_cells: list[str] = []
        for tc in tr.findall(f"{{{_W_NS}}}tc"):
            tc_pr = tc.find(f"{{{_W_NS}}}tcPr")
            colspan = 1
            is_vmerge_continue = False
            if tc_pr is not None:
                grid_span = tc_pr.find(f"{{{_W_NS}}}gridSpan")
                if grid_span is not None:
                    span_raw = grid_span.attrib.get(f"{{{_W_NS}}}val", "1")
                    if span_raw.isdigit():
                        colspan = max(int(span_raw), 1)

                v_merge = tc_pr.find(f"{{{_W_NS}}}vMerge")
                if v_merge is not None:
                    v_val = v_merge.attrib.get(f"{{{_W_NS}}}val", "").strip().lower()
                    if v_val != "restart":
                        is_vmerge_continue = True

            if is_vmerge_continue:
                cell_value = "^"
            else:
                para_texts = [_extract_docx_paragraph_text(p) for p in tc.findall(f"{{{_W_NS}}}p")]
                joined = " ".join(text for text in para_texts if text)
                cell_value = " ".join(joined.split())

            row_cells.extend([cell_value] * colspan)

        if any(cell.strip() for cell in row_cells):
            rows.append(row_cells)
    return rows


def decode_docx(raw_bytes: bytes) -> DecodedDocument:
    """解析 DOCX 容器中的标题、段落、合并单元格表格及内嵌媒体计数。"""
    with zipfile.ZipFile(io.BytesIO(raw_bytes)) as archive:
        names = archive.namelist()
        media_count = sum(1 for name in names if name.replace("\\", "/").lower().startswith("word/media/") and not name.endswith("/"))
        doc_entry = next((name for name in names if name.replace("\\", "/").lower() == "word/document.xml"), None)
        if doc_entry is None:
            return DecodedDocument(
                doc_format=DocumentFormat.DOCX,
                pages=[],
                full_text="",
                media_count=media_count,
                page_count=0,
            )
        root = _parse_xml_safe(archive.read(doc_entry))

    body = root.find(f"{{{_W_NS}}}body")
    if body is None:
        return DecodedDocument(
            doc_format=DocumentFormat.DOCX,
            pages=[],
            full_text="",
            media_count=media_count,
            page_count=0,
        )

    blocks: list[DecodedBlock] = []
    text_fragments: list[str] = []

    for child in body:
        tag = _local_tag(child.tag)
        if tag == "p":
            para_text = _extract_docx_paragraph_text(child)
            if not para_text:
                continue
            heading_level = _detect_docx_heading_level(child)
            if heading_level is not None:
                blocks.append(
                    DecodedBlock(
                        kind="heading",
                        title=para_text,
                        text=para_text,
                        level=heading_level,
                        layer=ContentLayer.BODY,
                    ),
                )
            else:
                blocks.append(
                    DecodedBlock(
                        kind="paragraph",
                        text=para_text,
                        layer=ContentLayer.BODY,
                    ),
                )
            text_fragments.append(para_text)
        elif tag == "tbl":
            table_rows = _parse_docx_table(child)
            if table_rows:
                table_text = "\n".join(" | ".join(row) for row in table_rows)
                blocks.append(
                    DecodedBlock(
                        kind="table",
                        text=table_text,
                        table_rows=table_rows,
                        layer=ContentLayer.BODY,
                    ),
                )
                text_fragments.append(table_text)

    full_text = "\n".join(text_fragments)
    visible_chars = _count_visible_chars(full_text)
    page = DecodedPage(
        page_no=1,
        blocks=blocks,
        raw_text=full_text,
        is_scan_page=visible_chars < 30 and media_count > 0,
        visible_char_count=visible_chars,
    )
    return DecodedDocument(
        doc_format=DocumentFormat.DOCX,
        pages=[page],
        full_text=full_text,
        media_count=media_count,
        page_count=1,
    )


# ---------------------------------------------------------------------------
# XLSX 解码器
# ---------------------------------------------------------------------------


def _col_letters_to_index(col_letters: str) -> int:
    """将 Excel 列字母（如 A、AA）转换为 0 基列索引。"""
    index = 0
    for ch in col_letters.upper():
        index = index * 26 + (ord(ch) - ord("A") + 1)
    return index - 1


def _parse_cell_ref(ref: str) -> tuple[int, int] | None:
    """将 Excel 单元格坐标（如 ``B3``）解析为 0 基 ``(row_idx, col_idx)``。"""
    match = _CELL_REF_PATTERN.match(ref.strip())
    if match is None:
        return None
    col_idx = _col_letters_to_index(match.group(1))
    row_idx = int(match.group(2)) - 1
    return row_idx, col_idx


def _parse_xlsx_shared_strings(archive: zipfile.ZipFile, lower_map: dict[str, str]) -> list[str]:
    """解析 ``xl/sharedStrings.xml`` 共享字符串表。"""
    entry = lower_map.get("xl/sharedstrings.xml")
    if entry is None:
        return []
    root = _parse_xml_safe(archive.read(entry))
    strings: list[str] = []
    for si in root:
        if _local_tag(si.tag) != "si":
            continue
        texts = [elem.text for elem in si.iter() if _local_tag(elem.tag) == "t" and elem.text]
        strings.append("".join(texts))
    return strings


def _resolve_xlsx_sheets(archive: zipfile.ZipFile, lower_map: dict[str, str]) -> list[tuple[str, str]]:
    """按 ``xl/workbook.xml`` 声明顺序解析工作表名称与对应 XML 路径。"""
    rel_targets: dict[str, str] = {}
    rels_entry = lower_map.get("xl/_rels/workbook.xml.rels")
    if rels_entry is not None:
        rels_root = _parse_xml_safe(archive.read(rels_entry))
        for rel in rels_root:
            if _local_tag(rel.tag) != "Relationship":
                continue
            rel_id = rel.attrib.get("Id", "")
            target = rel.attrib.get("Target", "").replace("\\", "/")
            if rel_id and target:
                normalized = target.lstrip("/")
                if not normalized.lower().startswith("xl/"):
                    normalized = f"xl/{normalized}"
                rel_targets[rel_id] = normalized

    sheets: list[tuple[str, str]] = []
    wb_entry = lower_map.get("xl/workbook.xml")
    if wb_entry is not None:
        wb_root = _parse_xml_safe(archive.read(wb_entry))
        for elem in wb_root.iter():
            if _local_tag(elem.tag) != "sheet":
                continue
            sheet_name = elem.attrib.get("name", "Sheet")
            rel_id = elem.attrib.get(f"{{{_R_NS}}}id", "")
            target_path = rel_targets.get(rel_id)
            if target_path and target_path.lower() in lower_map:
                sheets.append((sheet_name, lower_map[target_path.lower()]))

    if sheets:
        return sheets

    fallback_entries = sorted(
        (name for key, name in lower_map.items() if key.startswith("xl/worksheets/sheet") and key.endswith(".xml")),
        key=_natural_sort_key,
    )
    return [(f"Sheet{idx}", entry) for idx, entry in enumerate(fallback_entries, start=1)]


def _parse_xlsx_worksheet(xml_bytes: bytes, shared_strings: list[str]) -> list[list[str]]:
    """解析单个 XLSX 工作表并展开 ``<mergeCells>`` 合并区域。"""
    root = _parse_xml_safe(xml_bytes)
    grid: dict[tuple[int, int], str] = {}
    max_row = -1
    max_col = -1

    sheet_data = next((child for child in root if _local_tag(child.tag) == "sheetData"), None)
    if sheet_data is not None:
        seq_row = 0
        for row_elem in sheet_data:
            if _local_tag(row_elem.tag) != "row":
                continue
            row_attr = row_elem.attrib.get("r", "")
            current_row = int(row_attr) - 1 if row_attr.isdigit() else seq_row
            seq_row = current_row + 1
            seq_col = 0
            for cell_elem in row_elem:
                if _local_tag(cell_elem.tag) != "c":
                    continue
                ref = cell_elem.attrib.get("r", "")
                parsed_ref = _parse_cell_ref(ref) if ref else None
                if parsed_ref is not None:
                    r_idx, c_idx = parsed_ref
                else:
                    r_idx, c_idx = current_row, seq_col
                seq_col = c_idx + 1

                cell_type = cell_elem.attrib.get("t", "")
                value = ""
                if cell_type == "s":
                    v_elem = next((c for c in cell_elem if _local_tag(c.tag) == "v"), None)
                    if v_elem is not None and v_elem.text and v_elem.text.strip().isdigit():
                        str_idx = int(v_elem.text.strip())
                        if 0 <= str_idx < len(shared_strings):
                            value = shared_strings[str_idx]
                elif cell_type == "inlineStr":
                    texts = [el.text for el in cell_elem.iter() if _local_tag(el.tag) == "t" and el.text]
                    value = "".join(texts)
                elif cell_type == "b":
                    v_elem = next((c for c in cell_elem if _local_tag(c.tag) == "v"), None)
                    value = "TRUE" if (v_elem is not None and v_elem.text == "1") else "FALSE"
                else:
                    v_elem = next((c for c in cell_elem if _local_tag(c.tag) == "v"), None)
                    if v_elem is not None and v_elem.text is not None:
                        value = v_elem.text

                cleaned = " ".join(value.split())
                if cleaned:
                    grid[(r_idx, c_idx)] = cleaned
                    max_row = max(max_row, r_idx)
                    max_col = max(max_col, c_idx)

    # 展开 mergeCells 合并区域：横向复制表头值，纵向首列写入 ^ 供 safeCut 识别
    merge_cells = next((child for child in root if _local_tag(child.tag) == "mergeCells"), None)
    if merge_cells is not None:
        for mc in merge_cells:
            if _local_tag(mc.tag) != "mergeCell":
                continue
            ref = mc.attrib.get("ref", "")
            if ":" not in ref:
                continue
            start_str, end_str = ref.split(":", 1)
            start_pos = _parse_cell_ref(start_str)
            end_pos = _parse_cell_ref(end_str)
            if start_pos is None or end_pos is None:
                continue
            r1, c1 = start_pos
            r2, c2 = end_pos
            anchor_val = grid.get((r1, c1), "")
            max_row = max(max_row, r2)
            max_col = max(max_col, c2)
            for r in range(r1, r2 + 1):
                for c in range(c1, c2 + 1):
                    if r == r1 and c == c1:
                        continue
                    if r > r1:
                        grid[(r, c)] = "^"
                    else:
                        grid[(r, c)] = anchor_val

    if max_row < 0 or max_col < 0:
        return []

    rows: list[list[str]] = []
    for r in range(max_row + 1):
        row = [grid.get((r, c), "") for c in range(max_col + 1)]
        if any(cell.strip() for cell in row):
            rows.append(row)
    return rows


def decode_xlsx(raw_bytes: bytes) -> DecodedDocument:
    """解析 XLSX 工作簿，将每个工作表转换为独立页与结构化表格。"""
    with zipfile.ZipFile(io.BytesIO(raw_bytes)) as archive:
        lower_map = {name.replace("\\", "/").lstrip("/").lower(): name for name in archive.namelist()}
        shared_strings = _parse_xlsx_shared_strings(archive, lower_map)
        sheets = _resolve_xlsx_sheets(archive, lower_map)

        pages: list[DecodedPage] = []
        all_texts: list[str] = []

        for page_no, (sheet_name, entry_name) in enumerate(sheets, start=1):
            table_rows = _parse_xlsx_worksheet(archive.read(entry_name), shared_strings)
            blocks: list[DecodedBlock] = []
            page_text_parts: list[str] = []

            if sheet_name:
                blocks.append(
                    DecodedBlock(
                        kind="heading",
                        title=sheet_name,
                        text=sheet_name,
                        level=2,
                        layer=ContentLayer.BODY,
                    ),
                )
                page_text_parts.append(sheet_name)

            if table_rows:
                table_text = "\n".join(" | ".join(row) for row in table_rows)
                blocks.append(
                    DecodedBlock(
                        kind="table",
                        title=sheet_name,
                        text=table_text,
                        table_rows=table_rows,
                        layer=ContentLayer.BODY,
                    ),
                )
                page_text_parts.append(table_text)

            page_text = "\n".join(page_text_parts)
            all_texts.append(page_text)
            pages.append(
                DecodedPage(
                    page_no=page_no,
                    blocks=blocks,
                    raw_text=page_text,
                    is_scan_page=False,
                    visible_char_count=_count_visible_chars(page_text),
                ),
            )

    return DecodedDocument(
        doc_format=DocumentFormat.XLSX,
        pages=pages,
        full_text="\n".join(all_texts),
        page_count=len(pages),
    )


# ---------------------------------------------------------------------------
# PPTX 解码器
# ---------------------------------------------------------------------------


def _resolve_pptx_slides(archive: zipfile.ZipFile, lower_map: dict[str, str]) -> list[str]:
    """按 ``ppt/presentation.xml`` 幻灯片顺序解析 slide XML 路径列表。"""
    rel_targets: dict[str, str] = {}
    rels_entry = lower_map.get("ppt/_rels/presentation.xml.rels")
    if rels_entry is not None:
        rels_root = _parse_xml_safe(archive.read(rels_entry))
        for rel in rels_root:
            if _local_tag(rel.tag) != "Relationship":
                continue
            rel_id = rel.attrib.get("Id", "")
            target = rel.attrib.get("Target", "").replace("\\", "/").lstrip("/")
            if rel_id and target:
                if not target.lower().startswith("ppt/"):
                    target = f"ppt/{target}"
                rel_targets[rel_id] = target

    slides: list[str] = []
    pres_entry = lower_map.get("ppt/presentation.xml")
    if pres_entry is not None:
        pres_root = _parse_xml_safe(archive.read(pres_entry))
        for elem in pres_root.iter():
            if _local_tag(elem.tag) != "sldId":
                continue
            rel_id = elem.attrib.get(f"{{{_R_NS}}}id", "")
            slide_target = rel_targets.get(rel_id)
            if slide_target and slide_target.lower() in lower_map:
                slides.append(lower_map[slide_target.lower()])

    if slides:
        return slides

    return sorted(
        (name for key, name in lower_map.items() if key.startswith("ppt/slides/slide") and key.endswith(".xml")),
        key=_natural_sort_key,
    )


def _find_pptx_notes_entry(
    archive: zipfile.ZipFile,
    lower_map: dict[str, str],
    slide_entry: str,
) -> str | None:
    """查找与指定幻灯片关联的演讲者备注 XML 条目。"""
    slide_norm = slide_entry.replace("\\", "/").lstrip("/")
    slide_basename = slide_norm.rsplit("/", 1)[-1]
    rels_key = f"ppt/slides/_rels/{slide_basename}.rels".lower()
    if rels_key in lower_map:
        rels_root = _parse_xml_safe(archive.read(lower_map[rels_key]))
        for rel in rels_root:
            if _local_tag(rel.tag) != "Relationship":
                continue
            rel_type = rel.attrib.get("Type", "").lower()
            target = rel.attrib.get("Target", "").replace("\\", "/")
            if "notesslide" in rel_type or "notesslide" in target.lower():
                clean_target = target.lstrip("./")
                if clean_target.startswith("../"):
                    clean_target = clean_target[3:]
                if not clean_target.lower().startswith("ppt/"):
                    clean_target = f"ppt/{clean_target}"
                if clean_target.lower() in lower_map:
                    return lower_map[clean_target.lower()]

    num_match = re.search(r"slide(\d+)\.xml$", slide_basename, re.IGNORECASE)
    if num_match is not None:
        fallback_key = f"ppt/notesslides/notesslide{num_match.group(1)}.xml"
        return lower_map.get(fallback_key)

    return None


def _extract_drawingml_paragraphs(container: ET.Element, *, skip_slide_num: bool = False) -> list[str]:
    """提取 DrawingML 容器下的 ``a:p`` 段落文本列表。"""
    paragraphs: list[str] = []
    for p_elem in container.iter(f"{{{_A_NS}}}p"):
        runs: list[str] = []
        for child in p_elem:
            tag = _local_tag(child.tag)
            if skip_slide_num and tag == "fld" and child.attrib.get("type", "").lower() == "slidenum":
                continue
            if tag in ("r", "fld"):
                runs.extend(t.text for t in child.iter(f"{{{_A_NS}}}t") if t.text)
            elif tag == "br":
                runs.append("\n")
        merged = "".join(runs).strip()
        if merged:
            paragraphs.append(merged)
    return paragraphs


def _parse_pptx_table(tbl_elem: ET.Element) -> list[list[str]]:
    """解析 PPTX 中的 DrawingML 表格（支持 gridSpan 与 vMerge）。"""
    rows: list[list[str]] = []
    for tr in tbl_elem.findall(f"{{{_A_NS}}}tr"):
        row_cells: list[str] = []
        for tc in tr.findall(f"{{{_A_NS}}}tc"):
            if tc.attrib.get("hMerge") in ("1", "true"):
                continue
            grid_span_str = tc.attrib.get("gridSpan", "1")
            colspan = int(grid_span_str) if grid_span_str.isdigit() else 1
            colspan = max(colspan, 1)
            is_vmerge = tc.attrib.get("vMerge") in ("1", "true")
            if is_vmerge:
                cell_val = "^"
            else:
                paras = _extract_drawingml_paragraphs(tc)
                cell_val = " ".join(" ".join(paras).split())
            row_cells.extend([cell_val] * colspan)
        if any(cell.strip() for cell in row_cells):
            rows.append(row_cells)
    return rows


def decode_pptx(raw_bytes: bytes) -> DecodedDocument:
    """解析 PPTX 幻灯片正文、表格、``ContentLayer.NOTES`` 备注层及媒体计数。"""
    with zipfile.ZipFile(io.BytesIO(raw_bytes)) as archive:
        names = archive.namelist()
        lower_map = {name.replace("\\", "/").lstrip("/").lower(): name for name in names}
        media_count = sum(1 for name in names if name.replace("\\", "/").lower().startswith("ppt/media/") and not name.endswith("/"))
        slides = _resolve_pptx_slides(archive, lower_map)

        pages: list[DecodedPage] = []
        body_texts: list[str] = []

        for page_no, slide_entry in enumerate(slides, start=1):
            slide_root = _parse_xml_safe(archive.read(slide_entry))
            blocks: list[DecodedBlock] = []
            page_text_parts: list[str] = []

            for elem in slide_root.iter():
                tag = _local_tag(elem.tag)
                if tag == "sp":
                    ph = elem.find(f".//{{{_P_NS}}}ph")
                    ph_type = ph.attrib.get("type", "").lower() if ph is not None else ""
                    paras = _extract_drawingml_paragraphs(elem)
                    for idx, para in enumerate(paras):
                        if ph_type in ("title", "ctrtitle") and idx == 0:
                            blocks.append(
                                DecodedBlock(
                                    kind="heading",
                                    title=para,
                                    text=para,
                                    level=2,
                                    layer=ContentLayer.BODY,
                                ),
                            )
                        else:
                            blocks.append(
                                DecodedBlock(
                                    kind="paragraph",
                                    text=para,
                                    layer=ContentLayer.BODY,
                                ),
                            )
                        page_text_parts.append(para)
                elif tag == "tbl" and elem.tag == f"{{{_A_NS}}}tbl":
                    table_rows = _parse_pptx_table(elem)
                    if table_rows:
                        table_text = "\n".join(" | ".join(row) for row in table_rows)
                        blocks.append(
                            DecodedBlock(
                                kind="table",
                                text=table_text,
                                table_rows=table_rows,
                                layer=ContentLayer.BODY,
                            ),
                        )
                        page_text_parts.append(table_text)

            notes_blocks: list[DecodedBlock] = []
            notes_entry = _find_pptx_notes_entry(archive, lower_map, slide_entry)
            if notes_entry is not None:
                notes_root = _parse_xml_safe(archive.read(notes_entry))
                notes_paras = _extract_drawingml_paragraphs(notes_root, skip_slide_num=True)
                notes_blocks.extend(
                    DecodedBlock(
                        kind="notes",
                        title=f"第{page_no}页备注",
                        text=note_text,
                        layer=ContentLayer.NOTES,
                    )
                    for note_text in notes_paras
                )

            page_body = "\n".join(page_text_parts)
            body_texts.append(page_body)
            visible_chars = _count_visible_chars(page_body)
            pages.append(
                DecodedPage(
                    page_no=page_no,
                    blocks=blocks,
                    notes_blocks=notes_blocks,
                    raw_text=page_body,
                    is_scan_page=visible_chars == 0 and media_count > 0,
                    visible_char_count=visible_chars,
                ),
            )

    full_text = "\n".join(text for text in body_texts if text)
    return DecodedDocument(
        doc_format=DocumentFormat.PPTX,
        pages=pages,
        full_text=full_text,
        media_count=media_count,
        page_count=len(pages),
    )


# ---------------------------------------------------------------------------
# OFD 解码器
# ---------------------------------------------------------------------------


def _resolve_ofd_page_entries(archive: zipfile.ZipFile, lower_map: dict[str, str]) -> tuple[list[str], bool]:
    """解析 ``OFD.xml`` 获取有序页面 ``Content.xml`` 路径列表及电子签章存在标记。"""
    has_signatures = any(key.endswith(("signatures.xml", ".esl")) for key in lower_map)
    page_entries: list[str] = []

    ofd_entry = lower_map.get("ofd.xml")
    if ofd_entry is not None:
        ofd_root = _parse_xml_safe(archive.read(ofd_entry))
        doc_roots: list[str] = []
        for elem in ofd_root.iter():
            tag = _local_tag(elem.tag)
            if tag == "DocRoot" and elem.text:
                doc_roots.append(elem.text.strip().replace("\\", "/").lstrip("/"))
            elif tag == "Signatures" and elem.text:
                has_signatures = True

        for doc_root_path in doc_roots:
            doc_xml_entry = lower_map.get(doc_root_path.lower())
            if doc_xml_entry is None:
                continue
            doc_base = doc_root_path.rsplit("/", 1)[0] if "/" in doc_root_path else ""
            doc_root_el = _parse_xml_safe(archive.read(doc_xml_entry))
            for elem in doc_root_el.iter():
                if _local_tag(elem.tag) != "Page":
                    continue
                base_loc = elem.attrib.get("BaseLoc", "").strip().replace("\\", "/").lstrip("/")
                if not base_loc:
                    continue
                candidate = f"{doc_base}/{base_loc}" if doc_base and not base_loc.lower().startswith(f"{doc_base.lower()}/") else base_loc
                if candidate.lower() in lower_map:
                    page_entries.append(lower_map[candidate.lower()])

    if not page_entries:
        page_entries = sorted(
            (name for key, name in lower_map.items() if "/pages/" in key and key.endswith("content.xml")),
            key=_natural_sort_key,
        )

    return page_entries, has_signatures


def decode_ofd(raw_bytes: bytes) -> DecodedDocument:
    """解析 OFD 国家标准版式文档，提取 ``TextCode`` 文本、签章标记与图像资源计数。"""
    with zipfile.ZipFile(io.BytesIO(raw_bytes)) as archive:
        names = archive.namelist()
        lower_map = {name.replace("\\", "/").lstrip("/").lower(): name for name in names}
        media_count = sum(1 for name in names if not name.endswith("/") and any(name.lower().endswith(ext) for ext in _IMAGE_EXTENSIONS))
        page_entries, has_signatures = _resolve_ofd_page_entries(archive, lower_map)

        pages: list[DecodedPage] = []
        body_texts: list[str] = []

        for page_no, page_entry in enumerate(page_entries, start=1):
            page_root = _parse_xml_safe(archive.read(page_entry))
            text_lines: list[str] = []
            for elem in page_root.iter():
                if _local_tag(elem.tag) == "TextCode" and elem.text:
                    cleaned = elem.text.strip()
                    if cleaned:
                        text_lines.append(cleaned)

            blocks = [
                DecodedBlock(
                    kind="paragraph",
                    text=line,
                    layer=ContentLayer.BODY,
                )
                for line in text_lines
            ]
            page_text = "\n".join(text_lines)
            body_texts.append(page_text)
            visible_chars = _count_visible_chars(page_text)
            pages.append(
                DecodedPage(
                    page_no=page_no,
                    blocks=blocks,
                    raw_text=page_text,
                    is_scan_page=visible_chars == 0 and media_count > 0,
                    has_red_seal=has_signatures,
                    visible_char_count=visible_chars,
                ),
            )

    full_text = "\n".join(text for text in body_texts if text)
    return DecodedDocument(
        doc_format=DocumentFormat.OFD,
        pages=pages,
        full_text=full_text,
        media_count=media_count,
        has_signatures=has_signatures,
        page_count=len(pages),
    )


# ---------------------------------------------------------------------------
# HTML / CSV / Markdown / Text 解码器
# ---------------------------------------------------------------------------


def _safe_span_int(raw_val: str | None) -> int:
    """安全解析 HTML 单元格的 ``rowspan`` / ``colspan`` 属性。"""
    if not raw_val:
        return 1
    try:
        parsed = int(raw_val.strip())
    except ValueError:
        return 1
    return max(parsed, 1)


class _StructuredHTMLParser(HTMLParser):
    """基于标准库 ``HTMLParser`` 的结构化块提取器（支持标题、段落与 rowspan/colspan 表格展开）。"""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.blocks: list[DecodedBlock] = []
        self._skip_depth = 0
        self._heading_level: int | None = None
        self._heading_buf: list[str] = []
        self._para_buf: list[str] = []

        self._table_depth = 0
        self._current_table_rows: list[list[str]] = []
        self._pending_spans: dict[tuple[int, int], str] = {}
        self._row_idx = 0
        self._current_row: list[str] = []
        self._col_idx = 0
        self._in_row = False
        self._in_cell = False
        self._cell_buf: list[str] = []
        self._cell_colspan = 1
        self._cell_rowspan = 1

    def _flush_paragraph(self) -> None:
        text = " ".join("".join(self._para_buf).split())
        self._para_buf.clear()
        if text:
            self.blocks.append(
                DecodedBlock(
                    kind="paragraph",
                    text=text,
                    layer=ContentLayer.BODY,
                ),
            )

    def _flush_pending_spans(self) -> None:
        while (self._row_idx, self._col_idx) in self._pending_spans:
            self._current_row.append(self._pending_spans.pop((self._row_idx, self._col_idx)))
            self._col_idx += 1

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        """处理 HTML 开始标签，维护标题、段落与表格合并单元格状态。"""
        lower_tag = tag.lower()
        if lower_tag in ("script", "style", "noscript", "template"):
            self._skip_depth += 1
            return
        if self._skip_depth > 0:
            return

        attr_map = {k.lower(): v for k, v in attrs}

        if lower_tag == "table":
            self._flush_paragraph()
            if self._table_depth == 0:
                self._current_table_rows = []
                self._pending_spans = {}
                self._row_idx = 0
            self._table_depth += 1
            return

        if self._table_depth == 1:
            if lower_tag == "tr":
                self._in_row = True
                self._current_row = []
                self._col_idx = 0
                return
            if lower_tag in ("td", "th") and self._in_row:
                self._in_cell = True
                self._cell_buf = []
                self._cell_colspan = _safe_span_int(attr_map.get("colspan"))
                self._cell_rowspan = _safe_span_int(attr_map.get("rowspan"))
                return
            if lower_tag == "br" and self._in_cell:
                self._cell_buf.append(" ")
                return

        if self._table_depth > 0:
            return

        if lower_tag in ("h1", "h2", "h3", "h4", "h5", "h6"):
            self._flush_paragraph()
            self._heading_level = int(lower_tag[1])
            self._heading_buf = []
        elif lower_tag in ("p", "div", "section", "article", "li", "blockquote", "pre", "hr", "br"):
            self._flush_paragraph()

    def handle_endtag(self, tag: str) -> None:
        """处理 HTML 结束标签并提交已闭合的结构块。"""
        lower_tag = tag.lower()
        if lower_tag in ("script", "style", "noscript", "template"):
            self._skip_depth = max(self._skip_depth - 1, 0)
            return
        if self._skip_depth > 0:
            return

        if lower_tag == "table" and self._table_depth > 0:
            self._table_depth -= 1
            if self._table_depth == 0 and self._current_table_rows:
                table_text = "\n".join(" | ".join(row) for row in self._current_table_rows)
                self.blocks.append(
                    DecodedBlock(
                        kind="table",
                        text=table_text,
                        table_rows=self._current_table_rows,
                        layer=ContentLayer.BODY,
                    ),
                )
                self._current_table_rows = []
                self._pending_spans = {}
            return

        if self._table_depth == 1:
            if lower_tag in ("td", "th") and self._in_cell:
                self._flush_pending_spans()
                cell_text = " ".join("".join(self._cell_buf).split())
                for dc in range(self._cell_colspan):
                    self._current_row.append(cell_text)
                    for dr in range(1, self._cell_rowspan):
                        self._pending_spans[(self._row_idx + dr, self._col_idx + dc)] = "^"
                self._col_idx += self._cell_colspan
                self._in_cell = False
                self._cell_buf = []
                return
            if lower_tag == "tr" and self._in_row:
                self._flush_pending_spans()
                if any(cell.strip() for cell in self._current_row):
                    self._current_table_rows.append(self._current_row)
                    self._row_idx += 1
                self._current_row = []
                self._in_row = False
                return

        if self._table_depth > 0:
            return

        if lower_tag in ("h1", "h2", "h3", "h4", "h5", "h6") and self._heading_level is not None:
            heading_text = " ".join("".join(self._heading_buf).split())
            if heading_text:
                self.blocks.append(
                    DecodedBlock(
                        kind="heading",
                        title=heading_text,
                        text=heading_text,
                        level=self._heading_level,
                        layer=ContentLayer.BODY,
                    ),
                )
            self._heading_level = None
            self._heading_buf = []
        elif lower_tag in ("p", "div", "section", "article", "li", "blockquote", "pre"):
            self._flush_paragraph()

    def handle_data(self, data: str) -> None:
        """收集 HTML 文本节点内容。"""
        if self._skip_depth > 0 or not data:
            return
        if self._table_depth > 0:
            if self._in_cell:
                self._cell_buf.append(data)
            return
        if self._heading_level is not None:
            self._heading_buf.append(data)
            return
        self._para_buf.append(data)

    def finish(self) -> list[DecodedBlock]:
        """结束解析并冲刷残留段落缓冲。"""
        self._flush_paragraph()
        return self.blocks


def parse_html_table_to_rows(table_html: str) -> list[list[str]]:
    """将单个 HTML ``<table>`` 片段解析为展开 ``rowspan`` / ``colspan`` 后的二维行列表。"""
    parser = _StructuredHTMLParser()
    parser.feed(table_html)
    parser.close()
    for block in parser.finish():
        if block.kind == "table" and block.table_rows:
            return block.table_rows
    return []


def convert_embedded_html_tables(text: str) -> str:
    """将 Markdown/纯文本中内嵌的 HTML 表格展开合并单元格并转为管道表格行。"""
    if "<table" not in text.lower():
        return text

    def _replace_table(match: re.Match[str]) -> str:
        rows = parse_html_table_to_rows(match.group(0))
        if not rows:
            return ""
        md_lines = ["| " + " | ".join(row) + " |" for row in rows]
        return "\n" + "\n".join(md_lines) + "\n"

    return _HTML_TABLE_PATTERN.sub(_replace_table, text)


def decode_html(raw_bytes: bytes) -> DecodedDocument:
    """使用 ``HTMLParser`` 解析 HTML 文档中的标题、段落与合并单元格表格。"""
    html_text = decode_text_bytes(raw_bytes)
    parser = _StructuredHTMLParser()
    parser.feed(html_text)
    parser.close()
    blocks = parser.finish()
    full_text = "\n".join(block.text for block in blocks if block.text.strip())
    page = DecodedPage(
        page_no=1,
        blocks=blocks,
        raw_text=full_text,
        is_scan_page=False,
        visible_char_count=_count_visible_chars(full_text),
    )
    return DecodedDocument(
        doc_format=DocumentFormat.HTML,
        pages=[page],
        full_text=full_text,
        page_count=1,
    )


def decode_csv(raw_bytes: bytes) -> DecodedDocument:
    """按 UTF-8 / GB18030 解码 CSV 为结构化表格块。"""
    text = decode_text_bytes(raw_bytes)
    reader = csv.reader(io.StringIO(text))
    rows: list[list[str]] = []
    for raw_row in reader:
        cleaned = [" ".join(cell.split()) for cell in raw_row]
        if any(cell for cell in cleaned):
            rows.append(cleaned)

    blocks: list[DecodedBlock] = []
    full_text = ""
    if rows:
        full_text = "\n".join(" | ".join(row) for row in rows)
        blocks.append(
            DecodedBlock(
                kind="table",
                text=full_text,
                table_rows=rows,
                layer=ContentLayer.BODY,
            ),
        )

    page = DecodedPage(
        page_no=1,
        blocks=blocks,
        raw_text=full_text,
        is_scan_page=False,
        visible_char_count=_count_visible_chars(full_text),
    )
    return DecodedDocument(
        doc_format=DocumentFormat.CSV,
        pages=[page],
        full_text=full_text,
        page_count=1,
    )


def decode_text_or_markdown(raw_bytes: bytes, doc_format: DocumentFormat) -> DecodedDocument:
    """按 UTF-8 / GB18030 解码 Markdown 或纯文本，保留分页与扫描页标记。"""
    decoded = convert_embedded_html_tables(decode_text_bytes(raw_bytes))
    raw_pages = decoded.split("---PAGE---")
    pages: list[DecodedPage] = []
    body_texts: list[str] = []

    for page_no, raw_page in enumerate(raw_pages, start=1):
        stripped = raw_page.strip()
        is_scan = any(marker.decode("ascii") in stripped for marker in _SCAN_PAGE_MARKERS)
        if is_scan:
            pages.append(
                DecodedPage(
                    page_no=page_no,
                    blocks=[],
                    raw_text="",
                    is_scan_page=True,
                    visible_char_count=0,
                ),
            )
            continue

        body_texts.append(stripped)
        pages.append(
            DecodedPage(
                page_no=page_no,
                blocks=[],
                raw_text=stripped,
                is_scan_page=False,
                visible_char_count=_count_visible_chars(stripped),
            ),
        )

    return DecodedDocument(
        doc_format=doc_format,
        pages=pages,
        full_text="\n".join(body_texts),
        page_count=len(pages),
    )


def decode_document(
    filename: str,
    raw_bytes: bytes,
    mime_type: str = "",
) -> DecodedDocument:
    """按魔数与容器结构自动分发并解码多格式文档。

    Args:
        filename: 源文件名。
        raw_bytes: 文档原始字节流。
        mime_type: 可选 MIME 类型。

    Returns:
        结构化的 ``DecodedDocument`` 结果。
    """
    doc_format = detect_document_format(filename, raw_bytes, mime_type=mime_type)

    if doc_format == DocumentFormat.PDF:
        return decode_pdf(raw_bytes)
    if doc_format == DocumentFormat.DOCX:
        return decode_docx(raw_bytes)
    if doc_format == DocumentFormat.XLSX:
        return decode_xlsx(raw_bytes)
    if doc_format == DocumentFormat.PPTX:
        return decode_pptx(raw_bytes)
    if doc_format == DocumentFormat.OFD:
        return decode_ofd(raw_bytes)
    if doc_format == DocumentFormat.HTML:
        return decode_html(raw_bytes)
    if doc_format == DocumentFormat.CSV:
        return decode_csv(raw_bytes)
    if doc_format in (DocumentFormat.PNG, DocumentFormat.JPEG, DocumentFormat.TIFF, DocumentFormat.GIF):
        page_count = count_tiff_pages(raw_bytes) if doc_format == DocumentFormat.TIFF else 1
        pages = [
            DecodedPage(
                page_no=idx,
                blocks=[],
                raw_text="",
                is_scan_page=True,
                visible_char_count=0,
            )
            for idx in range(1, page_count + 1)
        ]
        return DecodedDocument(
            doc_format=doc_format,
            pages=pages,
            full_text="",
            media_count=page_count,
            page_count=page_count,
        )

    return decode_text_or_markdown(raw_bytes, doc_format)


__all__ = [
    "DecodedBlock",
    "DecodedDocument",
    "DecodedPage",
    "DocumentFormat",
    "PDFPageSample",
    "PDFSampleResult",
    "convert_embedded_html_tables",
    "count_tiff_pages",
    "decode_csv",
    "decode_document",
    "decode_docx",
    "decode_html",
    "decode_ofd",
    "decode_pdf",
    "decode_pptx",
    "decode_text_bytes",
    "decode_text_or_markdown",
    "decode_xlsx",
    "detect_document_format",
    "parse_html_table_to_rows",
    "sample_pdf_pages",
]
