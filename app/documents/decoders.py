# -*- coding: utf-8 -*-
# @Time    : 2026-12-28 17:00:00
# @Author  : yangyuexiong
# @File    : decoders.py
"""PR16 原生解析栈：office-oxide / python-calamine / pdfplumber+pypdfium2 / 轻量标准格式解析，统一输出 2D DOMNode 原始 IR。"""

from __future__ import annotations

import base64
import binascii
import contextlib
import csv
import hashlib
import importlib.metadata
import io
import re
import struct
import zipfile
import zlib
from collections.abc import Sequence
from dataclasses import dataclass
from enum import StrEnum
from types import TracebackType
from typing import Any, Literal, cast

import office_oxide
import pdfplumber
import pikepdf
import pypdfium2
from bs4 import BeautifulSoup, Tag
from loguru import logger
from lxml import etree as lxml_etree
from markdown_it import MarkdownIt
from PIL import Image, ImageChops, ImageSequence
from python_calamine import CalamineWorkbook, SheetVisibleEnum

from app.core.custom_exception import CustomException
from app.core.enums import BBoxPrecision, ContentLayer
from app.documents.ooxml_enrich import extract_ooxml_chart_items, extract_ooxml_omath_items
from app.documents.pdf_layout import (
    extract_pdf_page_embedded_images,
    extract_pdf_three_line_tables,
    extract_pdfium_char_style_buckets,
    order_pdf_entries_xycut,
    resolve_line_font_style,
)
from app.pipelines.contracts import DocumentPage, DOMNode, MediaAsset, SourceRef, UnifiedDOM
from app.utils.html_table import TableCellSpec, TableGrid, parse_bs4_table_to_grid

DEFAULT_MAX_IMAGE_PIXELS = 64_000_000
Image.MAX_IMAGE_PIXELS = DEFAULT_MAX_IMAGE_PIXELS
PDF_VECTOR_PATH_OOM_THRESHOLD = 50_000
SKEW_ANGLE_THRESHOLD_DEGREES = 0.8
_PDF_VECTOR_PATH_OPS: frozenset[str] = frozenset(
    {"m", "l", "c", "v", "y", "re", "S", "s", "f", "F", "f*", "B", "B*", "b", "b*"},
)
_PDF_LINE_OR_RECT_OPS: frozenset[str] = frozenset(
    {"m", "l", "re", "S", "s", "f", "F", "f*", "B", "B*", "b", "b*"},
)
_SKEW_INK_LUT: tuple[int, ...] = tuple(255 if p < 200 else 0 for p in range(256))
_MD_PARSER = MarkdownIt("commonmark").enable("table")

_PNG_SIGNATURE = b"\x89PNG\r\n\x1a\n"
_JPEG_SIGNATURE = b"\xff\xd8\xff"
_TIFF_LE_SIGNATURE = b"II*\x00"
_TIFF_BE_SIGNATURE = b"MM\x00*"
_BIGTIFF_LE_SIGNATURE = b"II+\x00"
_BIGTIFF_BE_SIGNATURE = b"MM\x00+"
_GIF_SIGNATURES: tuple[bytes, ...] = (b"GIF87a", b"GIF89a")
_ZIP_SIGNATURES: tuple[bytes, ...] = (b"PK\x03\x04", b"PK\x05\x06", b"PK\x07\x08")
_OLE2_SIGNATURE = b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1"
_ENC_INFO_UTF16LE = "EncryptionInfo".encode("utf-16-le")
_ENC_PKG_UTF16LE = "EncryptedPackage".encode("utf-16-le")
_WMF_PLACEABLE_MAGIC = b"\xd7\xcd\xc6\x9a"
_WMF_STD_HEADERS: tuple[bytes, ...] = (b"\x01\x00\x09\x00", b"\x02\x00\x09\x00")
_SVG_SNIFF_PATTERN = re.compile(rb"^\s*(?:<\?xml[^>]*>\s*)?<svg\b", re.IGNORECASE)
_EMF_MAGIC = b" EMF"

DEFAULT_MAX_ZIP_UNCOMPRESSED_BYTES = 50 * 1024 * 1024
DEFAULT_MAX_ZIP_COMPRESSION_RATIO = 100.0
DEFAULT_MAX_ZIP_ENTRIES = 2000
_ZIP_READ_CHUNK_SIZE = 65536

_IMAGE_MIME_BY_EXT: dict[str, str] = {
    ".png": "image/png",
    ".jpg": "image/jpeg",
    ".jpeg": "image/jpeg",
    ".gif": "image/gif",
    ".tif": "image/tiff",
    ".tiff": "image/tiff",
    ".webp": "image/webp",
    ".bmp": "image/bmp",
    ".wmf": "image/x-wmf",
    ".emf": "image/x-emf",
    ".svg": "image/svg+xml",
}
_EXT_BY_IMAGE_MIME: dict[str, str] = {
    "image/png": "png",
    "image/jpeg": "jpg",
    "image/gif": "gif",
    "image/tiff": "tiff",
    "image/webp": "webp",
    "image/bmp": "bmp",
    "image/x-wmf": "wmf",
    "image/x-emf": "emf",
    "image/svg+xml": "svg",
}
_SCAN_PAGE_MARKERS: tuple[bytes, ...] = (
    b"---SCAN_PAGE---",
    b"<!--SCAN_PAGE-->",
    b"[SCAN_PAGE]",
)
_IMAGE_EXTENSIONS: frozenset[str] = frozenset(
    {".png", ".jpg", ".jpeg", ".gif", ".bmp", ".tif", ".tiff", ".webp", ".emf", ".wmf", ".jb2", ".jp2"},
)
_XML_UNSAFE_DECL_PATTERN = re.compile(rb"<!(?:DOCTYPE|ENTITY)\b", re.IGNORECASE)
_NATURAL_NUM_PATTERN = re.compile(r"(\d+)")
_HTML_SNIFF_PATTERN = re.compile(r"^\s*(?:<!doctype\s+html|<html\b|<head\b|<body\b)", re.IGNORECASE)
_HTML_TABLE_PATTERN = re.compile(r"<table\b[^>]*>.*?</table>", re.IGNORECASE | re.DOTALL)
_CELL_RANGE_PATTERN = re.compile(r"^(?:[^!]+!)?\$?([A-Za-z]+)\$?(\d+)(?::\$?([A-Za-z]+)\$?(\d+))?$")
_WHITESPACE_PATTERN = re.compile(r"\s+")
_OFFICE_RASTER_FORMAT_MIME: dict[str, str] = {
    "png": "image/png",
    "jpeg": "image/jpeg",
    "jpg": "image/jpeg",
    "gif": "image/gif",
    "bmp": "image/bmp",
    "tiff": "image/tiff",
    "tif": "image/tiff",
    "webp": "image/webp",
    "wmf": "image/x-wmf",
    "emf": "image/x-emf",
    "svg": "image/svg+xml",
}
_MAX_TIFF_IFD_PAGES = 10_000
_MIN_PDF_IMAGE_PAGE_CHARS = 10


class DocumentFormat(StrEnum):
    """支持的多模态文档格式枚举。"""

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
    ODS = "ods"
    DOCX = "docx"
    XLSX = "xlsx"
    PPTX = "pptx"
    OFD = "ofd"
    ZIP = "zip"
    HTML = "html"
    CSV = "csv"
    MARKDOWN = "markdown"
    TEXT = "text"


_OFFICE_OXIDE_FORMATS: frozenset[DocumentFormat] = frozenset(
    {DocumentFormat.DOC, DocumentFormat.DOCX, DocumentFormat.XLS, DocumentFormat.XLSX, DocumentFormat.PPT, DocumentFormat.PPTX},
)
_CALAMINE_FORMATS: frozenset[DocumentFormat] = frozenset({DocumentFormat.XLSB, DocumentFormat.ODS})
_IMAGE_FORMATS: frozenset[DocumentFormat] = frozenset(
    {DocumentFormat.PNG, DocumentFormat.JPEG, DocumentFormat.TIFF, DocumentFormat.GIF, DocumentFormat.WEBP},
)


@dataclass(frozen=True)
class PDFPageSample:
    """PDF 单页采样分析结果。"""

    page_no: int
    visible_chars: int
    invisible_chars: int
    has_image_op: bool
    is_scan_page: bool
    vector_path_count: int = 0
    vector_oom_guard_triggered: bool = False


@dataclass(frozen=True)
class PDFSampleResult:
    """PDF 分层采样预检聚合结果。"""

    total_pages: int
    sampled_pages: list[PDFPageSample]
    digital_pages: int
    scan_pages: int
    is_encrypted: bool


def _local_tag(tag: Any) -> str:
    """剥离 XML 命名空间前缀，返回本地标签名。"""
    if not isinstance(tag, str):
        return ""
    if "}" in tag:
        return tag.rsplit("}", 1)[1]
    return tag


def _natural_sort_key(text: str) -> list[int | str]:
    """生成用于文件名自然排序的键（如 slide2 排在 slide10 之前）。"""
    parts = _NATURAL_NUM_PATTERN.split(text)
    return [int(part) if part.isdigit() else part.lower() for part in parts]


def _parse_xml_safe(xml_bytes: bytes) -> Any:
    """使用 XXE 安全配置 ``lxml.etree.XMLParser`` 解析 XML 字节流，阻断实体展开与外网访问。"""
    if _XML_UNSAFE_DECL_PATTERN.search(xml_bytes):
        raise ValueError("XML 包含禁止的 DOCTYPE 或 ENTITY 声明")
    parser = lxml_etree.XMLParser(resolve_entities=False, no_network=True, huge_tree=False)
    try:
        return lxml_etree.fromstring(xml_bytes, parser=parser)
    except lxml_etree.XMLSyntaxError as exc:
        raise ValueError(f"XML 解析失败: {exc}") from exc


def decode_text_bytes(raw_bytes: bytes) -> str:
    """按 UTF-8（去 BOM）优先、GB18030 兜底解码文本字节流。"""
    try:
        return raw_bytes.decode("utf-8-sig")
    except UnicodeDecodeError:
        return raw_bytes.decode("gb18030", errors="replace")


def _count_visible_chars(text: str) -> int:
    """统计去除空白后的可见字符数量。"""
    return len(_WHITESPACE_PATTERN.sub("", text))


def _blank_flattened_text(text: str) -> str:
    """折叠换行与连续空白，供表格单元格/HTML 文本清洗。"""
    return " ".join(str(text).split())


def _open_pillow_image_bounded(image_bytes: bytes, *, max_pixels: int = DEFAULT_MAX_IMAGE_PIXELS) -> Image.Image:
    """使用 Pillow 受限像素上限打开图像字节流，拦截像素解压炸弹（413/41302）。"""
    prev_limit = Image.MAX_IMAGE_PIXELS
    Image.MAX_IMAGE_PIXELS = max_pixels
    try:
        img = Image.open(io.BytesIO(image_bytes))
        width, height = img.size
        if width * height > max_pixels:
            img.close()
            raise CustomException(
                status_code=413,
                detail=f"ERR_DOC_TOO_LARGE: 图像像素数 {width * height} 超出上限 {max_pixels}",
                custom_code=41302,
            )
        return img
    except Image.DecompressionBombError as exc:
        raise CustomException(
            status_code=413,
            detail=f"ERR_DOC_TOO_LARGE: 检测到图像解压炸弹（超过 {max_pixels} 像素上限）",
            custom_code=41302,
        ) from exc
    finally:
        Image.MAX_IMAGE_PIXELS = prev_limit


def probe_image_red_seal(image_bytes: bytes) -> tuple[bool, float]:
    """执行 L2 探针：缩略图 HSV + RGB 双空间红章像素检测，返回 ``(has_red_seal, red_pixel_ratio)``。"""
    if not image_bytes:
        return False, 0.0
    try:
        with _open_pillow_image_bounded(image_bytes) as img:
            thumb = img.convert("RGB")
    except CustomException:
        raise
    except Exception:  # noqa: BLE001
        return False, 0.0

    thumb.thumbnail((600, 600), Image.Resampling.BILINEAR)
    r_ch, g_ch, b_ch = thumb.split()
    h_ch, s_ch, v_ch = thumb.convert("HSV").split()

    max_gb = ImageChops.lighter(g_ch, b_ch)
    mask_rgb = ImageChops.subtract(r_ch, max_gb).point(lambda p: 255 if p >= 45 else 0)
    mask_h = h_ch.point(lambda p: 255 if ((p * 180) // 256 <= 12 or (p * 180) // 256 >= 166) else 0)
    mask_s = s_ch.point(lambda p: 255 if p >= 55 else 0)
    mask_v = v_ch.point(lambda p: 255 if p >= 50 else 0)
    dual_mask = ImageChops.darker(ImageChops.darker(mask_rgb, mask_h), ImageChops.darker(mask_s, mask_v))

    red_pixels = int(dual_mask.histogram()[255])
    total_pixels = max(1, thumb.width * thumb.height)
    red_ratio = round(red_pixels / total_pixels, 6)
    return bool(red_pixels >= 30 and red_ratio >= 0.0005), red_ratio


def probe_image_skew_angle(image_bytes: bytes, *, angle_threshold: float = SKEW_ANGLE_THRESHOLD_DEGREES) -> tuple[float, bool]:
    """执行 L2 探针：水平投影方差歪斜角检测（粗 3° + 细搜，``|θ| >= 0.8°``）。"""
    if not image_bytes:
        return 0.0, False
    try:
        with _open_pillow_image_bounded(image_bytes) as img:
            with contextlib.suppress(Exception):
                img.draft("L", (400, 400))
            gray = img.convert("L")
    except CustomException:
        raise
    except Exception:  # noqa: BLE001
        return 0.0, False

    gray.thumbnail((400, 400), Image.Resampling.BILINEAR)
    ink = gray.point(_SKEW_INK_LUT)
    total_pixels = max(1, ink.width * ink.height)
    ink_pixels = int(ink.histogram()[255])
    if ink_pixels < 50 or ink_pixels > int(total_pixels * 0.9):
        return 0.0, False

    var_cache: dict[float, float] = {}

    def _projection_variance(angle: float) -> float:
        cached = var_cache.get(angle)
        if cached is not None:
            return cached
        rotated = ink.rotate(angle, resample=Image.Resampling.BILINEAR, fillcolor=0)
        row_means = rotated.resize((1, rotated.height), resample=Image.Resampling.BOX).tobytes()
        n = len(row_means)
        if n == 0:
            var_cache[angle] = 0.0
            return 0.0
        mean_val = sum(row_means) / n
        variance = sum((val - mean_val) ** 2 for val in row_means) / n
        var_cache[angle] = variance
        return variance

    coarse_best = max(range(-15, 16, 3), key=lambda deg: _projection_variance(float(deg)))
    mid_candidates = list(range(max(-15, coarse_best - 2), min(15, coarse_best + 2) + 1))
    mid_best = max(mid_candidates, key=lambda deg: _projection_variance(float(deg)))
    fine_candidates = [round(mid_best + step * 0.2, 2) for step in range(-4, 5)]
    best_correction = max(fine_candidates, key=_projection_variance)

    var_zero = _projection_variance(0.0)
    var_best = _projection_variance(best_correction)
    estimated = round(-best_correction, 2)
    if abs(estimated) < 1e-6:
        estimated = 0.0
    needs_deskew = abs(estimated) >= angle_threshold and var_best > var_zero * 1.03
    return estimated, needs_deskew


def count_tiff_pages(raw_bytes: bytes) -> int:
    """优先通过 Pillow，回退至 TIFF/BigTIFF IFD 链表统计多页图像页数。"""
    if len(raw_bytes) < 8:
        return 1
    try:
        with _open_pillow_image_bounded(raw_bytes) as img:
            frames = int(getattr(img, "n_frames", 1) or 1)
            return max(frames, 1)
    except CustomException:
        raise
    except Exception as exc:  # noqa: BLE001
        logger.debug("Pillow TIFF 页数统计回退至 IFD 扫描: {}", exc)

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


def _detect_vector_metafile_mime(data: bytes) -> str:
    """识别 WMF/EMF/SVG 矢量图元字节流并返回 MIME；非矢量返回空串。"""
    if not data:
        return ""
    if data.startswith(_WMF_PLACEABLE_MAGIC) or data.startswith(_WMF_STD_HEADERS):
        return "image/x-wmf"
    if len(data) >= 44 and data[:4] == b"\x01\x00\x00\x00" and data[40:44] == _EMF_MAGIC:
        return "image/x-emf"
    if _SVG_SNIFF_PATTERN.match(data[:512]):
        return "image/svg+xml"
    return ""


def _guess_image_mime(name: str = "", data: bytes | None = None) -> str:
    """结合魔数与扩展名推断图像 MIME 类型。"""
    if data:
        vector_mime = _detect_vector_metafile_mime(data)
        if vector_mime:
            return vector_mime
        if data.startswith(_PNG_SIGNATURE):
            return "image/png"
        if data.startswith(_JPEG_SIGNATURE):
            return "image/jpeg"
        if data.startswith(_GIF_SIGNATURES):
            return "image/gif"
        if data.startswith((_TIFF_LE_SIGNATURE, _TIFF_BE_SIGNATURE, _BIGTIFF_LE_SIGNATURE, _BIGTIFF_BE_SIGNATURE)):
            return "image/tiff"
        if len(data) >= 12 and data[:4] == b"RIFF" and data[8:12] == b"WEBP":
            return "image/webp"
        if data.startswith(b"BM"):
            return "image/bmp"
    lower = name.lower()
    for ext, mime in _IMAGE_MIME_BY_EXT.items():
        if lower.endswith(ext):
            return mime
    return "image/png"


def is_encrypted_ooxml_ole2(raw_bytes: bytes) -> bool:
    """检测字节流是否为密码加密的 OOXML OLE2 容器（目录流含 EncryptionInfo 与 EncryptedPackage）。"""
    if not raw_bytes.startswith(_OLE2_SIGNATURE):
        return False
    return _ENC_INFO_UTF16LE in raw_bytes and _ENC_PKG_UTF16LE in raw_bytes


def _check_zip_member_path_safe(member_name: str) -> None:
    """校验 ZIP 成员路径不包含绝对路径、盘符前缀、空字节或父目录穿越。"""
    if "\x00" in member_name:
        raise CustomException(
            status_code=422,
            detail=f"ERR_ZIP_SLIP: 检测到包含非法空字节的压缩包条目 {member_name!r}",
            custom_code=42203,
        )
    normalized = member_name.replace("\\", "/")
    parts = normalized.split("/")
    has_drive_prefix = bool(parts and ":" in parts[0])
    if normalized.startswith("/") or ".." in parts or has_drive_prefix:
        raise CustomException(
            status_code=422,
            detail=f"ERR_ZIP_SLIP: 检测到非法压缩包路径穿越条目 {member_name}",
            custom_code=42203,
        )


class BoundedZipReader:
    """流式有界 ZIP 读取器：强制校验条目数、加密标志、声明与实际累计解压字节及压缩比。"""

    def __init__(
        self,
        raw_bytes: bytes,
        *,
        max_uncompressed_bytes: int = DEFAULT_MAX_ZIP_UNCOMPRESSED_BYTES,
        max_compression_ratio: float = DEFAULT_MAX_ZIP_COMPRESSION_RATIO,
        max_entries: int = DEFAULT_MAX_ZIP_ENTRIES,
        check_zip_slip: bool = False,
    ) -> None:
        """打开 ZIP 字节流并执行目录级条目数、加密、路径安全与压缩比预检。"""
        if is_encrypted_ooxml_ole2(raw_bytes):
            raise CustomException(
                status_code=422,
                detail="ERR_DOC_ENCRYPTED: 检测到密码加密的 OOXML OLE2 容器文档，请先解除密码保护",
                custom_code=42202,
            )
        self._max_uncompressed_bytes = max_uncompressed_bytes
        self._max_compression_ratio = max_compression_ratio
        self._max_entries = max_entries
        self._cumulative_bytes = 0
        try:
            self._archive = zipfile.ZipFile(io.BytesIO(raw_bytes))
        except (zipfile.BadZipFile, OSError) as exc:
            raise CustomException(
                status_code=422,
                detail="ERR_BAD_ZIP: 压缩包或 Office/OFD 文件损坏，无法解压",
                custom_code=42204,
            ) from exc
        try:
            self._validate_directory(check_zip_slip=check_zip_slip)
        except Exception:
            self._archive.close()
            raise

    def __enter__(self) -> BoundedZipReader:
        """进入上下文管理器并返回当前有界读取器。"""
        return self

    def __exit__(self, exc_type: type[BaseException] | None, exc_val: BaseException | None, exc_tb: TracebackType | None) -> None:
        """退出上下文管理器并关闭底层 ZipFile 句柄。"""
        del exc_type, exc_val, exc_tb
        self.close()

    def close(self) -> None:
        """关闭底层 ZIP 容器句柄。"""
        self._archive.close()

    def namelist(self) -> list[str]:
        """返回压缩包内全部条目名称列表。"""
        return self._archive.namelist()

    def infolist(self) -> list[zipfile.ZipInfo]:
        """返回压缩包内全部 ZipInfo 元数据列表。"""
        return self._archive.infolist()

    def _check_ratio(self, info: zipfile.ZipInfo, uncompressed_bytes: int) -> None:
        """校验单条目压缩比是否超出允许阈值。"""
        if uncompressed_bytes <= 0:
            return
        if info.compress_size <= 0:
            raise CustomException(
                status_code=413,
                detail=f"ERR_DOC_TOO_LARGE: 检测到异常 ZIP 压缩比（条目 {info.filename}）",
                custom_code=41302,
            )
        if (uncompressed_bytes / info.compress_size) > self._max_compression_ratio:
            raise CustomException(
                status_code=413,
                detail=(
                    f"ERR_DOC_TOO_LARGE: ZIP 条目 {info.filename} 压缩比"
                    f"（{uncompressed_bytes / info.compress_size:.1f}x）超出上限 {self._max_compression_ratio:.1f}x"
                ),
                custom_code=41302,
            )

    def _validate_directory(self, *, check_zip_slip: bool) -> None:
        """在解压前校验中央目录中的条目数、路径穿越、加密标记及声明解压总量。"""
        infos = self._archive.infolist()
        if len(infos) > self._max_entries:
            raise CustomException(
                status_code=413,
                detail=f"ERR_DOC_TOO_LARGE: ZIP 容器条目数 {len(infos)} 超出上限 {self._max_entries}",
                custom_code=41302,
            )
        declared_total = 0
        for info in infos:
            if check_zip_slip:
                _check_zip_member_path_safe(info.filename)
            if info.flag_bits & 0x1:
                raise CustomException(
                    status_code=422,
                    detail=f"ERR_DOC_ENCRYPTED: 检测到加密 ZIP 条目 {info.filename}，请先解除密码保护",
                    custom_code=42202,
                )
            if info.is_dir():
                continue
            declared_size = max(info.file_size, 0)
            declared_total += declared_size
            if declared_total > self._max_uncompressed_bytes:
                raise CustomException(
                    status_code=413,
                    detail=f"ERR_DOC_TOO_LARGE: ZIP 容器声明解压总量 {declared_total} 字节超出上限 {self._max_uncompressed_bytes} 字节",
                    custom_code=41302,
                )
            self._check_ratio(info, declared_size)

    def _stream_entry(self, info: zipfile.ZipInfo, *, collect: bool) -> bytes:
        """通过分块 zf.open(info) 流式读取单个条目并实时累加未压缩字节预算。"""
        if info.flag_bits & 0x1:
            raise CustomException(
                status_code=422,
                detail=f"ERR_DOC_ENCRYPTED: 检测到加密 ZIP 条目 {info.filename}，请先解除密码保护",
                custom_code=42202,
            )
        if info.is_dir():
            return b""
        declared_size = max(info.file_size, 0)
        if self._cumulative_bytes + declared_size > self._max_uncompressed_bytes:
            raise CustomException(
                status_code=413,
                detail=f"ERR_DOC_TOO_LARGE: ZIP 条目 {info.filename} 解压体积将超出累计上限 {self._max_uncompressed_bytes} 字节",
                custom_code=41302,
            )
        self._check_ratio(info, declared_size)

        chunks: list[bytes] = []
        entry_bytes = 0
        try:
            with self._archive.open(info, "r") as stream:
                while True:
                    chunk = stream.read(_ZIP_READ_CHUNK_SIZE)
                    if not chunk:
                        break
                    chunk_len = len(chunk)
                    entry_bytes += chunk_len
                    self._cumulative_bytes += chunk_len
                    if self._cumulative_bytes > self._max_uncompressed_bytes:
                        raise CustomException(
                            status_code=413,
                            detail=f"ERR_DOC_TOO_LARGE: ZIP 容器累计解压体积超出上限 {self._max_uncompressed_bytes} 字节（条目 {info.filename}）",
                            custom_code=41302,
                        )
                    self._check_ratio(info, entry_bytes)
                    if collect:
                        chunks.append(chunk)
        except RuntimeError as exc:
            if "encrypted" in str(exc).lower():
                raise CustomException(
                    status_code=422,
                    detail=f"ERR_DOC_ENCRYPTED: 检测到加密 ZIP 条目 {info.filename}，请先解除密码保护",
                    custom_code=42202,
                ) from exc
            raise
        return b"".join(chunks) if collect else b""

    def read(self, member: str | zipfile.ZipInfo) -> bytes:
        """有界流式读取指定 ZIP 条目内容，禁止无界 archive.read()。"""
        info = member if isinstance(member, zipfile.ZipInfo) else self._archive.getinfo(member)
        return self._stream_entry(info, collect=True)

    def verify_all_entries(self) -> None:
        """以恒定内存流式扫描全部条目，防范伪造 file_size 的 ZIP 炸弹。"""
        for info in self._archive.infolist():
            self._stream_entry(info, collect=False)


def validate_zip_archive_bounded(
    raw_bytes: bytes,
    *,
    max_uncompressed_bytes: int = DEFAULT_MAX_ZIP_UNCOMPRESSED_BYTES,
    max_compression_ratio: float = DEFAULT_MAX_ZIP_COMPRESSION_RATIO,
    max_entries: int = DEFAULT_MAX_ZIP_ENTRIES,
    check_zip_slip: bool = True,
) -> None:
    """对 ZIP 容器执行完整有界流式安全校验（条目数、Zip Slip、加密条目与解压炸弹）。"""
    with BoundedZipReader(
        raw_bytes,
        max_uncompressed_bytes=max_uncompressed_bytes,
        max_compression_ratio=max_compression_ratio,
        max_entries=max_entries,
        check_zip_slip=check_zip_slip,
    ) as reader:
        reader.verify_all_entries()


def _mimetype_to_format(mimetype: str) -> DocumentFormat | None:
    """将 OOXML/ODS 等 Office MIME 类型映射为格式枚举。"""
    mapping: dict[str, DocumentFormat] = {
        "application/vnd.ms-excel": DocumentFormat.XLS,
        "application/msexcel": DocumentFormat.XLS,
        "application/vnd.ms-powerpoint": DocumentFormat.PPT,
        "application/mspowerpoint": DocumentFormat.PPT,
        "application/vnd.ms-excel.sheet.binary.macroenabled.12": DocumentFormat.XLSB,
        "application/vnd.openxmlformats-officedocument.wordprocessingml.document": DocumentFormat.DOCX,
        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet": DocumentFormat.XLSX,
        "application/vnd.openxmlformats-officedocument.presentationml.presentation": DocumentFormat.PPTX,
        "application/vnd.oasis.opendocument.spreadsheet": DocumentFormat.ODS,
        "application/ofd": DocumentFormat.OFD,
    }
    return mapping.get(mimetype.lower().strip())


def _detect_zip_container_format(raw_bytes: bytes) -> DocumentFormat:
    """根据 ZIP 内部特征条目区分 DOCX、XLSX、XLSB、PPTX、ODS、OFD 或普通 ZIP。"""
    try:
        with zipfile.ZipFile(io.BytesIO(raw_bytes)) as archive:
            names = {name.replace("\\", "/").lstrip("/") for name in archive.namelist()}
            lower_names = {name.lower() for name in names}
            if "word/document.xml" in lower_names:
                return DocumentFormat.DOCX
            if "xl/workbook.bin" in lower_names:
                return DocumentFormat.XLSB
            if "xl/workbook.xml" in lower_names:
                return DocumentFormat.XLSX
            if "ppt/presentation.xml" in lower_names:
                return DocumentFormat.PPTX
            if "ofd.xml" in lower_names:
                return DocumentFormat.OFD
            if "content.xml" in lower_names and "meta-inf/manifest.xml" in lower_names:
                if "mimetype" in lower_names:
                    entry = next(name for name in names if name.lower() == "mimetype")
                    with archive.open(entry) as stream:
                        mimetype = stream.read(256).decode("ascii", errors="ignore").strip()
                    parsed = _mimetype_to_format(mimetype)
                    if parsed is not None:
                        return parsed
                return DocumentFormat.ODS
    except (zipfile.BadZipFile, OSError, KeyError):
        return DocumentFormat.ZIP
    return DocumentFormat.ZIP


def _detect_ole2_container_format(raw_bytes: bytes, filename: str = "", mime_type: str = "") -> DocumentFormat:
    """通过 OLE2 目录流 UTF-16LE 名称特征区分 DOC、XLS 与 PPT。"""
    if "WordDocument".encode("utf-16-le") in raw_bytes:
        return DocumentFormat.DOC
    if "Workbook".encode("utf-16-le") in raw_bytes or "Book".encode("utf-16-le") in raw_bytes:
        return DocumentFormat.XLS
    if "PowerPoint Document".encode("utf-16-le") in raw_bytes:
        return DocumentFormat.PPT
    normalized_mime = mime_type.lower().strip()
    lower_name = filename.lower().strip()
    if normalized_mime in ("application/vnd.ms-excel", "application/msexcel") or lower_name.endswith(".xls"):
        return DocumentFormat.XLS
    if normalized_mime in ("application/vnd.ms-powerpoint", "application/mspowerpoint") or lower_name.endswith(".ppt"):
        return DocumentFormat.PPT
    return DocumentFormat.DOC


def detect_document_format(filename: str, raw_bytes: bytes, mime_type: str = "") -> DocumentFormat:
    """结合魔数签名、ZIP/OLE2 容器内条目、MIME 类型与扩展名识别文档格式。"""
    if raw_bytes.startswith(_PNG_SIGNATURE):
        return DocumentFormat.PNG
    if raw_bytes.startswith(_JPEG_SIGNATURE):
        return DocumentFormat.JPEG
    if raw_bytes.startswith((_TIFF_LE_SIGNATURE, _TIFF_BE_SIGNATURE, _BIGTIFF_LE_SIGNATURE, _BIGTIFF_BE_SIGNATURE)):
        return DocumentFormat.TIFF
    if raw_bytes.startswith(_GIF_SIGNATURES):
        return DocumentFormat.GIF
    if len(raw_bytes) >= 12 and raw_bytes[:4] == b"RIFF" and raw_bytes[8:12] == b"WEBP":
        return DocumentFormat.WEBP
    if b"%PDF-" in raw_bytes[:1024]:
        return DocumentFormat.PDF
    if raw_bytes.startswith(_OLE2_SIGNATURE):
        if is_encrypted_ooxml_ole2(raw_bytes):
            return DocumentFormat.ZIP
        return _detect_ole2_container_format(raw_bytes, filename=filename, mime_type=mime_type)
    normalized_mime = mime_type.lower().strip()
    lower_name = filename.lower().strip()
    if raw_bytes.startswith(_ZIP_SIGNATURES):
        zip_format = _detect_zip_container_format(raw_bytes)
        if zip_format != DocumentFormat.ZIP:
            return zip_format
        if normalized_mime == "application/vnd.openxmlformats-officedocument.wordprocessingml.document" or lower_name.endswith(".docx"):
            return DocumentFormat.DOCX
        if normalized_mime == "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet" or lower_name.endswith(".xlsx"):
            return DocumentFormat.XLSX
        if normalized_mime == "application/vnd.ms-excel.sheet.binary.macroenabled.12" or lower_name.endswith(".xlsb"):
            return DocumentFormat.XLSB
        if normalized_mime == "application/vnd.openxmlformats-officedocument.presentationml.presentation" or lower_name.endswith(".pptx"):
            return DocumentFormat.PPTX
        if normalized_mime == "application/vnd.oasis.opendocument.spreadsheet" or lower_name.endswith(".ods"):
            return DocumentFormat.ODS
        if normalized_mime == "application/ofd" or lower_name.endswith(".ofd"):
            return DocumentFormat.OFD
        return DocumentFormat.ZIP

    if normalized_mime == "image/png" or lower_name.endswith(".png"):
        return DocumentFormat.PNG
    if normalized_mime in ("image/jpeg", "image/jpg") or lower_name.endswith((".jpg", ".jpeg")):
        return DocumentFormat.JPEG
    if normalized_mime == "image/tiff" or lower_name.endswith((".tif", ".tiff")):
        return DocumentFormat.TIFF
    if normalized_mime == "image/gif" or lower_name.endswith(".gif"):
        return DocumentFormat.GIF
    if normalized_mime == "image/webp" or lower_name.endswith(".webp"):
        return DocumentFormat.WEBP
    if normalized_mime.startswith("image/"):
        return DocumentFormat.PNG
    if normalized_mime == "application/pdf" or lower_name.endswith(".pdf"):
        return DocumentFormat.PDF

    if normalized_mime == "application/msword" or lower_name.endswith(".doc"):
        return DocumentFormat.DOC
    if normalized_mime in ("application/vnd.ms-excel", "application/msexcel") or lower_name.endswith(".xls"):
        return DocumentFormat.XLS
    if normalized_mime in ("application/vnd.ms-powerpoint", "application/mspowerpoint") or lower_name.endswith(".ppt"):
        return DocumentFormat.PPT
    if normalized_mime == "application/vnd.ms-excel.sheet.binary.macroenabled.12" or lower_name.endswith(".xlsb"):
        return DocumentFormat.XLSB
    if normalized_mime == "application/vnd.oasis.opendocument.spreadsheet" or lower_name.endswith(".ods"):
        return DocumentFormat.ODS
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
    if _HTML_SNIFF_PATTERN.match(decode_text_bytes(raw_bytes[:512])):
        return DocumentFormat.HTML
    return DocumentFormat.TEXT


# ---------------------------------------------------------------------------
# 原始 2D IR 构建辅助：所有格式直接产出扁平 DOMNode + DocumentPage 元数据
# ---------------------------------------------------------------------------


class _RawDOMBuilder:
    """维护原始 2D IR 的页元数据、扁平节点、资产与告警的轻量构建器。"""

    def __init__(self, doc_format: DocumentFormat) -> None:
        """初始化指定格式的原始 IR 构建器。"""
        self.doc_format = doc_format
        self.pages: list[DocumentPage] = []
        self.nodes: list[DOMNode] = []
        self.assets: dict[str, MediaAsset] = {}
        self.warnings: list[dict[str, Any]] = []
        self.signature_metadata: list[dict[str, Any]] = []
        self.outline: list[dict[str, Any]] = []
        self.has_signatures = False
        self._node_counter = 0
        self._filtered_micro_images = 0
        self._filtered_micro_digests: set[str] = set()
        self._warned_vector_assets: set[str] = set()

    def next_node_id(self) -> str:
        """分配原始 IR 节点唯一标识。"""
        self._node_counter += 1
        return f"raw-{self._node_counter}"

    def add_page(self, page: DocumentPage) -> DocumentPage:
        """追加一页元数据并返回该页对象。"""
        self.pages.append(page)
        return page

    def add_node(self, node: DOMNode) -> DOMNode:
        """追加一个扁平原始节点并返回该节点。"""
        self.nodes.append(node)
        return node

    def register_image(
        self,
        image_bytes: bytes,
        *,
        format_hint: str = "",
        layer: ContentLayer = ContentLayer.BODY,
        page_no: int = 1,
        filename_hint: str = "",
    ) -> MediaAsset | None:
        """登记去重内嵌图片资产（先哈希去重再调用 Pillow，过滤 <32×32 装饰性微图，保留 WMF/EMF 原始字节）。"""
        if not image_bytes:
            return None

        digest = hashlib.sha256(image_bytes).hexdigest()
        asset_id = f"img_{digest[:16]}"
        existing = self.assets.get(asset_id)
        if existing is not None:
            existing.occurrence_count += 1
            if layer == ContentLayer.FURNITURE:
                existing.in_furniture_layer = True
            return existing
        if asset_id in self._filtered_micro_digests:
            self._filtered_micro_images += 1
            return None

        vector_mime = _detect_vector_metafile_mime(image_bytes)
        if vector_mime:
            mime_type = vector_mime
            width = 0
            height = 0
        else:
            mime_type = _OFFICE_RASTER_FORMAT_MIME.get(format_hint.lower().strip()) or _guess_image_mime(filename_hint, image_bytes)
            if mime_type in ("image/x-wmf", "image/x-emf", "image/svg+xml"):
                vector_mime = mime_type
                width = 0
                height = 0
            else:
                try:
                    with _open_pillow_image_bounded(image_bytes) as img:
                        width, height = img.size
                except CustomException:
                    raise
                except Exception:  # noqa: BLE001
                    width, height = 0, 0
                if 0 < width < 32 or 0 < height < 32:
                    self._filtered_micro_digests.add(asset_id)
                    self._filtered_micro_images += 1
                    return None

        ext = _EXT_BY_IMAGE_MIME.get(mime_type, "bin")
        asset = MediaAsset(
            asset_id=asset_id,
            sha256=digest,
            mime_type=mime_type,
            image_bytes=image_bytes,
            filename=f"{asset_id}.{ext}",
            width=width,
            height=height,
            in_furniture_layer=layer == ContentLayer.FURNITURE,
            is_vector_metafile=bool(vector_mime),
        )
        self.assets[asset_id] = asset
        if vector_mime and asset_id not in self._warned_vector_assets:
            self._warned_vector_assets.add(asset_id)
            self.warnings.append(
                {
                    "code": "OFFICE_VECTOR_METAFILE",
                    "asset_id": asset_id,
                    "mime_type": vector_mime,
                    "page_no": page_no,
                    "is_vector_metafile": True,
                    "message": f"第 {page_no} 页内嵌 {vector_mime} 矢量图元已保留原始字节与资产引用，无法直接光栅化时将按题注占位降级",
                },
            )
        return asset

    def make_figure_node(
        self,
        *,
        asset: MediaAsset | None,
        page_no: int,
        layer: ContentLayer = ContentLayer.BODY,
        bbox: list[int] | None = None,
        precision: BBoxPrecision = BBoxPrecision.PAGE_ANCHOR,
        title: str = "",
        meta: dict[str, Any] | None = None,
    ) -> DOMNode:
        """构造携带与视觉算子一致的 asset_ref/meta 2D 图件 DOMNode。"""
        node_meta: dict[str, Any] = dict(meta) if meta else {}
        asset_ref: str | None = None
        if asset is not None:
            asset_ref = f"assets/{asset.filename}"
            node_meta.update(
                {
                    "asset_id": asset.asset_id,
                    "asset_path": asset_ref,
                    "is_vector_metafile": asset.is_vector_metafile,
                },
            )
        has_bbox = bbox is not None and len(bbox) == 4
        resolved_box = list(bbox) if has_bbox and bbox is not None else [0, 0, 1000, 1000]
        return DOMNode(
            node_id=self.next_node_id(),
            parent_id=None,
            kind="figure",
            title=title,
            text="",
            level=0,
            layer=layer,
            page_no=page_no,
            bbox=resolved_box,
            body_bbox=list(bbox) if has_bbox and bbox is not None else None,
            precision=precision if has_bbox else BBoxPrecision.PAGE_ANCHOR,
            asset_ref=asset_ref,
            meta=node_meta,
        )

    def build_dom(
        self,
        *,
        doc_title: str = "",
        media_count: int | None = None,
        decoder_tool: str = "",
        decoder_version: str = "",
        metrics: dict[str, Any] | None = None,
    ) -> UnifiedDOM:
        """生成原始阶段 ``UnifiedDOM``（扁平 2D 节点 + 页元数据，附带真实解码器出处）。"""
        tool_name, tool_ver = resolve_decoder_provenance(self.doc_format)
        merged_metrics: dict[str, Any] = dict(metrics) if metrics else {}
        if self._filtered_micro_images:
            merged_metrics["filtered_micro_images"] = self._filtered_micro_images
        effective_media = media_count if media_count is not None else len(self.assets)
        return UnifiedDOM(
            doc_title=doc_title,
            std_series_key=None,
            std_year=None,
            is_draft=False,
            root_nodes=self.nodes,
            page_probes=[],
            warnings=self.warnings,
            outline=self.outline,
            schema_version="document_ir/v1",
            doc_format=self.doc_format.value,
            pages=self.pages,
            media_count=effective_media,
            has_signatures=self.has_signatures,
            is_encrypted=False,
            metrics=merged_metrics,
            assets=self.assets,
            decoder_tool=decoder_tool or tool_name,
            decoder_version=decoder_version or tool_ver,
            signature_metadata=self.signature_metadata,
        )


# ---------------------------------------------------------------------------
# PDF：pypdfium2 唯一取字/渲染 + pdfplumber.find_tables 矢量几何 + pikepdf 隐形层/书签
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


def _open_pikepdf(raw_bytes: bytes) -> pikepdf.Pdf:
    """使用 ``pikepdf``（libqpdf）打开 PDF 字节流，密码加密统一抛出 422/42202，损坏文档抛出 422/42204。"""
    try:
        return pikepdf.open(io.BytesIO(raw_bytes))
    except pikepdf.PasswordError as exc:
        raise CustomException(
            status_code=422,
            detail="ERR_ENCRYPTED_DOCUMENT: 检测到加密 PDF 文档，请先解除密码保护",
            custom_code=42202,
        ) from exc
    except Exception as exc:
        raise CustomException(
            status_code=422,
            detail="ERR_CORRUPT_PDF: PDF 文档结构损坏或无法解析",
            custom_code=42204,
        ) from exc


def slice_sub_pdf(raw_bytes: bytes, start_page: int, end_page: int) -> bytes:
    """使用 ``pikepdf`` 按 1 基闭区间 ``[start_page, end_page]`` 切分子 PDF（供 MinerU 批处理）。"""
    if start_page < 1 or end_page < start_page:
        raise ValueError(f"非法子 PDF 页码区间: [{start_page}, {end_page}]")
    with _open_pikepdf(raw_bytes) as src_pdf:
        total = len(src_pdf.pages)
        if end_page > total:
            raise ValueError(f"子 PDF 结束页 {end_page} 超出文档总页数 {total}")
        with pikepdf.new() as dst_pdf:
            for idx in range(start_page - 1, end_page):
                dst_pdf.pages.append(src_pdf.pages[idx])
            out_buf = io.BytesIO()
            dst_pdf.save(out_buf)
            return out_buf.getvalue()


def _extract_outline_from_pdf(pdf: pikepdf.Pdf) -> list[dict[str, Any]]:
    """递归提取已打开 ``pikepdf.Pdf`` 的书签大纲树（标题、层级与 1 基页码）。"""
    outline_entries: list[dict[str, Any]] = []
    page_objgen_to_no: dict[tuple[int, int], int] = {
        (int(page.objgen[0]), int(page.objgen[1])): idx + 1 for idx, page in enumerate(pdf.pages) if hasattr(page, "objgen")
    }

    def _resolve_page_no(item: Any) -> int | None:
        dest = getattr(item, "destination", None)
        if dest is None:
            action = getattr(item, "action", None)
            if action is not None and "/D" in action:
                dest = action["/D"]
        if isinstance(dest, pikepdf.Array) and len(dest) > 0:
            target = dest[0]
            objgen = getattr(target, "objgen", None)
            if objgen in page_objgen_to_no:
                return page_objgen_to_no[objgen]
            if isinstance(target, int):
                return int(target) + 1
        return None

    def _walk(items: list[Any], level: int) -> None:
        for item in items:
            title = str(getattr(item, "title", "") or "").strip()
            if title:
                outline_entries.append({"title": title, "level": level, "page_no": _resolve_page_no(item)})
            children = getattr(item, "children", None) or []
            if children:
                _walk(list(children), level + 1)

    try:
        with pdf.open_outline() as outline:
            _walk(list(outline.root), 1)
    except Exception:  # noqa: BLE001
        return []
    return outline_entries


def extract_pdf_outline(raw_bytes: bytes) -> list[dict[str, Any]]:
    """通过 ``pikepdf`` 提取 PDF 书签大纲目录列表。"""
    with _open_pikepdf(raw_bytes) as pdf:
        return _extract_outline_from_pdf(pdf)


def _inspect_pikepdf_page_stream(
    page: pikepdf.Page,
    *,
    decode_visible_text: bool = True,
) -> tuple[str, str, bool, int, int]:
    """利用 ``pikepdf.parse_content_stream`` 分离 3 Tr / 7 Tr 隐形层、图像算子、矢量路径与线条/矩形绘制算子计数。"""
    instructions = pikepdf.parse_content_stream(page)
    state_stack: list[int] = []
    current_tr = 0
    body_parts: list[str] = []
    invisible_parts: list[str] = []
    has_image_op = False
    vector_path_count = 0
    line_or_rect_op_count = 0

    def _record_text(fragment: str) -> None:
        cleaned = fragment.strip()
        if not cleaned:
            return
        if current_tr in (3, 7):
            invisible_parts.append(cleaned)
        else:
            body_parts.append(cleaned)

    for instruction in instructions:
        if isinstance(instruction, pikepdf.ContentStreamInlineImage):
            has_image_op = True
            continue
        operands = instruction.operands
        op_name = str(instruction.operator)
        if op_name == "q":
            state_stack.append(current_tr)
        elif op_name == "Q":
            if state_stack:
                current_tr = state_stack.pop()
        elif op_name == "Tr":
            if operands:
                with contextlib.suppress(TypeError, ValueError):
                    current_tr = int(operands[-1])
        elif op_name in ("Tj", "'", '"'):
            if current_tr not in (3, 7) and not decode_visible_text:
                continue
            for operand in reversed(operands):
                if isinstance(operand, pikepdf.String):
                    _record_text(_decode_pdf_bytes_to_str(bytes(operand)))
                    break
        elif op_name == "TJ":
            if current_tr not in (3, 7) and not decode_visible_text:
                continue
            for operand in reversed(operands):
                if isinstance(operand, pikepdf.Array):
                    joined = "".join(_decode_pdf_bytes_to_str(bytes(elem)) for elem in operand if isinstance(elem, pikepdf.String))
                    _record_text(joined)
                    break
        elif op_name in ("Do", "BI"):
            has_image_op = True
        elif op_name in _PDF_VECTOR_PATH_OPS:
            vector_path_count += 1
            if op_name in _PDF_LINE_OR_RECT_OPS:
                line_or_rect_op_count += 1
    return "\n".join(body_parts), "\n".join(invisible_parts), has_image_op, vector_path_count, line_or_rect_op_count


def _extract_text_and_bboxes_from_textpage(textpage: Any, page_w: float, page_h: float) -> tuple[str, list[dict[str, Any]]]:
    """从已打开的 ``pypdfium2`` 文本页提取全文及归一化 ``[0, 1000]`` 行级 BBox 列表。"""
    full_text = str(textpage.get_text_range() or "")
    raw_items: list[dict[str, Any]] = []
    rect_count = int(textpage.count_rects())
    has_size = page_w > 0 and page_h > 0
    for r_idx in range(rect_count):
        left, bottom, right, top = textpage.get_rect(r_idx)
        rect_text = str(textpage.get_text_bounded(left=left, bottom=bottom, right=right, top=top) or "").strip()
        if not rect_text:
            continue
        if has_size:
            nx0 = max(0, min(1000, round((left / page_w) * 1000.0)))
            nx1 = max(0, min(1000, round((right / page_w) * 1000.0)))
            ny0 = max(0, min(1000, round(((page_h - top) / page_h) * 1000.0)))
            ny1 = max(0, min(1000, round(((page_h - bottom) / page_h) * 1000.0)))
            bbox = [min(nx0, nx1), min(ny0, ny1), max(nx0, nx1), max(ny0, ny1)]
        else:
            bbox = [0, 0, 1000, 1000]
        raw_items.append({"text": rect_text, "bbox": bbox})
    merged_items = _coalesce_pdfium_line_items(raw_items)
    if merged_items and has_size:
        char_buckets = extract_pdfium_char_style_buckets(textpage, page_w, page_h)
        if char_buckets:
            for item in merged_items:
                font_size_pt, is_bold = resolve_line_font_style(item["bbox"], char_buckets)
                item["font_size_pt"] = font_size_pt
                item["is_bold"] = is_bold
    return full_text, merged_items


def _coalesce_pdfium_line_items(raw_items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """将 pypdfium2 字符级/词级矩形框按视觉行合并为完整文本行及外接 BBox。"""
    if not raw_items:
        return []
    merged: list[dict[str, Any]] = []
    for item in raw_items:
        txt = str(item["text"])
        bbox = list(item["bbox"])
        if not merged:
            merged.append({"text": txt, "bbox": bbox})
            continue
        prev = merged[-1]
        pb = prev["bbox"]
        prev_h = max(8, pb[3] - pb[1])
        cur_h = max(8, bbox[3] - bbox[1])
        prev_cy = (pb[1] + pb[3]) / 2.0
        cur_cy = (bbox[1] + bbox[3]) / 2.0
        same_line = abs(cur_cy - prev_cy) <= max(prev_h, cur_h) * 0.65
        gap = bbox[0] - pb[2]
        max_merge_gap = max(34, min(115, round(max(prev_h, cur_h) * 2.4)))
        if same_line and bbox[0] >= pb[0] - 15 and gap < max_merge_gap:
            sep = " " if gap > 14 else ""
            prev["text"] = f"{prev['text']}{sep}{txt}"
            prev["bbox"] = [min(pb[0], bbox[0]), min(pb[1], bbox[1]), max(pb[2], bbox[2]), max(pb[3], bbox[3])]
        else:
            merged.append({"text": txt, "bbox": bbox})
    return merged


def _extract_pdfium_page_text_and_bboxes(pdfium_doc: pypdfium2.PdfDocument, page_idx: int) -> tuple[str, list[dict[str, Any]]]:
    """从已打开的 ``pypdfium2.PdfDocument`` 单页提取文本与归一化 ``[0, 1000]`` 行级 BBox 列表。"""
    page = pdfium_doc[page_idx]
    try:
        page_w, page_h = page.get_size()
        textpage = page.get_textpage()
        try:
            return _extract_text_and_bboxes_from_textpage(textpage, float(page_w), float(page_h))
        finally:
            textpage.close()
    finally:
        page.close()


def extract_pdf_page_text_and_bboxes(raw_bytes: bytes, page_no: int) -> tuple[str, list[dict[str, Any]]]:
    """通过 ``pypdfium2`` 提取 PDF 指定页（1 基）文本及归一化 ``[0, 1000]`` 边界框列表。"""
    if page_no < 1:
        raise ValueError(f"page_no 必须大于等于 1: {page_no}")
    with _open_pikepdf(raw_bytes):
        pass
    pdfium_doc = pypdfium2.PdfDocument(raw_bytes)
    try:
        if page_no > len(pdfium_doc):
            raise ValueError(f"page_no={page_no} 超出 PDF 总页数 {len(pdfium_doc)}")
        return _extract_pdfium_page_text_and_bboxes(pdfium_doc, page_no - 1)
    finally:
        pdfium_doc.close()


def render_pdf_page_png(raw_bytes: bytes, page_no: int, dpi: int = 150) -> bytes:
    """使用进程内 ``pypdfium2`` 将 PDF 指定页（1 基）光栅化为标准 PNG 字节流。"""
    if page_no < 1:
        raise ValueError(f"page_no 必须大于等于 1: {page_no}")
    safe_dpi = max(72, min(int(dpi), 300))
    pdfium_doc = pypdfium2.PdfDocument(raw_bytes)
    try:
        if page_no > len(pdfium_doc):
            raise ValueError(f"page_no={page_no} 超出 PDF 总页数 {len(pdfium_doc)}")
        page = pdfium_doc[page_no - 1]
        try:
            bitmap = page.render(scale=safe_dpi / 72.0)
            try:
                pil_img = bitmap.to_pil()
                buf = io.BytesIO()
                pil_img.save(buf, format="PNG")
                return buf.getvalue()
            finally:
                bitmap.close()
        finally:
            page.close()
    finally:
        pdfium_doc.close()


def render_pdf_page_jpeg_aligned(raw_bytes: bytes, page_no: int, dpi: int = 150, *, quality: int = 85, align_px: int = 28) -> bytes:
    """使用 ``pypdfium2`` + Pillow 渲染宽高 28px 对齐的 JPEG（默认 q=85，适配 Qwen VLM 视觉 Patch）。"""
    if page_no < 1:
        raise ValueError(f"page_no 必须大于等于 1: {page_no}")
    safe_dpi = max(72, min(int(dpi), 300))
    safe_align = max(1, int(align_px))
    pdfium_doc = pypdfium2.PdfDocument(raw_bytes)
    try:
        if page_no > len(pdfium_doc):
            raise ValueError(f"page_no={page_no} 超出 PDF 总页数 {len(pdfium_doc)}")
        page = pdfium_doc[page_no - 1]
        try:
            bitmap = page.render(scale=safe_dpi / 72.0)
            try:
                pil_img = bitmap.to_pil().convert("RGB")
                w, h = pil_img.size
                aligned_w = ((w + safe_align - 1) // safe_align) * safe_align
                aligned_h = ((h + safe_align - 1) // safe_align) * safe_align
                if aligned_w != w or aligned_h != h:
                    canvas = Image.new("RGB", (aligned_w, aligned_h), (255, 255, 255))
                    canvas.paste(pil_img, (0, 0))
                    pil_img = canvas
                buf = io.BytesIO()
                pil_img.save(buf, format="JPEG", quality=max(1, min(int(quality), 95)))
                return buf.getvalue()
            finally:
                bitmap.close()
        finally:
            page.close()
    finally:
        pdfium_doc.close()


def _strip_invisible_lines_from_visible(visible_text: str, invisible_text: str) -> str:
    """从 PDFium 全量文本中剔除 pikepdf 识别出的 3 Tr / 7 Tr 不可见 OCR 片段。"""
    if not invisible_text.strip() or not visible_text.strip():
        return visible_text
    inv_tokens = {line.strip() for line in invisible_text.splitlines() if line.strip()}
    kept: list[str] = []
    for raw_line in visible_text.splitlines():
        cleaned = raw_line.strip()
        if not cleaned or cleaned in inv_tokens:
            continue
        for inv_tok in inv_tokens:
            if inv_tok in cleaned:
                cleaned = cleaned.replace(inv_tok, "").strip()
        if cleaned:
            kept.append(cleaned)
    return "\n".join(kept)


def _normalize_pdf_cell_text(raw_text: str) -> str:
    """规范 PDF 单元格文本（折叠换行与多余空白），同时保留中文内容。"""
    return _blank_flattened_text(raw_text)


def _build_pdf_table_grid_from_plumber(
    table_obj: Any,
    *,
    textpage: Any,
    page_width: float,
    page_height: float,
    page_no: int,
) -> tuple[TableGrid, list[int]] | None:
    """将 pdfplumber 表格单元格几何与 pypdfium2 单元格取字组合为无损 TableGrid。"""
    raw_cells = [tuple(float(v) for v in cell) for cell in getattr(table_obj, "cells", []) if isinstance(cell, (tuple, list)) and len(cell) == 4]
    if not raw_cells:
        return None
    xs = sorted({coord for cell in raw_cells for coord in (cell[0], cell[2])})
    ys = sorted({coord for cell in raw_cells for coord in (cell[1], cell[3])})
    if len(xs) < 2 or len(ys) < 2:
        return None
    x_index = {val: idx for idx, val in enumerate(xs)}
    y_index = {val: idx for idx, val in enumerate(ys)}
    specs: list[TableCellSpec] = []
    for x0, top, x1, bottom in raw_cells:
        if x0 not in x_index or x1 not in x_index or top not in y_index or bottom not in y_index:
            continue
        c0 = x_index[x0]
        c1 = x_index[x1]
        r0 = y_index[top]
        r1 = y_index[bottom]
        if c1 <= c0 or r1 <= r0:
            continue
        cell_text = ""
        try:
            cell_text = str(textpage.get_text_bounded(left=x0, bottom=page_height - bottom, right=x1, top=page_height - top) or "")
        except Exception:  # noqa: BLE001
            cell_text = ""
        specs.append(
            TableCellSpec(
                row=r0,
                col=c0,
                row_span=r1 - r0,
                col_span=c1 - c0,
                text=_normalize_pdf_cell_text(cell_text),
                is_header=r0 == 0,
            ),
        )
    if not specs:
        return None
    num_rows = len(ys) - 1
    num_cols = len(xs) - 1
    grid = TableGrid(num_rows=num_rows, num_cols=num_cols, cells=tuple(specs), row_pages=tuple([page_no] * num_rows))
    raw_bbox = getattr(table_obj, "bbox", None)
    if isinstance(raw_bbox, (tuple, list)) and len(raw_bbox) == 4:
        bbox_pts = [float(v) for v in raw_bbox]
    else:
        bbox_pts = [min(c[0] for c in raw_cells), min(c[1] for c in raw_cells), max(c[2] for c in raw_cells), max(c[3] for c in raw_cells)]
    if page_width > 0 and page_height > 0:
        bbox_norm = [
            max(0, min(1000, round(bbox_pts[0] / page_width * 1000.0))),
            max(0, min(1000, round(bbox_pts[1] / page_height * 1000.0))),
            max(0, min(1000, round(bbox_pts[2] / page_width * 1000.0))),
            max(0, min(1000, round(bbox_pts[3] / page_height * 1000.0))),
        ]
    else:
        bbox_norm = [0, 0, 1000, 1000]
    return grid, bbox_norm


def _bbox_center_inside(inner: Sequence[int], outer: Sequence[int], *, tolerance: int = 2) -> bool:
    """判断内框中心点是否落在外框范围内（用于剔除 PDF 表格区域内的重复正文行）。"""
    if len(inner) != 4 or len(outer) != 4:
        return False
    cx = (float(inner[0]) + float(inner[2])) / 2.0
    cy = (float(inner[1]) + float(inner[3])) / 2.0
    return (outer[0] - tolerance) <= cx <= (outer[2] + tolerance) and (outer[1] - tolerance) <= cy <= (outer[3] + tolerance)


def decode_pdf(raw_bytes: bytes) -> UnifiedDOM:
    """使用 ``pikepdf`` + ``pypdfium2`` + ``pdfplumber.find_tables`` 解析数字/扫描 PDF 并输出扁平 2D 原始 IR。"""
    if not raw_bytes:
        raise CustomException(status_code=422, detail="ERR_CORRUPT_PDF: PDF 字节流为空", custom_code=42204)
    builder = _RawDOMBuilder(DocumentFormat.PDF)
    with _open_pikepdf(raw_bytes) as pdf:
        total_pages = len(pdf.pages)
        builder.outline = _extract_outline_from_pdf(pdf)
        pdfium_doc: pypdfium2.PdfDocument | None = None
        try:
            pdfium_doc = pypdfium2.PdfDocument(raw_bytes)
        except Exception:  # noqa: BLE001
            pdfium_doc = None
        plumber_pdf: Any | None = None
        plumber_open_attempted = False
        try:
            for page_idx in range(total_pages):
                page_no = page_idx + 1
                pike_body, pike_inv, has_image_op, vec_count, line_or_rect_op_count = _inspect_pikepdf_page_stream(
                    pdf.pages[page_idx],
                    decode_visible_text=(pdfium_doc is None),
                )
                oom_guard = vec_count > PDF_VECTOR_PATH_OOM_THRESHOLD

                if pike_inv.strip():
                    builder.add_node(
                        DOMNode(
                            node_id=builder.next_node_id(),
                            parent_id=None,
                            kind="invisible_text",
                            title=f"第{page_no}页不可见文本层",
                            text=pike_inv.strip(),
                            level=0,
                            layer=ContentLayer.INVISIBLE,
                            page_no=page_no,
                            bbox=[0, 0, 1000, 1000],
                            precision=BBoxPrecision.PAGE_ANCHOR,
                        ),
                    )

                if oom_guard:
                    rendered_png: bytes | None = None
                    has_red_seal = False
                    skew_angle = 0.0
                    needs_deskew = False
                    try:
                        rendered_png = render_pdf_page_png(raw_bytes, page_no, dpi=150)
                        has_red_seal, _ = probe_image_red_seal(rendered_png)
                        skew_angle, needs_deskew = probe_image_skew_angle(rendered_png)
                    except Exception:  # noqa: BLE001
                        rendered_png = None
                    builder.warnings.append(
                        {
                            "code": "PDF_VECTOR_OOM_GUARD",
                            "page_no": page_no,
                            "vector_path_count": vec_count,
                            "message": f"第 {page_no} 页矢量路径数 {vec_count} 超出 {PDF_VECTOR_PATH_OOM_THRESHOLD}，已熔断并按 150 DPI 光栅化",
                        },
                    )
                    builder.add_page(
                        DocumentPage(
                            page_no=page_no,
                            raw_text="",
                            is_scan_page=True,
                            has_red_seal=has_red_seal,
                            skew_angle=skew_angle,
                            needs_deskew=needs_deskew,
                            visible_char_count=0,
                            image_bytes=rendered_png,
                            image_mime_type="image/png",
                            vector_path_count=vec_count,
                            vector_oom_guard_triggered=True,
                        ),
                    )
                    continue

                pdfium_items: list[dict[str, Any]] = []
                pdfium_text = ""
                textpage: Any | None = None
                pdfium_page: Any | None = None
                page_width = 0.0
                page_height = 0.0
                try:
                    if pdfium_doc is not None and page_idx < len(pdfium_doc):
                        try:
                            pdfium_page = pdfium_doc[page_idx]
                            size_pair = pdfium_page.get_size()
                            page_width = float(size_pair[0])
                            page_height = float(size_pair[1])
                            textpage = pdfium_page.get_textpage()
                            pdfium_text, pdfium_items = _extract_text_and_bboxes_from_textpage(textpage, page_width, page_height)
                        except Exception:  # noqa: BLE001
                            pdfium_items = []
                            pdfium_text = ""
                    else:
                        pdfium_text = _strip_invisible_lines_from_visible(pike_body, pike_inv)

                    plumber_page: Any | None = None

                    def _ensure_plumber_page(target_idx: int = page_idx, target_page_no: int = page_no) -> Any | None:
                        nonlocal plumber_pdf, plumber_open_attempted, plumber_page, page_width, page_height
                        if plumber_page is not None:
                            return plumber_page
                        if not plumber_open_attempted:
                            plumber_open_attempted = True
                            try:
                                plumber_pdf = pdfplumber.open(io.BytesIO(raw_bytes))
                            except Exception:  # noqa: BLE001
                                plumber_pdf = None
                        if plumber_pdf is not None:
                            try:
                                if target_idx < len(plumber_pdf.pages):
                                    plumber_page = plumber_pdf.pages[target_idx]
                            except Exception as exc:  # noqa: BLE001
                                logger.debug("pdfplumber 读取第 {} 页失败，跳过矢量增强: {}", target_page_no, exc)
                                plumber_page = None
                            if plumber_page is not None and (page_width <= 0 or page_height <= 0):
                                page_width = float(getattr(plumber_page, "width", 0.0) or 0.0)
                                page_height = float(getattr(plumber_page, "height", 0.0) or 0.0)
                        return plumber_page

                    table_records: list[tuple[TableGrid, list[int]]] = []
                    if line_or_rect_op_count >= 2 and textpage is not None:
                        active_plumber_page = _ensure_plumber_page()
                        if active_plumber_page is not None and page_width > 0 and page_height > 0:
                            try:
                                raw_tables = active_plumber_page.find_tables()
                            except Exception as exc:  # noqa: BLE001
                                logger.debug("pdfplumber.find_tables 解析第 {} 页失败: {}", page_no, exc)
                                raw_tables = []
                            existing_table_bboxes_pts: list[tuple[float, float, float, float]] = []
                            for table_obj in raw_tables:
                                built = _build_pdf_table_grid_from_plumber(
                                    table_obj,
                                    textpage=textpage,
                                    page_width=page_width,
                                    page_height=page_height,
                                    page_no=page_no,
                                )
                                if built is not None:
                                    table_records.append(built)
                                    raw_tb = getattr(table_obj, "bbox", None)
                                    if isinstance(raw_tb, (tuple, list)) and len(raw_tb) == 4:
                                        existing_table_bboxes_pts.append(
                                            (float(raw_tb[0]), float(raw_tb[1]), float(raw_tb[2]), float(raw_tb[3])),
                                        )
                            three_line_tables = extract_pdf_three_line_tables(
                                active_plumber_page,
                                existing_table_bboxes_pts=existing_table_bboxes_pts,
                                textpage=textpage,
                                page_width=page_width,
                                page_height=page_height,
                                page_no=page_no,
                            )
                            table_records.extend(three_line_tables)

                    inv_tokens = {line.strip() for line in pike_inv.splitlines() if line.strip()}
                    filtered_pdfium = _strip_invisible_lines_from_visible(pdfium_text, pike_inv)
                    if not pdfium_items and filtered_pdfium.strip():
                        for line in filtered_pdfium.splitlines():
                            cleaned_line = line.strip()
                            if cleaned_line:
                                pdfium_items.append({"text": cleaned_line, "bbox": [0, 0, 1000, 1000]})

                    body_entries: list[tuple[list[int], int, DOMNode]] = []
                    for grid, bbox_norm in table_records:
                        expanded = grid.to_expanded_rows()
                        table_text = "\n".join(" | ".join(row) for row in expanded)
                        table_node = DOMNode(
                            node_id=builder.next_node_id(),
                            parent_id=None,
                            kind="table",
                            title="",
                            text=table_text,
                            level=0,
                            layer=ContentLayer.BODY,
                            page_no=page_no,
                            bbox=list(bbox_norm),
                            body_bbox=list(bbox_norm),
                            precision=BBoxPrecision.EXACT_ELEMENT,
                            table_grid=grid,
                        )
                        body_entries.append((list(bbox_norm), 1, table_node))

                    for item in pdfium_items:
                        cleaned = str(item["text"]).strip()
                        if not cleaned or cleaned in inv_tokens:
                            continue
                        for inv_tok in inv_tokens:
                            if inv_tok in cleaned:
                                cleaned = cleaned.replace(inv_tok, "").strip()
                        if not cleaned:
                            continue
                        raw_item_bbox = item.get("bbox")
                        item_bbox = [int(v) for v in raw_item_bbox] if raw_item_bbox is not None else [0, 0, 1000, 1000]
                        if any(_bbox_center_inside(item_bbox, rec[1]) for rec in table_records):
                            continue
                        has_box = raw_item_bbox is not None
                        raw_font_size = item.get("font_size_pt")
                        font_size_pt = float(raw_font_size) if isinstance(raw_font_size, (int, float)) and raw_font_size > 0 else None
                        is_bold = bool(item.get("is_bold", False))
                        para_node = DOMNode(
                            node_id=builder.next_node_id(),
                            parent_id=None,
                            kind="paragraph",
                            title="",
                            text=cleaned,
                            level=0,
                            layer=ContentLayer.BODY,
                            page_no=page_no,
                            bbox=item_bbox,
                            body_bbox=item_bbox if has_box else None,
                            precision=BBoxPrecision.EXACT_ELEMENT if has_box else BBoxPrecision.PAGE_ANCHOR,
                            font_size_pt=font_size_pt,
                            is_bold=is_bold,
                        )
                        body_entries.append((item_bbox, 0, para_node))

                    prelim_text = "\n".join(node.text for _bbox, _order, node in body_entries if node.text.strip())
                    visible_chars = _count_visible_chars(prelim_text)
                    is_scan = visible_chars == 0 or (has_image_op and visible_chars < _MIN_PDF_IMAGE_PAGE_CHARS)

                    if not is_scan and has_image_op:
                        active_plumber_page = _ensure_plumber_page()
                        plumber_images = list(getattr(active_plumber_page, "images", None) or ()) if active_plumber_page is not None else None
                        embedded_images = extract_pdf_page_embedded_images(
                            pdf.pages[page_idx],
                            plumber_images=plumber_images,
                            page_width=page_width,
                            page_height=page_height,
                        )
                        for png_bytes, img_bbox, img_precision, img_meta in embedded_images:
                            asset = builder.register_image(
                                png_bytes,
                                format_hint="png",
                                layer=ContentLayer.BODY,
                                page_no=page_no,
                            )
                            if asset is None:
                                continue
                            fig_node = builder.make_figure_node(
                                asset=asset,
                                page_no=page_no,
                                layer=ContentLayer.BODY,
                                bbox=img_bbox,
                                precision=img_precision,
                                meta=img_meta,
                            )
                            body_entries.append((list(fig_node.bbox), 2, fig_node))

                    ordered_nodes = order_pdf_entries_xycut(body_entries)
                    for node in ordered_nodes:
                        builder.add_node(node)

                    body_text = "\n".join(node.text for node in ordered_nodes if node.text.strip())

                    builder.add_page(
                        DocumentPage(
                            page_no=page_no,
                            raw_text=body_text,
                            is_scan_page=is_scan,
                            visible_char_count=visible_chars,
                            width=int(page_width),
                            height=int(page_height),
                            vector_path_count=vec_count,
                            vector_oom_guard_triggered=False,
                        ),
                    )
                finally:
                    if textpage is not None:
                        textpage.close()
                    if pdfium_page is not None:
                        pdfium_page.close()
        finally:
            if plumber_pdf is not None:
                with contextlib.suppress(Exception):
                    plumber_pdf.close()
            if pdfium_doc is not None:
                pdfium_doc.close()
    return builder.build_dom()


def sample_pdf_pages(raw_bytes: bytes, max_samples: int = 16) -> PDFSampleResult:
    """对 PDF 执行最多 ``max_samples`` 页分层采样（pikepdf 隐形层 + pypdfium2 唯一取字）。"""
    try:
        with pikepdf.open(io.BytesIO(raw_bytes)) as pdf:
            total_pages = len(pdf.pages)
            if total_pages <= max_samples or max_samples <= 1:
                indices = list(range(total_pages))
            else:
                indices = sorted({round(i * (total_pages - 1) / (max_samples - 1)) for i in range(max_samples)})
            pdfium_doc: pypdfium2.PdfDocument | None = None
            try:
                pdfium_doc = pypdfium2.PdfDocument(raw_bytes)
            except Exception:  # noqa: BLE001
                pdfium_doc = None
            try:
                samples: list[PDFPageSample] = []
                digital_pages = 0
                scan_pages = 0
                for idx in indices:
                    pike_body, pike_inv, has_image_op, vec_count, _line_ops = _inspect_pikepdf_page_stream(
                        pdf.pages[idx],
                        decode_visible_text=(pdfium_doc is None),
                    )
                    oom_guard = vec_count > PDF_VECTOR_PATH_OOM_THRESHOLD
                    visible_text = pike_body
                    if pdfium_doc is not None and idx < len(pdfium_doc) and not oom_guard:
                        pdfium_text, _ = _extract_pdfium_page_text_and_bboxes(pdfium_doc, idx)
                        visible_text = _strip_invisible_lines_from_visible(pdfium_text, pike_inv)
                    visible_chars = 0 if oom_guard else _count_visible_chars(visible_text)
                    invisible_chars = _count_visible_chars(pike_inv)
                    is_scan = oom_guard or visible_chars == 0 or (has_image_op and visible_chars < _MIN_PDF_IMAGE_PAGE_CHARS)
                    samples.append(
                        PDFPageSample(
                            page_no=idx + 1,
                            visible_chars=visible_chars,
                            invisible_chars=invisible_chars,
                            has_image_op=has_image_op,
                            is_scan_page=is_scan,
                            vector_path_count=vec_count,
                            vector_oom_guard_triggered=oom_guard,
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
            finally:
                if pdfium_doc is not None:
                    pdfium_doc.close()
    except pikepdf.PasswordError:
        return PDFSampleResult(total_pages=0, sampled_pages=[], digital_pages=0, scan_pages=0, is_encrypted=True)
    except CustomException:
        raise
    except Exception as exc:
        raise CustomException(status_code=422, detail="ERR_CORRUPT_PDF: PDF 文档结构损坏或无法解析", custom_code=42204) from exc


# ---------------------------------------------------------------------------
# Office：office-oxide Rust IR 单轨适配（6 种 MS Office）
# ---------------------------------------------------------------------------


def _office_error_to_custom(exc: BaseException, doc_format: DocumentFormat) -> CustomException:
    """将 office-oxide 异常映射为规范 422/42202（加密）或 422/42204（损坏）错误码。"""
    message = str(exc)
    lowered = message.lower()
    if "encrypt" in lowered or "password" in lowered:
        return CustomException(
            status_code=422,
            detail=f"ERR_DOC_ENCRYPTED: 检测到加密 {doc_format.value.upper()} 文档，请先解除密码保护",
            custom_code=42202,
        )
    return CustomException(
        status_code=422,
        detail=f"ERR_CORRUPT_OFFICE: {doc_format.value.upper()} 文档结构损坏或无法解析（office-oxide: {message[:240]}）",
        custom_code=42204,
    )


def _office_inline_text(content: Any) -> str:
    """提取 office-oxide content 行内文本（text/line_break 等 run），忽略图片节点。"""
    if isinstance(content, str):
        return content
    if not isinstance(content, list):
        return ""
    parts: list[str] = []
    for item in content:
        if isinstance(item, str):
            parts.append(item)
            continue
        if not isinstance(item, dict):
            continue
        item_type = str(item.get("type") or "")
        if item_type == "text":
            parts.append(str(item.get("text") or ""))
        elif item_type in ("line_break", "break", "cr"):
            parts.append("\n")
        elif item_type in ("paragraph", "heading"):
            inner = _office_block_text([item])
            if inner:
                parts.append(inner)
        elif isinstance(item.get("text"), str) and item_type != "image":
            parts.append(str(item["text"]))
        elif item_type != "image" and item.get("content") is not None:
            inner = _office_inline_text(item.get("content"))
            if inner:
                parts.append(inner)
    return "".join(parts)


def _office_list_lines(list_elem: dict[str, Any], *, depth: int = 0) -> list[str]:
    """递归展开 office-oxide list 元素（含嵌套子 list 与 nested 字段）为带编号/项目符号前缀的行文本。"""
    items = list_elem.get("items")
    if not isinstance(items, list) or not items:
        return []
    ordered = bool(list_elem.get("ordered"))
    raw_start = list_elem.get("start")
    start_num = int(raw_start) if isinstance(raw_start, (int, float)) and int(raw_start) >= 1 else 1
    raw_level = list_elem.get("level")
    base_level = int(raw_level) if isinstance(raw_level, (int, float)) and int(raw_level) >= 0 else 0
    effective_depth = max(depth, base_level)
    indent = "  " * effective_depth
    lines: list[str] = []

    for idx, item in enumerate(items, start=start_num):
        if not isinstance(item, dict):
            continue
        prefix = f"{indent}{idx}. " if ordered else f"{indent}- "
        content = item.get("content")
        non_list_blocks: list[Any] = []
        nested_lists: list[dict[str, Any]] = []
        if isinstance(content, list):
            for sub in content:
                if isinstance(sub, dict) and str(sub.get("type") or "") == "list":
                    nested_lists.append(sub)
                else:
                    non_list_blocks.append(sub)
        item_text = _office_block_text(non_list_blocks).strip() if non_list_blocks else ""
        if not item_text and non_list_blocks:
            item_text = _office_inline_text(non_list_blocks).strip()
        if not item_text and isinstance(item.get("text"), str):
            item_text = str(item["text"]).strip()
        if item_text:
            lines.append(f"{prefix}{item_text}")
        for nested_elem in nested_lists:
            lines.extend(_office_list_lines(nested_elem, depth=effective_depth + 1))
        nested_obj = item.get("nested")
        if isinstance(nested_obj, dict):
            lines.extend(_office_list_lines(nested_obj, depth=effective_depth + 1))
    return lines


def _office_block_text(elements: Any) -> str:
    """提取 office-oxide 块级元素列表的文本（段落间以换行连接，列表/表格/文本盒递归展开）。"""
    if not isinstance(elements, list):
        return ""
    pieces: list[str] = []
    for elem in elements:
        if not isinstance(elem, dict):
            continue
        elem_type = str(elem.get("type") or "")
        if elem_type == "list":
            list_lines = _office_list_lines(elem)
            if list_lines:
                pieces.extend(list_lines)
        elif elem_type in ("paragraph", "heading", "text_box", "shape", "quote", "list_item"):
            text = _office_inline_text(elem.get("content")) if elem.get("content") is not None else str(elem.get("text") or "")
            if text.strip():
                pieces.append(text.strip())
        elif elem_type == "table":
            for row in elem.get("rows") or []:
                if not isinstance(row, dict):
                    continue
                cell_texts: list[str] = []
                for cell in row.get("cells") or []:
                    if not isinstance(cell, dict):
                        continue
                    cell_text = _office_block_text(cell.get("content"))
                    if not cell_text.strip():
                        cell_text = _office_inline_text(cell.get("content"))
                    cell_texts.append(cell_text.strip())
                if any(cell_texts):
                    pieces.append(" | ".join(cell_texts))
        elif elem_type == "text" and isinstance(elem.get("text"), str):
            pieces.append(str(elem["text"]))
        elif elem.get("content") is not None:
            text = _office_inline_text(elem.get("content"))
            if text.strip():
                pieces.append(text.strip())
        elif isinstance(elem.get("text"), str) and elem["text"].strip():
            pieces.append(str(elem["text"]).strip())
    return "\n".join(piece for piece in pieces if piece)


def _office_content_formatting(content: Any) -> tuple[float | None, bool]:
    """从 office-oxide content runs 提取字号（pt）与加粗排版特征。"""
    sizes: list[float] = []
    any_bold = False
    if not isinstance(content, list):
        return None, False
    for item in content:
        if not isinstance(item, dict):
            continue
        if item.get("bold") is True:
            any_bold = True
        half_pt = item.get("font_size_half_pt")
        if isinstance(half_pt, (int, float)) and half_pt > 0:
            sizes.append(float(half_pt) / 2.0)
        nested = item.get("content")
        if isinstance(nested, list):
            nested_size, nested_bold = _office_content_formatting(nested)
            if nested_size is not None:
                sizes.append(nested_size)
            any_bold = any_bold or nested_bold
    return (max(sizes) if sizes else None), any_bold


def _office_content_font_names(content: Any) -> list[str]:
    """提取 office-oxide content runs 中的中英文字体名称（去重保序）。"""
    names: list[str] = []
    if not isinstance(content, list):
        return names
    for item in content:
        if not isinstance(item, dict):
            continue
        for key in ("font_name", "font"):
            raw_name = item.get(key)
            if isinstance(raw_name, str):
                cleaned = raw_name.strip()
                if cleaned and cleaned not in names:
                    names.append(cleaned)
        nested = item.get("content")
        if isinstance(nested, list):
            for nested_name in _office_content_font_names(nested):
                if nested_name not in names:
                    names.append(nested_name)
    return names


def _office_table_grid(
    table_elem: dict[str, Any],
    *,
    page_no: int,
    max_rows: int | None = None,
) -> tuple[TableGrid | None, int]:
    """将 office-oxide table 元素转换为保留显式 col_span/row_span 的无损 TableGrid（支持行数预算前置截断）。"""
    raw_rows = table_elem.get("rows")
    if not isinstance(raw_rows, list) or not raw_rows:
        return None, 0
    original_rows = sum(1 for row in raw_rows if isinstance(row, dict))
    row_limit = max(1, int(max_rows)) if max_rows is not None else None
    specs: list[TableCellSpec] = []
    occupied: set[tuple[int, int]] = set()
    row_is_header_map: dict[int, bool] = {}
    max_cols = 0
    row_idx = 0
    for raw_row in raw_rows:
        if not isinstance(raw_row, dict):
            continue
        if row_limit is not None and row_idx >= row_limit:
            break
        raw_cells = raw_row.get("cells")
        row_is_header = bool(raw_row.get("is_header"))
        row_is_header_map[row_idx] = row_is_header
        if not isinstance(raw_cells, list) or not raw_cells:
            row_idx += 1
            continue
        col_idx = 0
        for raw_cell in raw_cells:
            if not isinstance(raw_cell, dict):
                continue
            while (row_idx, col_idx) in occupied:
                col_idx += 1
            row_span = max(1, int(raw_cell.get("row_span", raw_cell.get("rowspan", 1)) or 1))
            if row_limit is not None:
                row_span = min(row_span, row_limit - row_idx)
            col_span = max(1, int(raw_cell.get("col_span", raw_cell.get("colspan", 1)) or 1))
            cell_content = raw_cell.get("content")
            text = _office_block_text(cell_content)
            if not text.strip():
                text = _office_inline_text(cell_content)
            if not text.strip() and isinstance(raw_cell.get("text"), str):
                text = str(raw_cell["text"])
            spec = TableCellSpec(
                row=row_idx,
                col=col_idx,
                row_span=row_span,
                col_span=col_span,
                text=_blank_flattened_text(text),
                is_header=row_is_header or bool(raw_cell.get("is_header")),
            )
            specs.append(spec)
            for dr in range(row_span):
                for dc in range(col_span):
                    occupied.add((row_idx + dr, col_idx + dc))
            max_cols = max(max_cols, col_idx + col_span)
            col_idx += col_span
        row_idx += 1
    if not specs or max_cols <= 0:
        return None, original_rows
    num_rows = max(row_idx, max(cell.row + cell.row_span for cell in specs))
    if row_limit is not None:
        num_rows = min(num_rows, row_limit)
    for r in range(num_rows):
        row_hdr = row_is_header_map.get(r, False)
        for c in range(max_cols):
            if (r, c) not in occupied:
                specs.append(
                    TableCellSpec(
                        row=r,
                        col=c,
                        row_span=1,
                        col_span=1,
                        text="",
                        is_header=row_hdr,
                    ),
                )
                occupied.add((r, c))
    grid = TableGrid(
        num_rows=num_rows,
        num_cols=max_cols,
        cells=tuple(specs),
        title=str(table_elem.get("title") or "").strip(),
        row_pages=tuple([page_no] * num_rows),
    )
    return grid, original_rows


def _decode_base64_image(item: dict[str, Any]) -> bytes:
    """解码 office-oxide 内嵌图片元素的 base64 字节流。"""
    raw = item.get("data")
    if not isinstance(raw, str) or not raw.strip():
        return b""
    payload = raw.strip()
    if payload.startswith("data:") and "," in payload:
        payload = payload.split(",", 1)[1]
    try:
        return base64.b64decode(payload, validate=False)
    except (binascii.Error, ValueError):
        return b""


def _office_element_bbox(elem: dict[str, Any], *, page_width_emu: float, page_height_emu: float) -> list[int] | None:
    """将 PPTX text_box/shape 的 EMU 坐标归一化为 [0, 1000] 边界框。"""
    if page_width_emu <= 0 or page_height_emu <= 0:
        return None
    x_raw = elem.get("x_emu")
    y_raw = elem.get("y_emu")
    w_raw = elem.get("width_emu")
    h_raw = elem.get("height_emu")
    if not (isinstance(x_raw, (int, float)) and isinstance(y_raw, (int, float)) and isinstance(w_raw, (int, float)) and isinstance(h_raw, (int, float))):
        return None
    x0 = max(0, min(1000, round(float(x_raw) / page_width_emu * 1000.0)))
    y0 = max(0, min(1000, round(float(y_raw) / page_height_emu * 1000.0)))
    x1 = max(0, min(1000, round((float(x_raw) + float(w_raw)) / page_width_emu * 1000.0)))
    y1 = max(0, min(1000, round((float(y_raw) + float(h_raw)) / page_height_emu * 1000.0)))
    if x1 <= x0 or y1 <= y0:
        return None
    return [x0, y0, x1, y1]


def _emit_office_content_images(
    content: Any,
    *,
    builder: _RawDOMBuilder,
    page_no: int,
    layer: ContentLayer,
    bbox: list[int] | None,
    precision: BBoxPrecision,
) -> list[DOMNode]:
    """递归提取 content 列表中的内嵌 image 元素并产出 2D figure 节点列表。"""
    nodes: list[DOMNode] = []
    if not isinstance(content, list):
        return nodes
    for item in content:
        if not isinstance(item, dict):
            continue
        item_type = str(item.get("type") or "")
        if item_type == "image":
            image_bytes = _decode_base64_image(item)
            if not image_bytes:
                continue
            asset = builder.register_image(
                image_bytes,
                format_hint=str(item.get("format") or ""),
                layer=layer,
                page_no=page_no,
            )
            if asset is None:
                continue
            alt = str(item.get("alt") or item.get("title") or item.get("description") or "").strip()
            fig_meta: dict[str, Any] = {"alt": alt}
            if isinstance(item.get("display_width_emu"), (int, float)):
                fig_meta["display_width_emu"] = int(item["display_width_emu"])
                fig_meta["display_width_px"] = round(float(item["display_width_emu"]) / 9525.0)
            if isinstance(item.get("display_height_emu"), (int, float)):
                fig_meta["display_height_emu"] = int(item["display_height_emu"])
                fig_meta["display_height_px"] = round(float(item["display_height_emu"]) / 9525.0)
            nodes.append(
                builder.make_figure_node(
                    asset=asset,
                    page_no=page_no,
                    layer=layer,
                    bbox=bbox,
                    precision=precision,
                    title=alt,
                    meta=fig_meta,
                ),
            )
        elif item_type == "list":
            for sub_item in item.get("items") or []:
                if not isinstance(sub_item, dict):
                    continue
                if isinstance(sub_item.get("content"), list):
                    nodes.extend(
                        _emit_office_content_images(
                            sub_item.get("content"),
                            builder=builder,
                            page_no=page_no,
                            layer=layer,
                            bbox=bbox,
                            precision=precision,
                        ),
                    )
                nested_obj = sub_item.get("nested")
                if isinstance(nested_obj, dict):
                    nested_list = dict(nested_obj)
                    nested_list.setdefault("type", "list")
                    nodes.extend(
                        _emit_office_content_images(
                            [nested_list],
                            builder=builder,
                            page_no=page_no,
                            layer=layer,
                            bbox=bbox,
                            precision=precision,
                        ),
                    )
        elif item_type == "table":
            for raw_row in item.get("rows") or []:
                if not isinstance(raw_row, dict):
                    continue
                for raw_cell in raw_row.get("cells") or []:
                    if not isinstance(raw_cell, dict):
                        continue
                    if isinstance(raw_cell.get("content"), list):
                        nodes.extend(
                            _emit_office_content_images(
                                raw_cell.get("content"),
                                builder=builder,
                                page_no=page_no,
                                layer=layer,
                                bbox=bbox,
                                precision=precision,
                            ),
                        )
        elif item_type in ("text_box", "shape", "paragraph", "heading") and isinstance(item.get("content"), list):
            nodes.extend(
                _emit_office_content_images(item.get("content"), builder=builder, page_no=page_no, layer=layer, bbox=bbox, precision=precision),
            )
    return nodes


def _make_text_node(
    *,
    builder: _RawDOMBuilder,
    page_no: int,
    layer: ContentLayer,
    kind: str,
    text: str,
    bbox: list[int] | None,
    precision: BBoxPrecision,
    style_name: str = "",
    font_size_pt: float | None = None,
    is_bold: bool = False,
    title: str = "",
    level: int = 0,
    extra_meta: dict[str, Any] | None = None,
) -> DOMNode:
    """构造统一 2D 文本/标题/隔离层 DOMNode。"""
    meta: dict[str, Any] = {"source": "office_oxide"}
    if extra_meta:
        meta.update(extra_meta)
    return DOMNode(
        node_id=builder.next_node_id(),
        parent_id=None,
        kind=kind,
        title=title,
        text=text,
        level=level,
        layer=layer,
        page_no=page_no,
        bbox=list(bbox) if bbox is not None else [0, 0, 1000, 1000],
        body_bbox=list(bbox) if bbox is not None else None,
        precision=precision if bbox is not None else BBoxPrecision.PAGE_ANCHOR,
        style_name=style_name,
        font_size_pt=font_size_pt,
        is_bold=is_bold,
        meta=meta,
    )


def _emit_office_list_nodes(
    list_elem: dict[str, Any],
    *,
    builder: _RawDOMBuilder,
    page_no: int,
    layer: ContentLayer,
    bbox: list[int] | None,
    precision: BBoxPrecision,
    depth: int = 0,
) -> None:
    """递归将 office-oxide list 元素发射为带序号/项目符号前缀的段落 DOMNode 并抽取列表项内嵌图。"""
    items = list_elem.get("items")
    if not isinstance(items, list) or not items:
        return
    ordered = bool(list_elem.get("ordered"))
    raw_start = list_elem.get("start")
    start_num = int(raw_start) if isinstance(raw_start, (int, float)) and int(raw_start) >= 1 else 1
    raw_level = list_elem.get("level")
    base_level = int(raw_level) if isinstance(raw_level, (int, float)) and int(raw_level) >= 0 else 0
    effective_depth = max(depth, base_level)
    indent = "  " * effective_depth

    for idx, item in enumerate(items, start=start_num):
        if not isinstance(item, dict):
            continue
        content = item.get("content")
        non_list_blocks: list[Any] = []
        nested_lists: list[dict[str, Any]] = []
        if isinstance(content, list):
            for sub in content:
                if isinstance(sub, dict) and str(sub.get("type") or "") == "list":
                    nested_lists.append(sub)
                else:
                    non_list_blocks.append(sub)
            for fig_node in _emit_office_content_images(
                non_list_blocks,
                builder=builder,
                page_no=page_no,
                layer=layer,
                bbox=bbox,
                precision=precision,
            ):
                builder.add_node(fig_node)

        item_text = _office_block_text(non_list_blocks).strip() if non_list_blocks else ""
        if not item_text and non_list_blocks:
            item_text = _office_inline_text(non_list_blocks).strip()
        if not item_text and isinstance(item.get("text"), str):
            item_text = str(item["text"]).strip()
        if item_text:
            prefix = f"{indent}{idx}. " if ordered else f"{indent}- "
            font_size_pt, is_bold = _office_content_formatting(non_list_blocks)
            font_names = _office_content_font_names(non_list_blocks)
            extra_meta: dict[str, Any] = {"list_ordered": ordered, "list_level": effective_depth}
            if font_names:
                extra_meta["font_names"] = font_names
            builder.add_node(
                _make_text_node(
                    builder=builder,
                    page_no=page_no,
                    layer=layer,
                    kind="paragraph",
                    text=f"{prefix}{item_text}",
                    bbox=bbox,
                    precision=precision,
                    style_name=str(item.get("style") or list_elem.get("style") or "").strip(),
                    font_size_pt=font_size_pt,
                    is_bold=is_bold,
                    extra_meta=extra_meta,
                ),
            )

        for nested_elem in nested_lists:
            _emit_office_list_nodes(
                nested_elem,
                builder=builder,
                page_no=page_no,
                layer=layer,
                bbox=bbox,
                precision=precision,
                depth=effective_depth + 1,
            )
        nested_obj = item.get("nested")
        if isinstance(nested_obj, dict):
            _emit_office_list_nodes(
                nested_obj,
                builder=builder,
                page_no=page_no,
                layer=layer,
                bbox=bbox,
                precision=precision,
                depth=effective_depth + 1,
            )


def _emit_office_elements(
    elements: Any,
    *,
    builder: _RawDOMBuilder,
    page_no: int,
    layer: ContentLayer,
    page_width_emu: float,
    page_height_emu: float,
    max_rows_per_sheet: int | None = None,
    sheet_label: str = "",
    page_state: list[int] | None = None,
) -> None:
    """将 office-oxide 章节顶层元素映射为扁平 2D DOMNode（仅顶层正文流 heading 进入标题节点）。"""
    if not isinstance(elements, list):
        return
    active_page = page_state if page_state is not None else [page_no]
    page_start_node_idx = len(builder.nodes)

    for elem in elements:
        if not isinstance(elem, dict):
            continue
        elem_type = str(elem.get("type") or "")
        current_page_no = active_page[0]

        if elem_type == "page_break":
            if len(builder.nodes) > page_start_node_idx:
                active_page[0] += 1
                page_start_node_idx = len(builder.nodes)
            continue

        if elem_type == "heading":
            heading_text = _office_block_text([elem]).strip()
            if not heading_text:
                continue
            heading_content = elem.get("content")
            font_size_pt, is_bold = _office_content_formatting(heading_content)
            font_names = _office_content_font_names(heading_content)
            level_raw = elem.get("level")
            level = max(1, min(6, int(level_raw))) if isinstance(level_raw, (int, float)) and int(level_raw) >= 1 else 2
            bbox = _office_element_bbox(elem, page_width_emu=page_width_emu, page_height_emu=page_height_emu)
            builder.add_node(
                _make_text_node(
                    builder=builder,
                    page_no=current_page_no,
                    layer=layer,
                    kind="heading",
                    text="",
                    title=heading_text,
                    level=level,
                    bbox=bbox,
                    precision=BBoxPrecision.EXACT_ELEMENT,
                    style_name=str(elem.get("style") or "").strip(),
                    font_size_pt=font_size_pt,
                    is_bold=is_bold,
                    extra_meta={"font_names": font_names} if font_names else None,
                ),
            )
            continue

        if elem_type == "list":
            bbox = _office_element_bbox(elem, page_width_emu=page_width_emu, page_height_emu=page_height_emu)
            precision = BBoxPrecision.EXACT_ELEMENT if bbox else BBoxPrecision.PAGE_ANCHOR
            _emit_office_list_nodes(
                elem,
                builder=builder,
                page_no=current_page_no,
                layer=layer,
                bbox=bbox,
                precision=precision,
            )
            continue

        if elem_type == "table":
            grid, original_rows = _office_table_grid(elem, page_no=current_page_no, max_rows=max_rows_per_sheet)
            bbox = _office_element_bbox(elem, page_width_emu=page_width_emu, page_height_emu=page_height_emu)
            table_precision = BBoxPrecision.EXACT_ELEMENT if bbox else BBoxPrecision.PAGE_ANCHOR
            if grid is not None:
                if max_rows_per_sheet is not None and original_rows > max_rows_per_sheet:
                    effective_label = grid.title or sheet_label or f"Sheet{current_page_no}"
                    builder.warnings.append(
                        {
                            "code": "SHEET_ROW_BUDGET_TRUNCATED",
                            "page_no": current_page_no,
                            "sheet": effective_label,
                            "original_rows": original_rows,
                            "kept_rows": max_rows_per_sheet,
                            "message": f"工作表 {effective_label} 共 {original_rows} 行，超出预算 {max_rows_per_sheet} 行并已截断",
                        },
                    )
                table_text = "\n".join(" | ".join(row) for row in grid.to_expanded_rows())
                table_node = _make_text_node(
                    builder=builder,
                    page_no=current_page_no,
                    layer=layer,
                    kind="table",
                    text=table_text,
                    title=grid.title,
                    bbox=bbox,
                    precision=BBoxPrecision.EXACT_ELEMENT,
                    style_name=str(elem.get("style") or "").strip(),
                )
                table_node.table_grid = grid
                builder.add_node(table_node)
            for raw_row in elem.get("rows") or []:
                if not isinstance(raw_row, dict):
                    continue
                for raw_cell in raw_row.get("cells") or []:
                    if not isinstance(raw_cell, dict):
                        continue
                    for fig_node in _emit_office_content_images(
                        raw_cell.get("content"),
                        builder=builder,
                        page_no=current_page_no,
                        layer=layer,
                        bbox=bbox,
                        precision=table_precision,
                    ):
                        builder.add_node(fig_node)
            continue

        if elem_type == "image":
            for fig_node in _emit_office_content_images(
                [elem],
                builder=builder,
                page_no=current_page_no,
                layer=layer,
                bbox=None,
                precision=BBoxPrecision.PAGE_ANCHOR,
            ):
                builder.add_node(fig_node)
            continue

        if elem_type in ("text_box", "shape"):
            bbox = _office_element_bbox(elem, page_width_emu=page_width_emu, page_height_emu=page_height_emu)
            precision = BBoxPrecision.EXACT_ELEMENT if bbox else BBoxPrecision.PAGE_ANCHOR
            content = elem.get("content")
            if isinstance(content, list):
                for fig_node in _emit_office_content_images(content, builder=builder, page_no=current_page_no, layer=layer, bbox=bbox, precision=precision):
                    builder.add_node(fig_node)
                for sub in content:
                    if not isinstance(sub, dict):
                        continue
                    sub_type = str(sub.get("type") or "")
                    if sub_type == "list":
                        _emit_office_list_nodes(
                            sub,
                            builder=builder,
                            page_no=current_page_no,
                            layer=layer,
                            bbox=bbox,
                            precision=precision,
                        )
                    elif sub_type in ("paragraph", "heading"):
                        sub_text = _office_inline_text(sub.get("content")).strip()
                        if not sub_text:
                            continue
                        sub_content = sub.get("content")
                        sub_size, sub_bold = _office_content_formatting(sub_content)
                        sub_fonts = _office_content_font_names(sub_content)
                        builder.add_node(
                            _make_text_node(
                                builder=builder,
                                page_no=current_page_no,
                                layer=layer,
                                kind="paragraph",
                                text=sub_text,
                                bbox=bbox,
                                precision=precision,
                                style_name=str(sub.get("style") or elem.get("style") or "").strip(),
                                font_size_pt=sub_size,
                                is_bold=sub_bold,
                                extra_meta={"font_names": sub_fonts} if sub_fonts else None,
                            ),
                        )
            else:
                text = _office_block_text([elem]).strip()
                if text:
                    builder.add_node(
                        _make_text_node(builder=builder, page_no=current_page_no, layer=layer, kind="paragraph", text=text, bbox=bbox, precision=precision),
                    )
            continue

        if elem_type in ("thematic_break", "column_break", "section_break"):
            continue

        if elem_type == "paragraph" or elem.get("content") is not None or isinstance(elem.get("text"), str):
            bbox = _office_element_bbox(elem, page_width_emu=page_width_emu, page_height_emu=page_height_emu)
            precision = BBoxPrecision.EXACT_ELEMENT if bbox else BBoxPrecision.PAGE_ANCHOR
            content = elem.get("content")
            if isinstance(content, list):
                for fig_node in _emit_office_content_images(content, builder=builder, page_no=current_page_no, layer=layer, bbox=bbox, precision=precision):
                    builder.add_node(fig_node)
            text = _office_inline_text(content).strip() if content is not None else str(elem.get("text") or "").strip()
            if not text:
                continue
            font_size_pt, is_bold = _office_content_formatting(content)
            font_names = _office_content_font_names(content)
            builder.add_node(
                _make_text_node(
                    builder=builder,
                    page_no=current_page_no,
                    layer=layer,
                    kind="paragraph",
                    text=text,
                    bbox=bbox,
                    precision=precision,
                    style_name=str(elem.get("style") or "").strip(),
                    font_size_pt=font_size_pt,
                    is_bold=is_bold,
                    extra_meta={"font_names": font_names} if font_names else None,
                ),
            )


def _emit_office_header_footer(
    container: Any,
    *,
    builder: _RawDOMBuilder,
    page_no: int,
    title: str,
) -> None:
    """将 office-oxide 页眉/页脚内容映射为 FURNITURE 隔离层节点并保留其中配图。"""
    if not isinstance(container, dict):
        return
    content = container.get("content")
    if not isinstance(content, list):
        return
    text = _office_block_text(content).strip()
    if text:
        builder.add_node(
            _make_text_node(
                builder=builder,
                page_no=page_no,
                layer=ContentLayer.FURNITURE,
                kind="furniture",
                text=text,
                title=title,
                bbox=None,
                precision=BBoxPrecision.PAGE_ANCHOR,
            ),
        )
    for fig_node in _emit_office_content_images(
        content, builder=builder, page_no=page_no, layer=ContentLayer.FURNITURE, bbox=None, precision=BBoxPrecision.PAGE_ANCHOR
    ):
        builder.add_node(fig_node)


def _emit_office_notes(notes: Any, *, builder: _RawDOMBuilder, page_no: int) -> None:
    """将 office-oxide 演讲者备注映射为 NOTES 隔离层节点。"""
    if not isinstance(notes, list):
        return
    text = _office_block_text(notes).strip()
    if text:
        builder.add_node(
            _make_text_node(
                builder=builder,
                page_no=page_no,
                layer=ContentLayer.NOTES,
                kind="notes",
                text=text,
                title=f"第{page_no}页备注",
                bbox=None,
                precision=BBoxPrecision.PAGE_ANCHOR,
            ),
        )
    for fig_node in _emit_office_content_images(
        notes, builder=builder, page_no=page_no, layer=ContentLayer.NOTES, bbox=None, precision=BBoxPrecision.PAGE_ANCHOR
    ):
        builder.add_node(fig_node)


def decode_office(
    raw_bytes: bytes,
    doc_format: DocumentFormat,
    *,
    max_rows_per_sheet: int | None = None,
) -> UnifiedDOM:
    """使用 ``office_oxide.Document.from_bytes(raw, fmt).to_ir()`` 单轨解析 6 种微软 Office 文档。"""
    if doc_format not in _OFFICE_OXIDE_FORMATS:
        raise ValueError(f"office-oxide 不支持格式: {doc_format}")
    if not raw_bytes:
        raise CustomException(status_code=422, detail=f"ERR_CORRUPT_OFFICE: {doc_format.value.upper()} 文档字节流为空", custom_code=42204)
    if doc_format in (DocumentFormat.DOCX, DocumentFormat.XLSX, DocumentFormat.PPTX):
        try:
            validate_zip_archive_bounded(raw_bytes)
        except CustomException:
            raise
        except (zipfile.BadZipFile, zlib.error, OSError) as exc:
            raise CustomException(
                status_code=422,
                detail=f"ERR_CORRUPT_OFFICE: {doc_format.value.upper()} ZIP 容器损坏或无法解压",
                custom_code=42204,
            ) from exc

    builder = _RawDOMBuilder(doc_format)
    doc: Any | None = None
    try:
        office_format_literal = cast(Literal["docx", "xlsx", "pptx", "doc", "xls", "ppt"], doc_format.value)
        doc = office_oxide.Document.from_bytes(raw_bytes, office_format_literal)
        ir = doc.to_ir()
        damage_items = doc.damage() if hasattr(doc, "damage") else []
    except CustomException:
        raise
    except Exception as exc:
        raise _office_error_to_custom(exc, doc_format) from exc
    finally:
        if doc is not None:
            with contextlib.suppress(Exception):
                doc.close()

    if not isinstance(ir, dict):
        raise CustomException(
            status_code=422,
            detail=f"ERR_CORRUPT_OFFICE: {doc_format.value.upper()} office-oxide IR 输出非法",
            custom_code=42204,
        )
    for item in damage_items if isinstance(damage_items, list) else []:
        if not isinstance(item, dict):
            continue
        builder.warnings.append(
            {
                "code": "OFFICE_DAMAGE",
                "format": doc_format.value,
                "damage_kind": str(item.get("kind") or ""),
                "part": str(item.get("part") or ""),
                "detail": str(item.get("detail") or ""),
                "message": f"office-oxide 检测到 {doc_format.value.upper()} 恢复告警: {item.get('kind') or ''} {item.get('part') or ''}".strip(),
            },
        )

    raw_metadata = ir.get("metadata")
    metadata: dict[str, Any] = raw_metadata if isinstance(raw_metadata, dict) else {}
    doc_title = str(metadata.get("title") or "").strip()
    raw_sections = ir.get("sections")
    sections: list[Any] = raw_sections if isinstance(raw_sections, list) else []
    is_spreadsheet = doc_format in (DocumentFormat.XLS, DocumentFormat.XLSX)
    is_presentation = doc_format in (DocumentFormat.PPT, DocumentFormat.PPTX)
    default_page_width_emu = 12192000.0 if is_presentation else 0.0
    default_page_height_emu = 6858000.0 if is_presentation else 0.0

    next_page_no = 1
    for section in sections:
        sec: dict[str, Any] = section if isinstance(section, dict) else {}
        section_start_page = next_page_no
        page_state = [section_start_page]
        hidden = bool(sec.get("hidden"))
        layer = ContentLayer.INVISIBLE if hidden else ContentLayer.BODY
        raw_page_setup = sec.get("page_setup")
        page_setup: dict[str, Any] = raw_page_setup if isinstance(raw_page_setup, dict) else {}
        width_twips = page_setup.get("width_twips")
        height_twips = page_setup.get("height_twips")
        page_width_emu = float(width_twips) * 635.0 if isinstance(width_twips, (int, float)) and width_twips > 0 else default_page_width_emu
        page_height_emu = float(height_twips) * 635.0 if isinstance(height_twips, (int, float)) and height_twips > 0 else default_page_height_emu

        nodes_before = len(builder.nodes)
        sheet_title = str(sec.get("title") or "").strip() if is_spreadsheet else ""
        if is_spreadsheet and sheet_title:
            builder.add_node(
                _make_text_node(
                    builder=builder,
                    page_no=section_start_page,
                    layer=layer,
                    kind="heading",
                    text="",
                    title=sheet_title,
                    level=2,
                    bbox=None,
                    precision=BBoxPrecision.PAGE_ANCHOR,
                    extra_meta={"sheet_name": sheet_title},
                ),
            )

        _emit_office_elements(
            sec.get("elements"),
            builder=builder,
            page_no=section_start_page,
            layer=layer,
            page_width_emu=page_width_emu,
            page_height_emu=page_height_emu,
            max_rows_per_sheet=max_rows_per_sheet if is_spreadsheet else None,
            sheet_label=sheet_title or f"Sheet{section_start_page}",
            page_state=page_state,
        )

        section_end_page = max(section_start_page, page_state[0])
        if not hidden:
            _emit_office_header_footer(sec.get("header"), builder=builder, page_no=section_start_page, title="页眉")
            _emit_office_header_footer(sec.get("footer"), builder=builder, page_no=section_start_page, title="页脚")
        if is_presentation and sec.get("speaker_notes"):
            _emit_office_notes(sec.get("speaker_notes"), builder=builder, page_no=section_start_page)

        page_meta: dict[str, Any] = {}
        if is_spreadsheet:
            page_meta["sheet_name"] = sheet_title
        if hidden:
            page_meta["hidden"] = True

        for pno in range(section_start_page, section_end_page + 1):
            body_text_parts: list[str] = []
            for node in builder.nodes[nodes_before:]:
                if node.page_no != pno or node.layer == ContentLayer.INVISIBLE:
                    continue
                if node.kind == "heading" and node.title.strip():
                    body_text_parts.append(node.title.strip())
                elif node.layer == ContentLayer.BODY and node.text.strip():
                    body_text_parts.append(node.text.strip())
            page_text = "\n".join(body_text_parts)
            builder.add_page(
                DocumentPage(
                    page_no=pno,
                    raw_text=page_text,
                    is_scan_page=False,
                    visible_char_count=_count_visible_chars(page_text),
                    meta=dict(page_meta),
                ),
            )
        next_page_no = section_end_page + 1

    if doc_format in (DocumentFormat.DOCX, DocumentFormat.XLSX, DocumentFormat.PPTX):
        pages_by_no: dict[int, DocumentPage] = {pg.page_no: pg for pg in builder.pages}
        max_page_no = max(pages_by_no.keys(), default=1)
        enriched_by_page: dict[int, list[str]] = {}

        def _insert_enriched_node(node: DOMNode, anchor_text: str) -> None:
            clean_anchor = re.sub(r"\s+", " ", anchor_text).strip()
            insert_idx: int | None = None
            if clean_anchor:
                for idx in range(len(builder.nodes) - 1, -1, -1):
                    existing = builder.nodes[idx]
                    if existing.page_no != node.page_no or existing.layer != ContentLayer.BODY:
                        continue
                    existing_txt = re.sub(r"\s+", " ", existing.title or existing.text).strip()
                    if existing_txt and (clean_anchor in existing_txt or existing_txt in clean_anchor):
                        insert_idx = idx + 1
                        break
            if insert_idx is None:
                for idx in range(len(builder.nodes) - 1, -1, -1):
                    if builder.nodes[idx].page_no == node.page_no and builder.nodes[idx].layer == ContentLayer.BODY:
                        insert_idx = idx + 1
                        break
            if insert_idx is not None:
                builder.nodes.insert(insert_idx, node)
            else:
                builder.add_node(node)

        try:
            for chart_idx, chart_item in enumerate(extract_ooxml_chart_items(raw_bytes), start=1):
                chart_title = chart_item.title
                chart_rows = chart_item.rows
                if not chart_rows:
                    continue
                target_page_no = max(1, min(max_page_no, int(chart_item.page_no)))
                payload_sig = f"chart:{chart_idx}:{target_page_no}:{chart_title}:{'|'.join(','.join(r) for r in chart_rows)}".encode()
                digest = hashlib.sha256(payload_sig).hexdigest()
                asset_id = f"chart_{digest[:16]}"
                if asset_id not in builder.assets:
                    builder.assets[asset_id] = MediaAsset(
                        asset_id=asset_id,
                        sha256=digest,
                        mime_type="application/vnd.openxmlformats-officedocument.drawingml.chart+xml",
                        image_bytes=b"",
                        filename=f"{asset_id}.xml",
                        native_chart_rows=chart_rows,
                    )
                chart_asset = builder.assets[asset_id]
                num_cols = max(len(r) for r in chart_rows)
                chart_specs: list[TableCellSpec] = []
                for r_idx, row in enumerate(chart_rows):
                    for c_idx in range(num_cols):
                        val = row[c_idx] if c_idx < len(row) else ""
                        chart_specs.append(
                            TableCellSpec(
                                row=r_idx,
                                col=c_idx,
                                row_span=1,
                                col_span=1,
                                text=val,
                                is_header=(r_idx == 0),
                            ),
                        )
                chart_grid = TableGrid(
                    num_rows=len(chart_rows),
                    num_cols=num_cols,
                    cells=tuple(chart_specs),
                    title=chart_title,
                    row_pages=tuple([target_page_no] * len(chart_rows)),
                )
                table_text = "\n".join(" | ".join(r) for r in chart_rows)
                chart_node = builder.make_figure_node(
                    asset=chart_asset,
                    page_no=target_page_no,
                    layer=ContentLayer.BODY,
                    bbox=None,
                    precision=BBoxPrecision.PAGE_ANCHOR,
                    title=chart_title,
                    meta={"source": "ooxml_chart", "zero_cost_xml": True},
                )
                chart_node.text = f"图表《{chart_title}》\n{table_text}" if chart_title else table_text
                chart_node.table_grid = chart_grid
                _insert_enriched_node(chart_node, chart_item.anchor_text)
                enriched_by_page.setdefault(target_page_no, []).append(chart_node.text)
        except Exception as exc:  # noqa: BLE001
            logger.debug("OOXML 图表补充提取失败: {}", exc)

        try:
            for math_item in extract_ooxml_omath_items(raw_bytes):
                latex = math_item.latex
                target_page_no = max(1, min(max_page_no, int(math_item.page_no)))
                digest = hashlib.sha256(f"math:{latex}".encode()).hexdigest()
                asset_id = f"math_{digest[:16]}"
                if asset_id not in builder.assets:
                    builder.assets[asset_id] = MediaAsset(
                        asset_id=asset_id,
                        sha256=digest,
                        mime_type="application/x-tex",
                        image_bytes=b"",
                        filename=f"{asset_id}.tex",
                        math_latex=latex,
                    )
                math_asset = builder.assets[asset_id]
                math_node = builder.make_figure_node(
                    asset=math_asset,
                    page_no=target_page_no,
                    layer=ContentLayer.BODY,
                    bbox=None,
                    precision=BBoxPrecision.PAGE_ANCHOR,
                    title="",
                    meta={"source": "ooxml_omath", "math_latex": latex, "zero_cost_xml": True},
                )
                math_node.text = f"公式: {latex}"
                _insert_enriched_node(math_node, math_item.anchor_text)
                enriched_by_page.setdefault(target_page_no, []).append(math_node.text)
        except Exception as exc:  # noqa: BLE001
            logger.debug("OOXML 公式补充提取失败: {}", exc)

        for pno, parts in enriched_by_page.items():
            page_obj = pages_by_no.get(pno)
            if page_obj is not None and parts:
                merged_text = "\n".join(part for part in (page_obj.raw_text, *parts) if part.strip())
                page_obj.raw_text = merged_text
                page_obj.visible_char_count = _count_visible_chars(merged_text)

    if not doc_title:
        for node in builder.nodes:
            if node.kind == "heading" and node.layer == ContentLayer.BODY and node.title.strip():
                doc_title = node.title.strip()
                break
    if not builder.pages:
        builder.add_page(DocumentPage(page_no=1, raw_text="", is_scan_page=False, visible_char_count=0))
    return builder.build_dom(doc_title=doc_title)


# ---------------------------------------------------------------------------
# 长尾电子表格：.xlsb / .ods 唯一使用 python-calamine
# ---------------------------------------------------------------------------


def _column_letters_to_index(letters: str) -> int:
    """将 Excel 列字母（A、B、...、AA）转换为 0 基列索引。"""
    value = 0
    for ch in letters.upper():
        if not ("A" <= ch <= "Z"):
            return -1
        value = value * 26 + (ord(ch) - ord("A") + 1)
    return value - 1


def _parse_cell_range(text: str) -> tuple[int, int, int, int] | None:
    """解析 A1:B2 单元格区间为 0 基 ``(row0, col0, row1, col1)``（闭区间）。"""
    match = _CELL_RANGE_PATTERN.match(str(text).strip())
    if match is None:
        return None
    c0 = _column_letters_to_index(match.group(1))
    r0 = int(match.group(2)) - 1
    c1 = _column_letters_to_index(match.group(3)) if match.group(3) else c0
    r1 = int(match.group(4)) - 1 if match.group(4) else r0
    if c0 < 0 or c1 < c0 or r0 < 0 or r1 < r0:
        return None
    return r0, c0, r1, c1


def _stringify_sheet_cell(value: Any) -> str:
    """将 calamine 工作表单元格值规范化为字符串。"""
    if value is None:
        return ""
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    if isinstance(value, (int, float)):
        return str(value)
    return str(value).strip()


def _calamine_merged_ranges(sheet: Any) -> list[tuple[int, int, int, int]]:
    """读取 calamine 合并单元格区间并规范化为 0 基闭区间列表。"""
    raw = getattr(sheet, "merged_cell_ranges", None)
    if not raw:
        return []
    ranges: list[tuple[int, int, int, int]] = []
    for item in raw:
        if isinstance(item, str):
            parsed = _parse_cell_range(item)
            if parsed is not None:
                ranges.append(parsed)
        elif isinstance(item, (tuple, list)):
            if len(item) == 2 and all(isinstance(v, str) for v in item):
                a = _parse_cell_range(str(item[0]))
                b = _parse_cell_range(str(item[1]))
                if a is not None and b is not None:
                    ranges.append((min(a[0], b[0]), min(a[1], b[1]), max(a[2], b[2]), max(a[3], b[3])))
            elif len(item) == 4 and all(isinstance(v, int) for v in item):
                ranges.append(
                    (min(int(item[0]), int(item[2])), min(int(item[1]), int(item[3])), max(int(item[0]), int(item[2])), max(int(item[1]), int(item[3])))
                )
    return ranges


def _build_calamine_table_grid(rows: list[list[str]], merged_ranges: list[tuple[int, int, int, int]], *, page_no: int) -> TableGrid | None:
    """将 calamine 二维行与合并区间转换为显式 span 的 TableGrid。"""
    if not rows:
        return None
    num_rows = len(rows)
    num_cols = max((len(row) for row in rows), default=0)
    if num_rows <= 0 or num_cols <= 0:
        return None
    covered: set[tuple[int, int]] = set()
    span_by_anchor: dict[tuple[int, int], tuple[int, int]] = {}
    for r0, c0, r1, c1 in merged_ranges:
        if r0 < 0 or c0 < 0 or r0 >= num_rows or c0 >= num_cols:
            continue
        r1 = min(r1, num_rows - 1)
        c1 = min(c1, num_cols - 1)
        if r1 < r0 or c1 < c0:
            continue
        span_by_anchor[(r0, c0)] = (r1 - r0 + 1, c1 - c0 + 1)
        for rr in range(r0, r1 + 1):
            for cc in range(c0, c1 + 1):
                if (rr, cc) != (r0, c0):
                    covered.add((rr, cc))
    specs: list[TableCellSpec] = []
    for r_idx, row in enumerate(rows):
        for c_idx in range(num_cols):
            if (r_idx, c_idx) in covered:
                continue
            text = str(row[c_idx]) if c_idx < len(row) else ""
            row_span, col_span = span_by_anchor.get((r_idx, c_idx), (1, 1))
            row_span = min(row_span, num_rows - r_idx)
            col_span = min(col_span, num_cols - c_idx)
            specs.append(
                TableCellSpec(
                    row=r_idx,
                    col=c_idx,
                    row_span=row_span,
                    col_span=col_span,
                    text=text,
                    is_header=r_idx == 0,
                ),
            )
    if not specs:
        return None
    return TableGrid(num_rows=num_rows, num_cols=num_cols, cells=tuple(specs), row_pages=tuple([page_no] * num_rows))


def decode_spreadsheet(
    raw_bytes: bytes,
    doc_format: DocumentFormat,
    *,
    max_rows_per_sheet: int | None = None,
) -> UnifiedDOM:
    """使用 ``python-calamine`` 解析 ``.xlsb`` / ``.ods`` 电子表格并输出统一原始 IR。"""
    if doc_format not in _CALAMINE_FORMATS:
        raise ValueError(f"python-calamine 仅用于 .xlsb/.ods，收到: {doc_format}")
    if not raw_bytes:
        raise CustomException(
            status_code=422,
            detail=f"ERR_BAD_SPREADSHEET: {doc_format.value.upper()} 工作簿字节流为空",
            custom_code=42204,
        )
    try:
        validate_zip_archive_bounded(raw_bytes)
    except CustomException:
        raise
    except (zipfile.BadZipFile, zlib.error, OSError) as exc:
        raise CustomException(
            status_code=422,
            detail=f"ERR_BAD_SPREADSHEET: {doc_format.value.upper()} 工作簿压缩包损坏或无法解压",
            custom_code=42204,
        ) from exc

    builder = _RawDOMBuilder(doc_format)
    try:
        workbook = CalamineWorkbook.from_filelike(io.BytesIO(raw_bytes))
    except Exception as exc:
        raise CustomException(
            status_code=422,
            detail=f"ERR_BAD_SPREADSHEET: {doc_format.value.upper()} 工作簿无法解析（python-calamine: {str(exc)[:180]}）",
            custom_code=42204,
        ) from exc

    try:
        sheet_names = list(workbook.sheet_names)
        metadata_by_name: dict[str, Any] = {}
        for sheet_meta in workbook.sheets_metadata:
            meta_name = str(getattr(sheet_meta, "name", "") or "")
            if meta_name:
                metadata_by_name[meta_name] = sheet_meta
        for page_no, sheet_name in enumerate(sheet_names, start=1):
            selected_meta = metadata_by_name.get(sheet_name)
            visible_attr = getattr(selected_meta, "visible", None) if selected_meta is not None else None
            is_hidden = visible_attr is not None and visible_attr != SheetVisibleEnum.Visible
            layer = ContentLayer.INVISIBLE if is_hidden else ContentLayer.BODY
            try:
                sheet = workbook.get_sheet_by_name(sheet_name)
                raw_rows = sheet.to_python()
                merged = _calamine_merged_ranges(sheet)
            except Exception as exc:
                raise CustomException(
                    status_code=422,
                    detail=f"ERR_BAD_SPREADSHEET: {doc_format.value.upper()} 工作表 {sheet_name} 解析失败",
                    custom_code=42204,
                ) from exc

            valid_raw_rows = [row for row in raw_rows if isinstance(row, (list, tuple))]
            while valid_raw_rows and not any(_stringify_sheet_cell(cell).strip() for cell in valid_raw_rows[-1]):
                valid_raw_rows.pop()
            original_rows = len(valid_raw_rows)
            sheet_title = str(sheet_name or "").strip()
            if max_rows_per_sheet is not None and original_rows > max_rows_per_sheet:
                valid_raw_rows = valid_raw_rows[:max_rows_per_sheet]
                effective_label = sheet_title or f"Sheet{page_no}"
                builder.warnings.append(
                    {
                        "code": "SHEET_ROW_BUDGET_TRUNCATED",
                        "page_no": page_no,
                        "sheet": effective_label,
                        "original_rows": original_rows,
                        "kept_rows": max_rows_per_sheet,
                        "message": f"工作表 {effective_label} 共 {original_rows} 行，超出预算 {max_rows_per_sheet} 行并已截断",
                    },
                )
            string_rows = [[_stringify_sheet_cell(cell) for cell in row] for row in valid_raw_rows]
            max_existing_cols = max((len(row) for row in string_rows), default=0)
            for _r0, _c0, _r1, c1 in merged:
                max_existing_cols = max(max_existing_cols, c1 + 1)
            if max_existing_cols > 0:
                string_rows = [row + [""] * (max_existing_cols - len(row)) for row in string_rows]

            if sheet_title:
                builder.add_node(
                    _make_text_node(
                        builder=builder,
                        page_no=page_no,
                        layer=layer,
                        kind="heading",
                        text="",
                        title=sheet_title,
                        level=2,
                        bbox=None,
                        precision=BBoxPrecision.PAGE_ANCHOR,
                        extra_meta={"source": "python_calamine", "sheet_name": sheet_title},
                    ),
                )
            grid = _build_calamine_table_grid(string_rows, merged, page_no=page_no)
            if grid is not None:
                table_text = "\n".join(" | ".join(row) for row in grid.to_expanded_rows())
                table_node = _make_text_node(
                    builder=builder,
                    page_no=page_no,
                    layer=layer,
                    kind="table",
                    text=table_text,
                    title=sheet_title,
                    bbox=None,
                    precision=BBoxPrecision.PAGE_ANCHOR,
                    extra_meta={"source": "python_calamine", "sheet_name": sheet_title},
                )
                table_node.table_grid = grid
                builder.add_node(table_node)
                page_text = "" if is_hidden else f"{sheet_title}\n{table_text}".strip()
            else:
                page_text = "" if is_hidden else sheet_title
            page_meta: dict[str, Any] = {"sheet_name": sheet_title}
            if is_hidden:
                page_meta["hidden"] = True
            builder.add_page(
                DocumentPage(
                    page_no=page_no,
                    raw_text=page_text,
                    is_scan_page=False,
                    visible_char_count=_count_visible_chars(page_text),
                    meta=page_meta,
                ),
            )
    finally:
        with contextlib.suppress(Exception):
            workbook.close()

    if not builder.pages:
        builder.add_page(DocumentPage(page_no=1, raw_text="", is_scan_page=False, visible_char_count=0))
    doc_title = str(sheet_names[0]) if sheet_names else ""
    return builder.build_dom(doc_title=doc_title)


# ---------------------------------------------------------------------------
# OFD 国家标准版式文档
# ---------------------------------------------------------------------------


def _resolve_ofd_page_entries(archive: BoundedZipReader, lower_map: dict[str, str]) -> tuple[list[str], bool]:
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


def _extract_ofd_signature_metadata(archive: BoundedZipReader, lower_map: dict[str, str]) -> list[dict[str, Any]]:
    """从 OFD ``Signatures.xml`` 与各 ``Signature.xml`` 提取可追溯电子签章与印章元数据。"""
    records: list[dict[str, Any]] = []
    sig_index_entries = sorted((name for key, name in lower_map.items() if key.endswith("signatures.xml")), key=_natural_sort_key)
    for sig_index_name in sig_index_entries:
        try:
            sig_index_root = _parse_xml_safe(archive.read(sig_index_name))
        except Exception as exc:  # noqa: BLE001
            logger.debug("跳过无法解析的 OFD 签章索引条目 {}: {}", sig_index_name, exc)
            continue
        normalized_index_name = sig_index_name.replace("\\", "/")
        index_dir = normalized_index_name.rsplit("/", 1)[0] if "/" in normalized_index_name else ""
        for elem in sig_index_root.iter():
            if _local_tag(elem.tag) != "Signature":
                continue
            sig_id = str(elem.attrib.get("ID") or "").strip()
            sig_type = str(elem.attrib.get("Type") or "Seal").strip()
            base_loc = str(elem.attrib.get("BaseLoc") or "").strip().replace("\\", "/").lstrip("/")
            record: dict[str, Any] = {
                "signature_id": sig_id or f"sig_{len(records) + 1}",
                "type": sig_type,
                "base_loc": base_loc,
                "source_entry": sig_index_name,
            }
            if base_loc:
                candidate = f"{index_dir}/{base_loc}" if index_dir and not base_loc.lower().startswith(f"{index_dir.lower()}/") else base_loc
                sig_detail_entry = lower_map.get(candidate.lower()) or lower_map.get(base_loc.lower())
                if sig_detail_entry is not None:
                    record["detail_entry"] = sig_detail_entry
                    try:
                        detail_root = _parse_xml_safe(archive.read(sig_detail_entry))
                        for sub in detail_root.iter():
                            sub_tag = _local_tag(sub.tag)
                            if sub_tag == "Provider":
                                if sub.attrib.get("ProviderName"):
                                    record["provider_name"] = str(sub.attrib["ProviderName"]).strip()
                                if sub.attrib.get("Version"):
                                    record["provider_version"] = str(sub.attrib["Version"]).strip()
                                if sub.attrib.get("Company"):
                                    record["provider_company"] = str(sub.attrib["Company"]).strip()
                            elif sub_tag == "SignatureMethod" and sub.text and sub.text.strip():
                                record["sign_method"] = sub.text.strip()
                            elif sub_tag == "SignatureDateTime" and sub.text and sub.text.strip():
                                record["sign_datetime"] = sub.text.strip()
                            elif sub_tag == "StampAnnot":
                                if sub.attrib.get("PageRef"):
                                    record["seal_page_ref"] = str(sub.attrib["PageRef"]).strip()
                                if sub.attrib.get("Boundary"):
                                    record["seal_boundary"] = str(sub.attrib["Boundary"]).strip()
                            elif sub_tag == "SignedValue" and sub.text and sub.text.strip():
                                record["signed_value_loc"] = sub.text.strip()
                    except Exception as exc:  # noqa: BLE001
                        logger.debug("跳过无法解析的 OFD 签章明细条目 {}: {}", sig_detail_entry, exc)
            records.append(record)
    if not records:
        esl_entries = sorted((name for key, name in lower_map.items() if key.endswith(".esl")), key=_natural_sort_key)
        for idx, esl_name in enumerate(esl_entries, start=1):
            records.append({"signature_id": f"esl_{idx}", "type": "Seal", "base_loc": esl_name, "source_entry": esl_name})
    return records


def decode_ofd(raw_bytes: bytes) -> UnifiedDOM:
    """解析 OFD 国家标准版式文档，提取 ``TextCode`` 文本、可追溯签章元数据与图像资源计数。"""
    builder = _RawDOMBuilder(DocumentFormat.OFD)
    with BoundedZipReader(raw_bytes) as archive:
        names = archive.namelist()
        lower_map = {name.replace("\\", "/").lstrip("/").lower(): name for name in names}
        image_entries = sorted(
            (name for name in names if not name.endswith("/") and any(name.lower().endswith(ext) for ext in _IMAGE_EXTENSIONS)),
            key=_natural_sort_key,
        )
        media_count = len(image_entries)
        page_entries, has_signatures = _resolve_ofd_page_entries(archive, lower_map)
        builder.has_signatures = has_signatures
        if has_signatures:
            builder.signature_metadata = _extract_ofd_signature_metadata(archive, lower_map)
        image_cache: dict[str, bytes] = {}
        for page_no, page_entry in enumerate(page_entries, start=1):
            page_root = _parse_xml_safe(archive.read(page_entry))
            text_lines: list[str] = []
            for elem in page_root.iter():
                if _local_tag(elem.tag) == "TextCode" and elem.text:
                    cleaned = elem.text.strip()
                    if cleaned:
                        text_lines.append(cleaned)
            for line in text_lines:
                builder.add_node(
                    _make_text_node(
                        builder=builder, page_no=page_no, layer=ContentLayer.BODY, kind="paragraph", text=line, bbox=None, precision=BBoxPrecision.PAGE_ANCHOR
                    ),
                )
            page_img_bytes: bytes | None = None
            page_img_mime = "image/png"
            if image_entries:
                img_entry = image_entries[page_no - 1] if page_no - 1 < len(image_entries) else image_entries[0]
                if img_entry not in image_cache:
                    image_cache[img_entry] = archive.read(img_entry)
                page_img_bytes = image_cache[img_entry]
                page_img_mime = _guess_image_mime(img_entry, page_img_bytes)
            page_text = "\n".join(text_lines)
            visible_chars = _count_visible_chars(page_text)
            builder.add_page(
                DocumentPage(
                    page_no=page_no,
                    raw_text=page_text,
                    is_scan_page=visible_chars == 0 and media_count > 0,
                    has_red_seal=has_signatures,
                    visible_char_count=visible_chars,
                    image_bytes=page_img_bytes,
                    image_mime_type=page_img_mime,
                ),
            )
    return builder.build_dom(media_count=media_count, decoder_tool="ofd_xml", decoder_version="builtin")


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


def _table_grid_from_html_tag(table_tag: Tag) -> TableGrid | None:
    """直接遍历 BeautifulSoup ``<table>`` 标签转换为保留 ``rowspan``/``colspan`` 的 TableGrid（零 ``str()`` 序列化回环）。"""
    return parse_bs4_table_to_grid(table_tag, page_no=1, explicit_vmerge_only=True)


def _parse_bs4_table_with_spans(table_tag: Tag) -> tuple[list[list[str]], list[tuple[int, int]]]:
    """使用 BeautifulSoup 展开 HTML 表格合并单元格并返回二维行与纵向合并坐标。"""
    rows: list[list[str]] = []
    pending_spans: dict[tuple[int, int], str] = {}
    vmerge_coords: list[tuple[int, int]] = []
    row_idx = 0
    for tr in table_tag.find_all("tr"):
        if tr.find_parent("table") is not table_tag:
            continue
        current_row: list[str] = []
        col_idx = 0
        for cell in tr.find_all(["td", "th"], recursive=False):
            while (row_idx, col_idx) in pending_spans:
                current_row.append(pending_spans.pop((row_idx, col_idx)))
                vmerge_coords.append((row_idx, col_idx))
                col_idx += 1
            colspan = _safe_span_int(str(cell.get("colspan") or ""))
            rowspan = _safe_span_int(str(cell.get("rowspan") or ""))
            cell_text = _blank_flattened_text(cell.get_text(" ", strip=True))
            for dc in range(colspan):
                current_row.append(cell_text)
                for dr in range(1, rowspan):
                    pending_spans[(row_idx + dr, col_idx + dc)] = "^"
            col_idx += colspan
        while (row_idx, col_idx) in pending_spans:
            current_row.append(pending_spans.pop((row_idx, col_idx)))
            vmerge_coords.append((row_idx, col_idx))
            col_idx += 1
        if any(val.strip() for val in current_row):
            rows.append(current_row)
            row_idx += 1
    return rows, vmerge_coords


def _parse_bs4_table(table_tag: Tag) -> list[list[str]]:
    """使用 BeautifulSoup 展开 HTML 表格的 ``rowspan`` / ``colspan`` 合并单元格。"""
    rows, _vmerge_coords = _parse_bs4_table_with_spans(table_tag)
    return rows


def _extract_html_nodes(html_text: str) -> list[DOMNode]:
    """使用 ``BeautifulSoup(..., 'lxml')`` 提取 HTML 标题、段落与保留合并拓扑的表格 DOMNode。"""
    soup = BeautifulSoup(html_text, "lxml")
    for hidden_tag in soup(["script", "style", "noscript", "template"]):
        hidden_tag.decompose()
    root: Tag = soup.body if soup.body is not None else soup
    nodes: list[DOMNode] = []
    block_tags = ("h1", "h2", "h3", "h4", "h5", "h6", "table", "p", "li", "blockquote", "pre")
    counter = 0

    def _next_id() -> str:
        nonlocal counter
        counter += 1
        return f"raw-{counter}"

    def _walk(node: Tag) -> None:
        for child in node.children:
            if not isinstance(child, Tag):
                continue
            tag_name = child.name.lower()
            if tag_name in ("h1", "h2", "h3", "h4", "h5", "h6"):
                heading_text = _blank_flattened_text(child.get_text(" ", strip=True))
                if heading_text:
                    nodes.append(
                        DOMNode(
                            node_id=_next_id(),
                            parent_id=None,
                            kind="heading",
                            title=heading_text,
                            text="",
                            level=int(tag_name[1]),
                            layer=ContentLayer.BODY,
                            page_no=1,
                            bbox=[0, 0, 1000, 1000],
                            precision=BBoxPrecision.PAGE_ANCHOR,
                        ),
                    )
            elif tag_name == "table":
                grid = _table_grid_from_html_tag(child)
                if grid is not None:
                    table_text = "\n".join(" | ".join(row) for row in grid.to_expanded_rows())
                    nodes.append(
                        DOMNode(
                            node_id=_next_id(),
                            parent_id=None,
                            kind="table",
                            title=grid.title,
                            text=table_text,
                            level=0,
                            layer=ContentLayer.BODY,
                            page_no=1,
                            bbox=[0, 0, 1000, 1000],
                            precision=BBoxPrecision.PAGE_ANCHOR,
                            table_grid=grid,
                        ),
                    )
            elif tag_name in ("p", "li", "blockquote", "pre"):
                if child.find_all("table"):
                    _walk(child)
                else:
                    para_text = _blank_flattened_text(child.get_text(" ", strip=True))
                    if para_text:
                        nodes.append(
                            DOMNode(
                                node_id=_next_id(),
                                parent_id=None,
                                kind="paragraph",
                                title="",
                                text=para_text,
                                level=0,
                                layer=ContentLayer.BODY,
                                page_no=1,
                                bbox=[0, 0, 1000, 1000],
                                precision=BBoxPrecision.PAGE_ANCHOR,
                            ),
                        )
            elif child.find(block_tags) is not None:
                _walk(child)
            else:
                leaf_text = _blank_flattened_text(child.get_text(" ", strip=True))
                if leaf_text:
                    nodes.append(
                        DOMNode(
                            node_id=_next_id(),
                            parent_id=None,
                            kind="paragraph",
                            title="",
                            text=leaf_text,
                            level=0,
                            layer=ContentLayer.BODY,
                            page_no=1,
                            bbox=[0, 0, 1000, 1000],
                            precision=BBoxPrecision.PAGE_ANCHOR,
                        ),
                    )

    _walk(root)
    if not nodes:
        fallback_text = _blank_flattened_text(root.get_text(" ", strip=True))
        if fallback_text:
            nodes.append(
                DOMNode(
                    node_id=_next_id(),
                    parent_id=None,
                    kind="paragraph",
                    title="",
                    text=fallback_text,
                    level=0,
                    layer=ContentLayer.BODY,
                    page_no=1,
                    bbox=[0, 0, 1000, 1000],
                    precision=BBoxPrecision.PAGE_ANCHOR,
                ),
            )
    return nodes


def parse_html_table_to_rows(table_html: str) -> list[list[str]]:
    """将单个 HTML ``<table>`` 片段解析为展开合并单元格后的二维行列表。"""
    soup = BeautifulSoup(table_html, "lxml")
    table_tag = soup.find("table")
    if isinstance(table_tag, Tag):
        return _parse_bs4_table(table_tag)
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


def decode_html(raw_bytes: bytes) -> UnifiedDOM:
    """使用 ``BeautifulSoup(..., 'lxml')`` 解析 HTML 文档为统一原始 IR。"""
    html_text = decode_text_bytes(raw_bytes)
    nodes = _extract_html_nodes(html_text)
    full_text = "\n".join((node.title if node.kind == "heading" else node.text) for node in nodes if (node.title or node.text).strip())
    builder = _RawDOMBuilder(DocumentFormat.HTML)
    for node in nodes:
        builder.add_node(node)
    builder.add_page(DocumentPage(page_no=1, raw_text=full_text, is_scan_page=False, visible_char_count=_count_visible_chars(full_text)))
    return builder.build_dom()


def decode_csv(raw_bytes: bytes, *, max_rows_per_sheet: int | None = None) -> UnifiedDOM:
    """按 UTF-8 / GB18030 解码 CSV 为显式 TableGrid（支持行数预算前置截断，保留普通字符 ``^`` 原样）。"""
    text = decode_text_bytes(raw_bytes)
    reader = csv.reader(io.StringIO(text))
    rows: list[list[str]] = []
    original_rows = 0
    for raw_row in reader:
        if max_rows_per_sheet is not None and len(rows) >= max_rows_per_sheet:
            if any(cell.strip() for cell in raw_row):
                original_rows += 1
            continue
        cleaned = [" ".join(cell.split()) for cell in raw_row]
        if any(cell for cell in cleaned):
            original_rows += 1
            rows.append(cleaned)
    builder = _RawDOMBuilder(DocumentFormat.CSV)
    if max_rows_per_sheet is not None and original_rows > max_rows_per_sheet:
        builder.warnings.append(
            {
                "code": "SHEET_ROW_BUDGET_TRUNCATED",
                "page_no": 1,
                "sheet": "Sheet1",
                "original_rows": original_rows,
                "kept_rows": max_rows_per_sheet,
                "message": f"工作表 Sheet1 共 {original_rows} 行，超出预算 {max_rows_per_sheet} 行并已截断",
            },
        )
    full_text = ""
    if rows:
        num_cols = max(len(row) for row in rows)
        padded = [row + [""] * (num_cols - len(row)) for row in rows]
        specs = tuple(
            TableCellSpec(row=r_idx, col=c_idx, text=str(cell), is_header=r_idx == 0) for r_idx, row in enumerate(padded) for c_idx, cell in enumerate(row)
        )
        grid = TableGrid(num_rows=len(padded), num_cols=num_cols, cells=specs, row_pages=tuple([1] * len(padded)), explicit_vmerge_only=True)
        full_text = "\n".join(" | ".join(row) for row in padded)
        table_node = _make_text_node(
            builder=builder, page_no=1, layer=ContentLayer.BODY, kind="table", text=full_text, bbox=None, precision=BBoxPrecision.PAGE_ANCHOR
        )
        table_node.meta = {}
        table_node.table_grid = grid
        builder.add_node(table_node)
    builder.add_page(DocumentPage(page_no=1, raw_text=full_text, is_scan_page=False, visible_char_count=_count_visible_chars(full_text)))
    return builder.build_dom()


def _grid_from_markdown_rows(rows: list[list[str]]) -> TableGrid | None:
    """将 Markdown 管道表格行矩阵转换为显式 span TableGrid（仅首列从第三行起的 ``^`` 折叠为纵向合并）。"""
    if not rows:
        return None
    num_cols = max((len(row) for row in rows), default=0)
    if num_cols <= 0:
        return None
    padded = [row + [""] * (num_cols - len(row)) for row in rows]
    vmerge_rows: set[int] = set()
    for r_idx in range(2, len(padded)):
        if padded[r_idx] and padded[r_idx][0].strip() == "^" and padded[r_idx - 1] and padded[r_idx - 1][0].strip():
            vmerge_rows.add(r_idx)
    span_by_anchor: dict[tuple[int, int], int] = {}
    for r_idx in sorted(vmerge_rows):
        anchor_row = r_idx - 1
        while anchor_row >= 0 and anchor_row in vmerge_rows:
            anchor_row -= 1
        if anchor_row >= 0:
            span_by_anchor[(anchor_row, 0)] = max(span_by_anchor.get((anchor_row, 0), 1), r_idx - anchor_row + 1)
    specs: list[TableCellSpec] = []
    for r_idx, row in enumerate(padded):
        for c_idx, cell in enumerate(row):
            if c_idx == 0 and r_idx in vmerge_rows:
                continue
            row_span = span_by_anchor.get((r_idx, c_idx), 1)
            specs.append(
                TableCellSpec(
                    row=r_idx,
                    col=c_idx,
                    row_span=row_span,
                    col_span=1,
                    text=str(cell),
                    is_header=r_idx == 0,
                ),
            )
    return TableGrid(
        num_rows=len(padded),
        num_cols=num_cols,
        cells=tuple(specs),
        row_pages=tuple([1] * len(padded)),
        explicit_vmerge_only=True,
    )


def _parse_markdown_nodes(md_text: str) -> list[DOMNode]:
    """使用 ``markdown-it-py``（CommonMark + table）解析 Markdown 为 2D DOMNode 列表。"""
    tokens = _MD_PARSER.parse(md_text)
    nodes: list[DOMNode] = []
    counter = 0

    def _next_id() -> str:
        nonlocal counter
        counter += 1
        return f"raw-{counter}"

    idx = 0
    total = len(tokens)
    while idx < total:
        tok = tokens[idx]
        if tok.type == "heading_open":
            level = int(tok.tag[1]) if tok.tag and len(tok.tag) == 2 and tok.tag[1].isdigit() else 1
            heading_text = ""
            if idx + 1 < total and tokens[idx + 1].type == "inline":
                heading_text = tokens[idx + 1].content.strip()
            if heading_text:
                nodes.append(
                    DOMNode(
                        node_id=_next_id(),
                        parent_id=None,
                        kind="heading",
                        title=heading_text,
                        text="",
                        level=level,
                        layer=ContentLayer.BODY,
                        page_no=1,
                        bbox=[0, 0, 1000, 1000],
                        precision=BBoxPrecision.PAGE_ANCHOR,
                    ),
                )
            idx += 3
            continue

        if tok.type == "table_open":
            table_rows: list[list[str]] = []
            current_row: list[str] = []
            idx += 1
            while idx < total and tokens[idx].type != "table_close":
                sub = tokens[idx]
                if sub.type == "tr_open":
                    current_row = []
                elif sub.type in ("th_open", "td_open"):
                    cell_text = ""
                    if idx + 1 < total and tokens[idx + 1].type == "inline":
                        cell_text = " ".join(tokens[idx + 1].content.split())
                    current_row.append(cell_text)
                elif sub.type == "tr_close" and any(cell.strip() for cell in current_row):
                    table_rows.append(current_row)
                idx += 1
            grid = _grid_from_markdown_rows(table_rows)
            if grid is not None:
                table_text = "\n".join(" | ".join(row) for row in grid.to_expanded_rows())
                table_node = DOMNode(
                    node_id=_next_id(),
                    parent_id=None,
                    kind="table",
                    title="",
                    text=table_text,
                    level=0,
                    layer=ContentLayer.BODY,
                    page_no=1,
                    bbox=[0, 0, 1000, 1000],
                    precision=BBoxPrecision.PAGE_ANCHOR,
                    table_grid=grid,
                )
                nodes.append(table_node)
            idx += 1
            continue

        if tok.type == "paragraph_open":
            para_text = ""
            if idx + 1 < total and tokens[idx + 1].type == "inline":
                para_text = tokens[idx + 1].content.strip()
            if para_text:
                nodes.append(
                    DOMNode(
                        node_id=_next_id(),
                        parent_id=None,
                        kind="paragraph",
                        title="",
                        text=para_text,
                        level=0,
                        layer=ContentLayer.BODY,
                        page_no=1,
                        bbox=[0, 0, 1000, 1000],
                        precision=BBoxPrecision.PAGE_ANCHOR,
                    ),
                )
            idx += 3
            continue

        if tok.type in ("fence", "code_block"):
            code_text = tok.content.strip()
            if code_text:
                nodes.append(
                    DOMNode(
                        node_id=_next_id(),
                        parent_id=None,
                        kind="paragraph",
                        title="",
                        text=code_text,
                        level=0,
                        layer=ContentLayer.BODY,
                        page_no=1,
                        bbox=[0, 0, 1000, 1000],
                        precision=BBoxPrecision.PAGE_ANCHOR,
                    ),
                )
        idx += 1
    return nodes


def decode_text_or_markdown(raw_bytes: bytes, doc_format: DocumentFormat) -> UnifiedDOM:
    """按 UTF-8 / GB18030 解码 Markdown（markdown-it-py）或纯文本，保留分页与扫描页标记。"""
    decoded = convert_embedded_html_tables(decode_text_bytes(raw_bytes))
    raw_pages = decoded.split("---PAGE---")
    builder = _RawDOMBuilder(doc_format)
    for page_no, raw_page in enumerate(raw_pages, start=1):
        stripped = raw_page.strip()
        is_scan = any(marker.decode("ascii") in stripped for marker in _SCAN_PAGE_MARKERS)
        if is_scan:
            builder.add_page(DocumentPage(page_no=page_no, raw_text="", is_scan_page=True, visible_char_count=0))
            continue
        page_nodes = _parse_markdown_nodes(stripped) if doc_format == DocumentFormat.MARKDOWN and stripped else []
        for node in page_nodes:
            node.page_no = page_no
            builder.add_node(node)
        builder.add_page(DocumentPage(page_no=page_no, raw_text=stripped, is_scan_page=False, visible_char_count=_count_visible_chars(stripped)))
    return builder.build_dom()


# ---------------------------------------------------------------------------
# 图像解码（Pillow）
# ---------------------------------------------------------------------------


def decode_image(raw_bytes: bytes, doc_format: DocumentFormat, filename: str = "") -> UnifiedDOM:
    """使用 Pillow（含 ``ImageSequence.Iterator`` 与像素炸弹护栏）解码单/多页图像并执行 L2 探针。"""
    img_mime = _guess_image_mime(filename, raw_bytes)
    builder = _RawDOMBuilder(doc_format)
    try:
        with _open_pillow_image_bounded(raw_bytes) as img:
            frame_count = int(getattr(img, "n_frames", 1) or 1)
            preserve_original = frame_count == 1 and doc_format != DocumentFormat.TIFF
            for page_no, frame in enumerate(ImageSequence.Iterator(img), start=1):
                if preserve_original:
                    frame_bytes = raw_bytes
                    frame_mime = img_mime
                else:
                    frame_buf = io.BytesIO()
                    save_frame = frame if frame.mode in ("1", "L", "RGB") else frame.convert("RGB")
                    save_frame.save(frame_buf, format="PNG")
                    frame_bytes = frame_buf.getvalue()
                    frame_mime = "image/png"
                frame_w, frame_h = frame.size
                has_red_seal = False if frame.mode in ("1", "L") else probe_image_red_seal(frame_bytes)[0]
                skew_angle, needs_deskew = probe_image_skew_angle(frame_bytes)
                builder.add_page(
                    DocumentPage(
                        page_no=page_no,
                        raw_text="",
                        is_scan_page=True,
                        has_red_seal=has_red_seal,
                        visible_char_count=0,
                        image_bytes=frame_bytes,
                        image_mime_type=frame_mime,
                        width=int(frame_w),
                        height=int(frame_h),
                        skew_angle=skew_angle,
                        needs_deskew=needs_deskew,
                    ),
                )
            if builder.pages:
                return builder.build_dom(media_count=len(builder.pages))
    except CustomException:
        raise
    except Exception as exc:  # noqa: BLE001
        logger.debug("Pillow 图像解码回退至魔数页数估算: {}", exc)

    page_count = count_tiff_pages(raw_bytes) if doc_format == DocumentFormat.TIFF else 1
    for idx in range(1, page_count + 1):
        builder.add_page(
            DocumentPage(
                page_no=idx,
                raw_text="",
                is_scan_page=True,
                visible_char_count=0,
                image_bytes=raw_bytes if page_count == 1 else None,
                image_mime_type=img_mime,
            ),
        )
    return builder.build_dom(media_count=page_count)


def _pkg_version(dist_name: str, fallback: str = "builtin") -> str:
    """安全查询已安装 Python 分发包版本，未安装时返回回退标识。"""
    try:
        return importlib.metadata.version(dist_name)
    except importlib.metadata.PackageNotFoundError:
        return fallback


def resolve_decoder_provenance(doc_format: DocumentFormat) -> tuple[str, str]:
    """返回各文档格式对应真实解码工具名称与版本号（绝不伪造）。"""
    if doc_format == DocumentFormat.PDF:
        return (
            "pypdfium2+pdfplumber+pikepdf",
            f"pypdfium2={_pkg_version('pypdfium2')},pdfplumber={_pkg_version('pdfplumber')},pikepdf={_pkg_version('pikepdf')}",
        )
    if doc_format in _OFFICE_OXIDE_FORMATS:
        return ("office-oxide", _pkg_version("office-oxide"))
    if doc_format in _CALAMINE_FORMATS:
        return ("python-calamine", _pkg_version("python-calamine"))
    if doc_format == DocumentFormat.OFD:
        return ("ofd_xml", "builtin")
    if doc_format == DocumentFormat.HTML:
        return ("beautifulsoup4+lxml", f"bs4={_pkg_version('beautifulsoup4')},lxml={_pkg_version('lxml')}")
    if doc_format == DocumentFormat.CSV:
        return ("csv", "stdlib")
    if doc_format == DocumentFormat.MARKDOWN:
        return ("markdown-it-py", _pkg_version("markdown-it-py"))
    if doc_format in _IMAGE_FORMATS:
        return ("pillow", _pkg_version("pillow"))
    return ("text", "stdlib")


def bind_document_ir_source(
    dom: UnifiedDOM,
    *,
    source: SourceRef,
    input_family: str,
) -> UnifiedDOM:
    """为原始 2D IR 绑定来源引用、输入族、解码器出处与基础指标，统一 ``document_ir/v1`` 契约。"""
    doc_format = dom.doc_format
    try:
        resolved_format = DocumentFormat(doc_format)
    except ValueError:
        resolved_format = DocumentFormat.TEXT
    tool_name, tool_ver = resolve_decoder_provenance(resolved_format)
    dom.decoder_tool = dom.decoder_tool or tool_name
    dom.decoder_version = dom.decoder_version or tool_ver
    dom.source = source
    dom.input_family = input_family
    dom.schema_version = "document_ir/v1"
    metrics: dict[str, Any] = dict(dom.metrics)
    metrics.update(
        {
            "input_bytes": len(source.raw_bytes),
            "page_count": len(dom.pages),
            "media_count": dom.media_count,
            "unique_asset_count": len(dom.assets),
            "doc_format": dom.doc_format,
            "decoder": {
                "tool": dom.decoder_tool,
                "version": dom.decoder_version,
                "format": dom.doc_format,
            },
        },
    )
    if dom.signature_metadata:
        metrics["signatures"] = [dict(item) for item in dom.signature_metadata]
    dom.metrics = metrics
    return dom


def decode_document(filename: str, raw_bytes: bytes, mime_type: str = "") -> UnifiedDOM:
    """按魔数与容器结构自动分发并解码多格式文档为统一 2D 原始 IR。"""
    if is_encrypted_ooxml_ole2(raw_bytes):
        raise CustomException(
            status_code=422,
            detail="ERR_DOC_ENCRYPTED: 检测到密码加密的 OOXML OLE2 容器文档，请先解除密码保护",
            custom_code=42202,
        )
    doc_format = detect_document_format(filename, raw_bytes, mime_type=mime_type)
    if doc_format == DocumentFormat.PDF:
        decoded = decode_pdf(raw_bytes)
    elif doc_format in _OFFICE_OXIDE_FORMATS:
        decoded = decode_office(raw_bytes, doc_format)
    elif doc_format in _CALAMINE_FORMATS:
        decoded = decode_spreadsheet(raw_bytes, doc_format)
    elif doc_format == DocumentFormat.OFD:
        decoded = decode_ofd(raw_bytes)
    elif doc_format == DocumentFormat.HTML:
        decoded = decode_html(raw_bytes)
    elif doc_format == DocumentFormat.CSV:
        decoded = decode_csv(raw_bytes)
    elif doc_format in _IMAGE_FORMATS:
        decoded = decode_image(raw_bytes, doc_format, filename=filename)
    else:
        decoded = decode_text_or_markdown(raw_bytes, doc_format)
    tool_name, tool_ver = resolve_decoder_provenance(doc_format)
    if not decoded.decoder_tool or not decoded.decoder_version:
        decoded.decoder_tool = decoded.decoder_tool or tool_name
        decoded.decoder_version = decoded.decoder_version or tool_ver
    return decoded


__all__ = [
    "DEFAULT_MAX_IMAGE_PIXELS",
    "DEFAULT_MAX_ZIP_COMPRESSION_RATIO",
    "DEFAULT_MAX_ZIP_ENTRIES",
    "DEFAULT_MAX_ZIP_UNCOMPRESSED_BYTES",
    "PDF_VECTOR_PATH_OOM_THRESHOLD",
    "SKEW_ANGLE_THRESHOLD_DEGREES",
    "BoundedZipReader",
    "DocumentFormat",
    "PDFPageSample",
    "PDFSampleResult",
    "bind_document_ir_source",
    "convert_embedded_html_tables",
    "count_tiff_pages",
    "decode_csv",
    "decode_document",
    "decode_html",
    "decode_image",
    "decode_ofd",
    "decode_office",
    "decode_pdf",
    "decode_spreadsheet",
    "decode_text_bytes",
    "decode_text_or_markdown",
    "detect_document_format",
    "extract_pdf_outline",
    "extract_pdf_page_text_and_bboxes",
    "is_encrypted_ooxml_ole2",
    "parse_html_table_to_rows",
    "probe_image_red_seal",
    "probe_image_skew_angle",
    "render_pdf_page_jpeg_aligned",
    "render_pdf_page_png",
    "resolve_decoder_provenance",
    "sample_pdf_pages",
    "slice_sub_pdf",
    "validate_zip_archive_bounded",
]
