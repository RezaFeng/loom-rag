# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 18:12:00
# @Author  : yangyuexiong
# @File    : precheck.py
"""上传同步预检、魔数与容器壳套图识别、CMap 乱码探针及标签规格差异否决器。"""

import re
import struct
import threading
import xml.etree.ElementTree as ET
import zipfile
import zlib
from pathlib import Path
from typing import Any

import olefile
import pikepdf
import pypdfium2 as pdfium
from loguru import logger
from PIL import Image

from app.core.custom_exception import CustomException
from app.documents.decoders import (
    DEFAULT_MAX_IMAGE_PIXELS,
    DEFAULT_MAX_ZIP_COMPRESSION_RATIO,
    DEFAULT_MAX_ZIP_ENTRIES,
    DEFAULT_MAX_ZIP_UNCOMPRESSED_BYTES,
    DocumentFormat,
    _check_zip_member_path_safe,
    _inspect_pikepdf_page_stream,
    _open_pillow_image_bounded,
    _parse_xml_safe,
    _strip_invisible_lines_from_visible,
    count_tiff_pages,
    decode_doc,
    decode_docx,
    decode_ofd,
    decode_ppt,
    decode_pptx,
    decode_xls,
    decode_xlsb,
    detect_document_format,
    is_encrypted_ooxml_ole2,
    probe_image_red_seal,
    probe_image_skew_angle,
    sample_pdf_pages,
    validate_zip_archive_bounded,
)

_IMAGE_FORMATS: frozenset[DocumentFormat] = frozenset(
    {
        DocumentFormat.PNG,
        DocumentFormat.JPEG,
        DocumentFormat.TIFF,
        DocumentFormat.GIF,
        DocumentFormat.WEBP,
    },
)
_OLE2_FORMATS: frozenset[DocumentFormat] = frozenset(
    {
        DocumentFormat.DOC,
        DocumentFormat.XLS,
        DocumentFormat.PPT,
    },
)
_ZIP_CONTAINER_FORMATS: frozenset[DocumentFormat] = frozenset(
    {
        DocumentFormat.DOCX,
        DocumentFormat.XLSX,
        DocumentFormat.XLSB,
        DocumentFormat.PPTX,
        DocumentFormat.OFD,
        DocumentFormat.ZIP,
    },
)
_SHELL_SCAN_FORMATS: frozenset[DocumentFormat] = frozenset(
    {
        DocumentFormat.DOCX,
        DocumentFormat.PPTX,
        DocumentFormat.OFD,
    },
)
_SHELL_SCAN_MIN_CHARS = 30
_PDF_PRECHECK_MAX_SAMPLES = 16

_SCAN_PAGE_MARKERS: tuple[bytes, ...] = (
    b"---SCAN_PAGE---",
    b"<!--SCAN_PAGE-->",
    b"[SCAN_PAGE]",
)
_CID_PATTERN = re.compile(r"\(cid:\d+\)")

_SPEC_ASCII_UNITS: tuple[str, ...] = (
    "mva",
    "kva",
    "mpa",
    "kpa",
    "ghz",
    "mhz",
    "khz",
    "kwh",
    "mwh",
    "mah",
    "rpm",
    "bar",
    "tb",
    "gb",
    "mb",
    "kb",
    "gw",
    "mw",
    "kw",
    "kv",
    "mv",
    "ka",
    "ma",
    "pa",
    "km",
    "mm",
    "cm",
    "μm",
    "µm",
    "um",
    "nm",
    "hz",
    "°c",
    "db",
    "kg",
    "mg",
    "ml",
    "ms",
    "μs",
    "µs",
    "us",
    "ns",
    "wh",
    "va",
    "ah",
    "w",
    "v",
    "a",
    "m",
    "g",
    "l",
    "s",
)
_SPEC_NON_ASCII_UNITS: tuple[str, ...] = (
    "摄氏度",
    "千伏",
    "兆瓦",
    "千瓦",
    "兆帕",
    "千帕",
    "毫米",
    "厘米",
    "千米",
    "微米",
    "纳米",
    "千克",
    "毫克",
    "毫升",
    "毫秒",
    "米",
    "℃",
    "%",
)
_SPEC_UNIT_PATTERN = re.compile(
    r"(?P<num>\d+(?:\.\d+)?)\s*(?P<unit>(?:"
    + "|".join(re.escape(unit) for unit in _SPEC_ASCII_UNITS)
    + r")(?![A-Za-z])|"
    + "|".join(re.escape(unit) for unit in _SPEC_NON_ASCII_UNITS)
    + r")",
    re.IGNORECASE,
)
_VERSION_OR_UNIT_PATTERN = re.compile(
    r"(?:#\s*(?P<hash_num>\d+)|(?P<num_hash>\d+)\s*#|(?<![A-Za-z0-9])v(?P<ver>\d+(?:\.\d+)*)(?![A-Za-z0-9]))",
    re.IGNORECASE,
)
_ANTONYM_PAIRS: tuple[tuple[str, str], ...] = (
    ("高", "低"),
    ("内", "外"),
    ("主", "备"),
    ("正", "反"),
    ("上", "下"),
    ("进", "出"),
    ("开", "合"),
    ("送", "停"),
    ("冷", "热"),
)


def _validate_zip_container(
    raw_bytes: bytes,
    *,
    max_uncompressed_bytes: int = DEFAULT_MAX_ZIP_UNCOMPRESSED_BYTES,
    max_compression_ratio: float = DEFAULT_MAX_ZIP_COMPRESSION_RATIO,
    max_entries: int = DEFAULT_MAX_ZIP_ENTRIES,
) -> None:
    """校验 ZIP 容器完整性、路径穿越、加密条目及流式有界解压上限。"""
    try:
        validate_zip_archive_bounded(
            raw_bytes,
            max_uncompressed_bytes=max_uncompressed_bytes,
            max_compression_ratio=max_compression_ratio,
            max_entries=max_entries,
            check_zip_slip=True,
        )
    except (zipfile.BadZipFile, zlib.error) as exc:
        raise CustomException(
            status_code=422,
            detail="ERR_BAD_ZIP: 压缩包或 Office/OFD 文件损坏，无法解压",
            custom_code=42204,
        ) from exc


def _check_shell_scan_container(
    raw_bytes: bytes,
    doc_format: DocumentFormat,
    has_vision: bool,
) -> None:
    """检测 DOCX/PPTX/OFD 壳套图扫描文档（正文少于 30 字符且含内嵌媒体图片）。"""
    try:
        if doc_format == DocumentFormat.DOCX:
            decoded = decode_docx(raw_bytes)
        elif doc_format == DocumentFormat.PPTX:
            decoded = decode_pptx(raw_bytes)
        elif doc_format == DocumentFormat.OFD:
            decoded = decode_ofd(raw_bytes)
        else:
            return
    except (zipfile.BadZipFile, ET.ParseError, ValueError) as exc:
        raise CustomException(
            status_code=422,
            detail="ERR_BAD_ZIP: Office/OFD 容器内部结构损坏或包含非法 XML 声明",
            custom_code=42204,
        ) from exc

    visible_chars = len(re.sub(r"\s+", "", decoded.full_text))
    if visible_chars < _SHELL_SCAN_MIN_CHARS and decoded.media_count > 0 and not has_vision:
        raise CustomException(
            status_code=422,
            detail=(
                f"ERR_NO_VISION_PROVIDER: 检测到 {doc_format.value.upper()} 壳套图扫描文档"
                f"（可见正文 {visible_chars} 字、内嵌图片 {decoded.media_count} 张），且未配置可用视觉解析服务"
            ),
            custom_code=42201,
        )


def _check_ole2_document(
    raw_bytes: bytes,
    doc_format: DocumentFormat,
    has_vision: bool,
) -> None:
    """校验传统 OLE2 Office（DOC/XLS/PPT）完整性、加密状态与壳套图扫描文档。"""
    try:
        if doc_format == DocumentFormat.DOC:
            decoded = decode_doc(raw_bytes)
        elif doc_format == DocumentFormat.XLS:
            decoded = decode_xls(raw_bytes)
        elif doc_format == DocumentFormat.PPT:
            decoded = decode_ppt(raw_bytes)
        else:
            return
    except (ValueError, struct.error) as exc:
        raise CustomException(
            status_code=422,
            detail=f"ERR_BAD_OLE2: {doc_format.value.upper()} OLE2 复合文档结构损坏或流解析失败",
            custom_code=42204,
        ) from exc

    if decoded.is_encrypted:
        raise CustomException(
            status_code=422,
            detail=f"ERR_ENCRYPTED_DOCUMENT: 检测到加密 {doc_format.value.upper()} 文档，请先解除密码保护",
            custom_code=42202,
        )

    if doc_format in (DocumentFormat.DOC, DocumentFormat.PPT):
        visible_chars = len(re.sub(r"\s+", "", decoded.full_text))
        if visible_chars < _SHELL_SCAN_MIN_CHARS and decoded.media_count > 0 and not has_vision:
            raise CustomException(
                status_code=422,
                detail=(
                    f"ERR_NO_VISION_PROVIDER: 检测到 {doc_format.value.upper()} 壳套图扫描文档"
                    f"（可见正文 {visible_chars} 字、内嵌图片 {decoded.media_count} 张），且未配置可用视觉解析服务"
                ),
                custom_code=42201,
            )


def _check_xlsb_container(raw_bytes: bytes) -> None:
    """校验 XLSB BIFF12 二进制工作簿结构完整性。"""
    try:
        decode_xlsb(raw_bytes)
    except (zipfile.BadZipFile, ET.ParseError, ValueError, struct.error) as exc:
        raise CustomException(
            status_code=422,
            detail="ERR_BAD_XLSB: XLSB BIFF12 工作簿内部结构损坏或记录越界",
            custom_code=42204,
        ) from exc


def _has_scan_marker(raw_bytes: bytes) -> bool:
    """检查字节流中是否包含显式扫描页标记。"""
    return any(marker in raw_bytes for marker in _SCAN_PAGE_MARKERS)


def precheck_upload(
    raw_bytes: bytes,
    mime_type: str,
    max_upload_bytes: int,
    vision_providers: list[str],
    vision_policy: str = "strict",
    filename: str = "",
    *,
    max_zip_uncompressed_bytes: int = DEFAULT_MAX_ZIP_UNCOMPRESSED_BYTES,
    max_zip_compression_ratio: float = DEFAULT_MAX_ZIP_COMPRESSION_RATIO,
    max_zip_entries: int = DEFAULT_MAX_ZIP_ENTRIES,
) -> list[dict[str, Any]]:
    """执行上传入口同步预检（空文件、超限、魔数与容器安全、加密、纯扫描件、壳套图与混合扫描页）。

    Args:
        raw_bytes: 上传文件原始字节流。
        mime_type: 文件 MIME 类型。
        max_upload_bytes: 允许的最大文件字节数。
        vision_providers: 当前可用的外部视觉解析提供方列表。
        vision_policy: 混合扫描页策略（``strict`` 或 ``allow_partial``）。
        filename: 可选原始文件名，用于辅助格式识别。
        max_zip_uncompressed_bytes: ZIP 容器允许的累计最大解压字节数（默认 50MB）。
        max_zip_compression_ratio: ZIP 单条目允许的最大压缩比（默认 100.0）。
        max_zip_entries: ZIP 容器允许的最大条目数（默认 2000）。

    Returns:
        非阻断性告警列表（例如 ``allow_partial`` 策略下的扫描页跳过告警）。

    Raises:
        CustomException: 当文件为空、超限、加密、损坏、缺少视觉服务或存在 Zip Slip / Zip 炸弹时抛出。
    """
    if not raw_bytes:
        raise CustomException(
            status_code=400,
            detail="上传文件不能为空",
            custom_code=40030,
        )

    if len(raw_bytes) > max_upload_bytes:
        raise CustomException(
            status_code=413,
            detail=f"上传文件大小 {len(raw_bytes)} 字节超出上限 {max_upload_bytes} 字节",
            custom_code=41301,
        )

    if is_encrypted_ooxml_ole2(raw_bytes):
        raise CustomException(
            status_code=422,
            detail="ERR_DOC_ENCRYPTED: 检测到密码加密的 OOXML OLE2 容器文档，请先解除密码保护",
            custom_code=42202,
        )

    normalized_mime = mime_type.lower().strip()
    has_vision = len(vision_providers) > 0
    warnings: list[dict[str, Any]] = []
    doc_format = detect_document_format(filename, raw_bytes, mime_type=normalized_mime)

    if doc_format in _IMAGE_FORMATS:
        try:
            with _open_pillow_image_bounded(raw_bytes):
                pass
        except CustomException:
            raise
        except Exception as exc:  # noqa: BLE001
            logger.debug("图像预检 Pillow 边界探查跳过非标准测试图像: {}", exc)
        if not has_vision:
            if doc_format == DocumentFormat.TIFF:
                tiff_pages = count_tiff_pages(raw_bytes)
                detail = f"ERR_NO_VISION_PROVIDER: 未配置可用视觉解析服务，无法解析 {tiff_pages} 页 TIFF 图像文档"
            else:
                detail = "ERR_NO_VISION_PROVIDER: 未配置可用视觉解析服务，无法解析纯图片文档"
            raise CustomException(
                status_code=422,
                detail=detail,
                custom_code=42201,
            )
        return warnings

    if doc_format == DocumentFormat.PDF:
        sample = sample_pdf_pages(raw_bytes, max_samples=_PDF_PRECHECK_MAX_SAMPLES)
        if sample.is_encrypted:
            raise CustomException(
                status_code=422,
                detail="ERR_ENCRYPTED_DOCUMENT: 检测到加密 PDF 文档，请先解除密码保护",
                custom_code=42202,
            )

        if sample.digital_pages == 0 and not has_vision:
            raise CustomException(
                status_code=422,
                detail="ERR_NO_VISION_PROVIDER: 检测到纯扫描 PDF 且未配置可用视觉解析服务",
                custom_code=42201,
            )

        if sample.digital_pages > 0 and sample.scan_pages > 0 and not has_vision:
            if vision_policy == "allow_partial":
                warnings.append(
                    {
                        "code": "PARTIAL_VISION_SKIPPED",
                        "message": "文档包含扫描页，已按 allow_partial 策略跳过扫描页并放行数字页",
                        "total_pages": sample.total_pages,
                        "sampled_pages": len(sample.sampled_pages),
                        "scan_pages": sample.scan_pages,
                    },
                )
            else:
                raise CustomException(
                    status_code=422,
                    detail="ERR_PARTIAL_VISION_REQUIRED: 混合 PDF 包含扫描页，请配置视觉服务或显式指定 allow_partial",
                    custom_code=42205,
                )
        return warnings

    if doc_format in _OLE2_FORMATS:
        _check_ole2_document(raw_bytes, doc_format, has_vision)
        return warnings

    if doc_format in _ZIP_CONTAINER_FORMATS:
        _validate_zip_container(
            raw_bytes,
            max_uncompressed_bytes=max_zip_uncompressed_bytes,
            max_compression_ratio=max_zip_compression_ratio,
            max_entries=max_zip_entries,
        )
        if doc_format == DocumentFormat.XLSB:
            _check_xlsb_container(raw_bytes)
        elif doc_format in _SHELL_SCAN_FORMATS:
            _check_shell_scan_container(raw_bytes, doc_format, has_vision)
        return warnings

    if _has_scan_marker(raw_bytes) and not has_vision:
        if vision_policy == "allow_partial":
            warnings.append(
                {
                    "code": "PARTIAL_VISION_SKIPPED",
                    "message": "文档包含扫描页标记，已按 allow_partial 策略跳过扫描页",
                },
            )
        else:
            raise CustomException(
                status_code=422,
                detail="ERR_PARTIAL_VISION_REQUIRED: 文档包含扫描页，请配置视觉服务或显式指定 allow_partial",
                custom_code=42205,
            )

    return warnings


def _file_has_scan_marker(file_path: Path, *, chunk_size: int = 262_144) -> bool:
    """以固定窗口流式扫描文件中的显式扫描页标记，避免将大文本文件整份载入内存。"""
    overlap = max(len(marker) for marker in _SCAN_PAGE_MARKERS)
    tail = b""
    with file_path.open("rb") as handle:
        while True:
            chunk = handle.read(chunk_size)
            if not chunk:
                return False
            window = tail + chunk
            if any(marker in window for marker in _SCAN_PAGE_MARKERS):
                return True
            tail = window[-overlap:] if len(window) >= overlap else window


def _precheck_pdf_file_bounded(
    file_path: Path,
    *,
    has_vision: bool,
    vision_policy: str,
) -> list[dict[str, Any]]:
    """基于文件路径直接采样预检 PDF（加密/纯扫描/混合扫描页），避免将 100 MiB PDF 整份读入内存。"""
    warnings: list[dict[str, Any]] = []
    try:
        with pikepdf.open(file_path) as pdf:
            if pdf.is_encrypted:
                raise CustomException(
                    status_code=422,
                    detail="ERR_ENCRYPTED_DOCUMENT: 检测到加密 PDF 文档，请先解除密码保护",
                    custom_code=42202,
                )
            total_pages = len(pdf.pages)
    except CustomException:
        raise
    except pikepdf.PasswordError as exc:
        raise CustomException(
            status_code=422,
            detail="ERR_ENCRYPTED_DOCUMENT: 检测到加密 PDF 文档，请先解除密码保护",
            custom_code=42202,
        ) from exc
    except Exception:  # noqa: BLE001
        with file_path.open("rb") as handle:
            head = handle.read(65_536)
        if b"/Encrypt" in head:
            raise CustomException(
                status_code=422,
                detail="ERR_ENCRYPTED_DOCUMENT: 检测到加密 PDF 文档，请先解除密码保护",
                custom_code=42202,
            ) from None
        if not has_vision:
            raise CustomException(
                status_code=422,
                detail="ERR_NO_VISION_PROVIDER: 检测到纯扫描或无法提取文字层的 PDF 且未配置可用视觉解析服务",
                custom_code=42201,
            ) from None
        return warnings

    if total_pages <= 0:
        if not has_vision:
            raise CustomException(
                status_code=422,
                detail="ERR_NO_VISION_PROVIDER: 检测到空页或纯扫描 PDF 且未配置可用视觉解析服务",
                custom_code=42201,
            )
        return warnings

    if total_pages <= _PDF_PRECHECK_MAX_SAMPLES:
        sampled_indices = list(range(total_pages))
    else:
        step = max(1, total_pages // _PDF_PRECHECK_MAX_SAMPLES)
        sampled_indices = list(range(0, total_pages, step))[:_PDF_PRECHECK_MAX_SAMPLES]

    digital_pages = 0
    scan_pages = 0
    pdf_doc = pdfium.PdfDocument(str(file_path))
    pike_doc: pikepdf.Pdf | None = None
    try:
        try:
            pike_doc = pikepdf.open(str(file_path))
        except Exception:  # noqa: BLE001
            pike_doc = None
        for idx in sampled_indices:
            page = pdf_doc[idx]
            textpage = page.get_textpage()
            try:
                text = textpage.get_text_range() or ""
            finally:
                textpage.close()
                page.close()
            if pike_doc is not None and idx < len(pike_doc.pages):
                try:
                    _pike_body, pike_invisible, _has_img, _vec_cnt = _inspect_pikepdf_page_stream(pike_doc.pages[idx])
                    if pike_invisible.strip():
                        text = _strip_invisible_lines_from_visible(text, pike_invisible)
                except Exception as exc:  # noqa: BLE001
                    logger.debug(f"PDF 预检剥离页面 {idx + 1} 不可见 OCR 文本失败，按 PDFium 原文本继续: {exc}")
            if len(re.sub(r"\s+", "", text)) >= 10:
                digital_pages += 1
            else:
                scan_pages += 1
    finally:
        if pike_doc is not None:
            pike_doc.close()
        pdf_doc.close()

    if digital_pages == 0 and not has_vision:
        raise CustomException(
            status_code=422,
            detail="ERR_NO_VISION_PROVIDER: 检测到纯扫描 PDF 且未配置可用视觉解析服务",
            custom_code=42201,
        )
    if digital_pages > 0 and scan_pages > 0 and not has_vision:
        if vision_policy == "allow_partial":
            warnings.append(
                {
                    "code": "PARTIAL_VISION_SKIPPED",
                    "message": "文档包含扫描页，已按 allow_partial 策略跳过扫描页并放行数字页",
                    "total_pages": total_pages,
                    "sampled_pages": len(sampled_indices),
                    "scan_pages": scan_pages,
                },
            )
        else:
            raise CustomException(
                status_code=422,
                detail="ERR_PARTIAL_VISION_REQUIRED: 混合 PDF 包含扫描页，请配置视觉服务或显式指定 allow_partial",
                custom_code=42205,
            )
    return warnings


def _precheck_zip_file_bounded(
    file_path: Path,
    *,
    doc_format: DocumentFormat,
    has_vision: bool,
    max_uncompressed_bytes: int,
    max_compression_ratio: float,
    max_entries: int,
) -> None:
    """基于文件路径流式校验 ZIP/Office/OFD 容器真实解压字节数、Zip Slip、XXE、加密条目与壳套图扫描件，零整包载入内存。"""
    total_declared = 0
    total_uncompressed = 0
    media_count = 0
    visible_chars = 0
    try:
        with zipfile.ZipFile(file_path, "r") as zf:
            infos = zf.infolist()
            if len(infos) > max_entries:
                raise CustomException(
                    status_code=422,
                    detail=f"ERR_ZIP_BOMB: 压缩包条目数 {len(infos)} 超过上限 {max_entries}",
                    custom_code=42204,
                )
            for info in infos:
                _check_zip_member_path_safe(info.filename)
                name = info.filename.replace("\\", "/")
                if info.flag_bits & 0x1:
                    raise CustomException(
                        status_code=422,
                        detail="ERR_ENCRYPTED_DOCUMENT: 检测到加密压缩包条目，请先解除密码保护",
                        custom_code=42202,
                    )
                if info.compress_size > 0 and (info.file_size / info.compress_size) > max_compression_ratio:
                    raise CustomException(
                        status_code=422,
                        detail="ERR_ZIP_BOMB: 检测到异常压缩比，疑似 ZIP 炸弹",
                        custom_code=42204,
                    )
                total_declared += max(0, int(info.file_size))
                if total_declared > max_uncompressed_bytes:
                    raise CustomException(
                        status_code=422,
                        detail=f"ERR_ZIP_BOMB: 压缩包解压后总大小超过上限 {max_uncompressed_bytes} 字节",
                        custom_code=42204,
                    )

                lower_name = name.lower()
                is_media = any(seg in lower_name for seg in ("/media/", "/res/")) and lower_name.endswith(
                    (".png", ".jpg", ".jpeg", ".bmp", ".tif", ".tiff", ".webp"),
                )
                if is_media:
                    media_count += 1

                if info.is_dir():
                    continue

                collect_xml = doc_format in _SHELL_SCAN_FORMATS and lower_name.endswith(".xml") and visible_chars < _SHELL_SCAN_MIN_CHARS
                xml_buf = bytearray()
                entry_actual_bytes = 0
                with zf.open(info, "r") as member:
                    while True:
                        chunk = member.read(65_536)
                        if not chunk:
                            break
                        entry_actual_bytes += len(chunk)
                        total_uncompressed += len(chunk)
                        if total_uncompressed > max_uncompressed_bytes:
                            raise CustomException(
                                status_code=422,
                                detail=f"ERR_ZIP_BOMB: 压缩包真实解压总大小超过上限 {max_uncompressed_bytes} 字节",
                                custom_code=42204,
                            )
                        if info.compress_size > 0 and (entry_actual_bytes / info.compress_size) > max_compression_ratio:
                            raise CustomException(
                                status_code=422,
                                detail="ERR_ZIP_BOMB: 压缩包真实解压压缩比异常，疑似伪造头部的 ZIP 炸弹",
                                custom_code=42204,
                            )
                        if collect_xml and len(xml_buf) < 262_144:
                            remain = 262_144 - len(xml_buf)
                            xml_buf.extend(chunk[:remain])

                if collect_xml and xml_buf:
                    try:
                        root = _parse_xml_safe(bytes(xml_buf))
                        text_content = "".join(root.itertext())
                        visible_chars += len(re.sub(r"\s+", "", text_content))
                    except ValueError as exc:
                        if "DOCTYPE" in str(exc) or "ENTITY" in str(exc):
                            raise CustomException(
                                status_code=422,
                                detail="ERR_UNSAFE_XML: 压缩包 XML 包含禁止的 DOCTYPE 或实体声明",
                                custom_code=42204,
                            ) from exc
    except CustomException:
        raise
    except (zipfile.BadZipFile, zlib.error, RuntimeError, OSError) as exc:
        raise CustomException(
            status_code=422,
            detail="ERR_BAD_ZIP: 压缩包或 Office/OFD 文件损坏，无法解压",
            custom_code=42204,
        ) from exc

    if doc_format in _SHELL_SCAN_FORMATS and visible_chars < _SHELL_SCAN_MIN_CHARS and media_count > 0 and not has_vision:
        raise CustomException(
            status_code=422,
            detail=(
                f"ERR_NO_VISION_PROVIDER: 检测到 {doc_format.value.upper()} 壳套图扫描文档"
                f"（可见正文 {visible_chars} 字、内嵌图片 {media_count} 张），且未配置可用视觉解析服务"
            ),
            custom_code=42201,
        )


_PILLOW_PIXEL_LIMIT_LOCK = threading.Lock()


def _precheck_image_file_bounded(
    file_path: Path,
    *,
    doc_format: DocumentFormat,
    has_vision: bool,
    max_pixels: int = DEFAULT_MAX_IMAGE_PIXELS,
) -> None:
    """基于文件路径直接检查图像像素炸弹边界与视觉依赖，避免整图读入内存。"""
    tiff_pages = 1
    with _PILLOW_PIXEL_LIMIT_LOCK:
        prev_limit = Image.MAX_IMAGE_PIXELS
        Image.MAX_IMAGE_PIXELS = max_pixels
        try:
            with Image.open(file_path) as img:
                width, height = img.size
                if width * height > max_pixels:
                    raise CustomException(
                        status_code=413,
                        detail=f"ERR_DOC_TOO_LARGE: 图像像素数 {width * height} 超出上限 {max_pixels}",
                        custom_code=41302,
                    )
                tiff_pages = int(getattr(img, "n_frames", 1) or 1)
        except CustomException:
            raise
        except Image.DecompressionBombError as exc:
            raise CustomException(
                status_code=413,
                detail=f"ERR_DOC_TOO_LARGE: 检测到图像解压炸弹（超过 {max_pixels} 像素上限）",
                custom_code=41302,
            ) from exc
        except Exception as exc:  # noqa: BLE001
            logger.debug("图像文件预检 Pillow 边界探查跳过非标准测试图像: {}", exc)
        finally:
            Image.MAX_IMAGE_PIXELS = prev_limit

    if not has_vision:
        if doc_format == DocumentFormat.TIFF:
            detail = f"ERR_NO_VISION_PROVIDER: 未配置可用视觉解析服务，无法解析 {tiff_pages} 页 TIFF 图像文档"
        else:
            detail = "ERR_NO_VISION_PROVIDER: 未配置可用视觉解析服务，无法解析纯图片文档"
        raise CustomException(
            status_code=422,
            detail=detail,
            custom_code=42201,
        )


def _precheck_ole2_file_bounded(
    file_path: Path,
    *,
    doc_format: DocumentFormat,
    has_vision: bool = False,
) -> None:
    """基于文件路径检查 OLE2 复合文档完整性、OOXML/传统 Office 加密标志与壳套图扫描件。"""
    try:
        with olefile.OleFileIO(str(file_path)) as ole:
            entries = ole.listdir()
            streams = {"/".join(entry).lower() for entry in entries}
            if "encryptioninfo" in streams or "encryptedpackage" in streams:
                raise CustomException(
                    status_code=422,
                    detail=f"ERR_ENCRYPTED_DOCUMENT: 检测到加密 {doc_format.value.upper()} 文档，请先解除密码保护",
                    custom_code=42202,
                )
            # 传统 Word (.doc): 检查 FibBase 偏移 10 字节处的 fEncrypted 标志位 (0x0100)
            for entry in entries:
                lower_path = "/".join(entry).lower()
                if lower_path == "worddocument":
                    with ole.openstream(entry) as stream:
                        fib_head = stream.read(32)
                    if len(fib_head) >= 12 and (struct.unpack_from("<H", fib_head, 10)[0] & 0x0100):
                        raise CustomException(
                            status_code=422,
                            detail=f"ERR_ENCRYPTED_DOCUMENT: 检测到加密 {doc_format.value.upper()} 文档，请先解除密码保护",
                            custom_code=42202,
                        )
                elif lower_path in ("workbook", "book"):
                    with ole.openstream(entry) as stream:
                        biff_head = stream.read(65_536)
                    offset = 0
                    while offset + 4 <= len(biff_head):
                        rec_id, rec_len = struct.unpack_from("<HH", biff_head, offset)
                        if rec_id == 0x002F:
                            raise CustomException(
                                status_code=422,
                                detail=f"ERR_ENCRYPTED_DOCUMENT: 检测到加密 {doc_format.value.upper()} 文档，请先解除密码保护",
                                custom_code=42202,
                            )
                        offset += 4 + rec_len
                        if rec_id == 0x000A:
                            break
    except CustomException:
        raise
    except Exception as exc:
        raise CustomException(
            status_code=422,
            detail=f"ERR_BAD_OLE2: {doc_format.value.upper()} OLE2 复合文档结构损坏或流解析失败",
            custom_code=42204,
        ) from exc

    if file_path.stat().st_size <= 16 * 1024 * 1024:
        _check_ole2_document(file_path.read_bytes(), doc_format, has_vision)


def precheck_upload_file(
    file_path: Path,
    *,
    byte_size: int,
    mime_type: str,
    max_upload_bytes: int,
    vision_providers: list[str],
    vision_policy: str = "strict",
    filename: str = "",
    max_zip_uncompressed_bytes: int = DEFAULT_MAX_ZIP_UNCOMPRESSED_BYTES,
    max_zip_compression_ratio: float = DEFAULT_MAX_ZIP_COMPRESSION_RATIO,
    max_zip_entries: int = DEFAULT_MAX_ZIP_ENTRIES,
) -> list[dict[str, Any]]:
    """对已流式落盘的临时文件执行 O(1) 内存有界预检（覆盖纯文本、PDF、ZIP/Office/OFD、OLE2 与图像）。"""
    if byte_size <= 0:
        raise CustomException(
            status_code=400,
            detail="上传文件不能为空",
            custom_code=40030,
        )

    if byte_size > max_upload_bytes:
        raise CustomException(
            status_code=413,
            detail=f"上传文件大小 {byte_size} 字节超出上限 {max_upload_bytes} 字节",
            custom_code=41301,
        )

    with file_path.open("rb") as handle:
        header_sample = handle.read(65_536)

    if is_encrypted_ooxml_ole2(header_sample):
        raise CustomException(
            status_code=422,
            detail="ERR_DOC_ENCRYPTED: 检测到密码加密的 OOXML OLE2 容器文档，请先解除密码保护",
            custom_code=42202,
        )

    normalized_mime = mime_type.lower().strip()
    has_vision = len(vision_providers) > 0
    doc_format = detect_document_format(filename, header_sample, mime_type=normalized_mime)

    if doc_format in _IMAGE_FORMATS:
        _precheck_image_file_bounded(file_path, doc_format=doc_format, has_vision=has_vision)
        return []

    if doc_format == DocumentFormat.PDF:
        return _precheck_pdf_file_bounded(file_path, has_vision=has_vision, vision_policy=vision_policy)

    if doc_format in _ZIP_CONTAINER_FORMATS:
        _precheck_zip_file_bounded(
            file_path,
            doc_format=doc_format,
            has_vision=has_vision,
            max_uncompressed_bytes=max_zip_uncompressed_bytes,
            max_compression_ratio=max_zip_compression_ratio,
            max_entries=max_zip_entries,
        )
        return []

    if doc_format in _OLE2_FORMATS:
        _precheck_ole2_file_bounded(file_path, doc_format=doc_format, has_vision=has_vision)
        return []

    warnings: list[dict[str, Any]] = []
    if _file_has_scan_marker(file_path) and not has_vision:
        if vision_policy == "allow_partial":
            warnings.append(
                {
                    "code": "PARTIAL_VISION_SKIPPED",
                    "message": "文档包含扫描页标记，已按 allow_partial 策略跳过扫描页",
                },
            )
        else:
            raise CustomException(
                status_code=422,
                detail="ERR_PARTIAL_VISION_REQUIRED: 文档包含扫描页，请配置视觉服务或显式指定 allow_partial",
                custom_code=42205,
            )
    return warnings


def _is_gb2312_level1_char(ch: str) -> bool:
    """判断单个汉字是否属于 GB2312 一级常用字（3,755 字）。"""
    try:
        encoded = ch.encode("gb2312")
    except UnicodeEncodeError:
        return False
    if len(encoded) != 2:
        return False
    lead, trail = encoded[0], encoded[1]
    if 0xB0 <= lead <= 0xD6:
        return True
    return lead == 0xD7 and trail <= 0xF9


def probe_text_garbled(text: str) -> tuple[bool, float, float]:
    """执行中文 CMap 乱码探针检测。

    统计坏字符（``U+FFFD``、PUA 私用区 ``U+E000..U+F8FF`` 及 ``(cid:...)``）占比，
    并对中文为主的文本计算 GB2312 一级常用字覆盖率。

    Args:
        text: 待检测的页面或段落文本。

    Returns:
        三元组 ``(is_garbled, bad_char_ratio, cjk_coverage)``。
    """
    stripped = re.sub(r"\s+", "", text)
    if not stripped:
        return False, 0.0, 1.0

    cid_matches = _CID_PATTERN.findall(stripped)
    cid_count = len(cid_matches)
    without_cid = _CID_PATTERN.sub("", stripped)

    bad_char_count = cid_count
    cjk_count = 0
    common_cjk_count = 0

    for ch in without_cid:
        code = ord(ch)
        if ch == "\ufffd" or 0xE000 <= code <= 0xF8FF:
            bad_char_count += 1
        elif 0x4E00 <= code <= 0x9FFF:
            cjk_count += 1
            if _is_gb2312_level1_char(ch):
                common_cjk_count += 1

    total_units = len(without_cid) + cid_count
    bad_char_ratio = round(bad_char_count / total_units, 4) if total_units > 0 else 0.0
    cjk_coverage = round(common_cjk_count / cjk_count, 4) if cjk_count >= 6 else 1.0

    is_garbled = bad_char_ratio >= 0.03 or (cjk_count >= 6 and cjk_coverage < 0.55)
    return is_garbled, bad_char_ratio, cjk_coverage


def spec_diff_veto(tag_a: str, tag_b: str) -> bool:
    """硬件否决规格、编号、版本或反义修饰词冲突的标签归并。

    当两个候选标签在数值量纲（如 ``16GB`` vs ``32GB``、``100ms`` vs ``500ms``）、
    版本或序号（如 ``v1`` vs ``v2``、``#1`` vs ``#2``）或通用方向反义词对
    （高/低、内/外、主/备、正/反、上/下、进/出）存在差异时，返回 ``True`` 强制拒绝合并。

    Args:
        tag_a: 候选标签 A。
        tag_b: 候选标签 B。

    Returns:
        冲突需要否决合并时返回 ``True``，否则返回 ``False``。
    """
    specs_a = {(m.group("num"), m.group("unit").lower()) for m in _SPEC_UNIT_PATTERN.finditer(tag_a)}
    specs_b = {(m.group("num"), m.group("unit").lower()) for m in _SPEC_UNIT_PATTERN.finditer(tag_b)}
    if (specs_a or specs_b) and specs_a != specs_b:
        return True

    units_a = {(m.group("hash_num") or m.group("num_hash") or f"v{m.group('ver')}") for m in _VERSION_OR_UNIT_PATTERN.finditer(tag_a)}
    units_b = {(m.group("hash_num") or m.group("num_hash") or f"v{m.group('ver')}") for m in _VERSION_OR_UNIT_PATTERN.finditer(tag_b)}
    if (units_a or units_b) and units_a != units_b:
        return True

    for left, right in _ANTONYM_PAIRS:
        a_has_left = left in tag_a and right not in tag_a
        a_has_right = right in tag_a and left not in tag_a
        b_has_left = left in tag_b and right not in tag_b
        b_has_right = right in tag_b and left not in tag_b
        if (a_has_left and b_has_right) or (a_has_right and b_has_left):
            return True

    return False


__all__ = [
    "precheck_upload",
    "precheck_upload_file",
    "probe_image_red_seal",
    "probe_image_skew_angle",
    "probe_text_garbled",
    "spec_diff_veto",
]
