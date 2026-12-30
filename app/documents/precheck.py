# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 18:12:00
# @Author  : yangyuexiong
# @File    : precheck.py
"""上传同步预检、魔数与容器壳套图识别、CMap 乱码探针及标签规格差异否决器。"""

import contextlib
import io
import re
import threading
import zipfile
import zlib
from pathlib import Path
from typing import Any

import pikepdf
import pypdfium2 as pdfium
from loguru import logger
from lxml import etree as lxml_etree
from PIL import Image
from python_calamine import CalamineWorkbook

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
    decode_office,
    detect_document_format,
    is_encrypted_ooxml_ole2,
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
        DocumentFormat.ODS,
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
_XML_UNSAFE_DECL_PATTERN = re.compile(rb"<!(?:DOCTYPE|ENTITY)\b", re.IGNORECASE)
_SHELL_MEDIA_EXTS: tuple[str, ...] = (".png", ".jpg", ".jpeg", ".bmp", ".tif", ".tiff", ".webp", ".gif", ".emf", ".wmf", ".jp2", ".jb2")
_WHITESPACE_PATTERN = re.compile(r"\s+")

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
    ("合", "分"),
    ("投", "退"),
    ("启", "停"),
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


def _stream_xml_visible_chars_bounded(
    member_stream: Any,
    *,
    remaining_chars: int,
    max_scan_bytes: int = 262_144,
) -> int:
    """流式扫描 XML 成员的可见字符数并校验 XXE/语法合法性，达到字符阈值后立即早停。"""
    head = member_stream.read(min(65_536, max_scan_bytes))
    if not head:
        return 0
    if _XML_UNSAFE_DECL_PATTERN.search(head):
        raise CustomException(
            status_code=422,
            detail="ERR_UNSAFE_XML: 压缩包 XML 包含禁止的 DOCTYPE 或实体声明",
            custom_code=42204,
        )

    # 尝试直接流式解析：若成员完整落入首个窗口则一次校验；否则按 iterparse 在达到 visible_chars 后早停
    rest = member_stream.read(max(0, max_scan_bytes - len(head)))
    buf = head + rest
    more = member_stream.read(1)
    if not more:
        root = _parse_xml_safe(buf)
        text_content = "".join(root.itertext())
        return len(_WHITESPACE_PATTERN.sub("", text_content))

    # 超大 XML（>256KB）：流式 iterparse 只解析到满足 visible_chars >= remaining_chars 即早停
    class _PrefixChainStream(io.RawIOBase):
        def __init__(self, prefix: bytes, inner: Any) -> None:
            self._prefix = memoryview(prefix)
            self._pos = 0
            self._inner = inner

        def readable(self) -> bool:
            return True

        def read(self, size: int = -1) -> bytes:
            if self._pos < len(self._prefix):
                if size < 0:
                    chunk = bytes(self._prefix[self._pos :])
                    self._pos = len(self._prefix)
                    return chunk + bytes(self._inner.read())
                end = min(len(self._prefix), self._pos + size)
                chunk = bytes(self._prefix[self._pos : end])
                self._pos = end
                return chunk
            return bytes(self._inner.read(size))

    chained = _PrefixChainStream(buf + more, member_stream)
    counted = 0
    for _event, elem in lxml_etree.iterparse(
        chained,
        events=("end",),
        resolve_entities=False,
        no_network=True,
        huge_tree=False,
    ):
        if elem.text:
            counted += len(_WHITESPACE_PATTERN.sub("", elem.text))
        if elem.tail:
            counted += len(_WHITESPACE_PATTERN.sub("", elem.tail))
        elem.clear()
        if counted >= remaining_chars:
            return counted
    return counted


def _check_shell_scan_container(
    raw_bytes: bytes,
    doc_format: DocumentFormat,
    has_vision: bool,
) -> None:
    """流式有界检测 DOCX/PPTX/OFD 结构完整性、XXE 与壳套图扫描文档（达到 30 可见字即早停）。"""
    if doc_format not in _SHELL_SCAN_FORMATS:
        return
    media_count = 0
    visible_chars = 0
    try:
        with zipfile.ZipFile(io.BytesIO(raw_bytes), "r") as zf:
            infos = zf.infolist()
            lower_to_info: dict[str, zipfile.ZipInfo] = {}
            xml_candidates: list[zipfile.ZipInfo] = []
            for info in infos:
                if info.is_dir():
                    continue
                norm_name = info.filename.replace("\\", "/")
                lower_name = norm_name.lower()
                lower_to_info[lower_name] = info
                if any(seg in lower_name for seg in ("/media/", "/res/")) and lower_name.endswith(_SHELL_MEDIA_EXTS):
                    media_count += 1
                elif lower_name.endswith(".xml"):
                    xml_candidates.append(info)

            if doc_format == DocumentFormat.DOCX:
                doc_xml = lower_to_info.get("word/document.xml")
                if doc_xml is None:
                    raise CustomException(
                        status_code=422,
                        detail="ERR_BAD_ZIP: DOCX 缺少核心 word/document.xml 结构",
                        custom_code=42204,
                    )
                ordered_xml = [doc_xml] + [
                    info for info in xml_candidates if info.filename != doc_xml.filename and info.filename.replace("\\", "/").lower().startswith("word/")
                ]
            elif doc_format == DocumentFormat.PPTX:
                slide_xmls = [info for info in xml_candidates if info.filename.replace("\\", "/").lower().startswith("ppt/slides/slide")]
                pres_xml = lower_to_info.get("ppt/presentation.xml")
                if not slide_xmls and pres_xml is None:
                    raise CustomException(
                        status_code=422,
                        detail="ERR_BAD_ZIP: PPTX 缺少核心幻灯片结构",
                        custom_code=42204,
                    )
                ordered_xml = slide_xmls + ([pres_xml] if pres_xml is not None else [])
            else:
                ofd_xml = lower_to_info.get("ofd.xml")
                if ofd_xml is None:
                    raise CustomException(
                        status_code=422,
                        detail="ERR_BAD_ZIP: OFD 缺少核心 OFD.xml 入口",
                        custom_code=42204,
                    )
                content_xmls = [info for info in xml_candidates if info.filename.replace("\\", "/").lower().endswith("content.xml")]
                ordered_xml = [ofd_xml, *content_xmls]

            for info in ordered_xml:
                need_more_chars = visible_chars < _SHELL_SCAN_MIN_CHARS
                is_primary_entry = (doc_format == DocumentFormat.DOCX and info.filename.replace("\\", "/").lower() == "word/document.xml") or (
                    doc_format == DocumentFormat.OFD and info.filename.replace("\\", "/").lower() == "ofd.xml"
                )
                if not need_more_chars and not is_primary_entry:
                    break
                with zf.open(info, "r") as member:
                    if is_primary_entry and doc_format == DocumentFormat.OFD:
                        # 校验 OFD.xml 合法性，不将元数据节点计入正文可见字
                        _stream_xml_visible_chars_bounded(member, remaining_chars=_SHELL_SCAN_MIN_CHARS)
                    else:
                        visible_chars += _stream_xml_visible_chars_bounded(
                            member,
                            remaining_chars=max(1, _SHELL_SCAN_MIN_CHARS - visible_chars),
                        )
    except CustomException:
        raise
    except Exception as exc:
        raise CustomException(
            status_code=422,
            detail="ERR_BAD_ZIP: Office/OFD 容器内部结构损坏或包含非法 XML 声明",
            custom_code=42204,
        ) from exc

    if visible_chars < _SHELL_SCAN_MIN_CHARS and media_count > 0 and not has_vision:
        raise CustomException(
            status_code=422,
            detail=(
                f"ERR_NO_VISION_PROVIDER: 检测到 {doc_format.value.upper()} 壳套图扫描文档"
                f"（可见正文 {visible_chars} 字、内嵌图片 {media_count} 张），且未配置可用视觉解析服务"
            ),
            custom_code=42201,
        )


def _check_ole2_document(
    raw_bytes: bytes,
    doc_format: DocumentFormat,
    has_vision: bool,
) -> None:
    """校验传统 OLE2 Office（DOC/XLS/PPT）完整性、加密状态与壳套图扫描文档。"""
    if doc_format not in _OLE2_FORMATS:
        return
    try:
        decoded = decode_office(raw_bytes, doc_format)
    except CustomException:
        raise
    except Exception as exc:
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


def _check_spreadsheet_container(raw_bytes: bytes, doc_format: DocumentFormat) -> None:
    """轻量校验 XLSB/ODS 电子表格工作簿结构完整性（仅打开工作簿与首表句柄，避免全表物化）。"""
    workbook: Any | None = None
    try:
        workbook = CalamineWorkbook.from_filelike(io.BytesIO(raw_bytes))
        sheet_names = list(workbook.sheet_names)
        if sheet_names:
            workbook.get_sheet_by_name(sheet_names[0])
    except CustomException:
        raise
    except Exception as exc:
        raise CustomException(
            status_code=422,
            detail=f"ERR_BAD_SPREADSHEET: {doc_format.value.upper()} 工作簿内部结构损坏或记录越界",
            custom_code=42204,
        ) from exc
    finally:
        if workbook is not None:
            with contextlib.suppress(Exception):
                workbook.close()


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
        if doc_format in (DocumentFormat.XLSB, DocumentFormat.ODS):
            _check_spreadsheet_container(raw_bytes, doc_format)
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
                    _pike_body, pike_invisible, _has_img, _vec_cnt, _line_ops = _inspect_pikepdf_page_stream(
                        pike_doc.pages[idx],
                        decode_visible_text=False,
                    )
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


def _file_has_ole2_encryption_markers(file_path: Path, *, chunk_size: int = 262_144) -> bool:
    """以固定窗口流式扫描 OLE2 文件中 OOXML 加密目录流名称标记，避免 OLE2 全量解析与内存驻留。"""
    markers = ("EncryptionInfo".encode("utf-16-le"), "EncryptedPackage".encode("utf-16-le"))
    overlap = max(len(marker) for marker in markers)
    tail = b""
    with file_path.open("rb") as handle:
        while True:
            chunk = handle.read(chunk_size)
            if not chunk:
                return False
            window = tail + chunk
            if all(marker in window for marker in markers):
                return True
            tail = window[-overlap:] if len(window) >= overlap else window


def _precheck_ole2_file_bounded(
    file_path: Path,
    *,
    doc_format: DocumentFormat,
    has_vision: bool = False,
) -> None:
    """基于文件路径流式检查 OLE2 复合文档加密标记、完整性、损坏与壳套图扫描件。"""
    if _file_has_ole2_encryption_markers(file_path):
        raise CustomException(
            status_code=422,
            detail=f"ERR_ENCRYPTED_DOCUMENT: 检测到加密 {doc_format.value.upper()} 文档，请先解除密码保护",
            custom_code=42202,
        )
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

    if is_encrypted_ooxml_ole2(header_sample) or (
        header_sample.startswith(b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1") and _file_has_ole2_encryption_markers(file_path)
    ):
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


def _build_gb2312_l1_table() -> bytes:
    """预构建 65,536 字节 BMP 查表，用于 O(1) 判定 GB2312 一级常用字（3,755 字）。"""
    table = bytearray(65536)
    for lead in range(0xB0, 0xD8):
        max_trail = 0xF9 if lead == 0xD7 else 0xFE
        for trail in range(0xA1, max_trail + 1):
            try:
                ch = bytes((lead, trail)).decode("gb2312")
            except UnicodeDecodeError:
                continue
            if len(ch) == 1:
                code = ord(ch)
                if code < 65536:
                    table[code] = 1
    return bytes(table)


_GB2312_L1_TABLE: bytes = _build_gb2312_l1_table()


def probe_text_garbled(text: str) -> tuple[bool, float, float]:
    """执行中文 CMap 乱码探针检测。

    统计坏字符（``U+FFFD``、PUA 私用区 ``U+E000..U+F8FF`` 及 ``(cid:...)``）占比，
    并对中文为主的文本计算 GB2312 一级常用字覆盖率。

    Args:
        text: 待检测的页面或段落文本。

    Returns:
        三元组 ``(is_garbled, bad_char_ratio, cjk_coverage)``。
    """
    stripped = _WHITESPACE_PATTERN.sub("", text)
    if not stripped:
        return False, 0.0, 1.0

    if "(cid:" in stripped:
        cid_count = len(_CID_PATTERN.findall(stripped))
        without_cid = _CID_PATTERN.sub("", stripped)
    else:
        cid_count = 0
        without_cid = stripped

    bad_char_count = cid_count
    cjk_count = 0
    common_cjk_count = 0
    gb2312_table = _GB2312_L1_TABLE

    for ch in without_cid:
        code = ord(ch)
        if code == 0xFFFD or 0xE000 <= code <= 0xF8FF:
            bad_char_count += 1
        elif 0x4E00 <= code <= 0x9FFF:
            cjk_count += 1
            common_cjk_count += gb2312_table[code]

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
    "probe_text_garbled",
    "spec_diff_veto",
]
