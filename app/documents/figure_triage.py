# -*- coding: utf-8 -*-
# @Time    : 2026-12-25 22:02:00
# @Author  : yangyuexiong
# @File    : figure_triage.py
"""多模态插图/图表算力分级分诊器：CPU 几何与信息熵预筛、工程显著性评分、单文档预算规划与防幻觉提示词构建。"""

from __future__ import annotations

import contextlib
import io
import math
import re
import struct
from dataclasses import dataclass, replace
from enum import StrEnum
from typing import Any

import metafile_render
from metafile_render._native_points import get_native
from metafile_render.commands import Brush, DrawPathCommand
from metafile_render.gdi.playback import _Playback
from metafile_render.geometry import flatten_path
from metafile_render.parser import _handle_wmf_record, _play_emf, prepare_metafile
from metafile_render.records import iter_records
from metafile_render.render import encode_document, validate_encoder
from PIL import Image, ImageChops

from app.core.custom_exception import CustomException

DEFAULT_MAX_FIGURE_PIXELS = 64_000_000
DEFAULT_MIN_SIDE_PX = 48
DEFAULT_MIN_AREA_PX = 12_000
DEFAULT_CAPTIONED_MIN_AREA_PX = 4_000
DEFAULT_MAX_DIVIDER_ELONGATION = 14.0
DEFAULT_MAX_DIVIDER_THICKNESS_PX = 64
DEFAULT_MIN_SHANNON_ENTROPY = 1.25
DEFAULT_MIN_EDGE_DENSITY = 0.015
DEFAULT_REPEATED_LOGO_COUNT = 4
DEFAULT_REPEATED_LOGO_MAX_AREA_PX = 64_000

WEIGHT_ZERO_COST = 0
WEIGHT_OCR_ELEMENT = 1
WEIGHT_VLM_ELEMENT = 2

MAX_TOKENS_FORMULA = 256
MAX_TOKENS_OCR = 512
MAX_TOKENS_DIAGRAM = 512
MAX_TOKENS_PHOTO = 192

_THUMB_ANALYZE_MAX_SIDE = 256
_EDGE_GRADIENT_THRESHOLD = 28
_QUANT_4BIT_LUT: tuple[int, ...] = tuple((p >> 6) * 85 for p in range(256))

_WMF_PLACEABLE_MAGIC = b"\xd7\xcd\xc6\x9a"
_WMF_STD_HEADERS: tuple[bytes, ...] = (
    b"\x01\x00\t\x00",
    b"\x02\x00\t\x00",
)
_WMF_EMF_MIME_TYPES: frozenset[str] = frozenset(
    {
        "image/x-wmf",
        "image/wmf",
        "image/x-emf",
        "image/emf",
    }
)
_CLIPPER_SCALE = 1024
_UNSUPPORTED_WMF_OBJECT_RECORDS: frozenset[int] = frozenset(
    {
        0x00F7,  # META_CREATEPALETTE
        0x0142,  # META_DIBCREATEPATTERNBRUSH
        0x01F9,  # META_CREATEPATTERNBRUSH
        0x02FD,  # META_CREATEBITMAPINDIRECT
        0x06FE,  # META_CREATEBITMAP
        0x06FF,  # META_CREATEREGION
    }
)

_SVG_WIDTH_PATTERN = re.compile(r'\bwidth\s*=\s*["\']\s*(\d+(?:\.\d+)?)', re.IGNORECASE)
_SVG_HEIGHT_PATTERN = re.compile(r'\bheight\s*=\s*["\']\s*(\d+(?:\.\d+)?)', re.IGNORECASE)
_SVG_VIEWBOX_PATTERN = re.compile(
    r'\bviewBox\s*=\s*["\']\s*-?\d+(?:\.\d+)?[\s,]+-?\d+(?:\.\d+)?[\s,]+(\d+(?:\.\d+)?)[\s,]+(\d+(?:\.\d+)?)',
    re.IGNORECASE,
)

_EXPLICIT_CAPTION_PATTERN = re.compile(
    r"^(?:图|附图|插图|示意图|节点图|剖面图|平面图|立面图|流程图|接线图|大样图|Fig(?:ure)?\.?|Chart|Diagram)\s*"
    r"[0-9一二三四五六七八九十A-Za-z]+(?:[-.．_][0-9A-Za-z]+)*",
    re.IGNORECASE,
)
_IN_TEXT_REF_PATTERN = re.compile(
    r"(?:如图|见图|下图|上图|附图|参见图|详见图|图\s*\d+(?:[-.．]\d+)*\s*所示|Fig(?:ure)?\.?\s*\d+)",
    re.IGNORECASE,
)
_FORMULA_CUE_PATTERN = re.compile(
    r"(?:公式|计算式|方程式|表达式|式\s*[（(]\s*\d+|式中[:：])",
    re.IGNORECASE,
)
_DIAGRAM_CUE_PATTERN = re.compile(
    r"(?:示意图|剖面|立面|平面布置|布置图|大样|节点|接线图|单线图|原理图|流程图|工艺流程|架构图|拓扑|系统图|"
    r"曲线图|柱状图|折线图|饼图|趋势图|荷载|架体|立杆|剪刀撑|CAD|schematic|flowchart|diagram|chart)",
    re.IGNORECASE,
)
_OCR_TABLE_CUE_PATTERN = re.compile(
    r"(?:附表|清单|台账|配置单|参数表|汇总表|统计表|明细表|检测报告|试验报告|营业执照|资质|证书|批复|签字|盖章|铭牌)",
    re.IGNORECASE,
)
_PHOTO_CUE_PATTERN = re.compile(
    r"(?:现场照片|实景图|实物图|外观图|施工照片|现场实拍|航拍图|照片)",
    re.IGNORECASE,
)
_WHITESPACE_COLLAPSE_PATTERN = re.compile(r"\s+")
_SVG_TEXT_TAG_PATTERN = re.compile(r"<(?:text|tspan)\b[^>]*>(.*?)</(?:text|tspan)>", re.IGNORECASE | re.DOTALL)
_HTML_TAG_STRIP_PATTERN = re.compile(r"<[^>]+>")
_ATTACHMENT_FILENAME_PATTERN = re.compile(
    r"^[^\r\n/\\]{1,160}\.(?:pdf|docx?|xlsx?|xlsb|pptx?|ods|csv|txt|zip|rar|7z|png|jpe?g|tiff?|webp)$",
    re.IGNORECASE,
)
_PNG_SIG = b"\x89PNG\r\n\x1a\n"
_PNG_IEND = b"IEND\xaeB`\x82"
_EMF_MAX_RECORDS = 4_096
_EMF_REC_GDICOMMENT = 70
_EMF_REC_BITBLT = 76
_EMF_REC_STRETCHBLT = 77
_EMF_REC_STRETCHDIBITS = 81
_EMF_REC_EXTTEXTOUTA = 83
_EMF_REC_EXTTEXTOUTW = 84
_WMF_META_TEXTOUT = 0x0521
_WMF_META_EXTTEXTOUT = 0x0A32


class FigureTier(StrEnum):
    """插图与图表元素级算力分诊等级枚举。"""

    SKIP_DECORATIVE = "skip_decorative"
    ZERO_COST_XML = "zero_cost_xml"
    OCR_ONLY = "ocr_only"
    LAYOUT_FORMULA = "layout_formula"
    VLM_DIAGRAM = "vlm_diagram"
    PHOTO_CAPTION = "photo_caption"


@dataclass(frozen=True, slots=True)
class FigureMetrics:
    """基于纯 CPU 缩略图快速提取的图像几何与视觉复杂度特征。"""

    width: int
    height: int
    area: int
    aspect_ratio: float
    shannon_entropy: float
    color_ratio: float
    edge_density: float
    is_vector_metafile: bool = False


@dataclass(slots=True)
class FigureCandidate:
    """待执行算力分诊与预算规划的文档内嵌图形候选对象。"""

    asset_id: str
    sha256: str
    mime_type: str = "image/png"
    image_bytes: bytes = b""
    page_no: int = 1
    caption: str = ""
    surrounding_text: str = ""
    heading_path: str = ""
    in_furniture_layer: bool = False
    occurrence_count: int = 1
    native_chart_rows: list[list[str]] | None = None
    math_latex: str = ""


@dataclass(frozen=True, slots=True)
class FigureTriageDecision:
    """单个内嵌图形候选对象的算力路由与预算决策结果。"""

    asset_id: str
    tier: FigureTier
    preferred_provider: str
    salience_score: float
    reason: str
    qos_weight: int
    max_tokens: int
    budget_downgraded: bool = False


def _sniff_vector_metafile(image_bytes: bytes, mime_type: str) -> tuple[bool, int, int]:
    """检测图像是否为 EMF/WMF/SVG 矢量图元并尽力从文件头提取原始宽高。"""
    norm_mime = mime_type.lower().strip()
    is_emf_magic = len(image_bytes) >= 44 and image_bytes[:4] == b"\x01\x00\x00\x00" and image_bytes[40:44] == b" EMF"
    if is_emf_magic or "emf" in norm_mime:
        if len(image_bytes) >= 24 and image_bytes[:4] == b"\x01\x00\x00\x00":
            left, top, right, bottom = struct.unpack_from("<iiii", image_bytes, 8)
            w = right - left
            h = bottom - top
            if 0 < w <= 30_000 and 0 < h <= 30_000:
                return True, w, h
        return True, 0, 0

    is_wmf_magic = image_bytes.startswith(_WMF_PLACEABLE_MAGIC) or image_bytes.startswith(_WMF_STD_HEADERS)
    if is_wmf_magic or "wmf" in norm_mime:
        if len(image_bytes) >= 14 and image_bytes.startswith(_WMF_PLACEABLE_MAGIC):
            left, top, right, bottom = struct.unpack_from("<hhhh", image_bytes, 6)
            w = abs(right - left)
            h = abs(bottom - top)
            if 0 < w <= 30_000 and 0 < h <= 30_000:
                return True, w, h
        return True, 0, 0

    head_prefix = image_bytes[:1024].lstrip()
    is_svg = "svg" in norm_mime or head_prefix.startswith(b"<svg") or (head_prefix.startswith(b"<?xml") and b"<svg" in head_prefix)
    if is_svg:
        head_text = image_bytes[:4096].decode("utf-8", errors="ignore")
        vb_match = _SVG_VIEWBOX_PATTERN.search(head_text)
        if vb_match is not None:
            w = max(0, round(float(vb_match.group(1))))
            h = max(0, round(float(vb_match.group(2))))
            return True, w, h
        w_match = _SVG_WIDTH_PATTERN.search(head_text)
        h_match = _SVG_HEIGHT_PATTERN.search(head_text)
        if w_match is not None and h_match is not None:
            w = max(0, round(float(w_match.group(1))))
            h = max(0, round(float(h_match.group(1))))
            return True, w, h
        return True, 0, 0

    return False, 0, 0


def _join_adjacent_text(left: str, right: str) -> str:
    """将同行紧邻片段无缝拼接（英文词间补空格，中文直接相连）。"""
    if not left:
        return right
    if not right:
        return left
    prev_ch = left[-1]
    curr_ch = right[0]
    return f"{left} {right}" if prev_ch.isascii() and prev_ch.isalnum() and curr_ch.isascii() and curr_ch.isalnum() else f"{left}{right}"


def _join_vector_text_fragments(fragments: list[str]) -> str:
    """合并无坐标文本片段（如 SVG 标签）：去除相邻重复重影，中文直接拼接、英文保留空格。"""
    cleaned: list[str] = []
    for raw in fragments:
        item = _WHITESPACE_COLLAPSE_PATTERN.sub(" ", raw.replace("\x00", "")).strip()
        if not item:
            continue
        if cleaned and cleaned[-1] == item:
            continue
        cleaned.append(item)
    if not cleaned:
        return ""
    out = cleaned[0]
    for nxt in cleaned[1:]:
        out = _join_adjacent_text(out, nxt)
    return out.strip()


def _assemble_spatial_vector_text(
    runs: list[tuple[int, int, int, int, str]],
    *,
    metafile_width: int = 0,
) -> str:
    """按二维坐标 ``(left, top, right, bottom, text)`` 重排矢量图文字：同行紧邻拼接、同排分框 ``|`` 分隔、换行保行。"""
    normalized: list[tuple[int, int, int, int, str]] = []
    for left, top, right, bottom, raw in runs:
        txt = _WHITESPACE_COLLAPSE_PATTERN.sub(" ", raw.replace("\x00", "")).strip()
        if not txt:
            continue
        x0, x1 = (left, right) if right >= left else (right, left)
        y0, y1 = (top, bottom) if bottom >= top else (bottom, top)
        normalized.append((x0, y0, x1, y1, txt))
    if not normalized:
        return ""

    # 无有效空间框时退化为顺序去重拼接
    has_geometry = any((x1 > x0 or y1 > y0 or x0 != 0 or y0 != 0) for x0, y0, x1, y1, _t in normalized)
    if not has_geometry:
        return _join_vector_text_fragments([item[4] for item in normalized])

    normalized.sort(key=lambda item: (item[1], item[0]))
    rows: list[list[tuple[int, int, int, int, str]]] = []
    for item in normalized:
        x0, y0, x1, y1, txt = item
        item_h = max(10, y1 - y0)
        item_cy = (y0 + y1) * 0.5
        placed = False
        for row in rows:
            # 去除同一位置的重影描边重复绘制
            if any(abs(x0 - rx0) <= 4 and abs(y0 - ry0) <= 4 and rtxt == txt for rx0, ry0, _rx1, _ry1, rtxt in row):
                placed = True
                break
            row_h = max(max(10, ry1 - ry0) for _rx0, ry0, _rx1, ry1, _rt in row)
            row_cy = sum((ry0 + ry1) * 0.5 for _rx0, ry0, _rx1, ry1, _rt in row) / len(row)
            if abs(item_cy - row_cy) <= max(row_h, item_h) * 0.65:
                row.append(item)
                placed = True
                break
        if not placed:
            rows.append([item])

    row_lines: list[str] = []
    for row in rows:
        row.sort(key=lambda item: item[0])
        line_text = row[0][4]
        prev_x1 = row[0][2]
        prev_h = max(12, row[0][3] - row[0][1])
        for x0, y0, x1, y1, txt in row[1:]:
            if txt == line_text:
                continue
            gap = x0 - prev_x1
            curr_h = max(12, y1 - y0)
            box_sep_threshold = max(prev_h, curr_h) * 1.6
            line_text = f"{line_text} | {txt}" if prev_x1 > 0 and x0 > prev_x1 and gap > box_sep_threshold else _join_adjacent_text(line_text, txt)
            prev_x1 = max(prev_x1, x1)
            prev_h = max(prev_h, curr_h)
        if line_text.strip():
            row_lines.append(line_text.strip())

    if not row_lines:
        return ""
    if len(row_lines) == 1:
        return row_lines[0]

    # 窄图标附件名断行（如 2~3 行折行成单个带扩展名文件名）无缝还原为单行文件名；其余多行矢量图保留换行结构
    if len(row_lines) <= 3 and (metafile_width <= 0 or metafile_width < 260) and all(" | " not in ln for ln in row_lines):
        candidate_joined = row_lines[0]
        for ln in row_lines[1:]:
            candidate_joined = _join_adjacent_text(candidate_joined, ln)
        if _ATTACHMENT_FILENAME_PATTERN.fullmatch(candidate_joined):
            return candidate_joined

    return "\n".join(row_lines)


def _extract_wmf_text_runs(image_bytes: bytes) -> list[tuple[int, int, int, int, str]]:
    """从传统 Windows Metafile（WMF）的 ``META_EXTTEXTOUT`` / ``META_TEXTOUT`` 记录提取带坐标文字。"""
    offset = 0
    if image_bytes.startswith(_WMF_PLACEABLE_MAGIC) and len(image_bytes) >= 40:
        offset = 22
    if offset + 18 > len(image_bytes):
        return []
    file_type, hdr_words = struct.unpack_from("<HH", image_bytes, offset)
    if file_type not in (1, 2) or hdr_words != 9:
        return []
    offset += 18

    runs: list[tuple[int, int, int, int, str]] = []
    total = len(image_bytes)
    records_seen = 0
    while offset + 6 <= total and records_seen < _EMF_MAX_RECORDS:
        size_words, func = struct.unpack_from("<IH", image_bytes, offset)
        rec_bytes = size_words * 2
        if rec_bytes < 6 or offset + rec_bytes > total:
            break
        records_seen += 1
        if func == 0:
            break
        if func == _WMF_META_EXTTEXTOUT and rec_bytes >= 14:
            y_pos, x_pos, byte_len, fw_opts = struct.unpack_from("<hhHH", image_bytes, offset + 6)
            str_off = offset + 14 + (8 if (fw_opts & 0x0006) else 0)
            if 0 < byte_len <= 2_000 and str_off + byte_len <= offset + rec_bytes:
                txt = image_bytes[str_off : str_off + byte_len].decode("gb18030", errors="ignore")
                runs.append((x_pos, y_pos, x_pos + max(12, byte_len * 8), y_pos + 16, txt))
        elif func == _WMF_META_TEXTOUT and rec_bytes >= 12:
            byte_len = struct.unpack_from("<H", image_bytes, offset + 6)[0]
            padded_len = byte_len + (byte_len & 1)
            str_off = offset + 8
            if 0 < byte_len <= 2_000 and str_off + padded_len + 4 <= offset + rec_bytes:
                txt = image_bytes[str_off : str_off + byte_len].decode("gb18030", errors="ignore")
                y_pos, x_pos = struct.unpack_from("<hh", image_bytes, str_off + padded_len)
                runs.append((x_pos, y_pos, x_pos + max(12, byte_len * 8), y_pos + 16, txt))
        offset += rec_bytes
    return runs


def is_attachment_filename_text(text: str) -> bool:
    """判断提取出的单行矢量图文字是否为标准内嵌附件文件名。"""
    cleaned = text.strip()
    return bool(cleaned and "\n" not in cleaned and _ATTACHMENT_FILENAME_PATTERN.fullmatch(cleaned))


def extract_vector_metafile_text(image_bytes: bytes, mime_type: str = "") -> str:
    """零成本提取 EMF（``EMR_EXTTEXTOUTW/A``）、WMF（``META_EXTTEXTOUT/TEXTOUT``）与 SVG（``<text>``）内嵌文字。"""
    if not image_bytes:
        return ""
    norm_mime = mime_type.lower().strip()
    is_emf = (len(image_bytes) >= 44 and image_bytes[:4] == b"\x01\x00\x00\x00" and image_bytes[40:44] == b" EMF") or "emf" in norm_mime
    if is_emf and len(image_bytes) >= 44 and image_bytes[:4] == b"\x01\x00\x00\x00":
        _, mf_w, _mf_h = _sniff_vector_metafile(image_bytes, mime_type)
        runs: list[tuple[int, int, int, int, str]] = []
        offset = 0
        total = len(image_bytes)
        records_seen = 0
        while offset + 8 <= total and records_seen < _EMF_MAX_RECORDS:
            rtype, rsize = struct.unpack_from("<II", image_bytes, offset)
            if rsize < 8 or offset + rsize > total:
                break
            records_seen += 1
            if rtype == _EMF_REC_EXTTEXTOUTW and rsize >= 76:
                b_left, b_top, b_right, b_bottom = struct.unpack_from("<iiii", image_bytes, offset + 8)
                nchars, off_str = struct.unpack_from("<II", image_bytes, offset + 44)
                byte_len = nchars * 2
                if 0 < nchars <= 2_000 and 44 <= off_str and off_str + byte_len <= rsize:
                    raw_text = image_bytes[offset + off_str : offset + off_str + byte_len].decode("utf-16-le", errors="ignore")
                    runs.append((b_left, b_top, b_right, b_bottom, raw_text))
            elif rtype == _EMF_REC_EXTTEXTOUTA and rsize >= 76:
                b_left, b_top, b_right, b_bottom = struct.unpack_from("<iiii", image_bytes, offset + 8)
                nchars, off_str = struct.unpack_from("<II", image_bytes, offset + 44)
                if 0 < nchars <= 2_000 and 44 <= off_str and off_str + nchars <= rsize:
                    raw_text = image_bytes[offset + off_str : offset + off_str + nchars].decode("gb18030", errors="ignore")
                    runs.append((b_left, b_top, b_right, b_bottom, raw_text))
            offset += rsize
        return _assemble_spatial_vector_text(runs, metafile_width=mf_w)

    is_wmf = image_bytes.startswith(_WMF_PLACEABLE_MAGIC) or image_bytes.startswith(_WMF_STD_HEADERS) or "wmf" in norm_mime
    if is_wmf:
        _, mf_w, _mf_h = _sniff_vector_metafile(image_bytes, mime_type)
        wmf_runs = _extract_wmf_text_runs(image_bytes)
        if wmf_runs:
            return _assemble_spatial_vector_text(wmf_runs, metafile_width=mf_w)

    head = image_bytes[:1024].lstrip()
    is_svg = "svg" in norm_mime or head.startswith(b"<svg") or (head.startswith(b"<?xml") and b"<svg" in head)
    if is_svg:
        svg_text = image_bytes[:524_288].decode("utf-8", errors="ignore")
        svg_fragments = [_HTML_TAG_STRIP_PATTERN.sub("", m.group(1)) for m in _SVG_TEXT_TAG_PATTERN.finditer(svg_text)]
        return _join_vector_text_fragments(svg_fragments)
    return ""


def _decode_gdi_dib_to_png(bmi_bytes: bytes, bits_bytes: bytes, *, min_side_px: int) -> bytes:
    """将 EMF 内嵌的经典 GDI DIB（BITMAPINFO + 像素位）封装为 BMP 并由 Pillow 转为 PNG。"""
    if len(bmi_bytes) < 40 or not bits_bytes:
        return b""
    file_size = 14 + len(bmi_bytes) + len(bits_bytes)
    pixel_offset = 14 + len(bmi_bytes)
    bmp_bytes = b"BM" + struct.pack("<IHHI", file_size, 0, 0, pixel_offset) + bmi_bytes + bits_bytes
    with contextlib.suppress(Exception), Image.open(io.BytesIO(bmp_bytes)) as img:
        if img.width >= min_side_px and img.height >= min_side_px and (img.width * img.height) <= DEFAULT_MAX_FIGURE_PIXELS:
            out_buf = io.BytesIO()
            rgb = _composite_to_rgb_white(img)
            rgb.save(out_buf, format="PNG")
            return out_buf.getvalue()
    return b""


def extract_emf_embedded_png(image_bytes: bytes, *, min_side_px: int = DEFAULT_MIN_SIDE_PX) -> bytes:
    """从 EMF+（``EMR_GDICOMMENT`` PNG）或经典 GDI EMF（``EMR_STRETCHDIBITS``/``BITBLT`` DIB）解包光栅图。"""
    if len(image_bytes) < 44 or image_bytes[:4] != b"\x01\x00\x00\x00" or image_bytes[40:44] != b" EMF":
        return b""
    offset = 0
    total = len(image_bytes)
    records_seen = 0
    while offset + 8 <= total and records_seen < _EMF_MAX_RECORDS:
        rtype, rsize = struct.unpack_from("<II", image_bytes, offset)
        if rsize < 8 or offset + rsize > total:
            break
        records_seen += 1
        if rtype == _EMF_REC_GDICOMMENT and rsize > 32:
            rec_data = image_bytes[offset : offset + rsize]
            png_start = rec_data.find(_PNG_SIG)
            if png_start >= 0:
                png_end = rec_data.find(_PNG_IEND, png_start)
                if png_end > png_start:
                    png_bytes = rec_data[png_start : png_end + len(_PNG_IEND)]
                    with contextlib.suppress(Exception), Image.open(io.BytesIO(png_bytes)) as img:
                        if img.width >= min_side_px and img.height >= min_side_px:
                            return png_bytes
        elif rtype in (_EMF_REC_STRETCHDIBITS, _EMF_REC_BITBLT, _EMF_REC_STRETCHBLT):
            dib_hdr_offset = 48 if rtype == _EMF_REC_STRETCHDIBITS else (84 if rtype == _EMF_REC_BITBLT else 92)
            if rsize >= dib_hdr_offset + 16:
                off_bmi, cb_bmi, off_bits, cb_bits = struct.unpack_from("<IIII", image_bytes, offset + dib_hdr_offset)
                if cb_bmi >= 40 and cb_bits > 0 and off_bmi + cb_bmi <= rsize and off_bits + cb_bits <= rsize:
                    bmi_bytes = image_bytes[offset + off_bmi : offset + off_bmi + cb_bmi]
                    bits_bytes = image_bytes[offset + off_bits : offset + off_bits + cb_bits]
                    png_bytes = _decode_gdi_dib_to_png(bmi_bytes, bits_bytes, min_side_px=min_side_px)
                    if png_bytes:
                        return png_bytes
        offset += rsize
    return b""


def is_wmf_or_emf_asset(image_bytes: bytes, mime_type: str = "", filename: str = "") -> bool:
    """判断图形资产是否为 16-bit WMF 或 32-bit EMF 矢量图元（不含 SVG）。"""
    norm_mime = mime_type.lower().strip()
    if norm_mime in _WMF_EMF_MIME_TYPES or "wmf" in norm_mime or "emf" in norm_mime:
        return True
    norm_name = filename.lower().strip()
    if norm_name.endswith((".wmf", ".emf")):
        return True
    if not image_bytes:
        return False
    is_emf_magic = len(image_bytes) >= 44 and image_bytes[:4] == b"\x01\x00\x00\x00" and image_bytes[40:44] == b" EMF"
    if is_emf_magic:
        return True
    return image_bytes.startswith(_WMF_PLACEABLE_MAGIC) or image_bytes.startswith(_WMF_STD_HEADERS)


def _has_nonzero_quantized_area(path: Any) -> bool:
    """检查路径展平并按 Clipper 精度量化后是否至少包含一个非零面积子多边形。"""
    for raw_subpath, _closed in flatten_path(path):
        pts: list[tuple[int, int]] = []
        for x, y in raw_subpath:
            qpt = (round(x * _CLIPPER_SCALE), round(y * _CLIPPER_SCALE))
            if not pts or pts[-1] != qpt:
                pts.append(qpt)
        if len(pts) >= 2 and pts[0] == pts[-1]:
            pts.pop()
        if len(pts) < 3:
            continue
        area2 = sum(x0 * y1 - x1 * y0 for (x0, y0), (x1, y1) in zip(pts, pts[1:] + pts[:1], strict=True))
        if area2 != 0:
            return True
    return False


def render_metafile_to_png(
    image_bytes: bytes,
    *,
    dpi: int = 200,
    max_pixels: int = DEFAULT_MAX_FIGURE_PIXELS,
    size_hint: tuple[int, int] | None = None,
) -> bytes:
    """使用 ``metafile-render`` 将 16-bit/Placeable WMF 或 32-bit EMF 内存光栅化为白底不透明 PNG 字节流。

    Args:
        image_bytes: 原始 WMF/EMF 字节流。
        dpi: 目标渲染 DPI（默认 200）。
        max_pixels: 最大允许像素面积上限（默认 ``DEFAULT_MAX_FIGURE_PIXELS``）。
        size_hint: 可选目标画布尺寸提示 ``(width, height)``。

    Returns:
        合法的白底不透明 RGB PNG 字节流。

    Raises:
        CustomException: 目标或输出画布像素数超过 ``max_pixels`` 或触发资源上限（413/41302）时抛出。
        metafile_render.MetafileError: 输入图元损坏或不受支持时抛出。
        ValueError: 输入为空或渲染参数/结果非法时抛出。
    """
    if not image_bytes:
        raise ValueError("metafile image_bytes is empty")
    safe_max_pixels = max(1, int(max_pixels))
    if size_hint is not None:
        hint_w, hint_h = size_hint
        if hint_w > 0 and hint_h > 0 and hint_w * hint_h > safe_max_pixels:
            raise CustomException(
                status_code=413,
                detail=f"ERR_DOC_TOO_LARGE: 矢量图元目标像素数 {hint_w * hint_h} 超出上限 {safe_max_pixels}",
                custom_code=41302,
            )

    try:
        header = prepare_metafile(image_bytes, dpi=dpi, size_hint=size_hint)
        if header.pixel_size is not None:
            est_w, est_h = header.pixel_size
            if est_w > 0 and est_h > 0 and est_w * est_h > safe_max_pixels:
                raise CustomException(
                    status_code=413,
                    detail=f"ERR_DOC_TOO_LARGE: 矢量图元声明像素数 {est_w * est_h} 超出上限 {safe_max_pixels}",
                    custom_code=41302,
                )
        get_native()
        validate_encoder("png")
        playback = _Playback(header)
        if header.source_format == "wmf" and header.bounds is not None and abs(header.bounds.width) > 0 and abs(header.bounds.height) > 0:
            b_origin = (float(header.bounds.left), float(header.bounds.top))
            b_extent = (float(header.bounds.width), float(header.bounds.height))
            playback.state.window_origin = b_origin
            playback.state.window_extent = b_extent
            playback.state.viewport_origin = b_origin
            playback.state.viewport_extent = b_extent

        if header.source_format == "emf":
            _play_emf(image_bytes, header, playback)
        else:
            for item in iter_records(image_bytes, header.record_start, header.record_end, "wmf"):
                playback.set_record_context(item.kind, item.index, item.offset)
                if item.kind in _UNSUPPORTED_WMF_OBJECT_RECORDS:
                    playback.create_wmf_object(Brush(kind="null"))
                else:
                    _handle_wmf_record(item.kind, item.data.subreader(6, len(item.data) - 6), playback)

        doc = playback.finalize(size_hint)
        if doc.width <= 0 or doc.height <= 0:
            raise ValueError(f"metafile_render produced invalid dimensions: {doc.width}x{doc.height}")
        if doc.width * doc.height > safe_max_pixels:
            raise CustomException(
                status_code=413,
                detail=f"ERR_DOC_TOO_LARGE: 矢量图元渲染像素数 {doc.width * doc.height} 超出上限 {safe_max_pixels}",
                custom_code=41302,
            )
        sanitized_commands = tuple(
            replace(cmd, fill=False)
            if isinstance(cmd, DrawPathCommand) and cmd.fill and cmd.brush.kind != "null" and not _has_nonzero_quantized_area(cmd.path)
            else cmd
            for cmd in doc.commands
        )
        doc = replace(doc, commands=sanitized_commands)
        raw_png, _media_type = encode_document(doc, "png", dpi=dpi, context=playback.context)
    except CustomException:
        raise
    except metafile_render.MetafileResourceLimitError as exc:
        raise CustomException(
            status_code=413,
            detail=f"ERR_DOC_TOO_LARGE: 矢量图元触发渲染资源上限（{exc}）",
            custom_code=41302,
        ) from exc

    if not raw_png or not raw_png.startswith(_PNG_SIG):
        raise ValueError("metafile_render returned invalid PNG payload")

    # 透明底光栅输出统一合成白底不透明 RGB，避免下游 PaddleOCR/MinerU (IMREAD_COLOR) 丢弃 Alpha 变全黑
    try:
        with Image.open(io.BytesIO(raw_png)) as decoded_img:
            dec_w, dec_h = decoded_img.size
            if dec_w * dec_h > safe_max_pixels:
                raise CustomException(
                    status_code=413,
                    detail=f"ERR_DOC_TOO_LARGE: 矢量图元渲染结果像素数 {dec_w * dec_h} 超出上限 {safe_max_pixels}",
                    custom_code=41302,
                )
            if decoded_img.mode in ("RGBA", "LA") or (decoded_img.mode == "P" and "transparency" in decoded_img.info):
                rgb = _composite_to_rgb_white(decoded_img)
                try:
                    out_buf = io.BytesIO()
                    rgb.save(out_buf, format="PNG")
                    return out_buf.getvalue()
                finally:
                    rgb.close()
    except CustomException:
        raise
    except Image.DecompressionBombError as exc:
        raise CustomException(
            status_code=413,
            detail=f"ERR_DOC_TOO_LARGE: 矢量图元渲染结果超出 {safe_max_pixels} 像素上限",
            custom_code=41302,
        ) from exc
    return raw_png


def _sniff_raster_mime(image_bytes: bytes, fallback: str = "image/png") -> str:
    """根据常见位图魔数推断标准 MIME 类型。"""
    if image_bytes.startswith(b"\x89PNG\r\n\x1a\n"):
        return "image/png"
    if image_bytes.startswith(b"\xff\xd8\xff"):
        return "image/jpeg"
    if image_bytes.startswith((b"GIF87a", b"GIF89a")):
        return "image/gif"
    if len(image_bytes) >= 12 and image_bytes[:4] == b"RIFF" and image_bytes[8:12] == b"WEBP":
        return "image/webp"
    if image_bytes.startswith((b"II*\x00", b"MM\x00*", b"II+\x00", b"MM\x00+")):
        return "image/tiff"
    if image_bytes.startswith(b"BM"):
        return "image/bmp"
    return fallback or "image/png"


def _composite_to_rgb_white(img: Image.Image) -> Image.Image:
    """将含透明通道或调色板的图像合成至纯白背景 RGB，避免透明底线条图被误判为全黑低熵块。"""
    if img.mode == "RGB":
        return img.copy()
    if img.mode in ("RGBA", "LA") or (img.mode == "P" and "transparency" in img.info):
        rgba = img.convert("RGBA")
        white_bg = Image.new("RGBA", rgba.size, (255, 255, 255, 255))
        white_bg.alpha_composite(rgba)
        return white_bg.convert("RGB")
    return img.convert("RGB")


def _compute_shannon_entropy(gray: Image.Image) -> float:
    """基于 256 阶灰度直方图计算香农信息熵（单位：bits，范围 0.0~8.0）。"""
    hist = gray.histogram()
    total = sum(hist)
    if total <= 0:
        return 0.0
    entropy = 0.0
    for count in hist:
        if count > 0:
            prob = count / total
            entropy -= prob * math.log2(prob)
    return round(entropy, 4)


def _compute_quantized_color_ratio(rgb_thumb: Image.Image) -> float:
    """将缩略图量化至 4x4x4（64 桶）RGB 立方体并计算有效色彩桶占比。"""
    small = rgb_thumb.resize((64, 64), Image.Resampling.BILINEAR) if (rgb_thumb.width > 64 or rgb_thumb.height > 64) else rgb_thumb
    quantized_channels = [ch.point(_QUANT_4BIT_LUT) for ch in small.split()]
    merged = Image.merge("RGB", quantized_channels)
    colors = merged.getcolors(maxcolors=65)
    if not colors:
        return 1.0
    total_px = max(1, merged.width * merged.height)
    min_bucket_px = max(2, total_px // 500)
    significant_bins = sum(1 for count, _ in colors if count >= min_bucket_px)
    return round(min(1.0, significant_bins / 64.0), 4)


def _compute_edge_density(gray: Image.Image) -> float:
    """通过 C 层水平与垂直像素差分直方图计算强边缘梯度像素占比。"""
    w, h = gray.size
    if w < 2 or h < 2:
        return 0.0
    common_w = w - 1
    common_h = h - 1
    base = gray.crop((0, 0, common_w, common_h))
    shift_x = gray.crop((1, 0, w, common_h))
    shift_y = gray.crop((0, 1, common_w, h))
    grad = ImageChops.lighter(
        ImageChops.difference(base, shift_x),
        ImageChops.difference(base, shift_y),
    )
    hist = grad.histogram()
    total = max(1, common_w * common_h)
    strong_edges = sum(hist[_EDGE_GRADIENT_THRESHOLD:])
    return round(min(1.0, strong_edges / total), 4)


def analyze_image_metrics(
    image_bytes: bytes,
    mime_type: str = "image/png",
    *,
    max_pixels: int = DEFAULT_MAX_FIGURE_PIXELS,
) -> FigureMetrics:
    """安全分析图像几何尺寸、香农熵、色彩丰富度与边缘密度（对 WMF/EMF/SVG 提供零崩溃回退）。

    Args:
        image_bytes: 原始图像字节流。
        mime_type: 图像 MIME 类型标识。
        max_pixels: 允许打开的最大像素面积上限（防解压炸弹）。

    Returns:
        结构化的 ``FigureMetrics`` 指标对象。

    Raises:
        CustomException: 当检测到超出 ``max_pixels`` 的图像解压炸弹（413/41302）时抛出。
    """
    if not image_bytes:
        return FigureMetrics(
            width=0,
            height=0,
            area=0,
            aspect_ratio=0.0,
            shannon_entropy=0.0,
            color_ratio=0.0,
            edge_density=0.0,
            is_vector_metafile=False,
        )

    is_vec, vec_w, vec_h = _sniff_vector_metafile(image_bytes, mime_type)

    try:
        with Image.open(io.BytesIO(image_bytes)) as raw_img:
            width, height = raw_img.size
            area = width * height
            if area > max_pixels:
                raise CustomException(
                    status_code=413,
                    detail=f"ERR_DOC_TOO_LARGE: 内嵌图像像素数 {area} 超出上限 {max_pixels}",
                    custom_code=41302,
                )
            aspect_ratio = round(width / height, 4) if height > 0 else 0.0
            if width > _THUMB_ANALYZE_MAX_SIDE or height > _THUMB_ANALYZE_MAX_SIDE:
                with contextlib.suppress(Exception):
                    raw_img.draft(None, (_THUMB_ANALYZE_MAX_SIDE, _THUMB_ANALYZE_MAX_SIDE))
                if raw_img.mode != "P" and (raw_img.width > _THUMB_ANALYZE_MAX_SIDE or raw_img.height > _THUMB_ANALYZE_MAX_SIDE):
                    raw_img.thumbnail((_THUMB_ANALYZE_MAX_SIDE, _THUMB_ANALYZE_MAX_SIDE), Image.Resampling.BILINEAR)
            rgb = _composite_to_rgb_white(raw_img)
    except CustomException:
        raise
    except Image.DecompressionBombError as exc:
        raise CustomException(
            status_code=413,
            detail=f"ERR_DOC_TOO_LARGE: 检测到内嵌图像解压炸弹（超过 {max_pixels} 像素上限）",
            custom_code=41302,
        ) from exc
    except Exception:  # noqa: BLE001
        if is_vec:
            area = vec_w * vec_h
            aspect = round(vec_w / vec_h, 4) if vec_h > 0 else 0.0
            return FigureMetrics(
                width=vec_w,
                height=vec_h,
                area=area,
                aspect_ratio=aspect,
                shannon_entropy=0.0,
                color_ratio=0.0,
                edge_density=0.0,
                is_vector_metafile=True,
            )
        return FigureMetrics(
            width=0,
            height=0,
            area=0,
            aspect_ratio=0.0,
            shannon_entropy=0.0,
            color_ratio=0.0,
            edge_density=0.0,
            is_vector_metafile=False,
        )

    try:
        if rgb.width > _THUMB_ANALYZE_MAX_SIDE or rgb.height > _THUMB_ANALYZE_MAX_SIDE:
            rgb.thumbnail((_THUMB_ANALYZE_MAX_SIDE, _THUMB_ANALYZE_MAX_SIDE), Image.Resampling.BILINEAR)
        gray = rgb.convert("L")
        entropy = _compute_shannon_entropy(gray)
        color_ratio = _compute_quantized_color_ratio(rgb)
        edge_density = _compute_edge_density(gray)
    finally:
        rgb.close()

    return FigureMetrics(
        width=width,
        height=height,
        area=area,
        aspect_ratio=aspect_ratio,
        shannon_entropy=entropy,
        color_ratio=color_ratio,
        edge_density=edge_density,
        is_vector_metafile=is_vec,
    )


def prepare_vlm_image_bytes(
    image_bytes: bytes,
    *,
    max_side: int = 1280,
    align: int = 28,
    jpeg_quality: int = 85,
) -> tuple[bytes, str]:
    """将输入位图限幅缩放并对齐至 Qwen-VL 28px 视觉网格，输出紧凑 JPEG 字节流与 MIME。

    Args:
        image_bytes: 原始位图字节流。
        max_side: 最长边像素上限（默认 1280px，控制单图视觉 Token 在 ~350-1100 区间）。
        align: ViT Patch 像素网格对齐步长（Qwen-VL 系列标准为 28px）。
        jpeg_quality: 输出 JPEG 压缩质量（1~95，默认 85）。

    Returns:
        二元组 ``(processed_image_bytes, mime_type)``；若输入无法由 Pillow 光栅化则原样回退。
    """
    if not image_bytes:
        return b"", "image/jpeg"

    safe_align = max(1, int(align))
    safe_max_side = max(safe_align, int(max_side))
    aligned_cap = max(safe_align, (safe_max_side // safe_align) * safe_align)
    safe_quality = max(1, min(95, int(jpeg_quality)))

    try:
        with Image.open(io.BytesIO(image_bytes)) as raw_img:
            orig_w, orig_h = raw_img.size
            if orig_w <= 0 or orig_h <= 0:
                return image_bytes, _sniff_raster_mime(image_bytes)
            if orig_w * orig_h > DEFAULT_MAX_FIGURE_PIXELS:
                raise CustomException(
                    status_code=413,
                    detail=f"ERR_DOC_TOO_LARGE: 内嵌图像像素数 {orig_w * orig_h} 超出上限 {DEFAULT_MAX_FIGURE_PIXELS}",
                    custom_code=41302,
                )
            rgb = _composite_to_rgb_white(raw_img)
    except CustomException:
        raise
    except Image.DecompressionBombError as exc:
        raise CustomException(
            status_code=413,
            detail=f"ERR_DOC_TOO_LARGE: 检测到内嵌图像解压炸弹（超过 {DEFAULT_MAX_FIGURE_PIXELS} 像素上限）",
            custom_code=41302,
        ) from exc
    except Exception:  # noqa: BLE001
        return image_bytes, _sniff_raster_mime(image_bytes)

    try:
        scale = min(1.0, aligned_cap / float(max(orig_w, orig_h)))
        scaled_w = max(1, round(orig_w * scale))
        scaled_h = max(1, round(orig_h * scale))

        if safe_align > 1:
            target_w = min(aligned_cap, max(safe_align, round(scaled_w / safe_align) * safe_align))
            target_h = min(aligned_cap, max(safe_align, round(scaled_h / safe_align) * safe_align))
        else:
            target_w, target_h = scaled_w, scaled_h

        if (target_w, target_h) != rgb.size:
            resized = rgb.resize((target_w, target_h), Image.Resampling.BICUBIC)
            rgb.close()
            rgb = resized

        out_buf = io.BytesIO()
        rgb.save(
            out_buf,
            format="JPEG",
            quality=safe_quality,
            optimize=True,
        )
        return out_buf.getvalue(), "image/jpeg"
    finally:
        rgb.close()


def _compute_salience_score(candidate: FigureCandidate, metrics: FigureMetrics) -> float:
    """计算图形在工程技术文档中的检索显著性得分（用于超预算时的优先排序）。"""
    caption_clean = candidate.caption.strip()
    context_clean = candidate.surrounding_text.strip()
    combined_text = f"{caption_clean} {context_clean}"

    score = 0.0
    if caption_clean:
        if _EXPLICIT_CAPTION_PATTERN.search(caption_clean):
            score += 3.5
        elif len(caption_clean) >= 4:
            score += 2.0
        else:
            score += 0.8

    if context_clean and _IN_TEXT_REF_PATTERN.search(context_clean):
        score += 2.5

    if _DIAGRAM_CUE_PATTERN.search(combined_text) or _FORMULA_CUE_PATTERN.search(combined_text):
        score += 2.0
    elif _OCR_TABLE_CUE_PATTERN.search(combined_text):
        score += 1.5

    if metrics.area > 0:
        score += min(2.0, metrics.area / 250_000.0)
    elif metrics.is_vector_metafile:
        score += 1.0

    if candidate.occurrence_count >= 3 and not caption_clean:
        score = max(0.0, score - 2.0)

    return round(score, 4)


def _has_nonempty_chart_rows(rows: list[list[str]] | None) -> bool:
    """判断原生 OOXML 图表数据矩阵是否包含非空单元格。"""
    if not rows:
        return False
    return any(any(str(cell).strip() for cell in row) for row in rows)


def classify_figure_tier(
    candidate: FigureCandidate,
    metrics: FigureMetrics,
) -> FigureTriageDecision:
    """执行三级漏斗分诊（Stage 0 原生 XML -> Stage 1 装饰噪声过滤 -> Stage 2 算力模型路由）。

    Args:
        candidate: 文档内嵌图形候选元数据与上下文。
        metrics: ``analyze_image_metrics`` 计算出的几何与视觉特征。

    Returns:
        包含分诊层级、首选提供方、QoS 权重及 Token 上限的 ``FigureTriageDecision``。
    """
    salience = _compute_salience_score(candidate, metrics)
    caption_clean = candidate.caption.strip()
    combined_context = f"{caption_clean}\n{candidate.surrounding_text.strip()}"

    # Stage 0: 原生 OOXML 图表 (<c:chart>) 或数学公式 (<m:oMath>) 零算力直提
    if _has_nonempty_chart_rows(candidate.native_chart_rows) or bool(candidate.math_latex.strip()):
        return FigureTriageDecision(
            asset_id=candidate.asset_id,
            tier=FigureTier.ZERO_COST_XML,
            preferred_provider="none",
            salience_score=salience,
            reason="native_ooxml_chart_or_math",
            qos_weight=WEIGHT_ZERO_COST,
            max_tokens=0,
            budget_downgraded=False,
        )

    # Stage 1: 纯 CPU 几何、图层、信息熵与高频重复 Logo 过滤
    if candidate.in_furniture_layer:
        return FigureTriageDecision(
            asset_id=candidate.asset_id,
            tier=FigureTier.SKIP_DECORATIVE,
            preferred_provider="none",
            salience_score=0.0,
            reason="furniture_layer_asset",
            qos_weight=WEIGHT_ZERO_COST,
            max_tokens=0,
            budget_downgraded=False,
        )

    if not candidate.image_bytes and not metrics.is_vector_metafile:
        return FigureTriageDecision(
            asset_id=candidate.asset_id,
            tier=FigureTier.SKIP_DECORATIVE,
            preferred_provider="none",
            salience_score=0.0,
            reason="empty_image_payload",
            qos_weight=WEIGHT_ZERO_COST,
            max_tokens=0,
            budget_downgraded=False,
        )

    has_explicit_caption = bool(caption_clean and _EXPLICIT_CAPTION_PATTERN.search(caption_clean))
    has_formula_cue = bool(_FORMULA_CUE_PATTERN.search(combined_context))
    has_diagram_cue = bool(_DIAGRAM_CUE_PATTERN.search(combined_context))
    has_ocr_cue = bool(_OCR_TABLE_CUE_PATTERN.search(combined_context))
    has_photo_cue = bool(_PHOTO_CUE_PATTERN.search(combined_context))

    # 无法在本地光栅化的纯 WMF/EMF/SVG 矢量图元：优先零成本提取内嵌文字/附件名，其余保留题注占位
    is_unrasterized_vector = metrics.is_vector_metafile and metrics.shannon_entropy == 0.0 and metrics.edge_density == 0.0
    if is_unrasterized_vector:
        embedded_vec_text = extract_vector_metafile_text(candidate.image_bytes, candidate.mime_type)
        if embedded_vec_text:
            return FigureTriageDecision(
                asset_id=candidate.asset_id,
                tier=FigureTier.ZERO_COST_XML,
                preferred_provider="none",
                salience_score=salience,
                reason="vector_metafile_embedded_text",
                qos_weight=WEIGHT_ZERO_COST,
                max_tokens=0,
                budget_downgraded=False,
            )
        if metrics.width > 0 and metrics.height > 0 and metrics.area < DEFAULT_CAPTIONED_MIN_AREA_PX and not has_explicit_caption:
            return FigureTriageDecision(
                asset_id=candidate.asset_id,
                tier=FigureTier.SKIP_DECORATIVE,
                preferred_provider="none",
                salience_score=0.0,
                reason="tiny_vector_icon",
                qos_weight=WEIGHT_ZERO_COST,
                max_tokens=0,
                budget_downgraded=False,
            )
        return FigureTriageDecision(
            asset_id=candidate.asset_id,
            tier=FigureTier.PHOTO_CAPTION,
            preferred_provider="none",
            salience_score=salience,
            reason="unrasterized_vector_metafile_caption_fallback",
            qos_weight=WEIGHT_ZERO_COST,
            max_tokens=0,
            budget_downgraded=False,
        )

    if metrics.width <= 0 or metrics.height <= 0:
        return FigureTriageDecision(
            asset_id=candidate.asset_id,
            tier=FigureTier.SKIP_DECORATIVE,
            preferred_provider="none",
            salience_score=0.0,
            reason="unreadable_or_corrupt_image",
            qos_weight=WEIGHT_ZERO_COST,
            max_tokens=0,
            budget_downgraded=False,
        )

    min_side = min(metrics.width, metrics.height)
    elongation = max(metrics.width / metrics.height, metrics.height / metrics.width)

    is_tiny = min_side < DEFAULT_MIN_SIDE_PX or metrics.area < DEFAULT_MIN_AREA_PX
    exempt_captioned_small = (has_explicit_caption or has_formula_cue) and metrics.area >= DEFAULT_CAPTIONED_MIN_AREA_PX and min_side >= 24
    if is_tiny and not exempt_captioned_small:
        return FigureTriageDecision(
            asset_id=candidate.asset_id,
            tier=FigureTier.SKIP_DECORATIVE,
            preferred_provider="none",
            salience_score=0.0,
            reason="tiny_icon_or_spacer",
            qos_weight=WEIGHT_ZERO_COST,
            max_tokens=0,
            budget_downgraded=False,
        )

    if elongation > DEFAULT_MAX_DIVIDER_ELONGATION and min_side < DEFAULT_MAX_DIVIDER_THICKNESS_PX and not has_formula_cue:
        return FigureTriageDecision(
            asset_id=candidate.asset_id,
            tier=FigureTier.SKIP_DECORATIVE,
            preferred_provider="none",
            salience_score=0.0,
            reason="extreme_aspect_divider",
            qos_weight=WEIGHT_ZERO_COST,
            max_tokens=0,
            budget_downgraded=False,
        )

    if metrics.shannon_entropy < DEFAULT_MIN_SHANNON_ENTROPY and metrics.edge_density < DEFAULT_MIN_EDGE_DENSITY:
        return FigureTriageDecision(
            asset_id=candidate.asset_id,
            tier=FigureTier.SKIP_DECORATIVE,
            preferred_provider="none",
            salience_score=0.0,
            reason="low_entropy_blank_or_solid",
            qos_weight=WEIGHT_ZERO_COST,
            max_tokens=0,
            budget_downgraded=False,
        )

    if candidate.occurrence_count >= DEFAULT_REPEATED_LOGO_COUNT and metrics.area < DEFAULT_REPEATED_LOGO_MAX_AREA_PX and not has_explicit_caption:
        return FigureTriageDecision(
            asset_id=candidate.asset_id,
            tier=FigureTier.SKIP_DECORATIVE,
            preferred_provider="none",
            salience_score=0.0,
            reason="repeated_unlabelled_logo",
            qos_weight=WEIGHT_ZERO_COST,
            max_tokens=0,
            budget_downgraded=False,
        )

    # Stage 2: 视觉特征与上下文联合分流（公式条带 vs 文字/表格截图 OCR vs 工程图/统计图 VLM vs 现场实景照片）
    is_formula_strip = (
        metrics.aspect_ratio >= 2.4
        and 24 <= metrics.height <= 180
        and metrics.color_ratio <= 0.12
        and metrics.shannon_entropy < 4.8
        and not has_diagram_cue
        and not has_ocr_cue
    )
    if (has_formula_cue and metrics.height <= 260 and not has_diagram_cue) or is_formula_strip:
        return FigureTriageDecision(
            asset_id=candidate.asset_id,
            tier=FigureTier.LAYOUT_FORMULA,
            preferred_provider="mineru",
            salience_score=salience,
            reason="formula_strip_or_math_context",
            qos_weight=WEIGHT_OCR_ELEMENT,
            max_tokens=MAX_TOKENS_FORMULA,
            budget_downgraded=False,
        )

    is_monochrome_doc_scan = (
        metrics.color_ratio <= 0.08 and metrics.shannon_entropy < 4.5 and metrics.edge_density >= 0.035 and metrics.area >= 60_000 and not has_diagram_cue
    )
    if (has_ocr_cue and not has_diagram_cue) or is_monochrome_doc_scan:
        return FigureTriageDecision(
            asset_id=candidate.asset_id,
            tier=FigureTier.OCR_ONLY,
            preferred_provider="paddleocr",
            salience_score=salience,
            reason="text_table_or_document_graphic",
            qos_weight=WEIGHT_OCR_ELEMENT,
            max_tokens=MAX_TOKENS_OCR,
            budget_downgraded=False,
        )

    is_natural_photo = metrics.shannon_entropy >= 6.1 and metrics.color_ratio >= 0.36 and not has_diagram_cue and not has_ocr_cue
    if (has_photo_cue and not has_diagram_cue) or is_natural_photo:
        return FigureTriageDecision(
            asset_id=candidate.asset_id,
            tier=FigureTier.PHOTO_CAPTION,
            preferred_provider="qwen_vlm",
            salience_score=salience,
            reason="natural_site_photo",
            qos_weight=WEIGHT_VLM_ELEMENT,
            max_tokens=MAX_TOKENS_PHOTO,
            budget_downgraded=False,
        )

    return FigureTriageDecision(
        asset_id=candidate.asset_id,
        tier=FigureTier.VLM_DIAGRAM,
        preferred_provider="qwen_vlm",
        salience_score=salience,
        reason="engineering_diagram_or_chart",
        qos_weight=WEIGHT_VLM_ELEMENT,
        max_tokens=MAX_TOKENS_DIAGRAM,
        budget_downgraded=False,
    )


def _coalesce_candidates_by_asset(candidates: list[FigureCandidate]) -> list[FigureCandidate]:
    """按 ``asset_id`` 聚合同一文档内的重复图形引用，合并出现频次并保留最完整题注上下文。"""
    merged_by_id: dict[str, FigureCandidate] = {}
    ordered_ids: list[str] = []

    for item in candidates:
        existing = merged_by_id.get(item.asset_id)
        if existing is None:
            merged_by_id[item.asset_id] = FigureCandidate(
                asset_id=item.asset_id,
                sha256=item.sha256,
                mime_type=item.mime_type,
                image_bytes=item.image_bytes,
                page_no=item.page_no,
                caption=item.caption,
                surrounding_text=item.surrounding_text,
                heading_path=item.heading_path,
                in_furniture_layer=item.in_furniture_layer,
                occurrence_count=max(1, item.occurrence_count),
                native_chart_rows=item.native_chart_rows,
                math_latex=item.math_latex,
            )
            ordered_ids.append(item.asset_id)
            continue

        best_caption = item.caption if len(item.caption.strip()) > len(existing.caption.strip()) else existing.caption
        best_context = item.surrounding_text if len(item.surrounding_text.strip()) > len(existing.surrounding_text.strip()) else existing.surrounding_text
        best_heading = existing.heading_path or item.heading_path
        merged_by_id[item.asset_id] = FigureCandidate(
            asset_id=existing.asset_id,
            sha256=existing.sha256 or item.sha256,
            mime_type=existing.mime_type or item.mime_type,
            image_bytes=existing.image_bytes if existing.image_bytes else item.image_bytes,
            page_no=min(existing.page_no, item.page_no),
            caption=best_caption,
            surrounding_text=best_context,
            heading_path=best_heading,
            in_furniture_layer=existing.in_furniture_layer and item.in_furniture_layer,
            occurrence_count=existing.occurrence_count + max(1, item.occurrence_count),
            native_chart_rows=existing.native_chart_rows or item.native_chart_rows,
            math_latex=existing.math_latex or item.math_latex,
        )

    return [merged_by_id[aid] for aid in ordered_ids]


def plan_document_figure_budget(
    candidates: list[FigureCandidate],
    *,
    max_vision_elements: int = 48,
    max_vlm_elements: int = 24,
    is_bulk: bool = False,
) -> tuple[dict[str, FigureTriageDecision], dict[str, Any]]:
    """对单篇文档的全部内嵌图形按工程显著性排序并执行 VLM 与总视觉预算双层限额治理。

    Args:
        candidates: 文档内提取出的全部图形候选列表（支持含同 ``asset_id`` 重复出现项）。
        max_vision_elements: 单文档允许发起外部视觉调用（OCR + MinerU + VLM）的唯一图形总数上限。
        max_vlm_elements: 单文档允许路由至高权重多模态大模型（Qwen VLM）的唯一图形上限。
        is_bulk: 是否处于 ``P2_BULK`` 离线批量入库模式（开启时已有完整题注的现场照片免调 VLM）。

    Returns:
        二元组 ``(decisions_by_asset_id, budget_stats)``。
    """
    safe_max_vision = max(0, int(max_vision_elements))
    safe_max_vlm = min(safe_max_vision, max(0, int(max_vlm_elements)))

    unique_candidates = _coalesce_candidates_by_asset(candidates)
    cand_by_id: dict[str, FigureCandidate] = {c.asset_id: c for c in unique_candidates}
    initial_decisions: dict[str, FigureTriageDecision] = {}

    for cand in unique_candidates:
        metrics = analyze_image_metrics(cand.image_bytes, cand.mime_type)
        decision = classify_figure_tier(cand, metrics)
        if is_bulk and decision.tier == FigureTier.PHOTO_CAPTION and decision.qos_weight > 0 and len(cand.caption.strip()) >= 8:
            decision = replace(
                decision,
                preferred_provider="none",
                qos_weight=WEIGHT_ZERO_COST,
                max_tokens=0,
                budget_downgraded=True,
                reason=f"{decision.reason}:bulk_photo_caption_sufficient",
            )
        initial_decisions[cand.asset_id] = decision

    # 筛选真正消耗外部模型算力的唯一候选，并按 (-salience_score, page_no, asset_id) 确定性排序
    active_ids = [aid for aid, dec in initial_decisions.items() if dec.qos_weight > 0]
    active_ids.sort(
        key=lambda aid: (
            -initial_decisions[aid].salience_score,
            cand_by_id[aid].page_no,
            aid,
        ),
    )

    final_decisions = dict(initial_decisions)
    vision_allocated = 0
    vlm_allocated = 0

    for aid in active_ids:
        dec = final_decisions[aid]
        if vision_allocated >= safe_max_vision:
            final_decisions[aid] = replace(
                dec,
                tier=FigureTier.PHOTO_CAPTION,
                preferred_provider="none",
                qos_weight=WEIGHT_ZERO_COST,
                max_tokens=0,
                budget_downgraded=True,
                reason=f"{dec.reason}:doc_vision_budget_capped",
            )
            continue

        if dec.preferred_provider == "qwen_vlm":
            if vlm_allocated < safe_max_vlm:
                vlm_allocated += 1
                vision_allocated += 1
            elif dec.tier == FigureTier.VLM_DIAGRAM or not cand_by_id[aid].caption.strip():
                # VLM 配额耗尽但总视觉配额尚有余量：工程图或无题注图片平滑降级至轻量 OCR 提取文字，避免空占位
                vision_allocated += 1
                final_decisions[aid] = replace(
                    dec,
                    tier=FigureTier.OCR_ONLY,
                    preferred_provider="paddleocr",
                    qos_weight=WEIGHT_OCR_ELEMENT,
                    max_tokens=MAX_TOKENS_OCR,
                    budget_downgraded=True,
                    reason=f"{dec.reason}:vlm_budget_downgraded_to_ocr",
                )
            else:
                final_decisions[aid] = replace(
                    dec,
                    preferred_provider="none",
                    qos_weight=WEIGHT_ZERO_COST,
                    max_tokens=0,
                    budget_downgraded=True,
                    reason=f"{dec.reason}:vlm_budget_downgraded_to_caption",
                )
        else:
            vision_allocated += 1

    tier_counts: dict[str, int] = {tier.value: 0 for tier in FigureTier}
    zero_cost_xml_total = 0
    skipped_decorative_total = 0
    vision_scheduled_total = 0
    vlm_scheduled_total = 0
    ocr_scheduled_total = 0
    formula_scheduled_total = 0
    caption_only_total = 0
    budget_downgraded_total = 0
    estimated_qos_weight_total = 0
    estimated_max_tokens_total = 0

    for dec in final_decisions.values():
        tier_counts[dec.tier.value] = tier_counts.get(dec.tier.value, 0) + 1
        estimated_qos_weight_total += dec.qos_weight
        estimated_max_tokens_total += dec.max_tokens
        if dec.budget_downgraded:
            budget_downgraded_total += 1

        if dec.tier == FigureTier.ZERO_COST_XML:
            zero_cost_xml_total += 1
        elif dec.tier == FigureTier.SKIP_DECORATIVE:
            skipped_decorative_total += 1
        elif dec.qos_weight == 0:
            caption_only_total += 1
        else:
            vision_scheduled_total += 1
            if dec.preferred_provider == "qwen_vlm":
                vlm_scheduled_total += 1
            elif dec.tier == FigureTier.LAYOUT_FORMULA:
                formula_scheduled_total += 1
            else:
                ocr_scheduled_total += 1

    stats: dict[str, Any] = {
        "candidates_total": len(candidates),
        "unique_assets_total": len(unique_candidates),
        "max_vision_elements": safe_max_vision,
        "max_vlm_elements": safe_max_vlm,
        "is_bulk": bool(is_bulk),
        "zero_cost_xml_total": zero_cost_xml_total,
        "skipped_decorative_total": skipped_decorative_total,
        "vision_scheduled_total": vision_scheduled_total,
        "vlm_scheduled_total": vlm_scheduled_total,
        "ocr_scheduled_total": ocr_scheduled_total,
        "formula_scheduled_total": formula_scheduled_total,
        "caption_only_total": caption_only_total,
        "budget_downgraded_total": budget_downgraded_total,
        "estimated_qos_weight_total": estimated_qos_weight_total,
        "estimated_max_tokens_total": estimated_max_tokens_total,
        "tier_counts": tier_counts,
    }
    return final_decisions, stats


def _compact_context_line(text: str, max_chars: int) -> str:
    """折叠空白并按上限裁剪提示词锚定上下文片段。"""
    collapsed = _WHITESPACE_COLLAPSE_PATTERN.sub(" ", text).strip()
    if len(collapsed) <= max_chars:
        return collapsed
    return f"{collapsed[:max_chars].rstrip()}..."


def build_figure_prompt(
    tier: FigureTier,
    *,
    caption: str = "",
    heading_path: str = "",
    surrounding_text: str = "",
) -> str:
    """按分诊层级与文档锚定上下文构造紧凑防幻觉视觉解析提示词（适配 Qwen4 VLM 与 PaddleOCR-VL）。

    Args:
        tier: 目标图形算力分诊等级。
        caption: 已绑定的图题或题注文本。
        heading_path: 图形所在章节祖先路径。
        surrounding_text: 邻近段落引用与正文摘要上下文。

    Returns:
        结构化中文视觉提示词；无需调用视觉模型的层级返回空字符串。
    """
    if tier in (FigureTier.SKIP_DECORATIVE, FigureTier.ZERO_COST_XML):
        return ""

    context_lines: list[str] = []
    clean_heading = _compact_context_line(heading_path, 120)
    clean_caption = _compact_context_line(caption, 140)
    clean_surrounding = _compact_context_line(surrounding_text, 240)

    if clean_heading:
        context_lines.append(f"- 所属章节：{clean_heading}")
    if clean_caption:
        context_lines.append(f"- 图题/题注：{clean_caption}")
    if clean_surrounding:
        context_lines.append(f"- 邻近正文：{clean_surrounding}")

    context_header = ""
    if context_lines:
        joined_ctx = "\n".join(context_lines)
        context_header = f"已知文档上下文（仅供术语消歧，严禁抄袭编造图中不存在的数值）：\n{joined_ctx}\n\n"

    if tier == FigureTier.LAYOUT_FORMULA:
        return (
            f"{context_header}"
            "请精确识别图中的数学/工程计算公式，并遵守以下规则：\n"
            "1. 使用标准 LaTeX 输出公式主体（包裹在 $$ ... $$ 中），严格保留上下标、分式、根号与希腊字母。\n"
            "2. 若图中包含物理量符号说明或编号（如“(3-2)”），在公式下方按原文逐字列出。\n"
            "3. 严禁臆测或补全模糊字符；无法辨认处标注为 [模糊]，不要输出无关寒暄。"
        )

    if tier == FigureTier.OCR_ONLY:
        return (
            f"{context_header}"
            "请逐字精确提取图中的全部可见文字与表格内容，并遵守以下规则：\n"
            "1. 若包含表格或表单，请输出标准 Markdown 管道表格（| 列1 | 列2 |），忠实还原表头与行列对应关系。\n"
            "2. 严格保留所有数值、量纲单位（如 kV、MVA、mm、Ω、MPa）、设备编号（如 #1、φ48.3×3.2）与标准代号。\n"
            "3. 严禁编造、改写或猜测看不清的数字；字迹模糊处统一标记为 [模糊]，仅输出识别结果。"
        )

    if tier == FigureTier.PHOTO_CAPTION:
        return (
            f"{context_header}"
            "请用 1~2 句简练客观的工程语言描述该实景图片的核心设备/构件主体、关键状态及图中可见标识牌文字；"
            "严禁推测图中未直接呈现的参数或结论，看不清的文字标记为 [模糊]。"
        )

    return (
        f"{context_header}"
        "请对这张工程技术示意图/架构图/统计图表执行结构化精确解析，按以下固定段落输出：\n"
        "【图中标注与参数】逐字提取图中的关键尺寸数值、构件/设备名称、节点编号、图例及坐标轴量纲（模糊看不清的数字必须标为 [模糊]，绝对禁止猜测编造）。\n"
        "【结构与逻辑关系】用 2~4 句简明工程语言概述图中的空间布置关系、连接拓扑、工艺流程顺序或曲线变化趋势。\n"
        "【数据明细】仅当图为柱状图/折线图/饼图等统计图表或内嵌参数表时，输出对应的 Markdown 表格；否则省略本段。"
    )


__all__ = [
    "DEFAULT_MAX_FIGURE_PIXELS",
    "MAX_TOKENS_DIAGRAM",
    "MAX_TOKENS_FORMULA",
    "MAX_TOKENS_OCR",
    "MAX_TOKENS_PHOTO",
    "WEIGHT_OCR_ELEMENT",
    "WEIGHT_VLM_ELEMENT",
    "WEIGHT_ZERO_COST",
    "FigureCandidate",
    "FigureMetrics",
    "FigureTier",
    "FigureTriageDecision",
    "analyze_image_metrics",
    "build_figure_prompt",
    "classify_figure_tier",
    "extract_emf_embedded_png",
    "extract_vector_metafile_text",
    "is_attachment_filename_text",
    "is_wmf_or_emf_asset",
    "plan_document_figure_budget",
    "prepare_vlm_image_bytes",
    "render_metafile_to_png",
]
