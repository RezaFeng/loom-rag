# -*- coding: utf-8 -*-
"""PR27 免费开源纯 CPU ONNX 数字 PDF 版面检测与无线表结构识别（零 OCR，无 OpenVINO）。"""

from __future__ import annotations

import html
import math
import os
import re
import threading
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import pypdfium2.raw as pdfium_c
import rapid_layout
import rapid_table
from loguru import logger
from PIL import Image
from rapid_layout import EngineType as LayoutEngineType
from rapid_layout import ModelType as LayoutModelType
from rapid_layout import RapidLayout, RapidLayoutInput
from rapid_table import EngineType as TableEngineType
from rapid_table import ModelType as TableModelType
from rapid_table import RapidTable, RapidTableInput

from app.utils.html_table import TableCellSpec, TableGrid, parse_html_table_to_grid

_DEFAULT_LAYOUT_MODEL_NAME = "pp_doc_layoutv2.onnx"
_DEFAULT_TABLE_MODEL_NAME = "slanet-plus.onnx"

_NUMERIC_TOKEN_RE = re.compile(r"^[+-]?(?:\d+(?:\.\d+)?%?|\.\d+%?)(?:[/\-]\d*(?:\.\d+)?%?)*[*†‡]?[kKmMbB]?$|^-+(?:/[\d.*-]+)?$|^[\d.,]+/?$")
_METRIC_CODE_RE = re.compile(r"^[A-Z0-9./*†‡+-]{1,5}$")

_SINGLETON_LOCK = threading.Lock()
_LAYOUT_ENGINES: dict[tuple[str, int, int], RapidLayout] = {}
_TABLE_ENGINES: dict[tuple[str, int, int], RapidTable] = {}


@dataclass(frozen=True, slots=True)
class LayoutRegion:
    """单页版面检测输出区域，同时保留归一化 ``[0, 1000]`` 与像素坐标。"""

    label: str
    bbox_norm: list[int]
    bbox_px: tuple[float, float, float, float]
    score: float


@dataclass(frozen=True, slots=True)
class _PdfCharItem:
    """从 ``pypdfium2`` 提取的单个可见字符及其 PDF 坐标与流间隔特征。"""

    idx: int
    ch: str
    left: float
    bottom: float
    right: float
    top: float
    width: float
    height: float
    cx: float
    cy: float
    pending_break: bool
    pending_spaces: int
    prev_included_idx: int


@dataclass(frozen=True, slots=True)
class _SpanItem:
    """PDF 坐标系内的原子词元或旋转文本跨度。"""

    box: tuple[float, float, float, float]
    text: str
    char_h: float
    pending_break: bool = False
    pending_spaces: int = 0
    prev_included_idx: int = -1
    first_idx: int = -1
    last_idx: int = -1


def _safe_thread_count(requested: int) -> int:
    """将线程数收口到 ``[1, cpu_count]``，避免超出物理核心后被 ORT 退回默认全核。"""
    cpu_count = os.cpu_count() or 1
    return max(1, min(int(requested), cpu_count))


def _default_layout_model_path() -> Path:
    """返回 ``rapid_layout`` 包内默认缓存的 ``pp_doc_layoutv2.onnx`` 路径。"""
    return Path(rapid_layout.__file__).resolve().parent / "models" / _DEFAULT_LAYOUT_MODEL_NAME


def _default_table_model_path() -> Path:
    """返回 ``rapid_table`` 包内默认缓存的 ``slanet-plus.onnx`` 路径。"""
    return Path(rapid_table.__file__).resolve().parent / "models" / _DEFAULT_TABLE_MODEL_NAME


def resolve_layout_model_path(model_path: str = "", *, offline_strict: bool = True) -> Path | None:
    """解析并校验 ``PP_DOC_LAYOUTV2`` ONNX 模型路径，缺失或为空文件时立即抛出 ``FileNotFoundError``。"""
    cleaned = model_path.strip()
    if cleaned:
        explicit = Path(cleaned)
        if not explicit.is_file() or explicit.stat().st_size <= 0:
            raise FileNotFoundError(f"PP_DOC_LAYOUTV2 ONNX 模型文件不存在或为空: {explicit}")
        return explicit
    default_path = _default_layout_model_path()
    if default_path.is_file() and default_path.stat().st_size > 0:
        return default_path
    if offline_strict:
        raise FileNotFoundError(
            f"KB_OFFLINE_STRICT=true 且缺少有效的本地缓存 PP_DOC_LAYOUTV2 模型: {default_path}。请预置缓存或设置 PDF_ONNX_LAYOUT_MODEL_PATH。",
        )
    return None


def resolve_table_model_path(model_path: str = "", *, offline_strict: bool = True) -> Path | None:
    """解析并校验 ``SLANet_plus`` ONNX 模型路径，缺失或为空文件时立即抛出 ``FileNotFoundError``。"""
    cleaned = model_path.strip()
    if cleaned:
        explicit = Path(cleaned)
        if not explicit.is_file() or explicit.stat().st_size <= 0:
            raise FileNotFoundError(f"SLANet_plus ONNX 模型文件不存在或为空: {explicit}")
        return explicit
    default_path = _default_table_model_path()
    if default_path.is_file() and default_path.stat().st_size > 0:
        return default_path
    if offline_strict:
        raise FileNotFoundError(
            f"KB_OFFLINE_STRICT=true 且缺少有效的本地缓存 SLANet_plus 模型: {default_path}。请预置缓存或设置 PDF_ONNX_TABLE_MODEL_PATH。",
        )
    return None


def _build_ort_engine_cfg(intra_threads: int, inter_threads: int) -> dict[str, Any]:
    """构造纯 CPU ONNX Runtime 线程受限且禁用内存 arena 的配置字典。"""
    return {
        "intra_op_num_threads": intra_threads,
        "inter_op_num_threads": inter_threads,
        "enable_cpu_mem_arena": False,
    }


def get_layout_engine(
    *,
    model_path: str = "",
    intra_threads: int = 2,
    inter_threads: int = 1,
    offline_strict: bool = True,
) -> RapidLayout:
    """按 ``(model_path, intra_threads, inter_threads)`` 懒加载并返回 ``PP_DOC_LAYOUTV2`` 单例。"""
    resolved = resolve_layout_model_path(model_path, offline_strict=offline_strict)
    safe_intra = _safe_thread_count(intra_threads)
    safe_inter = _safe_thread_count(inter_threads)
    cache_key = (str(resolved) if resolved is not None else "", safe_intra, safe_inter)
    with _SINGLETON_LOCK:
        engine = _LAYOUT_ENGINES.get(cache_key)
        if engine is not None:
            return engine
        cfg = RapidLayoutInput(
            model_type=LayoutModelType.PP_DOC_LAYOUTV2,
            model_dir_or_path=str(resolved) if resolved is not None else None,
            engine_type=LayoutEngineType.ONNXRUNTIME,
            engine_cfg=_build_ort_engine_cfg(safe_intra, safe_inter),
            conf_thresh=0.45,
            iou_thresh=0.5,
        )
        engine = RapidLayout(cfg=cfg)
        _LAYOUT_ENGINES[cache_key] = engine
        return engine


def get_table_engine(
    *,
    model_path: str = "",
    intra_threads: int = 2,
    inter_threads: int = 1,
    offline_strict: bool = True,
) -> RapidTable:
    """按 ``(model_path, intra_threads, inter_threads)`` 懒加载并返回 ``SLANet_plus``（零 OCR）单例。"""
    resolved = resolve_table_model_path(model_path, offline_strict=offline_strict)
    safe_intra = _safe_thread_count(intra_threads)
    safe_inter = _safe_thread_count(inter_threads)
    cache_key = (str(resolved) if resolved is not None else "", safe_intra, safe_inter)
    with _SINGLETON_LOCK:
        engine = _TABLE_ENGINES.get(cache_key)
        if engine is not None:
            return engine
        cfg = RapidTableInput(
            model_type=TableModelType.SLANETPLUS,
            model_dir_or_path=str(resolved) if resolved is not None else None,
            engine_type=TableEngineType.ONNXRUNTIME,
            engine_cfg=_build_ort_engine_cfg(safe_intra, safe_inter),
            use_ocr=False,
        )
        engine = RapidTable(cfg=cfg)
        _TABLE_ENGINES[cache_key] = engine
        return engine


def detect_pdf_page_layout(
    image: Image.Image,
    *,
    model_path: str = "",
    intra_threads: int = 2,
    inter_threads: int = 1,
    offline_strict: bool = True,
) -> list[LayoutRegion]:
    """对渲染后的数字 PDF 单页图像执行 ``PP_DOC_LAYOUTV2`` 版面检测并返回区域列表。"""
    width, height = image.size
    if width <= 0 or height <= 0:
        return []
    engine = get_layout_engine(
        model_path=model_path,
        intra_threads=intra_threads,
        inter_threads=inter_threads,
        offline_strict=offline_strict,
    )
    output = engine(image)
    boxes = output.boxes or []
    class_names = output.class_names or []
    scores = output.scores or []
    regions: list[LayoutRegion] = []
    for box, label, score in zip(boxes, class_names, scores, strict=False):
        if len(box) < 4:
            continue
        cx0 = max(0.0, min(float(width), float(box[0])))
        cy0 = max(0.0, min(float(height), float(box[1])))
        cx1 = max(0.0, min(float(width), float(box[2])))
        cy1 = max(0.0, min(float(height), float(box[3])))
        if cx1 <= cx0 or cy1 <= cy0:
            continue
        bbox_norm = [
            max(0, min(1000, round(cx0 / width * 1000.0))),
            max(0, min(1000, round(cy0 / height * 1000.0))),
            max(0, min(1000, round(cx1 / width * 1000.0))),
            max(0, min(1000, round(cy1 / height * 1000.0))),
        ]
        regions.append(
            LayoutRegion(
                label=str(label),
                bbox_norm=bbox_norm,
                bbox_px=(cx0, cy0, cx1, cy1),
                score=float(score),
            ),
        )
    return regions


def _cluster_chars_into_lines(chars: list[_PdfCharItem]) -> list[list[_PdfCharItem]]:
    """按 PDF 底部基线与垂直重叠将字符聚合成阅读行（避免小数点因极小高度被拆行）。"""
    if not chars:
        return []
    ordered = sorted(chars, key=lambda item: (-item.cy, item.left))
    lines: list[dict[str, Any]] = []
    for item in ordered:
        best_line: dict[str, Any] | None = None
        best_dist = float("inf")
        is_small = item.height < 3.0
        for line in lines:
            ref_h = float(line["ref_h"])
            ref_cy = float(line["ref_cy"])
            ref_bottom = float(line["ref_bottom"])
            ref_top = float(line["ref_top"])
            if is_small:
                pad = max(1.5, ref_h * 0.25)
                if (ref_bottom - pad) <= item.bottom and item.top <= (ref_top + pad):
                    dist = abs(item.bottom - ref_bottom)
                    if dist < best_dist:
                        best_dist = dist
                        best_line = line
            else:
                max_h = max(ref_h, item.height)
                min_h = min(ref_h, item.height)
                overlap = max(0.0, min(ref_top, item.top) - max(ref_bottom, item.bottom))
                if abs(item.cy - ref_cy) <= max_h * 0.55 or overlap >= min_h * 0.4:
                    dist = abs(item.cy - ref_cy)
                    if dist < best_dist:
                        best_dist = dist
                        best_line = line
        if best_line is not None:
            best_line["items"].append(item)
            if not is_small:
                if best_line["has_tall"]:
                    best_line["ref_h"] = max(float(best_line["ref_h"]), item.height)
                    best_line["ref_bottom"] = min(float(best_line["ref_bottom"]), item.bottom)
                    best_line["ref_top"] = max(float(best_line["ref_top"]), item.top)
                    best_line["ref_cy"] = (float(best_line["ref_bottom"]) + float(best_line["ref_top"])) / 2.0
                else:
                    best_line["has_tall"] = True
                    best_line["ref_h"] = item.height
                    best_line["ref_bottom"] = item.bottom
                    best_line["ref_top"] = item.top
                    best_line["ref_cy"] = item.cy
        else:
            lines.append(
                {
                    "items": [item],
                    "has_tall": not is_small,
                    "ref_h": item.height,
                    "ref_bottom": item.bottom,
                    "ref_top": item.top,
                    "ref_cy": item.cy,
                },
            )
    lines.sort(key=lambda ln: -float(ln["ref_cy"]))
    result: list[list[_PdfCharItem]] = []
    for line in lines:
        line_items: list[_PdfCharItem] = line["items"]
        line_items.sort(key=lambda item: (item.left, -item.top))
        result.append(line_items)
    return result


def _get_char_angle_deg(textpage: Any, idx: int) -> float:
    """读取 ``pypdfium2`` 字符旋转角（归一化到 ``[0, 360)`` 度），替身对象缺失 ``.raw`` 时返 0。"""
    raw_tp = getattr(textpage, "raw", None)
    if raw_tp is None:
        return 0.0
    try:
        angle_rad = float(pdfium_c.FPDFText_GetCharAngle(raw_tp, idx))
    except Exception:  # noqa: BLE001
        return 0.0
    if not math.isfinite(angle_rad):
        return 0.0
    return math.degrees(angle_rad) % 360.0


def _extract_pdf_char_items(
    textpage: Any,
    *,
    page_width: float,
    page_height: float,
    filter_box: Sequence[int],
    padding_norm: int = 4,
) -> tuple[list[_PdfCharItem], list[_PdfCharItem], list[_PdfCharItem]]:
    """逐字符提取表格区域内的水平字符、逆时针 90°（270° 自下而上）及顺时针 90°（90° 自上而下）字符。"""
    fx_min = float(filter_box[0]) - padding_norm
    fy_min = float(filter_box[1]) - padding_norm
    fx_max = float(filter_box[2]) + padding_norm
    fy_max = float(filter_box[3]) + padding_norm

    char_count = int(textpage.count_chars())
    horiz_chars: list[_PdfCharItem] = []
    vert_ccw_chars: list[_PdfCharItem] = []
    vert_cw_chars: list[_PdfCharItem] = []
    pending_break = False
    pending_spaces = 0
    last_included_idx = -1

    for idx in range(char_count):
        ch = str(textpage.get_text_range(idx, 1) or "")
        if not ch:
            continue
        if ch in ("\r", "\n", "\t", "\x00"):
            pending_break = True
            continue
        if ch.isspace():
            pending_spaces += 1
            continue
        try:
            left, bottom, right, top = textpage.get_charbox(idx)
        except Exception:  # noqa: BLE001
            pending_break = True
            continue
        left_f = float(left)
        bottom_f = float(bottom)
        right_f = float(right)
        top_f = float(top)
        if right_f < left_f or top_f < bottom_f or (right_f == left_f and top_f == bottom_f):
            continue
        cx = (left_f + right_f) / 2.0
        cy = (bottom_f + top_f) / 2.0
        nx_center = cx / page_width * 1000.0
        ny_center = (page_height - cy) / page_height * 1000.0
        if not (fx_min <= nx_center <= fx_max and fy_min <= ny_center <= fy_max):
            pending_break = True
            pending_spaces = 0
            continue
        item = _PdfCharItem(
            idx=idx,
            ch=ch,
            left=left_f,
            bottom=bottom_f,
            right=right_f,
            top=top_f,
            width=max(0.5, right_f - left_f),
            height=max(0.5, top_f - bottom_f),
            cx=cx,
            cy=cy,
            pending_break=pending_break,
            pending_spaces=pending_spaces,
            prev_included_idx=last_included_idx,
        )
        angle_deg = _get_char_angle_deg(textpage, idx)
        if abs(angle_deg - 270.0) <= 25.0:
            vert_ccw_chars.append(item)
        elif abs(angle_deg - 90.0) <= 25.0:
            vert_cw_chars.append(item)
        else:
            horiz_chars.append(item)
        pending_break = False
        pending_spaces = 0
        last_included_idx = idx

    return horiz_chars, vert_ccw_chars, vert_cw_chars


def _cluster_vertical_chars_into_spans(
    chars: list[_PdfCharItem],
    *,
    bottom_to_top: bool,
) -> list[_SpanItem]:
    """将 90°/270° 旋转文本按 X 通道聚类并沿阅读方向合并为完整竖排标签跨度。"""
    if not chars:
        return []
    ordered = sorted(chars, key=lambda item: (item.cx, item.cy if bottom_to_top else -item.cy))
    tracks: list[dict[str, Any]] = []
    for item in ordered:
        best_track: dict[str, Any] | None = None
        best_dist = float("inf")
        is_narrow = item.width < 3.0
        for track in tracks:
            ref_w = float(track["ref_w"])
            ref_cx = float(track["ref_cx"])
            ref_left = float(track["ref_left"])
            ref_right = float(track["ref_right"])
            if is_narrow:
                pad = max(1.5, ref_w * 0.25)
                if (ref_left - pad) <= item.left and item.right <= (ref_right + pad):
                    dist = abs(item.cx - ref_cx)
                    if dist < best_dist:
                        best_dist = dist
                        best_track = track
            else:
                max_w = max(ref_w, item.width)
                min_w = min(ref_w, item.width)
                overlap = max(0.0, min(ref_right, item.right) - max(ref_left, item.left))
                if abs(item.cx - ref_cx) <= max_w * 0.55 or overlap >= min_w * 0.4:
                    dist = abs(item.cx - ref_cx)
                    if dist < best_dist:
                        best_dist = dist
                        best_track = track
        if best_track is not None:
            best_track["items"].append(item)
            if not is_narrow:
                if best_track["has_wide"]:
                    best_track["ref_w"] = max(float(best_track["ref_w"]), item.width)
                    best_track["ref_left"] = min(float(best_track["ref_left"]), item.left)
                    best_track["ref_right"] = max(float(best_track["ref_right"]), item.right)
                    best_track["ref_cx"] = (float(best_track["ref_left"]) + float(best_track["ref_right"])) / 2.0
                else:
                    best_track["has_wide"] = True
                    best_track["ref_w"] = item.width
                    best_track["ref_left"] = item.left
                    best_track["ref_right"] = item.right
                    best_track["ref_cx"] = item.cx
        else:
            tracks.append(
                {
                    "items": [item],
                    "has_wide": not is_narrow,
                    "ref_w": item.width,
                    "ref_left": item.left,
                    "ref_right": item.right,
                    "ref_cx": item.cx,
                },
            )

    spans: list[_SpanItem] = []

    def _emit_vertical(span_chars: list[_PdfCharItem], text_parts: list[str]) -> None:
        cleaned = " ".join("".join(text_parts).split()).strip()
        if not cleaned or not span_chars:
            return
        sl = min(c.left for c in span_chars)
        sb = min(c.bottom for c in span_chars)
        sr = max(c.right for c in span_chars)
        st = max(c.top for c in span_chars)
        ref_w = max(c.width for c in span_chars)
        spans.append(
            _SpanItem(
                box=(sl, sb, sr, st),
                text=cleaned,
                char_h=ref_w,
                first_idx=span_chars[0].idx,
                last_idx=span_chars[-1].idx,
            ),
        )

    for track in tracks:
        t_items: list[_PdfCharItem] = track["items"]
        t_items.sort(key=lambda item: item.cy if bottom_to_top else -item.cy)
        cur_chars: list[_PdfCharItem] = [t_items[0]]
        cur_text: list[str] = [t_items[0].ch]
        span_edge = t_items[0].top if bottom_to_top else t_items[0].bottom
        span_ref_w = t_items[0].width
        for item in t_items[1:]:
            prev = cur_chars[-1]
            eff_w = max(span_ref_w, item.width) if item.width >= 3.0 else span_ref_w
            y_gap = (item.bottom - span_edge) if bottom_to_top else (span_edge - item.top)
            adjacent_in_stream = item.prev_included_idx == prev.idx
            stream_break = adjacent_in_stream and (item.pending_break or item.pending_spaces >= 2)
            col_gap_limit = max(eff_w * 1.1, 4.0)
            tight_merge_limit = max(eff_w * 0.75, 2.5)
            has_single_space = adjacent_in_stream and item.pending_spaces == 1
            if stream_break or y_gap > col_gap_limit or (y_gap > tight_merge_limit and not has_single_space):
                _emit_vertical(cur_chars, cur_text)
                cur_chars = [item]
                cur_text = [item.ch]
                span_edge = item.top if bottom_to_top else item.bottom
                span_ref_w = item.width
                continue
            word_gap = max(eff_w * 0.42, 2.2)
            if (has_single_space or y_gap > word_gap) and cur_text[-1] != " ":
                cur_text.append(" ")
            cur_text.append(item.ch)
            cur_chars.append(item)
            span_edge = max(span_edge, item.top) if bottom_to_top else min(span_edge, item.bottom)
            if item.width >= 3.0:
                span_ref_w = max(span_ref_w, item.width)
        _emit_vertical(cur_chars, cur_text)
    return spans


def _split_line_chars_into_spans(
    line_items: list[_PdfCharItem],
    *,
    atomic_words: bool,
) -> list[_SpanItem]:
    """将单条水平阅读行切分为单元格级跨度或原子词元（供列轨道投影与合并格重建使用）。"""
    if not line_items:
        return []
    spans: list[_SpanItem] = []

    def _emit(span_chars: list[_PdfCharItem], span_text: str) -> None:
        cleaned = " ".join(span_text.split()).strip()
        if not cleaned or not span_chars:
            return
        first = span_chars[0]
        last = span_chars[-1]
        sl = min(item.left for item in span_chars)
        sb = min(item.bottom for item in span_chars)
        sr = max(item.right for item in span_chars)
        st = max(item.top for item in span_chars)
        tall_heights = [item.height for item in span_chars if item.height >= 3.0]
        char_h = max(tall_heights) if tall_heights else max(item.height for item in span_chars)
        spans.append(
            _SpanItem(
                box=(sl, sb, sr, st),
                text=cleaned,
                char_h=char_h,
                pending_break=first.pending_break,
                pending_spaces=first.pending_spaces,
                prev_included_idx=first.prev_included_idx,
                first_idx=first.idx,
                last_idx=last.idx,
            ),
        )

    cur_chars: list[_PdfCharItem] = [line_items[0]]
    cur_text: list[str] = [line_items[0].ch]
    span_right = line_items[0].right
    span_ref_h = line_items[0].height
    for item in line_items[1:]:
        prev = cur_chars[-1]
        eff_h = max(span_ref_h, item.height) if item.height >= 3.0 else span_ref_h
        x_gap = item.left - span_right
        adjacent_in_stream = item.prev_included_idx == prev.idx
        stream_break = adjacent_in_stream and (item.pending_break or item.pending_spaces >= 2)
        has_single_space = adjacent_in_stream and item.pending_spaces == 1
        if atomic_words:
            # 原子词元模式：按普通词间空白拆开以防宽列标题或紧邻数字列粘连，随后再做散文列合并
            split_limit = max(eff_h * 0.36, 1.8) if has_single_space else max(eff_h * 0.50, 2.2)
            should_split = stream_break or x_gap > split_limit
        else:
            col_gap_limit = max(eff_h * 1.1, 4.0)
            tight_merge_limit = max(eff_h * 0.75, 2.5)
            should_split = stream_break or x_gap > col_gap_limit or (x_gap > tight_merge_limit and not has_single_space)
        if should_split:
            _emit(cur_chars, "".join(cur_text))
            cur_chars = [item]
            cur_text = [item.ch]
            span_right = item.right
            span_ref_h = item.height
            continue
        word_gap = max(eff_h * 0.42, 2.2)
        if (has_single_space or x_gap > word_gap) and cur_text[-1] != " ":
            cur_text.append(" ")
        cur_text.append(item.ch)
        cur_chars.append(item)
        span_right = max(span_right, item.right)
        if item.height >= 3.0:
            span_ref_h = max(span_ref_h, item.height)
    _emit(cur_chars, "".join(cur_text))
    return spans


def extract_native_table_spans_from_pdfium(
    textpage: Any,
    *,
    page_width: float,
    page_height: float,
    crop_bbox_norm: Sequence[int],
    crop_width: int,
    crop_height: int,
    table_bbox_norm: Sequence[int] | None = None,
    padding_norm: int = 4,
) -> tuple[list[tuple[float, float, float, float]], list[str]]:
    """逐字符从 ``pypdfium2`` 提取表格区域内的单元格级文本跨度（含 90°/270° 旋转文字）并映射至裁切像素坐标。

    不调用跨列整行 ``get_rect()``，避免 booktabs 三线表与无线表的多列文字粘连。
    """
    if page_width <= 0 or page_height <= 0 or crop_width <= 0 or crop_height <= 0 or len(crop_bbox_norm) != 4:
        return [], []
    filter_box = table_bbox_norm if table_bbox_norm is not None and len(table_bbox_norm) == 4 else crop_bbox_norm
    horiz_chars, vert_ccw_chars, vert_cw_chars = _extract_pdf_char_items(
        textpage,
        page_width=page_width,
        page_height=page_height,
        filter_box=filter_box,
        padding_norm=padding_norm,
    )
    all_spans: list[_SpanItem] = []
    for line_items in _cluster_chars_into_lines(horiz_chars):
        all_spans.extend(_split_line_chars_into_spans(line_items, atomic_words=False))
    all_spans.extend(_cluster_vertical_chars_into_spans(vert_ccw_chars, bottom_to_top=True))
    all_spans.extend(_cluster_vertical_chars_into_spans(vert_cw_chars, bottom_to_top=False))
    if not all_spans:
        return [], []

    norm_w = max(1e-6, float(crop_bbox_norm[2] - crop_bbox_norm[0]))
    norm_h = max(1e-6, float(crop_bbox_norm[3] - crop_bbox_norm[1]))
    dt_boxes: list[tuple[float, float, float, float]] = []
    texts: list[str] = []
    for span in all_spans:
        sl, sb, sr, st = span.box
        fnx0 = sl / page_width * 1000.0
        fnx1 = sr / page_width * 1000.0
        fny0 = (page_height - st) / page_height * 1000.0
        fny1 = (page_height - sb) / page_height * 1000.0
        px0 = max(0.0, min(float(crop_width), (fnx0 - crop_bbox_norm[0]) / norm_w * crop_width))
        px1 = max(0.0, min(float(crop_width), (fnx1 - crop_bbox_norm[0]) / norm_w * crop_width))
        py0 = max(0.0, min(float(crop_height), (fny0 - crop_bbox_norm[1]) / norm_h * crop_height))
        py1 = max(0.0, min(float(crop_height), (fny1 - crop_bbox_norm[1]) / norm_h * crop_height))
        if px1 <= px0:
            px1 = min(float(crop_width), px0 + 1.0)
        if py1 <= py0:
            py1 = min(float(crop_height), py0 + 1.0)
        dt_boxes.append((px0, py0, px1, py1))
        texts.append(span.text)
    return dt_boxes, texts


def _is_numeric_like(text: str) -> bool:
    """判定词元是否为数值、百分比、分数、置信度或缺失占位符 ``-``。"""
    cleaned = text.strip()
    if not cleaned:
        return False
    return bool(_NUMERIC_TOKEN_RE.match(cleaned))


def _is_metric_or_numeric_token(text: str) -> bool:
    """判定词元是否为数值或短指标缩写（如 ``EM``、``F1``、``B-1``、``QB-1``、``R-L``）。"""
    cleaned = text.strip()
    if not cleaned:
        return False
    if _is_numeric_like(cleaned):
        return True
    return bool(_METRIC_CODE_RE.match(cleaned) and (any(ch.isdigit() for ch in cleaned) or "-" in cleaned or len(cleaned) <= 3))


def _merge_intervals(intervals: Sequence[tuple[float, float]], *, min_overlap: float = 0.5) -> list[list[float]]:
    """合并水平重叠超过 ``min_overlap`` 的区间（严格隔离紧邻数字列）。"""
    ordered = sorted(intervals, key=lambda pair: (pair[0], pair[1]))
    merged: list[list[float]] = []
    for x0, x1 in ordered:
        if not merged or x0 >= merged[-1][1] - min_overlap:
            merged.append([x0, x1])
        else:
            merged[-1][1] = max(merged[-1][1], x1)
    return merged


def _merge_prose_column_tracks(
    tracks: list[list[float]],
    rows: list[dict[str, Any]],
    median_char_h: float,
) -> list[list[float]]:
    """将仅被正常单空格隔开的相邻散文文本列（如 ``BART better``、``OpenAI GPT``）合并为单列。"""
    if len(tracks) < 2:
        return tracks

    def _track_for_span(sp: _SpanItem, cur_tracks: list[list[float]]) -> int:
        bx0, bx1 = sp.box[0], sp.box[2]
        best_idx = 0
        best_ov = -1.0
        for ci, (tx0, tx1) in enumerate(cur_tracks):
            ov = min(bx1, tx1) - max(bx0, tx0)
            if ov > best_ov:
                best_ov = ov
                best_idx = ci
        if best_ov > 0:
            return best_idx
        bc = (bx0 + bx1) / 2.0
        return min(range(len(cur_tracks)), key=lambda i: abs(bc - (cur_tracks[i][0] + cur_tracks[i][1]) / 2.0))

    changed = True
    cur = [list(t) for t in tracks]
    while changed and len(cur) >= 2:
        changed = False
        track_tokens: list[list[str]] = [[] for _ in cur]
        pair_gaps: dict[int, list[tuple[float, float, int]]] = {}
        for row in rows:
            toks: list[_SpanItem] = row["tokens"]
            assigned = [_track_for_span(sp, cur) for sp in toks]
            for sp, ci in zip(toks, assigned, strict=True):
                track_tokens[ci].append(sp.text)
            for idx in range(len(toks) - 1):
                ci = assigned[idx]
                cj = assigned[idx + 1]
                if cj == ci + 1:
                    sp_a, sp_b = toks[idx], toks[idx + 1]
                    gap = sp_b.box[0] - sp_a.box[2]
                    eff_h = max(sp_a.char_h, sp_b.char_h, median_char_h)
                    adj_spaces = sp_b.pending_spaces if sp_b.prev_included_idx == sp_a.last_idx else 0
                    pair_gaps.setdefault(ci, []).append((gap, eff_h, adj_spaces))

        for i in range(len(cur) - 1):
            t_gap = cur[i + 1][0] - cur[i][1]
            if t_gap > max(median_char_h * 0.72, 3.6):
                continue
            obs = pair_gaps.get(i, [])
            if not obs:
                continue
            left_toks = track_tokens[i]
            right_toks = track_tokens[i + 1]
            left_metric_ratio = sum(1 for t in left_toks if _is_metric_or_numeric_token(t)) / max(1, len(left_toks))
            right_metric_ratio = sum(1 for t in right_toks if _is_metric_or_numeric_token(t)) / max(1, len(right_toks))
            if left_metric_ratio >= 0.55 and right_metric_ratio >= 0.55:
                continue
            # 保护纯指标右列不并入左侧模型名，同时允许 'OpenAI GPT' / 'RAG better' / 'Pre-OpenAI SOTA' 等短文本列合并
            if right_metric_ratio >= 0.75:
                continue
            max_prose_gap = all(gap <= max(eff_h * 0.62, 3.2) and spaces <= 1 for gap, eff_h, spaces in obs)
            if max_prose_gap:
                cur[i] = [cur[i][0], cur[i + 1][1]]
                del cur[i + 1]
                changed = True
                break
    return cur


def _group_row_tokens_for_spanning(
    tokens: list[_SpanItem],
    tracks: list[list[float]],
    median_char_h: float,
) -> list[_SpanItem]:
    """在稀疏行（标题行/小节行）中将连续纯散文短语聚合成跨列短语，保留数字与指标分列。"""
    if len(tokens) < 2 or len(tokens) >= len(tracks):
        return tokens
    grouped: list[_SpanItem] = []
    buf: list[_SpanItem] = [tokens[0]]
    for tok in tokens[1:]:
        prev = buf[-1]
        gap = tok.box[0] - prev.box[2]
        eff_h = max(prev.char_h, tok.char_h, median_char_h)
        adj_spaces = tok.pending_spaces if tok.prev_included_idx == prev.last_idx else 0
        # 相邻词间距小且两侧均非纯数值/占位符时合并为一个连续短语（如 Top Leaderboard Systems (Dev) / Exact Match）
        can_join = (
            gap <= max(eff_h * 0.68, 3.6)
            and adj_spaces <= 1
            and not _is_numeric_like(prev.text)
            and not _is_numeric_like(tok.text)
            and not (_is_metric_or_numeric_token(prev.text) and _is_metric_or_numeric_token(tok.text))
        )
        if can_join:
            buf.append(tok)
        else:
            grouped.append(_merge_span_group(buf))
            buf = [tok]
    grouped.append(_merge_span_group(buf))
    return grouped


def _merge_span_group(items: list[_SpanItem]) -> _SpanItem:
    """将连续的 ``_SpanItem`` 合并为单个跨度。"""
    if len(items) == 1:
        return items[0]
    return _SpanItem(
        box=(
            min(sp.box[0] for sp in items),
            min(sp.box[1] for sp in items),
            max(sp.box[2] for sp in items),
            max(sp.box[3] for sp in items),
        ),
        text=" ".join(sp.text for sp in items),
        char_h=max(sp.char_h for sp in items),
        first_idx=items[0].first_idx,
        last_idx=items[-1].last_idx,
    )


def _match_span_track_range(
    span: _SpanItem,
    tracks: list[list[float]],
    *,
    allow_span: bool,
    min_col: int = 0,
    max_col: int | None = None,
) -> tuple[int, int]:
    """将单个文本跨度映射至 ``[c_start, c_end]`` 列轨道闭区间。"""
    limit_hi = (len(tracks) - 1) if max_col is None else max_col
    bx0, bx1 = span.box[0], span.box[2]
    bw = max(0.5, bx1 - bx0)
    overlaps: list[tuple[int, float, float, float]] = []
    for ci in range(min_col, limit_hi + 1):
        tx0, tx1 = tracks[ci]
        ov = min(bx1, tx1) - max(bx0, tx0)
        if ov > 0:
            tw = max(0.5, tx1 - tx0)
            overlaps.append((ci, ov, ov / tw, ov / bw))
    if not overlaps:
        bc = (bx0 + bx1) / 2.0
        if allow_span:
            padded_hits = [ci for ci in range(min_col, limit_hi + 1) if min(bx1 + 3.5, tracks[ci][1]) - max(bx0 - 3.5, tracks[ci][0]) > 0]
            if len(padded_hits) >= 2:
                return min(padded_hits), max(padded_hits)
        nearest = min(range(min_col, limit_hi + 1), key=lambda i: abs(bc - (tracks[i][0] + tracks[i][1]) / 2.0))
        return nearest, nearest
    if allow_span:
        sig = [ci for ci, _ov, r_t, r_b in overlaps if r_t >= 0.15 or r_b >= 0.22]
        if len(sig) == 1:
            # 居中跨双列表头（如 Dev / Test / Jeopardy）可能仅略微碰到邻列或落在列间空白带，按中心距对称判定跨列
            c = sig[0]
            bc = (bx0 + bx1) / 2.0
            own_c = (tracks[c][0] + tracks[c][1]) / 2.0
            if c - 1 >= min_col and bx0 < tracks[c][0] - 4.0:
                left_gap = tracks[c][0] - tracks[c - 1][1]
                pair_mid = (tracks[c - 1][0] + tracks[c][1]) / 2.0
                if abs(bc - pair_mid) + 1.0 < abs(bc - own_c) and bx0 <= tracks[c - 1][1] + left_gap * 0.65:
                    return c - 1, c
            if c + 1 <= limit_hi and bx1 > tracks[c][1] + 4.0:
                right_gap = tracks[c + 1][0] - tracks[c][1]
                pair_mid = (tracks[c][0] + tracks[c + 1][1]) / 2.0
                if abs(bc - pair_mid) + 1.0 < abs(bc - own_c) and bx1 >= tracks[c][1] + right_gap * 0.35:
                    return c, c + 1
        if len(sig) >= 2:
            return min(sig), max(sig)
    best_ci = max(overlaps, key=lambda item: item[1])[0]
    return best_ci, best_ci


def reconstruct_native_digital_table_grid(
    textpage: Any,
    *,
    page_width: float,
    page_height: float,
    table_bbox_norm: Sequence[int],
    page_no: int = 1,
    padding_norm: int = 4,
) -> TableGrid | None:
    r"""基于原生 PDFium 字符坐标投影重建数字 PDF 无线/三线表 ``TableGrid``（含 ``col_span`` 与 ``\\multirow{2}``）。"""
    if page_width <= 0 or page_height <= 0 or len(table_bbox_norm) != 4:
        return None
    horiz_chars, vert_ccw_chars, vert_cw_chars = _extract_pdf_char_items(
        textpage,
        page_width=page_width,
        page_height=page_height,
        filter_box=table_bbox_norm,
        padding_norm=padding_norm,
    )
    if not horiz_chars:
        return None
    char_heights = sorted(c.height for c in horiz_chars if c.height >= 3.0)
    median_char_h = char_heights[len(char_heights) // 2] if char_heights else 8.0

    rows: list[dict[str, Any]] = []
    for line_items in _cluster_chars_into_lines(horiz_chars):
        toks = _split_line_chars_into_spans(line_items, atomic_words=True)
        if not toks:
            continue
        y0 = min(sp.box[1] for sp in toks)
        y1 = max(sp.box[3] for sp in toks)
        rows.append({"tokens": toks, "y0": y0, "y1": y1, "cy": (y0 + y1) / 2.0})
    if len(rows) < 2:
        return None
    rows.sort(key=lambda r: -float(r["cy"]))

    multi_counts = sorted(len(r["tokens"]) for r in rows if len(r["tokens"]) >= 2)
    if not multi_counts:
        return None
    median_multi = multi_counts[len(multi_counts) // 2]
    anchor_min = max(2, median_multi - 1)
    body_candidates = [r for idx, r in enumerate(rows) if (idx >= 1 or len(rows) < 4) and len(r["tokens"]) >= anchor_min]
    anchor_rows = body_candidates if len(body_candidates) >= 2 else [r for r in rows if len(r["tokens"]) >= anchor_min]
    if not anchor_rows:
        anchor_rows = [r for r in rows if len(r["tokens"]) >= 2]

    anchor_intervals = [(sp.box[0], sp.box[2]) for r in anchor_rows for sp in r["tokens"]]
    tracks = _merge_intervals(anchor_intervals, min_overlap=0.5)
    # 仅补充严格落在左右外侧边界之外的稀疏正文列（如 RAG 表 1 最左 Closed/Book/Open 列），避免居中跨列表头造出空列
    outer_lo, outer_hi = tracks[0][0], tracks[-1][1]
    extra_intervals: list[tuple[float, float]] = [
        (sp.box[0], sp.box[2])
        for r_idx, r in enumerate(rows)
        if (r_idx >= 1 or len(rows) < 4) and len(r["tokens"]) >= 2
        for sp in r["tokens"]
        if sp.box[2] < outer_lo - 0.5 or sp.box[0] > outer_hi + 0.5
    ]
    if extra_intervals:
        tracks = _merge_intervals([(t[0], t[1]) for t in tracks] + extra_intervals, min_overlap=0.5)
    tracks = _merge_prose_column_tracks(tracks, rows, median_char_h)
    num_cols = len(tracks)
    if num_cols < 2 or num_cols > 20:
        return None

    mapped_rows: list[dict[str, Any]] = []
    for row in rows:
        row_spans = _group_row_tokens_for_spanning(row["tokens"], tracks, median_char_h)
        allow_span = len(row_spans) < num_cols
        placed: dict[int, tuple[int, int, str]] = {}  # col -> (col_span, row_span, text)
        raw_ranges = [_match_span_track_range(sp, tracks, allow_span=allow_span) for sp in row_spans]
        # 仅在跨度彼此重叠时裁切右边界，避免多词标签（如 Pre-OpenAI SOTA / T5-11B [52] / BART better）被迫向右顺延
        span_ranges: list[tuple[int, int, _SpanItem]] = []
        for idx, (sp, (c0, c1)) in enumerate(zip(row_spans, raw_ranges, strict=True)):
            if c1 > c0 and idx + 1 < len(raw_ranges):
                next_c0 = raw_ranges[idx + 1][0]
                if c1 >= next_c0:
                    c1 = max(c0, next_c0 - 1)
            span_ranges.append((c0, c1, sp))
        for c0, c1, sp in span_ranges:
            if c0 in placed:
                old_cs, old_rs, old_txt = placed[c0]
                placed[c0] = (max(old_cs, c1 - c0 + 1), old_rs, f"{old_txt} {sp.text}".strip())
            else:
                placed[c0] = (c1 - c0 + 1, 1, sp.text)
        mapped_rows.append({"y0": float(row["y0"]), "y1": float(row["y1"]), "cy": float(row["cy"]), "cells": placed})

    # 检测 LaTeX \multirow{2} 骑缝中间行（如 RAG T2 的 72.5/89.5、T6 的 75.1/91.6）
    compact_rows: list[dict[str, Any]] = []
    idx = 0
    while idx < len(mapped_rows):
        if 0 < idx < len(mapped_rows) - 1 and compact_rows:
            prev_r = compact_rows[-1]
            cur_r = mapped_rows[idx]
            nxt_r = mapped_rows[idx + 1]
            cur_cols = {c for c, (_cs, _rs, txt) in cur_r["cells"].items() if txt.strip()}
            prev_cols = set(prev_r["cells"].keys())
            nxt_cols = set(nxt_r["cells"].keys())
            prev_covered = {cc for c, (cs, _rs, _t) in prev_r["cells"].items() for cc in range(c, c + cs)}
            nxt_covered = {cc for c, (cs, _rs, _t) in nxt_r["cells"].items() for cc in range(c, c + cs)}
            d_up = prev_r["cy"] - cur_r["cy"]
            d_dn = cur_r["cy"] - nxt_r["cy"]
            prev_h = max(1.0, prev_r["y1"] - prev_r["y0"])
            if (
                cur_cols
                and cur_cols.isdisjoint(prev_covered)
                and cur_cols.isdisjoint(nxt_covered)
                and len(prev_cols & nxt_cols) >= 2
                and d_up > 0
                and d_dn > 0
                and min(d_up, d_dn) / max(d_up, d_dn) >= 0.45
                and (d_up + d_dn) <= max(18.0, prev_h * 3.2)
            ):
                for c, (cs, _rs, txt) in cur_r["cells"].items():
                    if not txt.strip():
                        continue
                    safe_cs = 1
                    for dc in range(1, cs):
                        if (c + dc) not in prev_covered and (c + dc) not in nxt_covered:
                            safe_cs += 1
                        else:
                            break
                    prev_r["cells"][c] = (safe_cs, 2, txt)
                    for dc in range(safe_cs):
                        prev_covered.add(c + dc)
                        nxt_covered.add(c + dc)
                idx += 1
                continue
        compact_rows.append(mapped_rows[idx])
        idx += 1

    num_rows = len(compact_rows)
    if num_rows < 2:
        return None

    # 将 90°/270° 旋转竖排标签挂接至对应列轨道及跨行区间
    vertical_spans = _cluster_vertical_chars_into_spans(vert_ccw_chars, bottom_to_top=True) + _cluster_vertical_chars_into_spans(
        vert_cw_chars,
        bottom_to_top=False,
    )
    for vsp in vertical_spans:
        vc, _ = _match_span_track_range(vsp, tracks, allow_span=False)
        vb, vt = vsp.box[1], vsp.box[3]
        hit_rows = [ri for ri, rr in enumerate(compact_rows) if min(vt, rr["y1"]) - max(vb, rr["y0"]) > 0]
        if not hit_rows:
            vcy = (vb + vt) / 2.0
            hit_rows = [min(range(num_rows), key=lambda ri: abs(vcy - compact_rows[ri]["cy"]))]
        r_start, r_end = min(hit_rows), max(hit_rows)
        rs = r_end - r_start + 1
        target_row = compact_rows[r_start]
        if vc in target_row["cells"]:
            old_cs, old_rs, old_txt = target_row["cells"][vc]
            target_row["cells"][vc] = (old_cs, max(old_rs, rs), f"{old_txt} {vsp.text}".strip())
        else:
            target_row["cells"][vc] = (1, rs, vsp.text)

    # 输出无碰撞覆盖完整 num_rows × num_cols 的 TableGrid
    covered: set[tuple[int, int]] = set()
    final_cells: list[TableCellSpec] = []
    for ri, rr in enumerate(compact_rows):
        for ci in sorted(rr["cells"].keys()):
            if ci < 0 or ci >= num_cols or (ri, ci) in covered:
                continue
            cs, rs, txt = rr["cells"][ci]
            safe_cs = 1
            for dc in range(1, min(cs, num_cols - ci)):
                if (ri, ci + dc) in covered:
                    break
                safe_cs += 1
            safe_rs = 1
            for dr in range(1, min(rs, num_rows - ri)):
                if any((ri + dr, ci + dc) in covered for dc in range(safe_cs)):
                    break
                safe_rs += 1
            for dr in range(safe_rs):
                for dc in range(safe_cs):
                    covered.add((ri + dr, ci + dc))
            final_cells.append(TableCellSpec(row=ri, col=ci, row_span=safe_rs, col_span=safe_cs, text=txt, is_header=(ri == 0)))
    final_cells.extend(
        TableCellSpec(row=ri, col=ci, text="", is_header=(ri == 0)) for ri in range(num_rows) for ci in range(num_cols) if (ri, ci) not in covered
    )
    if not any(cell.text.strip() for cell in final_cells):
        return None
    final_cells.sort(key=lambda cell: (cell.row, cell.col))
    return TableGrid(
        num_rows=num_rows,
        num_cols=num_cols,
        cells=tuple(final_cells),
        row_pages=(page_no,) * num_rows,
    )


def extract_table_grid_with_slanet(
    crop_image: Image.Image,
    *,
    dt_boxes: Sequence[tuple[float, float, float, float]],
    texts: Sequence[str],
    page_no: int = 1,
    model_path: str = "",
    intra_threads: int = 2,
    inter_threads: int = 1,
    offline_strict: bool = True,
) -> TableGrid | None:
    """使用 ``SLANet_plus``（``use_ocr=False``）识别表结构并回填原生 PDF 跨度为 ``TableGrid``。

    直接调用 ``table_structure`` 与 ``table_matcher``，规避 ``RapidTable.__call__()`` 在
    ``use_ocr=False`` 时跳过匹配并返回空 ``pred_htmls`` 的行为。
    """
    if crop_image.width <= 0 or crop_image.height <= 0 or not dt_boxes or len(dt_boxes) != len(texts):
        return None
    engine = get_table_engine(
        model_path=model_path,
        intra_threads=intra_threads,
        inter_threads=inter_threads,
        offline_strict=offline_strict,
    )
    img_bgr = np.asarray(crop_image.convert("RGB"))[:, :, ::-1].copy()
    try:
        pred_structures, cell_bboxes = engine.table_structure([img_bgr])
        if not pred_structures or not cell_bboxes or len(cell_bboxes[0]) == 0:
            return None
        box_arr = np.asarray(dt_boxes, dtype=np.float32).reshape(-1, 4)
        rec_res = [(html.escape(text, quote=False), 1.0) for text in texts]
        pred_htmls = engine.table_matcher(pred_structures, cell_bboxes, [box_arr], [rec_res])
    except Exception as exc:  # noqa: BLE001
        logger.debug("SLANet_plus 表格结构匹配第 {} 页失败: {}", page_no, exc)
        return None
    if not pred_htmls or not pred_htmls[0]:
        return None
    grid = parse_html_table_to_grid(str(pred_htmls[0]))
    if grid is None or grid.num_rows < 2 or grid.num_cols < 2:
        return None
    if not any(cell.text.strip() for cell in grid.cells):
        return None
    return TableGrid(
        num_rows=grid.num_rows,
        num_cols=grid.num_cols,
        cells=grid.cells,
        title=grid.title,
        row_pages=(page_no,) * grid.num_rows,
        explicit_vmerge_only=grid.explicit_vmerge_only,
    )


__all__ = [
    "LayoutRegion",
    "detect_pdf_page_layout",
    "extract_native_table_spans_from_pdfium",
    "extract_table_grid_with_slanet",
    "get_layout_engine",
    "get_table_engine",
    "reconstruct_native_digital_table_grid",
    "resolve_layout_model_path",
    "resolve_table_model_path",
]
