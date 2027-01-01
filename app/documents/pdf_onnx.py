# -*- coding: utf-8 -*-
"""PR27 免费开源纯 CPU ONNX 数字 PDF 版面检测与无线表结构识别（零 OCR，无 OpenVINO）。"""

from __future__ import annotations

import math
import os
import threading
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import lynxtsr
import pypdfium2.raw as pdfium_c
import rapid_layout
from loguru import logger
from lynxtsr import Table as LynxTable
from lynxtsr import TableReader
from PIL import Image
from rapid_layout import EngineType as LayoutEngineType
from rapid_layout import ModelType as LayoutModelType
from rapid_layout import RapidLayout, RapidLayoutInput

from app.utils.html_table import TableCellSpec, TableGrid

_DEFAULT_LAYOUT_MODEL_NAME = "pp_doc_layoutv2.onnx"
_LYNXTSR_SPLITTER_FILE = "eyes_splitter.onnx"
_LYNXTSR_HEAD_FILE = "head.onnx"
_LYNXTSR_HF_CACHE_DIRNAME = "models--torvexlabs--lynxtsr"

_SINGLETON_LOCK = threading.Lock()
_LAYOUT_ENGINES: dict[tuple[str, int, int], RapidLayout] = {}
_TABLE_ENGINES: dict[tuple[str, int], tuple[TableReader, threading.Lock]] = {}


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


def _has_valid_lynxtsr_dir(directory: Path) -> bool:
    """校验目录内同时存在非空的 ``eyes_splitter.onnx`` 与 ``head.onnx``。"""
    if not directory.is_dir():
        return False
    for filename in (_LYNXTSR_SPLITTER_FILE, _LYNXTSR_HEAD_FILE):
        file_path = directory / filename
        if not file_path.is_file() or file_path.stat().st_size <= 0:
            return False
    return True


def _default_table_model_dir() -> Path | None:
    """按包内 ``models/``、本地 HuggingFace Hub 缓存顺序查找有效的 LynxTSR FP32 权重目录。"""
    pkg_models = Path(lynxtsr.__file__).resolve().parent / "models"
    if _has_valid_lynxtsr_dir(pkg_models):
        return pkg_models

    cache_roots: list[Path] = []
    hf_hub_cache = os.environ.get("HF_HUB_CACHE", "").strip()
    if hf_hub_cache:
        cache_roots.append(Path(hf_hub_cache))
    hf_home = os.environ.get("HF_HOME", "").strip()
    if hf_home:
        cache_roots.append(Path(hf_home) / "hub")
    cache_roots.append(Path.home() / ".cache" / "huggingface" / "hub")

    seen: set[Path] = set()
    for root in cache_roots:
        resolved_root = root.expanduser()
        if resolved_root in seen:
            continue
        seen.add(resolved_root)
        snapshots_dir = resolved_root / _LYNXTSR_HF_CACHE_DIRNAME / "snapshots"
        if not snapshots_dir.is_dir():
            continue
        candidates = sorted(
            (child for child in snapshots_dir.iterdir() if child.is_dir()),
            key=lambda child: child.stat().st_mtime,
            reverse=True,
        )
        for snap in candidates:
            if _has_valid_lynxtsr_dir(snap):
                return snap
    return None


def resolve_table_model_dir(model_dir: str = "", *, offline_strict: bool = True) -> Path | None:
    """解析并校验 LynxTSR 权重目录（含 ``eyes_splitter.onnx`` 与 ``head.onnx``），缺失或空文件时立即抛出 ``FileNotFoundError``。"""
    cleaned = model_dir.strip()
    if cleaned:
        explicit = Path(cleaned)
        if not _has_valid_lynxtsr_dir(explicit):
            raise FileNotFoundError(
                f"LynxTSR 权重目录不存在或缺少有效 {_LYNXTSR_SPLITTER_FILE} / {_LYNXTSR_HEAD_FILE}: {explicit}",
            )
        return explicit
    env_dir = os.environ.get("LYNXTSR_WEIGHTS", "").strip()
    if env_dir:
        explicit_env = Path(env_dir)
        if not _has_valid_lynxtsr_dir(explicit_env):
            raise FileNotFoundError(
                f"LYNXTSR_WEIGHTS 指向的 LynxTSR 权重目录不存在或缺少有效 {_LYNXTSR_SPLITTER_FILE} / {_LYNXTSR_HEAD_FILE}: {explicit_env}",
            )
        return explicit_env
    default_dir = _default_table_model_dir()
    if default_dir is not None:
        return default_dir
    if offline_strict:
        raise FileNotFoundError(
            "KB_OFFLINE_STRICT=true 且缺少有效的本地缓存 LynxTSR 权重目录"
            f"（需同时包含非空 {_LYNXTSR_SPLITTER_FILE} 与 {_LYNXTSR_HEAD_FILE}）。"
            "请预置缓存或设置 PDF_ONNX_TABLE_MODEL_DIR / LYNXTSR_WEIGHTS。",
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
    model_dir: str = "",
    intra_threads: int = 2,
    offline_strict: bool = True,
) -> tuple[TableReader, threading.Lock]:
    """按 ``(model_dir, intra_threads)`` 懒加载并返回 ``(TableReader, Lock)`` 单例。

    ``TableReader`` 在单图推理间复用可变 ``488x488x3`` 缓冲区，调用方必须在持有返回锁时执行 ``read()``。
    """
    resolved = resolve_table_model_dir(model_dir, offline_strict=offline_strict)
    safe_intra = _safe_thread_count(intra_threads)
    cache_key = (str(resolved) if resolved is not None else "", safe_intra)
    with _SINGLETON_LOCK:
        cached = _TABLE_ENGINES.get(cache_key)
        if cached is not None:
            return cached
        reader = TableReader(
            weights=str(resolved) if resolved is not None else None,
            device="cpu",
            build="fp32",
            threads=safe_intra,
        )
        entry = (reader, threading.Lock())
        _TABLE_ENGINES[cache_key] = entry
        return entry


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
    atomic_words: bool = True,
) -> tuple[list[tuple[float, float, float, float]], list[str]]:
    """逐字符从 ``pypdfium2`` 提取表格区域内的文本跨度（含 90°/270° 旋转文字）并映射至裁切像素坐标。

    不调用跨列整行 ``get_rect()``；默认 ``atomic_words=True`` 防止紧邻数字列粘连，同一单元格内词元由 ``LynxTSR.assign()`` 重聚。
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
        all_spans.extend(_split_line_chars_into_spans(line_items, atomic_words=atomic_words))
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


def _snap_col_edges_to_pdf_gutters(
    col_edges: Sequence[float],
    dt_boxes: Sequence[tuple[float, float, float, float]],
    *,
    max_shift_px: float = 8.0,
) -> list[float]:
    """仅当预测内列切线刺穿普通词框时，将其在 ``±max_shift_px`` 内微吸附到最近的零墨空白列缝。

    外边界 ``col_edges[0]`` 与 ``col_edges[-1]`` 保持不变，绝不增删列数；宽跨列表头框不参与切线判定。
    """
    snapped = [float(edge) for edge in col_edges]
    if len(snapped) < 3 or not dt_boxes:
        return snapped

    for idx in range(1, len(snapped) - 1):
        cut_x = snapped[idx]
        left_edge = snapped[idx - 1]
        right_edge = snapped[idx + 1]
        span_limit = 0.7 * max(0.0, right_edge - left_edge)
        normal_boxes = [(float(bx0), float(bx1)) for bx0, _by0, bx1, _by1 in dt_boxes if (float(bx1) - float(bx0)) <= span_limit]
        if not any(bx0 + 1.5 < cut_x < bx1 - 1.5 for bx0, bx1 in normal_boxes):
            continue

        ordered = sorted(normal_boxes, key=lambda pair: (pair[0], pair[1]))
        merged: list[list[float]] = []
        for bx0, bx1 in ordered:
            if not merged or bx0 > merged[-1][1]:
                merged.append([bx0, bx1])
            else:
                merged[-1][1] = max(merged[-1][1], bx1)

        lo = max(left_edge + 2.0, cut_x - max_shift_px)
        hi = min(right_edge - 2.0, cut_x + max_shift_px)
        if lo > hi:
            continue

        candidates = [
            (merged[gap_idx][1] + merged[gap_idx + 1][0]) / 2.0
            for gap_idx in range(len(merged) - 1)
            if lo <= (merged[gap_idx][1] + merged[gap_idx + 1][0]) / 2.0 <= hi
        ]
        if candidates:
            snapped[idx] = min(candidates, key=lambda mid: abs(mid - cut_x))

    return snapped


def extract_table_grid_with_lynxtsr(
    crop_image: Image.Image,
    *,
    dt_boxes: Sequence[tuple[float, float, float, float]],
    texts: Sequence[str],
    page_no: int = 1,
    model_dir: str = "",
    intra_threads: int = 2,
    offline_strict: bool = True,
) -> TableGrid | None:
    """使用 ``LynxTSR``（纯 ONNX Runtime CPU，零 OCR）切分行列与合并格，并回填原生 PDF 词元为 ``TableGrid``。"""
    if crop_image.width <= 0 or crop_image.height <= 0 or not dt_boxes or not texts or len(dt_boxes) != len(texts):
        return None
    reader, lock = get_table_engine(
        model_dir=model_dir,
        intra_threads=intra_threads,
        offline_strict=offline_strict,
    )
    try:
        with lock:
            raw_table = reader.read(crop_image)
    except Exception as exc:  # noqa: BLE001
        logger.debug("LynxTSR 表格结构识别第 {} 页失败: {}", page_no, exc)
        return None
    if raw_table is None or raw_table.n_rows < 2 or raw_table.n_cols < 2:
        return None

    snapped_cols = _snap_col_edges_to_pdf_gutters(raw_table.col_edges, dt_boxes)
    snapped_table = LynxTable(
        grid=raw_table.grid,
        row_edges=list(raw_table.row_edges),
        col_edges=snapped_cols,
        merged=raw_table.merged,
    )
    words = list(zip(texts, dt_boxes, strict=True))
    text_map = snapped_table.assign(words)
    cells = tuple(
        TableCellSpec(
            row=cell.row,
            col=cell.col,
            row_span=cell.row_span,
            col_span=cell.col_span,
            text=text_map.get((cell.row, cell.col), ""),
            is_header=(cell.row == 0),
        )
        for cell in snapped_table.cells
    )
    if not any(cell.text.strip() for cell in cells):
        return None
    return TableGrid(
        num_rows=snapped_table.n_rows,
        num_cols=snapped_table.n_cols,
        cells=cells,
        row_pages=(page_no,) * snapped_table.n_rows,
    )


__all__ = [
    "LayoutRegion",
    "detect_pdf_page_layout",
    "extract_native_table_spans_from_pdfium",
    "extract_table_grid_with_lynxtsr",
    "get_layout_engine",
    "get_table_engine",
    "resolve_layout_model_path",
    "resolve_table_model_dir",
]
