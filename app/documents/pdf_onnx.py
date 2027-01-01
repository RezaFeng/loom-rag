# -*- coding: utf-8 -*-
"""PR27 免费开源纯 CPU ONNX 数字 PDF 版面检测与无线表结构识别（零 OCR，无 OpenVINO）。"""

from __future__ import annotations

import contextlib
import ctypes
import math
import os
import statistics
import threading
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

import lynxtsr
import numpy as np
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
from app.utils.image_ops import clamp_thread_count

_DEFAULT_LAYOUT_MODEL_NAME = "pp_doc_layoutv2.onnx"
_LYNXTSR_SPLITTER_FILE = "eyes_splitter.onnx"
_LYNXTSR_HEAD_FILE = "head.onnx"
_LYNXTSR_HF_CACHE_DIRNAME = "models--torvexlabs--lynxtsr"

_SINGLETON_LOCK = threading.Lock()
_LAYOUT_ENGINES: dict[tuple[str, int, int], RapidLayout] = {}
_TABLE_ENGINES: dict[tuple[str, int], tuple[TableReader, threading.Lock]] = {}


@dataclass(frozen=True, slots=True)
class LayoutRegion:
    """单页版面检测输出区域（归一化 ``[0, 1000]`` 坐标与置信度）。"""

    label: str
    bbox_norm: list[int]
    score: float


@dataclass(frozen=True, slots=True)
class _PdfCharItem:
    """从 ``pypdfium2`` 提取的单个可见字符及其显示空间 PDF 坐标与流间隔特征。"""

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
    """PDF 显示坐标系内的原子词元或旋转文本跨度。"""

    box: tuple[float, float, float, float]
    text: str


def _default_layout_model_path() -> Path:
    """返回 ``rapid_layout`` 包内默认缓存的 ``pp_doc_layoutv2.onnx`` 路径。"""
    return Path(rapid_layout.__file__).resolve().parent / "models" / _DEFAULT_LAYOUT_MODEL_NAME


def resolve_layout_model_path(model_path: str = "", *, offline_strict: bool = True) -> Path | None:
    """解析并校验 ``PP_DOC_LAYOUTV2`` ONNX 模型路径，缺失或为空文件时立即抛出 ``FileNotFoundError``。"""
    cleaned = model_path.strip()
    if cleaned:
        explicit = Path(cleaned).expanduser()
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
        explicit = Path(cleaned).expanduser()
        if not _has_valid_lynxtsr_dir(explicit):
            raise FileNotFoundError(
                f"LynxTSR 权重目录不存在或缺少有效 {_LYNXTSR_SPLITTER_FILE} / {_LYNXTSR_HEAD_FILE}: {explicit}",
            )
        return explicit
    env_dir = os.environ.get("LYNXTSR_WEIGHTS", "").strip()
    if env_dir:
        explicit_env = Path(env_dir).expanduser()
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
    safe_intra = clamp_thread_count(intra_threads)
    safe_inter = clamp_thread_count(inter_threads)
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
    safe_intra = clamp_thread_count(intra_threads)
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


def clear_pdf_onnx_engine_cache() -> None:
    """清空进程内 ``PP_DOC_LAYOUTV2`` 与 ``LynxTSR`` 单例缓存（供测试隔离或内存回收使用）。"""
    with _SINGLETON_LOCK:
        _LAYOUT_ENGINES.clear()
        _TABLE_ENGINES.clear()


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
                score=float(score),
            ),
        )
    return regions


def rotate_pdf_box_to_display(
    left: float,
    bottom: float,
    right: float,
    top: float,
    *,
    page_width: float,
    page_height: float,
    page_rotation: int = 0,
) -> tuple[float, float, float, float]:
    """将 ``pypdfium2`` 未旋转页面坐标系下的矩形框映射到显示空间（左下角为原点、宽高为 ``page_width x page_height``）。"""
    rot = int(page_rotation) % 360
    if rot == 90:
        dl, db, dr, dt = bottom, page_height - right, top, page_height - left
    elif rot == 180:
        dl, db, dr, dt = page_width - right, page_height - top, page_width - left, page_height - bottom
    elif rot == 270:
        dl, db, dr, dt = page_width - top, left, page_width - bottom, right
    else:
        dl, db, dr, dt = left, bottom, right, top
    return (min(dl, dr), min(db, dt), max(dl, dr), max(db, dt))


def _cluster_chars_1d(chars: list[_PdfCharItem], *, axis: Literal["y", "x"]) -> list[list[_PdfCharItem]]:
    """沿单轴（``y`` 水平行 / ``x`` 竖排通道）执行大字先锚、有界尺寸比聚类，防小符号拆行与跨行吞并。"""
    if not chars:
        return []

    def _coords(item: _PdfCharItem) -> tuple[float, float, float, float]:
        if axis == "y":
            return (item.bottom, item.top, item.height, item.cy)
        return (item.left, item.right, item.width, item.cx)

    sizes = [_coords(item)[2] for item in chars if _coords(item)[2] >= 3.0]
    median_size = statistics.median(sizes) if sizes else max(_coords(item)[2] for item in chars)
    small_limit = max(3.0, min(5.0, median_size * 0.45))

    tall_chars: list[_PdfCharItem] = []
    small_chars: list[_PdfCharItem] = []
    for item in chars:
        if _coords(item)[2] < small_limit:
            small_chars.append(item)
        else:
            tall_chars.append(item)

    if axis == "y":
        tall_chars.sort(key=lambda item: (-item.cy, item.left))
    else:
        tall_chars.sort(key=lambda item: (item.cx, item.bottom))

    clusters: list[dict[str, Any]] = []
    for item in tall_chars:
        _lo, _hi, size, center = _coords(item)
        best_cluster: dict[str, Any] | None = None
        best_dist = float("inf")
        for cluster in clusters:
            ref_size = float(cluster["ref_size"])
            ref_center = float(cluster["ref_center"])
            min_s = min(ref_size, size)
            max_s = max(ref_size, size)
            if max_s > min_s * 2.2:
                continue
            ref_lo = ref_center - ref_size / 2.0
            ref_hi = ref_center + ref_size / 2.0
            overlap = max(0.0, min(ref_hi, _hi) - max(ref_lo, _lo))
            center_dist = abs(center - ref_center)
            if (center_dist <= min_s * 0.55 or (overlap >= min_s * 0.55 and center_dist <= min_s * 0.85)) and center_dist < best_dist:
                best_dist = center_dist
                best_cluster = cluster
        if best_cluster is not None:
            best_cluster["items"].append(item)
            count = int(best_cluster["tall_count"]) + 1
            sum_center = float(best_cluster["sum_center"]) + center
            sum_size = float(best_cluster["sum_size"]) + size
            best_cluster["tall_count"] = count
            best_cluster["sum_center"] = sum_center
            best_cluster["sum_size"] = sum_size
            best_cluster["ref_center"] = sum_center / count
            best_cluster["ref_size"] = sum_size / count
        else:
            clusters.append(
                {
                    "items": [item],
                    "tall_count": 1,
                    "sum_center": center,
                    "sum_size": size,
                    "ref_center": center,
                    "ref_size": size,
                },
            )

    for item in small_chars:
        lo, hi, size, center = _coords(item)
        best_cluster = None
        best_dist = float("inf")
        for cluster in clusters:
            ref_size = float(cluster["ref_size"])
            ref_center = float(cluster["ref_center"])
            ref_lo = ref_center - ref_size / 2.0
            ref_hi = ref_center + ref_size / 2.0
            pad = max(1.5, ref_size * 0.25)
            if (ref_lo - pad) <= lo and hi <= (ref_hi + pad):
                dist = abs(center - ref_center)
                if dist < best_dist:
                    best_dist = dist
                    best_cluster = cluster
        if best_cluster is not None:
            best_cluster["items"].append(item)
        else:
            clusters.append(
                {
                    "items": [item],
                    "tall_count": 1,
                    "sum_center": center,
                    "sum_size": size,
                    "ref_center": center,
                    "ref_size": size,
                },
            )

    if axis == "y":
        clusters.sort(key=lambda cl: -float(cl["ref_center"]))
    else:
        clusters.sort(key=lambda cl: float(cl["ref_center"]))

    result: list[list[_PdfCharItem]] = []
    for cluster in clusters:
        c_items: list[_PdfCharItem] = cluster["items"]
        if axis == "y":
            c_items.sort(key=lambda item: (item.left, -item.top))
        result.append(c_items)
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


def _get_char_box(textpage: Any, idx: int) -> tuple[float, float, float, float] | None:
    """优先使用 ``FPDFText_GetLooseCharBox`` 获取排版步进框（防 CID 字体数字/标点被拆散），失败回退 ``get_charbox``。"""
    raw_tp = getattr(textpage, "raw", None)
    if raw_tp is not None:
        with contextlib.suppress(Exception):
            rect = pdfium_c.FS_RECTF()
            ok = pdfium_c.FPDFText_GetLooseCharBox(raw_tp, idx, ctypes.byref(rect))
            if ok:
                left, bottom, right, top = float(rect.left), float(rect.bottom), float(rect.right), float(rect.top)
                if (
                    math.isfinite(left)
                    and math.isfinite(bottom)
                    and math.isfinite(right)
                    and math.isfinite(top)
                    and right >= left
                    and top >= bottom
                    and not (right == left and top == bottom)
                ):
                    return (left, bottom, right, top)
    try:
        left_raw, bottom_raw, right_raw, top_raw = textpage.get_charbox(idx)
    except Exception:  # noqa: BLE001
        return None
    left_f, bottom_f, right_f, top_f = float(left_raw), float(bottom_raw), float(right_raw), float(top_raw)
    if right_f < left_f or top_f < bottom_f or (right_f == left_f and top_f == bottom_f):
        return None
    return (left_f, bottom_f, right_f, top_f)


def _extract_pdf_char_items(
    textpage: Any,
    *,
    page_width: float,
    page_height: float,
    page_rotation: int = 0,
    filter_box: Sequence[int],
    padding_norm: int = 4,
) -> tuple[list[_PdfCharItem], list[_PdfCharItem], list[_PdfCharItem]]:
    """逐字符提取表格区域内的水平字符、逆时针 90°（270° 自下而上）及顺时针 90°（90° 自上而下）字符。"""
    fx_min = float(filter_box[0]) - padding_norm
    fy_min = float(filter_box[1]) - padding_norm
    fx_max = float(filter_box[2]) + padding_norm
    fy_max = float(filter_box[3]) + padding_norm
    rot = int(page_rotation) % 360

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
        raw_box = _get_char_box(textpage, idx)
        if raw_box is None:
            pending_break = True
            continue
        left_f, bottom_f, right_f, top_f = rotate_pdf_box_to_display(
            *raw_box,
            page_width=page_width,
            page_height=page_height,
            page_rotation=rot,
        )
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
        angle_deg = (_get_char_angle_deg(textpage, idx) + rot) % 360.0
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


def _emit_span_from_chars(span_chars: list[_PdfCharItem], text_parts: list[str]) -> _SpanItem | None:
    """将一段字符序列收口为 ``_SpanItem``。"""
    cleaned = " ".join("".join(text_parts).split()).strip()
    if not cleaned or not span_chars:
        return None
    return _SpanItem(
        box=(
            min(c.left for c in span_chars),
            min(c.bottom for c in span_chars),
            max(c.right for c in span_chars),
            max(c.top for c in span_chars),
        ),
        text=cleaned,
    )


def _cluster_vertical_chars_into_spans(
    chars: list[_PdfCharItem],
    *,
    bottom_to_top: bool,
) -> list[_SpanItem]:
    """将 90°/270° 旋转文本按 X 通道聚类并沿阅读方向合并为完整竖排标签跨度。"""
    if not chars:
        return []
    tracks = _cluster_chars_1d(chars, axis="x")
    spans: list[_SpanItem] = []

    for track_items in tracks:
        track_items.sort(key=lambda item: item.cy if bottom_to_top else -item.cy)
        cur_chars: list[_PdfCharItem] = [track_items[0]]
        cur_text: list[str] = [track_items[0].ch]
        span_edge = track_items[0].top if bottom_to_top else track_items[0].bottom
        span_ref_w = track_items[0].width
        for item in track_items[1:]:
            prev = cur_chars[-1]
            eff_w = max(span_ref_w, item.width) if item.width >= 3.0 else span_ref_w
            y_gap = (item.bottom - span_edge) if bottom_to_top else (span_edge - item.top)
            adjacent_in_stream = item.prev_included_idx == prev.idx
            stream_break = adjacent_in_stream and (item.pending_break or item.pending_spaces >= 2)
            col_gap_limit = max(eff_w * 1.1, 4.0)
            tight_merge_limit = max(eff_w * 0.75, 2.5)
            has_single_space = adjacent_in_stream and item.pending_spaces == 1
            if stream_break or y_gap > col_gap_limit or (y_gap > tight_merge_limit and not has_single_space):
                emitted = _emit_span_from_chars(cur_chars, cur_text)
                if emitted is not None:
                    spans.append(emitted)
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
        emitted = _emit_span_from_chars(cur_chars, cur_text)
        if emitted is not None:
            spans.append(emitted)
    return spans


def _split_line_chars_into_spans(line_items: list[_PdfCharItem]) -> list[_SpanItem]:
    """将单条水平阅读行按原子词元边界切分，防紧邻数字列粘连，同一单元格内词元由后续分配阶段重聚。"""
    if not line_items:
        return []
    spans: list[_SpanItem] = []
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
        split_limit = max(eff_h * 0.36, 1.8) if has_single_space else max(eff_h * 0.50, 2.2)
        if stream_break or x_gap > split_limit:
            emitted = _emit_span_from_chars(cur_chars, cur_text)
            if emitted is not None:
                spans.append(emitted)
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
    emitted = _emit_span_from_chars(cur_chars, cur_text)
    if emitted is not None:
        spans.append(emitted)
    return spans


def extract_native_table_spans_from_pdfium(
    textpage: Any,
    *,
    page_width: float,
    page_height: float,
    page_rotation: int = 0,
    crop_bbox_norm: Sequence[int],
    crop_width: int,
    crop_height: int,
    table_bbox_norm: Sequence[int] | None = None,
    padding_norm: int = 4,
) -> tuple[list[tuple[float, float, float, float]], list[str]]:
    """逐字符从 ``pypdfium2`` 提取表格区域内的原子文本跨度（含旋转页与 90°/270° 旋转文字）并映射至裁切像素坐标。"""
    if page_width <= 0 or page_height <= 0 or crop_width <= 0 or crop_height <= 0 or len(crop_bbox_norm) != 4:
        return [], []
    filter_box = table_bbox_norm if table_bbox_norm is not None and len(table_bbox_norm) == 4 else crop_bbox_norm
    horiz_chars, vert_ccw_chars, vert_cw_chars = _extract_pdf_char_items(
        textpage,
        page_width=page_width,
        page_height=page_height,
        page_rotation=page_rotation,
        filter_box=filter_box,
        padding_norm=padding_norm,
    )
    all_spans: list[_SpanItem] = []
    for line_items in _cluster_chars_1d(horiz_chars, axis="y"):
        all_spans.extend(_split_line_chars_into_spans(line_items))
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
    row_edges: Sequence[float] | None = None,
    cells: Sequence[Any] | None = None,
    max_shift_px: float = 8.0,
    min_gutter_px: float = 2.0,
) -> list[float]:
    """仅当预测内列切线刺穿非合并普通词框时，在 ``±max_shift_px`` 内微吸附到严格降低刺穿数的真实空白列缝。"""
    snapped = [float(edge) for edge in col_edges]
    if len(snapped) < 3 or not dt_boxes:
        return snapped

    has_merge_meta = row_edges is not None and cells is not None and len(row_edges) >= 2
    for idx in range(1, len(snapped) - 1):
        cut_x = snapped[idx]
        left_edge = snapped[idx - 1]
        right_edge = snapped[idx + 1]
        span_limit = 0.7 * max(0.0, right_edge - left_edge)

        merged_y_ranges: list[tuple[float, float]] = []
        if has_merge_meta and row_edges is not None and cells is not None:
            for cell in cells:
                c_start = int(cell.col)
                c_end = c_start + int(cell.col_span)
                if c_start < idx < c_end:
                    r_start = int(cell.row)
                    r_end = r_start + int(cell.row_span)
                    if 0 <= r_start < r_end < len(row_edges):
                        merged_y_ranges.append((float(row_edges[r_start]), float(row_edges[r_end])))

        normal_boxes: list[tuple[float, float]] = []
        for bx0, by0, bx1, by1 in dt_boxes:
            fx0, fy0, fx1, fy1 = float(bx0), float(by0), float(bx1), float(by1)
            if (fx1 - fx0) > span_limit:
                continue
            bcy = (fy0 + fy1) / 2.0
            if any(ry0 <= bcy <= ry1 for ry0, ry1 in merged_y_ranges):
                continue
            normal_boxes.append((fx0, fx1))

        def _pierced_count(x: float, boxes: list[tuple[float, float]] = normal_boxes) -> int:
            return sum(1 for bx0, bx1 in boxes if bx0 + 1.5 < x < bx1 - 1.5)

        before = _pierced_count(cut_x)
        if before == 0:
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

        candidates: list[float] = []
        for gap_idx in range(len(merged) - 1):
            gap_start = merged[gap_idx][1]
            gap_end = merged[gap_idx + 1][0]
            if (gap_end - gap_start) < min_gutter_px:
                continue
            mid = (gap_start + gap_end) / 2.0
            if lo <= mid <= hi and _pierced_count(mid) < before:
                candidates.append(mid)
        if candidates:
            snapped[idx] = min(candidates, key=lambda mid: (_pierced_count(mid), abs(mid - cut_x)))

    return snapped


def _is_cjk_or_fullwidth(ch: str) -> bool:
    """判断字符是否属于中日韩表意文字、全角标点或全角符号。"""
    code = ord(ch)
    return (0x3000 <= code <= 0x303F) or (0x3400 <= code <= 0x4DBF) or (0x4E00 <= code <= 0x9FFF) or (0xF900 <= code <= 0xFAFF) or (0xFF00 <= code <= 0xFFEF)


def _join_tokens_cjk_aware(tokens: Sequence[str]) -> str:
    """合并单元格内词元或行文本：CJK/全角标点邻接不插空格，西文词元间保留单空格。"""
    parts: list[str] = []
    for raw in tokens:
        token = raw.strip()
        if not token:
            continue
        if parts and not (_is_cjk_or_fullwidth(parts[-1][-1]) or _is_cjk_or_fullwidth(token[0])):
            parts.append(" ")
        parts.append(token)
    return "".join(parts)


def _assign_words_to_lynx_table(
    table: LynxTable,
    dt_boxes: Sequence[tuple[float, float, float, float]],
    texts: Sequence[str],
) -> dict[tuple[int, int], str]:
    """按 ``LynxTable`` 行列切线归属单元格，并以 CJK 感知方式重聚 cell 内多词与多行。"""
    owner = np.full(table.grid.shape, -1, np.int64)
    for cell_idx, cell in enumerate(table.cells):
        owner[cell.row : cell.row + cell.row_span, cell.col : cell.col + cell.col_span] = cell_idx
    ya = np.asarray(table.row_edges[1:-1], dtype=np.float64)
    xa = np.asarray(table.col_edges[1:-1], dtype=np.float64)
    bags: list[list[tuple[float, float, float, str]]] = [[] for _ in table.cells]
    for txt, (x0, y0, x1, y1) in zip(texts, dt_boxes, strict=True):
        cy = (y0 + y1) / 2.0
        cx = (x0 + x1) / 2.0
        r = min(int(np.searchsorted(ya, cy, side="right")), table.n_rows - 1)
        c = min(int(np.searchsorted(xa, cx, side="right")), table.n_cols - 1)
        bags[int(owner[r, c])].append((cy, x0, abs(y1 - y0), txt))

    assigned: dict[tuple[int, int], str] = {}
    for cell, words in zip(table.cells, bags, strict=True):
        if not words:
            continue
        lines: list[list[tuple[float, str]]] = []
        cur_line: list[tuple[float, str]] = []
        top_cy = 0.0
        ref_h = 0.0
        for cy, x0, h, txt in sorted(words):
            if cur_line and cy - top_cy > 0.5 * max(ref_h, h, 1e-6):
                lines.append(cur_line)
                cur_line = []
            if not cur_line:
                top_cy = cy
                ref_h = h
            cur_line.append((x0, txt))
        if cur_line:
            lines.append(cur_line)
        line_texts = [_join_tokens_cjk_aware([txt for _, txt in sorted(ln)]) for ln in lines]
        joined = _join_tokens_cjk_aware(line_texts)
        if joined:
            assigned[(cell.row, cell.col)] = joined
    return assigned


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

    snapped_cols = _snap_col_edges_to_pdf_gutters(
        raw_table.col_edges,
        dt_boxes,
        row_edges=raw_table.row_edges,
        cells=raw_table.cells,
    )
    snapped_table = LynxTable(
        grid=raw_table.grid,
        row_edges=list(raw_table.row_edges),
        col_edges=snapped_cols,
        merged=raw_table.merged,
    )
    text_map = _assign_words_to_lynx_table(snapped_table, dt_boxes, texts)
    cells = tuple(
        TableCellSpec(
            row=cell.row,
            col=cell.col,
            row_span=cell.row_span,
            col_span=cell.col_span,
            text=text_map.get((cell.row, cell.col), ""),
            # 交由 table_span._detect_header_row_count() 统一识别单行与多级复合表头
            is_header=False,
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
    "clear_pdf_onnx_engine_cache",
    "detect_pdf_page_layout",
    "extract_native_table_spans_from_pdfium",
    "extract_table_grid_with_lynxtsr",
    "get_layout_engine",
    "get_table_engine",
    "resolve_layout_model_path",
    "resolve_table_model_dir",
    "rotate_pdf_box_to_display",
]
