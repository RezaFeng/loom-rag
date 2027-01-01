# -*- coding: utf-8 -*-
"""PR27 免费开源纯 CPU ONNX 数字 PDF 版面检测与无线表结构识别（零 OCR，无 OpenVINO）。"""

from __future__ import annotations

import html
import os
import threading
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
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

from app.utils.html_table import TableGrid, parse_html_table_to_grid

_DEFAULT_LAYOUT_MODEL_NAME = "pp_doc_layoutv2.onnx"
_DEFAULT_TABLE_MODEL_NAME = "slanet-plus.onnx"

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
    height: float
    cy: float
    pending_break: bool
    pending_spaces: int
    prev_included_idx: int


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
    """逐字符从 ``pypdfium2`` 提取表格区域内的单元格级文本跨度并映射至裁切像素坐标。

    不调用跨列整行 ``get_rect()``，避免 booktabs 三线表与无线表的多列文字粘连。
    """
    if page_width <= 0 or page_height <= 0 or crop_width <= 0 or crop_height <= 0 or len(crop_bbox_norm) != 4:
        return [], []
    filter_box = table_bbox_norm if table_bbox_norm is not None and len(table_bbox_norm) == 4 else crop_bbox_norm
    fx_min = float(filter_box[0]) - padding_norm
    fy_min = float(filter_box[1]) - padding_norm
    fx_max = float(filter_box[2]) + padding_norm
    fy_max = float(filter_box[3]) + padding_norm

    char_count = int(textpage.count_chars())
    chars: list[_PdfCharItem] = []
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
        nx_center = ((left_f + right_f) / 2.0) / page_width * 1000.0
        ny_center = (page_height - (bottom_f + top_f) / 2.0) / page_height * 1000.0
        if not (fx_min <= nx_center <= fx_max and fy_min <= ny_center <= fy_max):
            pending_break = True
            pending_spaces = 0
            continue
        chars.append(
            _PdfCharItem(
                idx=idx,
                ch=ch,
                left=left_f,
                bottom=bottom_f,
                right=right_f,
                top=top_f,
                height=max(0.5, top_f - bottom_f),
                cy=(bottom_f + top_f) / 2.0,
                pending_break=pending_break,
                pending_spaces=pending_spaces,
                prev_included_idx=last_included_idx,
            ),
        )
        pending_break = False
        pending_spaces = 0
        last_included_idx = idx

    if not chars:
        return [], []

    lines = _cluster_chars_into_lines(chars)
    norm_w = max(1e-6, float(crop_bbox_norm[2] - crop_bbox_norm[0]))
    norm_h = max(1e-6, float(crop_bbox_norm[3] - crop_bbox_norm[1]))

    dt_boxes: list[tuple[float, float, float, float]] = []
    texts: list[str] = []

    def _emit_span(span_chars: list[_PdfCharItem], span_text: str) -> None:
        cleaned = " ".join(span_text.split()).strip()
        if not cleaned or not span_chars:
            return
        sl = min(item.left for item in span_chars)
        sb = min(item.bottom for item in span_chars)
        sr = max(item.right for item in span_chars)
        st = max(item.top for item in span_chars)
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
        texts.append(cleaned)

    for line_items in lines:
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
            col_gap_limit = max(eff_h * 1.1, 4.0)
            tight_merge_limit = max(eff_h * 0.75, 2.5)
            has_single_space = adjacent_in_stream and item.pending_spaces == 1
            should_split = stream_break or x_gap > col_gap_limit or (x_gap > tight_merge_limit and not has_single_space)
            if should_split:
                _emit_span(cur_chars, "".join(cur_text))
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
        _emit_span(cur_chars, "".join(cur_text))

    return dt_boxes, texts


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
    "resolve_layout_model_path",
    "resolve_table_model_path",
]
