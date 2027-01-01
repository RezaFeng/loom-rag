# -*- coding: utf-8 -*-
# @Time    : 2027-01-01 06:45:00
# @Author  : yangyuexiong
# @File    : local_ocr.py
"""纯 ONNX Runtime CPU 本地 RapidOCR（PP-OCRv6 small）懒加载单例封装与轻量预处理（无 OpenVINO）。"""

from __future__ import annotations

import io
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import rapidocr
from PIL import Image, ImageOps
from rapidocr import RapidOCR
from rapidocr.utils.typings import EngineType, ModelType, OCRVersion

from app.utils.html_table import fade_red_seal_for_ocr
from app.utils.image_ops import clamp_thread_count, estimate_pil_skew_angle

DEFAULT_LOCAL_OCR_MODEL_VER = "rapidocr-ppocrv6-onnx"
_DET_MODEL_FILE = "PP-OCRv6_det_small.onnx"
_REC_MODEL_FILE = "PP-OCRv6_rec_small.onnx"
_CLS_MODEL_FILE = "ch_ppocr_mobile_v2.0_cls_mobile.onnx"
REQUIRED_LOCAL_OCR_MODELS: tuple[str, str, str] = (
    _DET_MODEL_FILE,
    _REC_MODEL_FILE,
    _CLS_MODEL_FILE,
)

_DESKEW_MIN_ANGLE_DEG = 0.8
_DESKEW_MAX_ANGLE_DEG = 10.0

_ENGINE_CACHE_LOCK = threading.Lock()
_ENGINE_CACHE: dict[tuple[str, int, int], Any] = {}


@dataclass(frozen=True, slots=True)
class LocalOcrLine:
    """单行本地 OCR 识别结果（归一化 ``[0, 1000]`` 坐标）。"""

    text: str
    bbox: list[int]
    polygon: list[list[int]]
    confidence: float


@dataclass(frozen=True, slots=True)
class LocalOcrResult:
    """单页本地 OCR 聚合识别结果。"""

    lines: tuple[LocalOcrLine, ...]
    confidence: float
    skew_angle_deg: float = 0.0
    red_seal_faded: bool = False
    image_size: tuple[int, int] = (0, 0)


def default_rapidocr_model_dir() -> Path:
    """返回随 ``rapidocr`` 包分发的默认 ONNX 模型目录。"""
    return Path(rapidocr.__file__).resolve().parent / "models"


def resolve_local_ocr_model_dir(model_dir: str = "", *, offline_strict: bool = True) -> Path:
    """解析并校验本地 RapidOCR ONNX 模型目录，离线严格模式下缺文件立即快速失败。"""
    cleaned = model_dir.strip()
    if cleaned:
        resolved = Path(cleaned).expanduser().resolve()
        if not resolved.is_dir():
            raise FileNotFoundError(f"本地 RapidOCR 模型目录不存在: {resolved}")
    else:
        resolved = default_rapidocr_model_dir().resolve()
        if offline_strict and not resolved.is_dir():
            raise FileNotFoundError(f"离线严格模式下默认 RapidOCR 模型目录不存在: {resolved}")

    if offline_strict:
        missing = [name for name in REQUIRED_LOCAL_OCR_MODELS if not (resolved / name).is_file() or (resolved / name).stat().st_size <= 0]
        if missing:
            raise FileNotFoundError(f"离线严格模式下本地 RapidOCR ONNX 模型文件缺失: dir={resolved}, missing={missing}")
    return resolved


def build_rapidocr_params(
    model_dir: Path,
    *,
    intra_threads: int = 2,
    inter_threads: int = 1,
) -> dict[str, Any]:
    """构造强制走 ONNX Runtime CPU 的 RapidOCR 参数（禁用内存 arena、限制线程数、禁止 OpenVINO）。"""
    safe_intra = clamp_thread_count(intra_threads)
    safe_inter = clamp_thread_count(inter_threads)
    params: dict[str, Any] = {
        "Global.log_level": "warning",
        "Global.model_root_dir": str(model_dir),
        "EngineConfig.onnxruntime.intra_op_num_threads": safe_intra,
        "EngineConfig.onnxruntime.inter_op_num_threads": safe_inter,
        "EngineConfig.onnxruntime.enable_cpu_mem_arena": False,
        "Det.engine_type": EngineType.ONNXRUNTIME,
        "Cls.engine_type": EngineType.ONNXRUNTIME,
        "Rec.engine_type": EngineType.ONNXRUNTIME,
        "Det.ocr_version": OCRVersion.PPOCRV6,
        "Det.model_type": ModelType.SMALL,
        "Rec.ocr_version": OCRVersion.PPOCRV6,
        "Rec.model_type": ModelType.SMALL,
    }
    det_path = model_dir / _DET_MODEL_FILE
    cls_path = model_dir / _CLS_MODEL_FILE
    rec_path = model_dir / _REC_MODEL_FILE
    if all(p.is_file() and p.stat().st_size > 0 for p in (det_path, cls_path, rec_path)):
        params["Det.model_path"] = str(det_path)
        params["Cls.model_path"] = str(cls_path)
        params["Rec.model_path"] = str(rec_path)
    return params


def get_local_ocr_engine(
    *,
    model_dir: str = "",
    intra_threads: int = 2,
    inter_threads: int = 1,
    offline_strict: bool = True,
) -> Any:
    """按 ``(resolved_model_dir, intra_threads, inter_threads)`` 懒加载并缓存进程内 RapidOCR 单例。"""
    resolved_dir = resolve_local_ocr_model_dir(model_dir, offline_strict=offline_strict)
    safe_intra = clamp_thread_count(intra_threads)
    safe_inter = clamp_thread_count(inter_threads)
    cache_key = (str(resolved_dir), safe_intra, safe_inter)

    with _ENGINE_CACHE_LOCK:
        cached = _ENGINE_CACHE.get(cache_key)
        if cached is not None:
            return cached
        params = build_rapidocr_params(
            resolved_dir,
            intra_threads=safe_intra,
            inter_threads=safe_inter,
        )
        engine = RapidOCR(params=params)
        _ENGINE_CACHE[cache_key] = engine
        return engine


def clear_local_ocr_engine_cache() -> None:
    """清空进程内 RapidOCR 单例缓存（供测试隔离或内存回收使用）。"""
    with _ENGINE_CACHE_LOCK:
        _ENGINE_CACHE.clear()


def estimate_skew_angle(image: Image.Image, *, max_angle: float = _DESKEW_MAX_ANGLE_DEG) -> float:
    """基于统一 Otsu + 展开画布 L2 投影能量估计文本页歪斜角度（单位：度，供 ``rotate(-angle)`` 旋正）。"""
    estimated, needs_deskew = estimate_pil_skew_angle(
        image,
        max_angle=max_angle,
        angle_threshold=_DESKEW_MIN_ANGLE_DEG,
    )
    return estimated if needs_deskew else 0.0


def deskew_image_bytes(image_bytes: bytes) -> tuple[bytes, float]:
    """对存在明显倾斜（``|angle| >= 0.8°``）的图像先做 EXIF 纠偏再白底旋正，并返回 ``(字节流, 估计角度)``。"""
    if not image_bytes:
        return image_bytes, 0.0
    try:
        with Image.open(io.BytesIO(image_bytes)) as img:
            transposed = ImageOps.exif_transpose(img)
            angle = estimate_skew_angle(transposed)
            if abs(angle) < _DESKEW_MIN_ANGLE_DEG:
                return image_bytes, angle
            rotated = transposed.convert("RGB").rotate(
                -angle,
                resample=Image.Resampling.BICUBIC,
                expand=True,
                fillcolor=(255, 255, 255),
            )
            out = io.BytesIO()
            rotated.save(out, format="PNG")
            return out.getvalue(), angle
    except Exception:  # noqa: BLE001
        return image_bytes, 0.0


def _clamp_1000(value: float) -> int:
    """将归一化坐标约束并取整到 ``[0, 1000]`` 区间。"""
    return max(0, min(1000, round(value)))


def _normalize_box_to_1000(
    raw_box: Any,
    page_w: float,
    page_h: float,
) -> tuple[list[int], list[list[int]]] | None:
    """将 RapidOCR 四点像素框转换为归一化 ``[0, 1000]`` ``(bbox, polygon)``。"""
    if page_w <= 0 or page_h <= 0 or raw_box is None:
        return None
    try:
        pts_raw = raw_box.tolist() if hasattr(raw_box, "tolist") else raw_box
    except Exception:  # noqa: BLE001
        return None
    if not isinstance(pts_raw, (list, tuple)) or len(pts_raw) < 3:
        return None

    polygon: list[list[int]] = []
    for pt in pts_raw:
        if not isinstance(pt, (list, tuple)) or len(pt) != 2:
            continue
        try:
            px, py = float(pt[0]), float(pt[1])
        except (TypeError, ValueError):
            continue
        polygon.append([_clamp_1000((px / page_w) * 1000.0), _clamp_1000((py / page_h) * 1000.0)])

    if len(polygon) < 3:
        return None
    xs = [p[0] for p in polygon]
    ys = [p[1] for p in polygon]
    bbox = [min(xs), min(ys), max(xs), max(ys)]
    return bbox, polygon


def _group_visual_bands(lines: list[LocalOcrLine]) -> list[list[LocalOcrLine]]:
    """按垂直中心距（容忍 ``<= 0.5 * min(h_a, h_b)`` 像素抖动）将 OCR 行聚为水平视觉行带。"""
    if not lines:
        return []
    ordered = sorted(lines, key=lambda ln: ((ln.bbox[1] + ln.bbox[3]) / 2.0, ln.bbox[0]))
    bands: list[dict[str, Any]] = []
    for ln in ordered:
        h = max(1.0, float(ln.bbox[3] - ln.bbox[1]))
        cy = (ln.bbox[1] + ln.bbox[3]) / 2.0
        if bands:
            cur = bands[-1]
            min_h = min(float(cur["ref_h"]), h)
            if abs(cy - float(cur["ref_cy"])) <= min_h * 0.5:
                cur_lines: list[LocalOcrLine] = cur["lines"]
                cur_lines.append(ln)
                cnt = len(cur_lines)
                cur["sum_cy"] = float(cur["sum_cy"]) + cy
                cur["sum_h"] = float(cur["sum_h"]) + h
                cur["ref_cy"] = float(cur["sum_cy"]) / cnt
                cur["ref_h"] = float(cur["sum_h"]) / cnt
                continue
        bands.append({"lines": [ln], "sum_cy": cy, "sum_h": h, "ref_cy": cy, "ref_h": h})
    bands.sort(key=lambda b: float(b["ref_cy"]))
    result: list[list[LocalOcrLine]] = []
    for band in bands:
        b_lines: list[LocalOcrLine] = band["lines"]
        b_lines.sort(key=lambda ln: (ln.bbox[0], ln.bbox[1]))
        result.append(b_lines)
    return result


def _sort_visual_lines(lines: list[LocalOcrLine]) -> list[LocalOcrLine]:
    """按容忍轻微 Y 抖动的视觉行顺序展平（行内从左到右）。"""
    ordered: list[LocalOcrLine] = []
    for band in _group_visual_bands(lines):
        ordered.extend(band)
    return ordered


def _find_vertical_gutter(lines: list[LocalOcrLine]) -> int | None:
    """检测双栏正文区块内真实垂直空白分栏线（排除键值表单与过窄左标签列）。"""
    narrow_lines = [ln for ln in lines if (ln.bbox[2] - ln.bbox[0]) <= 550]
    if len(narrow_lines) < 4 or len(narrow_lines) < len(lines) * 0.7:
        return None

    best_split: int | None = None
    best_rank: tuple[int, int] = (-1, -1)
    for split_x in range(380, 621, 10):
        left: list[LocalOcrLine] = []
        right: list[LocalOcrLine] = []
        crossed = False
        for ln in narrow_lines:
            x0, _, x1, _ = ln.bbox
            if x1 <= split_x:
                left.append(ln)
            elif x0 >= split_x:
                right.append(ln)
            else:
                crossed = True
                break
        if crossed or len(left) < 2 or len(right) < 2:
            continue
        gutter_width = min(ln.bbox[0] for ln in right) - max(ln.bbox[2] for ln in left)
        if gutter_width < 25:
            continue
        left_w = max(ln.bbox[2] for ln in left) - min(ln.bbox[0] for ln in left)
        right_w = max(ln.bbox[2] for ln in right) - min(ln.bbox[0] for ln in right)
        if left_w < 220 or right_w < 220:
            continue
        kv_label_count = sum(1 for ln in left if ln.text.strip().endswith((":", "：")))
        if kv_label_count / len(left) >= 0.6:
            continue
        rank = (min(len(left), len(right)), gutter_width)
        if rank > best_rank:
            best_rank = rank
            best_split = split_x
    return best_split


def _sort_lines_reading_order(lines: list[LocalOcrLine]) -> list[LocalOcrLine]:
    """按全宽通栏水平带分段 + 段内双栏检测 + 行带 Y 容差排序本地 OCR 文本行。"""
    if len(lines) <= 1:
        return list(lines)

    bands = _group_visual_bands(lines)
    ordered: list[LocalOcrLine] = []
    block_buffer: list[LocalOcrLine] = []

    def _flush_block() -> None:
        if not block_buffer:
            return
        split_x = _find_vertical_gutter(block_buffer)
        if split_x is None:
            ordered.extend(_sort_visual_lines(block_buffer))
        else:
            left_col = [ln for ln in block_buffer if ln.bbox[2] <= split_x]
            right_col = [ln for ln in block_buffer if ln.bbox[0] >= split_x]
            straddlers = [ln for ln in block_buffer if ln.bbox[0] < split_x < ln.bbox[2]]
            if straddlers:
                # 兜底：若块内仍混有跨中缝窄行，则保留逐行顺序，避免错位到页尾
                ordered.extend(_sort_visual_lines(block_buffer))
            else:
                ordered.extend(_sort_visual_lines(left_col))
                ordered.extend(_sort_visual_lines(right_col))
        block_buffer.clear()

    for band in bands:
        is_spanning_band = any((ln.bbox[2] - ln.bbox[0]) > 550 for ln in band)
        if is_spanning_band:
            _flush_block()
            ordered.extend(band)
        else:
            block_buffer.extend(band)
    _flush_block()
    return ordered


def run_local_ocr(
    image_bytes: bytes,
    *,
    model_dir: str = "",
    intra_threads: int = 2,
    inter_threads: int = 1,
    offline_strict: bool = True,
    fade_red_seal: bool = False,
    has_red_seal: bool = False,
    needs_deskew: bool = False,
) -> LocalOcrResult:
    """使用纯 ONNX Runtime CPU RapidOCR 执行单页识别，支持 EXIF 纠偏、去红章与轻量歪斜纠偏预处理。"""
    if not image_bytes:
        raise ValueError("image_bytes 不能为空")

    engine = get_local_ocr_engine(
        model_dir=model_dir,
        intra_threads=intra_threads,
        inter_threads=inter_threads,
        offline_strict=offline_strict,
    )

    effective_bytes = image_bytes
    red_seal_faded = False
    if fade_red_seal or has_red_seal:
        faded = fade_red_seal_for_ocr(effective_bytes)
        red_seal_faded = faded != effective_bytes
        effective_bytes = faded

    skew_angle = 0.0
    if needs_deskew:
        effective_bytes, skew_angle = deskew_image_bytes(effective_bytes)

    with Image.open(io.BytesIO(effective_bytes)) as img:
        transposed = ImageOps.exif_transpose(img)
        page_w, page_h = int(transposed.width), int(transposed.height)

    raw_output = engine(effective_bytes)

    boxes = getattr(raw_output, "boxes", None)
    txts = getattr(raw_output, "txts", None)
    scores = getattr(raw_output, "scores", None)
    if boxes is None or txts is None or scores is None or len(txts) == 0:
        return LocalOcrResult(
            lines=(),
            confidence=0.0,
            skew_angle_deg=skew_angle,
            red_seal_faded=red_seal_faded,
            image_size=(page_w, page_h),
        )

    parsed_lines: list[LocalOcrLine] = []
    for raw_box, raw_text, raw_score in zip(boxes, txts, scores, strict=False):
        text = str(raw_text or "").strip()
        if not text:
            continue
        normalized = _normalize_box_to_1000(raw_box, float(page_w), float(page_h))
        if normalized is None:
            continue
        bbox, polygon = normalized
        try:
            conf = max(0.0, min(1.0, float(raw_score)))
        except (TypeError, ValueError):
            conf = 0.0
        parsed_lines.append(LocalOcrLine(text=text, bbox=bbox, polygon=polygon, confidence=conf))

    ordered = _sort_lines_reading_order(parsed_lines)
    avg_conf = round(sum(ln.confidence for ln in ordered) / len(ordered), 4) if ordered else 0.0
    return LocalOcrResult(
        lines=tuple(ordered),
        confidence=avg_conf,
        skew_angle_deg=skew_angle,
        red_seal_faded=red_seal_faded,
        image_size=(page_w, page_h),
    )


__all__ = [
    "DEFAULT_LOCAL_OCR_MODEL_VER",
    "REQUIRED_LOCAL_OCR_MODELS",
    "LocalOcrLine",
    "LocalOcrResult",
    "build_rapidocr_params",
    "clear_local_ocr_engine_cache",
    "default_rapidocr_model_dir",
    "deskew_image_bytes",
    "estimate_skew_angle",
    "get_local_ocr_engine",
    "resolve_local_ocr_model_dir",
    "run_local_ocr",
]
