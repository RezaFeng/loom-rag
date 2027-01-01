# -*- coding: utf-8 -*-
# @Time    : 2027-01-01 06:45:00
# @Author  : yangyuexiong
# @File    : local_ocr.py
"""纯 ONNX Runtime CPU 本地 RapidOCR（PP-OCRv6 small）懒加载单例封装与轻量预处理（无 OpenVINO）。"""

from __future__ import annotations

import io
import os
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import rapidocr
from PIL import Image
from rapidocr import RapidOCR
from rapidocr.utils.typings import EngineType, ModelType, OCRVersion

from app.utils.html_table import fade_red_seal_for_ocr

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
_DESKEW_PROBE_MAX_SIDE = 640
_DESKEW_MIN_GAIN_RATIO = 1.02

_ENGINE_CACHE_LOCK = threading.Lock()
_ENGINE_CACHE: dict[tuple[str, int, int], Any] = {}


def _clamp_threads(value: int) -> int:
    """将 ONNX Runtime 线程数限制在 ``[1, cpu_count]`` 安全区间。"""
    cpu_cap = max(1, os.cpu_count() or 1)
    return max(1, min(int(value), cpu_cap))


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
    safe_intra = _clamp_threads(intra_threads)
    safe_inter = _clamp_threads(inter_threads)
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
    if det_path.is_file() and cls_path.is_file() and rec_path.is_file():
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
    safe_intra = _clamp_threads(intra_threads)
    safe_inter = _clamp_threads(inter_threads)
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


def _projection_variance(mask_img: Image.Image, angle_deg: float) -> float:
    """计算图像按 ``-angle_deg`` 旋正后的水平投影方差，方差越大说明文本行越水平。"""
    rotated = mask_img if angle_deg == 0.0 else mask_img.rotate(-angle_deg, resample=Image.Resampling.NEAREST, expand=False, fillcolor=0)
    arr = np.asarray(rotated, dtype=np.uint8)
    row_sums = arr.sum(axis=1, dtype=np.float64)
    return float(np.var(row_sums))


def estimate_skew_angle(image: Image.Image, *, max_angle: float = _DESKEW_MAX_ANGLE_DEG) -> float:
    """基于轻量 Pillow 水平投影方差估计文本页歪斜角度（单位：度，供 ``rotate(-angle)`` 旋正）。"""
    gray = image.convert("L")
    width, height = gray.size
    if width < 16 or height < 16:
        return 0.0

    longest = max(width, height)
    if longest > _DESKEW_PROBE_MAX_SIDE:
        scale = _DESKEW_PROBE_MAX_SIDE / float(longest)
        gray = gray.resize(
            (max(1, round(width * scale)), max(1, round(height * scale))),
            resample=Image.Resampling.BILINEAR,
        )

    gray_arr = np.asarray(gray, dtype=np.uint8)
    ink_mask = (gray_arr < 200).astype(np.uint8)
    ink_ratio = float(ink_mask.mean())
    if ink_ratio < 0.003 or ink_ratio > 0.95:
        return 0.0

    mask_img = Image.fromarray(ink_mask * 255, mode="L")
    bound = max(1.0, float(max_angle))
    zero_var = _projection_variance(mask_img, 0.0)
    best_angle = 0.0
    best_var = zero_var

    # 粗搜：1.0 度步长
    step = 1.0
    angle = -bound
    while angle <= bound + 1e-9:
        if abs(angle) > 1e-6:
            var = _projection_variance(mask_img, angle)
            if var > best_var:
                best_var = var
                best_angle = angle
        angle += step

    # 细搜：围绕最优角 ±1.0 度按 0.25 度步长收敛
    fine_start = max(-bound, best_angle - 1.0)
    fine_end = min(bound, best_angle + 1.0)
    angle = fine_start
    while angle <= fine_end + 1e-9:
        var = _projection_variance(mask_img, angle)
        if var > best_var:
            best_var = var
            best_angle = angle
        angle += 0.25

    if best_var <= zero_var * _DESKEW_MIN_GAIN_RATIO:
        return 0.0
    return round(best_angle, 2)


def deskew_image_bytes(image_bytes: bytes) -> tuple[bytes, float]:
    """对存在明显倾斜（``|angle| >= 0.8°``）的图像执行白底旋正，并返回 ``(字节流, 估计角度)``。"""
    if not image_bytes:
        return image_bytes, 0.0
    try:
        with Image.open(io.BytesIO(image_bytes)) as img:
            angle = estimate_skew_angle(img)
            if abs(angle) < _DESKEW_MIN_ANGLE_DEG:
                return image_bytes, angle
            rotated = img.convert("RGB").rotate(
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


def _find_vertical_gutter(lines: list[LocalOcrLine]) -> int | None:
    """检测双栏扫描页中部 ``[400, 600]`` 区间内是否存在无窄行跨越的垂直空白分栏线。"""
    narrow_lines = [ln for ln in lines if (ln.bbox[2] - ln.bbox[0]) <= 550]
    if len(narrow_lines) < 4:
        return None

    best_split: int | None = None
    best_balance = -1
    for split_x in range(400, 601, 20):
        left_count = 0
        right_count = 0
        crossed = False
        for ln in narrow_lines:
            x0, _, x1, _ = ln.bbox
            if x1 <= split_x:
                left_count += 1
            elif x0 >= split_x:
                right_count += 1
            else:
                crossed = True
                break
        if crossed or left_count < 2 or right_count < 2:
            continue
        balance = min(left_count, right_count)
        if balance > best_balance:
            best_balance = balance
            best_split = split_x
    return best_split


def _sort_lines_reading_order(lines: list[LocalOcrLine]) -> list[LocalOcrLine]:
    """按双栏垂直分栏检测 + 从上到下 ``(y0, x0)`` 排序本地 OCR 文本行。"""
    if len(lines) <= 1:
        return list(lines)

    split_x = _find_vertical_gutter(lines)
    if split_x is None:
        return sorted(lines, key=lambda ln: (ln.bbox[1], ln.bbox[0]))

    left_col: list[LocalOcrLine] = []
    right_col: list[LocalOcrLine] = []
    spanning: list[LocalOcrLine] = []
    for ln in lines:
        x0, _, x1, _ = ln.bbox
        if x1 <= split_x:
            left_col.append(ln)
        elif x0 >= split_x:
            right_col.append(ln)
        else:
            spanning.append(ln)

    left_col.sort(key=lambda ln: (ln.bbox[1], ln.bbox[0]))
    right_col.sort(key=lambda ln: (ln.bbox[1], ln.bbox[0]))
    col_min_y = min(left_col[0].bbox[1], right_col[0].bbox[1])
    col_max_y = max(left_col[-1].bbox[3], right_col[-1].bbox[3])

    top_spanning: list[LocalOcrLine] = []
    mid_spanning: list[LocalOcrLine] = []
    bottom_spanning: list[LocalOcrLine] = []
    for ln in spanning:
        if ln.bbox[3] <= col_min_y + 10:
            top_spanning.append(ln)
        elif ln.bbox[1] >= col_max_y - 10:
            bottom_spanning.append(ln)
        else:
            mid_spanning.append(ln)
    top_spanning.sort(key=lambda ln: (ln.bbox[1], ln.bbox[0]))
    mid_spanning.sort(key=lambda ln: (ln.bbox[1], ln.bbox[0]))
    bottom_spanning.sort(key=lambda ln: (ln.bbox[1], ln.bbox[0]))
    return [*top_spanning, *left_col, *right_col, *mid_spanning, *bottom_spanning]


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
    """使用纯 ONNX Runtime CPU RapidOCR 执行单页识别，支持去红章与轻量歪斜纠偏预处理。"""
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
        page_w, page_h = int(img.width), int(img.height)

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
