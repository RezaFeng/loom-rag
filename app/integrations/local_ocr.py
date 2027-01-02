# -*- coding: utf-8 -*-
# @Time    : 2027-01-01 06:45:00
# @Author  : yangyuexiong
# @File    : local_ocr.py
"""纯 ONNX Runtime CPU 扫描页结构化文档理解引擎（版面分区、非 Guillotine 拓扑阅读序、原生对焦、PR38 融合与扫描表 LynxTSR）。"""

from __future__ import annotations

import io
import math
import statistics
import threading
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import numpy as np
import onnxruntime as ort
import rapidocr
from PIL import Image, ImageOps
from rapidocr import RapidOCR
from rapidocr.ch_ppocr_rec.typings import TextRecInput
from rapidocr.utils.typings import EngineType, ModelType, OCRVersion

from app.utils.html_table import TableCellSpec, TableGrid, fade_red_seal_for_ocr
from app.utils.image_ops import (
    clamp_thread_count,
    map_rotated_point_to_original,
    otsu_threshold,
    probe_pil_skew_geometry,
)
from app.utils.ocr_signal_ribbon import (
    enhance_dual_polarity_retinex,
    extract_text_ribbons_from_prob_map,
    probe_illumination_degradation,
    run_dbnet_probability_map,
)
from app.utils.onnx_layout_table import (
    LayoutRegion,
    detect_page_layout_regions,
    get_optional_table_engine,
    join_tokens_cjk_aware,
)
from app.utils.reading_order import OrderableBlock, sort_blocks_topological_reading_order

DEFAULT_LOCAL_OCR_MODEL_VER = "rapidocr-ppocrv6-onnx"
_DET_MODEL_FILE = "PP-OCRv6_det_small.onnx"
_REC_MODEL_FILE = "PP-OCRv6_rec_small.onnx"
_REC_MEDIUM_MODEL_FILE = "PP-OCRv6_rec_medium.onnx"
_CLS_MODEL_FILE = "ch_ppocr_mobile_v2.0_cls_mobile.onnx"
REQUIRED_LOCAL_OCR_MODELS: tuple[str, str, str] = (
    _DET_MODEL_FILE,
    _REC_MODEL_FILE,
    _CLS_MODEL_FILE,
)

DEFAULT_DET_AREA_BUDGET = 12_000_000
DEFAULT_REC_AREA_BUDGET = 4_000_000
DEFAULT_MAX_CROPS = 24
DEFAULT_PAGE_DEADLINE_MS = 30_000

_DESKEW_MIN_ANGLE_DEG = 0.8
_DESKEW_MAX_ANGLE_DEG = 15.0
_BASELINE_MAX_SIDE_LEN = 2000
_FOVEATION_TILE_MAX_SIDE = 1600
_MAX_REC_WIDTH = 1024
_REC_HEIGHT = 48
_MEDIUM_REC_CONF_THRESHOLD = 0.65
_GIANT_FIGURE_AREA_NORM = 850_000

_ENGINE_CACHE_LOCK = threading.Lock()
_ENGINE_CACHE: dict[tuple[str, int, int], Any] = {}
_MEDIUM_REC_CACHE: dict[tuple[str, int, int], tuple[ort.InferenceSession, list[str]]] = {}

_REGION_KIND_PRIORITY: dict[str, int] = {
    "table": 0,
    "furniture": 1,
    "heading": 2,
    "caption": 2,
    "formula": 2,
    "seal": 2,
    "paragraph": 3,
    "figure": 4,
}


@dataclass(frozen=True, slots=True)
class _DeskewGeometry:
    """内部纠偏结果与坐标逆变换所需的几何信息。"""

    image_bytes: bytes
    skew_angle_deg: float
    orig_size: tuple[int, int]
    rotated_size: tuple[int, int]
    did_rotate: bool


@dataclass(frozen=True, slots=True)
class _UprightOcrLine:
    """旋正图绝对像素坐标系下的单行 OCR 候选。"""

    text: str
    polygon_px: tuple[tuple[float, float], ...]
    bbox_px: tuple[float, float, float, float]
    confidence: float
    source_rank: int = 0  # 0=baseline, 1=foveation, 2=boundary_recrop


@dataclass(slots=True)
class _PageOcrBudget:
    """单页纯 CPU OCR 预处理张量面积、裁片数与截止时间硬预算守卫。"""

    det_area_budget: int
    rec_area_budget: int
    max_crops: int
    deadline_monotonic: float
    det_area_used: int = 0
    rec_area_used: int = 0
    crops_used: int = 0
    degraded: bool = False

    def is_expired(self) -> bool:
        """检查是否超过页级截止时间。"""
        if time.monotonic() >= self.deadline_monotonic:
            self.degraded = True
            return True
        return False

    @property
    def det_remaining(self) -> int:
        """返回剩余 Det 预处理张量面积预算。"""
        return max(0, self.det_area_budget - self.det_area_used)

    @property
    def rec_remaining(self) -> int:
        """返回剩余 Rec 识别张量面积预算。"""
        return max(0, self.rec_area_budget - self.rec_area_used)

    def try_spend_crop(self) -> bool:
        """尝试消耗 1 次原生分辨率高密裁片配额。"""
        if self.is_expired() or self.crops_used >= self.max_crops:
            self.degraded = True
            return False
        self.crops_used += 1
        return True

    def try_spend_det(self, area: int, *, enforce_deadline: bool = True) -> bool:
        """尝试消耗指定预处理张量面积 ``H_i * W_i``。"""
        if (enforce_deadline and self.is_expired()) or (self.det_area_used + area) > self.det_area_budget:
            self.degraded = True
            return False
        self.det_area_used += area
        return True

    def try_spend_rec(self, area: int, *, enforce_deadline: bool = True) -> bool:
        """尝试消耗指定识别条带张量面积 ``B * H * W``。"""
        if (enforce_deadline and self.is_expired()) or (self.rec_area_used + area) > self.rec_area_budget:
            self.degraded = True
            return False
        self.rec_area_used += area
        return True


@dataclass(frozen=True, slots=True)
class LocalOcrLine:
    """单行本地 OCR 识别结果（归一化 ``[0, 1000]`` 坐标）。"""

    text: str
    bbox: list[int]
    polygon: list[list[int]]
    confidence: float


@dataclass(frozen=True, slots=True)
class LocalOcrBlock:
    """单页结构化本地 OCR 版面块（归一化 ``[0, 1000]`` 坐标，含表格拓扑与 ``furniture`` 隔离）。"""

    kind: str
    text: str
    bbox: list[int]
    polygon: list[list[int]]
    confidence: float
    level: int = 0
    title: str = ""
    html: str = ""
    table_rows: list[list[str]] = field(default_factory=list)
    table_span_meta: dict[str, Any] | None = None


@dataclass(frozen=True, slots=True)
class LocalOcrResult:
    """单页本地 OCR 聚合识别结果。"""

    lines: tuple[LocalOcrLine, ...]
    confidence: float
    skew_angle_deg: float = 0.0
    red_seal_faded: bool = False
    image_size: tuple[int, int] = (0, 0)
    illumination_flattened: bool = False
    blocks: tuple[LocalOcrBlock, ...] = ()
    budget_degraded: bool = False
    det_area_used: int = 0
    rec_area_used: int = 0
    crops_used: int = 0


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


def _get_optional_medium_rec_session(
    model_dir: Path,
    *,
    intra_threads: int,
    inter_threads: int,
    fallback_chars: Sequence[str] = (),
) -> tuple[ort.InferenceSession, list[str]] | None:
    """仅当模型目录内存在非空 ``PP-OCRv6_rec_medium.onnx`` 时懒加载缓存会话；缺文件零开销跳过。"""
    medium_path = model_dir / _REC_MEDIUM_MODEL_FILE
    if not medium_path.is_file() or medium_path.stat().st_size <= 0:
        return None
    safe_intra = clamp_thread_count(intra_threads)
    safe_inter = clamp_thread_count(inter_threads)
    cache_key = (str(medium_path.resolve()), safe_intra, safe_inter)
    with _ENGINE_CACHE_LOCK:
        cached = _MEDIUM_REC_CACHE.get(cache_key)
        if cached is not None:
            return cached
        opts = ort.SessionOptions()
        opts.enable_cpu_mem_arena = False
        opts.intra_op_num_threads = safe_intra
        opts.inter_op_num_threads = safe_inter
        sess = ort.InferenceSession(str(medium_path), sess_options=opts, providers=["CPUExecutionProvider"])
        meta_chars = sess.get_modelmeta().custom_metadata_map.get("character", "")
        chars = ["blank", *meta_chars.splitlines(), " "] if meta_chars else list(fallback_chars)
        entry = (sess, chars)
        _MEDIUM_REC_CACHE[cache_key] = entry
        return entry


def clear_local_ocr_engine_cache() -> None:
    """清空进程内 RapidOCR 与可选 Medium Rec 单例缓存（供测试隔离或内存回收使用）。"""
    with _ENGINE_CACHE_LOCK:
        _ENGINE_CACHE.clear()
        _MEDIUM_REC_CACHE.clear()


def estimate_skew_angle(image: Image.Image, *, max_angle: float = _DESKEW_MAX_ANGLE_DEG) -> float:
    """调用 PR38 统一 15° 歪斜几何探针估计页面倾斜角度（单位：度，供 ``rotate(-angle)`` 旋正）。"""
    probe = probe_pil_skew_geometry(
        image,
        max_angle=max_angle,
        angle_threshold=_DESKEW_MIN_ANGLE_DEG,
    )
    return probe.angle_deg if probe.needs_deskew else 0.0


def _deskew_image_with_geometry(image_bytes: bytes) -> _DeskewGeometry:
    """对明显倾斜图像做 EXIF 纠偏与单次歪斜探针白底旋正，并返回逆变换所需的完整几何信息。"""
    if not image_bytes:
        return _DeskewGeometry(
            image_bytes=image_bytes,
            skew_angle_deg=0.0,
            orig_size=(0, 0),
            rotated_size=(0, 0),
            did_rotate=False,
        )
    try:
        with Image.open(io.BytesIO(image_bytes)) as img:
            transposed = ImageOps.exif_transpose(img)
            orig_size = (int(transposed.width), int(transposed.height))
            angle = estimate_skew_angle(transposed)
            if abs(angle) < _DESKEW_MIN_ANGLE_DEG:
                return _DeskewGeometry(
                    image_bytes=image_bytes,
                    skew_angle_deg=angle,
                    orig_size=orig_size,
                    rotated_size=orig_size,
                    did_rotate=False,
                )
            rotated = transposed.convert("RGB").rotate(
                -angle,
                resample=Image.Resampling.BICUBIC,
                expand=True,
                fillcolor=(255, 255, 255),
            )
            rotated_size = (int(rotated.width), int(rotated.height))
            out = io.BytesIO()
            rotated.save(out, format="PNG")
            return _DeskewGeometry(
                image_bytes=out.getvalue(),
                skew_angle_deg=angle,
                orig_size=orig_size,
                rotated_size=rotated_size,
                did_rotate=True,
            )
    except Exception:  # noqa: BLE001
        return _DeskewGeometry(
            image_bytes=image_bytes,
            skew_angle_deg=0.0,
            orig_size=(0, 0),
            rotated_size=(0, 0),
            did_rotate=False,
        )


def deskew_image_bytes(image_bytes: bytes) -> tuple[bytes, float]:
    """对存在明显倾斜（``|angle| >= 0.8°``）的图像先做 EXIF 纠偏再白底旋正，并返回 ``(字节流, 估计角度)``。"""
    geom = _deskew_image_with_geometry(image_bytes)
    return geom.image_bytes, geom.skew_angle_deg


def _clamp_1000(value: float) -> int:
    """将归一化坐标约束并取整到 ``[0, 1000]`` 区间。"""
    return max(0, min(1000, round(value)))


def _extract_box_points(raw_box: Any) -> list[tuple[float, float]] | None:
    """提取检测多边形的二维浮点顶点列表（至少 3 个有效顶点）。"""
    if raw_box is None:
        return None
    try:
        pts_raw = raw_box.tolist() if hasattr(raw_box, "tolist") else raw_box
    except Exception:  # noqa: BLE001
        return None
    if not isinstance(pts_raw, (list, tuple)) or len(pts_raw) < 3:
        return None
    points: list[tuple[float, float]] = []
    for pt in pts_raw:
        if not isinstance(pt, (list, tuple)) or len(pt) != 2:
            continue
        try:
            points.append((float(pt[0]), float(pt[1])))
        except (TypeError, ValueError):
            continue
    return points if len(points) >= 3 else None


def _map_upright_points_to_orig_1000(
    points: Sequence[tuple[float, float]],
    *,
    orig_size: tuple[int, int],
    rotated_size: tuple[int, int],
    skew_angle_deg: float,
    did_rotate: bool,
) -> tuple[list[int], list[list[int]]]:
    """将旋正图浮点像素多边形逆映射回原图 ``[0, 1000]`` 归一化 ``(bbox, polygon)``。"""
    orig_w, orig_h = float(max(1, orig_size[0])), float(max(1, orig_size[1]))
    mapped = (
        [
            map_rotated_point_to_original(
                px,
                py,
                orig_size=orig_size,
                rotated_size=rotated_size,
                skew_angle_deg=skew_angle_deg,
            )
            for px, py in points
        ]
        if did_rotate
        else list(points)
    )
    polygon = [[_clamp_1000((px / orig_w) * 1000.0), _clamp_1000((py / orig_h) * 1000.0)] for px, py in mapped]
    xs = [pt[0] for pt in polygon]
    ys = [pt[1] for pt in polygon]
    return [min(xs), min(ys), max(xs), max(ys)], polygon


def _upright_bbox_to_1000(bbox_px: tuple[float, float, float, float], rot_w: int, rot_h: int) -> tuple[int, int, int, int]:
    """将旋正图像素矩形归一化至 ``[0, 1000]`` 整型四元组。"""
    wf = float(max(1, rot_w))
    hf = float(max(1, rot_h))
    x0 = _clamp_1000(bbox_px[0] / wf * 1000.0)
    y0 = _clamp_1000(bbox_px[1] / hf * 1000.0)
    x1 = _clamp_1000(bbox_px[2] / wf * 1000.0)
    y1 = _clamp_1000(bbox_px[3] / hf * 1000.0)
    return (min(x0, x1), min(y0, y1), max(x0, x1), max(y0, y1))


def map_layout_region_kind(label: str, bbox_norm: Sequence[int]) -> tuple[str, int]:
    """将版面检测标签与归一化 ``[0, 1000]`` 框映射为统一 ``(kind, heading_level)`` 并隔离页眉页脚与页边注释。"""
    norm = label.strip().lower()
    x0, y0, x1, y1 = int(bbox_norm[0]), int(bbox_norm[1]), int(bbox_norm[2]), int(bbox_norm[3])
    if norm == "doc_title":
        return ("heading", 1)
    if norm in {"paragraph_title", "title", "section_header", "section_title", "sub_title"}:
        return ("heading", 2)
    if norm == "table":
        return ("table", 0)
    if norm in {"figure", "image", "chart"}:
        return ("figure", 0)
    if norm in {"figure_caption", "table_caption", "caption", "figure_title", "table_title"}:
        return ("caption", 0)
    if norm in {"formula", "equation", "display_formula", "inline_formula"}:
        return ("formula", 0)
    if norm == "seal":
        return ("seal", 0)
    if norm in {"header", "footer", "number", "page_number", "header_image", "footer_image"}:
        if y1 <= 120 or y0 >= 880:
            return ("furniture", 0)
        return ("paragraph", 0)
    if norm == "aside_text":
        if x1 <= 120 or x0 >= 880:
            return ("furniture", 0)
        return ("paragraph", 0)
    return ("paragraph", 0)


def _compute_det_input_size(orig_h: int, orig_w: int, max_side_len: int) -> tuple[int, int]:
    """精确计算 ``run_dbnet_probability_map`` 分配的 32 对齐 Det 预处理张量尺寸 ``(H_det, W_det)``。"""
    safe_max = max(32, int(max_side_len))
    safe_min = max(32, min(736, safe_max))
    longest = float(max(orig_h, orig_w))
    shortest = float(min(orig_h, orig_w))
    ratio = 1.0
    if longest > float(safe_max):
        ratio = float(safe_max) / longest
    elif shortest < float(safe_min):
        ratio = min(float(safe_min) / max(shortest, 1.0), float(safe_max) / max(longest, 1.0))
    max_aligned = max(32, (safe_max // 32) * 32)
    resize_h = min(max_aligned, max(32, round((orig_h * ratio) / 32.0) * 32))
    resize_w = min(max_aligned, max(32, round((orig_w * ratio) / 32.0) * 32))
    return resize_h, resize_w


def _fit_max_side_to_det_budget(
    orig_h: int,
    orig_w: int,
    desired_max_side: int,
    remaining_area: int,
) -> tuple[int, int, int] | None:
    """在剩余 Det 面积预算内计算满足 ``H_det * W_det <= remaining_area`` 的最大合法 ``max_side_len``。"""
    if remaining_area < 32 * 32:
        return None
    cand = max(32, min(int(desired_max_side), _BASELINE_MAX_SIDE_LEN))
    rh, rw = _compute_det_input_size(orig_h, orig_w, cand)
    if rh * rw <= remaining_area:
        return (cand, rh, rw)

    est_scale = math.sqrt(float(remaining_area) / float(max(1, orig_h * orig_w)))
    cand = max(32, min(cand, (int(max(orig_h, orig_w) * est_scale) // 32) * 32))
    while cand >= 32:
        rh, rw = _compute_det_input_size(orig_h, orig_w, cand)
        if rh * rw <= remaining_area:
            return (cand, rh, rw)
        cand -= 32
    return None


def _run_medium_rec_single(
    medium_entry: tuple[ort.InferenceSession, list[str]],
    bgr_crop: np.ndarray,
) -> tuple[str, float]:
    """对单条低置信/空识别 BGR 条带运行可选 ``PP-OCRv6_rec_medium.onnx`` 动态宽度重识。"""
    sess, chars = medium_entry
    if not chars:
        return "", 0.0
    ch, cw = bgr_crop.shape[:2]
    w_dyn = max(32, min(_MAX_REC_WIDTH, math.ceil(float(_REC_HEIGHT) * float(cw) / float(max(ch, 1)))))
    if ch == _REC_HEIGHT and cw == w_dyn:
        resized = bgr_crop.astype(np.float32)
    else:
        rgb_tmp = bgr_crop[..., ::-1]
        resized_rgb = np.asarray(
            Image.fromarray(rgb_tmp, mode="RGB").resize((w_dyn, _REC_HEIGHT), resample=Image.Resampling.BILINEAR),
            dtype=np.float32,
        )
        resized = resized_rgb[..., ::-1]
    inp = np.ascontiguousarray(((resized / 255.0 - 0.5) / 0.5).transpose(2, 0, 1)[None, ...], dtype=np.float32)
    logits = np.asarray(sess.run(None, {sess.get_inputs()[0].name: inp})[0])
    idx = logits.argmax(axis=2)[0]
    probs = logits.max(axis=2)[0]
    sel = np.ones(len(idx), dtype=bool)
    sel[1:] = idx[1:] != idx[:-1]
    sel &= idx != 0
    if not bool(np.any(sel)):
        return "", 0.0
    text = "".join(chars[int(i)] for i in idx[sel] if 0 <= int(i) < len(chars)).strip()
    conf = max(0.0, min(1.0, float(np.mean(probs[sel])))) if text else 0.0
    return text, conf


def _prepare_bgr_rec_crop(crop_rgb: np.ndarray) -> tuple[np.ndarray, int]:
    """将 RGB 文本条带按动态宽度上限 ``1024`` 规整为 BGR 推理输入，并返回动态宽度 ``W_j``。"""
    ch, cw = crop_rgb.shape[:2]
    w_dyn = max(32, min(_MAX_REC_WIDTH, math.ceil(float(_REC_HEIGHT) * float(cw) / float(max(ch, 1)))))
    if float(cw) / float(max(ch, 1)) > (float(_MAX_REC_WIDTH) / float(_REC_HEIGHT)):
        resized_rgb = np.asarray(
            Image.fromarray(crop_rgb, mode="RGB").resize((w_dyn, _REC_HEIGHT), resample=Image.Resampling.BILINEAR),
            dtype=np.uint8,
        )
        return np.ascontiguousarray(resized_rgb[..., ::-1]), w_dyn
    return np.ascontiguousarray(crop_rgb[..., ::-1]), w_dyn


def _get_rec_model_batch_spec(rec_model: Any) -> tuple[int, int, int]:
    """读取 RapidOCR ``TextRecognizer`` 的真实 ``(img_h, min_img_w, batch_num)`` 批量填充规格。"""
    rec_shape = getattr(rec_model, "rec_image_shape", (3, _REC_HEIGHT, 320))
    img_h = max(8, int(rec_shape[1])) if len(rec_shape) >= 3 else _REC_HEIGHT
    min_img_w = max(32, int(rec_shape[2])) if len(rec_shape) >= 3 else 320
    batch_num = max(1, int(getattr(rec_model, "rec_batch_num", 6)))
    return img_h, min_img_w, batch_num


def _compute_rapidocr_rec_tensor_area(
    crops: Sequence[np.ndarray],
    *,
    img_h: int,
    min_img_w: int,
    batch_num: int,
) -> int:
    """严格复现 RapidOCR ``TextRecognizer`` 按宽高比排序与微批零填充的真实 ONNX 输入张量面积 ``sum(B * H * W)``。"""
    if not crops:
        return 0
    wh_ratios = [float(img.shape[1]) / float(max(1, img.shape[0])) for img in crops]
    indices = np.argsort(np.array(wh_ratios))
    base_ratio = float(min_img_w) / float(max(1, img_h))
    total_area = 0
    for beg in range(0, len(crops), batch_num):
        end = min(len(crops), beg + batch_num)
        max_wh = base_ratio
        for pos in range(beg, end):
            ratio = wh_ratios[int(indices[pos])]
            if ratio > max_wh:
                max_wh = ratio
        batch_w = int(img_h * max_wh)
        total_area += (end - beg) * img_h * batch_w
    return total_area


def _run_det_ribbon_rec_on_crop(
    engine: Any,
    rgb_crop: np.ndarray,
    *,
    offset_x: int,
    offset_y: int,
    max_side_len: int,
    budget: _PageOcrBudget,
    medium_rec: tuple[ort.InferenceSession, list[str]] | None,
    source_rank: int,
    allow_shrink_to_budget: bool = False,
) -> tuple[list[_UprightOcrLine], bool]:
    """在硬张量预算保护下对单个裁片执行 DBNet 概率图检测、PR38 弧长条带展开与 PP-OCRv6 识别。"""
    enforce_deadline = source_rank > 0
    ch, cw = rgb_crop.shape[:2]
    if ch < 4 or cw < 4 or (enforce_deadline and budget.is_expired()):
        return [], False

    if allow_shrink_to_budget:
        fitted = _fit_max_side_to_det_budget(ch, cw, max_side_len, budget.det_remaining)
        if fitted is None:
            budget.degraded = True
            return [], False
        eff_max_side, det_h, det_w = fitted
        if eff_max_side < min(max_side_len, max(ch, cw)):
            budget.degraded = True
    else:
        eff_max_side = max_side_len
        det_h, det_w = _compute_det_input_size(ch, cw, eff_max_side)

    if not budget.try_spend_det(det_h * det_w, enforce_deadline=enforce_deadline):
        return [], False

    det_model = engine._load_det_model()  # noqa: SLF001
    det_session = det_model.session.session
    prob_map, sx, sy = run_dbnet_probability_map(det_session, rgb_crop, max_side_len=eff_max_side)
    ribbons = extract_text_ribbons_from_prob_map(
        prob_map,
        rgb_crop,
        scale_x=sx,
        scale_y=sy,
        rec_height=_REC_HEIGHT,
        max_rec_width=_MAX_REC_WIDTH,
    )
    if not ribbons:
        if not enforce_deadline:
            budget.is_expired()
        return [], True

    rec_model = engine._load_rec_model()  # noqa: SLF001
    img_h, min_img_w, batch_num = _get_rec_model_batch_spec(rec_model)

    prepared_bgr: list[np.ndarray] = []
    prepared_widths: list[int] = []
    for rb in ribbons:
        bgr_crop, w_dyn = _prepare_bgr_rec_crop(rb.crop_rgb)
        prepared_bgr.append(bgr_crop)
        prepared_widths.append(w_dyn)

    # 严格按 TextRecognizer 实际微批零填充张量面积预演截断，确保送入 ONNX 的真实面积 <= B_rec
    rem_rec = budget.rec_remaining
    accepted_count = 0
    accepted_area = 0
    for k in range(1, len(prepared_bgr) + 1):
        cand_area = _compute_rapidocr_rec_tensor_area(
            prepared_bgr[:k],
            img_h=img_h,
            min_img_w=min_img_w,
            batch_num=batch_num,
        )
        if cand_area <= rem_rec:
            accepted_count = k
            accepted_area = cand_area
        else:
            break

    completed_all_rec = accepted_count == len(ribbons)
    if not completed_all_rec:
        budget.degraded = True
    if accepted_count == 0 or not budget.try_spend_rec(accepted_area, enforce_deadline=enforce_deadline):
        if not enforce_deadline:
            budget.is_expired()
        return [], False

    accepted_ribbons = ribbons[:accepted_count]
    bgr_crops = prepared_bgr[:accepted_count]
    rec_widths = prepared_widths[:accepted_count]

    rec_imgs = bgr_crops
    if getattr(engine, "use_cls", True):
        cls_model = engine._load_cls_model()  # noqa: SLF001
        cls_out = cls_model(bgr_crops)
        if cls_out is not None and getattr(cls_out, "img_list", None):
            rec_imgs = cls_out.img_list

    rec_out = rec_model(TextRecInput(img=rec_imgs, return_word_box=False))
    raw_txts = list(rec_out.txts or [])
    raw_scores = list(rec_out.scores or [])

    lines: list[_UprightOcrLine] = []
    ox_f, oy_f = float(offset_x), float(offset_y)
    for idx, (rb, raw_txt, raw_score) in enumerate(zip(accepted_ribbons, raw_txts, raw_scores, strict=False)):
        text = str(raw_txt or "").strip()
        try:
            conf = max(0.0, min(1.0, float(raw_score)))
        except (TypeError, ValueError):
            conf = 0.0

        # 可选 Medium 单行级联重识：仅在模型目录预置 PP-OCRv6_rec_medium.onnx 时触发（按其实际 48 * w_dyn 计扣）
        if (
            medium_rec is not None
            and (not text or conf < _MEDIUM_REC_CONF_THRESHOLD)
            and budget.try_spend_rec(_REC_HEIGHT * rec_widths[idx], enforce_deadline=True)
        ):
            med_txt, med_conf = _run_medium_rec_single(medium_rec, rec_imgs[idx])
            if med_txt and (not text or med_conf > conf):
                text = med_txt
                conf = med_conf

        if not text:
            continue
        shifted_poly = tuple((px + ox_f, py + oy_f) for px, py in rb.polygon_px)
        shifted_bbox = (
            rb.bbox_px[0] + ox_f,
            rb.bbox_px[1] + oy_f,
            rb.bbox_px[2] + ox_f,
            rb.bbox_px[3] + oy_f,
        )
        lines.append(
            _UprightOcrLine(
                text=text,
                polygon_px=shifted_poly,
                bbox_px=shifted_bbox,
                confidence=conf,
                source_rank=source_rank,
            ),
        )
    if not enforce_deadline:
        budget.is_expired()
    return lines, completed_all_rec


def _run_stub_ocr_engine(engine: Any, image_bytes: bytes) -> list[_UprightOcrLine]:
    """兼容仅实现可调用协议的测试替身 OCR 引擎，解析其像素框与识别文本。"""
    raw_output = engine(image_bytes)
    boxes = getattr(raw_output, "boxes", None)
    txts = getattr(raw_output, "txts", None)
    scores = getattr(raw_output, "scores", None)
    if boxes is None or txts is None or scores is None or len(txts) == 0:
        return []
    lines: list[_UprightOcrLine] = []
    for raw_box, raw_txt, raw_score in zip(boxes, txts, scores, strict=False):
        text = str(raw_txt or "").strip()
        if not text:
            continue
        points = _extract_box_points(raw_box)
        if points is None:
            continue
        xs = [p[0] for p in points]
        ys = [p[1] for p in points]
        try:
            conf = max(0.0, min(1.0, float(raw_score)))
        except (TypeError, ValueError):
            conf = 0.0
        lines.append(
            _UprightOcrLine(
                text=text,
                polygon_px=tuple(points),
                bbox_px=(min(xs), min(ys), max(xs), max(ys)),
                confidence=conf,
                source_rank=0,
            ),
        )
    return lines


def _box_overlap_metrics(
    a: tuple[float, float, float, float],
    b: tuple[float, float, float, float],
) -> tuple[float, float, float]:
    """计算两个像素矩形的 ``(iou, iomin, y_overlap_ratio)``。"""
    ix0 = max(a[0], b[0])
    iy0 = max(a[1], b[1])
    ix1 = min(a[2], b[2])
    iy1 = min(a[3], b[3])
    iw = max(0.0, ix1 - ix0)
    ih = max(0.0, iy1 - iy0)
    inter = iw * ih
    if inter <= 0.0:
        return 0.0, 0.0, 0.0
    area_a = max(1e-6, (a[2] - a[0]) * (a[3] - a[1]))
    area_b = max(1e-6, (b[2] - b[0]) * (b[3] - b[1]))
    union = max(1e-6, area_a + area_b - inter)
    min_h = max(1e-6, min(a[3] - a[1], b[3] - b[1]))
    return inter / union, inter / min(area_a, area_b), ih / min_h


def _char_similarity(a: str, b: str) -> float:
    """计算两段去空白文本的有序字符重合度 ``[0, 1]``。"""
    sa = "".join(a.split()).lower()
    sb = "".join(b.split()).lower()
    if not sa or not sb:
        return 0.0
    if sa == sb or sa in sb or sb in sa:
        return 1.0
    counts_a: dict[str, int] = {}
    for ch in sa:
        counts_a[ch] = counts_a.get(ch, 0) + 1
    common = 0
    for ch in sb:
        rem = counts_a.get(ch, 0)
        if rem > 0:
            common += 1
            counts_a[ch] = rem - 1
    return (2.0 * common) / float(len(sa) + len(sb))


def _deduplicate_ocr_lines(lines: Sequence[_UprightOcrLine]) -> list[_UprightOcrLine]:
    """基于多边形空间重叠（IoU/IoMin）+ 基线对齐 + 文本一致性联合去重，严禁仅按字符串去重。"""
    if len(lines) <= 1:
        return list(lines)

    # 优先保留边界重裁 > 原生对焦 > 基线，其次文本更长、置信度更高
    ranked = sorted(
        lines,
        key=lambda ln: (
            -ln.source_rank,
            -len("".join(ln.text.split())),
            -ln.confidence,
            ln.bbox_px[1],
            ln.bbox_px[0],
        ),
    )
    kept: list[_UprightOcrLine] = []
    for cand in ranked:
        c_cy = (cand.bbox_px[1] + cand.bbox_px[3]) / 2.0
        c_h = max(1.0, cand.bbox_px[3] - cand.bbox_px[1])
        is_dup = False
        for existing in kept:
            iou, iomin, y_ov_ratio = _box_overlap_metrics(cand.bbox_px, existing.bbox_px)
            if iou < 0.35 and iomin < 0.50:
                continue
            e_cy = (existing.bbox_px[1] + existing.bbox_px[3]) / 2.0
            e_h = max(1.0, existing.bbox_px[3] - existing.bbox_px[1])
            if abs(c_cy - e_cy) > 0.55 * min(c_h, e_h) or y_ov_ratio < 0.45:
                continue
            sim = _char_similarity(cand.text, existing.text)
            if sim >= 0.65 or iou >= 0.68:
                is_dup = True
                break
        if not is_dup:
            kept.append(cand)
    return kept


def _build_foveation_core_tiles(
    rot_w: int,
    rot_h: int,
    layout_regions: Sequence[tuple[LayoutRegion, str, int]],
) -> tuple[list[tuple[int, int, int, int, bool]], list[tuple[str, float, float, float]]]:
    """将待对焦区域合并去重并切分为互不重叠的原生分辨率核心裁片与内部切分边界列表。"""
    raw_zones: list[tuple[int, int, int, int, bool]] = []
    for reg, kind, _ in layout_regions:
        if kind == "figure":
            continue
        x0 = max(0, min(rot_w - 1, math.floor(reg.bbox_norm[0] / 1000.0 * rot_w)))
        y0 = max(0, min(rot_h - 1, math.floor(reg.bbox_norm[1] / 1000.0 * rot_h)))
        x1 = max(x0 + 1, min(rot_w, math.ceil(reg.bbox_norm[2] / 1000.0 * rot_w)))
        y1 = max(y0 + 1, min(rot_h, math.ceil(reg.bbox_norm[3] / 1000.0 * rot_h)))
        raw_zones.append((x0, y0, x1, y1, kind == "table"))

    if not raw_zones:
        raw_zones = [(0, 0, rot_w, rot_h, False)]

    # 合并空间重叠的待对焦区域，保证后续核心裁片两两互不重叠（不重复对同一像素跑 Det）
    merged: list[list[Any]] = []
    for z in sorted(raw_zones, key=lambda item: (item[1], item[0])):
        zx0, zy0, zx1, zy1, z_tbl = z
        did_merge = False
        for m in merged:
            if zx0 < m[2] and zx1 > m[0] and zy0 < m[3] and zy1 > m[1]:
                m[0] = min(m[0], zx0)
                m[1] = min(m[1], zy0)
                m[2] = max(m[2], zx1)
                m[3] = max(m[3], zy1)
                m[4] = bool(m[4] or z_tbl)
                did_merge = True
                break
        if not did_merge:
            merged.append([zx0, zy0, zx1, zy1, z_tbl])

    # 若合并后仍因传递重叠存在交集，二次收口
    changed = True
    while changed and len(merged) > 1:
        changed = False
        out_m: list[list[Any]] = []
        for cur in merged:
            hit = False
            for prev in out_m:
                if cur[0] < prev[2] and cur[2] > prev[0] and cur[1] < prev[3] and cur[3] > prev[1]:
                    prev[0] = min(prev[0], cur[0])
                    prev[1] = min(prev[1], cur[1])
                    prev[2] = max(prev[2], cur[2])
                    prev[3] = max(prev[3], cur[3])
                    prev[4] = bool(prev[4] or cur[4])
                    hit = True
                    changed = True
                    break
            if not hit:
                out_m.append(cur)
        merged = out_m

    tiles: list[tuple[int, int, int, int, bool]] = []
    internal_cuts: list[tuple[str, float, float, float]] = []
    for zx0, zy0, zx1, zy1, is_tbl in merged:
        zw = zx1 - zx0
        zh = zy1 - zy0
        nx = max(1, math.ceil(zw / _FOVEATION_TILE_MAX_SIDE))
        ny = max(1, math.ceil(zh / _FOVEATION_TILE_MAX_SIDE))
        xs = [round(zx0 + zw * i / nx) for i in range(nx + 1)]
        ys = [round(zy0 + zh * j / ny) for j in range(ny + 1)]
        xs[0], xs[-1] = zx0, zx1
        ys[0], ys[-1] = zy0, zy1
        internal_cuts.extend(("x", float(xs[i]), float(zy0), float(zy1)) for i in range(1, nx))
        internal_cuts.extend(("y", float(ys[j]), float(zx0), float(zx1)) for j in range(1, ny))
        tiles.extend((xs[i], ys[j], xs[i + 1], ys[j + 1], is_tbl) for j in range(ny) for i in range(nx) if xs[i + 1] > xs[i] and ys[j + 1] > ys[j])

    tiles.sort(key=lambda t: (0 if t[4] else 1, t[1], t[0]))
    return tiles, internal_cuts


def _should_trigger_foveation(
    rot_w: int,
    rot_h: int,
    baseline_lines: Sequence[_UprightOcrLine],
    layout_regions: Sequence[tuple[LayoutRegion, str, int]],
) -> bool:
    """判定是否需要启用原生分辨率区域对焦（超 2000px 大图或整页缩放后有效行高低于 16px）。"""
    if max(rot_w, rot_h) > _BASELINE_MAX_SIDE_LEN:
        return True
    if not layout_regions or not baseline_lines:
        return False
    scale_base = min(1.0, float(_BASELINE_MAX_SIDE_LEN) / float(max(1, rot_w, rot_h)))
    heights = [(ln.bbox_px[3] - ln.bbox_px[1]) * scale_base for ln in baseline_lines if (ln.bbox_px[3] - ln.bbox_px[1]) > 0.0]
    if heights and float(statistics.median(heights)) < 16.0:
        return True
    return any(
        kind == "table" and (reg.bbox_norm[3] - reg.bbox_norm[1]) * rot_h / 1000.0 > 400.0 and len(baseline_lines) >= 8 for reg, kind, _ in layout_regions
    )


def _point_in_core(cx: float, cy: float, core: tuple[int, int, int, int], rot_w: int, rot_h: int) -> bool:
    """按半开核心区间规则判定像素质心是否唯一归属当前核心裁片。"""
    x0, y0, x1, y1 = core
    in_x = (cx >= x0) and (cx <= x1 if x1 >= rot_w else cx < x1)
    in_y = (cy >= y0) and (cy <= y1 if y1 >= rot_h else cy < y1)
    return in_x and in_y


def _line_touches_internal_cut(
    ln: _UprightOcrLine,
    axis: str,
    cut_pos: float,
    span_lo: float,
    span_hi: float,
) -> bool:
    """判定检测行边界框是否跨过或落入指定内部切线的 ``±eps_edge`` 边界带内。"""
    bx0, by0, bx1, by1 = ln.bbox_px
    lh = max(8.0, by1 - by0)
    eps_edge = max(8.0, 0.25 * lh)
    if axis == "x":
        return by1 >= span_lo and by0 <= span_hi and bx0 < (cut_pos + eps_edge) and bx1 > (cut_pos - eps_edge)
    return bx1 >= span_lo and bx0 <= span_hi and by0 < (cut_pos + eps_edge) and by1 > (cut_pos - eps_edge)


def _line_straddles_internal_cut(
    ln: _UprightOcrLine,
    axis: str,
    cut_pos: float,
    span_lo: float,
    span_hi: float,
) -> bool:
    """判定检测行是否真实横跨指定内部切线两侧。"""
    bx0, by0, bx1, by1 = ln.bbox_px
    lh = max(8.0, by1 - by0)
    if axis == "x":
        eps_x = max(8.0, 0.25 * lh)
        return by1 >= span_lo and by0 <= span_hi and bx0 < (cut_pos - eps_x) and bx1 > (cut_pos + eps_x)
    eps_y = min(max(2.0, 0.25 * lh), 0.45 * lh)
    return bx1 >= span_lo and bx0 <= span_hi and by0 < (cut_pos - eps_y) and by1 > (cut_pos + eps_y)


def _run_foveated_ocr(
    engine: Any,
    ocr_rgb: np.ndarray,
    baseline_lines: list[_UprightOcrLine],
    layout_regions: Sequence[tuple[LayoutRegion, str, int]],
    *,
    budget: _PageOcrBudget,
    medium_rec: tuple[ort.InferenceSession, list[str]] | None,
) -> list[_UprightOcrLine]:
    """在张量面积、裁片数与截止时间硬预算下执行原生分辨率区域对焦、边界行补裁与联合去重。"""
    rot_h, rot_w = ocr_rgb.shape[:2]
    tiles, internal_cuts = _build_foveation_core_tiles(rot_w, rot_h, layout_regions)
    delta = max(16, int(0.04 * min(rot_w, rot_h)))

    foveated_lines: list[_UprightOcrLine] = []
    # 保留落于核心边界 ±eps_edge 带内的未过滤原始检测行，避免亚像素质心抖动导致跨界行在双侧被同时丢弃
    cut_probe_lines: list[_UprightOcrLine] = []
    covered_cores: list[tuple[int, int, int, int]] = []

    for cx0, cy0, cx1, cy1, _is_tbl in tiles:
        if budget.is_expired():
            break
        ex0 = max(0, cx0 - delta)
        ey0 = max(0, cy0 - delta)
        ex1 = min(rot_w, cx1 + delta)
        ey1 = min(rot_h, cy1 + delta)
        cw = ex1 - ex0
        ch = ey1 - ey0
        if cw < 8 or ch < 8:
            continue

        # 控制小裁片缩放上限，避免 736/min_side 无谓放大数倍；大裁片保持 1:1 原生分辨率
        longest_crop = max(cw, ch)
        crop_max_side = min(_BASELINE_MAX_SIDE_LEN, longest_crop) if longest_crop >= 736 else min(_BASELINE_MAX_SIDE_LEN, max(32, round(longest_crop * 1.5)))
        det_h, det_w = _compute_det_input_size(ch, cw, crop_max_side)
        if (det_h * det_w) > budget.det_remaining or not budget.try_spend_crop():
            budget.degraded = True
            break

        crop_lines, completed_rec = _run_det_ribbon_rec_on_crop(
            engine,
            ocr_rgb[ey0:ey1, ex0:ex1],
            offset_x=ex0,
            offset_y=ey0,
            max_side_len=crop_max_side,
            budget=budget,
            medium_rec=medium_rec,
            source_rank=1,
            allow_shrink_to_budget=False,
        )
        core = (cx0, cy0, cx1, cy1)
        for ln in crop_lines:
            lx = (ln.bbox_px[0] + ln.bbox_px[2]) / 2.0
            ly = (ln.bbox_px[1] + ln.bbox_px[3]) / 2.0
            if _point_in_core(lx, ly, core, rot_w, rot_h):
                foveated_lines.append(ln)
            bx0, by0, bx1, by1 = ln.bbox_px
            eps_edge = max(8.0, 0.25 * max(8.0, by1 - by0))
            near_core_edge = (
                (cx0 > 0 and bx0 < (cx0 + eps_edge) and bx1 > (cx0 - eps_edge))
                or (cx1 < rot_w and bx0 < (cx1 + eps_edge) and bx1 > (cx1 - eps_edge))
                or (cy0 > 0 and by0 < (cy0 + eps_edge) and by1 > (cy0 - eps_edge))
                or (cy1 < rot_h and by0 < (cy1 + eps_edge) and by1 > (cy1 - eps_edge))
            )
            if near_core_edge:
                cut_probe_lines.append(ln)
        if completed_rec:
            covered_cores.append(core)
        else:
            break

    # 内部切分边界跨界行补裁重识（基于未过滤边界带候选探测，防亚像素质心抖动丢行与预算耗尽丢行）
    boundary_lines: list[_UprightOcrLine] = []
    uncut_fallback_lines: list[_UprightOcrLine] = []
    unrecropped_cuts: list[tuple[str, float, float, float]] = []

    if internal_cuts and (cut_probe_lines or foveated_lines):
        probe_pool = [*cut_probe_lines, *foveated_lines]
        for axis, cut_pos, span_lo, span_hi in internal_cuts:
            near_lines = [ln for ln in probe_pool if _line_touches_internal_cut(ln, axis, cut_pos, span_lo, span_hi)]
            if not near_lines:
                continue
            if budget.is_expired():
                uncut_fallback_lines.extend(near_lines)
                unrecropped_cuts.append((axis, cut_pos, span_lo, span_hi))
                continue

            # 按行带聚合需要跨边界重裁的条带
            near_lines.sort(key=lambda item: (item.bbox_px[1] + item.bbox_px[3]) / 2.0)
            groups: list[list[_UprightOcrLine]] = []
            for ln in near_lines:
                cy = (ln.bbox_px[1] + ln.bbox_px[3]) / 2.0
                lh = max(8.0, ln.bbox_px[3] - ln.bbox_px[1])
                if groups:
                    prev = groups[-1][-1]
                    p_cy = (prev.bbox_px[1] + prev.bbox_px[3]) / 2.0
                    p_h = max(8.0, prev.bbox_px[3] - prev.bbox_px[1])
                    if abs(cy - p_cy) <= 0.75 * max(lh, p_h):
                        groups[-1].append(ln)
                        continue
                groups.append([ln])

            cut_had_fallback = False
            for grp in groups:
                lh_max = max(max(8.0, g.bbox_px[3] - g.bbox_px[1]) for g in grp)
                pad_x = max(24, round(lh_max * 1.5))
                pad_y = max(16, round(lh_max * 0.8))
                sx0 = max(0, math.floor(min(g.bbox_px[0] for g in grp)) - pad_x)
                sy0 = max(0, math.floor(min(g.bbox_px[1] for g in grp)) - pad_y)
                sx1 = min(rot_w, math.ceil(max(g.bbox_px[2] for g in grp)) + pad_x)
                sy1 = min(rot_h, math.ceil(max(g.bbox_px[3] for g in grp)) + pad_y)
                sw, sh = sx1 - sx0, sy1 - sy0
                if sw < 8 or sh < 8:
                    uncut_fallback_lines.extend(grp)
                    cut_had_fallback = True
                    continue
                strip_longest = max(sw, sh)
                strip_max_side = (
                    min(_BASELINE_MAX_SIDE_LEN, strip_longest) if strip_longest >= 736 else min(_BASELINE_MAX_SIDE_LEN, max(32, round(strip_longest * 1.5)))
                )
                s_det_h, s_det_w = _compute_det_input_size(sh, sw, strip_max_side)
                if (s_det_h * s_det_w) > budget.det_remaining or not budget.try_spend_crop():
                    budget.degraded = True
                    uncut_fallback_lines.extend(grp)
                    cut_had_fallback = True
                    continue
                strip_lines, strip_completed = _run_det_ribbon_rec_on_crop(
                    engine,
                    ocr_rgb[sy0:sy1, sx0:sx1],
                    offset_x=sx0,
                    offset_y=sy0,
                    max_side_len=strip_max_side,
                    budget=budget,
                    medium_rec=medium_rec,
                    source_rank=2,
                    allow_shrink_to_budget=False,
                )
                matched_strip = [sln for sln in strip_lines if _line_touches_internal_cut(sln, axis, cut_pos, span_lo, span_hi)]
                if strip_completed and matched_strip:
                    boundary_lines.extend(matched_strip)
                else:
                    uncut_fallback_lines.extend(grp)
                    uncut_fallback_lines.extend(matched_strip)
                    cut_had_fallback = True
            if cut_had_fallback:
                unrecropped_cuts.append((axis, cut_pos, span_lo, span_hi))

    # 未被完整对焦覆盖的区域，以及预算耗尽未能补裁的内部切线跨界基线行，均平滑保留参与联合去重；
    # 对真实横跨未补裁切线两侧的完整基线行提升至 source_rank=2，确保去重阶段淘汰单侧截断残片（source_rank=1）
    retained_baseline: list[_UprightOcrLine] = []
    for bln in baseline_lines:
        bx = (bln.bbox_px[0] + bln.bbox_px[2]) / 2.0
        by = (bln.bbox_px[1] + bln.bbox_px[3]) / 2.0
        in_covered = any(_point_in_core(bx, by, core, rot_w, rot_h) for core in covered_cores)
        straddles_unrecropped = any(_line_straddles_internal_cut(bln, ax, cp, slo, shi) for ax, cp, slo, shi in unrecropped_cuts)
        touches_unrecropped = straddles_unrecropped or any(_line_touches_internal_cut(bln, ax, cp, slo, shi) for ax, cp, slo, shi in unrecropped_cuts)
        if straddles_unrecropped:
            retained_baseline.append(
                _UprightOcrLine(
                    text=bln.text,
                    polygon_px=bln.polygon_px,
                    bbox_px=bln.bbox_px,
                    confidence=bln.confidence,
                    source_rank=2,
                ),
            )
        elif not in_covered or touches_unrecropped:
            retained_baseline.append(bln)

    return _deduplicate_ocr_lines([*boundary_lines, *foveated_lines, *uncut_fallback_lines, *retained_baseline])


def _count_1d_ruling_bands(mask: np.ndarray, *, axis: int, min_run: int) -> int:
    """用纯 NumPy 一维形态学开运算统计显著水平/垂直表格线数量。"""
    h, w = mask.shape
    length = w if axis == 1 else h
    if min_run <= 1 or min_run > length:
        return 0
    work = mask if axis == 1 else mask.T
    wh, ww = work.shape
    cs = np.zeros((wh, ww + 1), dtype=np.int32)
    cs[:, 1:] = np.cumsum(work.astype(np.int32), axis=1)
    eroded = (cs[:, min_run:] - cs[:, :-min_run]) == min_run
    row_hits = np.any(eroded, axis=1)
    bands = 0
    in_band = False
    for hit in row_hits.tolist():
        if hit and not in_band:
            bands += 1
            in_band = True
        elif not hit:
            in_band = False
    return bands


def _validate_lynx_table_structure(raw_table: Any) -> bool:
    """严格校验 LynxTSR 网格维度、单调行列边界与合并跨度无冲突。"""
    if raw_table is None:
        return False
    n_rows = int(getattr(raw_table, "n_rows", 0))
    n_cols = int(getattr(raw_table, "n_cols", 0))
    if n_rows < 2 or n_cols < 2:
        return False
    row_edges = getattr(raw_table, "row_edges", None)
    col_edges = getattr(raw_table, "col_edges", None)
    if row_edges is None or col_edges is None or len(row_edges) != n_rows + 1 or len(col_edges) != n_cols + 1:
        return False
    r_vals = [float(v) for v in row_edges]
    c_vals = [float(v) for v in col_edges]
    if not all(math.isfinite(v) for v in (*r_vals, *c_vals)):
        return False
    if any(r_vals[i] >= r_vals[i + 1] for i in range(n_rows)):
        return False
    if any(c_vals[j] >= c_vals[j + 1] for j in range(n_cols)):
        return False

    cells = getattr(raw_table, "cells", None)
    if not cells:
        return False
    occupied = np.zeros((n_rows, n_cols), dtype=bool)
    for cell in cells:
        r = int(cell.row)
        c = int(cell.col)
        rs = int(cell.row_span)
        cs = int(cell.col_span)
        if r < 0 or c < 0 or rs < 1 or cs < 1 or (r + rs) > n_rows or (c + cs) > n_cols:
            return False
        if bool(np.any(occupied[r : r + rs, c : c + cs])):
            return False
        occupied[r : r + rs, c : c + cs] = True
    return True


def _verify_table_visual_evidence(
    crop_rgb: np.ndarray,
    raw_table: Any,
    ocr_lines_local: Sequence[tuple[tuple[float, float, float, float], str]],
) -> bool:
    """结合形态学表线检测与列空白缝投影交叉校验表格合法性，拦截把纯正文误判为假表。"""
    ch, cw = crop_rgb.shape[:2]
    if ch < 16 or cw < 16:
        return False

    gray = np.clip(
        0.299 * crop_rgb[:, :, 0].astype(np.float32) + 0.587 * crop_rgb[:, :, 1].astype(np.float32) + 0.114 * crop_rgb[:, :, 2].astype(np.float32),
        0.0,
        255.0,
    ).astype(np.uint8)
    has_ink_contrast = int(gray.max()) - int(gray.min()) >= 20
    if has_ink_contrast:
        thresh, sep = otsu_threshold(gray)
        ink_mask = gray <= (thresh if sep >= 15.0 else 180)
        h_lines = _count_1d_ruling_bands(ink_mask, axis=1, min_run=max(20, round(cw * 0.40)))
        v_lines = _count_1d_ruling_bands(ink_mask, axis=0, min_run=max(16, round(ch * 0.35)))
        if h_lines >= 2 or (h_lines >= 1 and v_lines >= 1):
            return True

        # 无线表校验：至少一条内部列切线附近存在宽度 >= max(10, 0.45 * 行高) 的连续低墨水空白列缝（排除字符字距细缝）
        col_edges = [float(x) for x in raw_table.col_edges]
        row_y0 = max(0, math.floor(float(raw_table.row_edges[0])))
        row_y1 = min(ch, math.ceil(float(raw_table.row_edges[-1])))
        line_heights = [max(4.0, b[3] - b[1]) for b, _ in ocr_lines_local if (b[3] - b[1]) > 0.0]
        med_line_h = float(statistics.median(line_heights)) if line_heights else 20.0
        min_gutter_w = max(10, min(cw // 4, round(0.45 * med_line_h)))
        if row_y1 > row_y0 and min_gutter_w >= 2:
            col_density = ink_mask[row_y0:row_y1, :].mean(axis=0).astype(np.float64)
            cs_dens = np.concatenate(([0.0], np.cumsum(col_density)))
            win_means = (cs_dens[min_gutter_w:] - cs_dens[:-min_gutter_w]) / float(min_gutter_w)
            search_pad = max(12, min_gutter_w)
            for cut_x in col_edges[1:-1]:
                lo = max(0, round(cut_x) - search_pad)
                hi = min(len(win_means), round(cut_x) + search_pad - min_gutter_w + 1)
                if hi > lo and float(np.min(win_means[lo:hi])) < 0.025:
                    return True

    # 兜底：存在物理分离的多列 OCR 框（或纯白未渲染合成图含多词列布局），至少 2 行覆盖 >= 2 列
    col_edges = [float(x) for x in raw_table.col_edges]
    row_edges = [float(y) for y in raw_table.row_edges]
    xa = np.asarray(col_edges[1:-1], dtype=np.float64)
    ya = np.asarray(row_edges[1:-1], dtype=np.float64)
    row_cols: dict[int, set[int]] = {}
    for (bx0, by0, bx1, by1), text in ocr_lines_local:
        cy = (by0 + by1) / 2.0
        r = min(int(np.searchsorted(ya, cy, side="right")), raw_table.n_rows - 1)
        cols_hit = row_cols.setdefault(r, set())
        cx = (bx0 + bx1) / 2.0
        cols_hit.add(min(int(np.searchsorted(xa, cx, side="right")), raw_table.n_cols - 1))
        if not has_ink_contrast and len(text.split()) >= 2:
            min_col_ov = max(8.0, 0.35 * max(1.0, by1 - by0))
            for c_idx in range(raw_table.n_cols):
                ov = max(0.0, min(bx1, col_edges[c_idx + 1]) - max(bx0, col_edges[c_idx]))
                if ov >= min_col_ov:
                    cols_hit.add(c_idx)
    multi_col_rows = sum(1 for cols in row_cols.values() if len(cols) >= 2)
    return multi_col_rows >= 2


def _visual_text_width(text: str) -> float:
    """估算字符串相对视觉宽度（全角/CJK 计 2，ASCII 计 1）。"""
    return float(sum(2.0 if ord(ch) > 127 else 1.0 for ch in text))


def _split_cross_column_ocr_line(
    box: tuple[float, float, float, float],
    text: str,
    active_col_cuts: Sequence[float],
    crop_rgb: np.ndarray,
    rec_fn: Callable[[np.ndarray], str] | None,
) -> list[tuple[tuple[float, float, float, float], str]]:
    """将跨多列整行 OCR 框按该行有效列切线拆分为互不重叠的子单元（严格单次归属，绝不复制文本）。"""
    bx0, by0, bx1, by1 = box
    bw = max(1.0, bx1 - bx0)
    bh = max(1.0, by1 - by0)
    min_seg_w = max(8.0, 0.35 * bh)

    crossing_cuts = [cut for cut in active_col_cuts if (bx0 + min_seg_w) < cut < (bx1 - min_seg_w)]
    if not crossing_cuts:
        return [(box, text)]

    edges = [bx0, *crossing_cuts, bx1]
    segments = [(edges[i], by0, edges[i + 1], by1) for i in range(len(edges) - 1)]

    # 策略 1：优先按行内空白词元单调分配至唯一列段（词元数与列段数一致时一一对应；否则按相对视觉位置归属，零复制）
    tokens = text.split()
    if len(tokens) == len(segments):
        return [(seg, tok) for seg, tok in zip(segments, tokens, strict=True)]
    if len(tokens) >= 2:
        total_w = max(1.0, _visual_text_width(text))
        buckets: list[list[str]] = [[] for _ in segments]
        cursor = 0.0
        for tok in tokens:
            tok_w = _visual_text_width(tok)
            center_frac = (cursor + tok_w * 0.5) / total_w
            cursor += tok_w + 1.0
            center_x = bx0 + center_frac * bw
            seg_idx = 0
            for idx, seg in enumerate(segments):
                if seg[0] <= center_x <= seg[2]:
                    seg_idx = idx
                    break
                if center_x > seg[2]:
                    seg_idx = idx
            buckets[seg_idx].append(tok)
        non_empty_buckets = sum(1 for b in buckets if b)
        if non_empty_buckets >= 2:
            return [(seg, join_tokens_cjk_aware(toks)) for seg, toks in zip(segments, buckets, strict=True) if toks]

    # 策略 2：无空格紧凑跨列中文行 -> 对各非空列裁片调用单行重识
    if rec_fn is not None and crop_rgb.size > 0:
        ch, cw = crop_rgb.shape[:2]
        rec_units: list[tuple[tuple[float, float, float, float], str]] = []
        for sx0, sy0, sx1, sy1 in segments:
            ix0 = max(0, min(cw - 1, math.floor(sx0)))
            iy0 = max(0, min(ch - 1, math.floor(sy0)))
            ix1 = max(ix0 + 1, min(cw, math.ceil(sx1)))
            iy1 = max(iy0 + 1, min(ch, math.ceil(sy1)))
            sub_rgb = crop_rgb[iy0:iy1, ix0:ix1]
            if sub_rgb.size == 0 or (ix1 - ix0) < 4 or (iy1 - iy0) < 4:
                continue
            if float((sub_rgb.mean(axis=2) < 220.0).mean()) < 0.005:
                continue
            sub_txt = rec_fn(sub_rgb).strip()
            if sub_txt:
                rec_units.append(((sx0, sy0, sx1, sy1), sub_txt))
        orig_len = len("".join(text.split()))
        rec_len = sum(len("".join(t.split())) for _, t in rec_units)
        if len(rec_units) >= 2 and rec_len >= max(2, round(orig_len * 0.5)):
            return rec_units

    # 策略 3：仅当跨段存在显著像素宽度且无法按空格/重识切分时，按视觉宽度比例单次切分（每字符归属唯一段）
    stripped = text.strip()
    if len(stripped) >= len(segments) and bh > 0.0:
        total_w = max(1.0, _visual_text_width(stripped))
        char_buckets: list[list[str]] = [[] for _ in segments]
        cursor = 0.0
        for ch_char in stripped:
            cw_ch = _visual_text_width(ch_char)
            cx = bx0 + ((cursor + cw_ch * 0.5) / total_w) * bw
            cursor += cw_ch
            seg_idx = 0
            for idx, seg in enumerate(segments):
                if seg[0] <= cx <= seg[2]:
                    seg_idx = idx
                    break
                if cx > seg[2]:
                    seg_idx = idx
            char_buckets[seg_idx].append(ch_char)
        split_out = [(seg, "".join(chars).strip()) for seg, chars in zip(segments, char_buckets, strict=True) if "".join(chars).strip()]
        if len(split_out) >= 2:
            return split_out

    return [(box, text)]


def extract_scanned_table_grid(
    crop_rgb: np.ndarray,
    ocr_lines_local: Sequence[tuple[tuple[float, float, float, float], str]],
    *,
    table_model_dir: str = "",
    intra_threads: int = 2,
    offline_strict: bool = True,
    page_no: int = 1,
    rec_fn: Callable[[np.ndarray], str] | None = None,
) -> tuple[TableGrid, list[tuple[tuple[float, float, float, float], str]]] | None:
    """对扫描页 ``table`` 区域执行 ``LynxTSR`` 结构恢复、跨列整行框拆分与严格单次归属。

    - 若显式配置了失效的 ``table_model_dir`` / ``LYNXTSR_WEIGHTS``，直接上抛 ``FileNotFoundError``；
    - 若未配置且本机无权重，或表格结构/视觉交叉校验未通过，安全返回 ``None`` 降级为有序正文；
    - 返回 ``(TableGrid, unassigned_note_items)``，保证表内文字 100% 守恒且零重复复制。
    """
    if crop_rgb.size == 0 or not ocr_lines_local:
        return None
    table_engine = get_optional_table_engine(
        model_dir=table_model_dir,
        intra_threads=intra_threads,
        offline_strict=offline_strict,
    )
    if table_engine is None:
        return None

    reader, lock = table_engine
    crop_pil = Image.fromarray(crop_rgb, mode="RGB")
    try:
        with lock:
            raw_table = reader.read(crop_pil)
    except Exception:  # noqa: BLE001
        return None

    if not _validate_lynx_table_structure(raw_table):
        return None
    if not _verify_table_visual_evidence(crop_rgb, raw_table, ocr_lines_local):
        return None

    row_edges = [float(v) for v in raw_table.row_edges]
    col_edges = [float(v) for v in raw_table.col_edges]
    n_rows = int(raw_table.n_rows)
    n_cols = int(raw_table.n_cols)

    # 预计算每行真实单元格边界（尊重 colspan，合并单元格内部切线不拆分跨列标题）
    owner = np.full((n_rows, n_cols), -1, dtype=np.int64)
    cell_rects: list[tuple[float, float, float, float]] = []
    for idx, cell in enumerate(raw_table.cells):
        owner[cell.row : cell.row + cell.row_span, cell.col : cell.col + cell.col_span] = idx
        cell_rects.append(
            (
                col_edges[cell.col],
                row_edges[cell.row],
                col_edges[cell.col + cell.col_span],
                row_edges[cell.row + cell.row_span],
            ),
        )

    active_cuts_by_row: list[list[float]] = [[col_edges[c] for c in range(1, n_cols) if owner[r, c - 1] != owner[r, c]] for r in range(n_rows)]

    ya = np.asarray(row_edges[1:-1], dtype=np.float64)
    xa = np.asarray(col_edges[1:-1], dtype=np.float64)
    bags: list[list[tuple[float, float, float, str]]] = [[] for _ in raw_table.cells]
    unassigned_notes: list[tuple[tuple[float, float, float, float], str]] = []

    grid_x0, grid_x1 = col_edges[0], col_edges[-1]
    grid_y0, grid_y1 = row_edges[0], row_edges[-1]

    for raw_box, raw_text in ocr_lines_local:
        text = raw_text.strip()
        if not text:
            continue
        bx0, by0, bx1, by1 = raw_box
        cx = (bx0 + bx1) / 2.0
        cy = (by0 + by1) / 2.0
        tol_y = max(6.0, 0.25 * (by1 - by0))
        tol_x = max(6.0, 0.25 * (bx1 - bx0))
        if cy < (grid_y0 - tol_y) or cy > (grid_y1 + tol_y) or cx < (grid_x0 - tol_x) or cx > (grid_x1 + tol_x):
            unassigned_notes.append((raw_box, text))
            continue

        row_idx = min(int(np.searchsorted(ya, cy, side="right")), n_rows - 1)
        atomic_units = _split_cross_column_ocr_line(
            raw_box,
            text,
            active_cuts_by_row[row_idx],
            crop_rgb,
            rec_fn,
        )
        for u_box, u_txt in atomic_units:
            ux0, uy0, ux1, uy1 = u_box
            ucx = (ux0 + ux1) / 2.0
            ucy = (uy0 + uy1) / 2.0
            # 按最大覆盖面积归属至唯一单元格，覆盖相同时按质心单元格破平
            best_cell_idx = -1
            best_overlap = 0.0
            for c_idx, (rx0, ry0, rx1, ry1) in enumerate(cell_rects):
                ov = max(0.0, min(ux1, rx1) - max(ux0, rx0)) * max(0.0, min(uy1, ry1) - max(uy0, ry0))
                if ov > best_overlap:
                    best_overlap = ov
                    best_cell_idx = c_idx
            if best_cell_idx < 0:
                ur = min(int(np.searchsorted(ya, ucy, side="right")), n_rows - 1)
                uc = min(int(np.searchsorted(xa, ucx, side="right")), n_cols - 1)
                best_cell_idx = int(owner[ur, uc])
            if best_cell_idx >= 0:
                bags[best_cell_idx].append((ucy, ux0, max(1.0, uy1 - uy0), u_txt))
            else:
                unassigned_notes.append((u_box, u_txt))

    cell_specs: list[TableCellSpec] = []
    populated_cols: set[int] = set()
    for cell, words in zip(raw_table.cells, bags, strict=True):
        joined = ""
        if words:
            grouped_lines: list[list[tuple[float, str]]] = []
            cur_line: list[tuple[float, str]] = []
            top_cy = 0.0
            ref_h = 0.0
            for wy, wx0, wh, wtxt in sorted(words):
                if cur_line and (wy - top_cy) > 0.5 * max(ref_h, wh, 1e-6):
                    grouped_lines.append(cur_line)
                    cur_line = []
                if not cur_line:
                    top_cy = wy
                    ref_h = wh
                cur_line.append((wx0, wtxt))
            if cur_line:
                grouped_lines.append(cur_line)
            line_strs = [join_tokens_cjk_aware([txt for _, txt in sorted(ln)]) for ln in grouped_lines]
            joined = join_tokens_cjk_aware(line_strs)
            if joined:
                populated_cols.add(int(cell.col))
        cell_specs.append(
            TableCellSpec(
                row=int(cell.row),
                col=int(cell.col),
                row_span=int(cell.row_span),
                col_span=int(cell.col_span),
                text=joined,
                is_header=(int(cell.row) == 0),
            ),
        )

    if len(populated_cols) < 2 or not any(spec.text.strip() for spec in cell_specs):
        return None

    grid = TableGrid(
        num_rows=n_rows,
        num_cols=n_cols,
        cells=tuple(cell_specs),
        row_pages=(page_no,) * n_rows,
    )
    return grid, unassigned_notes


def _sort_upright_lines_topologically(lines: Sequence[_UprightOcrLine], rot_w: int, rot_h: int) -> list[_UprightOcrLine]:
    """调用通用非 Guillotine 拓扑阅读序对一组旋正图 OCR 行排序。"""
    if len(lines) <= 1:
        return list(lines)
    nodes = [
        OrderableBlock(
            block_id=f"ln_{idx}",
            bbox=_upright_bbox_to_1000(ln.bbox_px, rot_w, rot_h),
            kind="paragraph",
            is_atomic=False,
        )
        for idx, ln in enumerate(lines)
    ]
    ordered_nodes, _ = sort_blocks_topological_reading_order(nodes)
    idx_map = {f"ln_{idx}": ln for idx, ln in enumerate(lines)}
    return [idx_map[nd.block_id] for nd in ordered_nodes]


def _make_single_line_local_ocr_line(
    ln: _UprightOcrLine,
    *,
    orig_size: tuple[int, int],
    rotated_size: tuple[int, int],
    skew_angle_deg: float,
    did_rotate: bool,
) -> LocalOcrLine:
    """将内部旋正图行对象逆映射为对外原图 ``[0, 1000]`` ``LocalOcrLine``。"""
    bbox, polygon = _map_upright_points_to_orig_1000(
        ln.polygon_px,
        orig_size=orig_size,
        rotated_size=rotated_size,
        skew_angle_deg=skew_angle_deg,
        did_rotate=did_rotate,
    )
    return LocalOcrLine(text=ln.text, bbox=bbox, polygon=polygon, confidence=ln.confidence)


def _assemble_structured_blocks_and_lines(
    upright_lines: Sequence[_UprightOcrLine],
    layout_regions: Sequence[tuple[LayoutRegion, str, int]],
    *,
    ocr_rgb: np.ndarray,
    orig_size: tuple[int, int],
    rotated_size: tuple[int, int],
    skew_angle_deg: float,
    did_rotate: bool,
    table_model_dir: str,
    intra_threads: int,
    offline_strict: bool,
    rec_fn: Callable[[np.ndarray], str] | None,
) -> tuple[list[LocalOcrBlock], list[LocalOcrLine]]:
    """按版面分区归属、扫描表 LynxTSR 恢复与页面级非 Guillotine 拓扑阅读序组装最终块与行。"""
    rot_w, rot_h = rotated_size
    if not upright_lines:
        return [], []

    # 1. 将每条 OCR 行唯一归属至最高优先级版面区域（防止嵌套重叠框重复输出）
    region_pixel_boxes: list[tuple[float, float, float, float]] = []
    for reg, _, _ in layout_regions:
        region_pixel_boxes.append(
            (
                reg.bbox_norm[0] / 1000.0 * rot_w,
                reg.bbox_norm[1] / 1000.0 * rot_h,
                reg.bbox_norm[2] / 1000.0 * rot_w,
                reg.bbox_norm[3] / 1000.0 * rot_h,
            ),
        )

    assigned_by_region: dict[int, list[_UprightOcrLine]] = {idx: [] for idx in range(len(layout_regions))}
    unassigned_lines: list[_UprightOcrLine] = []

    for ln in upright_lines:
        lx0, ly0, lx1, ly1 = ln.bbox_px
        lcx = (lx0 + lx1) / 2.0
        lcy = (ly0 + ly1) / 2.0
        l_area = max(1.0, (lx1 - lx0) * (ly1 - ly0))

        best_idx = -1
        best_rank: tuple[int, float, float, float] | None = None
        for r_idx, (reg, kind, _) in enumerate(layout_regions):
            rx0, ry0, rx1, ry1 = region_pixel_boxes[r_idx]
            pad = 4.0
            center_inside = (rx0 - pad) <= lcx <= (rx1 + pad) and (ry0 - pad) <= lcy <= (ry1 + pad)
            inter = max(0.0, min(lx1, rx1) - max(lx0, rx0)) * max(0.0, min(ly1, ry1) - max(ly0, ry0))
            cov = inter / l_area
            if not center_inside and cov < 0.50:
                continue
            r_area = max(1.0, (rx1 - rx0) * (ry1 - ry0))
            prio = _REGION_KIND_PRIORITY.get(kind, 3)
            rank = (prio, -cov, r_area, -reg.score)
            if best_rank is None or rank < best_rank:
                best_rank = rank
                best_idx = r_idx

        if best_idx >= 0:
            assigned_by_region[best_idx].append(ln)
        else:
            unassigned_lines.append(ln)

    # 2. 为每个非空区域及自由行构造候选结构块（表格执行 LynxTSR 结构化或安全回退）
    # 条目：(block_id, upright_bbox_1000, is_atomic, LocalOcrBlock, owned_LocalOcrLines)
    candidates: list[tuple[str, tuple[int, int, int, int], bool, LocalOcrBlock, list[LocalOcrLine]]] = []
    block_seq = 0

    for r_idx, (reg, kind, level) in enumerate(layout_regions):
        owned = assigned_by_region[r_idx]
        if not owned:
            continue
        ordered_owned = _sort_upright_lines_topologically(owned, rot_w, rot_h)
        orig_owned = [
            _make_single_line_local_ocr_line(
                ln,
                orig_size=orig_size,
                rotated_size=rotated_size,
                skew_angle_deg=skew_angle_deg,
                did_rotate=did_rotate,
            )
            for ln in ordered_owned
        ]
        avg_conf = round(sum(ln.confidence for ln in ordered_owned) / len(ordered_owned), 4)

        if kind == "table":
            rx0, ry0, rx1, ry1 = region_pixel_boxes[r_idx]
            pad_px = max(6, round(0.01 * min(rot_w, rot_h)))
            cx0 = max(0, math.floor(rx0) - pad_px)
            cy0 = max(0, math.floor(ry0) - pad_px)
            cx1 = min(rot_w, math.ceil(rx1) + pad_px)
            cy1 = min(rot_h, math.ceil(ry1) + pad_px)
            crop_rgb = ocr_rgb[cy0:cy1, cx0:cx1]
            local_items = [
                (
                    (ln.bbox_px[0] - cx0, ln.bbox_px[1] - cy0, ln.bbox_px[2] - cx0, ln.bbox_px[3] - cy0),
                    ln.text,
                )
                for ln in ordered_owned
            ]
            table_out = extract_scanned_table_grid(
                crop_rgb,
                local_items,
                table_model_dir=table_model_dir,
                intra_threads=intra_threads,
                offline_strict=offline_strict,
                rec_fn=rec_fn,
            )
            if table_out is not None:
                grid, note_items = table_out
                tbl_corners = [(rx0, ry0), (rx1, ry0), (rx1, ry1), (rx0, ry1)]
                tbl_bbox_orig, tbl_poly_orig = _map_upright_points_to_orig_1000(
                    tbl_corners,
                    orig_size=orig_size,
                    rotated_size=rotated_size,
                    skew_angle_deg=skew_angle_deg,
                    did_rotate=did_rotate,
                )
                tbl_up_1000 = (reg.bbox_norm[0], reg.bbox_norm[1], reg.bbox_norm[2], reg.bbox_norm[3])
                tbl_block = LocalOcrBlock(
                    kind="table",
                    text=grid.to_markdown(),
                    bbox=tbl_bbox_orig,
                    polygon=tbl_poly_orig,
                    confidence=avg_conf,
                    html=grid.to_html(),
                    table_rows=grid.to_expanded_rows(),
                    table_span_meta=grid.to_span_meta(),
                )
                candidates.append((f"blk_{block_seq}", tbl_up_1000, True, tbl_block, orig_owned))
                block_seq += 1

                if note_items:
                    note_boxes = [(b[0] + cx0, b[1] + cy0, b[2] + cx0, b[3] + cy0) for b, _ in note_items]
                    nx0 = min(b[0] for b in note_boxes)
                    ny0 = min(b[1] for b in note_boxes)
                    nx1 = max(b[2] for b in note_boxes)
                    ny1 = max(b[3] for b in note_boxes)
                    note_corners = [(nx0, ny0), (nx1, ny0), (nx1, ny1), (nx0, ny1)]
                    note_bbox_orig, note_poly_orig = _map_upright_points_to_orig_1000(
                        note_corners,
                        orig_size=orig_size,
                        rotated_size=rotated_size,
                        skew_angle_deg=skew_angle_deg,
                        did_rotate=did_rotate,
                    )
                    note_up_1000 = _upright_bbox_to_1000((nx0, ny0, nx1, ny1), rot_w, rot_h)
                    # 确保附注在页面阅读序中严格排在表格之后（内部排序纵坐标允许略大于 tbl_up_1000[3]，对外 bbox 仍在 [0,1000]）
                    note_y0 = max(note_up_1000[1], tbl_up_1000[3] + 1)
                    note_y1 = max(note_y0 + 1, note_up_1000[3])
                    note_block = LocalOcrBlock(
                        kind="paragraph",
                        text="\n".join(txt for _, txt in note_items),
                        bbox=note_bbox_orig,
                        polygon=note_poly_orig,
                        confidence=avg_conf,
                    )
                    candidates.append((f"blk_{block_seq}", (note_up_1000[0], note_y0, note_up_1000[2], note_y1), False, note_block, []))
                    block_seq += 1
                continue
            # LynxTSR 不可用或校验未通过：安全降级为有序 paragraph 块（严禁伪造假表）
            kind = "paragraph"

        if len(ordered_owned) == 1:
            single = orig_owned[0]
            blk_bbox = single.bbox
            blk_poly = single.polygon
            up_box = _upright_bbox_to_1000(ordered_owned[0].bbox_px, rot_w, rot_h)
        else:
            ux0 = min(ln.bbox_px[0] for ln in ordered_owned)
            uy0 = min(ln.bbox_px[1] for ln in ordered_owned)
            ux1 = max(ln.bbox_px[2] for ln in ordered_owned)
            uy1 = max(ln.bbox_px[3] for ln in ordered_owned)
            blk_bbox, blk_poly = _map_upright_points_to_orig_1000(
                [(ux0, uy0), (ux1, uy0), (ux1, uy1), (ux0, uy1)],
                orig_size=orig_size,
                rotated_size=rotated_size,
                skew_angle_deg=skew_angle_deg,
                did_rotate=did_rotate,
            )
            up_box = _upright_bbox_to_1000((ux0, uy0, ux1, uy1), rot_w, rot_h)

        joined_text = "\n".join(ln.text for ln in ordered_owned)
        blk = LocalOcrBlock(
            kind=kind,
            text=joined_text,
            bbox=blk_bbox,
            polygon=blk_poly,
            confidence=avg_conf,
            level=level if kind == "heading" else 0,
            title=joined_text if kind == "heading" else "",
        )
        is_atomic = kind in {"table", "figure", "formula"}
        candidates.append((f"blk_{block_seq}", up_box, is_atomic, blk, orig_owned))
        block_seq += 1

    # 未归属到任何版面区域的自由文本行以独立 paragraph 块参与页面拓扑排序
    for ln in unassigned_lines:
        orig_ln = _make_single_line_local_ocr_line(
            ln,
            orig_size=orig_size,
            rotated_size=rotated_size,
            skew_angle_deg=skew_angle_deg,
            did_rotate=did_rotate,
        )
        up_box = _upright_bbox_to_1000(ln.bbox_px, rot_w, rot_h)
        blk = LocalOcrBlock(
            kind="paragraph",
            text=orig_ln.text,
            bbox=orig_ln.bbox,
            polygon=orig_ln.polygon,
            confidence=orig_ln.confidence,
        )
        candidates.append((f"blk_{block_seq}", up_box, False, blk, [orig_ln]))
        block_seq += 1

    # 3. 页面级非 Guillotine 拓扑阅读序排序（table/figure/formula 作为原子区域参与）
    orderable = [OrderableBlock(block_id=bid, bbox=up_box, kind=blk.kind, is_atomic=is_atomic) for bid, up_box, is_atomic, blk, _ in candidates]
    ordered_nodes, _ = sort_blocks_topological_reading_order(orderable)
    cand_map = {bid: (blk, orig_lns) for bid, _, _, blk, orig_lns in candidates}

    ordered_blocks: list[LocalOcrBlock] = []
    ordered_lines: list[LocalOcrLine] = []
    for nd in ordered_nodes:
        blk, orig_lns = cand_map[nd.block_id]
        ordered_blocks.append(blk)
        ordered_lines.extend(orig_lns)
    return ordered_blocks, ordered_lines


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
    layout_enabled: bool = True,
    layout_model_path: str = "",
    table_model_dir: str = "",
    det_area_budget: int = DEFAULT_DET_AREA_BUDGET,
    rec_area_budget: int = DEFAULT_REC_AREA_BUDGET,
    max_crops: int = DEFAULT_MAX_CROPS,
    page_deadline_ms: int = DEFAULT_PAGE_DEADLINE_MS,
) -> LocalOcrResult:
    """使用纯 ONNX Runtime CPU 执行五阶段扫描页理解（纠偏、双极性 Retinex、版面分区、原生对焦与扫描表结构化）。"""
    if not image_bytes:
        raise ValueError("image_bytes 不能为空")

    engine = get_local_ocr_engine(
        model_dir=model_dir,
        intra_threads=intra_threads,
        inter_threads=inter_threads,
        offline_strict=offline_strict,
    )

    with Image.open(io.BytesIO(image_bytes)) as img:
        transposed = ImageOps.exif_transpose(img)
        orig_size = (int(transposed.width), int(transposed.height))

    effective_bytes = image_bytes
    red_seal_faded = False
    if fade_red_seal or has_red_seal:
        faded = fade_red_seal_for_ocr(effective_bytes)
        red_seal_faded = faded != effective_bytes
        effective_bytes = faded

    skew_angle = 0.0
    rotated_size = orig_size
    did_rotate = False
    if needs_deskew:
        geom = _deskew_image_with_geometry(effective_bytes)
        effective_bytes = geom.image_bytes
        skew_angle = geom.skew_angle_deg
        if geom.orig_size[0] > 0 and geom.orig_size[1] > 0:
            orig_size = geom.orig_size
        rotated_size = geom.rotated_size if geom.did_rotate else orig_size
        did_rotate = geom.did_rotate

    with Image.open(io.BytesIO(effective_bytes)) as upright_opened:
        upright_pil = ImageOps.exif_transpose(upright_opened).convert("RGB")
        upright_rgb = np.asarray(upright_pil, dtype=np.uint8)
        rotated_size = (int(upright_pil.width), int(upright_pil.height))

    # 阶段 1：PR38 物理前检双极性 Retinex（干净页零开销恒等直通）
    illum_probe = probe_illumination_degradation(upright_rgb)
    illumination_flattened = False
    ocr_rgb = upright_rgb
    if illum_probe.needs_retinex:
        enhanced_rgb = enhance_dual_polarity_retinex(upright_rgb, probe=illum_probe)
        if enhanced_rgb is not upright_rgb:
            ocr_rgb = enhanced_rgb
            illumination_flattened = True

    # 阶段 2：纯 ONNX 版面分区（优先 PP_DOC_LAYOUTV2；未显式指定时自动无缝回退随包内置 layout_cdla.onnx）
    rot_h, rot_w = ocr_rgb.shape[:2]
    mapped_regions: list[tuple[LayoutRegion, str, int]] = []
    if layout_enabled and rot_w >= 32 and rot_h >= 32:
        raw_regions = detect_page_layout_regions(
            Image.fromarray(ocr_rgb, mode="RGB"),
            model_path=layout_model_path,
            intra_threads=intra_threads,
            inter_threads=inter_threads,
            offline_strict=offline_strict,
            allow_cdla_fallback=True,
        )
        for reg in raw_regions:
            kind, level = map_layout_region_kind(reg.label, reg.bbox_norm)
            if kind == "figure":
                area_norm = (reg.bbox_norm[2] - reg.bbox_norm[0]) * (reg.bbox_norm[3] - reg.bbox_norm[1])
                if area_norm > _GIANT_FIGURE_AREA_NORM:
                    continue
            mapped_regions.append((reg, kind, level))

    # 阶段 3：PR38 概率图弧长条带展开 + 原生分辨率区域对焦 + 硬张量预算守卫
    budget = _PageOcrBudget(
        det_area_budget=max(1024, int(det_area_budget)),
        rec_area_budget=max(48 * 32, int(rec_area_budget)),
        max_crops=max(0, int(max_crops)),
        deadline_monotonic=time.monotonic() + max(1, int(page_deadline_ms)) / 1000.0,
    )

    rec_fn: Callable[[np.ndarray], str] | None = None

    if isinstance(engine, RapidOCR):
        resolved_dir = resolve_local_ocr_model_dir(model_dir, offline_strict=offline_strict)
        rec_model = engine._load_rec_model()  # noqa: SLF001
        rec_img_h, rec_min_w, rec_batch_num = _get_rec_model_batch_spec(rec_model)
        fallback_chars = list(getattr(getattr(rec_model, "postprocess_op", None), "character", ()) or ())
        medium_rec = _get_optional_medium_rec_session(
            resolved_dir,
            intra_threads=intra_threads,
            inter_threads=inter_threads,
            fallback_chars=fallback_chars,
        )

        def _rec_single_rgb(sub_rgb: np.ndarray) -> str:
            bgr, _ = _prepare_bgr_rec_crop(sub_rgb)
            single_area = _compute_rapidocr_rec_tensor_area(
                [bgr],
                img_h=rec_img_h,
                min_img_w=rec_min_w,
                batch_num=rec_batch_num,
            )
            if not budget.try_spend_rec(single_area):
                return ""
            out = rec_model(TextRecInput(img=[bgr], return_word_box=False))
            txts = list(out.txts or [])
            return str(txts[0]).strip() if txts else ""

        rec_fn = _rec_single_rgb

        baseline_lines, _ = _run_det_ribbon_rec_on_crop(
            engine,
            ocr_rgb,
            offset_x=0,
            offset_y=0,
            max_side_len=_BASELINE_MAX_SIDE_LEN,
            budget=budget,
            medium_rec=medium_rec,
            source_rank=0,
            allow_shrink_to_budget=True,
        )
        if _should_trigger_foveation(rot_w, rot_h, baseline_lines, mapped_regions):
            upright_lines = _run_foveated_ocr(
                engine,
                ocr_rgb,
                baseline_lines,
                mapped_regions,
                budget=budget,
                medium_rec=medium_rec,
            )
        else:
            upright_lines = baseline_lines
    else:
        stub_bytes = effective_bytes
        if illumination_flattened:
            buf = io.BytesIO()
            Image.fromarray(ocr_rgb, mode="RGB").save(buf, format="PNG")
            stub_bytes = buf.getvalue()
        upright_lines = _run_stub_ocr_engine(engine, stub_bytes)

    # 阶段 4 & 5：扫描表 LynxTSR 单次归属恢复、结构化块组装与非 Guillotine 拓扑阅读序
    ordered_blocks, ordered_lines = _assemble_structured_blocks_and_lines(
        upright_lines,
        mapped_regions,
        ocr_rgb=ocr_rgb,
        orig_size=orig_size,
        rotated_size=rotated_size,
        skew_angle_deg=skew_angle,
        did_rotate=did_rotate,
        table_model_dir=table_model_dir,
        intra_threads=intra_threads,
        offline_strict=offline_strict,
        rec_fn=rec_fn,
    )
    avg_conf = round(sum(ln.confidence for ln in ordered_lines) / len(ordered_lines), 4) if ordered_lines else 0.0

    return LocalOcrResult(
        lines=tuple(ordered_lines),
        confidence=avg_conf,
        skew_angle_deg=skew_angle,
        red_seal_faded=red_seal_faded,
        image_size=orig_size,
        illumination_flattened=illumination_flattened,
        blocks=tuple(ordered_blocks),
        budget_degraded=budget.degraded,
        det_area_used=budget.det_area_used,
        rec_area_used=budget.rec_area_used,
        crops_used=budget.crops_used,
    )


__all__ = [
    "DEFAULT_DET_AREA_BUDGET",
    "DEFAULT_LOCAL_OCR_MODEL_VER",
    "DEFAULT_MAX_CROPS",
    "DEFAULT_PAGE_DEADLINE_MS",
    "DEFAULT_REC_AREA_BUDGET",
    "REQUIRED_LOCAL_OCR_MODELS",
    "LocalOcrBlock",
    "LocalOcrLine",
    "LocalOcrResult",
    "build_rapidocr_params",
    "clear_local_ocr_engine_cache",
    "default_rapidocr_model_dir",
    "deskew_image_bytes",
    "estimate_skew_angle",
    "extract_scanned_table_grid",
    "get_local_ocr_engine",
    "map_layout_region_kind",
    "resolve_local_ocr_model_dir",
    "run_local_ocr",
]
