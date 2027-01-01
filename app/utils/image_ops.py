# -*- coding: utf-8 -*-
"""纯图像与运行时共享工具（仅依赖标准库、NumPy 与 Pillow，供 documents / integrations 共用）。"""

from __future__ import annotations

import io
import math
import os

import numpy as np
from PIL import Image, ImageFilter, ImageOps


def clamp_thread_count(requested: int) -> int:
    """将 ONNX Runtime 线程数限制在 ``[1, cpu_count]`` 安全区间。"""
    cpu_cap = max(1, os.cpu_count() or 1)
    return max(1, min(int(requested), cpu_cap))


def otsu_threshold(gray: np.ndarray) -> tuple[int, float]:
    """计算 256 级灰度图的 Otsu 阈值与类间均值差 ``(threshold, |mean_bg - mean_fg|)``。"""
    hist = np.bincount(gray.ravel(), minlength=256).astype(np.float64)
    total = float(hist.sum())
    if total <= 0.0:
        return 128, 0.0
    bins = np.arange(256, dtype=np.float64)
    weight_fg = np.cumsum(hist)
    weight_bg = total - weight_fg
    sum_all = float((hist * bins).sum())
    sum_fg = np.cumsum(hist * bins)
    valid = (weight_fg > 0.0) & (weight_bg > 0.0)
    if not bool(np.any(valid)):
        return 128, 0.0
    mean_fg = np.zeros(256, dtype=np.float64)
    mean_bg = np.zeros(256, dtype=np.float64)
    mean_fg[valid] = sum_fg[valid] / weight_fg[valid]
    mean_bg[valid] = (sum_all - sum_fg[valid]) / weight_bg[valid]
    between_var = np.zeros(256, dtype=np.float64)
    between_var[valid] = weight_fg[valid] * weight_bg[valid] * (mean_fg[valid] - mean_bg[valid]) ** 2
    threshold = int(np.argmax(between_var))
    separation = float(abs(mean_bg[threshold] - mean_fg[threshold]))
    return threshold, separation


def estimate_pil_skew_angle(
    image: Image.Image,
    *,
    max_angle: float = 10.0,
    angle_threshold: float = 0.8,
    min_gain_ratio: float = 1.05,
    max_probe_side: int = 480,
) -> tuple[float, bool]:
    """基于 EXIF 纠偏 + 局部背景减除抗阴影阈值 + 稀疏坐标向量化投影估计文档歪斜角。

    返回值 ``(angle_deg, needs_deskew)`` 中正角度表示逆时针倾斜，调用方以 ``rotate(-angle_deg)`` 旋正。
    """
    try:
        transposed = ImageOps.exif_transpose(image)
    except Exception:  # noqa: BLE001
        transposed = image
    gray = transposed.convert("L")
    width, height = gray.size
    if width < 16 or height < 16:
        return 0.0, False

    longest = max(width, height)
    if longest > max_probe_side:
        scale = float(max_probe_side) / float(longest)
        gray = gray.resize(
            (max(1, round(width * scale)), max(1, round(height * scale))),
            resample=Image.Resampling.BILINEAR,
        )

    gray_arr = np.asarray(gray, dtype=np.uint8)
    if int(gray_arr.max()) - int(gray_arr.min()) < 16:
        return 0.0, False

    blur_radius = max(7, min(25, round(min(gray.size) / 24)))
    bg_arr = np.asarray(gray.filter(ImageFilter.BoxBlur(blur_radius)), dtype=np.int16)
    diff = np.clip(bg_arr - gray_arr.astype(np.int16), 0, 255).astype(np.uint8)
    diff_thresh, diff_sep = otsu_threshold(diff)
    if diff_sep >= 12.0 and diff_thresh >= 10:
        ink_mask = diff >= max(12, diff_thresh)
    else:
        threshold, separation = otsu_threshold(gray_arr)
        if separation < 25.0:
            return 0.0, False
        ink_mask = gray_arr <= threshold

    ink_ratio = float(ink_mask.mean())
    if ink_ratio < 0.002 or ink_ratio > 0.75:
        return 0.0, False

    ys, xs = np.nonzero(ink_mask)
    if len(xs) < 64:
        return 0.0, False
    if len(xs) > 32000:
        stride = max(1, len(xs) // 32000)
        ys = ys[::stride]
        xs = xs[::stride]

    y_f = ys.astype(np.float64)
    x_f = xs.astype(np.float64)

    def _projection_energy(angle_deg: float) -> float:
        rad = math.radians(angle_deg)
        proj = np.rint(y_f * math.cos(rad) + x_f * math.sin(rad)).astype(np.int64)
        counts = np.bincount(proj - int(proj.min()))
        return float(np.dot(counts, counts))

    bound = max(1.0, float(max_angle))
    zero_energy = _projection_energy(0.0)
    best_angle = 0.0
    best_energy = zero_energy
    for deg in range(-int(bound), int(bound) + 1):
        if deg == 0:
            continue
        energy = _projection_energy(float(deg))
        if energy > best_energy:
            best_energy = energy
            best_angle = float(deg)

    fine_start = max(-bound, best_angle - 1.0)
    fine_end = min(bound, best_angle + 1.0)
    angle = fine_start
    while angle <= fine_end + 1e-9:
        energy = _projection_energy(angle)
        if energy > best_energy:
            best_energy = energy
            best_angle = angle
        angle += 0.25

    if best_energy <= zero_energy * min_gain_ratio:
        return 0.0, False

    estimated = round(best_angle, 2)
    if abs(estimated) < 1e-6:
        estimated = 0.0
    return estimated, abs(estimated) >= angle_threshold


def map_rotated_point_to_original(
    rx: float,
    ry: float,
    *,
    orig_size: tuple[int, int],
    rotated_size: tuple[int, int],
    skew_angle_deg: float,
) -> tuple[float, float]:
    """将经 ``Image.rotate(-skew_angle_deg, expand=True)`` 旋正后的像素坐标逆变换回原图坐标。"""
    orig_w, orig_h = float(orig_size[0]), float(orig_size[1])
    rot_w, rot_h = float(rotated_size[0]), float(rotated_size[1])
    if abs(skew_angle_deg) < 1e-6 and orig_size == rotated_size:
        return max(0.0, min(orig_w, rx)), max(0.0, min(orig_h, ry))
    rad = math.radians(skew_angle_deg)
    cos_a = math.cos(rad)
    sin_a = math.sin(rad)
    dx = rx - rot_w / 2.0
    dy = ry - rot_h / 2.0
    ox = orig_w / 2.0 + dx * cos_a + dy * sin_a
    oy = orig_h / 2.0 - dx * sin_a + dy * cos_a
    return max(0.0, min(orig_w, ox)), max(0.0, min(orig_h, oy))


def flatten_illumination_for_ocr(image_bytes: bytes) -> bytes:
    """使用形态学亮包络与除法光照归一化消除阴影与低对比度，输出高对比白底黑字 PNG。"""
    if not image_bytes:
        return image_bytes
    try:
        with Image.open(io.BytesIO(image_bytes)) as img:
            transposed = ImageOps.exif_transpose(img)
            gray = transposed.convert("L")
            w, h = gray.size
            if w < 8 or h < 8:
                return image_bytes
            arr = np.asarray(gray, dtype=np.float32)
            if float(arr.max() - arr.min()) < 4.0:
                return image_bytes
            ds = max(1.0, min(4.0, max(w, h) / 360.0))
            sw, sh = max(8, round(w / ds)), max(8, round(h / ds))
            small = gray.resize((sw, sh), resample=Image.Resampling.BILINEAR)
            k = max(5, min(15, round(max(sw, sh) / 36) | 1))
            bg_small = small.filter(ImageFilter.MaxFilter(k)).filter(ImageFilter.BoxBlur(max(2, k // 3)))
            bg = np.asarray(bg_small.resize((w, h), resample=Image.Resampling.BILINEAR), dtype=np.float32)
            norm = np.clip((arr / np.maximum(bg, 12.0)) * 255.0, 0.0, 255.0)
            lo = float(np.percentile(norm, 1))
            hi = float(np.percentile(norm, 95))
            if hi - lo < 4.0:
                return image_bytes
            stretched = np.clip((norm - lo) * (255.0 / (hi - lo)), 0.0, 255.0).astype(np.uint8)
            out = io.BytesIO()
            Image.fromarray(stretched, mode="L").convert("RGB").save(out, format="PNG")
            return out.getvalue()
    except Exception:  # noqa: BLE001
        return image_bytes


__all__ = [
    "clamp_thread_count",
    "estimate_pil_skew_angle",
    "flatten_illumination_for_ocr",
    "map_rotated_point_to_original",
    "otsu_threshold",
]
