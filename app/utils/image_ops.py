# -*- coding: utf-8 -*-
"""纯图像与运行时共享工具（仅依赖标准库、NumPy 与 Pillow，供 documents / integrations 共用）。"""

from __future__ import annotations

import os

import numpy as np
from PIL import Image, ImageOps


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
    """基于 EXIF 纠偏 + Otsu 自适应阈值 + 展开画布水平投影 L2 能量估计文档歪斜角。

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
    threshold, separation = otsu_threshold(gray_arr)
    if separation < 25.0:
        return 0.0, False

    ink_mask = (gray_arr <= threshold).astype(np.uint8)
    ink_ratio = float(ink_mask.mean())
    if ink_ratio < 0.003 or ink_ratio > 0.75:
        return 0.0, False

    mask_img = Image.fromarray(ink_mask * 255, mode="L")

    def _projection_energy(angle_deg: float) -> float:
        rotated = (
            mask_img
            if angle_deg == 0.0
            else mask_img.rotate(
                -angle_deg,
                resample=Image.Resampling.BILINEAR,
                expand=True,
                fillcolor=0,
            )
        )
        row_sums = (np.asarray(rotated, dtype=np.float64) / 255.0).sum(axis=1)
        return float(np.dot(row_sums, row_sums))

    bound = max(1.0, float(max_angle))
    zero_energy = _projection_energy(0.0)
    coarse_angles = [float(deg) for deg in range(-int(bound), int(bound) + 1)]
    best_angle = 0.0
    best_energy = zero_energy
    for angle in coarse_angles:
        if abs(angle) <= 1e-6:
            continue
        energy = _projection_energy(angle)
        if energy > best_energy:
            best_energy = energy
            best_angle = angle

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


__all__ = [
    "clamp_thread_count",
    "estimate_pil_skew_angle",
    "otsu_threshold",
]
