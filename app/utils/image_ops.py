# -*- coding: utf-8 -*-
"""纯图像与运行时共享工具（仅依赖标准库、NumPy 与 Pillow，供 documents / integrations 共用）。"""

from __future__ import annotations

import io
import math
import os
from dataclasses import dataclass

import numpy as np
from PIL import Image, ImageFilter, ImageOps


@dataclass(frozen=True, slots=True)
class SkewProbeResult:
    """统一 π-周期文档歪斜几何探针结果。"""

    angle_deg: float
    needs_deskew: bool
    gain_ratio: float
    transposed_size: tuple[int, int]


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


def _vertical_opening(mask: np.ndarray, length: int) -> np.ndarray:
    """用一维累积和实现高度为 ``length`` 的纯 NumPy 竖向形态学开运算，提取强竖向长条。"""
    h, w = mask.shape
    if length <= 1 or length > h:
        return np.zeros_like(mask, dtype=bool)
    u = mask.astype(np.int32)
    cs = np.zeros((h + 1, w), dtype=np.int32)
    cs[1:] = np.cumsum(u, axis=0)
    # 腐蚀：纵向连续 length 个像素全为 1
    eroded = (cs[length:] - cs[:-length]) == length
    # 膨胀：任一包含该像素的 length 窗口在腐蚀图中为 1
    eh = eroded.shape[0]
    ecs = np.zeros((eh + 1, w), dtype=np.int32)
    ecs[1:] = np.cumsum(eroded.astype(np.int32), axis=0)
    rows = np.arange(h)
    lo = np.maximum(0, rows - length + 1)
    hi = np.minimum(eh, rows + 1)
    return (ecs[hi] - ecs[lo]) > 0


def _square_opening(mask: np.ndarray, side: int) -> np.ndarray:
    """用二维积分图实现 ``side × side`` 纯 NumPy 形态学开运算，提取大块实心图/暗边/印章块。"""
    h, w = mask.shape
    if side <= 1 or side > h or side > w:
        return np.zeros_like(mask, dtype=bool)
    u = mask.astype(np.int32)
    integ = np.zeros((h + 1, w + 1), dtype=np.int32)
    integ[1:, 1:] = np.cumsum(np.cumsum(u, axis=0), axis=1)
    area = side * side
    eroded = (integ[side:, side:] - integ[:-side, side:] - integ[side:, :-side] + integ[:-side, :-side]) == area
    eh, ew = eroded.shape
    e_int = np.zeros((eh + 1, ew + 1), dtype=np.int32)
    e_int[1:, 1:] = np.cumsum(np.cumsum(eroded.astype(np.int32), axis=0), axis=1)
    ys = np.arange(h)
    xs = np.arange(w)
    y0 = np.maximum(0, ys - side + 1)[:, None]
    y1 = np.minimum(eh, ys + 1)[:, None]
    x0 = np.maximum(0, xs - side + 1)[None, :]
    x1 = np.minimum(ew, xs + 1)[None, :]
    return (e_int[y1, x1] - e_int[y0, x1] - e_int[y1, x0] + e_int[y0, x0]) > 0


def label_connected_components_8(mask: np.ndarray) -> tuple[np.ndarray, int]:
    """使用向量化行游程编码与并查集计算 8-邻域连通分量标记图 ``(label_map, num_components)``。"""
    h, w = mask.shape
    label_map = np.zeros((h, w), dtype=np.int32)
    if h == 0 or w == 0 or not bool(np.any(mask)):
        return label_map, 0

    padded = np.zeros((h, w + 2), dtype=np.int8)
    padded[:, 1:-1] = mask
    diff = np.diff(padded, axis=1)
    run_rows, run_starts = np.nonzero(diff == 1)
    _, run_ends = np.nonzero(diff == -1)
    if len(run_rows) == 0:
        return label_map, 0

    parent: list[int] = [0]

    def _find(x: int) -> int:
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    # 按行分组游程（利用 run_rows 非递减特性线性扫描）
    row_breaks = np.nonzero(np.diff(run_rows))[0] + 1
    row_starts_idx = np.concatenate(([0], row_breaks))
    row_ends_idx = np.concatenate((row_breaks, [len(run_rows)]))

    prev_y = -2
    prev_runs: list[tuple[int, int, int]] = []
    all_runs: list[tuple[int, int, int, int]] = []

    rows_l = run_rows.tolist()
    starts_l = run_starts.tolist()
    ends_l = run_ends.tolist()

    for r_i0, r_i1 in zip(row_starts_idx.tolist(), row_ends_idx.tolist(), strict=True):
        y = rows_l[r_i0]
        prev = prev_runs if y == prev_y + 1 else []
        p_idx = 0
        p_len = len(prev)
        cur_runs: list[tuple[int, int, int]] = []

        for k in range(r_i0, r_i1):
            s_val = starts_l[k]
            e_val = ends_l[k]
            # 8-邻域相接条件：prev [ps, pe) 与 cur [s, e) 满足 ps <= e 且 pe >= s
            while p_idx < p_len and prev[p_idx][1] < s_val:
                p_idx += 1
            matched_root = 0
            scan = p_idx
            while scan < p_len and prev[scan][0] <= e_val:
                pr = _find(prev[scan][2])
                if matched_root == 0:
                    matched_root = pr
                elif matched_root != pr:
                    if matched_root < pr:
                        parent[pr] = matched_root
                    else:
                        parent[matched_root] = pr
                        matched_root = pr
                scan += 1
            if matched_root == 0:
                matched_root = len(parent)
                parent.append(matched_root)
            cur_runs.append((s_val, e_val, matched_root))
            all_runs.append((y, s_val, e_val, matched_root))

        prev_y = y
        prev_runs = cur_runs

    remap: dict[int, int] = {}
    next_id = 1
    for y, s_val, e_val, raw_id in all_runs:
        root = _find(raw_id)
        mapped = remap.get(root)
        if mapped is None:
            mapped = next_id
            remap[root] = mapped
            next_id += 1
        label_map[y, s_val:e_val] = mapped

    return label_map, next_id - 1


def _suppress_vertical_and_block_noise(ink_mask: np.ndarray) -> np.ndarray:
    """在歪斜投影前抑制强竖向长条、倾斜竖线与大块实心印章/暗边干扰。"""
    ph, pw = ink_mask.shape
    v_len = max(15, round(ph * 0.06))
    b_side = max(11, round(min(ph, pw) * 0.045))

    cleaned = ink_mask & (~_vertical_opening(ink_mask, v_len)) & (~_square_opening(ink_mask, b_side))
    if not bool(np.any(cleaned)):
        return ink_mask

    # 向量化连通域包围盒统计与 1D LUT 过滤，剔除倾斜竖条与大块实心印章/暗边
    labels, num_comps = label_connected_components_8(cleaned)
    if num_comps > 0:
        fg_ys, fg_xs = np.nonzero(labels > 0)
        fg_ids = labels[fg_ys, fg_xs]
        areas = np.bincount(fg_ids, minlength=num_comps + 1)
        x_min = np.full(num_comps + 1, pw, dtype=np.int32)
        x_max = np.full(num_comps + 1, -1, dtype=np.int32)
        y_min = np.full(num_comps + 1, ph, dtype=np.int32)
        y_max = np.full(num_comps + 1, -1, dtype=np.int32)
        np.minimum.at(x_min, fg_ids, fg_xs)
        np.maximum.at(x_max, fg_ids, fg_xs)
        np.minimum.at(y_min, fg_ids, fg_ys)
        np.maximum.at(y_max, fg_ids, fg_ys)

        comp_w = np.maximum(1, x_max - x_min + 1)
        comp_h = np.maximum(1, y_max - y_min + 1)
        fill_ratio = areas.astype(np.float64) / (comp_w.astype(np.float64) * comp_h.astype(np.float64))
        tall_min_h = max(24, round(ph * 0.08))
        blob_min_w = max(28, round(pw * 0.10))
        blob_min_h = max(28, round(ph * 0.10))
        is_vertical_bar = (comp_h >= tall_min_h) & (comp_h.astype(np.float64) >= comp_w.astype(np.float64) * 2.2)
        is_large_blob = (comp_w >= blob_min_w) & (comp_h >= blob_min_h) & (fill_ratio >= 0.40)
        keep_lut = ~(is_vertical_bar | is_large_blob)
        keep_lut[0] = False
        cleaned = keep_lut[labels]

    if int(cleaned.sum()) >= 64 and float(cleaned.mean()) >= 0.001:
        return cleaned
    return ink_mask


def probe_pil_skew_geometry(
    image: Image.Image,
    *,
    max_angle: float = 15.0,
    angle_threshold: float = 0.8,
    min_gain_ratio: float = 1.05,
    max_probe_side: int = 512,
) -> SkewProbeResult:
    """执行单次统一 π-周期文档歪斜几何探针（EXIF 纠偏 + 抗阴影阈值 + 竖条/块状干扰抑制 + 投影能量搜索）。

    返回 ``SkewProbeResult`` 中正角度表示逆时针倾斜，调用方以 ``rotate(-angle_deg)`` 旋正；
    恒等分支（``not needs_deskew``）保证 ``angle_deg == 0.0``。
    """
    try:
        transposed = ImageOps.exif_transpose(image)
    except Exception:  # noqa: BLE001
        transposed = image
    transposed_size = (int(transposed.width), int(transposed.height))

    gray = transposed.convert("L")
    width, height = gray.size
    if width < 16 or height < 16:
        return SkewProbeResult(0.0, False, 1.0, transposed_size)

    longest = max(width, height)
    if longest > max_probe_side:
        scale = float(max_probe_side) / float(longest)
        gray = gray.resize(
            (max(1, round(width * scale)), max(1, round(height * scale))),
            resample=Image.Resampling.BILINEAR,
        )

    gray_arr = np.asarray(gray, dtype=np.uint8)
    if int(gray_arr.max()) - int(gray_arr.min()) < 16:
        return SkewProbeResult(0.0, False, 1.0, transposed_size)

    blur_radius = max(7, min(25, round(min(gray.size) / 24)))
    bg_arr = np.asarray(gray.filter(ImageFilter.BoxBlur(blur_radius)), dtype=np.int16)
    diff = np.clip(bg_arr - gray_arr.astype(np.int16), 0, 255).astype(np.uint8)
    diff_thresh, diff_sep = otsu_threshold(diff)
    if diff_sep >= 12.0 and diff_thresh >= 10:
        ink_mask = diff >= max(12, diff_thresh)
    else:
        threshold, separation = otsu_threshold(gray_arr)
        if separation < 25.0:
            return SkewProbeResult(0.0, False, 1.0, transposed_size)
        ink_mask = gray_arr <= threshold

    ink_ratio = float(ink_mask.mean())
    if ink_ratio < 0.002 or ink_ratio > 0.75:
        return SkewProbeResult(0.0, False, 1.0, transposed_size)

    ink_mask = _suppress_vertical_and_block_noise(ink_mask)
    ys, xs = np.nonzero(ink_mask)
    if len(xs) < 64:
        return SkewProbeResult(0.0, False, 1.0, transposed_size)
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
    coarse_limit = math.ceil(bound)
    for deg in range(-coarse_limit, coarse_limit + 1):
        if deg == 0:
            continue
        cand = max(-bound, min(bound, float(deg)))
        energy = _projection_energy(cand)
        if energy > best_energy:
            best_energy = energy
            best_angle = cand

    fine_start = max(-bound, best_angle - 1.0)
    fine_end = min(bound, best_angle + 1.0)
    steps = max(1, round((fine_end - fine_start) / 0.1))
    for idx in range(steps + 1):
        angle = fine_start + (fine_end - fine_start) * (float(idx) / float(steps))
        energy = _projection_energy(angle)
        if energy > best_energy:
            best_energy = energy
            best_angle = angle

    gain_ratio = (best_energy / zero_energy) if zero_energy > 0.0 else 1.0
    if best_energy <= zero_energy * min_gain_ratio:
        return SkewProbeResult(0.0, False, round(gain_ratio, 4), transposed_size)

    estimated = round(best_angle, 2)
    if abs(estimated) < angle_threshold:
        return SkewProbeResult(0.0, False, round(gain_ratio, 4), transposed_size)

    return SkewProbeResult(estimated, True, round(gain_ratio, 4), transposed_size)


def estimate_pil_skew_angle(
    image: Image.Image,
    *,
    max_angle: float = 15.0,
    angle_threshold: float = 0.8,
    min_gain_ratio: float = 1.05,
    max_probe_side: int = 512,
) -> tuple[float, bool]:
    """委托 ``probe_pil_skew_geometry`` 估计文档歪斜角，返回 ``(angle_deg, needs_deskew)``。"""
    probe = probe_pil_skew_geometry(
        image,
        max_angle=max_angle,
        angle_threshold=angle_threshold,
        min_gain_ratio=min_gain_ratio,
        max_probe_side=max_probe_side,
    )
    return probe.angle_deg, probe.needs_deskew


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
    "SkewProbeResult",
    "clamp_thread_count",
    "estimate_pil_skew_angle",
    "flatten_illumination_for_ocr",
    "label_connected_components_8",
    "map_rotated_point_to_original",
    "otsu_threshold",
    "probe_pil_skew_geometry",
]
