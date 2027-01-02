# -*- coding: utf-8 -*-
"""第一性原理双极性 Retinex 光照恢复、Banach 压缩守卫与 DBNet 原始概率图弧长条带展开算子。

本模块严格遵守 ``app.utils`` 零内部耦合边界，仅依赖 Python 标准库、NumPy 与 Pillow。
所有算子均满足恒等退化不变量：缺乏充分物理或几何形变证据，或任一数学可逆性/邻域碰撞守卫
未通过时，保持原像素或安全回退标准四点边界框裁剪。
"""

from __future__ import annotations

import io
import math
from collections import deque
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, overload

import numpy as np
from PIL import Image, ImageFilter, ImageOps

_ILLUMINATION_GRID_N = 8
_RETINEX_BG_SPAN_MIN = 32.0
_RETINEX_MEDIAN_SPAN_MIN = 24.0
_RETINEX_GRADIENT_MIN = 8.0
_RETINEX_SHADOW_RATIO_MIN = 0.06
_RETINEX_CONST_RANGE_LOW = 14.0
_RETINEX_CONST_RANGE_HIGH = 26.0
_RETINEX_EPS_RANGE = 12.0


@dataclass(frozen=True, slots=True)
class IlluminationProbe:
    """物理光照退化前检观测结果。"""

    needs_retinex: bool
    bg_span: float
    max_bg_gradient: float
    shadow_ratio: float
    reason: str


@dataclass(frozen=True, slots=True)
class TextRibbonResult:
    """DBNet 概率图单文本行提取结果（支持直线快速四点裁剪与弯曲弧长展开条带）。"""

    crop_rgb: np.ndarray
    polygon_px: list[tuple[float, float]]
    bbox_px: tuple[float, float, float, float]
    polygon_1000: list[list[int]]
    bbox_1000: list[int]
    score: float
    is_curved: bool
    curvature_ratio: float
    max_kappa_w: float
    neighbor_contamination: float
    ribbon_fallback_reason: str | None = None


def _ensure_rgb_uint8(arr: np.ndarray) -> np.ndarray:
    """将 2D 灰度或 3/4 通道数组规范化为 ``(H, W, 3)`` ``uint8`` RGB 数组。"""
    src = np.asarray(arr)
    if src.ndim == 2:
        src = np.repeat(src[..., None], 3, axis=2)
    elif src.ndim == 3 and src.shape[2] >= 3:
        src = src[:, :, :3]
    else:
        raise ValueError(f"不支持的图像数组维度: shape={src.shape}")
    if src.dtype == np.uint8:
        return src
    return np.clip(np.rint(src), 0.0, 255.0).astype(np.uint8)


def _rgb_to_luma(rgb_f32: np.ndarray) -> np.ndarray:
    """计算 BT.601 感知亮度通道 ``Y ∈ [0, 255]``。"""
    return (0.299 * rgb_f32[:, :, 0] + 0.587 * rgb_f32[:, :, 1] + 0.114 * rgb_f32[:, :, 2]).astype(np.float32)


def probe_illumination_degradation(rgb_arr: np.ndarray) -> IlluminationProbe:
    """在 OCR 检测前基于 8x8 粗网格局部背景统计判定是否存在显著非均匀光照或暗阴影退化。

    均匀白底或均匀暗底页面严格返回 ``needs_retinex=False``，确保干净页触发恒等分支。

    Args:
        rgb_arr: 输入图像数组（支持 ``(H, W)`` 灰度或 ``(H, W, 3/4)`` RGB/RGBA）。

    Returns:
        包含跨网格背景跨度、最大背景梯度、阴影区占比及触发原因的 ``IlluminationProbe``。
    """
    arr = np.asarray(rgb_arr)
    if arr.size == 0 or arr.ndim < 2 or min(arr.shape[0], arr.shape[1]) < 16:
        return IlluminationProbe(
            needs_retinex=False,
            bg_span=0.0,
            max_bg_gradient=0.0,
            shadow_ratio=0.0,
            reason="image_too_small",
        )

    rgb_u8 = _ensure_rgb_uint8(arr)
    luma = _rgb_to_luma(rgb_u8.astype(np.float32))
    h, w = luma.shape
    global_range = float(luma.max() - luma.min())
    if global_range < 4.0:
        return IlluminationProbe(
            needs_retinex=False,
            bg_span=0.0,
            max_bg_gradient=0.0,
            shadow_ratio=0.0,
            reason="uniform_constant",
        )

    grid_n = _ILLUMINATION_GRID_N
    y_edges = np.linspace(0, h, grid_n + 1, dtype=np.int64)
    x_edges = np.linspace(0, w, grid_n + 1, dtype=np.int64)

    b90 = np.zeros((grid_n, grid_n), dtype=np.float32)
    b50 = np.zeros((grid_n, grid_n), dtype=np.float32)
    b10 = np.zeros((grid_n, grid_n), dtype=np.float32)

    for r in range(grid_n):
        y0, y1 = int(y_edges[r]), max(int(y_edges[r]) + 1, int(y_edges[r + 1]))
        for c in range(grid_n):
            x0, x1 = int(x_edges[c]), max(int(x_edges[c]) + 1, int(x_edges[c + 1]))
            cell = luma[y0:y1, x0:x1]
            p10, p50, p90 = np.percentile(cell, [10.0, 50.0, 90.0])
            b10[r, c] = float(p10)
            b50[r, c] = float(p50)
            b90[r, c] = float(p90)

    bg_span = float(b90.max() - b90.min())
    median_bg_span = float(b50.max() - b50.min())
    grad_h = np.abs(np.diff(b90, axis=1))
    grad_v = np.abs(np.diff(b90, axis=0))
    max_bg_gradient = float(max(float(grad_h.max()), float(grad_v.max())))

    top_bg = float(np.percentile(b90, 95.0))
    shadow_ratio = float(np.mean(b90 < (0.75 * top_bg))) if top_bg > 1e-3 else 0.0

    # 1. 显著非均匀背景光照/阴影梯度（同时要求中位数跨度，排除均匀暗底白字页面误触发）
    if (
        bg_span >= _RETINEX_BG_SPAN_MIN
        and median_bg_span >= _RETINEX_MEDIAN_SPAN_MIN
        and max_bg_gradient >= _RETINEX_GRADIENT_MIN
        and shadow_ratio >= _RETINEX_SHADOW_RATIO_MIN
    ):
        return IlluminationProbe(
            needs_retinex=True,
            bg_span=round(bg_span, 3),
            max_bg_gradient=round(max_bg_gradient, 3),
            shadow_ratio=round(shadow_ratio, 4),
            reason="non_uniform_illumination",
        )

    # 2. 整体偏暗的低对比度暗阴影文本页（存在可辨暗字前景，且非高对比反白暗页）
    cell_contrast = b90 - b10
    p90_contrast = float(np.percentile(cell_contrast, 90.0))
    dark_ink_excursion = float(np.percentile(b50 - b10, 90.0))
    bright_peak_excursion = float(np.percentile(b90 - b50, 90.0))
    if top_bg < 110.0 and 4.0 <= p90_contrast <= 36.0 and dark_ink_excursion >= 3.5 and bright_peak_excursion <= 18.0:
        return IlluminationProbe(
            needs_retinex=True,
            bg_span=round(bg_span, 3),
            max_bg_gradient=round(max_bg_gradient, 3),
            shadow_ratio=round(shadow_ratio, 4),
            reason="low_contrast_dark_shadow",
        )

    return IlluminationProbe(
        needs_retinex=False,
        bg_span=round(bg_span, 3),
        max_bg_gradient=round(max_bg_gradient, 3),
        shadow_ratio=round(shadow_ratio, 4),
        reason="clean_uniform_background",
    )


def _apply_dual_polarity_retinex_rgb(rgb_u8: np.ndarray) -> np.ndarray:
    """对 RGB 图像执行双极性上下包络光照恢复，同时保护反白横幅、空白常量区、红章与照片。"""
    h, w = rgb_u8.shape[:2]
    rgb_f = rgb_u8.astype(np.float32)
    luma = _rgb_to_luma(rgb_f)

    ds = max(1.0, min(4.0, float(max(w, h)) / 360.0))
    sw = max(8, round(w / ds))
    sh = max(8, round(h / ds))
    luma_img = Image.fromarray(np.clip(luma, 0.0, 255.0).astype(np.uint8), mode="L")
    small = luma_img.resize((sw, sh), resample=Image.Resampling.BILINEAR)

    k = max(5, min(15, round(max(sw, sh) / 28) | 1))
    blur_r = max(2, k // 3)
    upper_small = small.filter(ImageFilter.MaxFilter(k)).filter(ImageFilter.BoxBlur(blur_r))
    lower_small = small.filter(ImageFilter.MinFilter(k)).filter(ImageFilter.BoxBlur(blur_r))
    mid_small = small.filter(ImageFilter.BoxBlur(max(3, k // 2)))

    upper = np.asarray(upper_small.resize((w, h), resample=Image.Resampling.BILINEAR), dtype=np.float32)
    lower = np.asarray(lower_small.resize((w, h), resample=Image.Resampling.BILINEAR), dtype=np.float32)
    mid_bg = np.asarray(mid_small.resize((w, h), resample=Image.Resampling.BILINEAR), dtype=np.float32)

    dyn_range = np.maximum(upper - lower, 0.0)
    # Weber 相对对比度分母：按局部亮包络下限约束，避免高亮度空白区边界过渡带被过度放大底噪
    denom = np.maximum(dyn_range, np.maximum(_RETINEX_EPS_RANGE, 0.30 * upper))

    # 双极性归一化对比通道：暗字证据 E_dark 与亮字（反白）证据 E_light
    e_dark = np.clip((upper - luma) / denom, 0.0, 1.0)
    e_light = np.clip((luma - lower) / denom, 0.0, 1.0)

    # 1. 常量区/空白区保护：低动态范围（受 Weber 相对阈值与绝对底噪阈值共同约束）权重严格置 0
    const_low = np.maximum(_RETINEX_CONST_RANGE_LOW, 0.12 * upper)
    const_high = const_low + (_RETINEX_CONST_RANGE_HIGH - _RETINEX_CONST_RANGE_LOW)
    w_active = np.clip((dyn_range - const_low) / (const_high - const_low), 0.0, 1.0)

    # 2. 高色度红章与彩色元素保护
    chroma = (rgb_f.max(axis=2) - rgb_f.min(axis=2)).astype(np.float32)
    w_chroma_keep = np.clip((chroma - 35.0) / 35.0, 0.0, 1.0)

    # 3. 连续色调照片块保护：非双峰中灰像素占主导时保留原色调
    mid_band = ((luma > (lower + 0.25 * dyn_range)) & (luma < (upper - 0.25 * dyn_range))).astype(np.uint8) * 255
    mid_band_small = Image.fromarray(mid_band, mode="L").resize((sw, sh), resample=Image.Resampling.BILINEAR).filter(ImageFilter.BoxBlur(max(2, k // 2)))
    mid_ratio = np.asarray(mid_band_small.resize((w, h), resample=Image.Resampling.BILINEAR), dtype=np.float32) / 255.0
    w_photo_keep = np.clip((mid_ratio - 0.52) / 0.18, 0.0, 1.0)

    # 4. 局部反白极性判定：局部平均背景偏暗且亮峰偏离显著大于暗谷偏离
    d_up = np.maximum(upper - mid_bg, 0.0)
    d_lo = np.maximum(mid_bg - lower, 0.0)
    polarity_asym = (d_up - d_lo) / np.maximum(dyn_range, 1.0)
    rev_dark_gate = np.clip((145.0 - mid_bg) / 40.0, 0.0, 1.0)
    rev_asym_gate = np.clip((polarity_asym - 0.05) / 0.25, 0.0, 1.0)
    w_rev = rev_dark_gate * rev_asym_gate

    y_dark_target = 255.0 * (1.0 - e_dark)
    y_light_target = 24.0 + 228.0 * e_light
    target_y = (1.0 - w_rev) * y_dark_target + w_rev * y_light_target
    target_rgb = np.repeat(target_y[..., None], 3, axis=2)

    protect = np.maximum(w_chroma_keep, w_photo_keep)
    # 已具高对比度的反白横幅温和融合，保留原色相与锐利白字
    rev_preserve = w_rev * np.clip((dyn_range - 120.0) / 80.0, 0.0, 0.65)
    blend = w_active * (1.0 - protect) * (1.0 - rev_preserve)

    out_rgb = rgb_f * (1.0 - blend[..., None]) + target_rgb * blend[..., None]
    return np.clip(np.rint(out_rgb), 0.0, 255.0).astype(np.uint8)


@overload
def enhance_dual_polarity_retinex(
    image_input: bytes,
    *,
    probe: IlluminationProbe | None = None,
) -> bytes: ...


@overload
def enhance_dual_polarity_retinex(
    image_input: np.ndarray,
    *,
    probe: IlluminationProbe | None = None,
) -> np.ndarray: ...


def enhance_dual_polarity_retinex(
    image_input: bytes | np.ndarray,
    *,
    probe: IlluminationProbe | None = None,
) -> bytes | np.ndarray:
    """执行第一性原理双极性 Retinex 光照恢复，干净页严格触发恒等分支零重编码返回原对象。

    Args:
        image_input: 原始图像字节流或 ``np.ndarray``（灰度/RGB/RGBA）。
        probe: 可选的预计算 ``IlluminationProbe``；为 ``None`` 时自动执行物理前检。

    Returns:
        与输入同类型的恢复结果；当 ``not probe.needs_retinex`` 时原样返回 ``image_input`` 同一引用。
    """
    if isinstance(image_input, bytes):
        if not image_input:
            return image_input
        if probe is not None and not probe.needs_retinex:
            return image_input
        try:
            with Image.open(io.BytesIO(image_input)) as opened:
                transposed = ImageOps.exif_transpose(opened)
                if transposed.width < 16 or transposed.height < 16:
                    return image_input
                rgb_u8 = np.asarray(transposed.convert("RGB"), dtype=np.uint8)
        except Exception:  # noqa: BLE001
            return image_input
        eff_probe = probe if probe is not None else probe_illumination_degradation(rgb_u8)
        if not eff_probe.needs_retinex:
            return image_input
        enhanced = _apply_dual_polarity_retinex_rgb(rgb_u8)
        buf = io.BytesIO()
        Image.fromarray(enhanced, mode="RGB").save(buf, format="PNG")
        return buf.getvalue()

    if isinstance(image_input, np.ndarray):
        if image_input.size == 0 or image_input.ndim < 2 or min(image_input.shape[0], image_input.shape[1]) < 16:
            return image_input
        if probe is not None and not probe.needs_retinex:
            return image_input
        rgb_u8 = _ensure_rgb_uint8(image_input)
        eff_probe = probe if probe is not None else probe_illumination_degradation(rgb_u8)
        if not eff_probe.needs_retinex:
            return image_input
        enhanced = _apply_dual_polarity_retinex_rgb(rgb_u8)
        if image_input.ndim == 2:
            return np.clip(np.rint(_rgb_to_luma(enhanced.astype(np.float32))), 0.0, 255.0).astype(np.uint8)
        return enhanced

    raise TypeError(f"仅支持 bytes 或 np.ndarray 输入，收到: {type(image_input)!r}")


def verify_displacement_contraction(grad_u: np.ndarray, *, rho_max: float = 0.45) -> bool:
    """校验二维位移梯度场 Banach 压缩条件 ``sup_x ||∇u(x)||_2 <= rho_max < 1``。

    采用无抵消闭式公式计算每个 ``2×2`` 雅可比位移梯度矩阵的最大奇异值（谱范数），
    严格拦截 ``det J = 1`` 但存在极端保面积剪切（如 ``J = diag(100, 0.01)``）的病态形变。

    Args:
        grad_u: 位移梯度张量，尾两维必须为 ``(2, 2)``（例如 ``(2, 2)``、``(N, 2, 2)`` 或 ``(H, W, 2, 2)``）。
        rho_max: 允许的最大谱范数上界，必须位于开区间 ``(0, 1)``。

    Returns:
        当且仅当全部梯度有限且最大谱范数不超过 ``rho_max`` 时返回 ``True``。
    """
    if not math.isfinite(rho_max) or rho_max <= 0.0 or rho_max >= 1.0:
        raise ValueError(f"rho_max 必须位于 (0, 1) 开区间内，收到: {rho_max}")

    arr = np.asarray(grad_u, dtype=np.float64)
    if arr.ndim < 2 or arr.shape[-2:] != (2, 2) or arr.size == 0:
        return False
    if not bool(np.all(np.isfinite(arr))):
        return False

    a = arr[..., 0, 0]
    b = arr[..., 0, 1]
    c = arr[..., 1, 0]
    d = arr[..., 1, 1]
    s1 = np.hypot(a + d, b - c)
    s2 = np.hypot(a - d, b + c)
    sigma_max = 0.5 * (s1 + s2)
    return bool(float(np.max(sigma_max)) <= float(rho_max))


def run_dbnet_probability_map(
    det_session: Any,
    rgb_arr: np.ndarray,
    *,
    max_side_len: int = 2000,
) -> tuple[np.ndarray, float, float]:
    """按 ``PP-OCRv6_det`` 标准预处理调用 ONNX Runtime 推理并返回原始浮点概率图与缩放比。

    Args:
        det_session: 已初始化的 ONNX Runtime ``InferenceSession``（或同接口会话对象）。
        rgb_arr: 原始输入图像数组（灰度/RGB/RGBA）。
        max_side_len: 推理输入最长边上限（32 对齐）。

    Returns:
        三元组 ``(prob_map, scale_x, scale_y)``，其中 ``prob_map`` 形状为 ``(H_det, W_det)`` ``float32``，
        原图坐标满足 ``x_orig = (x_prob + 0.5) * scale_x``、``y_orig = (y_prob + 0.5) * scale_y``。
    """
    rgb_u8 = _ensure_rgb_uint8(rgb_arr)
    orig_h, orig_w = rgb_u8.shape[:2]
    if orig_h <= 0 or orig_w <= 0:
        raise ValueError("输入图像尺寸必须为正整数")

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

    resized_rgb = np.asarray(
        Image.fromarray(rgb_u8, mode="RGB").resize((resize_w, resize_h), resample=Image.Resampling.BILINEAR),
        dtype=np.float32,
    )
    # PP-OCRv6_det ONNX 模型按 BGR 通道与 mean=0.5/std=0.5 归一化训练
    bgr = resized_rgb[..., ::-1]
    norm = (bgr * (1.0 / 255.0) - 0.5) / 0.5
    inp = np.ascontiguousarray(norm.transpose(2, 0, 1)[None, ...], dtype=np.float32)

    input_name = str(det_session.get_inputs()[0].name)
    output_names = [str(out.name) for out in det_session.get_outputs()]
    raw_out = np.asarray(det_session.run(output_names, {input_name: inp})[0], dtype=np.float32)
    prob_map = np.squeeze(raw_out)
    if prob_map.ndim != 2:
        raise ValueError(f"DBNet 概率图输出维度异常: shape={raw_out.shape}")
    prob_map = np.clip(prob_map, 0.0, 1.0).astype(np.float32, copy=False)

    prob_h, prob_w = prob_map.shape
    scale_x = float(orig_w) / float(prob_w)
    scale_y = float(orig_h) / float(prob_h)
    return prob_map, scale_x, scale_y


def _label_connected_components_8(mask: np.ndarray) -> tuple[np.ndarray, int]:
    """使用行游程编码与并查集在纯 NumPy/Python 下计算 8-邻域连通分量标记图。"""
    h, w = mask.shape
    label_map = np.zeros((h, w), dtype=np.int32)
    if not bool(np.any(mask)):
        return label_map, 0

    parent: list[int] = [0]
    row_runs: list[list[tuple[int, int, int]]] = [[] for _ in range(h)]

    def _find(x: int) -> int:
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    def _union(a: int, b: int) -> None:
        ra, rb = _find(a), _find(b)
        if ra != rb:
            if ra < rb:
                parent[rb] = ra
            else:
                parent[ra] = rb

    for y in range(h):
        row = mask[y]
        if not bool(np.any(row)):
            continue
        padded = np.concatenate(([False], row, [False]))
        diff = np.diff(padded.astype(np.int8))
        starts = np.nonzero(diff == 1)[0]
        ends = np.nonzero(diff == -1)[0]
        prev = row_runs[y - 1] if y > 0 else []
        cur_runs: list[tuple[int, int, int]] = []
        p_idx = 0
        p_len = len(prev)

        for s_val, e_val in zip(starts.tolist(), ends.tolist(), strict=True):
            # 8-邻域相接条件：prev [ps, pe) 与 cur [s, e) 满足 ps <= e 且 pe >= s
            while p_idx < p_len and prev[p_idx][1] < s_val:
                p_idx += 1
            matched_root = 0
            scan = p_idx
            while scan < p_len and prev[scan][0] <= e_val:
                prev_label = prev[scan][2]
                if matched_root == 0:
                    matched_root = _find(prev_label)
                else:
                    _union(matched_root, prev_label)
                scan += 1
            if matched_root == 0:
                new_id = len(parent)
                parent.append(new_id)
                matched_root = new_id
            cur_runs.append((s_val, e_val, matched_root))
        row_runs[y] = cur_runs

    remap: dict[int, int] = {}
    next_id = 1
    for y, runs in enumerate(row_runs):
        for s_val, e_val, raw_id in runs:
            root = _find(raw_id)
            mapped = remap.get(root)
            if mapped is None:
                mapped = next_id
                remap[root] = mapped
                next_id += 1
            label_map[y, s_val:e_val] = mapped

    return label_map, next_id - 1


def _savgol5_smooth(values: np.ndarray) -> np.ndarray:
    """对一维序列执行 5 点二次 Savitzky-Golay 平滑，无偏保留二次弧线曲率与端点位置。"""
    n = len(values)
    if n < 5:
        return values.astype(np.float64, copy=True)
    v = values.astype(np.float64, copy=False)
    out = np.empty(n, dtype=np.float64)
    out[0] = (31.0 * v[0] + 9.0 * v[1] - 3.0 * v[2] - 5.0 * v[3] + 3.0 * v[4]) / 35.0
    out[1] = (9.0 * v[0] + 13.0 * v[1] + 12.0 * v[2] + 6.0 * v[3] - 5.0 * v[4]) / 35.0
    out[2:-2] = (-3.0 * v[:-4] + 12.0 * v[1:-3] + 17.0 * v[2:-2] + 12.0 * v[3:-1] - 3.0 * v[4:]) / 35.0
    out[-2] = (-5.0 * v[-5] + 6.0 * v[-4] + 12.0 * v[-3] + 13.0 * v[-2] + 9.0 * v[-1]) / 35.0
    out[-1] = (3.0 * v[-5] - 5.0 * v[-4] - 3.0 * v[-3] + 9.0 * v[-2] + 31.0 * v[-1]) / 35.0
    return out


def _clamp_1000(value: float) -> int:
    """将浮点归一化值约束并四舍五入至 ``[0, 1000]`` 整型坐标。"""
    return max(0, min(1000, round(value)))


def _normalize_polygon_to_1000(
    polygon_px: Sequence[tuple[float, float]],
    orig_w: int,
    orig_h: int,
) -> tuple[list[list[int]], list[int]]:
    """仅在最终输出阶段将浮点像素多边形量化至 ``[0, 1000]`` 归一化整数坐标。"""
    w_f = float(max(orig_w, 1))
    h_f = float(max(orig_h, 1))
    poly_1000 = [[_clamp_1000((px / w_f) * 1000.0), _clamp_1000((py / h_f) * 1000.0)] for px, py in polygon_px]
    xs = [pt[0] for pt in poly_1000]
    ys = [pt[1] for pt in poly_1000]
    return poly_1000, [min(xs), min(ys), max(xs), max(ys)]


def _bilinear_sample_rgb(rgb_f: np.ndarray, sx: np.ndarray, sy: np.ndarray, *, fill_value: float = 255.0) -> np.ndarray:
    """对 ``(H, W, 3)`` 浮点图像按浮点采样坐标 ``(sx, sy)`` 执行向量化双线性插值。"""
    h, w = rgb_f.shape[:2]
    x0 = np.floor(sx).astype(np.int64)
    y0 = np.floor(sy).astype(np.int64)
    x1 = x0 + 1
    y1 = y0 + 1

    oob = (sx < 0.0) | (sx > float(w - 1)) | (sy < 0.0) | (sy > float(h - 1))
    x0_c = np.clip(x0, 0, w - 1)
    y0_c = np.clip(y0, 0, h - 1)
    x1_c = np.clip(x1, 0, w - 1)
    y1_c = np.clip(y1, 0, h - 1)

    wx = np.clip(sx - x0, 0.0, 1.0)[..., None].astype(np.float32)
    wy = np.clip(sy - y0, 0.0, 1.0)[..., None].astype(np.float32)

    sampled = (
        rgb_f[y0_c, x0_c] * (1.0 - wx) * (1.0 - wy) + rgb_f[y0_c, x1_c] * wx * (1.0 - wy) + rgb_f[y1_c, x0_c] * (1.0 - wx) * wy + rgb_f[y1_c, x1_c] * wx * wy
    )
    if bool(np.any(oob)):
        sampled[oob] = fill_value
    return np.clip(np.rint(sampled), 0.0, 255.0).astype(np.uint8)


def _compute_pca_frame(px: np.ndarray, py: np.ndarray, weights: np.ndarray) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """计算加权质心与规范化右手正交主轴坐标系 ``(mu, e1, e2)``。"""
    w_sum = float(np.sum(weights))
    if w_sum <= 1e-9:
        weights = np.ones_like(px, dtype=np.float64)
        w_sum = float(len(px))
    mx = float(np.sum(px * weights) / w_sum)
    my = float(np.sum(py * weights) / w_sum)
    dx = px - mx
    dy = py - my
    cxx = float(np.sum(weights * dx * dx) / w_sum)
    cxy = float(np.sum(weights * dx * dy) / w_sum)
    cyy = float(np.sum(weights * dy * dy) / w_sum)
    cov = np.array([[cxx, cxy], [cxy, cyy]], dtype=np.float64)
    eigvals, eigvecs = np.linalg.eigh(cov)
    e1 = eigvecs[:, int(np.argmax(eigvals))].astype(np.float64)
    # 规范化阅读方向：水平为主时朝 +x，垂直为主时朝 +y
    if abs(e1[0]) >= abs(e1[1]):
        if e1[0] < 0.0:
            e1 = -e1
    elif e1[1] < 0.0:
        e1 = -e1
    e2 = np.array([-e1[1], e1[0]], dtype=np.float64)
    return np.array([mx, my], dtype=np.float64), e1, e2


def _build_standard_quad_crop(
    rgb_u8: np.ndarray,
    rgb_f: np.ndarray,
    mu: np.ndarray,
    e1: np.ndarray,
    e2: np.ndarray,
    u: np.ndarray,
    v: np.ndarray,
    expand_u: float,
    expand_v: float,
) -> tuple[np.ndarray, list[tuple[float, float]], tuple[float, float, float, float]]:
    """构造标准最小外接 4 点多边形并执行零曲线重采样的标准 4 点裁剪。"""
    orig_h, orig_w = rgb_u8.shape[:2]
    u0 = float(u.min()) - expand_u
    u1 = float(u.max()) + expand_u
    v0 = float(v.min()) - expand_v
    v1 = float(v.max()) + expand_v

    raw_corners = [
        mu + u0 * e1 + v0 * e2,
        mu + u1 * e1 + v0 * e2,
        mu + u1 * e1 + v1 * e2,
        mu + u0 * e1 + v1 * e2,
    ]
    poly_px = [(float(max(0.0, min(float(orig_w), pt[0]))), float(max(0.0, min(float(orig_h), pt[1])))) for pt in raw_corners]
    xs = [p[0] for p in poly_px]
    ys = [p[1] for p in poly_px]
    bbox_px = (min(xs), min(ys), max(xs), max(ys))

    # 若主轴近乎水平（< 1°），直接轴对齐切片零重采样
    angle_deg = abs(math.degrees(math.atan2(float(e1[1]), float(e1[0]))))
    if angle_deg < 1.0:
        ix0 = max(0, min(orig_w - 1, math.floor(bbox_px[0])))
        iy0 = max(0, min(orig_h - 1, math.floor(bbox_px[1])))
        ix1 = max(ix0 + 1, min(orig_w, math.ceil(bbox_px[2])))
        iy1 = max(iy0 + 1, min(orig_h, math.ceil(bbox_px[3])))
        return rgb_u8[iy0:iy1, ix0:ix1].copy(), poly_px, bbox_px

    # 倾斜直线行采用标准 4 点仿射矩形网格裁剪（不做曲线弧长重采样）
    box_w = max(4, math.ceil(u1 - u0))
    box_h = max(4, math.ceil(v1 - v0))
    u_lin = np.linspace(u0, u1, box_w, dtype=np.float64)
    v_lin = np.linspace(v0, v1, box_h, dtype=np.float64)
    sx = mu[0] + u_lin[None, :] * e1[0] + v_lin[:, None] * e2[0]
    sy = mu[1] + u_lin[None, :] * e1[1] + v_lin[:, None] * e2[1]
    crop = _bilinear_sample_rgb(rgb_f, sx, sy)
    return crop, poly_px, bbox_px


def _make_quad_ribbon_result(
    rgb_u8: np.ndarray,
    rgb_f: np.ndarray,
    mu: np.ndarray,
    e1: np.ndarray,
    e2: np.ndarray,
    u: np.ndarray,
    v: np.ndarray,
    expand_u: float,
    expand_v: float,
    *,
    score: float,
    curvature_ratio: float,
    max_kappa_w: float,
    neighbor_contamination: float,
    fallback_reason: str | None,
) -> TextRibbonResult:
    """构造标准 4 点多边形裁剪结果（用于直线快速路径或弯曲守卫回退路径）。"""
    orig_h, orig_w = rgb_u8.shape[:2]
    crop, poly_px, bbox_px = _build_standard_quad_crop(rgb_u8, rgb_f, mu, e1, e2, u, v, expand_u, expand_v)
    poly_1000, bbox_1000 = _normalize_polygon_to_1000(poly_px, orig_w, orig_h)
    return TextRibbonResult(
        crop_rgb=crop,
        polygon_px=poly_px,
        bbox_px=bbox_px,
        polygon_1000=poly_1000,
        bbox_1000=bbox_1000,
        score=round(score, 5),
        is_curved=False,
        curvature_ratio=round(curvature_ratio, 4),
        max_kappa_w=round(max_kappa_w, 5),
        neighbor_contamination=round(neighbor_contamination, 5),
        ribbon_fallback_reason=fallback_reason,
    )


def _extract_geodesic_centerline(
    comp_ys: np.ndarray,
    comp_xs: np.ndarray,
    scale_x: float,
    scale_y: float,
    *,
    num_samples: int = 32,
) -> tuple[np.ndarray, np.ndarray] | None:
    """对存在折返/螺旋的多分支连通域执行两遍 BFS 测地直径路径提取中心线与局部半厚。"""
    work_ys = comp_ys
    work_xs = comp_xs
    decim = 1
    if len(work_xs) > 4000:
        decim = max(2, math.ceil(math.sqrt(float(len(work_xs)) / 4000.0)))
        uniq = np.unique(np.column_stack((work_ys // decim, work_xs // decim)), axis=0)
        work_ys = uniq[:, 0]
        work_xs = uniq[:, 1]
    n_pts = len(work_xs)
    if n_pts < 8:
        return None
    coord_to_idx: dict[tuple[int, int], int] = {(int(y), int(x)): idx for idx, (y, x) in enumerate(zip(work_ys.tolist(), work_xs.tolist(), strict=True))}
    neighbors_offsets = ((-1, -1), (-1, 0), (-1, 1), (0, -1), (0, 1), (1, -1), (1, 0), (1, 1))

    def _bfs(start_idx: int) -> tuple[int, list[int]]:
        dist = [-1] * n_pts
        prev = [-1] * n_pts
        dist[start_idx] = 0
        q: deque[int] = deque([start_idx])
        far_idx = start_idx
        while q:
            cur = q.popleft()
            cy = int(work_ys[cur])
            cx = int(work_xs[cur])
            cd = dist[cur]
            if cd > dist[far_idx]:
                far_idx = cur
            for dy, dx in neighbors_offsets:
                nxt = coord_to_idx.get((cy + dy, cx + dx))
                if nxt is not None and dist[nxt] == -1:
                    dist[nxt] = cd + 1
                    prev[nxt] = cur
                    q.append(nxt)
        return far_idx, prev

    end_a, _ = _bfs(0)
    end_b, prev_map = _bfs(end_a)
    path: list[int] = []
    cur = end_b
    while cur != -1:
        path.append(cur)
        cur = prev_map[cur]
    path.reverse()
    if len(path) < 5:
        return None

    # 边界距离估计局部半厚：从外边界像素多源 BFS 计算骨架厚度
    boundary_q: deque[int] = deque()
    b_dist = [-1] * n_pts
    for idx in range(n_pts):
        cy, cx = int(work_ys[idx]), int(work_xs[idx])
        is_edge = any((cy + dy, cx + dx) not in coord_to_idx for dy, dx in ((-1, 0), (1, 0), (0, -1), (0, 1)))
        if is_edge:
            b_dist[idx] = 1
            boundary_q.append(idx)
    while boundary_q:
        cur = boundary_q.popleft()
        cy, cx = int(work_ys[cur]), int(work_xs[cur])
        nd = b_dist[cur] + 1
        for dy, dx in ((-1, 0), (1, 0), (0, -1), (0, 1)):
            nxt = coord_to_idx.get((cy + dy, cx + dx))
            if nxt is not None and b_dist[nxt] == -1:
                b_dist[nxt] = nd
                boundary_q.append(nxt)

    # 将最短路径采样点按连通域局部图邻域的边界距离平方加权回拉至中轴脊线并量取真实半厚
    r_global = max(1, max(b_dist))
    local_hops = max(2, r_global + 1)
    sample_idx = np.linspace(0, len(path) - 1, max(9, min(num_samples, len(path))), dtype=np.int64)
    step_px = max(scale_x, scale_y) * float(decim)
    pts = np.empty((len(sample_idx), 2), dtype=np.float64)
    radii = np.empty(len(sample_idx), dtype=np.float64)

    for k, pi in enumerate(sample_idx.tolist()):
        seed = path[pi]
        local_q: deque[tuple[int, int]] = deque([(seed, 0)])
        visited: set[int] = {seed}
        w_sum = 0.0
        wx_sum = 0.0
        wy_sum = 0.0
        max_local_r = b_dist[seed]
        while local_q:
            cur_n, hop = local_q.popleft()
            d_val = max(1, b_dist[cur_n])
            if d_val > max_local_r:
                max_local_r = d_val
            wt = float(d_val * d_val)
            w_sum += wt
            wx_sum += wt * float(work_xs[cur_n])
            wy_sum += wt * float(work_ys[cur_n])
            if hop < local_hops:
                cy = int(work_ys[cur_n])
                cx = int(work_xs[cur_n])
                for dy, dx in neighbors_offsets:
                    nxt = coord_to_idx.get((cy + dy, cx + dx))
                    if nxt is not None and nxt not in visited:
                        visited.add(nxt)
                        local_q.append((nxt, hop + 1))
        cx_avg = wx_sum / max(w_sum, 1e-9)
        cy_avg = wy_sum / max(w_sum, 1e-9)
        pts[k, 0] = ((cx_avg + 0.5) * float(decim)) * scale_x
        pts[k, 1] = ((cy_avg + 0.5) * float(decim)) * scale_y
        radii[k] = max(1.0, float(max_local_r)) * step_px
    return pts, radii


def _extract_centerline_and_thickness(
    comp_ys: np.ndarray,
    comp_xs: np.ndarray,
    weights: np.ndarray,
    mu: np.ndarray,
    e1: np.ndarray,
    e2: np.ndarray,
    u: np.ndarray,
    v: np.ndarray,
    scale_x: float,
    scale_y: float,
) -> tuple[np.ndarray, np.ndarray, bool] | None:
    """沿主轴等距切片提取光滑中心线点列与局部法向半厚；检测到折返多分支时自动改用测地路径。"""
    u_min = float(u.min())
    u_max = float(u.max())
    l_u = u_max - u_min
    step_px = max(scale_x, scale_y)
    if l_u < max(4.0, 2.0 * step_px):
        return None

    k_slices = max(9, min(64, round(l_u / max(6.0, 2.0 * step_px))))
    edges = np.linspace(u_min, u_max, k_slices + 1, dtype=np.float64)

    slice_u: list[float] = []
    slice_v: list[float] = []
    slice_rv: list[float] = []
    multi_branch_slices = 0

    for k in range(k_slices):
        lo = edges[k]
        hi = edges[k + 1]
        in_slice = (u >= lo) & (u <= hi if k == k_slices - 1 else u < hi)
        count = int(np.sum(in_slice))
        if count < 2:
            continue
        vs = v[in_slice]
        us = u[in_slice]
        ws = weights[in_slice]
        # 检测当前切片在法向 v 上是否存在显著空隙（螺旋/急弯回折信号）
        if count >= 6:
            v_sorted = np.sort(vs)
            gaps = np.diff(v_sorted)
            v_span = float(v_sorted[-1] - v_sorted[0])
            if len(gaps) > 0:
                max_gap_idx = int(np.argmax(gaps))
                max_gap = float(gaps[max_gap_idx])
                left_cnt = max_gap_idx + 1
                right_cnt = count - left_cnt
                if max_gap > max(4.5 * step_px, 0.30 * v_span) and left_cnt >= 2 and right_cnt >= 2:
                    multi_branch_slices += 1

        w_ridge = ws * ws
        w_sum = float(np.sum(w_ridge))
        if w_sum <= 1e-9:
            u_c = float(np.mean(us))
            v_c = float(np.mean(vs))
        else:
            u_c = float(np.sum(us * w_ridge) / w_sum)
            v_c = float(np.sum(vs * w_ridge) / w_sum)
        rv = 0.5 * float(vs.max() - vs.min()) + 0.5 * step_px
        slice_u.append(u_c)
        slice_v.append(v_c)
        slice_rv.append(rv)

    if len(slice_u) < 5:
        return None

    is_multi_branch = multi_branch_slices >= max(2, round(len(slice_u) * 0.12))
    if is_multi_branch:
        geo = _extract_geodesic_centerline(comp_ys, comp_xs, scale_x, scale_y, num_samples=36)
        if geo is not None:
            geo_pts, geo_r = geo
            geo_pts[:, 0] = _savgol5_smooth(geo_pts[:, 0])
            geo_pts[:, 1] = _savgol5_smooth(geo_pts[:, 1])
            return geo_pts, geo_r, True

    su = np.asarray(slice_u, dtype=np.float64)
    sv = _savgol5_smooth(np.asarray(slice_v, dtype=np.float64))
    rv_arr = np.asarray(slice_rv, dtype=np.float64)

    # 依据局部切向倾角 cos(phi) 将纵向切片半厚换算为真实法向半厚 r_perp
    dv_du = np.gradient(sv, su)
    cos_phi = 1.0 / np.sqrt(1.0 + dv_du * dv_du)
    r_perp = rv_arr * cos_phi
    pts = mu[None, :] + su[:, None] * e1[None, :] + sv[:, None] * e2[None, :]
    return pts, r_perp, is_multi_branch


def _check_segments_zero_intersection(u_pts: np.ndarray, d_pts: np.ndarray) -> bool:
    """向量化校验全部法线段 ``[U_k, D_k]`` 两两零相交（含共线重叠）。"""
    m = len(u_pts)
    if m < 2:
        return True
    idx_i, idx_j = np.triu_indices(m, k=1)
    p1 = u_pts[idx_i]
    p2 = d_pts[idx_i]
    q1 = u_pts[idx_j]
    q2 = d_pts[idx_j]

    # 包围盒快速剪枝
    p_xmin = np.minimum(p1[:, 0], p2[:, 0])
    p_xmax = np.maximum(p1[:, 0], p2[:, 0])
    p_ymin = np.minimum(p1[:, 1], p2[:, 1])
    p_ymax = np.maximum(p1[:, 1], p2[:, 1])

    q_xmin = np.minimum(q1[:, 0], q2[:, 0])
    q_xmax = np.maximum(q1[:, 0], q2[:, 0])
    q_ymin = np.minimum(q1[:, 1], q2[:, 1])
    q_ymax = np.maximum(q1[:, 1], q2[:, 1])

    overlap = (p_xmin <= q_xmax) & (q_xmin <= p_xmax) & (p_ymin <= q_ymax) & (q_ymin <= p_ymax)
    if not bool(np.any(overlap)):
        return True

    a1 = p1[overlap]
    a2 = p2[overlap]
    b1 = q1[overlap]
    b2 = q2[overlap]

    def _cross(o: np.ndarray, u_v: np.ndarray, v_v: np.ndarray) -> np.ndarray:
        return (u_v[:, 0] - o[:, 0]) * (v_v[:, 1] - o[:, 1]) - (u_v[:, 1] - o[:, 1]) * (v_v[:, 0] - o[:, 0])

    c1 = _cross(a1, a2, b1)
    c2 = _cross(a1, a2, b2)
    c3 = _cross(b1, b2, a1)
    c4 = _cross(b1, b2, a2)

    intersects = ((c1 * c2) <= 0.0) & ((c3 * c4) <= 0.0)
    return not bool(np.any(intersects))


def _check_micro_quads_positive(u_pts: np.ndarray, d_pts: np.ndarray) -> bool:
    """校验沿弧长全部相邻微元四边形 ``(U_k, U_{k+1}, D_{k+1}, D_k)`` 有向面积与角点方向严格为正。"""
    if len(u_pts) < 2:
        return False
    u0 = u_pts[:-1]
    u1 = u_pts[1:]
    d1 = d_pts[1:]
    d0 = d_pts[:-1]

    def _tri_area2(a: np.ndarray, b: np.ndarray, c: np.ndarray) -> np.ndarray:
        return (b[:, 0] - a[:, 0]) * (c[:, 1] - a[:, 1]) - (b[:, 1] - a[:, 1]) * (c[:, 0] - a[:, 0])

    t1 = _tri_area2(u0, u1, d1)
    t2 = _tri_area2(u0, d1, d0)
    t3 = _tri_area2(u0, u1, d0)
    t4 = _tri_area2(u1, d1, d0)
    quad_area2 = t1 + t2
    min_positive = 1e-6
    return bool(
        np.all(quad_area2 > min_positive)
        and np.all(t1 > min_positive)
        and np.all(t2 > min_positive)
        and np.all(t3 > min_positive)
        and np.all(t4 > min_positive)
    )


def _compute_arclength_frame(
    pts: np.ndarray,
    radii: np.ndarray,
    *,
    num_knots: int,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray] | None:
    """按累计欧氏弧长重参数化中心线，返回 ``(s_knots, c_knots, normals, kappa, r_knots)``。"""
    diffs = np.diff(pts, axis=0)
    seg_lens = np.hypot(diffs[:, 0], diffs[:, 1])
    keep = np.concatenate(([True], seg_lens > 1e-6))
    clean_pts = pts[keep]
    clean_r = radii[keep]
    if len(clean_pts) < 4:
        return None

    diffs = np.diff(clean_pts, axis=0)
    seg_lens = np.hypot(diffs[:, 0], diffs[:, 1])
    s_raw = np.concatenate(([0.0], np.cumsum(seg_lens)))
    total_len = float(s_raw[-1])
    if total_len <= 1e-3:
        return None

    s_knots = np.linspace(0.0, total_len, num_knots, dtype=np.float64)
    cx = _savgol5_smooth(np.interp(s_knots, s_raw, clean_pts[:, 0]))
    cy = _savgol5_smooth(np.interp(s_knots, s_raw, clean_pts[:, 1]))
    r_knots = np.interp(s_knots, s_raw, clean_r)

    # 平滑后重算精确累计弧长
    c_knots = np.column_stack((cx, cy))
    k_diffs = np.diff(c_knots, axis=0)
    k_lens = np.hypot(k_diffs[:, 0], k_diffs[:, 1])
    if bool(np.any(k_lens <= 1e-6)):
        return None
    s_exact = np.concatenate(([0.0], np.cumsum(k_lens)))

    # 切向与右手单位法向
    tx = np.gradient(cx, s_exact)
    ty = np.gradient(cy, s_exact)
    tnorm = np.hypot(tx, ty)
    if bool(np.any(tnorm <= 1e-6)):
        return None
    tx /= tnorm
    ty /= tnorm
    normals = np.column_stack((-ty, tx))

    # 离散有符号曲率 κ(s)：采用转角 atan2(T_{k-1} × T_{k+1}, T_{k-1} · T_{k+1}) / Δs
    # 并同时检查相邻段瞬时转角，防止急折尖角被跨步平滑低估
    kappa = np.zeros(num_knots, dtype=np.float64)
    if num_knots >= 3:
        cross2 = tx[:-2] * ty[2:] - ty[:-2] * tx[2:]
        dot2 = tx[:-2] * tx[2:] + ty[:-2] * ty[2:]
        dtheta2 = np.arctan2(cross2, dot2)
        ds2 = np.maximum(s_exact[2:] - s_exact[:-2], 1e-6)
        k_central = dtheta2 / ds2

        cross1 = tx[:-1] * ty[1:] - ty[:-1] * tx[1:]
        dot1 = tx[:-1] * tx[1:] + ty[:-1] * ty[1:]
        dtheta1 = np.arctan2(cross1, dot1)
        ds1 = np.maximum(s_exact[1:] - s_exact[:-1], 1e-6)
        k_step = dtheta1 / ds1

        # 取中心差分与相邻单步曲率中幅值较大者，保证尖锐折弯被准确捕获
        k_step_node = np.where(np.abs(k_step[:-1]) >= np.abs(k_step[1:]), k_step[:-1], k_step[1:])
        kappa[1:-1] = np.where(np.abs(k_central) >= np.abs(k_step_node), k_central, k_step_node)
        kappa[0] = k_step[0]
        kappa[-1] = k_step[-1]

    return s_exact, c_knots, normals, kappa, r_knots


def extract_text_ribbons_from_prob_map(
    prob_map: np.ndarray,
    rgb_arr: np.ndarray,
    *,
    scale_x: float = 1.0,
    scale_y: float = 1.0,
    bin_thresh: float = 0.3,
    box_thresh: float = 0.5,
    unclip_ratio: float = 1.6,
    curve_ratio_thresh: float = 0.12,
    min_jacobian: float = 0.15,
    max_neighbor_contamination: float = 0.15,
    rec_height: int = 48,
    max_rec_width: int = 1024,
    min_component_area: int = 12,
) -> list[TextRibbonResult]:
    """从 DBNet 原始浮点概率图提取文本行条带，直线行走零曲线重采样快速通道，弯曲行受三项数学守卫保护。

    三项硬数学守卫（任一失败立即安全回退标准 4 点多边形裁剪并写入 ``ribbon_fallback_reason``）：
    1. 局部雅可比正性守卫：``max_s |κ(s)| w(s) <= 1 - min_jacobian``；
    2. 全局法线段零自交与相邻微元有向面积严格为正；
    3. 邻行连通分量碰撞污染率严格小于 ``max_neighbor_contamination``。

    Args:
        prob_map: ``PP-OCRv6_det`` 输出的浮点概率图 ``(H_p, W_p)``（或带单维批量轴）。
        rgb_arr: 原始 RGB/灰度图像数组。
        scale_x: 概率图到原图的水平像素缩放比 ``orig_w / prob_w``。
        scale_y: 概率图到原图的垂直像素缩放比 ``orig_h / prob_h``。
        bin_thresh: 概率图二值化阈值（默认 ``0.3``）。
        box_thresh: 连通分量平均概率过滤阈值（默认 ``0.5``）。
        unclip_ratio: 半宽外扩倍率 ``w(s) = unclip_ratio * r(s)``（默认 ``1.6``）。
        curve_ratio_thresh: 直线与弯曲分界曲率比阈值 ``γ = δ_max / max(2 w̄, 1)``（默认 ``0.12``）。
        min_jacobian: 局部雅可比行列式正性下界 ``ε_J``（默认 ``0.15``）。
        max_neighbor_contamination: 邻行连通分量污染上限（默认 ``0.15``）。
        rec_height: 展开条带固定高度（对齐 ``PP-OCRv6_rec`` 默认 ``48``）。
        max_rec_width: 展开条带动态宽度上限（默认 ``1024``）。
        min_component_area: 最小有效连通域像素数（默认 ``12``）。

    Returns:
        按页面阅读序（自上而下、从左至右）排列的 ``TextRibbonResult`` 列表。
    """
    prob = np.squeeze(np.asarray(prob_map, dtype=np.float32))
    if prob.ndim != 2 or prob.size == 0:
        return []
    rgb_u8 = _ensure_rgb_uint8(rgb_arr)
    rgb_f = rgb_u8.astype(np.float32)
    orig_h, orig_w = rgb_u8.shape[:2]
    prob_h, prob_w = prob.shape
    if orig_h <= 0 or orig_w <= 0 or scale_x <= 0.0 or scale_y <= 0.0:
        return []

    bin_mask = prob >= float(bin_thresh)
    raw_labels, num_raw = _label_connected_components_8(bin_mask)
    if num_raw <= 0:
        return []

    # 筛选有效文本分量并构造仅含有效分量的洁净标记图（供邻行碰撞守卫查询）
    valid_components: list[tuple[int, np.ndarray, np.ndarray, float]] = []
    valid_label_map = np.zeros_like(raw_labels)
    for comp_id in range(1, num_raw + 1):
        ys, xs = np.nonzero(raw_labels == comp_id)
        if len(xs) < min_component_area:
            continue
        mean_score = float(np.mean(prob[ys, xs]))
        if mean_score < float(box_thresh):
            continue
        valid_id = len(valid_components) + 1
        valid_label_map[ys, xs] = valid_id
        valid_components.append((valid_id, ys, xs, mean_score))

    if not valid_components:
        return []

    results: list[TextRibbonResult] = []
    safe_rec_h = max(8, int(rec_height))
    safe_max_w = max(32, int(max_rec_width))
    max_allowed_kappa_w = max(0.0, 1.0 - float(min_jacobian))

    for comp_id, comp_ys, comp_xs, mean_score in valid_components:
        px = (comp_xs.astype(np.float64) + 0.5) * float(scale_x)
        py = (comp_ys.astype(np.float64) + 0.5) * float(scale_y)
        weights = prob[comp_ys, comp_xs].astype(np.float64)

        mu, e1, e2 = _compute_pca_frame(px, py, weights)
        u = (px - mu[0]) * e1[0] + (py - mu[1]) * e1[1]
        v = (px - mu[0]) * e2[0] + (py - mu[1]) * e2[1]

        centerline_out = _extract_centerline_and_thickness(
            comp_ys,
            comp_xs,
            weights,
            mu,
            e1,
            e2,
            u,
            v,
            float(scale_x),
            float(scale_y),
        )
        if centerline_out is None:
            r_fallback = max(2.0, 0.5 * float(v.max() - v.min()) + 0.5 * max(scale_x, scale_y))
            results.append(
                _make_quad_ribbon_result(
                    rgb_u8,
                    rgb_f,
                    mu,
                    e1,
                    e2,
                    u,
                    v,
                    max(0.0, float(unclip_ratio) * 0.5 * r_fallback),
                    max(0.0, (float(unclip_ratio) - 1.0) * r_fallback),
                    score=mean_score,
                    curvature_ratio=0.0,
                    max_kappa_w=0.0,
                    neighbor_contamination=0.0,
                    fallback_reason=None,
                ),
            )
            continue

        raw_pts, raw_r, is_multi_branch = centerline_out
        r_med = max(1.0, float(np.median(raw_r)))
        r_clamped = np.clip(raw_r, 0.65 * r_med, 1.35 * r_med)
        r_smooth = _savgol5_smooth(r_clamped)
        r_smooth = np.clip(r_smooth, 0.65 * r_med, 1.35 * r_med)
        w_bar = max(1.0, float(unclip_ratio) * r_med)

        # 计算中心线相对首尾弦的最大法向偏移 δ_max 与曲率比 γ
        p_start = raw_pts[0]
        p_end = raw_pts[-1]
        chord = p_end - p_start
        chord_len = float(np.hypot(chord[0], chord[1]))
        if chord_len <= 1e-3:
            delta_max = float(np.max(np.hypot(raw_pts[:, 0] - p_start[0], raw_pts[:, 1] - p_start[1])))
        else:
            chord_n = np.array([-chord[1] / chord_len, chord[0] / chord_len], dtype=np.float64)
            delta_max = float(np.max(np.abs((raw_pts - p_start[None, :]) @ chord_n)))
        curvature_ratio = delta_max / max(2.0 * w_bar, 1.0)

        # 标准 4 点外扩边界（DBNet 核半厚外扩至完整字高与首尾字符）
        expand_v_quad = max(0.0, (float(unclip_ratio) - 0.5) * r_med)
        expand_u_quad = max(0.0, float(unclip_ratio) * r_med)

        # 直线恒等快速分支：γ < τ_curve 且无折返多分支，严格走 4 点裁剪，零曲线重采样
        if not is_multi_branch and curvature_ratio < float(curve_ratio_thresh):
            results.append(
                _make_quad_ribbon_result(
                    rgb_u8,
                    rgb_f,
                    mu,
                    e1,
                    e2,
                    u,
                    v,
                    expand_u_quad,
                    expand_v_quad,
                    score=mean_score,
                    curvature_ratio=curvature_ratio,
                    max_kappa_w=0.0,
                    neighbor_contamination=0.0,
                    fallback_reason=None,
                ),
            )
            continue

        # 弯曲弧长展开分支：先沿两端切向适度外延以恢复 DBNet 收缩的首尾字符
        seg_raw = np.hypot(np.diff(raw_pts[:, 0]), np.diff(raw_pts[:, 1]))
        raw_arc_len = float(np.sum(seg_raw))
        ext_len = min(float(unclip_ratio) * r_med, 0.20 * raw_arc_len) if not is_multi_branch else 0.0
        if ext_len > 1.0 and len(raw_pts) >= 3:
            t_start = raw_pts[min(2, len(raw_pts) - 1)] - raw_pts[0]
            t_start_n = float(np.hypot(t_start[0], t_start[1]))
            t_end = raw_pts[-1] - raw_pts[max(0, len(raw_pts) - 3)]
            t_end_n = float(np.hypot(t_end[0], t_end[1]))
            if t_start_n > 1e-6 and t_end_n > 1e-6:
                ext_pts = np.vstack(
                    (
                        raw_pts[0] - (ext_len / t_start_n) * t_start,
                        raw_pts,
                        raw_pts[-1] + (ext_len / t_end_n) * t_end,
                    ),
                )
                ext_r = np.concatenate(([r_smooth[0]], r_smooth, [r_smooth[-1]]))
            else:
                ext_pts, ext_r = raw_pts, r_smooth
        else:
            ext_pts, ext_r = raw_pts, r_smooth

        num_knots = max(17, min(64, round(max(raw_arc_len, 16.0) / 10.0)))
        frame = _compute_arclength_frame(ext_pts, ext_r, num_knots=num_knots)
        fallback_reason: str | None = None
        max_kappa_w = 0.0
        neighbor_contamination = 0.0

        if frame is None:
            fallback_reason = "degenerate_centerline"
        else:
            s_exact, c_knots, normals, kappa, r_knots = frame
            w_knots = float(unclip_ratio) * r_knots
            max_kappa_w = float(np.max(np.abs(kappa) * w_knots))

            # 守卫 1：局部雅可比正性 |κ(s)| w(s) <= 1 - ε_J
            if not math.isfinite(max_kappa_w) or max_kappa_w > max_allowed_kappa_w:
                fallback_reason = "jacobian_singularity"
            else:
                u_pts = c_knots - w_knots[:, None] * normals
                d_pts = c_knots + w_knots[:, None] * normals
                # 守卫 2：微元四边形有向面积严格为正 + 全局法线段零自交
                if not _check_micro_quads_positive(u_pts, d_pts) or not _check_segments_zero_intersection(u_pts, d_pts):
                    fallback_reason = "normal_self_intersection"
                else:
                    # 构造 [rec_height, W_dyn] 动态宽度弧长采样网格
                    total_len = float(s_exact[-1])
                    w_mean = max(1.0, float(np.mean(w_knots)))
                    w_dyn = max(32, min(safe_max_w, math.ceil(float(safe_rec_h) * total_len / (2.0 * w_mean))))
                    s_grid = np.linspace(0.0, total_len, w_dyn, dtype=np.float64)
                    gx = np.interp(s_grid, s_exact, c_knots[:, 0])
                    gy = np.interp(s_grid, s_exact, c_knots[:, 1])
                    nx_g = np.interp(s_grid, s_exact, normals[:, 0])
                    ny_g = np.interp(s_grid, s_exact, normals[:, 1])
                    n_norm = np.maximum(np.hypot(nx_g, ny_g), 1e-6)
                    nx_g /= n_norm
                    ny_g /= n_norm
                    w_grid = np.interp(s_grid, s_exact, w_knots)

                    tau = np.linspace(-1.0, 1.0, safe_rec_h, dtype=np.float64)
                    sample_x = gx[None, :] + (tau[:, None] * w_grid[None, :]) * nx_g[None, :]
                    sample_y = gy[None, :] + (tau[:, None] * w_grid[None, :]) * ny_g[None, :]

                    # 守卫 3：邻行连通分量碰撞污染率 < max_neighbor_contamination
                    pm_x = np.rint(sample_x / float(scale_x) - 0.5).astype(np.int64)
                    pm_y = np.rint(sample_y / float(scale_y) - 0.5).astype(np.int64)
                    inb = (pm_x >= 0) & (pm_x < prob_w) & (pm_y >= 0) & (pm_y < prob_h)
                    if bool(np.any(inb)):
                        sampled_labels = valid_label_map[pm_y[inb], pm_x[inb]]
                        contaminated = int(np.sum((sampled_labels > 0) & (sampled_labels != comp_id)))
                        neighbor_contamination = float(contaminated) / float(safe_rec_h * w_dyn)
                    if neighbor_contamination >= float(max_neighbor_contamination):
                        fallback_reason = "neighbor_collision"
                    else:
                        ribbon_rgb = _bilinear_sample_rgb(rgb_f, sample_x, sample_y)
                        poly_count = max(12, min(28, num_knots))
                        poly_idx = np.linspace(0, num_knots - 1, poly_count, dtype=np.int64)
                        upper_poly = [
                            (
                                float(max(0.0, min(float(orig_w), u_pts[i, 0]))),
                                float(max(0.0, min(float(orig_h), u_pts[i, 1]))),
                            )
                            for i in poly_idx.tolist()
                        ]
                        lower_poly = [
                            (
                                float(max(0.0, min(float(orig_w), d_pts[i, 0]))),
                                float(max(0.0, min(float(orig_h), d_pts[i, 1]))),
                            )
                            for i in reversed(poly_idx.tolist())
                        ]
                        poly_px = upper_poly + lower_poly
                        px_xs = [pt[0] for pt in poly_px]
                        px_ys = [pt[1] for pt in poly_px]
                        bbox_px = (min(px_xs), min(px_ys), max(px_xs), max(px_ys))
                        poly_1000, bbox_1000 = _normalize_polygon_to_1000(poly_px, orig_w, orig_h)
                        results.append(
                            TextRibbonResult(
                                crop_rgb=ribbon_rgb,
                                polygon_px=poly_px,
                                bbox_px=bbox_px,
                                polygon_1000=poly_1000,
                                bbox_1000=bbox_1000,
                                score=round(mean_score, 5),
                                is_curved=True,
                                curvature_ratio=round(curvature_ratio, 4),
                                max_kappa_w=round(max_kappa_w, 5),
                                neighbor_contamination=round(neighbor_contamination, 5),
                                ribbon_fallback_reason=None,
                            ),
                        )
                        continue

        # 任一数学守卫未通过：安全回退标准 4 点多边形裁剪并记录明确回退原因
        results.append(
            _make_quad_ribbon_result(
                rgb_u8,
                rgb_f,
                mu,
                e1,
                e2,
                u,
                v,
                expand_u_quad,
                expand_v_quad,
                score=mean_score,
                curvature_ratio=curvature_ratio,
                max_kappa_w=max_kappa_w,
                neighbor_contamination=neighbor_contamination,
                fallback_reason=fallback_reason,
            ),
        )

    results.sort(key=lambda item: (item.bbox_px[1], item.bbox_px[0]))
    return results


__all__ = [
    "IlluminationProbe",
    "TextRibbonResult",
    "enhance_dual_polarity_retinex",
    "extract_text_ribbons_from_prob_map",
    "probe_illumination_degradation",
    "run_dbnet_probability_map",
    "verify_displacement_contraction",
]
