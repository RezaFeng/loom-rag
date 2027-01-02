# -*- coding: utf-8 -*-
"""PR38 第一性原理双极性 Retinex 光照恢复、15° 统一歪斜探针与 DBNet 概率图弧长条带展开验收测试。"""

from __future__ import annotations

import io
import math
import time
from pathlib import Path

import numpy as np
import onnxruntime as ort
import rapidocr
from PIL import Image, ImageDraw, ImageFilter, ImageFont

from app.utils.image_ops import (
    SkewProbeResult,
    estimate_pil_skew_angle,
    label_connected_components_8,
    probe_pil_skew_geometry,
)
from app.utils.ocr_signal_ribbon import (
    IlluminationProbe,
    TextRibbonResult,
    _bilinear_sample_rgb,
    _check_simple_closed_polygon,
    enhance_dual_polarity_retinex,
    extract_text_ribbons_from_prob_map,
    probe_illumination_degradation,
    run_dbnet_probability_map,
    verify_displacement_contraction,
)

_CJK_FONT_CANDIDATES: tuple[str, ...] = (
    "/usr/share/fonts/truetype/wqy/wqy-zenhei.ttc",
    "/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc",
    "/usr/share/fonts/opentype/noto/NotoSansCJK-Bold.ttc",
)


def _load_cjk_font(size: int = 34) -> ImageFont.FreeTypeFont | ImageFont.ImageFont:
    """加载系统已安装的中文字体用于合成可控测试图。"""
    for candidate in _CJK_FONT_CANDIDATES:
        if Path(candidate).is_file():
            return ImageFont.truetype(candidate, size=size)
    return ImageFont.load_default()


def _load_real_ppocrv6_sessions() -> tuple[ort.InferenceSession, ort.InferenceSession, list[str]]:
    """加载本地已安装的真实 PP-OCRv6_det_small.onnx 与 PP-OCRv6_rec_small.onnx 会话及词表。"""
    model_dir = Path(rapidocr.__file__).resolve().parent / "models"
    det_path = model_dir / "PP-OCRv6_det_small.onnx"
    rec_path = model_dir / "PP-OCRv6_rec_small.onnx"
    assert det_path.is_file(), f"缺少本地 Det 模型: {det_path}"
    assert rec_path.is_file(), f"缺少本地 Rec 模型: {rec_path}"

    opts = ort.SessionOptions()
    opts.enable_cpu_mem_arena = False
    opts.intra_op_num_threads = 2
    opts.inter_op_num_threads = 1
    det_sess = ort.InferenceSession(str(det_path), sess_options=opts, providers=["CPUExecutionProvider"])
    rec_sess = ort.InferenceSession(str(rec_path), sess_options=opts, providers=["CPUExecutionProvider"])
    chars = ["blank", *rec_sess.get_modelmeta().custom_metadata_map["character"].splitlines(), " "]
    return det_sess, rec_sess, chars


def _run_real_ppocrv6_rec(
    rec_sess: ort.InferenceSession,
    chars: list[str],
    crop_rgb: np.ndarray,
    *,
    max_width: int = 1024,
) -> tuple[str, float, tuple[int, ...]]:
    """将 RGB 裁剪/条带转为 [1, 3, 48, W_dyn] 输入真实 PP-OCRv6_rec_small.onnx 并做 CTC 解码。"""
    ch, cw = crop_rgb.shape[:2]
    if ch == 48 and 32 <= cw <= max_width:
        resized = crop_rgb.astype(np.float32)
    else:
        w_dyn = max(32, min(max_width, math.ceil(48.0 * float(cw) / float(max(ch, 1)))))
        resized = np.asarray(
            Image.fromarray(crop_rgb, mode="RGB").resize((w_dyn, 48), resample=Image.Resampling.BILINEAR),
            dtype=np.float32,
        )
    inp = np.ascontiguousarray(((resized[..., ::-1] / 255.0 - 0.5) / 0.5).transpose(2, 0, 1)[None, ...], dtype=np.float32)
    logits = rec_sess.run(None, {rec_sess.get_inputs()[0].name: inp})[0]
    idx = logits.argmax(axis=2)[0]
    probs = logits.max(axis=2)[0]
    sel = np.ones(len(idx), dtype=bool)
    sel[1:] = idx[1:] != idx[:-1]
    sel &= idx != 0
    if not bool(np.any(sel)):
        return "", 0.0, tuple(inp.shape)
    text = "".join(chars[int(i)] for i in idx[sel] if 0 <= int(i) < len(chars))
    conf = float(np.mean(probs[sel]))
    return text, conf, tuple(inp.shape)


def _char_accuracy(pred: str, target: str) -> float:
    """基于去空白 Levenshtein 编辑距离计算字符准确率 ``[0, 1]``。"""
    s1 = "".join(pred.split())
    s2 = "".join(target.split())
    if not s2:
        return 1.0 if not s1 else 0.0
    prev = list(range(len(s2) + 1))
    for i, c1 in enumerate(s1, start=1):
        cur = [i]
        for j, c2 in enumerate(s2, start=1):
            cost = 0 if c1 == c2 else 1
            cur.append(min(prev[j] + 1, cur[j - 1] + 1, prev[j - 1] + cost))
        prev = cur
    return max(0.0, 1.0 - float(prev[-1]) / float(len(s2)))


def _render_arc_curved_text(
    text: str,
    *,
    width: int = 1000,
    height: int = 460,
    radius: float = 400.0,
    apex_y: float = 115.0,
    font_size: int = 34,
) -> np.ndarray:
    """沿圆弧切向逐字排布渲染真实弯曲文本合成图（返回 uint8 RGB）。"""
    font = _load_cjk_font(font_size)
    img = Image.new("RGB", (width, height), (255, 255, 255))
    tmp_draw = ImageDraw.Draw(img)
    advances: list[int] = []
    for ch in text:
        bb = tmp_draw.textbbox((0, 0), ch, font=font)
        advances.append(max(12, int(bb[2] - bb[0]) + 4))
    total_len = float(sum(advances))
    cx_arc = float(width) / 2.0
    cy_arc = apex_y + radius
    s_cur = -total_len / 2.0

    for ch, adv in zip(text, advances, strict=True):
        theta = (s_cur + adv / 2.0) / radius
        px = cx_arc + radius * math.sin(theta)
        py = cy_arc - radius * math.cos(theta)
        patch = Image.new("RGBA", (88, 88), (255, 255, 255, 0))
        pd = ImageDraw.Draw(patch)
        bb = pd.textbbox((0, 0), ch, font=font)
        cw = bb[2] - bb[0]
        ch_h = bb[3] - bb[1]
        pd.text((44.0 - cw / 2.0 - bb[0], 44.0 - ch_h / 2.0 - bb[1]), ch, fill=(15, 15, 15, 255), font=font)
        rot = patch.rotate(-math.degrees(theta), resample=Image.Resampling.BICUBIC)
        img.paste(rot, (round(px - 44.0), round(py - 44.0)), rot)
        s_cur += float(adv)
    return np.asarray(img, dtype=np.uint8)


def _render_sine_curved_text(
    text: str,
    *,
    width: int = 1040,
    height: int = 440,
    amplitude: float = 55.0,
    mid_y: float = 220.0,
    font_size: int = 34,
) -> np.ndarray:
    """沿正弦波切向逐字排布渲染真实波浪弯曲文本合成图（返回 uint8 RGB）。"""
    font = _load_cjk_font(font_size)
    img = Image.new("RGB", (width, height), (255, 255, 255))
    tmp_draw = ImageDraw.Draw(img)
    advances: list[int] = []
    for ch in text:
        bb = tmp_draw.textbbox((0, 0), ch, font=font)
        advances.append(max(12, int(bb[2] - bb[0]) + 4))
    total_len = float(sum(advances))
    x_start = (float(width) - total_len) / 2.0
    freq = 2.0 * math.pi / max(total_len, 1.0)
    s_cur = 0.0

    for ch, adv in zip(text, advances, strict=True):
        s_mid = s_cur + adv / 2.0
        px = x_start + s_mid
        py = mid_y - amplitude * math.sin(freq * s_mid)
        slope = -amplitude * freq * math.cos(freq * s_mid)
        theta = math.atan(slope)
        patch = Image.new("RGBA", (88, 88), (255, 255, 255, 0))
        pd = ImageDraw.Draw(patch)
        bb = pd.textbbox((0, 0), ch, font=font)
        cw = bb[2] - bb[0]
        ch_h = bb[3] - bb[1]
        pd.text((44.0 - cw / 2.0 - bb[0], 44.0 - ch_h / 2.0 - bb[1]), ch, fill=(15, 15, 15, 255), font=font)
        rot = patch.rotate(-math.degrees(theta), resample=Image.Resampling.BICUBIC)
        img.paste(rot, (round(px - 44.0), round(py - 44.0)), rot)
        s_cur += float(adv)
    return np.asarray(img, dtype=np.uint8)


def _rasterize_polygon_mask(polygon_px: list[tuple[float, float]], width: int, height: int) -> np.ndarray:
    """将浮点像素多边形栅格化为布尔掩码以验证弯曲笔画覆盖率。"""
    canvas = Image.new("L", (width, height), 0)
    ImageDraw.Draw(canvas).polygon([(float(x), float(y)) for x, y in polygon_px], fill=255)
    return np.asarray(canvas, dtype=np.uint8) > 0


def test_pr38_ac01_identity_invariants_on_clean_straight_page() -> None:
    """PR38-AC01: 干净平整白底页与均匀暗底页严格触发恒等分支，零重编码/零曲线重采样。"""
    font = _load_cjk_font(34)
    img = Image.new("RGB", (960, 420), (255, 255, 255))
    draw = ImageDraw.Draw(img)
    lines = [
        "企业知识库检索系统验收报告 2027-001",
        "第一条 干净平整页保持恒等退化不变量",
        "第二条 直线文本行零曲线重采样直接裁剪",
    ]
    for idx, line in enumerate(lines):
        draw.text((70, 70 + idx * 105), line, fill=(18, 18, 18), font=font)

    # 1. 歪斜探针恒等：needs_deskew=False 且 angle_deg == 0.0
    skew_probe = probe_pil_skew_geometry(img)
    assert isinstance(skew_probe, SkewProbeResult)
    assert skew_probe.needs_deskew is False
    assert skew_probe.angle_deg == 0.0
    assert skew_probe.transposed_size == (960, 420)
    assert estimate_pil_skew_angle(img) == (0.0, False)

    # 2. 光照前检与 Retinex 恒等：np.ndarray 与 bytes 均原样返回同一对象引用
    rgb_arr = np.asarray(img, dtype=np.uint8)
    illum_probe = probe_illumination_degradation(rgb_arr)
    assert isinstance(illum_probe, IlluminationProbe)
    assert illum_probe.needs_retinex is False

    out_arr = enhance_dual_polarity_retinex(rgb_arr)
    assert out_arr is rgb_arr

    png_buf = io.BytesIO()
    img.save(png_buf, format="PNG")
    raw_png = png_buf.getvalue()
    out_bytes = enhance_dual_polarity_retinex(raw_png)
    assert out_bytes is raw_png

    # 均匀暗底高对比白字页同样不误触发 Retinex
    dark_uniform = Image.new("RGB", (800, 360), (28, 32, 40))
    ddraw = ImageDraw.Draw(dark_uniform)
    for idx, line in enumerate(lines):
        ddraw.text((50, 60 + idx * 95), line, fill=(242, 242, 242), font=font)
    dark_arr = np.asarray(dark_uniform, dtype=np.uint8)
    dark_probe = probe_illumination_degradation(dark_arr)
    assert dark_probe.needs_retinex is False
    assert enhance_dual_polarity_retinex(dark_arr) is dark_arr

    # 3. 真实 PP-OCRv6_det 概率图 -> 直线文本行全部走 is_curved=False 零曲线重采样路径
    det_sess, rec_sess, chars = _load_real_ppocrv6_sessions()
    prob_map, sx, sy = run_dbnet_probability_map(det_sess, rgb_arr)
    ribbons = extract_text_ribbons_from_prob_map(prob_map, rgb_arr, scale_x=sx, scale_y=sy)
    assert len(ribbons) >= 3
    decoded_all: list[str] = []
    for rb in ribbons:
        assert isinstance(rb, TextRibbonResult)
        assert rb.is_curved is False
        assert rb.ribbon_fallback_reason is None
        assert rb.curvature_ratio < 0.12
        assert len(rb.polygon_px) == 4
        assert len(rb.polygon_1000) == 4
        assert all(0 <= v <= 1000 for v in rb.bbox_1000)
        # 水平直线行直接轴对齐切片，像素与原图切片逐字节一致（零重采样）
        ix0 = max(0, min(rgb_arr.shape[1] - 1, math.floor(rb.bbox_px[0])))
        iy0 = max(0, min(rgb_arr.shape[0] - 1, math.floor(rb.bbox_px[1])))
        ix1 = max(ix0 + 1, min(rgb_arr.shape[1], math.ceil(rb.bbox_px[2])))
        iy1 = max(iy0 + 1, min(rgb_arr.shape[0], math.ceil(rb.bbox_px[3])))
        assert np.array_equal(rb.crop_rgb, rgb_arr[iy0:iy1, ix0:ix1])
        txt, conf, _ = _run_real_ppocrv6_rec(rec_sess, chars, rb.crop_rgb)
        assert conf >= 0.80
        decoded_all.append(txt)
    joined = "".join(decoded_all)
    assert "2027-001" in joined
    assert "恒等退化" in joined


def test_pr38_ac02_skew_12_5_deg_with_vertical_interference_and_dual_polarity_retinex() -> None:
    """PR38-AC02: 12.5° 倾斜单次估角（含竖向干扰反例）与强阴影/反白/空白/红章双极性 Retinex 验证。"""
    font = _load_cjk_font(30)

    # 1. ±12.5° 倾斜页单次估角精度 <= 0.5°（含默认 max_angle=15.0 与强竖向干扰线反例）
    base = Image.new("RGB", (920, 1000), (255, 255, 255))
    bdraw = ImageDraw.Draw(base)
    for row_idx in range(11):
        bdraw.text(
            (95, 110 + row_idx * 72),
            f"第{row_idx + 1:02d}行 企业文档几何歪斜探针精度校准样本 2027",
            fill=(20, 20, 20),
            font=font,
        )

    for target_deg in (12.5, -12.5):
        tilted = base.rotate(target_deg, resample=Image.Resampling.BICUBIC, expand=True, fillcolor=(255, 255, 255))
        probe = probe_pil_skew_geometry(tilted)
        assert probe.needs_deskew is True
        assert probe.gain_ratio > 1.05
        assert abs(probe.angle_deg - target_deg) <= 0.5, f"target={target_deg}, got={probe.angle_deg}"
        # 校验 estimate_pil_skew_angle 默认上限已提升至 15° 且结果一致
        compat_angle, compat_needs = estimate_pil_skew_angle(tilted)
        assert compat_needs is True
        assert compat_angle == probe.angle_deg

    # 反例：在 +12.5° 倾斜页叠加多条 0° 强竖向干扰长条 + 实心印章块，估角仍不得被劫持至 0°
    tilted_noisy = base.rotate(12.5, resample=Image.Resampling.BICUBIC, expand=True, fillcolor=(255, 255, 255))
    ndraw = ImageDraw.Draw(tilted_noisy)
    tw, th = tilted_noisy.size
    for x_bar in (40, 62, tw - 65, tw - 42):
        ndraw.rectangle((x_bar, int(th * 0.08), x_bar + 7, int(th * 0.92)), fill=(18, 18, 18))
    ndraw.rectangle((tw - 190, 90, tw - 95, 185), fill=(35, 35, 35))
    noisy_probe = probe_pil_skew_geometry(tilted_noisy)
    assert noisy_probe.needs_deskew is True
    assert abs(noisy_probe.angle_deg - 12.5) <= 0.5, f"竖向干扰下估角漂移: {noisy_probe}"

    # 校验 EXIF Orientation=6 时 transposed_size 与旋正后一致
    raw_exif_img = Image.new("RGB", (400, 200), (255, 255, 255))
    exif = Image.Exif()
    exif[274] = 6
    exif_buf = io.BytesIO()
    raw_exif_img.save(exif_buf, format="JPEG", exif=exif.tobytes())
    with Image.open(io.BytesIO(exif_buf.getvalue())) as exif_opened:
        exif_probe = probe_pil_skew_geometry(exif_opened)
    assert exif_probe.transposed_size == (200, 400)
    assert exif_probe.needs_deskew is False

    # 2. 强对角阴影梯度页（左上 245 -> 右下 75）：前检触发 + 暗区对比度显著恢复 + 真实 OCR 可读
    sw, sh = 960, 520
    yy, xx = np.mgrid[0:sh, 0:sw].astype(np.float32)
    diag_t = 0.5 * (xx / float(sw - 1)) + 0.5 * (yy / float(sh - 1))
    bg_diag = 245.0 - 170.0 * diag_t  # 左上 245 -> 右下 75
    shadow_arr = np.repeat(bg_diag[..., None], 3, axis=2)

    txt_mask_img = Image.new("L", (sw, sh), 0)
    td = ImageDraw.Draw(txt_mask_img)
    td.text((60, 70), "亮区标题：系统架构标准规范", fill=255, font=font)
    td.text((340, 220), "过渡阴影区：HT-2027-0518 条款", fill=255, font=font)
    td.text((430, 380), "强暗影区编号 987654 验收通过", fill=255, font=font)
    txt_alpha = np.asarray(txt_mask_img, dtype=np.float32) / 255.0
    # 在强暗影区文字仅比局部背景暗 36 级（例如 bg=82, ink=46）
    shadow_arr = np.clip(shadow_arr - 38.0 * txt_alpha[..., None], 10.0, 255.0).astype(np.uint8)

    shadow_probe = probe_illumination_degradation(shadow_arr)
    assert shadow_probe.needs_retinex is True
    assert shadow_probe.bg_span >= 32.0
    assert shadow_probe.shadow_ratio >= 0.06

    recovered_shadow = enhance_dual_polarity_retinex(shadow_arr, probe=shadow_probe)
    assert recovered_shadow is not shadow_arr
    assert recovered_shadow.shape == shadow_arr.shape

    # 校验右下暗影文本区域对比度显著跃升
    dark_roi_before = shadow_arr[365:435, 420:920].mean(axis=2)
    dark_roi_after = recovered_shadow[365:435, 420:920].mean(axis=2)
    contrast_before = float(np.percentile(dark_roi_before, 95) - np.percentile(dark_roi_before, 5))
    contrast_after = float(np.percentile(dark_roi_after, 95) - np.percentile(dark_roi_after, 5))
    assert contrast_before < 60.0
    assert contrast_after >= 160.0
    assert contrast_after >= contrast_before * 2.5

    # bytes 入口同样生效且返回合法 PNG
    shadow_buf = io.BytesIO()
    Image.fromarray(shadow_arr, mode="RGB").save(shadow_buf, format="PNG")
    recovered_bytes = enhance_dual_polarity_retinex(shadow_buf.getvalue())
    assert recovered_bytes != shadow_buf.getvalue()
    with Image.open(io.BytesIO(recovered_bytes)) as opened_rec:
        assert opened_rec.size == (sw, sh)

    # 3. 混合页：深蓝底白字反白横幅 + 空白带微噪边栏 + 高色度红色印章 + 连续色调照片块 + 暗影正文
    mw, mh = 1000, 680
    rng = np.random.default_rng(42)
    # 下半区添加从左暗 105 到右亮 245 的自然阴影渐变（右侧顺滑过渡至纯空白边栏，无人工硬拼缝）
    mx = np.linspace(0.0, 1.0, mw, dtype=np.float32)[None, :]
    bg_mixed = np.repeat(105.0 + 140.0 * mx, mh, axis=0)
    mixed = np.repeat(bg_mixed[..., None], 3, axis=2)

    # (a) 顶部深蓝底白字反白横幅 y=[0, 120]
    mixed[0:120, :, 0] = 20.0
    mixed[0:120, :, 1] = 48.0
    mixed[0:120, :, 2] = 115.0

    # (b) 右侧纯空白常量边栏（自然处于亮侧，带微弱传感器底噪 std≈1.8）
    blank_box = (760, 160, 1000, 480)  # x0, y0, x1, y1
    blank_noise = rng.normal(loc=244.0, scale=1.8, size=(blank_box[3] - blank_box[1], blank_box[2] - blank_box[0], 1))
    mixed[blank_box[1] : blank_box[3], blank_box[0] : blank_box[2], :] = np.clip(blank_noise, 236.0, 252.0)

    # (c) 左下连续色调灰度照片渐变块（非双峰平滑球面光照）
    photo_box = (40, 460, 260, 640)
    py_g, px_g = np.mgrid[0 : photo_box[3] - photo_box[1], 0 : photo_box[2] - photo_box[0]].astype(np.float32)
    r_norm = np.hypot((px_g - 110.0) / 110.0, (py_g - 90.0) / 90.0)
    sphere = np.clip(210.0 - 140.0 * r_norm, 60.0, 215.0)
    mixed[photo_box[1] : photo_box[3], photo_box[0] : photo_box[2], :] = np.repeat(sphere[..., None], 3, axis=2)

    mixed_img = Image.fromarray(np.clip(mixed, 0.0, 255.0).astype(np.uint8), mode="RGB")
    mdraw = ImageDraw.Draw(mixed_img)
    # 反白横幅白色大字
    mdraw.text((60, 38), "反白深蓝横幅：企业核心技术文档", fill=(246, 246, 246), font=_load_cjk_font(36))
    # 暗影区正文黑字（位于左侧暗影区，不侵入右侧空白边栏 x>=760）
    mdraw.text((60, 210), "正文暗影区域：合同金额 568000 元", fill=(28, 28, 28), font=font)
    mdraw.text((60, 290), "左侧暗影文本：AR-2027-09", fill=(35, 35, 35), font=font)
    # 高饱和红色公章圆环与五角标识
    mdraw.ellipse((360, 460, 520, 620), outline=(218, 26, 26), width=10)
    mdraw.ellipse((380, 480, 500, 600), outline=(218, 26, 26), width=4)
    mdraw.text((406, 522), "专用章", fill=(218, 26, 26), font=_load_cjk_font(24))

    mixed_arr = np.asarray(mixed_img, dtype=np.uint8)
    mixed_probe = probe_illumination_degradation(mixed_arr)
    assert mixed_probe.needs_retinex is True

    enhanced_mixed = enhance_dual_polarity_retinex(mixed_arr, probe=mixed_probe)

    # 校验 (a) 反白横幅白字完整保留且深蓝底未被单极性除法抹白
    banner_out = enhanced_mixed[15:105, 50:740]
    banner_luma = 0.299 * banner_out[:, :, 0] + 0.587 * banner_out[:, :, 1] + 0.114 * banner_out[:, :, 2]
    assert float(np.percentile(banner_luma, 97)) >= 215.0  # 白字高亮度保持
    assert float(np.percentile(banner_luma, 30)) <= 75.0  # 深蓝背景不被漂白
    assert float(np.percentile(banner_luma, 97) - np.percentile(banner_luma, 30)) >= 150.0
    # 对照经典单极性局部亮包络除法：验证反白横幅不会被双极性 Retinex 漂白成白块
    gray_mixed = mixed_img.convert("L")
    arr_mixed_g = np.asarray(gray_mixed, dtype=np.float32)
    ds = max(1.0, min(4.0, max(mw, mh) / 360.0))
    sw_d, sh_d = max(8, round(mw / ds)), max(8, round(mh / ds))
    k_d = max(5, min(15, round(max(sw_d, sh_d) / 36) | 1))
    bg_div = np.asarray(
        gray_mixed.resize((sw_d, sh_d), resample=Image.Resampling.BILINEAR)
        .filter(ImageFilter.MaxFilter(k_d))
        .filter(ImageFilter.BoxBlur(max(2, k_d // 3)))
        .resize((mw, mh), resample=Image.Resampling.BILINEAR),
        dtype=np.float32,
    )
    single_polarity_div = np.clip((arr_mixed_g / np.maximum(bg_div, 12.0)) * 255.0, 0.0, 255.0)
    legacy_banner = single_polarity_div[15:105, 760:950]
    dual_banner_plain = enhanced_mixed[15:105, 760:950]
    # 远离文字的深蓝横幅纯色区：单极性除法会将其漂白到 >180，双极性 Retinex 严格保持深蓝
    assert float(legacy_banner.mean()) > 180.0
    assert float(dual_banner_plain[:, :, 2].mean() - dual_banner_plain[:, :, 0].mean()) >= 75.0
    assert float(dual_banner_plain.mean()) < 90.0

    # 校验 (b) 空白常量边栏零底噪放大（像素标准差严格不放大）
    blank_before = mixed_arr[blank_box[1] + 40 : blank_box[3] - 40, blank_box[0] + 40 : blank_box[2] - 20].astype(np.float32)
    blank_after = enhanced_mixed[blank_box[1] + 40 : blank_box[3] - 40, blank_box[0] + 40 : blank_box[2] - 20].astype(np.float32)
    assert float(blank_after.std()) <= float(blank_before.std()) * 1.05 + 0.1

    # 校验 (c) 红色公章高色度通道完整保留
    seal_before = mixed_arr[460:620, 360:520]
    seal_after = enhanced_mixed[460:620, 360:520]
    red_pixels = (seal_before[:, :, 0].astype(np.int16) - seal_before[:, :, 1].astype(np.int16)) > 120
    assert int(red_pixels.sum()) > 500
    after_red_chroma = seal_after[red_pixels, 0].astype(np.float32) - seal_after[red_pixels, 1].astype(np.float32)
    assert float(after_red_chroma.mean()) >= 165.0

    # 校验 (d) 连续色调照片块保持平滑，不被二值化/色阶撕裂
    photo_before = mixed_arr[photo_box[1] + 25 : photo_box[3] - 25, photo_box[0] + 25 : photo_box[2] - 25].astype(np.float32)
    photo_after = enhanced_mixed[photo_box[1] + 25 : photo_box[3] - 25, photo_box[0] + 25 : photo_box[2] - 25].astype(np.float32)
    assert float(np.mean(np.abs(photo_after - photo_before))) < 12.0


def test_pr38_ac03_contraction_guard_curvature_self_intersection_and_neighbor_collision() -> None:
    """PR38-AC03: 拦截保面积极端剪切 J=diag(100,0.01)、急弯自交与紧邻双弯行碰撞并安全回退。"""
    # 1. Banach 压缩位移梯度守卫：J = diag(100, 0.01) => det(J)=1 但 ∇u = diag(99, -0.99) 谱范数=99，必须拒绝
    extreme_shear_grad_u = np.array([[99.0, 0.0], [0.0, -0.99]], dtype=np.float64)
    assert verify_displacement_contraction(extreme_shear_grad_u) is False

    # 保面积纯剪切 J = [[1, 0.6], [0, 1]] => det(J)=1 但 ||∇u||_2 = 0.6 > 0.45，必须拒绝
    pure_shear_grad_u = np.array([[0.0, 0.6], [0.0, 0.0]], dtype=np.float64)
    assert verify_displacement_contraction(pure_shear_grad_u) is False

    # 含 NaN / Inf / 非法维度均拒绝
    assert verify_displacement_contraction(np.array([[np.nan, 0.0], [0.0, 0.1]])) is False
    assert verify_displacement_contraction(np.zeros((4, 3), dtype=np.float64)) is False

    # 温和双 Lipschitz 收缩场网格 ||∇u||_2 ≈ 0.2236 <= 0.45，必须接受
    mild_field = np.broadcast_to(np.array([[0.2, 0.1], [-0.1, 0.2]], dtype=np.float64), (16, 16, 2, 2))
    assert verify_displacement_contraction(mild_field, rho_max=0.45) is True

    # 2. 高曲率急弯掩码：合成单值急弯（曲率半径 R≈22px，半厚 r≈10px，w=1.6*10=16 => |κ|w≈0.73..1.4）
    h, w = 360, 480
    blank_rgb = np.full((h, w, 3), 255, dtype=np.uint8)
    sharp_prob = np.zeros((h, w), dtype=np.float32)
    sharp_img = Image.new("L", (w, h), 0)
    sdraw = ImageDraw.Draw(sharp_img)
    # 尖锐高斯峰急弯：在中心处曲率极大（R_min ≈ 10px），宽度 20px => |κ|w > 1.5 >> 0.85
    xs_v = np.linspace(60.0, 420.0, 120)
    ys_v = 260.0 - 150.0 * np.exp(-(((xs_v - 240.0) / 38.0) ** 2))
    pts_sharp = [(float(x), float(y)) for x, y in zip(xs_v, ys_v, strict=True)]
    sdraw.line(pts_sharp, fill=255, width=22, joint="curve")
    sharp_prob[np.asarray(sharp_img) > 128] = 0.92

    sharp_ribbons = extract_text_ribbons_from_prob_map(sharp_prob, blank_rgb, unclip_ratio=1.6, min_jacobian=0.15)
    assert len(sharp_ribbons) == 1
    sr = sharp_ribbons[0]
    assert sr.is_curved is False
    assert sr.ribbon_fallback_reason in {"jacobian_singularity", "normal_self_intersection"}
    assert sr.max_kappa_w > 0.85 or sr.ribbon_fallback_reason == "normal_self_intersection"
    assert len(sr.polygon_px) == 4

    # 3. 强折返自交螺旋掩码（内圈曲率半径 14px，螺距 34px，线宽 20px => |κ|w > 1 且内外圈法线相交）
    spiral_img = Image.new("L", (w, h), 0)
    sp_draw = ImageDraw.Draw(spiral_img)
    thetas = np.linspace(0.0, 2.3 * math.pi, 220)
    sp_pts = [(240.0 + (14.0 + 5.5 * th) * math.cos(th), 180.0 + (14.0 + 5.5 * th) * math.sin(th)) for th in thetas]
    sp_draw.line(sp_pts, fill=255, width=20, joint="curve")
    spiral_prob = np.zeros((h, w), dtype=np.float32)
    spiral_prob[np.asarray(spiral_img) > 128] = 0.90

    spiral_ribbons = extract_text_ribbons_from_prob_map(spiral_prob, blank_rgb, unclip_ratio=1.6, min_jacobian=0.15)
    assert len(spiral_ribbons) >= 1
    assert spiral_ribbons[0].is_curved is False
    assert spiral_ribbons[0].ribbon_fallback_reason in {"jacobian_singularity", "normal_self_intersection"}
    assert len(spiral_ribbons[0].polygon_px) == 4

    # 3b. 窄颈 Ω 型自交掩码：顶部大圆弧曲率温和（|κ|w < 0.85），但两侧窄颈法线段跨沟相交，独立触发 normal_self_intersection
    omega_img = Image.new("L", (w, h), 0)
    om_draw = ImageDraw.Draw(omega_img)
    # 左侧竖颈 (x=226, y: 295->226) -> 顶部 R=56 大圆弧 (θ: 0.58π -> 2.42π) -> 右侧竖颈 (x=254, y: 226->295)
    # 两颈间距 28px，线宽 18px（半厚 r=9，空气隙 10px 保持不粘连，外扩 1.6x 后 w≈14.4 => 左右法线跨颈相交）
    left_neck = [(226.0, float(y)) for y in np.linspace(295.0, 226.0, 24)]
    bulge_t = np.linspace(0.58 * math.pi, 2.42 * math.pi, 160)
    bulge_pts = [(240.0 + 56.0 * math.cos(th), 172.0 + 56.0 * math.sin(th)) for th in bulge_t]
    right_neck = [(254.0, float(y)) for y in np.linspace(226.0, 295.0, 24)]
    om_draw.line(left_neck + bulge_pts + right_neck, fill=255, width=18, joint="curve")
    omega_prob = np.zeros((h, w), dtype=np.float32)
    omega_prob[np.asarray(omega_img) > 128] = 0.90
    omega_ribbons = extract_text_ribbons_from_prob_map(omega_prob, blank_rgb, unclip_ratio=1.6, min_jacobian=0.15)
    assert len(omega_ribbons) == 1
    assert omega_ribbons[0].is_curved is False
    assert omega_ribbons[0].ribbon_fallback_reason == "normal_self_intersection"

    # 3c. P1-1 反例：2.18π (392°) 缓曲率紧螺距重叠螺旋（R=80->95px，线宽 9px），局部 |κ|w << 0.85 但纵向边界边自交
    lap_w, lap_h = 420, 420
    lap_rgb = np.full((lap_h, lap_w, 3), 255, dtype=np.uint8)
    lap_img = Image.new("L", (lap_w, lap_h), 0)
    lap_th = np.linspace(0.0, 2.18 * math.pi, 360)
    lap_pts = [
        (
            210.0 + (80.0 + 15.0 * th / (2.18 * math.pi)) * math.cos(th),
            210.0 + (80.0 + 15.0 * th / (2.18 * math.pi)) * math.sin(th),
        )
        for th in lap_th
    ]
    ImageDraw.Draw(lap_img).line(lap_pts, fill=255, width=9, joint="curve")
    lap_prob = np.zeros((lap_h, lap_w), dtype=np.float32)
    lap_prob[np.asarray(lap_img) > 128] = 0.92
    lap_ribbons = extract_text_ribbons_from_prob_map(lap_prob, lap_rgb, unclip_ratio=1.6, min_jacobian=0.15)
    assert len(lap_ribbons) == 1
    assert lap_ribbons[0].is_curved is False
    assert lap_ribbons[0].max_kappa_w <= 0.85
    assert lap_ribbons[0].ribbon_fallback_reason == "normal_self_intersection"
    assert len(lap_ribbons[0].polygon_px) == 4
    # 独立校验简单闭合多边形判别器：正常凸四边形通过，8 字交叉退化多边形拒绝
    assert _check_simple_closed_polygon(np.array([[0.0, 0.0], [10.0, 0.0], [10.0, 10.0], [0.0, 10.0]])) is True
    assert _check_simple_closed_polygon(np.array([[0.0, 0.0], [10.0, 10.0], [10.0, 0.0], [0.0, 10.0]])) is False

    # 4. 紧邻双弯行碰撞守卫：两条弯曲掩码仅隔 1px 缝隙，外扩 1.6x 条带侵入邻行 >= 15%，必须拦截回退
    cw, ch = 720, 320
    dual_rgb = np.full((ch, cw, 3), 255, dtype=np.uint8)
    xs_c = np.arange(80, 640)
    y_center_1 = 135.0 - 45.0 * np.sin(math.pi * (xs_c - 80.0) / 560.0)

    def _build_two_curved_lines(vertical_offset: float, half_thick: int) -> np.ndarray:
        pm = np.zeros((ch, cw), dtype=np.float32)
        for xi, yc in zip(xs_c.tolist(), y_center_1.tolist(), strict=True):
            y1_lo = max(0, round(yc) - half_thick)
            y1_hi = min(ch, round(yc) + half_thick + 1)
            pm[y1_lo:y1_hi, xi] = 0.92
            yc2 = yc + vertical_offset
            y2_lo = max(0, round(yc2) - half_thick)
            y2_hi = min(ch, round(yc2) + half_thick + 1)
            pm[y2_lo:y2_hi, xi] = 0.92
        return pm

    # 紧邻反例：half_thick=12（掩码厚 25px），行距 27px（中间仅 2px 缝隙），unclip=1.6 后条带半宽 ~20px 严重侵入邻行
    tight_prob = _build_two_curved_lines(vertical_offset=27.0, half_thick=12)
    tight_ribbons = extract_text_ribbons_from_prob_map(tight_prob, dual_rgb, unclip_ratio=1.6, max_neighbor_contamination=0.15)
    assert len(tight_ribbons) == 2
    assert any(rb.ribbon_fallback_reason == "neighbor_collision" and rb.neighbor_contamination >= 0.15 for rb in tight_ribbons)
    for rb in tight_ribbons:
        if rb.ribbon_fallback_reason == "neighbor_collision":
            assert rb.is_curved is False

    # 对照正例：同样两条弯行拉开安全行距（vertical_offset=64px），两条均通过全部守卫并成功展开
    spaced_prob = _build_two_curved_lines(vertical_offset=64.0, half_thick=12)
    spaced_ribbons = extract_text_ribbons_from_prob_map(spaced_prob, dual_rgb, unclip_ratio=1.6, max_neighbor_contamination=0.15)
    assert len(spaced_ribbons) == 2
    for rb in spaced_ribbons:
        assert rb.is_curved is True
        assert rb.ribbon_fallback_reason is None
        assert rb.neighbor_contamination < 0.01


def test_pr38_ac04_real_ppocrv6_curved_arc_and_sine_ribbon_end_to_end() -> None:
    """PR38-AC04: 真实 PP-OCRv6_det/rec ONNX 端到端验证圆弧与正弦弯曲行展开准确率显著优于外接框且多边形贴合笔画。"""
    det_sess, rec_sess, chars = _load_real_ppocrv6_sessions()

    cases = [
        ("circular_arc", "合同编号 HT-2027-0891 弧长条带展开测试", _render_arc_curved_text("合同编号 HT-2027-0891 弧长条带展开测试", radius=400.0)),
        ("sine_wave", "DOC-2027-PR38 弯曲纸面检索证据验证", _render_sine_curved_text("DOC-2027-PR38 弯曲纸面检索证据验证", amplitude=85.0)),
    ]

    for case_name, expected_text, curved_rgb in cases:
        orig_h, orig_w = curved_rgb.shape[:2]
        prob_map, sx, sy = run_dbnet_probability_map(det_sess, curved_rgb)
        ribbons = extract_text_ribbons_from_prob_map(prob_map, curved_rgb, scale_x=sx, scale_y=sy)
        assert ribbons, f"{case_name} 未检测到文本条带"

        # 取面积/长度最大的主弯曲文本行
        curved_ribbons = [rb for rb in ribbons if rb.is_curved]
        assert curved_ribbons, f"{case_name} 未触发弯曲弧长展开: {[(r.curvature_ratio, r.ribbon_fallback_reason) for r in ribbons]}"
        main_rb = max(curved_ribbons, key=lambda r: r.crop_rgb.shape[1])

        assert main_rb.ribbon_fallback_reason is None
        assert main_rb.crop_rgb.shape[0] == 48
        assert 32 <= main_rb.crop_rgb.shape[1] <= 1024
        assert main_rb.crop_rgb.shape[2] == 3
        assert main_rb.max_kappa_w <= 0.85
        assert main_rb.neighbor_contamination < 0.15

        # 1. 弧长条带送入真实 PP-OCRv6_rec_small.onnx 动态宽度 [1, 3, 48, W_dyn] 推理
        ribbon_text, ribbon_conf, tensor_shape = _run_real_ppocrv6_rec(rec_sess, chars, main_rb.crop_rgb)
        assert tensor_shape == (1, 3, 48, main_rb.crop_rgb.shape[1])
        assert math.isfinite(ribbon_conf)
        assert ribbon_conf >= 0.85
        ribbon_acc = _char_accuracy(ribbon_text, expected_text)

        # 2. 对照：标准水平外接框裁剪送入同一 PP-OCRv6_rec_small.onnx
        bx0 = max(0, math.floor(main_rb.bbox_px[0]))
        by0 = max(0, math.floor(main_rb.bbox_px[1]))
        bx1 = min(orig_w, math.ceil(main_rb.bbox_px[2]))
        by1 = min(orig_h, math.ceil(main_rb.bbox_px[3]))
        bbox_crop = curved_rgb[by0:by1, bx0:bx1]
        bbox_text, _bbox_conf, _ = _run_real_ppocrv6_rec(rec_sess, chars, bbox_crop)
        bbox_acc = _char_accuracy(bbox_text, expected_text)

        assert ribbon_acc >= 0.90, f"{case_name} 弧长条带准确率不足: acc={ribbon_acc:.3f}, got={ribbon_text!r}"
        assert ribbon_acc > bbox_acc + 0.15, (
            f"{case_name} 弧长展开未显著优于水平外接框: ribbon=({ribbon_text!r}, {ribbon_acc:.3f}) vs bbox=({bbox_text!r}, {bbox_acc:.3f})"
        )

        # 3. 密集逆映射 polygon 精确贴合原图弯曲笔画，且比外接矩形紧凑
        assert len(main_rb.polygon_px) >= 24
        assert len(main_rb.polygon_1000) == len(main_rb.polygon_px)
        assert all(0 <= pt[0] <= 1000 and 0 <= pt[1] <= 1000 for pt in main_rb.polygon_1000)
        poly_mask = _rasterize_polygon_mask(main_rb.polygon_px, orig_w, orig_h)
        ink_mask = curved_rgb.mean(axis=2) < 180.0
        ink_recall = float(np.sum(ink_mask & poly_mask)) / float(max(int(np.sum(ink_mask)), 1))
        bbox_area = float(max(bx1 - bx0, 1) * max(by1 - by0, 1))
        poly_area_ratio = float(np.sum(poly_mask)) / bbox_area
        assert ink_recall >= 0.85, f"{case_name} 密集多边形未充分覆盖弯曲笔画: recall={ink_recall:.3f}"
        assert poly_area_ratio < 0.70, f"{case_name} 多边形未紧贴弯曲轮廓: area_ratio={poly_area_ratio:.3f}"


def test_pr38_audit_p1_pixel_center_orientation_and_linear_complexity() -> None:
    """独立审计 P1-2/P1-3/P1-4 回归：像素中心对齐、上倾 -59°/马蹄拱形正向展开与 1024² 碎点线性耗时。"""
    # 1. P1-2: 10x10 图像像素中心精确采样 (5.5, 5.5)、(9.5, 5.5)、(5.5, 9.5) 无 -0.5 偏移且右/下边缘不抹白
    grid = np.zeros((10, 10, 3), dtype=np.float32)
    for gy in range(10):
        for gx in range(10):
            grid[gy, gx] = [gx * 20.0 + 10.0, gy * 20.0 + 10.0, (gx + gy) * 10.0]
    sx = np.array([[5.5, 9.5, 5.5, 0.5, -0.1, 10.1]])
    sy = np.array([[5.5, 5.5, 9.5, 0.5, 5.5, 5.5]])
    sampled = _bilinear_sample_rgb(grid, sx, sy, fill_value=255.0)[0]
    assert np.array_equal(sampled[0], grid[5, 5].astype(np.uint8))
    assert np.array_equal(sampled[1], grid[5, 9].astype(np.uint8))
    assert np.array_equal(sampled[2], grid[9, 5].astype(np.uint8))
    assert np.array_equal(sampled[3], grid[0, 0].astype(np.uint8))
    assert np.array_equal(sampled[4], np.array([255, 255, 255], dtype=np.uint8))
    assert np.array_equal(sampled[5], np.array([255, 255, 255], dtype=np.uint8))

    # 2. P1-3a: 马蹄拱形测地中心线方向对齐（左红右蓝，严禁 180° 倒置）
    hw, hh = 420, 340
    h_rgb = np.full((hh, hw, 3), 255, dtype=np.uint8)
    h_img = Image.new("L", (hw, hh), 0)
    ht = np.linspace(math.pi * 1.15, -math.pi * 0.15, 200)
    h_pts = [(210.0 + 110.0 * math.cos(th), 210.0 - 110.0 * math.sin(th)) for th in ht]
    ImageDraw.Draw(h_img).line(h_pts, fill=255, width=16, joint="curve")
    h_rgb[195:275, 65:145] = [230, 20, 20]
    h_rgb[195:275, 275:355] = [20, 20, 230]
    h_pm = np.where(np.asarray(h_img) > 128, 0.92, 0.0).astype(np.float32)
    h_rbs = extract_text_ribbons_from_prob_map(h_pm, h_rgb, unclip_ratio=1.6)
    assert len(h_rbs) == 1
    assert h_rbs[0].is_curved is True
    left_rgb = h_rbs[0].crop_rgb[:, :24].mean(axis=(0, 1))
    right_rgb = h_rbs[0].crop_rgb[:, -24:].mean(axis=(0, 1))
    assert float(left_rgb[0]) > 180.0
    assert float(left_rgb[2]) < 60.0
    assert float(right_rgb[2]) > 180.0
    assert float(right_rgb[0]) < 60.0

    # 3. P1-3b: 真实 PP-OCRv6 验证上倾 -59° 文本行与 210° 马蹄拱形印章文字正向可读
    det_sess, rec_sess, chars = _load_real_ppocrv6_sessions()

    font = _load_cjk_font(34)
    tilt_expected = "HT-2027-5901 上倾测试"
    tilt_base = Image.new("RGB", (620, 620), (255, 255, 255))
    ImageDraw.Draw(tilt_base).text((120, 290), tilt_expected, fill=(15, 15, 15), font=font)
    tilt_rgb = np.asarray(tilt_base.rotate(59.0, resample=Image.Resampling.BICUBIC, fillcolor=(255, 255, 255)), dtype=np.uint8)
    pm_t, sxt, syt = run_dbnet_probability_map(det_sess, tilt_rgb)
    tilt_rbs = extract_text_ribbons_from_prob_map(pm_t, tilt_rgb, scale_x=sxt, scale_y=syt)
    assert len(tilt_rbs) == 1
    tilt_txt, tilt_conf, _ = _run_real_ppocrv6_rec(rec_sess, chars, tilt_rbs[0].crop_rgb)
    assert tilt_conf >= 0.90
    assert _char_accuracy(tilt_txt, tilt_expected) >= 0.95

    # 210° 马蹄拱形测地路径（触发 multi_branch + 方向对齐）真实 PP-OCRv6_rec 正向识别
    hs_expected = "企业知识库文档系统专用核验印章 2027-0881 存档"
    hs_w, hs_h, hs_r, hs_apex = 820, 640, 245.0, 90.0
    hs_rgb = _render_arc_curved_text(hs_expected, width=hs_w, height=hs_h, radius=hs_r, apex_y=hs_apex, font_size=28)
    hs_pm_img = Image.new("L", (hs_w, hs_h), 0)
    hs_thetas = np.linspace(-math.radians(105.0), math.radians(105.0), 300)
    hs_cx, hs_cy = hs_w / 2.0, hs_apex + hs_r
    hs_arc_pts = [(hs_cx + hs_r * math.sin(th), hs_cy - hs_r * math.cos(th)) for th in hs_thetas]
    ImageDraw.Draw(hs_pm_img).line(hs_arc_pts, fill=255, width=22, joint="curve")
    hs_pm = np.where(np.asarray(hs_pm_img) > 128, 0.92, 0.0).astype(np.float32)
    hs_rbs = extract_text_ribbons_from_prob_map(hs_pm, hs_rgb, unclip_ratio=1.6)
    assert len(hs_rbs) == 1
    assert hs_rbs[0].is_curved is True
    hs_txt, hs_conf, _ = _run_real_ppocrv6_rec(rec_sess, chars, hs_rbs[0].crop_rgb)
    assert hs_conf >= 0.90
    assert _char_accuracy(hs_txt, hs_expected) >= 0.95

    # 印章圆弧（R=300）经真实 PP-OCRv6_det + 弧长展开 + PP-OCRv6_rec 端到端正向可读
    stamp_expected = "企业知识库专用印章 2027-088"
    stamp_rgb = _render_arc_curved_text(stamp_expected, width=820, height=480, radius=300.0, apex_y=90.0, font_size=32)
    pm_s, sxs, sys_s = run_dbnet_probability_map(det_sess, stamp_rgb)
    stamp_rbs = extract_text_ribbons_from_prob_map(pm_s, stamp_rgb, scale_x=sxs, scale_y=sys_s)
    assert len(stamp_rbs) == 1
    assert stamp_rbs[0].is_curved is True
    stamp_txt, stamp_conf, _ = _run_real_ppocrv6_rec(rec_sess, chars, stamp_rbs[0].crop_rgb)
    assert stamp_conf >= 0.90
    assert _char_accuracy(stamp_txt, stamp_expected) >= 0.95

    # 4. P1-4: 统一连通域与 O(HW) 单遍过滤性能回归：1024x1024 含 600 个噪声碎点 + 2 条有效行，耗时 < 200ms
    perf_pm = np.zeros((1024, 1024), dtype=np.float32)
    perf_rgb = np.full((1024, 1024, 3), 255, dtype=np.uint8)
    for idx in range(600):
        ry = 20 + (idx // 30) * 44
        rx = 20 + (idx % 30) * 32
        perf_pm[ry : ry + 3, rx : rx + 3] = 0.85  # 面积 9 < min_component_area=12
    perf_pm[940:960, 100:520] = 0.92
    perf_pm[980:1000, 100:520] = 0.92

    labels, num_raw = label_connected_components_8(perf_pm >= 0.3)
    assert num_raw == 602
    assert labels.shape == (1024, 1024)

    t0 = time.perf_counter()
    perf_rbs = extract_text_ribbons_from_prob_map(perf_pm, perf_rgb)
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    assert len(perf_rbs) == 2
    assert elapsed_ms < 200.0, f"1024x1024 碎点图过滤耗时超限: {elapsed_ms:.1f}ms >= 200ms"
