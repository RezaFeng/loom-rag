# -*- coding: utf-8 -*-
# @Time    : 2027-01-01 06:46:00
# @Author  : yangyuexiong
# @File    : test_pr27_local_ocr.py
"""PR27 默认开启纯 CPU RapidOCR 本地兜底、严格 GPU 互斥、离线快速失败与健康检查验收测试。"""

from __future__ import annotations

import asyncio
import io
import os
import threading
import time
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pypdfium2 as pdfium
import pytest
from PIL import Image, ImageDraw, ImageFont

from app.core.config import BaseConfig
from app.core.custom_exception import CustomException
from app.core.enums import BBoxPrecision, CircuitCompartment, CircuitState, ServiceStatus, VisionProviderKind
from app.documents.precheck import precheck_upload
from app.integrations import local_ocr
from app.integrations.local_ocr import (
    REQUIRED_LOCAL_OCR_MODELS,
    LocalOcrLine,
    LocalOcrResult,
    _assemble_structured_blocks_and_lines,
    _UprightOcrLine,
    build_rapidocr_params,
    clear_local_ocr_engine_cache,
    get_local_ocr_engine,
    resolve_local_ocr_model_dir,
    run_local_ocr,
)
from app.integrations.qos import QoSGovernor
from app.integrations.storage import RustFSClient
from app.integrations.vision_spi import (
    LocalRapidOCRProvider,
    MinerUProvider,
    PaddleOCRProvider,
    QwenVlmFallbackProvider,
    VisionPageCache,
    VisionProviderError,
    VisionProviderRegistry,
    VisionProviderUnavailableError,
    VisionRoutingState,
    provider_compartment,
)
from app.schemas.system import ComponentHealthOut
from app.services.document_service import submit_document
from app.services.health_service import _evaluate_vision
from app.utils.image_ops import estimate_pil_skew_angle, probe_pil_skew_geometry
from app.utils.reading_order import OrderableBlock, sort_blocks_topological_reading_order

_CJK_FONT_CANDIDATES: tuple[str, ...] = (
    "/usr/share/fonts/truetype/wqy/wqy-zenhei.ttc",
    "/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc",
    "/usr/share/fonts/opentype/noto/NotoSansCJK-Bold.ttc",
)


def _load_cjk_font(size: int = 34) -> ImageFont.FreeTypeFont | ImageFont.ImageFont:
    """加载系统已安装的中文字体以渲染真实扫描样本。"""
    for candidate in _CJK_FONT_CANDIDATES:
        if Path(candidate).is_file():
            return ImageFont.truetype(candidate, size=size)
    return ImageFont.load_default()


def _render_chinese_scan_png(
    lines: list[str],
    *,
    with_red_seal: bool = False,
    rotate_deg: float = 0.0,
) -> bytes:
    """渲染包含中文印刷文本的合成扫描 PNG（可选红章叠印与页面歪斜）。"""
    width, height = 1000, max(260, 120 + len(lines) * 80)
    img = Image.new("RGB", (width, height), (255, 255, 255))
    draw = ImageDraw.Draw(img)
    font = _load_cjk_font(34)
    for idx, text in enumerate(lines):
        draw.text((60, 50 + idx * 78), text, fill=(15, 15, 15), font=font)
    if with_red_seal:
        # 在文本右侧压盖高饱和红色印章圆环
        draw.ellipse((460, 35, 620, 195), outline=(215, 28, 28), width=8)
        draw.ellipse((478, 53, 602, 177), outline=(215, 28, 28), width=3)
    if abs(rotate_deg) > 0.01:
        img = img.rotate(rotate_deg, resample=Image.Resampling.BICUBIC, expand=True, fillcolor=(255, 255, 255))
    buf = io.BytesIO()
    img.save(buf, format="PNG")
    return buf.getvalue()


def _wrap_png_as_scanned_pdf(png_bytes: bytes) -> bytes:
    """将 PNG 光栅图封装为无文本层的合法纯扫描 PDF。"""
    with Image.open(io.BytesIO(png_bytes)) as img:
        rgb = img.convert("RGB")
        buf = io.BytesIO()
        rgb.save(buf, format="PDF", resolution=150.0)
        return buf.getvalue()


def _render_pdf_page_png(pdf_bytes: bytes, page_no: int) -> bytes | None:
    """使用 pypdfium2 将指定 PDF 页渲染为 PNG 字节流。"""
    doc = pdfium.PdfDocument(pdf_bytes)
    try:
        idx = page_no - 1
        if idx < 0 or idx >= len(doc):
            return None
        page = doc[idx]
        bitmap = page.render(scale=2.0)
        pil_img = bitmap.to_pil()
        buf = io.BytesIO()
        pil_img.save(buf, format="PNG")
        return buf.getvalue()
    finally:
        doc.close()


def _order_lines_via_topological_sorter(lines: list[LocalOcrLine]) -> list[LocalOcrLine]:
    """通过 PR39 正式拓扑阅读序入口对 LocalOcrLine 列表排序。"""
    nodes = [OrderableBlock(block_id=f"line_{idx}", bbox=(ln.bbox[0], ln.bbox[1], ln.bbox[2], ln.bbox[3])) for idx, ln in enumerate(lines)]
    ordered, _ = sort_blocks_topological_reading_order(nodes)
    by_id = {f"line_{idx}": ln for idx, ln in enumerate(lines)}
    return [by_id[nd.block_id] for nd in ordered]


def _make_sample_ocr_result(text: str = "样本内容") -> LocalOcrResult:
    """构造用于替身测试的最小合法 LocalOcrResult。"""
    return LocalOcrResult(
        lines=(
            LocalOcrLine(
                text=text,
                bbox=[50, 100, 450, 160],
                polygon=[[50, 100], [450, 100], [450, 160], [50, 160]],
                confidence=0.96,
            ),
        ),
        confidence=0.96,
        image_size=(1000, 600),
    )


def test_pr27_ac02_default_local_ocr_real_chinese_image_pdf_and_cache(tmp_path: Path) -> None:
    """PR27-AC02: 默认 BaseConfig 无远端 URL 时走真实 RapidOCR CPU 识别中文扫描页/图片并命中 SHA-256 缓存。"""
    cfg = BaseConfig(ENV="test")
    assert cfg.VISION_LOCAL_OCR_ENABLED is True
    assert cfg.configured_vision_providers() == ["local_ocr"]

    storage = RustFSClient(endpoint_url="", enabled=False, local_dir=str(tmp_path / "storage"))
    registry = VisionProviderRegistry.from_settings(cfg, storage=storage)
    assert registry.state == VisionRoutingState.LOCAL_CPU_OCR
    assert registry.is_available() is True
    assert registry.list_kinds() == [VisionProviderKind.LOCAL_OCR]

    png_bytes = _render_chinese_scan_png(["企业知识库检索系统", "合同编号 2027-001 验收报告"])
    # 默认配置下 precheck_upload 不再返回 42201
    assert (
        precheck_upload(
            raw_bytes=png_bytes,
            mime_type="image/png",
            max_upload_bytes=10 * 1024 * 1024,
            vision_providers=cfg.configured_vision_providers(),
            filename="scan.png",
        )
        == []
    )

    first = asyncio.run(registry.parse_page_with_fallback(png_bytes, page_no=1, mime_type="image/png", use_cache=True))
    assert first.provider_kind == VisionProviderKind.LOCAL_OCR
    assert first.bbox_precision == BBoxPrecision.EXACT_ELEMENT
    assert first.degraded is False
    assert first.cached is False
    assert first.blocks
    joined_text = first.plain_text()
    assert "企业知识库" in joined_text
    assert "2027-001" in joined_text
    assert "\ufffd" not in joined_text
    for blk in first.blocks:
        assert blk.bbox is not None
        assert len(blk.bbox) == 4
        assert all(0 <= v <= 1000 for v in blk.bbox)
        assert blk.polygon is not None
        assert len(blk.polygon) == 4
        assert all(0 <= pt[0] <= 1000 and 0 <= pt[1] <= 1000 for pt in blk.polygon)

    # 二次调用同一图像命中 SHA-256 缓存，不重复触发本地推理
    with patch("app.integrations.vision_spi.run_local_ocr", side_effect=AssertionError("cache miss unexpected")):
        second = asyncio.run(registry.parse_page_with_fallback(png_bytes, page_no=1, mime_type="image/png", use_cache=True))
    assert second.cached is True
    assert second.plain_text() == joined_text

    # 验证 parse_pdf_batch_with_fallback 经逐页渲染路径处理纯扫描 PDF
    scanned_pdf = _wrap_png_as_scanned_pdf(png_bytes)
    assert (
        precheck_upload(
            raw_bytes=scanned_pdf,
            mime_type="application/pdf",
            max_upload_bytes=10 * 1024 * 1024,
            vision_providers=cfg.configured_vision_providers(),
            filename="scan.pdf",
        )
        == []
    )
    pdf_results = asyncio.run(
        registry.parse_pdf_batch_with_fallback(
            scanned_pdf,
            page_nos=[1],
            slice_fn=lambda data, _s, _e: data,
            render_page_fn=_render_pdf_page_png,
            use_cache=True,
        ),
    )
    assert 1 in pdf_results
    assert pdf_results[1].provider_kind == VisionProviderKind.LOCAL_OCR
    assert "企业知识库" in pdf_results[1].plain_text()


def test_pr27_ac02_red_seal_fading_deskew_and_reading_order() -> None:
    """PR27-AC02: 去红章预处理、投影方差纠偏与双栏阅读序排序生效，且 parse_page_with_fallback 透传标志。"""
    # 1. 红章淡化 + 真实 OCR
    sealed_png = _render_chinese_scan_png(["甲方签章确认条款", "金额合计 98500 元"], with_red_seal=True)
    sealed_res = run_local_ocr(sealed_png, fade_red_seal=True, offline_strict=True)
    assert sealed_res.red_seal_faded is True
    assert any("甲方签章" in ln.text or "98500" in ln.text for ln in sealed_res.lines)

    # 2. 歪斜检测与旋正（先将水平文字顺时针旋转 -4°，经统一探针估角与 run_local_ocr 内存内旋正识别）
    tilted_png = _render_chinese_scan_png(["第一行测试文本用于歪斜检测", "第二行测试文本用于歪斜检测", "第三行测试文本用于歪斜检测"], rotate_deg=-4.0)
    with Image.open(io.BytesIO(tilted_png)) as tilted_img:
        skew_probe = probe_pil_skew_geometry(tilted_img)
        assert skew_probe.needs_deskew is True
        assert abs(skew_probe.angle_deg) >= 0.8
        fixed_img = tilted_img.convert("RGB").rotate(
            -skew_probe.angle_deg,
            resample=Image.Resampling.BICUBIC,
            expand=True,
            fillcolor=(255, 255, 255),
        )
        residual_probe = probe_pil_skew_geometry(fixed_img)
    assert abs(residual_probe.angle_deg) < abs(skew_probe.angle_deg)
    deskew_ocr = run_local_ocr(tilted_png, needs_deskew=True, offline_strict=True)
    assert abs(deskew_ocr.skew_angle_deg) >= 0.8
    assert any("歪斜检测" in ln.text for ln in deskew_ocr.lines)

    # 3. parse_page_with_fallback 对 LOCAL_OCR 透传 fade_red_seal / has_red_seal / needs_deskew
    seen_flags: list[dict[str, bool]] = []

    def _spy_runner(_img: bytes, *, fade_red_seal: bool = False, has_red_seal: bool = False, needs_deskew: bool = False) -> LocalOcrResult:
        seen_flags.append({"fade_red_seal": fade_red_seal, "has_red_seal": has_red_seal, "needs_deskew": needs_deskew})
        return _make_sample_ocr_result("已处理")

    registry = VisionProviderRegistry([LocalRapidOCRProvider(ocr_runner=_spy_runner)])
    asyncio.run(
        registry.parse_page_with_fallback(
            b"fake-img",
            page_no=1,
            use_cache=False,
            fade_red_seal=True,
            has_red_seal=True,
            needs_deskew=True,
        ),
    )
    assert seen_flags == [{"fade_red_seal": True, "has_red_seal": True, "needs_deskew": True}]

    # 4. 双栏阅读序 + 重复全宽标题行不丢失
    title_top_a = LocalOcrLine("页眉", [100, 10, 900, 40], [[100, 10], [900, 10], [900, 40], [100, 40]], 0.99)
    title_top_b = LocalOcrLine("页眉", [100, 45, 900, 75], [[100, 45], [900, 45], [900, 75], [100, 75]], 0.99)
    left_1 = LocalOcrLine("左一", [60, 120, 420, 160], [[60, 120], [420, 120], [420, 160], [60, 160]], 0.98)
    left_2 = LocalOcrLine("左二", [60, 200, 420, 240], [[60, 200], [420, 200], [420, 240], [60, 240]], 0.98)
    right_1 = LocalOcrLine("右一", [560, 120, 920, 160], [[560, 120], [920, 120], [920, 160], [560, 160]], 0.98)
    right_2 = LocalOcrLine("右二", [560, 200, 920, 240], [[560, 200], [920, 200], [920, 240], [560, 240]], 0.98)
    footer = LocalOcrLine("页脚", [100, 900, 900, 940], [[100, 900], [900, 900], [900, 940], [100, 940]], 0.99)
    ordered = _order_lines_via_topological_sorter([footer, right_2, left_2, title_top_b, right_1, left_1, title_top_a])
    assert [ln.text for ln in ordered] == ["页眉", "页眉", "左一", "左二", "右一", "右二", "页脚"]


def test_pr27_ac03_disable_local_ocr_restores_no_vision_and_422_refusals() -> None:
    """PR27-AC03: VISION_LOCAL_OCR_ENABLED=False 且无远端配置时恢复 NO_VISION 与 42201/42205 拒收契约。"""
    cfg = BaseConfig(ENV="test", VISION_LOCAL_OCR_ENABLED=False)
    assert cfg.configured_vision_providers() == []
    registry = VisionProviderRegistry.from_settings(cfg)
    assert registry.state == VisionRoutingState.NO_VISION
    assert registry.is_available() is False

    png_bytes = _render_chinese_scan_png(["无视觉拒收测试"])
    scanned_pdf = _wrap_png_as_scanned_pdf(png_bytes)

    with pytest.raises(CustomException) as exc_spi:
        asyncio.run(registry.parse_page_with_fallback(png_bytes, page_no=1, use_cache=False))
    assert exc_spi.value.status_code == 422
    assert exc_spi.value.custom_code == 42201

    with pytest.raises(CustomException) as exc_scan:
        precheck_upload(
            raw_bytes=scanned_pdf,
            mime_type="application/pdf",
            max_upload_bytes=10 * 1024 * 1024,
            vision_providers=cfg.configured_vision_providers(),
            filename="scan.pdf",
        )
    assert exc_scan.value.status_code == 422
    assert exc_scan.value.custom_code == 42201

    # 显式通过 KB_VISION_PROVIDERS 指定 local_ocr 时即使开关为 False 也允许启用
    cfg_explicit = BaseConfig(ENV="test", VISION_LOCAL_OCR_ENABLED=False, KB_VISION_PROVIDERS=["local_ocr"])
    assert cfg_explicit.configured_vision_providers() == ["local_ocr"]
    assert VisionProviderRegistry.from_settings(cfg_explicit).state == VisionRoutingState.LOCAL_CPU_OCR


def test_pr27_ac03_strict_gpu_exclusivity_and_no_fallback_on_remote_500() -> None:
    """PR27-AC03: 任意远端 GPU 视觉配置存在时严格排除 local_ocr，远端 500 直接上抛 502 禁止静默回退。"""
    remote_cases = [
        BaseConfig(ENV="test", VISION_PADDLEOCR_BASE_URL="http://paddle.internal:8000", VISION_LOCAL_OCR_ENABLED=True),
        BaseConfig(ENV="test", VISION_MINERU_BASE_URL="http://mineru.internal:8000", VISION_LOCAL_OCR_ENABLED=True),
        BaseConfig(ENV="test", VISION_QWEN_VLM_BASE_URL="http://qwen.internal:8000", VISION_LOCAL_OCR_ENABLED=True),
        BaseConfig(ENV="test", KB_VISION_PROVIDERS=["paddleocr", "local_ocr"], VISION_LOCAL_OCR_ENABLED=True),
        BaseConfig(ENV="test", KB_VISION_PROVIDERS=["mineru"], VISION_LOCAL_OCR_ENABLED=True),
        BaseConfig(ENV="test", KB_VISION_PROVIDERS=["qwen_vlm"], VISION_LOCAL_OCR_ENABLED=True),
    ]
    for cfg in remote_cases:
        assert "local_ocr" not in cfg.configured_vision_providers()
        reg = VisionProviderRegistry.from_settings(cfg)
        assert VisionProviderKind.LOCAL_OCR not in reg.list_kinds()
        assert reg.state != VisionRoutingState.LOCAL_CPU_OCR

    # 手工同时注入远端与 local_ocr 时，路由链仍严格排除 local_ocr，且远端 500 上抛 502 不触碰 local_ocr
    local_calls = 0

    def _forbidden_local_runner(_img: bytes, **_kwargs: Any) -> LocalOcrResult:
        nonlocal local_calls
        local_calls += 1
        return _make_sample_ocr_result("forbidden")

    def _failing_remote(_payload: dict[str, Any]) -> dict[str, Any]:
        err = RuntimeError("HTTP 500 Internal Server Error")
        err.status_code = 500  # type: ignore[attr-defined]
        raise err

    paddle = PaddleOCRProvider(base_url="http://paddle.internal", transport=_failing_remote)
    mineru = MinerUProvider(base_url="http://mineru.internal")
    qwen = QwenVlmFallbackProvider(base_url="http://qwen.internal")
    local = LocalRapidOCRProvider(ocr_runner=_forbidden_local_runner)

    for remote in (paddle, mineru, qwen):
        dual = VisionProviderRegistry([remote, local])
        assert dual.state == VisionRoutingState.SINGLE_OCR
        assert all(p.kind != VisionProviderKind.LOCAL_OCR for p in dual._resolve_chain(prefer_layout=False))
        assert all(p.kind != VisionProviderKind.LOCAL_OCR for p in dual._resolve_chain(prefer_layout=True))
        for pref in (None, "paddleocr", "mineru", "qwen_vlm"):
            assert all(p.kind != VisionProviderKind.LOCAL_OCR for p in dual._resolve_element_chain(pref))

    paddle_local = VisionProviderRegistry([paddle, local])
    with pytest.raises(CustomException) as exc_page:
        asyncio.run(paddle_local.parse_page_with_fallback(b"fake-png", page_no=1, use_cache=False))
    assert exc_page.value.status_code == 502
    assert exc_page.value.custom_code == 50201
    assert local_calls == 0

    with pytest.raises(CustomException) as exc_elem:
        asyncio.run(paddle_local.parse_element_with_fallback(b"fake-crop", page_no=1, use_cache=False))
    assert exc_elem.value.status_code == 502
    assert exc_elem.value.custom_code == 50201
    assert local_calls == 0


def test_pr27_ac04_threads_singleton_concurrency_compartment_offline_and_health(tmp_path: Path) -> None:
    """PR27-AC04: ONNX 线程/无 arena、单例缓存、跨事件循环并发限流、独立熔断舱、离线快速失败与健康检查独立 OK。"""
    # 1. 不新增 VISION_LOCAL_OCR_MAX_PAGES_PER_DOC，复用既有 MODEL_VISION_MAX_PAGES_PER_DOC
    cfg = BaseConfig(ENV="test", MODEL_GATEWAY_BASE_URL="", KB_STRICT_INTEGRATION=True)
    assert not hasattr(cfg, "VISION_LOCAL_OCR_MAX_PAGES_PER_DOC")
    assert cfg.MODEL_VISION_MAX_PAGES_PER_DOC == 500

    # 2. ONNX 参数严格禁用内存 arena 与非 ONNX 后端，并封顶线程数至 cpu_count
    model_dir = local_ocr.default_rapidocr_model_dir()
    params = build_rapidocr_params(model_dir, intra_threads=3, inter_threads=2)
    cpu_cap = max(1, os.cpu_count() or 1)
    clamped_params = build_rapidocr_params(model_dir, intra_threads=999, inter_threads=999)
    assert clamped_params["EngineConfig.onnxruntime.intra_op_num_threads"] == cpu_cap
    assert clamped_params["EngineConfig.onnxruntime.inter_op_num_threads"] == cpu_cap
    assert params["EngineConfig.onnxruntime.intra_op_num_threads"] == min(3, cpu_cap)
    assert params["EngineConfig.onnxruntime.inter_op_num_threads"] == min(2, cpu_cap)
    assert params["EngineConfig.onnxruntime.enable_cpu_mem_arena"] is False
    assert params["Det.engine_type"].value == "onnxruntime"
    assert params["Cls.engine_type"].value == "onnxruntime"
    assert params["Rec.engine_type"].value == "onnxruntime"
    assert params["Det.ocr_version"].value == "PP-OCRv6"
    assert params["Det.model_type"].value == "small"
    assert params["Rec.ocr_version"].value == "PP-OCRv6"
    assert params["Rec.model_type"].value == "small"
    assert "openvino" not in str(params).lower()

    # 3. 进程内单例缓存按 (resolved_model_dir, clamped_intra, clamped_inter) 区分
    clear_local_ocr_engine_cache()
    created: list[dict[str, Any]] = []

    def _fake_rapidocr(*, params: dict[str, Any]) -> object:
        created.append(params)
        return object()

    with patch("app.integrations.local_ocr.RapidOCR", side_effect=_fake_rapidocr):
        e1 = get_local_ocr_engine(model_dir=str(model_dir), intra_threads=2, inter_threads=1, offline_strict=True)
        e2 = get_local_ocr_engine(model_dir=str(model_dir), intra_threads=2, inter_threads=1, offline_strict=True)
        e3 = get_local_ocr_engine(model_dir=str(model_dir), intra_threads=1, inter_threads=1, offline_strict=True)
        e4 = get_local_ocr_engine(model_dir=str(model_dir), intra_threads=999, inter_threads=1, offline_strict=True)
        e5 = get_local_ocr_engine(model_dir=str(model_dir), intra_threads=cpu_cap, inter_threads=1, offline_strict=True)
    assert e1 is e2
    assert e1 is not e3
    assert e4 is e5
    assert len(created) == 3
    clear_local_ocr_engine_cache()

    # 4. BoundedSemaphore 并发上限与跨事件循环复用安全
    active = 0
    peak = 0
    guard = threading.Lock()

    def _slow_runner(_img: bytes, **_kwargs: Any) -> LocalOcrResult:
        nonlocal active, peak
        with guard:
            active += 1
            peak = max(peak, active)
        try:
            time.sleep(0.05)
            return _make_sample_ocr_result("ok")
        finally:
            with guard:
                active -= 1

    provider = LocalRapidOCRProvider(max_concurrency=1, ocr_runner=_slow_runner)

    async def _run_batch() -> None:
        await asyncio.gather(*(provider.parse_page(b"img", page_no=idx + 1) for idx in range(3)))

    asyncio.run(_run_batch())
    asyncio.run(provider.parse_page(b"img", page_no=1))  # 第二事件循环无跨 loop 异常
    assert peak == 1

    # 5. 独立熔断隔离舱
    assert provider_compartment(VisionProviderKind.LOCAL_OCR) == CircuitCompartment.VISION_LOCAL_OCR
    governor = QoSGovernor.from_settings(BaseConfig(ENV="test", QOS_CIRCUIT_FAILURE_THRESHOLD=2))
    governor.circuit_breaker.record_failure(CircuitCompartment.VISION_PADDLEOCR)
    governor.circuit_breaker.record_failure(CircuitCompartment.VISION_PADDLEOCR)
    assert governor.circuit_breaker.get_state(CircuitCompartment.VISION_PADDLEOCR) == CircuitState.OPEN
    assert governor.circuit_breaker.get_state(CircuitCompartment.VISION_LOCAL_OCR) == CircuitState.CLOSED

    # 6. KB_OFFLINE_STRICT=True 缺失模型目录/文件时快速失败且不构造 RapidOCR
    missing_dir = tmp_path / "missing_models"
    empty_dir = tmp_path / "empty_models"
    empty_dir.mkdir()
    with patch("app.integrations.local_ocr.RapidOCR", side_effect=AssertionError("must not download/init")):
        with pytest.raises(FileNotFoundError):
            resolve_local_ocr_model_dir(str(missing_dir), offline_strict=True)
        with pytest.raises(FileNotFoundError) as missing_exc:
            resolve_local_ocr_model_dir(str(empty_dir), offline_strict=True)
        for name in REQUIRED_LOCAL_OCR_MODELS:
            assert name in str(missing_exc.value)

        offline_provider = LocalRapidOCRProvider(model_dir=str(empty_dir), offline_strict=True)
        with pytest.raises(VisionProviderUnavailableError):
            asyncio.run(offline_provider.parse_page(_render_chinese_scan_png(["离线测试"]), page_no=1))

    # 7. 无 MODEL_GATEWAY_BASE_URL 且网关降级时，_evaluate_vision() 仍返回 OK/enabled=True/detail="local_ocr"
    degraded_gw = ComponentHealthOut(
        status=ServiceStatus.DEGRADED,
        enabled=False,
        required=False,
        detail="未配置网关地址",
        impacted_capabilities=[],
    )
    health_ok = _evaluate_vision(cfg, degraded_gw)
    assert health_ok.status == ServiceStatus.OK
    assert health_ok.enabled is True
    assert health_ok.detail == "local_ocr"
    assert health_ok.impacted_capabilities == []

    # Repro A10: 模型目录不存在或离线缺失模型文件时，健康检查必须返回 DEGRADED
    cfg_bad_dir = BaseConfig(ENV="test", VISION_LOCAL_OCR_MODEL_DIR="/nonexistent/dir", KB_OFFLINE_STRICT=True)
    health_bad_dir = _evaluate_vision(cfg_bad_dir, degraded_gw)
    assert health_bad_dir.status == ServiceStatus.DEGRADED
    assert health_bad_dir.enabled is True
    assert "local_ocr" in health_bad_dir.detail
    assert health_bad_dir.impacted_capabilities

    cfg_empty_dir = BaseConfig(ENV="test", VISION_LOCAL_OCR_MODEL_DIR=str(empty_dir), KB_OFFLINE_STRICT=True)
    health_empty_dir = _evaluate_vision(cfg_empty_dir, degraded_gw)
    assert health_empty_dir.status == ServiceStatus.DEGRADED
    assert health_empty_dir.enabled is True
    assert "local_ocr" in health_empty_dir.detail

    cfg_off = BaseConfig(ENV="test", VISION_LOCAL_OCR_ENABLED=False, KB_STRICT_INTEGRATION=True)
    health_off = _evaluate_vision(cfg_off, degraded_gw)
    assert health_off.status == ServiceStatus.DEGRADED
    assert health_off.enabled is False
    assert health_off.detail == "NO_VISION"

    # P2-4: parse_pdf_batch_with_fallback 在 LOCAL_OCR 且 render_page_fn 返回 None 时显式抛 VisionProviderError
    local_only = VisionProviderRegistry([LocalRapidOCRProvider(ocr_runner=_slow_runner)])
    with pytest.raises(VisionProviderError, match="第 2 页渲染失败"):
        asyncio.run(
            local_only.parse_pdf_batch_with_fallback(
                b"%PDF-1.4 dummy",
                page_nos=[2],
                slice_fn=lambda data, _s, _e: data,
                render_page_fn=lambda _pdf, _p: None,
                use_cache=False,
            ),
        )


def test_pr27_document_service_respects_injected_empty_vision_registry(tmp_path: Path) -> None:
    """document_service 在显式注入 vision_registry 时严格以其为准（禁止泄漏 cfg.KB_VISION_PROVIDERS）。"""
    # Repro A5: 空 registry + KB_VISION_PROVIDERS=["local_ocr"] 仍必须拒收 422/42201
    cfg = BaseConfig(
        ENV="test",
        VISION_LOCAL_OCR_ENABLED=True,
        KB_VISION_PROVIDERS=["local_ocr"],
        RUSTFS_LOCAL_DIR=str(tmp_path / "storage"),
    )
    storage = RustFSClient(endpoint_url="", enabled=False, local_dir=str(tmp_path / "storage"))
    empty_registry = VisionProviderRegistry([])
    png_bytes = _render_chinese_scan_png(["空注册表测试"])

    with pytest.raises(CustomException) as exc:
        asyncio.run(
            submit_document(
                db=object(),  # type: ignore[arg-type]
                tenant_id="t1",
                kb_id="kb1",
                title="scan.png",
                raw_bytes=png_bytes,
                mime_type="image/png",
                settings=cfg,
                storage_client=storage,
                vision_registry=empty_registry,
            ),
        )
    assert exc.value.status_code == 422
    assert exc.value.custom_code == 42201

    # Repro A6: 注入远端 PaddleOCRProvider + KB_VISION_PROVIDERS=["local_ocr"] 时，传给 precheck 的提供方严禁包含 local_ocr
    captured_providers: list[list[str]] = []

    def _spy_precheck(**kwargs: Any) -> list[Any]:
        captured_providers.append(list(kwargs["vision_providers"]))
        raise CustomException(status_code=418, detail="stop-after-precheck", custom_code=41800)

    paddle_registry = VisionProviderRegistry([PaddleOCRProvider(base_url="http://paddle.internal")])
    with patch("app.services.document_service.precheck_upload", side_effect=_spy_precheck), pytest.raises(CustomException) as stop_exc:
        asyncio.run(
            submit_document(
                db=object(),  # type: ignore[arg-type]
                tenant_id="t1",
                kb_id="kb1",
                title="scan.png",
                raw_bytes=png_bytes,
                mime_type="image/png",
                settings=cfg,
                storage_client=storage,
                vision_registry=paddle_registry,
            ),
        )
    assert stop_exc.value.status_code == 418
    assert captured_providers == [["paddleocr"]]

    # VisionPageCache 直接对接 local_ocr 键结构正常
    cache = VisionPageCache(storage=storage)
    local_res = asyncio.run(LocalRapidOCRProvider(ocr_runner=lambda _b, **_kw: _make_sample_ocr_result("缓存测试")).parse_page(b"abc", page_no=1))
    key = asyncio.run(cache.put(VisionProviderKind.LOCAL_OCR, b"abc", local_res, page_no=1, model_ver="v1"))
    assert key.startswith("vision_cache/local_ocr/v1/")
    hit = asyncio.run(cache.get(VisionProviderKind.LOCAL_OCR, b"abc", page_no=1, model_ver="v1"))
    assert hit is not None
    assert hit.cached is True
    assert hit.plain_text() == "缓存测试"


def test_pr27_audit_regressions_local_ocr_and_routing() -> None:
    """独立审计回归：P1-2 异常包装、P1-3 EXIF、P1-4 阅读序、P1-5 歪斜检测、P1-10 能力接口、P2-7 list_kinds。"""
    from fastapi import Request

    from app.api.deps import TenantScope
    from app.api.v1.routes.documents import read_upload_capabilities
    from app.documents.decoders import probe_pil_skew_angle
    from app.utils.html_table import fade_red_seal_for_ocr

    # P1-2: 模拟 RapidOCR 自定义 Exception 子类（非 OSError/RuntimeError/ValueError）被包装为 VisionProviderError
    class _FakeLoadImageError(Exception):
        pass

    def _raise_custom(_img: bytes, **_kwargs: Any) -> LocalOcrResult:
        raise _FakeLoadImageError("bad image bytes")

    bad_provider = LocalRapidOCRProvider(ocr_runner=_raise_custom)
    with pytest.raises(VisionProviderError, match="bad image bytes"):
        asyncio.run(bad_provider.parse_page(b"bytes", page_no=1))

    # P1-3: EXIF Orientation=6（90° CW，存储为 480x320，显示为 320x480）在 run_local_ocr / fade_red_seal / 歪斜探针中尺寸一致
    upright_img = Image.new("RGB", (320, 480), (255, 255, 255))
    u_draw = ImageDraw.Draw(upright_img)
    u_draw.rectangle([20, 20, 70, 70], fill=(220, 20, 20))
    u_draw.text((30, 120), "竖排拍照测试", fill=(15, 15, 15), font=_load_cjk_font(32))
    raw_img = upright_img.rotate(90, expand=True)  # 存储为 480x320，经 EXIF=6 顺时针 90° 后恢复 320x480
    exif = Image.Exif()
    exif[274] = 6  # Rotate 90 CW
    exif_buf = io.BytesIO()
    raw_img.save(exif_buf, format="JPEG", exif=exif.tobytes())
    exif_jpeg = exif_buf.getvalue()

    ocr_res = run_local_ocr(exif_jpeg, fade_red_seal=True, has_red_seal=True, needs_deskew=True, layout_enabled=False, offline_strict=True)
    assert ocr_res.image_size == (320, 480)
    assert ocr_res.red_seal_faded is True
    assert any("拍照" in ln.text or "测试" in ln.text for ln in ocr_res.lines)
    assert all(0 <= v <= 1000 for ln in ocr_res.lines for v in ln.bbox)
    faded_exif = fade_red_seal_for_ocr(exif_jpeg)
    with Image.open(io.BytesIO(faded_exif)) as faded_opened:
        assert faded_opened.size == (320, 480)
    with Image.open(io.BytesIO(exif_jpeg)) as exif_opened:
        exif_skew = probe_pil_skew_geometry(exif_opened)
    assert exif_skew.transposed_size == (320, 480)
    assert exif_skew.needs_deskew is False

    # P1-4: 扫描 2 列 KV 表单、页中全宽段落与 Y 抖动同行排序
    kv_lines = [
        LocalOcrLine("合同编号：", [60, 100, 220, 130], [[60, 100], [220, 100], [220, 130], [60, 130]], 0.99),
        LocalOcrLine("HT-2027-01", [560, 102, 760, 132], [[560, 102], [760, 102], [760, 132], [560, 132]], 0.99),
        LocalOcrLine("甲方名称：", [60, 160, 220, 190], [[60, 160], [220, 160], [220, 190], [60, 190]], 0.99),
        LocalOcrLine("示例有限公司", [560, 158, 780, 188], [[560, 158], [780, 158], [780, 188], [560, 188]], 0.99),
    ]
    assert [ln.text for ln in _order_lines_via_topological_sorter(list(reversed(kv_lines)))] == [
        "合同编号：",
        "HT-2027-01",
        "甲方名称：",
        "示例有限公司",
    ]

    mixed_blocks = [
        LocalOcrLine("上左1", [60, 100, 400, 130], [[60, 100], [400, 100], [400, 130], [60, 130]], 0.99),
        LocalOcrLine("上左2", [60, 150, 400, 180], [[60, 150], [400, 150], [400, 180], [60, 180]], 0.99),
        LocalOcrLine("上右1", [580, 100, 920, 130], [[580, 100], [920, 100], [920, 130], [580, 130]], 0.99),
        LocalOcrLine("上右2", [580, 150, 920, 180], [[580, 150], [920, 150], [920, 180], [580, 180]], 0.99),
        LocalOcrLine("页中全宽段落", [60, 240, 900, 270], [[60, 240], [900, 240], [900, 270], [60, 270]], 0.99),
        LocalOcrLine("下左1", [60, 320, 400, 350], [[60, 320], [400, 320], [400, 350], [60, 350]], 0.99),
        LocalOcrLine("下左2", [60, 370, 400, 400], [[60, 370], [400, 370], [400, 400], [60, 400]], 0.99),
        LocalOcrLine("下右1", [580, 320, 920, 350], [[580, 320], [920, 320], [920, 350], [580, 350]], 0.99),
        LocalOcrLine("下右2", [580, 370, 920, 400], [[580, 370], [920, 370], [920, 400], [580, 400]], 0.99),
    ]
    assert [ln.text for ln in _order_lines_via_topological_sorter(mixed_blocks)] == [
        "上左1",
        "上左2",
        "上右1",
        "上右2",
        "页中全宽段落",
        "下左1",
        "下左2",
        "下右1",
        "下右2",
    ]

    # Y 抖动同行排序（右半句 y0 比左半句高 2px）
    jitter_left = LocalOcrLine("左侧文本", [60, 102, 260, 132], [[60, 102], [260, 102], [260, 132], [60, 132]], 0.99)
    jitter_right = LocalOcrLine("右侧文本", [310, 100, 500, 130], [[310, 100], [500, 100], [500, 130], [310, 130]], 0.99)
    assert [ln.text for ln in _order_lines_via_topological_sorter([jitter_right, jitter_left])] == ["左侧文本", "右侧文本"]

    # P1-5: 0° 含表线+暗边直页不误旋到 ±10°；灰底老化纸（bg=185）倾斜 -6.5° 可准确检出
    straight_table = Image.new("RGB", (800, 1000), (255, 255, 255))
    st_draw = ImageDraw.Draw(straight_table)
    st_draw.rectangle([0, 0, 25, 1000], fill=(120, 120, 120))
    for y in range(100, 850, 55):
        st_draw.line([80, y, 720, y], fill=(30, 30, 30), width=2)
        st_draw.text((100, y + 10), "Row content 12345.67 table cell data", fill=(20, 20, 20))
    assert estimate_pil_skew_angle(straight_table) == (0.0, False)
    assert probe_pil_skew_angle(straight_table) == (0.0, False)

    gray_aged = Image.new("RGB", (800, 900), (185, 185, 185))
    ga_draw = ImageDraw.Draw(gray_aged)
    cjk_font = _load_cjk_font(34)
    for y in range(100, 800, 60):
        ga_draw.text((80, y), "中文测试老化灰度纸张扫描文档第一行内容", fill=(35, 35, 35), font=cjk_font)
    gray_tilted = gray_aged.rotate(6.5, resample=Image.Resampling.BICUBIC, expand=True, fillcolor=(185, 185, 185))
    est_local_probe = probe_pil_skew_geometry(gray_tilted)
    est_probe, probe_needs = probe_pil_skew_angle(gray_tilted)
    assert est_local_probe.needs_deskew is True
    assert abs(est_local_probe.angle_deg - 6.5) <= 1.0
    assert probe_needs is True
    assert abs(est_probe - 6.5) <= 1.0

    # P1-10: app.state.vision_registry 显式为空时 /v1/documents/upload-capabilities 返 vision_available=False
    class _FakeState:
        settings = BaseConfig(ENV="test", VISION_LOCAL_OCR_ENABLED=True)
        vision_registry = VisionProviderRegistry([])

    class _FakeApp:
        state = _FakeState()

    fake_req = Request({"type": "http", "method": "GET", "path": "/v1/documents/upload-capabilities", "headers": [], "app": _FakeApp()})
    scope = TenantScope(tenant_id="t1", kb_id="kb1", authorized_kb_ids=frozenset({"kb1"}))
    resp = asyncio.run(read_upload_capabilities(fake_req, scope))
    import json as _json

    payload = _json.loads(bytes(resp.body).decode("utf-8"))
    assert payload["data"]["vision_available"] is False

    # P2-7: 同时存在远端与 local_ocr 时 list_kinds() 排除 LOCAL_OCR
    mixed_reg = VisionProviderRegistry([PaddleOCRProvider(base_url="http://paddle.internal"), LocalRapidOCRProvider()])
    assert mixed_reg.list_kinds() == [VisionProviderKind.PADDLEOCR]


def test_pr27_deskew_inverse_mapping_and_upright_reading_order() -> None:
    """核心1: 纠偏后识别框逆映射回原图坐标，且阅读序仍在旋正坐标系中排序。"""
    import numpy as np

    from app.utils.image_ops import map_rotated_point_to_original

    # 1. 直接对照 Pillow Image.rotate(-angle, expand=True) 校验逆映射往返误差 < 1.0px
    orig_w, orig_h = 800, 1000
    pts = [(120, 180), (680, 180), (680, 820), (120, 820), (400, 500)]
    for angle in (-6.5, -4.0, 0.0, 5.25, 11.75):
        for ox, oy in pts:
            canvas = Image.new("L", (orig_w, orig_h), 0)
            canvas.putpixel((ox, oy), 255)
            rot = canvas.rotate(-angle, resample=Image.Resampling.NEAREST, expand=True, fillcolor=0)
            ys, xs = np.nonzero(np.asarray(rot) > 128)
            rx, ry = float(xs.mean()), float(ys.mean())
            est_ox, est_oy = map_rotated_point_to_original(
                rx,
                ry,
                orig_size=(orig_w, orig_h),
                rotated_size=rot.size,
                skew_angle_deg=angle,
            )
            assert abs(est_ox - ox) < 1.0
            assert abs(est_oy - oy) < 1.0

    # 2. 真实 RapidOCR 端到端校验 +6.0° 倾斜中文扫描页的原图尺寸与证据框中心对齐
    base_w, base_h = 1000, 620
    base_img = Image.new("RGB", (base_w, base_h), (255, 255, 255))
    draw = ImageDraw.Draw(base_img)
    font = _load_cjk_font(34)
    sample_lines = [
        "第一行坐标对齐核验文本",
        "第二行合同编号 2027-088",
        "第三行检索证据框不漂移",
        "第四行企业知识库扫描件",
    ]
    target_idx = 0
    target_bbox: tuple[int, int, int, int] | None = None
    for idx, text in enumerate(sample_lines):
        pos = (100, 90 + idx * 120)
        draw.text(pos, text, fill=(15, 15, 15), font=font)
        if idx == target_idx:
            tb = draw.textbbox(pos, text, font=font)
            target_bbox = (int(tb[0]), int(tb[1]), int(tb[2]), int(tb[3]))
    assert target_bbox is not None

    tilt_deg = 6.0
    tilted_img = base_img.rotate(tilt_deg, resample=Image.Resampling.BICUBIC, expand=True, fillcolor=(255, 255, 255))
    tilted_buf = io.BytesIO()
    tilted_img.save(tilted_buf, format="PNG")
    tilted_png = tilted_buf.getvalue()

    # 独立前向旋转目标行掩码以获得倾斜原图中的真实像素中心
    mask_canvas = Image.new("L", (base_w, base_h), 0)
    ImageDraw.Draw(mask_canvas).rectangle(target_bbox, fill=255)
    tilted_mask = mask_canvas.rotate(tilt_deg, resample=Image.Resampling.NEAREST, expand=True, fillcolor=0)
    mys, mxs = np.nonzero(np.asarray(tilted_mask) > 128)
    tw, th = tilted_img.size
    true_cx_1000 = float(mxs.mean()) / float(tw) * 1000.0
    true_cy_1000 = float(mys.mean()) / float(th) * 1000.0

    ocr_res = run_local_ocr(tilted_png, needs_deskew=True, offline_strict=True)
    assert ocr_res.image_size == tilted_img.size
    assert abs(ocr_res.skew_angle_deg - tilt_deg) <= 1.0
    matched = [ln for ln in ocr_res.lines if "坐标对齐" in ln.text]
    assert matched, f"未识别到目标文本，实际结果: {[ln.text for ln in ocr_res.lines]}"
    ln = matched[0]
    assert all(0 <= v <= 1000 for v in ln.bbox)
    assert all(0 <= pt[0] <= 1000 and 0 <= pt[1] <= 1000 for pt in ln.polygon)
    got_cx = (ln.bbox[0] + ln.bbox[2]) / 2.0
    got_cy = (ln.bbox[1] + ln.bbox[3]) / 2.0
    assert abs(got_cx - true_cx_1000) <= 30.0
    assert abs(got_cy - true_cy_1000) <= 30.0

    # 3. 直测正式组装入口：双栏文本在旋正坐标系中保持左栏先于右栏，同时输出逆映射后的原图坐标
    stub_img = Image.new("RGB", (800, 600), (255, 255, 255))
    forced_angle = 8.0
    rotated_ref = stub_img.rotate(-forced_angle, resample=Image.Resampling.BICUBIC, expand=True, fillcolor=(255, 255, 255))
    rw, rh = rotated_ref.size
    # 在旋正画布坐标系内构造规范双栏（故意把右栏放在前面传入）
    up_boxes = [
        [[rw * 0.56, rh * 0.20], [rw * 0.88, rh * 0.20], [rw * 0.88, rh * 0.26], [rw * 0.56, rh * 0.26]],
        [[rw * 0.56, rh * 0.34], [rw * 0.88, rh * 0.34], [rw * 0.88, rh * 0.40], [rw * 0.56, rh * 0.40]],
        [[rw * 0.10, rh * 0.20], [rw * 0.42, rh * 0.20], [rw * 0.42, rh * 0.26], [rw * 0.10, rh * 0.26]],
        [[rw * 0.10, rh * 0.34], [rw * 0.42, rh * 0.34], [rw * 0.42, rh * 0.40], [rw * 0.10, rh * 0.40]],
    ]
    up_txts = ["右一", "右二", "左一", "左二"]
    upright_items = [
        _UprightOcrLine(
            text=txt,
            polygon_px=tuple((float(pt[0]), float(pt[1])) for pt in box),
            bbox_px=(float(box[0][0]), float(box[0][1]), float(box[2][0]), float(box[2][1])),
            confidence=0.98,
        )
        for box, txt in zip(up_boxes, up_txts, strict=True)
    ]
    _, assembled_lines = _assemble_structured_blocks_and_lines(
        upright_items,
        [],
        ocr_rgb=np.asarray(rotated_ref, dtype=np.uint8),
        orig_size=stub_img.size,
        rotated_size=rotated_ref.size,
        skew_angle_deg=forced_angle,
        did_rotate=True,
        table_model_dir="",
        intra_threads=1,
        offline_strict=True,
        rec_fn=None,
    )

    assert [line.text for line in assembled_lines] == ["左一", "左二", "右一", "右二"]
    # 验证“左一”左上角顶点已逆映射回原图坐标系，而非停留在旋正画布归一化坐标
    expected_pt0 = map_rotated_point_to_original(
        up_boxes[2][0][0],
        up_boxes[2][0][1],
        orig_size=stub_img.size,
        rotated_size=rotated_ref.size,
        skew_angle_deg=forced_angle,
    )
    assert abs(assembled_lines[0].polygon[0][0] - round(expected_pt0[0] / stub_img.size[0] * 1000.0)) <= 1
    assert abs(assembled_lines[0].polygon[0][1] - round(expected_pt0[1] / stub_img.size[1] * 1000.0)) <= 1
    naive_y0 = round(up_boxes[2][0][1] / rh * 1000.0)
    assert abs(assembled_lines[0].polygon[0][1] - naive_y0) >= 20


def test_pr27_antishadow_sparse_skew_detection() -> None:
    """核心2: 强光照渐变阴影页仍可准确测出倾斜角（+5°/-5°），纯白空白页短路返回 0°。"""
    import numpy as np

    from app.documents.decoders import probe_pil_skew_angle
    from app.utils.image_ops import estimate_pil_skew_angle

    font = _load_cjk_font(34)
    w, h = 900, 1000
    grad_x = np.linspace(85, 245, w, dtype=np.float32)[None, :]
    bg_grad = np.repeat(grad_x, h, axis=0)
    shadow_base = Image.fromarray(np.stack([bg_grad] * 3, axis=-1).astype(np.uint8), mode="RGB")
    d = ImageDraw.Draw(shadow_base)
    for y in range(100, 860, 65):
        d.text((70, y), "企业内网知识库翻拍阴影扫描页测试文本内容", fill=(20, 20, 20), font=font)

    for target_deg in (5.0, -5.0):
        tilted = shadow_base.rotate(target_deg, resample=Image.Resampling.BICUBIC, expand=True, fillcolor=(160, 160, 160))
        est_angle, est_needs = estimate_pil_skew_angle(tilted, max_angle=15.0)
        probe_angle, probe_needs = probe_pil_skew_angle(tilted)
        assert est_needs is True
        assert abs(est_angle - target_deg) <= 1.0
        assert probe_needs is True
        assert abs(probe_angle - target_deg) <= 1.0

    blank = Image.new("RGB", (800, 1000), (255, 255, 255))
    assert estimate_pil_skew_angle(blank, max_angle=15.0) == (0.0, False)
    assert probe_pil_skew_angle(blank) == (0.0, False)


def test_pr27_on_demand_illumination_flattening_retry() -> None:
    """PR39 物理前检双极性 Retinex：暗拍与强阴影页单次前检触发恢复识别，清晰图/空白图/低置信清晰图不触发多余增强或旧重试。"""
    import numpy as np

    font = _load_cjk_font(34)
    w, h = 1000, 420
    lines = [
        "合同编号：HT-2027-0891 采购框架协议",
        "甲方确认交付日期为 2027 年 3 月 15 日",
        "验收标准：全文检索召回率不低于 98.5%",
    ]
    txt_mask = Image.new("L", (w, h), 0)
    td = ImageDraw.Draw(txt_mask)
    for idx, text in enumerate(lines):
        td.text((50, 60 + idx * 100), text, fill=255, font=font)
    mask = np.asarray(txt_mask, dtype=np.float32) / 255.0

    # 1. 真实 RapidOCR：暗拍低对比扫描件 (bg=55, ink=40) 与强对角阴影梯度扫描件 -> 物理前检直接触发双极性 Retinex 并完整恢复
    dark_arr = np.clip(55.0 - 15.0 * mask, 0.0, 255.0).astype(np.uint8)
    dark_buf = io.BytesIO()
    Image.fromarray(dark_arr, mode="L").convert("RGB").save(dark_buf, format="PNG")
    dark_png = dark_buf.getvalue()

    yy, xx = np.mgrid[0:h, 0:w].astype(np.float32)
    diag_bg = 245.0 - 175.0 * (0.5 * xx / float(w - 1) + 0.5 * yy / float(h - 1))
    shadow_arr = np.clip(diag_bg - 35.0 * mask, 10.0, 255.0).astype(np.uint8)
    shadow_buf = io.BytesIO()
    Image.fromarray(shadow_arr, mode="L").convert("RGB").save(shadow_buf, format="PNG")
    shadow_png = shadow_buf.getvalue()

    for sample_png in (dark_png, shadow_png):
        recovered = run_local_ocr(sample_png, offline_strict=True)
        assert recovered.illumination_flattened is True
        assert recovered.confidence >= 0.8
        joined = "".join(ln.text for ln in recovered.lines)
        assert "合同编号" in joined
        assert "2027" in joined
        assert "98.5%" in joined

    # 2. 清晰正常图：物理前检不触发 Retinex，真实 RapidOCR 仅执行一次检测识别
    crisp_png = _render_chinese_scan_png(["清晰正常文档"])
    orig_crop_fn = local_ocr._run_det_ribbon_rec_on_crop
    crisp_calls = 0

    def _spy_crisp(*args: Any, **kwargs: Any) -> Any:
        nonlocal crisp_calls
        crisp_calls += 1
        return orig_crop_fn(*args, **kwargs)

    with patch.object(local_ocr, "_run_det_ribbon_rec_on_crop", side_effect=_spy_crisp):
        crisp_res = run_local_ocr(crisp_png, layout_enabled=False, offline_strict=True)
    assert crisp_calls == 1
    assert crisp_res.illumination_flattened is False
    assert any("清晰正常" in ln.text for ln in crisp_res.lines)

    # 3. 纯白空白图：物理前检恒等直通，真实 RapidOCR 仅调用一次且零文本行
    blank_buf = io.BytesIO()
    Image.new("RGB", (400, 300), (255, 255, 255)).save(blank_buf, format="PNG")
    blank_png = blank_buf.getvalue()
    blank_calls = 0

    def _spy_blank(*args: Any, **kwargs: Any) -> Any:
        nonlocal blank_calls
        blank_calls += 1
        return orig_crop_fn(*args, **kwargs)

    with patch.object(local_ocr, "_run_det_ribbon_rec_on_crop", side_effect=_spy_blank):
        blank_res = run_local_ocr(blank_png, layout_enabled=False, offline_strict=True)
    assert blank_calls == 1
    assert blank_res.illumination_flattened is False
    assert blank_res.lines == ()

    # 4. 清晰图即使识别置信度仅 0.60，也不再触发已退役的 avg_conf < 0.72 幸存者偏差二次重试
    low_conf_calls = 0

    def _low_conf_crop(*_args: Any, **_kwargs: Any) -> tuple[list[_UprightOcrLine], bool]:
        nonlocal low_conf_calls
        low_conf_calls += 1
        return (
            [
                _UprightOcrLine(
                    text="首轮识别完整文本",
                    polygon_px=((20.0, 20.0), (400.0, 20.0), (400.0, 60.0), (20.0, 60.0)),
                    bbox_px=(20.0, 20.0, 400.0, 60.0),
                    confidence=0.60,
                ),
            ],
            True,
        )

    with patch.object(local_ocr, "_run_det_ribbon_rec_on_crop", side_effect=_low_conf_crop):
        kept_res = run_local_ocr(crisp_png, layout_enabled=False, offline_strict=True)
    assert low_conf_calls == 1
    assert kept_res.illumination_flattened is False
    assert [ln.text for ln in kept_res.lines] == ["首轮识别完整文本"]
    assert kept_res.confidence == 0.6
