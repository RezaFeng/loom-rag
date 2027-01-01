# -*- coding: utf-8 -*-
# @Time    : 2026-12-28 17:00:00
# @Author  : yangyuexiong
# @File    : test_pr15_vision_operatorization.py
"""PR15 视觉算子化解耦与双引擎标准协议接入专项验收测试（PR15-AC01 ~ PR15-AC05）。"""

from __future__ import annotations

import asyncio
import base64
import io
from pathlib import Path
from typing import Any

import pikepdf
import pytest
from fastapi.testclient import TestClient
from PIL import Image

from app.core.config import BaseConfig
from app.core.custom_exception import CustomException
from app.core.enums import BBoxPrecision, CircuitCompartment, CircuitState, QoSPriority, ServiceStatus, VisionProviderKind
from app.documents.decoders import slice_sub_pdf
from app.documents.precheck import precheck_upload_file
from app.documents.window_runner import _extract_kv_pair_from_row, _grid_from_rows, split_kv_header_and_detail_grid
from app.integrations.model_gateway import ModelGatewayHTTPError
from app.integrations.qos import QoSGovernor
from app.integrations.storage import RustFSClient
from app.integrations.vision_spi import (
    MinerUProvider,
    PaddleOCRProvider,
    QwenVlmFallbackProvider,
    VisionPageResult,
    VisionProviderError,
    VisionProviderRegistry,
    VisionRoutingState,
    provider_compartment,
)
from app.pipelines.contracts import DOMNode, UnifiedDOM
from app.schemas.system import ComponentHealthOut
from app.services.evidence.reader import build_page_preview_key
from app.services.health_service import _evaluate_vision
from app.services.ingestion.worker_runner import _collect_table_html_entries
from app.utils.html_table import (
    fade_red_seal_for_ocr,
    parse_html_table_to_grid,
)
from tests.fakes import (
    FakeMineruClient,
    decode_paddle_payload_page_count,
    paddle_block,
    paddle_layout_response,
)
from tests.ingest_support import create_ingest_app

_REPO_ROOT = Path(__file__).resolve().parents[2]


def _make_png_bytes(color: tuple[int, int, int] = (240, 240, 240), size: tuple[int, int] = (64, 48)) -> bytes:
    """构造纯色 PNG 字节流。"""
    buf = io.BytesIO()
    Image.new("RGB", size, color).save(buf, format="PNG")
    return buf.getvalue()


def _build_blank_pdf(page_count: int) -> bytes:
    """使用 pikepdf 构造指定页数的空白 PDF（用于子 PDF 微批与页数核验）。"""
    pdf = pikepdf.new()
    for _ in range(page_count):
        pdf.add_blank_page(page_size=(595, 842))
    buf = io.BytesIO()
    pdf.save(buf)
    return buf.getvalue()


def _build_mixed_text_pdf(pages: list[tuple[str, str]]) -> bytes:
    """构造每页可指定可见文本与 3 Tr 不可见 OCR 层的真实 PDF。"""
    pdf = pikepdf.new()
    font = pikepdf.Dictionary(Type=pikepdf.Name.Font, Subtype=pikepdf.Name.Type1, BaseFont=pikepdf.Name.Helvetica)
    for visible_text, invisible_text in pages:
        page = pdf.add_blank_page(page_size=(595, 842))
        page.Resources = pikepdf.Dictionary(Font=pikepdf.Dictionary(F1=font))
        stream_parts: list[bytes] = []
        if visible_text:
            escaped_visible = visible_text.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")
            stream_parts.append(f"BT /F1 14 Tf 72 720 Td 0 Tr ({escaped_visible}) Tj ET\n".encode("latin-1"))
        if invisible_text:
            escaped_invisible = invisible_text.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")
            stream_parts.append(f"q BT /F1 12 Tf 3 Tr 72 680 Td ({escaped_invisible}) Tj ET Q\n".encode("latin-1"))
        page.Contents = pdf.make_stream(b"".join(stream_parts))
    buf = io.BytesIO()
    pdf.save(buf)
    return buf.getvalue()


def _make_multipage_tiff_bytes(frame_colors: list[tuple[int, int, int]]) -> bytes:
    """构造多帧真实 TIFF 字节流（每帧为唯一纯色图像以便校验逐帧字节隔离）。"""
    frames = [Image.new("RGB", (32, 24), color) for color in frame_colors]
    buf = io.BytesIO()
    frames[0].save(buf, format="TIFF", save_all=True, append_images=frames[1:])
    return buf.getvalue()


def test_pr15_ac01_decoupled_vision_registration_and_compartment_isolation() -> None:
    """[PR15-AC01] 三视觉算子按独立端点配置注册，分舱熔断互不拖垮且独立端点不被通用模型网关拖累。"""
    cfg_all = BaseConfig(
        ENV="test",
        VISION_PADDLEOCR_BASE_URL="http://paddleocr.internal:8080",
        VISION_PADDLEOCR_API_KEY="key-paddle",
        VISION_PADDLEOCR_MODEL="paddleocr-vl-1.8",
        VISION_PADDLEOCR_TIMEOUT_SECONDS=90.0,
        VISION_PADDLEOCR_MAX_BATCH_PAGES=8,
        VISION_MINERU_BASE_URL="http://mineru-npu.internal/v1",
        VISION_MINERU_API_KEY="key-mineru",
        VISION_MINERU_MODEL="mineru2.5-pro-2605-1.2b",
        VISION_MINERU_TIMEOUT_SECONDS=150.0,
        VISION_QWEN_VLM_BASE_URL="http://qwen-vlm.internal/v1",
        VISION_QWEN_VLM_API_KEY="key-qwen",
        VISION_QWEN_VLM_MODEL="qwen4-35b-a3b-fp8",
        VISION_QWEN_VLM_TIMEOUT_SECONDS=60.0,
    )
    assert cfg_all.configured_vision_providers() == ["paddleocr", "mineru", "qwen_vlm"]

    registry = VisionProviderRegistry.from_settings(cfg_all)
    assert registry.state == VisionRoutingState.FULL_TRIAD
    assert set(registry.list_kinds()) == {VisionProviderKind.PADDLEOCR, VisionProviderKind.MINERU, VisionProviderKind.QWEN_VLM}
    paddle = registry.get(VisionProviderKind.PADDLEOCR)
    mineru = registry.get(VisionProviderKind.MINERU)
    qwen = registry.get(VisionProviderKind.QWEN_VLM)
    assert isinstance(paddle, PaddleOCRProvider)
    assert isinstance(mineru, MinerUProvider)
    assert isinstance(qwen, QwenVlmFallbackProvider)
    assert paddle.base_url == "http://paddleocr.internal:8080"
    assert paddle.api_key == "key-paddle"
    assert paddle.model_name == "paddleocr-vl-1.8"
    assert paddle.timeout_seconds == 90.0
    assert mineru.base_url == "http://mineru-npu.internal/v1"
    assert mineru.api_key == "key-mineru"
    assert mineru.model_name == "mineru2.5-pro-2605-1.2b"
    assert mineru.timeout_seconds == 150.0
    assert qwen.base_url == "http://qwen-vlm.internal/v1"
    assert qwen.api_key == "key-qwen"
    assert qwen.model_name == "qwen4-35b-a3b-fp8"

    # 通用 VISION 分舱已退役，三算子拥有各自独立隔离舱
    assert not hasattr(CircuitCompartment, "VISION")
    assert provider_compartment(VisionProviderKind.PADDLEOCR) == CircuitCompartment.VISION_PADDLEOCR
    assert provider_compartment(VisionProviderKind.MINERU) == CircuitCompartment.VISION_MINERU
    assert provider_compartment(VisionProviderKind.QWEN_VLM) == CircuitCompartment.VISION_QWEN_VLM
    assert len({CircuitCompartment.VISION_PADDLEOCR, CircuitCompartment.VISION_MINERU, CircuitCompartment.VISION_QWEN_VLM}) == 3

    # 缺失独立地址且关闭本地 CPU OCR 时不得隐式注册任何算子
    assert VisionProviderRegistry.from_settings(BaseConfig(ENV="test", VISION_LOCAL_OCR_ENABLED=False)).state == VisionRoutingState.NO_VISION
    only_mineru = VisionProviderRegistry.from_settings(BaseConfig(ENV="test", VISION_MINERU_BASE_URL="http://mineru.internal/v1"))
    assert only_mineru.list_kinds() == [VisionProviderKind.MINERU]
    assert only_mineru.state == VisionRoutingState.SINGLE_OCR

    # 分舱熔断隔离：PaddleOCR 连续失败打开 VISION_PADDLEOCR，但 MinerU / Qwen-VL 分舱保持 CLOSED 且可正常解析
    valid_png = _make_png_bytes()
    paddle_calls = 0

    def _failing_paddle(_payload: dict[str, Any]) -> dict[str, Any]:
        nonlocal paddle_calls
        paddle_calls += 1
        raise ModelGatewayHTTPError(status_code=500, message="paddleocr exploded")

    mineru_client = FakeMineruClient(
        lambda _call_idx, _img: [
            {
                "type": "text",
                "bbox": [0.1, 0.1, 0.9, 0.2],
                "angle": 0,
                "content": "mineru fallback ok",
            },
        ],
    )
    qwen_calls = 0

    def _qwen_transport(_payload: dict[str, Any]) -> dict[str, Any]:
        nonlocal qwen_calls
        qwen_calls += 1
        return {"choices": [{"message": {"content": "qwen element ok"}}]}

    governor = QoSGovernor.from_settings(BaseConfig(ENV="test", QOS_CIRCUIT_FAILURE_THRESHOLD=2))
    reg = VisionProviderRegistry(
        providers=[
            PaddleOCRProvider(transport=_failing_paddle),
            MinerUProvider(mineru_client=mineru_client),
            QwenVlmFallbackProvider(transport=_qwen_transport),
        ],
        qos_governor=governor,
    )

    async def _run() -> None:
        r1 = await reg.recognize_page(valid_png, page_no=1, priority=QoSPriority.P1_FASTTRACK, use_cache=False)
        assert r1.provider_kind == VisionProviderKind.MINERU
        assert r1.plain_text() == "mineru fallback ok"
        assert governor.circuit_breaker.get_state(CircuitCompartment.VISION_PADDLEOCR) == CircuitState.CLOSED

        r2 = await reg.recognize_page(valid_png, page_no=1, priority=QoSPriority.P1_FASTTRACK, use_cache=False)
        assert r2.provider_kind == VisionProviderKind.MINERU
        assert governor.circuit_breaker.get_state(CircuitCompartment.VISION_PADDLEOCR) == CircuitState.OPEN
        assert governor.circuit_breaker.get_state(CircuitCompartment.VISION_MINERU) == CircuitState.CLOSED
        assert governor.circuit_breaker.get_state(CircuitCompartment.VISION_QWEN_VLM) == CircuitState.CLOSED

        # 熔断打开后再识别：PaddleOCR 被分舱直接拒绝，不再触发底层调用，MinerU 继续成功
        r3 = await reg.recognize_page(valid_png, page_no=1, priority=QoSPriority.P1_FASTTRACK, use_cache=False)
        assert r3.provider_kind == VisionProviderKind.MINERU
        assert paddle_calls == 2
        assert len(mineru_client.calls) == 3
        assert governor.circuit_breaker.get_state(CircuitCompartment.VISION_QWEN_VLM) == CircuitState.CLOSED

        qwen_res = await reg.parse_element_with_fallback(valid_png, preferred_provider="qwen_vlm", use_cache=False)
        assert qwen_res.provider_kind == VisionProviderKind.QWEN_VLM
        assert qwen_res.plain_text() == "qwen element ok"
        assert qwen_calls == 1
        assert governor.circuit_breaker.get_state(CircuitCompartment.VISION_QWEN_VLM) == CircuitState.CLOSED

    asyncio.run(_run())

    # 健康评估：配置独立端点时不因通用模型网关 DEGRADED 而误报降级；仅走共享网关时保持降级感知
    degraded_gateway = ComponentHealthOut(status=ServiceStatus.DEGRADED, enabled=False, required=False, detail="模型网关不可达")
    dedicated_health = _evaluate_vision(
        BaseConfig(ENV="test", KB_STRICT_INTEGRATION=True, VISION_PADDLEOCR_BASE_URL="http://paddleocr.internal"),
        degraded_gateway,
    )
    assert dedicated_health.status == ServiceStatus.OK
    assert dedicated_health.detail == "paddleocr"
    shared_health = _evaluate_vision(
        BaseConfig(ENV="test", KB_STRICT_INTEGRATION=True, KB_VISION_PROVIDERS=["paddleocr"]),
        degraded_gateway,
    )
    assert shared_health.status == ServiceStatus.DEGRADED
    assert "模型网关不可达" in shared_health.detail


def test_pr15_ac02_paddleocr_layout_parsing_15_page_microbatch_and_page_count_guard() -> None:
    """[PR15-AC02] 15 页扫描 PDF 自动拆为 8+7 两批子 PDF，强制 visualize/restructurePages=false，页数不符严格拒绝。"""
    pdf_15 = _build_blank_pdf(15)
    batch_sizes: list[int] = []
    payload_contracts: list[dict[str, Any]] = []
    page_cursor = 0

    def _transport(payload: dict[str, Any]) -> dict[str, Any]:
        nonlocal page_cursor
        payload_contracts.append(
            {
                "fileType": payload.get("fileType"),
                "visualize": payload.get("visualize"),
                "restructurePages": payload.get("restructurePages"),
            },
        )
        page_count = decode_paddle_payload_page_count(payload)
        batch_sizes.append(page_count)
        pages_blocks: list[list[dict[str, Any]]] = []
        for _ in range(page_count):
            page_cursor += 1
            pno = page_cursor
            pages_blocks.append(
                [
                    paddle_block(
                        "text",
                        f"paddle-page-{pno}",
                        [200, 100, 1200, 600],
                    ),
                ],
            )
        # dataInfo.pages 使用 2000x1000 真实尺寸归一化像素 bbox
        return paddle_layout_response(pages_blocks, page_w=2000, page_h=1000)

    provider = PaddleOCRProvider(transport=_transport, max_batch_pages=32)
    assert provider.max_batch_pages == 8
    registry = VisionProviderRegistry(providers=[provider])

    def _unexpected_rasterize(_pdf_bytes: bytes, _page_no: int) -> bytes:
        raise AssertionError("PaddleOCR 批解析成功时不得触发逐页光栅化回退")

    results = asyncio.run(
        registry.parse_pdf_batch_with_fallback(
            pdf_15,
            page_nos=list(range(1, 16)),
            slice_fn=slice_sub_pdf,
            render_page_fn=_unexpected_rasterize,
        ),
    )
    assert batch_sizes == [8, 7]
    assert len(payload_contracts) == 2
    for contract in payload_contracts:
        assert contract == {"fileType": 0, "visualize": False, "restructurePages": False}
    assert sorted(results) == list(range(1, 16))
    for pno in range(1, 16):
        page_res = results[pno]
        assert page_res.page_no == pno
        assert page_res.provider_kind == VisionProviderKind.PADDLEOCR
        assert page_res.plain_text() == f"paddle-page-{pno}"
        assert page_res.bbox_precision == BBoxPrecision.EXACT_ELEMENT
        blk = page_res.blocks[0]
        assert blk.bbox == [100, 100, 600, 600]
        assert blk.polygon == [[100, 100], [600, 100], [600, 600], [100, 600]]

    # 服务端少返回 1 页 -> 必须拒绝接受（禁止静默丢页）且不回退逐页光栅化
    pdf_8 = _build_blank_pdf(8)
    mismatch_calls = 0

    def _short_transport(_payload: dict[str, Any]) -> dict[str, Any]:
        nonlocal mismatch_calls
        mismatch_calls += 1
        return paddle_layout_response([[paddle_block("text", f"short-{idx}")] for idx in range(7)])

    mismatch_registry = VisionProviderRegistry(providers=[PaddleOCRProvider(transport=_short_transport)])
    with pytest.raises(CustomException) as exc_info:
        asyncio.run(
            mismatch_registry.parse_pdf_batch_with_fallback(
                pdf_8,
                page_nos=list(range(1, 9)),
                slice_fn=slice_sub_pdf,
                render_page_fn=_unexpected_rasterize,
            ),
        )
    assert exc_info.value.status_code == 502
    assert exc_info.value.custom_code == 50201
    assert "返回页数不完整" in exc_info.value.detail
    assert "expected=8, actual=7" in exc_info.value.detail
    assert mismatch_calls == 1

    with pytest.raises(VisionProviderError, match="拒绝静默丢页"):
        asyncio.run(
            PaddleOCRProvider(transport=_short_transport).parse_pdf_batch(
                pdf_8,
                page_nos=list(range(1, 9)),
                slice_fn=slice_sub_pdf,
            ),
        )


def test_pr15_ac02_paddle_layout_normalization_html_spans_and_red_seal_mask() -> None:
    """[PR15-AC02] 使用 dataInfo.pages 尺寸归一化坐标、完整保留 HTML 合并表/公式/印章，并支持红章淡化掩码。"""
    html_table = (
        "<table><caption>表4-1 参数 &amp; 对照</caption>"
        '<tr><th rowspan="2">指标</th><th colspan="2">取值</th></tr>'
        "<tr><th>下限</th><th>上限</th></tr>"
        "<tr><td>延迟 &lt;10ms&gt; &amp; 抖动 | 峰值</td><td>10ms</td><td>50ms</td></tr>"
        "</table>"
    )
    html_chart = "<table><tr><th>月份</th><th>负载</th></tr><tr><td>1月</td><td>62%</td></tr></table>"
    captured: list[dict[str, Any]] = []

    def _transport(payload: dict[str, Any]) -> dict[str, Any]:
        captured.append(payload)
        response = paddle_layout_response(
            [
                [
                    paddle_block("doc_title", "第4章 扫描附录", [200, 20, 1800, 120]),
                    paddle_block("paragraph_title", "4.1 参数对照", [200, 140, 1800, 220]),
                    paddle_block("table", html_table, [200, 200, 1800, 800]),
                    paddle_block("chart", html_chart, [200, 820, 1800, 950]),
                    paddle_block("display_formula", "E = mc^2", [200, 200, 1000, 300]),
                    paddle_block("seal", "合同专用章", [1400, 700, 1800, 900]),
                    paddle_block("footer", "内部资料", [200, 960, 1800, 990]),
                ],
            ],
            page_w=2000,
            page_h=1000,
        )
        # 故意写入错误的 prunedResult 宽高，验证优先使用 dataInfo.pages[i].{width,height}
        response["result"]["layoutParsingResults"][0]["prunedResult"]["width"] = 100
        response["result"]["layoutParsingResults"][0]["prunedResult"]["height"] = 100
        return response

    provider = PaddleOCRProvider(transport=_transport)
    res = asyncio.run(provider.parse_page(_make_png_bytes(), page_no=3, mime_type="image/png"))
    assert res.page_no == 3
    assert res.bbox_precision == BBoxPrecision.EXACT_ELEMENT
    assert [blk.kind for blk in res.blocks] == ["heading", "heading", "table", "chart", "formula", "seal", "furniture"]

    # 坐标按 dataInfo.pages 的 2000x1000 归一化至 [0, 1000]
    assert res.blocks[0].bbox == [100, 20, 900, 120]
    assert res.blocks[0].level == 1
    assert res.blocks[0].title == "第4章 扫描附录"
    assert res.blocks[1].level == 2

    table_blk = res.blocks[2]
    assert table_blk.title == "表4-1 参数 & 对照"
    assert table_blk.bbox == [100, 200, 900, 800]
    assert table_blk.table_rows == [
        ["指标", "取值", "取值"],
        ["指标", "下限", "上限"],
        ["延迟 <10ms> & 抖动 | 峰值", "10ms", "50ms"],
    ]
    assert table_blk.table_span_meta is not None
    cells = table_blk.table_span_meta["cells"]
    assert any(cell["text"] == "指标" and cell["row_span"] == 2 for cell in cells)
    assert any(cell["text"] == "取值" and cell["col_span"] == 2 for cell in cells)
    assert 'rowspan="2"' in table_blk.html
    assert 'colspan="2"' in table_blk.html
    assert "&lt;10ms&gt;" in table_blk.html
    assert "&amp;" in table_blk.html
    assert "<10ms>" not in table_blk.html
    assert res.blocks[3].kind == "chart"
    assert res.blocks[3].table_rows == [["月份", "负载"], ["1月", "62%"]]
    assert res.blocks[4].kind == "formula"
    assert res.blocks[4].text == "E = mc^2"
    assert res.blocks[5].kind == "seal"
    assert res.blocks[5].text == "合同专用章"
    assert res.blocks[6].kind == "furniture"
    assert "内部资料" not in res.plain_text()

    md = res.to_markdown()
    assert "# 第4章 扫描附录" in md
    assert "## 4.1 参数对照" in md
    assert "### 表4-1 参数 & 对照" in md
    assert r"延迟 <10ms> & 抖动 \| 峰值" in md
    assert "$$\nE = mc^2\n$$" in md

    # 红章淡化掩码：强红印泥像素淡化，黑色印刷文字保留，纯白图保持不变
    seal_img = Image.new("RGB", (24, 24), (255, 255, 255))
    seal_pixels = seal_img.load()
    assert seal_pixels is not None
    for x in range(2, 8):
        for y in range(2, 8):
            seal_pixels[x, y] = (220, 20, 20)
    for x in range(12, 16):
        for y in range(12, 16):
            seal_pixels[x, y] = (10, 10, 10)
    raw_buf = io.BytesIO()
    seal_img.save(raw_buf, format="PNG")
    seal_png = raw_buf.getvalue()
    faded_png = fade_red_seal_for_ocr(seal_png)
    assert faded_png != seal_png
    with Image.open(io.BytesIO(faded_png)) as faded_img:
        rgb = faded_img.convert("RGB")
        faded_red = rgb.getpixel((4, 4))
        assert faded_red[0] == faded_red[1] == faded_red[2]
        assert faded_red[0] >= 200
        assert rgb.getpixel((14, 14)) == (10, 10, 10)
    white_png = _make_png_bytes((255, 255, 255))
    assert fade_red_seal_for_ocr(white_png) == white_png

    # PaddleOCRProvider 按需启用红章淡化：fade_red_seal=True 时载荷图像已被淡化，False 时保持原始字节
    captured.clear()
    asyncio.run(provider.parse_page(seal_png, page_no=1, fade_red_seal=False))
    assert base64.b64decode(captured[-1]["file"]) == seal_png
    captured.clear()
    asyncio.run(provider.parse_page(seal_png, page_no=1, fade_red_seal=True))
    sent_bytes = base64.b64decode(captured[-1]["file"])
    assert sent_bytes == faded_png


def test_pr15_ac03_mineru_mineru_vl_utils_two_step_otsl_bbox_and_block_isolation(monkeypatch: pytest.MonkeyPatch) -> None:
    """[PR15-AC03] MinerU 经 mineru-vl-utils 两阶段提取产出真实块级 bbox/OTSL 表格，并隔离单块失败。"""
    captured_kwargs: list[dict[str, Any]] = []

    class _CapturingMineruClient:
        """记录构造参数并返回固定块列表的 MinerUClient 替身。"""

        def __init__(self, **kwargs: Any) -> None:
            captured_kwargs.append(dict(kwargs))
            self.kwargs = kwargs

        async def aio_two_step_extract(self, pil_image: Image.Image) -> list[dict[str, Any]]:
            del pil_image
            return [
                {
                    "type": "text",
                    "bbox": [0.1, 0.1, 0.9, 0.2],
                    "angle": 0,
                    "content": "mineru two-step ok",
                },
            ]

        async def aclose(self) -> None:
            return None

    monkeypatch.setattr("app.integrations.vision_spi.MinerUClient", _CapturingMineruClient)
    npu_settings = BaseConfig(
        ENV="test",
        VISION_MINERU_BASE_URL="http://npu-mineru.internal/v1",
        VISION_MINERU_API_KEY="sk-npu-test",
        VISION_MINERU_MODEL="mineru2.5-pro-2605-1.2b",
        VISION_MINERU_TIMEOUT_SECONDS=45.0,
    )
    npu_registry = VisionProviderRegistry.from_settings(npu_settings)
    npu_res = asyncio.run(
        npu_registry.recognize_page(_make_png_bytes(), prefer_layout=True, use_cache=False),
    )
    assert npu_res.provider_kind == VisionProviderKind.MINERU
    assert npu_res.plain_text() == "mineru two-step ok"
    assert len(captured_kwargs) == 1
    assert captured_kwargs[0]["backend"] == "http-client"
    assert captured_kwargs[0]["model_name"] == "mineru2.5-pro-2605-1.2b"
    assert captured_kwargs[0]["server_url"] == "http://npu-mineru.internal/v1"
    assert captured_kwargs[0]["server_headers"] == {"Authorization": "Bearer sk-npu-test"}
    assert captured_kwargs[0]["http_timeout"] == 45
    assert captured_kwargs[0]["use_tqdm"] is False
    assert captured_kwargs[0]["skip_model_name_checking"] is True
    assert captured_kwargs[0]["isolate_block_errors"] is True

    # 块映射：标题/正文/OTS L 表格/公式/失败块隔离，全部带真实归一化 bbox
    def _blocks(_call_idx: int, _img: Image.Image) -> list[dict[str, Any]]:
        return [
            {"type": "title", "bbox": [0.05, 0.05, 0.9, 0.12], "angle": 0, "content": "第5章 设备台账"},
            {"type": "text", "bbox": [0.05, 0.14, 0.9, 0.22], "angle": 0, "content": "主设备绝缘电阻应不低于 1000MΩ。"},
            {
                "type": "table",
                "bbox": [0.05, 0.25, 0.9, 0.5],
                "angle": 0,
                "content": "<fcel>项目<fcel>数值<nl><fcel>绝缘电阻<fcel>1000MΩ",
            },
            {"type": "equation", "bbox": [0.1, 0.55, 0.8, 0.65], "angle": 90, "content": "$I = U / R$"},
            {"type": "text", "bbox": [0.1, 0.7, 0.8, 0.8], "angle": 0, "content": None, "error": "single block decode failed"},
            {"type": "footer", "bbox": [0.05, 0.92, 0.9, 0.96], "angle": 0, "content": "页脚密级标记"},
        ]

    valid_png = _make_png_bytes()
    mineru_client = FakeMineruClient(_blocks)
    mineru_provider = MinerUProvider(mineru_client=mineru_client, model_ver="mineru-2.5")
    res = asyncio.run(mineru_provider.parse_page(valid_png, page_no=2))
    assert res.page_no == 2
    assert res.provider_kind == VisionProviderKind.MINERU
    assert res.degraded is True
    assert res.bbox_precision == BBoxPrecision.EXACT_ELEMENT
    assert mineru_client.calls[0][1] == (64, 48)
    assert [blk.kind for blk in res.blocks] == ["heading", "paragraph", "table", "formula", "paragraph", "furniture"]
    assert res.blocks[0].title == "第5章 设备台账"
    assert res.blocks[0].bbox == [50, 50, 900, 120]
    assert res.blocks[1].bbox == [50, 140, 900, 220]
    table_blk = res.blocks[2]
    assert table_blk.bbox == [50, 250, 900, 500]
    assert table_blk.table_rows == [["项目", "数值"], ["绝缘电阻", "1000MΩ"]]
    assert "<table>" in table_blk.html
    assert res.blocks[3].kind == "formula"
    assert res.blocks[3].angle == 90
    assert res.blocks[3].bbox == [100, 550, 800, 650]
    failed_blk = res.blocks[4]
    assert failed_blk.failed is True
    assert failed_blk.text == ""
    assert failed_blk.bbox == [100, 700, 800, 800]
    assert res.blocks[5].kind == "furniture"
    assert all(blk.bbox != [0, 0, 1000, 1000] for blk in res.blocks)
    assert "主设备绝缘电阻" in res.plain_text()
    assert "页脚密级标记" not in res.plain_text()
    md = res.to_markdown()
    assert "## 第5章 设备台账" in md
    assert "| 项目 | 数值 |" in md
    assert "$I = U / R$" in md

    # 批量提取路径调用 aio_batch_two_step_extract 并保持页序
    batch_client = FakeMineruClient(lambda call_idx, _img: [{"type": "text", "bbox": [0.1, 0.1, 0.9, 0.2], "angle": 0, "content": f"batch-{call_idx}"}])
    batch_provider = MinerUProvider(mineru_client=batch_client)
    batch_results = asyncio.run(
        batch_provider.parse_pages_batch([(1, valid_png), (2, _make_png_bytes((200, 200, 200)))]),
    )
    assert len(batch_client.batch_calls) == 1
    assert len(batch_client.batch_calls[0]) == 2
    assert [item.page_no for item in batch_results] == [1, 2]
    assert [item.plain_text() for item in batch_results] == ["batch-1", "batch-2"]


def test_pr15_ac04_preview_cache_writeback_records_pypdfium2(
    isolated_db: Path,
    isolated_rustfs_local_dir: Path,
) -> None:
    """[PR15-AC04] pypdfium2 渲染的 PDF 页预览必须写回 DocPack 缓存并被下一次预览命中。"""
    del isolated_db
    app = create_ingest_app(BaseConfig(ENV="test", KB_OFFLINE_STRICT=True, RUSTFS_LOCAL_DIR=str(isolated_rustfs_local_dir)))
    pdf_bytes = _build_mixed_text_pdf([("Visible digital page content for preview cache writeback.", "")])
    headers = {"X-Tenant-ID": "tenant-pr15-prev", "X-KB-ID": "kb-pr15-prev"}

    with TestClient(app) as client:
        submit = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=headers,
            json={
                "title": "preview_cache.pdf",
                "content_base64": base64.b64encode(pdf_bytes).decode("ascii"),
                "mime_type": "application/pdf",
            },
        )
        assert submit.status_code == 200, submit.text
        doc_data = submit.json()["data"]
        assert doc_data["ingest_status"] == "COMPLETED"

        first = client.get(f"/v1/documents/{doc_data['doc_uid']}/pages/1/preview", headers=headers)
        assert first.status_code == 200, first.text
        assert first.headers["content-type"].startswith("image/png")
        assert first.headers["x-preview-renderer"] == "pypdfium2"
        assert first.content.startswith(b"\x89PNG\r\n\x1a\n")

        storage: RustFSClient = app.state.rustfs_client
        cache_key = build_page_preview_key(doc_data["doc_uid"], 1, 1, build_uid=doc_data["build_uid"])
        assert asyncio.run(storage.exists(storage.bucket_docpack, cache_key)) is True

        second = client.get(f"/v1/documents/{doc_data['doc_uid']}/pages/1/preview", headers=headers)
        assert second.status_code == 200
        assert second.headers["x-preview-renderer"] == "rustfs_cache"
        assert second.content == first.content


def test_pr15_ac04_streaming_pdf_precheck_strips_invisible_3tr_ocr_layer(tmp_path: Path) -> None:
    """[PR15-AC04] 流式文件预检必须剥离 3 Tr 隐形 OCR 文本，避免将纯扫描页误判为数字页。"""
    pure_invisible_pdf = _build_mixed_text_pdf([("", "INVISIBLE_ONLY_OCR_LAYER_12345")])
    invisible_path = tmp_path / "pure_invisible.pdf"
    invisible_path.write_bytes(pure_invisible_pdf)
    with pytest.raises(CustomException) as pure_exc:
        precheck_upload_file(
            invisible_path,
            byte_size=len(pure_invisible_pdf),
            mime_type="application/pdf",
            max_upload_bytes=20 * 1024 * 1024,
            vision_providers=[],
            vision_policy="strict",
            filename="pure_invisible.pdf",
        )
    assert pure_exc.value.status_code == 422
    assert pure_exc.value.custom_code == 42201
    assert "纯扫描 PDF" in pure_exc.value.detail

    mixed_pdf = _build_mixed_text_pdf(
        [
            ("Visible digital page one content long enough", ""),
            ("", "INVISIBLE_SCAN_PAGE_TWO_OCR_LAYER_67890"),
        ],
    )
    mixed_path = tmp_path / "mixed_invisible.pdf"
    mixed_path.write_bytes(mixed_pdf)
    with pytest.raises(CustomException) as mixed_exc:
        precheck_upload_file(
            mixed_path,
            byte_size=len(mixed_pdf),
            mime_type="application/pdf",
            max_upload_bytes=20 * 1024 * 1024,
            vision_providers=[],
            vision_policy="strict",
            filename="mixed_invisible.pdf",
        )
    assert mixed_exc.value.status_code == 422
    assert mixed_exc.value.custom_code == 42205

    warnings = precheck_upload_file(
        mixed_path,
        byte_size=len(mixed_pdf),
        mime_type="application/pdf",
        max_upload_bytes=20 * 1024 * 1024,
        vision_providers=[],
        vision_policy="allow_partial",
        filename="mixed_invisible.pdf",
    )
    assert len(warnings) == 1
    assert warnings[0]["code"] == "PARTIAL_VISION_SKIPPED"
    assert warnings[0]["total_pages"] == 2
    assert warnings[0]["scan_pages"] == 1


def test_pr15_ac04_webp_registration_and_multipage_tiff_per_frame_payloads(
    isolated_db: Path,
    isolated_rustfs_local_dir: Path,
) -> None:
    """[PR15-AC04] WEBP 全链路注册并触发视觉解析；多页 TIFF 按帧输出独立 PNG 载荷避免分页混淆。"""
    del isolated_db
    app = create_ingest_app(BaseConfig(ENV="test", KB_OFFLINE_STRICT=True, RUSTFS_LOCAL_DIR=str(isolated_rustfs_local_dir)))
    payloads: list[dict[str, Any]] = []

    def _transport(payload: dict[str, Any]) -> dict[str, Any]:
        payloads.append(dict(payload))
        raw = base64.b64decode(payload["file"])
        with Image.open(io.BytesIO(raw)) as img:
            rgb = img.convert("RGB")
            r, _g, b = rgb.getpixel((rgb.width // 2, rgb.height // 2))
        if r > b + 40:
            label = "TIFF-FRAME-RED"
        elif b > r + 40:
            label = "TIFF-FRAME-BLUE"
        else:
            label = "WEBP-OCR-OK"
        return paddle_layout_response(
            [
                [
                    paddle_block("doc_title", f"视觉识别 {label}", [40, 40, 900, 120]),
                    paddle_block("text", f"正文内容 {label}", [40, 140, 900, 260]),
                ],
            ],
        )

    webp_buf = io.BytesIO()
    Image.new("RGB", (40, 30), (40, 180, 40)).save(webp_buf, format="WEBP")
    webp_bytes = webp_buf.getvalue()
    tiff_bytes = _make_multipage_tiff_bytes([(210, 40, 40), (40, 40, 210)])
    headers = {"X-Tenant-ID": "tenant-pr15-img", "X-KB-ID": "kb-pr15-img"}

    with TestClient(app) as client:
        app.state.vision_registry.register(PaddleOCRProvider(transport=_transport))

        resp_webp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=headers,
            json={
                "title": "scan.webp",
                "content_base64": base64.b64encode(webp_bytes).decode("ascii"),
                "mime_type": "image/webp",
            },
        )
        assert resp_webp.status_code == 200, resp_webp.text
        webp_data = resp_webp.json()["data"]
        assert webp_data["ingest_status"] == "COMPLETED"
        assert len(payloads) == 1
        assert payloads[0]["fileType"] == 1
        assert payloads[0]["visualize"] is False
        assert payloads[0]["restructurePages"] is False
        assert base64.b64decode(payloads[0]["file"]) == webp_bytes
        webp_chunks = client.get(f"/v1/documents/{webp_data['doc_uid']}/chunks", headers=headers).json()["data"]["records"]
        assert "WEBP-OCR-OK" in "\n".join(c["chunk_text"] for c in webp_chunks)

        resp_tiff = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=headers,
            json={
                "title": "multi_frame.tiff",
                "content_base64": base64.b64encode(tiff_bytes).decode("ascii"),
                "mime_type": "image/tiff",
            },
        )
        assert resp_tiff.status_code == 200, resp_tiff.text
        tiff_data = resp_tiff.json()["data"]
        assert tiff_data["ingest_status"] == "COMPLETED"
        assert len(payloads) == 3
        tiff_payloads = payloads[1:]
        frame_bytes = [base64.b64decode(p["file"]) for p in tiff_payloads]
        assert all(p["fileType"] == 1 for p in tiff_payloads)
        assert all(p["visualize"] is False and p["restructurePages"] is False for p in tiff_payloads)
        assert all(raw.startswith(b"\x89PNG\r\n\x1a\n") for raw in frame_bytes)
        assert frame_bytes[0] != frame_bytes[1]
        with Image.open(io.BytesIO(frame_bytes[0])) as frame0:
            assert frame0.convert("RGB").getpixel((0, 0)) == (210, 40, 40)
        with Image.open(io.BytesIO(frame_bytes[1])) as frame1:
            assert frame1.convert("RGB").getpixel((0, 0)) == (40, 40, 210)
        tiff_run = client.get(f"/v1/runs/{tiff_data['run_uid']}", headers=headers).json()["data"]
        assert tiff_run["checkpoint"]["vision_metrics"]["provider_calls"] == 2
        assert tiff_run["checkpoint"]["vision_metrics"]["resolved_pages"] == 2
        assert tiff_run["checkpoint"]["vision_metrics"]["cache_hits"] == 0
        tiff_chunks = client.get(f"/v1/documents/{tiff_data['doc_uid']}/chunks", headers=headers).json()["data"]["records"]
        merged_tiff_text = "\n".join(c["chunk_text"] for c in tiff_chunks)
        assert "TIFF-FRAME-RED" in merged_tiff_text
        assert "TIFF-FRAME-BLUE" in merged_tiff_text


def test_pr15_ac04_expanded_colspan_kv_header_split_and_detail_guard() -> None:
    """[PR15-AC04] 复合表头经 colspan 展开为等宽行后仍正确切分 KV 表头与多列明细表。"""
    html = (
        "<table>"
        '<tr><th>设备名称</th><th colspan="2">1号主设备</th></tr>'
        '<tr><th>电压等级</th><th colspan="2">110kV</th></tr>'
        "<tr><th>编号</th><th>试验项目</th><th>结论</th></tr>"
        "<tr><td>YB-01</td><td>绝缘电阻</td><td>合格</td></tr>"
        "<tr><td>YB-02</td><td>介损</td><td>合格</td></tr>"
        "</table>"
    )
    grid = parse_html_table_to_grid(html)
    assert grid is not None
    rows = grid.to_expanded_rows()
    assert rows[0] == ["设备名称", "1号主设备", "1号主设备"]
    assert rows[1] == ["电压等级", "110kV", "110kV"]
    assert rows[2] == ["编号", "试验项目", "结论"]

    detail_rows = [
        ["编号", "试验项目", "结论"],
        ["YB-01", "绝缘电阻", "合格"],
        ["YB-02", "介损", "合格"],
    ]
    kv_header, detail_grid = split_kv_header_and_detail_grid(grid)
    assert kv_header == {"设备名称": "1号主设备", "电压等级": "110kV"}
    assert detail_grid.to_expanded_rows() == detail_rows

    # 无 span 元数据的等宽网格也能识别已展开的复合表头行
    plain_grid = _grid_from_rows(rows, page_no=1, explicit_vmerge_only=False)
    assert plain_grid is not None
    kv_no_meta, detail_no_meta = split_kv_header_and_detail_grid(plain_grid)
    assert kv_no_meta == {"设备名称": "1号主设备", "电压等级": "110kV"}
    assert detail_no_meta.to_expanded_rows() == detail_rows

    # 单列填充空串的展开行同样可识别
    assert _extract_kv_pair_from_row(["设备名称", "1号主设备", ""], row_index=0) == ("设备名称", "1号主设备")
    assert _extract_kv_pair_from_row(["编号", "试验项目", "结论"], row_index=2) is None

    # 明细表首行有效列头不足 3 个时不得误切分
    guard_grid = _grid_from_rows(
        [
            ["设备名称", "1号主设备", "1号主设备"],
            ["编号", "项目", "编号"],
            ["1", "2", "3"],
        ],
        page_no=1,
        explicit_vmerge_only=False,
    )
    assert guard_grid is not None
    kv_guard, rows_guard = split_kv_header_and_detail_grid(guard_grid)
    assert kv_guard is None
    assert rows_guard.to_expanded_rows()[0] == ["设备名称", "1号主设备", "1号主设备"]

    # 仅 2 列明细表不得误判为 KV + 明细组合
    two_col_grid = _grid_from_rows(
        [
            ["数据表头", "说明"],
            ["字段A", "含义A"],
        ],
        page_no=1,
        explicit_vmerge_only=False,
    )
    assert two_col_grid is not None
    kv_two_col, rows_two_col = split_kv_header_and_detail_grid(two_col_grid)
    assert kv_two_col is None
    assert rows_two_col.to_expanded_rows() == [["数据表头", "说明"], ["字段A", "含义A"]]


def test_pr15_ac05_zero_legacy_cutover_and_lossless_table_html() -> None:
    """[PR15-AC05] 删除与切换清单全仓零残留，表格 HTML 输出无损保留合并拓扑且防 XSS。"""
    forbidden_tokens = [
        "MODEL_VISION_" + "PROTOCOL",
        "MODEL_VISION_" + "VLM_NAME",
        "MODEL_PADDLEOCR_" + "NAME",
        "MODEL_MINERU_" + "NAME",
        "/v1/vision/" + "mineru",
        "/v1/vision/" + "paddleocr",
        "/v1/vision/" + "qwen-vlm",
        "use_openai_" + "chat",
    ]
    scan_paths: list[Path] = list((_REPO_ROOT / "app").rglob("*.py")) + list((_REPO_ROOT / "tests").rglob("*.py"))
    scan_paths.extend(
        path
        for path in (
            _REPO_ROOT / ".env.example",
            _REPO_ROOT / ".env.compose.example",
            _REPO_ROOT / "docker-compose.yml",
            _REPO_ROOT / "pyproject.toml",
        )
        if path.is_file()
    )
    this_file = Path(__file__).resolve()
    for path in scan_paths:
        if path.resolve() == this_file:
            continue
        content = path.read_text(encoding="utf-8", errors="ignore")
        for token in forbidden_tokens:
            assert token not in content, f"退役视觉配置/协议残留: {token} in {path.relative_to(_REPO_ROOT)}"

    # 扁平整页契约字段与旧假框字段已彻底移除
    fields = VisionPageResult.model_fields
    assert "blocks" in fields
    assert "text" not in fields
    assert "tables" not in fields

    # _collect_table_html_entries 使用 TableGrid.to_html 无损输出 rowspan/colspan 与 HTML 转义
    grid_html = (
        "<table>"
        "<caption>参数 &lt;表&gt;</caption>"
        '<tr><th rowspan="2">指标</th><th colspan="2">取值 &amp; 单位</th></tr>'
        "<tr><th>下限</th><th>上限</th></tr>"
        "<tr><td>延迟 | 抖动</td><td>&lt;10ms&gt;</td><td>50ms</td></tr>"
        "</table>"
    )
    grid = parse_html_table_to_grid(grid_html)
    assert grid is not None
    table_node = DOMNode(
        node_id="n-table-1",
        parent_id=None,
        kind="table",
        title="参数 <表>",
        text="",
        page_no=1,
        table_grid=grid,
    )
    dom = UnifiedDOM(doc_title="参数文档", std_series_key=None, std_year=None, is_draft=False, root_nodes=[table_node])
    entries = _collect_table_html_entries(dom)
    assert list(entries) == ["tables/table_1.html"]
    html_text = entries["tables/table_1.html"].decode("utf-8")
    assert "<caption>参数 &lt;表&gt;</caption>" in html_text
    assert 'rowspan="2"' in html_text
    assert 'colspan="2"' in html_text
    assert "&lt;10ms&gt;" in html_text
    assert "&amp; 单位" in html_text
    assert "延迟 | 抖动" in html_text
    assert "<10ms>" not in html_text
    reparsed = parse_html_table_to_grid(html_text)
    assert reparsed is not None
    assert reparsed.title == "参数 <表>"
    assert reparsed.to_expanded_rows() == grid.to_expanded_rows()
    assert reparsed.to_span_meta() == grid.to_span_meta()

    # 无 table_grid 的旧式 Markdown 表格节点不再反向拆分为结构化表格
    raw_node = DOMNode(
        node_id="n-table-2",
        parent_id=None,
        kind="table",
        title="无结构化表格",
        text="| 名称 | 说明 |\n| --- | --- |\n| <img src=x onerror=alert(1)> | A & B |",
        page_no=1,
    )
    dom_fallback = UnifiedDOM(doc_title="兜底", std_series_key=None, std_year=None, is_draft=False, root_nodes=[raw_node])
    assert _collect_table_html_entries(dom_fallback) == {}
