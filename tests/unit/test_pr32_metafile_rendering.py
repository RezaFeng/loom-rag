# -*- coding: utf-8 -*-
"""PR32 Stage 1C 单元测试：WMF/EMF 矢量图元光栅化与按资产证据级告警清理。"""

from __future__ import annotations

import asyncio
import hashlib
import io
import struct
import threading
from typing import Any

import metafile_render
import pytest
from PIL import Image, ImageDraw

from app.components.parsing.context import IngestRuntimeDeps
from app.components.parsing.vision_figure import run_vision_figure_parse
from app.core.custom_exception import CustomException
from app.core.enums import BBoxPrecision, ContentLayer, VisionProviderKind
from app.documents import figure_triage as figure_triage_module
from app.documents.figure_triage import (
    DEFAULT_MAX_FIGURE_PIXELS,
    FigureCandidate,
    FigureTier,
    analyze_image_metrics,
    classify_figure_tier,
    is_wmf_or_emf_asset,
    render_metafile_to_png,
)
from app.integrations.vision_spi import QwenVlmFallbackProvider, VisionProviderRegistry
from app.pipelines.contracts import DocumentPage, DOMNode, MediaAsset, UnifiedDOM


def _make_placeable_wmf_diagram(width: int = 320, height: int = 240, *, inch: int = 200) -> bytes:
    """构造含网格线的有效 16-bit Placeable WMF 工程简图（具备足够边缘密度触发 VLM/OCR 分诊）。"""
    apm_body = struct.pack("<IHhhhhHI", 0x9AC6CDD7, 0, 0, 0, width, height, inch, 0)
    checksum = 0
    for word in struct.unpack("<10H", apm_body):
        checksum ^= word
    apm_hdr = apm_body + struct.pack("<H", checksum)

    recs: list[bytes] = [
        struct.pack("<IHhh", 5, 0x020B, 0, 0),  # META_SETWINDOWORG
        struct.pack("<IHhh", 5, 0x020C, height, width),  # META_SETWINDOWEXT
    ]
    # 绘制外框与网格矩形，确保光栅化后的 PNG 拥有明显边缘梯度（不会被误筛为低熵装饰图）
    recs.extend(struct.pack("<IHhhhh", 7, 0x041B, height - step, width - step, step, step) for step in range(10, min(width, height) // 2, 16))
    recs.append(struct.pack("<IH", 3, 0x0000))  # META_EOF

    records_bytes = b"".join(recs)
    total_words = (18 + len(records_bytes)) // 2
    wmf_hdr = struct.pack("<HHHIHIH", 1, 9, 0x0300, total_words, 0, 7, 0)
    return apm_hdr + wmf_hdr + records_bytes


def _make_emf_diagram(width: int = 320, height: int = 240, *, dpi: int = 200) -> bytes:
    """构造含多组矩形框的有效 32-bit EMF 工程简图。"""
    recs: list[bytes] = [
        struct.pack("<IIiiii", 43, 24, step, step, width - step, height - step)  # EMR_RECTANGLE
        for step in range(10, min(width, height) // 2, 16)
    ]
    recs.append(struct.pack("<IIIII", 14, 20, 0, 16, 20))  # EMR_EOF

    records_bytes = b"".join(recs)
    total_bytes = 88 + len(records_bytes)
    frame_w = int(width * 2540 / dpi)
    frame_h = int(height * 2540 / dpi)
    emr_header = struct.pack(
        "<II4i4iIIIIHHIII2i2i",
        1,
        88,
        0,
        0,
        width,
        height,
        0,
        0,
        frame_w,
        frame_h,
        0x464D4520,
        0x00010000,
        total_bytes,
        1 + len(recs),
        1,
        0,
        0,
        0,
        0,
        1920,
        1080,
        320,
        180,
    )
    return emr_header + records_bytes


def _make_ole_attachment_emf(filename_chunks: list[str]) -> bytes:
    """构造携带 EMR_EXTTEXTOUTW 内嵌附件文件名的 OLE 图标 EMF 字节流。"""
    body = bytearray()
    y_cursor = 10
    for text in filename_chunks:
        utf16 = text.encode("utf-16-le")
        pad = (4 - (len(utf16) % 4)) % 4
        rsize = 76 + len(utf16) + pad
        rec = bytearray(rsize)
        struct.pack_into("<II", rec, 0, 84, rsize)  # EMR_EXTTEXTOUTW
        struct.pack_into("<iiii", rec, 8, 10, y_cursor, 140, y_cursor + 18)
        struct.pack_into("<II", rec, 44, len(text), 76)
        rec[76 : 76 + len(utf16)] = utf16
        body.extend(rec)
        y_cursor += 20
    body.extend(struct.pack("<IIIII", 14, 20, 0, 16, 20))  # EMR_EOF

    total_bytes = 88 + len(body)
    header = struct.pack(
        "<II4i4iIIIIHHIII2i2i",
        1,
        88,
        0,
        0,
        180,
        120,
        0,
        0,
        2286,
        1524,
        0x464D4520,
        0x00010000,
        total_bytes,
        1 + len(filename_chunks) + 1,
        1,
        0,
        0,
        0,
        0,
        1920,
        1080,
        320,
        180,
    )
    return header + bytes(body)


def _make_normal_png_diagram(width: int = 320, height: int = 240) -> bytes:
    """构造具备足够边缘与色彩信息的普通 PNG 工程图。"""
    img = Image.new("RGB", (width, height), (255, 255, 255))
    draw = ImageDraw.Draw(img)
    for step in range(12, min(width, height) // 2, 18):
        draw.rectangle([step, step, width - step, height - step], outline=(20, 60, 180), width=2)
    draw.line([(0, 0), (width, height)], fill=(200, 30, 30), width=3)
    draw.line([(0, height), (width, 0)], fill=(30, 150, 40), width=3)
    buf = io.BytesIO()
    img.save(buf, format="PNG")
    return buf.getvalue()


def _make_asset(
    asset_id: str,
    raw: bytes,
    *,
    mime_type: str,
    filename: str,
    is_vector_metafile: bool,
) -> MediaAsset:
    return MediaAsset(
        asset_id=asset_id,
        sha256=hashlib.sha256(raw).hexdigest(),
        mime_type=mime_type,
        image_bytes=raw,
        filename=filename,
        is_vector_metafile=is_vector_metafile,
    )


def _make_deps(doc_title: str, *, vision_registry: VisionProviderRegistry | None = None) -> IngestRuntimeDeps:
    return IngestRuntimeDeps(
        tenant_id="tenant-pr32",
        kb_id="kb-pr32",
        doc_uid="doc-pr32",
        doc_version=1,
        build_uid="build-pr32",
        doc_title=doc_title,
        vision_registry=vision_registry,
    )


def _make_figure_node(node_id: str, asset: MediaAsset, *, caption: str = "", page_no: int = 1) -> DOMNode:
    return DOMNode(
        node_id=node_id,
        parent_id=None,
        kind="figure",
        title=caption,
        text="",
        layer=ContentLayer.BODY,
        page_no=page_no,
        precision=BBoxPrecision.PAGE_ANCHOR,
        asset_ref=f"assets/{asset.filename}",
        meta={
            "asset_id": asset.asset_id,
            "asset_path": f"assets/{asset.filename}",
            "is_vector_metafile": asset.is_vector_metafile,
            "caption": caption,
        },
    )


def test_render_placeable_wmf_to_png() -> None:
    """[PR32-1C] 有效 16-bit Placeable WMF 应通过 metafile-render 内存光栅化为有效 PNG。"""
    wmf_bytes = _make_placeable_wmf_diagram(320, 240)
    assert is_wmf_or_emf_asset(wmf_bytes, "image/x-wmf", "diagram.wmf") is True

    png_bytes = render_metafile_to_png(wmf_bytes)
    assert png_bytes.startswith(b"\x89PNG\r\n\x1a\n")
    with Image.open(io.BytesIO(png_bytes)) as img:
        assert img.size == (320, 240)


def test_render_emf_to_png() -> None:
    """[PR32-1C] 有效 32-bit EMF 应通过 metafile-render 内存光栅化为有效 PNG。"""
    emf_bytes = _make_emf_diagram(300, 200)
    assert is_wmf_or_emf_asset(emf_bytes, "image/x-emf", "schematic.emf") is True

    png_bytes = render_metafile_to_png(emf_bytes)
    assert png_bytes.startswith(b"\x89PNG\r\n\x1a\n")
    with Image.open(io.BytesIO(png_bytes)) as img:
        assert img.size == (300, 200)


def test_oversized_metafile_hits_pixel_limit_raises_41302() -> None:
    """[PR32-1C] 超出像素上限的矢量图元必须抛出 413/41302，且在 vision_figure 中严禁静默吞掉。"""
    wmf_bytes = _make_placeable_wmf_diagram(320, 240)

    # 1) 显式 max_pixels 门禁
    with pytest.raises(CustomException) as exc_info:
        render_metafile_to_png(wmf_bytes, max_pixels=10_000)
    assert exc_info.value.status_code == 413
    assert exc_info.value.custom_code == 41302

    # 2) 超出 DEFAULT_MAX_FIGURE_PIXELS（64_000_000）的声明尺寸
    huge_emf = _make_emf_diagram(9_000, 9_000)
    assert 9_000 * 9_000 > DEFAULT_MAX_FIGURE_PIXELS
    with pytest.raises(CustomException) as huge_exc:
        render_metafile_to_png(huge_emf)
    assert huge_exc.value.status_code == 413
    assert huge_exc.value.custom_code == 41302

    # 3) vision_figure 不得静默吞掉 413/41302
    huge_asset = _make_asset("asset-huge", huge_emf, mime_type="image/x-emf", filename="asset-huge.emf", is_vector_metafile=True)
    dom = UnifiedDOM(
        doc_title="超大矢量图测试",
        std_series_key=None,
        std_year=None,
        is_draft=False,
        root_nodes=[_make_figure_node("n-huge", huge_asset, caption="图1 超大图")],
        pages=[DocumentPage(page_no=1)],
        assets={huge_asset.asset_id: huge_asset},
        warnings=[{"code": "OFFICE_VECTOR_METAFILE", "asset_id": "asset-huge", "page_no": 1}],
    )
    with pytest.raises(CustomException) as dom_exc:
        asyncio.run(run_vision_figure_parse(dom, {}, {}, _make_deps(dom.doc_title)))
    assert dom_exc.value.status_code == 413
    assert dom_exc.value.custom_code == 41302


def test_ole_attachment_icon_zero_cost_preservation() -> None:
    """[PR32-1C] OLE 附件图标 EMF 保持零成本提取文件名，不触发光栅化且清除对应 OFFICE_VECTOR_METAFILE 告警。"""
    ole_emf = _make_ole_attachment_emf(["风险管控措", "施清单.docx"])
    ole_asset = _make_asset("asset-ole", ole_emf, mime_type="image/x-emf", filename="asset-ole.emf", is_vector_metafile=True)
    node = _make_figure_node("n-ole", ole_asset, caption="附件图标")
    dom = UnifiedDOM(
        doc_title="OLE 附件保留测试",
        std_series_key=None,
        std_year=None,
        is_draft=False,
        root_nodes=[node],
        pages=[DocumentPage(page_no=1)],
        assets={ole_asset.asset_id: ole_asset},
        warnings=[{"code": "OFFICE_VECTOR_METAFILE", "asset_id": "asset-ole", "page_no": 1}],
    )

    metrics = asyncio.run(run_vision_figure_parse(dom, {}, {}, _make_deps(dom.doc_title)))
    assert node.text == "[内嵌附件: 风险管控措施清单.docx]"
    assert dom.assets["asset-ole"].mime_type == "image/x-emf"
    assert metrics["wmf_converted_count"] == 0
    assert metrics["wmf_failed_count"] == 0
    assert metrics["element_zero_cost_xml"] == 1
    assert metrics["element_degraded_placeholders"] == 0
    assert not any(w.get("code") == "OFFICE_VECTOR_METAFILE" for w in dom.warnings)


def test_corrupt_wmf_graceful_degradation_retains_warning_and_counts_placeholder() -> None:
    """[PR32-1C] 损坏 WMF 字节在 render_metafile_to_png 抛明确异常，在 vision_figure 中按资产降级并保留告警。"""
    corrupt_wmf = b"\xd7\xcd\xc6\x9a" + b"\x00\xff" * 16
    with pytest.raises((metafile_render.MetafileError, ValueError)):
        render_metafile_to_png(corrupt_wmf)

    corrupt_asset = _make_asset(
        "asset-corrupt",
        corrupt_wmf,
        mime_type="image/x-wmf",
        filename="asset-corrupt.wmf",
        is_vector_metafile=True,
    )
    node = _make_figure_node("n-corrupt", corrupt_asset, caption="图1 损坏力学图")
    dom = UnifiedDOM(
        doc_title="损坏 WMF 降级测试",
        std_series_key=None,
        std_year=None,
        is_draft=False,
        root_nodes=[node],
        pages=[DocumentPage(page_no=1)],
        assets={corrupt_asset.asset_id: corrupt_asset},
        warnings=[{"code": "OFFICE_VECTOR_METAFILE", "asset_id": "asset-corrupt", "page_no": 1}],
    )

    metrics = asyncio.run(run_vision_figure_parse(dom, {}, {}, _make_deps(dom.doc_title)))
    assert metrics["wmf_converted_count"] == 0
    assert metrics["wmf_failed_count"] == 1
    assert metrics["element_degraded_placeholders"] == 1
    assert "矢量图元光栅化失败" in node.text
    retained_vector_warnings = [w for w in dom.warnings if w.get("code") == "OFFICE_VECTOR_METAFILE"]
    assert len(retained_vector_warnings) == 1
    assert retained_vector_warnings[0]["asset_id"] == "asset-corrupt"


def test_five_figure_mixed_document_per_asset_evidence_level_alert_clearing() -> None:
    """[PR32-1C] 五图混合单文档验收：仅真正解决的矢量图清除告警，空返回/失败矢量图必须保留告警并计入降级占位。"""
    # Figure A: OLE attachment icon EMF (zero-cost text ok -> warning cleared)
    asset_a = _make_asset(
        "asset-a",
        _make_ole_attachment_emf(["附件1-安全规范.pdf"]),
        mime_type="image/x-emf",
        filename="asset-a.emf",
        is_vector_metafile=True,
    )
    # Figure B: valid Placeable WMF -> PNG + vision returns non-empty markdown (warning cleared)
    asset_b = _make_asset(
        "asset-b",
        _make_placeable_wmf_diagram(320, 240),
        mime_type="image/x-wmf",
        filename="asset-b.wmf",
        is_vector_metafile=True,
    )
    # Figure C: valid 32-bit EMF -> PNG + vision returns empty markdown (warning RETAINED, counted in degraded)
    asset_c = _make_asset(
        "asset-c",
        _make_emf_diagram(300, 220),
        mime_type="image/x-emf",
        filename="asset-c.emf",
        is_vector_metafile=True,
    )
    # Figure D: corrupt WMF -> render fails (warning RETAINED, counted in degraded)
    asset_d = _make_asset(
        "asset-d",
        b"\xd7\xcd\xc6\x9a" + b"\xde\xad\xbe\xef" * 8,
        mime_type="image/x-wmf",
        filename="asset-d.wmf",
        is_vector_metafile=True,
    )
    # Figure E: normal PNG (unaffected)
    asset_e = _make_asset(
        "asset-e",
        _make_normal_png_diagram(320, 240),
        mime_type="image/png",
        filename="asset-e.png",
        is_vector_metafile=False,
    )

    node_a = _make_figure_node("n-a", asset_a, caption="附件A")
    node_b = _make_figure_node("n-b", asset_b, caption="图B 力学计算简图")
    node_c = _make_figure_node("n-c", asset_c, caption="图C 电气接线示意图")
    node_d = _make_figure_node("n-d", asset_d, caption="图D 损坏示意图")
    node_e = _make_figure_node("n-e", asset_e, caption="图E 现场结构示意图")

    dom = UnifiedDOM(
        doc_title="五图混合工程文档",
        std_series_key=None,
        std_year=None,
        is_draft=False,
        root_nodes=[node_a, node_b, node_c, node_d, node_e],
        pages=[DocumentPage(page_no=1)],
        assets={
            asset_a.asset_id: asset_a,
            asset_b.asset_id: asset_b,
            asset_c.asset_id: asset_c,
            asset_d.asset_id: asset_d,
            asset_e.asset_id: asset_e,
        },
        warnings=[
            {"code": "OFFICE_VECTOR_METAFILE", "asset_id": "asset-a", "mime_type": "image/x-emf", "page_no": 1},
            {"code": "OFFICE_VECTOR_METAFILE", "asset_id": "asset-b", "mime_type": "image/x-wmf", "page_no": 1},
            {"code": "OFFICE_VECTOR_METAFILE", "asset_id": "asset-c", "mime_type": "image/x-emf", "page_no": 1},
            {"code": "OFFICE_VECTOR_METAFILE", "asset_id": "asset-d", "mime_type": "image/x-wmf", "page_no": 1},
        ],
    )

    def _vlm_transport(payload: dict[str, Any]) -> dict[str, Any]:
        # 通过提示词中的图题区分 B / C / E
        messages = payload.get("messages") or []
        prompt_text = ""
        for msg in messages:
            content = msg.get("content")
            if isinstance(content, list):
                for part in content:
                    if isinstance(part, dict) and part.get("type") == "text":
                        prompt_text += str(part.get("text") or "")
            elif isinstance(content, str):
                prompt_text += content

        if "图B" in prompt_text:
            return {"choices": [{"message": {"content": "【图中标注与参数】主梁跨度 1500mm，最大弯矩 12.5kN·m。"}}]}
        if "图C" in prompt_text:
            return {"choices": [{"message": {"content": "   "}}]}
        if "图E" in prompt_text:
            return {"choices": [{"message": {"content": "【图中标注与参数】正常 PNG 构件立杆间距 900mm。"}}]}
        return {"choices": [{"message": {"content": "fallback"}}]}

    registry = VisionProviderRegistry(
        providers=[QwenVlmFallbackProvider(transport=_vlm_transport)],
    )
    assert registry.list_kinds() == [VisionProviderKind.QWEN_VLM]

    metrics = asyncio.run(
        run_vision_figure_parse(
            dom,
            {},
            {},
            _make_deps(dom.doc_title, vision_registry=registry),
        ),
    )

    # 资产 A: OLE 附件零成本保留，告警已清除
    assert node_a.text == "[内嵌附件: 附件1-安全规范.pdf]"
    assert dom.assets["asset-a"].mime_type == "image/x-emf"

    # 资产 B: WMF 转 PNG 并获非空 VLM Markdown，告警已清除
    assert dom.assets["asset-b"].mime_type == "image/png"
    assert dom.assets["asset-b"].image_bytes.startswith(b"\x89PNG\r\n\x1a\n")
    assert dom.assets["asset-b"].width == 320
    assert dom.assets["asset-b"].height == 240
    assert dom.assets["asset-b"].is_vector_metafile is False
    assert node_b.meta["is_vector_metafile"] is False
    assert node_b.meta["content_type"] == "image/png"
    assert node_b.asset_ref == "assets/asset-b.png"
    assert "最大弯矩 12.5kN·m" in node_b.text

    # 资产 C: EMF 转 PNG 成功但视觉返回为空，告警必须保留并计入降级占位
    assert dom.assets["asset-c"].mime_type == "image/png"
    assert "视觉返回为空" in node_c.text

    # 资产 D: 损坏 WMF 光栅化失败，告警必须保留并计入降级占位
    assert "矢量图元光栅化失败" in node_d.text

    # 资产 E: 普通 PNG 正常解析不受影响
    assert "立杆间距 900mm" in node_e.text

    # 告警按资产精准清理：A & B 清除，C & D 保留
    remaining_vector_ids = {w["asset_id"] for w in dom.warnings if w.get("code") == "OFFICE_VECTOR_METAFILE"}
    assert remaining_vector_ids == {"asset-c", "asset-d"}

    # 指标精准核对
    assert metrics["element_degraded_placeholders"] == 2
    assert metrics["wmf_converted_count"] == 2
    assert metrics["wmf_failed_count"] == 1
    assert metrics["wmf_vision_resolved_count"] == 1
    assert metrics["wmf_vision_unresolved_count"] == 1
    assert dom.metrics["vision_figure"] == metrics


def test_rasterized_wmf_without_vision_retains_warning_and_counts_unresolved() -> None:
    """[PR32-1C] WMF 转 PNG 成功但未配置视觉模型时，不得误清 OFFICE_VECTOR_METAFILE 告警。"""
    asset_wmf = _make_asset(
        "asset-novis",
        _make_placeable_wmf_diagram(320, 240),
        mime_type="image/x-wmf",
        filename="asset-novis.wmf",
        is_vector_metafile=True,
    )
    node = _make_figure_node("n-novis", asset_wmf, caption="图1 无视觉模型简图")
    dom = UnifiedDOM(
        doc_title="无视觉模型回退测试",
        std_series_key=None,
        std_year=None,
        is_draft=False,
        root_nodes=[node],
        pages=[DocumentPage(page_no=1)],
        assets={asset_wmf.asset_id: asset_wmf},
        warnings=[{"code": "OFFICE_VECTOR_METAFILE", "asset_id": "asset-novis", "page_no": 1}],
    )

    metrics = asyncio.run(run_vision_figure_parse(dom, {}, {}, _make_deps(dom.doc_title)))
    assert dom.assets["asset-novis"].mime_type == "image/png"
    assert metrics["wmf_converted_count"] == 1
    assert metrics["wmf_vision_resolved_count"] == 0
    assert metrics["wmf_vision_unresolved_count"] == 1
    assert metrics["element_degraded_placeholders"] == 1
    assert any(w.get("code") == "OFFICE_VECTOR_METAFILE" and w.get("asset_id") == "asset-novis" for w in dom.warnings)


def _pack_placeable_wmf(width: int, height: int, records: list[bytes], *, inch: int = 200, num_objects: int = 4) -> bytes:
    """按给定逻辑画布与 GDI 记录列表封装标准 16-bit Placeable WMF。"""
    apm_body = struct.pack("<IHhhhhHI", 0x9AC6CDD7, 0, 0, 0, width, height, inch, 0)
    checksum = 0
    for word in struct.unpack("<10H", apm_body):
        checksum ^= word
    apm_hdr = apm_body + struct.pack("<H", checksum)
    records_bytes = b"".join(records)
    total_words = (18 + len(records_bytes)) // 2
    max_record_words = max(len(r) // 2 for r in records)
    wmf_hdr = struct.pack("<HHHIHIH", 1, 9, 0x0300, total_words, num_objects, max_record_words, 0)
    return apm_hdr + wmf_hdr + records_bytes


def test_autocad_placeable_wmf_anisotropic_viewport_and_palette_handle_index() -> None:
    """[PR32-1C] AutoCAD Placeable WMF（MM_ANISOTROPIC 无 SetViewportExt + CreatePalette 占位索引）应渲染为非空白白底 RGB 图且不误判装饰图。"""
    w, h = 320, 240
    # META_SETMAPMODE(8 = MM_ANISOTROPIC)
    rec_mapmode = struct.pack("<IHH", 4, 0x0103, 8)
    # META_SETWINDOWORG(0, 0) & META_SETWINDOWEXT(2400, 3200) —— 故意不写 META_SETVIEWPORTEXT
    rec_worg = struct.pack("<IHhh", 5, 0x020B, 0, 0)
    rec_wext = struct.pack("<IHhh", 5, 0x020C, 2400, 3200)
    # META_CREATEPALETTE (0x00F7) 占据句柄 0（必须保留槽位，避免后续 pen 偏移）
    rec_palette = struct.pack("<IHHH", 5, 0x00F7, 0x0300, 0)
    # META_CREATEPENINDIRECT (0x02FA): style=0 (PS_SOLID), width=(30, 0), color=RGB(10, 20, 180) -> 句柄 1
    rec_pen = struct.pack("<IHHHHI", 8, 0x02FA, 0, 30, 0, 0x00B4140A)
    # META_SELECTOBJECT (0x012D): 选中句柄 1（刚创建的实线笔）
    rec_select_pen = struct.pack("<IHH", 4, 0x012D, 1)
    # 在 3200x2400 逻辑坐标系中绘制多组网格框
    rect_recs = [struct.pack("<IHhhhh", 7, 0x041B, 2400 - step, 3200 - step, step, step) for step in range(100, 1100, 160)]
    rec_eof = struct.pack("<IH", 3, 0x0000)

    wmf_bytes = _pack_placeable_wmf(
        w,
        h,
        [rec_mapmode, rec_worg, rec_wext, rec_palette, rec_pen, rec_select_pen, *rect_recs, rec_eof],
        num_objects=2,
    )
    png_bytes = render_metafile_to_png(wmf_bytes)
    assert png_bytes.startswith(b"\x89PNG\r\n\x1a\n")
    with Image.open(io.BytesIO(png_bytes)) as img:
        assert img.mode == "RGB"
        assert img.size == (w, h)

    fig_metrics = analyze_image_metrics(png_bytes, "image/png")
    assert fig_metrics.edge_density > 0.015
    decision = classify_figure_tier(
        FigureCandidate(
            asset_id="autocad-1",
            sha256="c" * 64,
            mime_type="image/png",
            image_bytes=png_bytes,
            caption="图1 支架力学计算简图",
        ),
        fig_metrics,
    )
    assert decision.tier != FigureTier.SKIP_DECORATIVE


def test_autocad_placeable_wmf_collinear_polygon_fill_does_not_crash() -> None:
    """[PR32-1C] 含退化共线 3 点实心填充 META_POLYGON 的 Placeable WMF 应跳过退化填充并正常输出 PNG，不抛 MetafileMalformedError。"""
    w, h = 240, 180
    rec_worg = struct.pack("<IHhh", 5, 0x020B, 0, 0)
    rec_wext = struct.pack("<IHhh", 5, 0x020C, h, w)
    # META_CREATEBRUSHINDIRECT (0x02FC): style=0 (BS_SOLID), color=RGB(0, 0, 0), hatch=0 -> 句柄 0
    rec_brush = struct.pack("<IHHIH", 7, 0x02FC, 0, 0x00000000, 0)
    rec_select_brush = struct.pack("<IHH", 4, 0x012D, 0)
    # META_POLYGON (0x0324): 3 个共线点 (20, 90), (220, 90), (120, 90)
    rec_collinear_poly = struct.pack("<IHHhhhhhh", 10, 0x0324, 3, 20, 90, 220, 90, 120, 90)
    # 附带一个正常矩形框保证输出非空
    rec_rect = struct.pack("<IHhhhh", 7, 0x041B, 160, 220, 20, 20)
    rec_eof = struct.pack("<IH", 3, 0x0000)

    wmf_bytes = _pack_placeable_wmf(
        w,
        h,
        [rec_worg, rec_wext, rec_brush, rec_select_brush, rec_collinear_poly, rec_rect, rec_eof],
        num_objects=1,
    )
    png_bytes = render_metafile_to_png(wmf_bytes)
    assert png_bytes.startswith(b"\x89PNG\r\n\x1a\n")
    with Image.open(io.BytesIO(png_bytes)) as img:
        assert img.mode == "RGB"
        assert img.size == (w, h)


def _make_standard_non_placeable_wmf(width: int, height: int) -> bytes:
    """构造无 Placeable 头的标准 16-bit WMF（prepare_metafile().pixel_size 为 None）。"""
    records = [
        struct.pack("<IHhh", 5, 0x020B, 0, 0),  # META_SETWINDOWORG
        struct.pack("<IHhh", 5, 0x020C, height, width),  # META_SETWINDOWEXT
        struct.pack("<IHhhhh", 7, 0x041B, height - 10, width - 10, 10, 10),  # META_RECTANGLE
        struct.pack("<IH", 3, 0x0000),  # META_EOF
    ]
    records_bytes = b"".join(records)
    total_words = (18 + len(records_bytes)) // 2
    max_record_words = max(len(r) // 2 for r in records)
    wmf_hdr = struct.pack("<HHHIHIH", 1, 9, 0x0300, total_words, 0, max_record_words, 0)
    return wmf_hdr + records_bytes


def test_render_metafile_to_png_concurrent_threads_never_mutate_max_image_pixels(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """[PR32-R05] 多线程并发调用 render_metafile_to_png 时严禁修改全局 Image.MAX_IMAGE_PIXELS。"""
    wmf_bytes = _make_placeable_wmf_diagram(320, 240)
    monkeypatch.setattr(Image, "MAX_IMAGE_PIXELS", DEFAULT_MAX_FIGURE_PIXELS)
    assert Image.MAX_IMAGE_PIXELS == 64_000_000

    orig_open = Image.open
    barrier = threading.Barrier(2, timeout=5.0)
    observed_limits: list[int | None] = []
    observed_lock = threading.Lock()

    def _barrier_open(*args: Any, **kwargs: Any) -> Any:
        barrier.wait()
        with observed_lock:
            observed_limits.append(Image.MAX_IMAGE_PIXELS)
        return orig_open(*args, **kwargs)

    monkeypatch.setattr(Image, "open", _barrier_open)

    results: list[bytes] = []
    errors: list[BaseException] = []

    def _worker(limit: int) -> None:
        try:
            out = render_metafile_to_png(wmf_bytes, max_pixels=limit)
            results.append(out)
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    t1 = threading.Thread(target=_worker, args=(2_000_000,))
    t2 = threading.Thread(target=_worker, args=(3_000_000,))
    t1.start()
    t2.start()
    t1.join(timeout=10.0)
    t2.join(timeout=10.0)

    assert not errors
    assert len(results) == 2
    assert observed_limits == [64_000_000, 64_000_000]
    assert Image.MAX_IMAGE_PIXELS == 64_000_000


def test_non_placeable_wmf_oversized_canvas_rejected_before_encode_document(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """[PR32-R05] 无 header.pixel_size 的标准 WMF 在 finalize() 画布超限时须在 encode_document 前直接抛 413/41302。"""
    std_wmf = _make_standard_non_placeable_wmf(400, 300)
    header = figure_triage_module.prepare_metafile(std_wmf, dpi=200, size_hint=None)
    assert header.pixel_size is None

    encode_calls = 0
    orig_encode = figure_triage_module.encode_document

    def _spy_encode(*args: Any, **kwargs: Any) -> Any:
        nonlocal encode_calls
        encode_calls += 1
        return orig_encode(*args, **kwargs)

    monkeypatch.setattr(figure_triage_module, "encode_document", _spy_encode)

    with pytest.raises(CustomException) as exc_info:
        render_metafile_to_png(std_wmf, max_pixels=10_000)

    assert exc_info.value.status_code == 413
    assert exc_info.value.custom_code == 41302
    assert encode_calls == 0


def test_doc15_wmf_verifier_rejects_ordinary_pngs_and_requires_exact_six_rasterized_assets() -> None:
    """[PR32-R08.2] 校验 WMF 验收脚本拒绝普通 PNG 顶替与缺失/占位降级，仅当权威 DOM 全部 6 张光栅化 WMF 均入块才通过。"""
    from scripts.benchmarks.pr32_stage2_eval import _evaluate_doc15_wmf_coverage

    ordinary_png_chunks = [
        {"chunk_uid": f"ord-{i}", "chunk_text": f"普通附图说明 (资产引用: assets/img_ordinary_{i:02d}.png) 结构尺寸 1200mm"} for i in range(6)
    ]

    # 反例 1: 空 DOM + 6 张普通 PNG -> 严禁通过（0 WMF）
    res_zero_wmf = _evaluate_doc15_wmf_coverage(
        doc_uid="doc-15",
        build_uid="b-1",
        dom_json={},
        asset_chunks=ordinary_png_chunks,
    )
    assert res_zero_wmf["discovered_wmf_asset_count"] == 0
    assert res_zero_wmf["covered_wmf_asset_count"] == 0
    assert res_zero_wmf["ordinary_non_wmf_png_count"] == 6
    assert res_zero_wmf["all_6_wmf_assets_covered"] is False

    wmf_refs = [f"assets/img_wmf_{i:02d}.png" for i in range(6)]
    authoritative_dom = {
        "root_nodes": [
            {
                "node_id": f"fig-{i}",
                "kind": "figure",
                "asset_ref": ref,
                "meta": {"rasterized_from_metafile": True, "asset_path": ref},
            }
            for i, ref in enumerate(wmf_refs)
        ]
        + [
            {
                "node_id": "fig-ordinary",
                "kind": "figure",
                "asset_ref": "assets/img_ordinary_00.png",
                "meta": {"rasterized_from_metafile": False},
            },
        ],
    }

    # 反例 2: 6 张权威 WMF 中仅 5 张入块 + 6 张普通 PNG -> 严禁通过
    five_wmf_chunks = [{"chunk_uid": f"wmf-{i}", "chunk_text": f"力学计算简图参数 (资产引用: {ref}) 立杆间距 900mm"} for i, ref in enumerate(wmf_refs[:5])]
    res_five_wmf = _evaluate_doc15_wmf_coverage(
        doc_uid="doc-15",
        build_uid="b-1",
        dom_json=authoritative_dom,
        asset_chunks=[*five_wmf_chunks, *ordinary_png_chunks],
    )
    assert res_five_wmf["discovered_wmf_asset_count"] == 6
    assert res_five_wmf["covered_wmf_asset_count"] == 5
    assert res_five_wmf["all_6_wmf_assets_covered"] is False

    # 反例 3: 6 张权威 WMF 均入块但其中 1 张含降级占位文本 -> 严禁通过
    degraded_sixth = {
        "chunk_uid": "wmf-5",
        "chunk_text": f"(资产引用: {wmf_refs[5]}) 无法直接光栅化，按题注占位降级",
    }
    res_degraded = _evaluate_doc15_wmf_coverage(
        doc_uid="doc-15",
        build_uid="b-1",
        dom_json=authoritative_dom,
        asset_chunks=[*five_wmf_chunks, degraded_sixth],
    )
    assert res_degraded["covered_wmf_asset_count"] == 5
    assert res_degraded["all_6_wmf_assets_covered"] is False

    # 反例 4 (PR32-R08.4): 单块仅堆叠 6 张 WMF 资产引用且无任何正文描述 -> 严禁通过
    only_refs_chunk = {
        "chunk_uid": "wmf-only-refs",
        "chunk_text": "\n".join(f"(资产引用: {ref})" for ref in wmf_refs),
    }
    res_only_refs = _evaluate_doc15_wmf_coverage(
        doc_uid="doc-15",
        build_uid="b-1",
        dom_json=authoritative_dom,
        asset_chunks=[only_refs_chunk],
    )
    assert res_only_refs["discovered_wmf_asset_count"] == 6
    assert res_only_refs["covered_wmf_asset_count"] == 0
    assert res_only_refs["all_6_wmf_assets_covered"] is False

    # 正例: 全部 6 张权威 WMF 资产均入块且含有效非占位内容 -> 通过
    clean_sixth = {
        "chunk_uid": "wmf-5",
        "chunk_text": f"主梁支座反力简图 (资产引用: {wmf_refs[5]}) 剪刀撑间距 1500mm",
    }
    res_clean = _evaluate_doc15_wmf_coverage(
        doc_uid="doc-15",
        build_uid="b-1",
        dom_json=authoritative_dom,
        asset_chunks=[*five_wmf_chunks, clean_sixth, *ordinary_png_chunks],
    )
    assert res_clean["discovered_wmf_asset_count"] == 6
    assert res_clean["covered_wmf_asset_count"] == 6
    assert res_clean["ordinary_non_wmf_png_count"] == 6
    assert res_clean["all_6_wmf_assets_covered"] is True
