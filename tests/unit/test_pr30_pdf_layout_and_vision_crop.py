# -*- coding: utf-8 -*-
"""PR30 数字 PDF 版面阅读顺序、字号信号、三线表、XObject 抽图与扫描页裁图贯通测试（PR30-AC01..AC05）。"""

from __future__ import annotations

import asyncio
import hashlib
import io
import zlib
from typing import Any

import pikepdf
from PIL import Image, ImageDraw

from app.components.builtin import build_ingest_handlers, ensure_builtin_operators_registered
from app.core.enums import BBoxPrecision
from app.documents.decoders import decode_pdf
from app.documents.pdf_layout import order_pdf_entries_xycut
from app.integrations.vision_spi import VisionBlock, VisionPageResult, VisionProviderKind, VisionProviderRegistry
from app.pipelines.compiler import compile_pipeline
from app.pipelines.contracts import DOMNode, IndexBundle, SourceRef
from app.pipelines.executor import execute_pipeline
from app.pipelines.registry import OperatorRegistry
from app.pipelines.templates import DEFAULT_PDF_INGEST_PIPELINE


def _make_source(filename: str, raw_bytes: bytes, mime_type: str = "application/pdf") -> SourceRef:
    digest = hashlib.sha256(raw_bytes).hexdigest()
    return SourceRef(
        filename=filename,
        mime_type=mime_type,
        sha256=digest,
        size_bytes=len(raw_bytes),
        raw_bytes=raw_bytes,
        object_key=f"raw/{digest[:8]}/{filename}",
    )


def _walk_dom_nodes(nodes: list[DOMNode]) -> list[DOMNode]:
    out: list[DOMNode] = []
    for node in nodes:
        out.append(node)
        if node.children:
            out.extend(_walk_dom_nodes(node.children))
    return out


def _build_two_column_pdf() -> bytes:
    """构造顶部通栏标题 + 左右双栏段落的数字 PDF（内容流刻意按行交错输出以验证 XY-Cut）。"""
    pdf = pikepdf.new()
    page = pdf.add_blank_page(page_size=(595, 842))
    f_bold = pikepdf.Dictionary(Type=pikepdf.Name.Font, Subtype=pikepdf.Name.Type1, BaseFont=pikepdf.Name("/Helvetica-Bold"))
    f_reg = pikepdf.Dictionary(Type=pikepdf.Name.Font, Subtype=pikepdf.Name.Type1, BaseFont=pikepdf.Name("/Helvetica"))
    page.Resources = pikepdf.Dictionary(Font=pikepdf.Dictionary(FB=f_bold, FR=f_reg))

    ops = [
        # 通栏标题：宽度覆盖 x=[50, 540]（归一化宽度约 820 >= 620 且跨中线 [420, 580]）
        b"BT /FB 16 Tf 50 780 Td (Distributed Storage Engine Technical Design Specification Document) Tj ET",
        # 左右双栏 4 行，刻意按行交错写入内容流
        b"BT /FR 10 Tf 50 710 Td (Left column paragraph one alpha) Tj ET",
        b"BT /FR 10 Tf 330 710 Td (Right column paragraph one first) Tj ET",
        b"BT /FR 10 Tf 50 680 Td (Left column paragraph two beta) Tj ET",
        b"BT /FR 10 Tf 330 680 Td (Right column paragraph two second) Tj ET",
        b"BT /FR 10 Tf 50 650 Td (Left column paragraph three gamma) Tj ET",
        b"BT /FR 10 Tf 330 650 Td (Right column paragraph three third) Tj ET",
        b"BT /FR 10 Tf 50 620 Td (Left column paragraph four delta) Tj ET",
        b"BT /FR 10 Tf 330 620 Td (Right column paragraph four fourth) Tj ET",
    ]
    page.Contents = pdf.make_stream(b"\n".join(ops))
    buf = io.BytesIO()
    pdf.save(buf)
    return buf.getvalue()


def _build_typographic_heading_pdf() -> bytes:
    """构造无任何数字编号、仅靠 18pt/14pt 粗体与 10.5pt 正文区分层级的数字 PDF。"""
    pdf = pikepdf.new()
    page = pdf.add_blank_page(page_size=(595, 842))
    f_bold = pikepdf.Dictionary(Type=pikepdf.Name.Font, Subtype=pikepdf.Name.Type1, BaseFont=pikepdf.Name("/Helvetica-Bold"))
    f_reg = pikepdf.Dictionary(Type=pikepdf.Name.Font, Subtype=pikepdf.Name.Type1, BaseFont=pikepdf.Name("/Helvetica"))
    page.Resources = pikepdf.Dictionary(Font=pikepdf.Dictionary(FB=f_bold, FR=f_reg))

    ops = [
        b"BT /FB 18 Tf 60 770 Td (System Architecture Overview) Tj ET",
        b"BT /FR 10.5 Tf 60 740 Td (This section introduces the core design principles of the modular service.) Tj ET",
        b"BT /FR 10.5 Tf 60 720 Td (All components communicate through explicit versioned data contracts.) Tj ET",
        b"BT /FB 14 Tf 60 680 Td (Storage Engine Design) Tj ET",
        b"BT /FR 10.5 Tf 60 655 Td (Metadata and state transitions are persisted in relational tables.) Tj ET",
        b"BT /FR 10.5 Tf 60 635 Td (Binary artifacts are stored in object storage with content digests.) Tj ET",
        b"BT /FB 18 Tf 60 590 Td (Deployment Strategy) Tj ET",
        b"BT /FR 10.5 Tf 60 565 Td (Services support isolated intranet deployment with bounded budgets.) Tj ET",
        b"BT /FR 10.5 Tf 60 545 Td (Monitoring probes expose queue depth and tail latency metrics.) Tj ET",
    ]
    page.Contents = pdf.make_stream(b"\n".join(ops))
    buf = io.BytesIO()
    pdf.save(buf)
    return buf.getvalue()


def _build_three_line_table_pdf() -> bytes:
    """构造标准三线表 PDF（仅顶线、表头分隔线、底线 3 条横线，无任何竖线）。"""
    pdf = pikepdf.new()
    page = pdf.add_blank_page(page_size=(595, 842))
    f_reg = pikepdf.Dictionary(Type=pikepdf.Name.Font, Subtype=pikepdf.Name.Type1, BaseFont=pikepdf.Name("/Helvetica"))
    page.Resources = pikepdf.Dictionary(Font=pikepdf.Dictionary(F1=f_reg))

    ops = [
        b"BT /F1 12 Tf 60 795 Td (Benchmark Summary Table) Tj ET",
        # 仅 3 条水平横线（无竖线）
        b"q 1 w 60 760 m 520 760 l S 60 730 m 520 730 l S 60 650 m 520 650 l S Q",
        b"BT /F1 11 Tf 70 740 Td (Model) Tj 160 0 Td (Accuracy) Tj 160 0 Td (Latency) Tj ET",
        b"BT /F1 11 Tf 70 705 Td (Baseline) Tj 160 0 Td (82.4%) Tj 160 0 Td (18ms) Tj ET",
        b"BT /F1 11 Tf 70 675 Td (Proposed) Tj 160 0 Td (91.7%) Tj 160 0 Td (12ms) Tj ET",
    ]
    page.Contents = pdf.make_stream(b"\n".join(ops))
    buf = io.BytesIO()
    pdf.save(buf)
    return buf.getvalue()


def _build_two_column_prose_with_rules_pdf() -> bytes:
    """构造带装饰横线的纯双栏长段落正文 PDF，用于验证三线表防误报护栏。"""
    pdf = pikepdf.new()
    page = pdf.add_blank_page(page_size=(595, 842))
    f_reg = pikepdf.Dictionary(Type=pikepdf.Name.Font, Subtype=pikepdf.Name.Type1, BaseFont=pikepdf.Name("/Helvetica"))
    page.Resources = pikepdf.Dictionary(Font=pikepdf.Dictionary(F1=f_reg))

    ops = [
        b"q 1 w 50 780 m 540 780 l S 50 750 m 540 750 l S 50 560 m 540 560 l S Q",
        b"BT /F1 9 Tf 55 720 Td (This long academic prose explains distributed consensus.) Tj ET",
        b"BT /F1 9 Tf 315 720 Td (Meanwhile the right column discusses failure recovery.) Tj ET",
        b"BT /F1 9 Tf 55 690 Td (Each replica persists log entries before replying safely.) Tj ET",
        b"BT /F1 9 Tf 315 690 Td (Bounded retry queues prevent cascading worker overload.) Tj ET",
        b"BT /F1 9 Tf 55 640 Td (Snapshot compaction reduces replay latency on restart.) Tj ET",
        b"BT /F1 9 Tf 315 640 Td (Deterministic tests validate invariants under partition.) Tj ET",
    ]
    page.Contents = pdf.make_stream(b"\n".join(ops))
    buf = io.BytesIO()
    pdf.save(buf)
    return buf.getvalue()


def _make_diagram_pil_image(width: int, height: int) -> Image.Image:
    """绘制含多色方框与连线的非纯色示意图（避免被 figure_triage 判为纯色装饰微图）。"""
    img = Image.new("RGB", (width, height), (255, 255, 255))
    draw = ImageDraw.Draw(img)
    step_x = max(20, width // 5)
    for idx in range(4):
        x0 = 12 + idx * step_x
        y0 = 16 + (idx % 2) * max(12, height // 4)
        x1 = min(width - 8, x0 + max(16, step_x - 16))
        y1 = min(height - 8, y0 + max(16, height // 3))
        draw.rectangle([x0, y0, x1, y1], fill=(40 + idx * 45, 110, 220 - idx * 30), outline=(10, 10, 10), width=2)
        draw.line([x1, (y0 + y1) // 2, min(width - 4, x1 + 18), (y0 + y1) // 2], fill=(200, 40, 40), width=3)
    return img


def _build_digital_pdf_with_xobject_images() -> bytes:
    """构造含充足正文、1 张 120x80 大图 XObject 与 1 张 16x16 装饰微图 XObject 的数字 PDF。"""
    pdf = pikepdf.new()
    page = pdf.add_blank_page(page_size=(595, 842))
    f_reg = pikepdf.Dictionary(Type=pikepdf.Name.Font, Subtype=pikepdf.Name.Type1, BaseFont=pikepdf.Name("/Helvetica"))

    big_img = _make_diagram_pil_image(120, 80)
    big_stream = pikepdf.Stream(
        pdf,
        zlib.compress(big_img.tobytes()),
        Type=pikepdf.Name.XObject,
        Subtype=pikepdf.Name.Image,
        Width=120,
        Height=80,
        ColorSpace=pikepdf.Name.DeviceRGB,
        BitsPerComponent=8,
        Filter=pikepdf.Name.FlateDecode,
    )
    tiny_img = Image.new("RGB", (16, 16), (30, 80, 160))
    tiny_stream = pikepdf.Stream(
        pdf,
        zlib.compress(tiny_img.tobytes()),
        Type=pikepdf.Name.XObject,
        Subtype=pikepdf.Name.Image,
        Width=16,
        Height=16,
        ColorSpace=pikepdf.Name.DeviceRGB,
        BitsPerComponent=8,
        Filter=pikepdf.Name.FlateDecode,
    )

    page.Resources = pikepdf.Dictionary(
        Font=pikepdf.Dictionary(F1=f_reg),
        XObject=pikepdf.Dictionary(ImBig=big_stream, ImTiny=tiny_stream),
    )
    ops = [
        b"BT /F1 12 Tf 60 770 Td (Chapter 1 Data Pipeline Architecture and Processing Components Overview) Tj ET",
        b"BT /F1 10 Tf 60 740 Td (This digital PDF page contains ample visible body text so it is classified as a native page.) Tj ET",
        b"q 16 0 0 16 60 790 cm /ImTiny Do Q",
        b"q 240 0 0 160 120 480 cm /ImBig Do Q",
        b"BT /F1 10 Tf 60 440 Td (Figure 1 shows the end-to-end processing topology from ingestion to indexing.) Tj ET",
    ]
    page.Contents = pdf.make_stream(b"\n".join(ops))
    buf = io.BytesIO()
    pdf.save(buf)
    return buf.getvalue()


def _build_scan_pdf_with_diagram_page() -> bytes:
    """构造 1 页纯扫描 PDF：整页 800x1000 图像，在 [100, 250, 700, 650] 绘制清晰示意图。"""
    canvas = Image.new("RGB", (800, 1000), (255, 255, 255))
    diagram = _make_diagram_pil_image(600, 400)
    canvas.paste(diagram, (100, 250))

    pdf = pikepdf.new()
    page = pdf.add_blank_page(page_size=(595, 842))
    img_stream = pikepdf.Stream(
        pdf,
        zlib.compress(canvas.tobytes()),
        Type=pikepdf.Name.XObject,
        Subtype=pikepdf.Name.Image,
        Width=800,
        Height=1000,
        ColorSpace=pikepdf.Name.DeviceRGB,
        BitsPerComponent=8,
        Filter=pikepdf.Name.FlateDecode,
    )
    page.Resources = pikepdf.Dictionary(XObject=pikepdf.Dictionary(ImPage=img_stream))
    page.Contents = pdf.make_stream(b"q 595 0 0 842 0 0 cm /ImPage Do Q\n")
    buf = io.BytesIO()
    pdf.save(buf)
    return buf.getvalue()


# ---------------------------------------------------------------------------
# PR30-AC01: 递归 XY-Cut 多栏阅读顺序
# ---------------------------------------------------------------------------


def test_pr30_ac01_two_column_pdf_xycut_reading_order() -> None:
    """PR30-AC01: 合成双栏 PDF 通栏标题居首，左栏全部段落连续排在右栏之前；三栏与单栏均稳定。"""
    raw_pdf = _build_two_column_pdf()
    dom = decode_pdf(raw_pdf)

    para_texts = [node.text for node in dom.root_nodes if node.kind == "paragraph"]
    assert len(para_texts) == 9
    assert para_texts[0].startswith("Distributed Storage Engine")

    left_texts = para_texts[1:5]
    right_texts = para_texts[5:9]
    assert left_texts == [
        "Left column paragraph one alpha",
        "Left column paragraph two beta",
        "Left column paragraph three gamma",
        "Left column paragraph four delta",
    ]
    assert right_texts == [
        "Right column paragraph one first",
        "Right column paragraph two second",
        "Right column paragraph three third",
        "Right column paragraph four fourth",
    ]

    # 额外验证 3 栏递归拆分与单栏零误切
    three_col_entries = [
        ([50, 40, 950, 80], 0, "banner"),
        ([50, 120, 290, 150], 0, "c1-1"),
        ([370, 120, 610, 150], 0, "c2-1"),
        ([690, 120, 930, 150], 0, "c3-1"),
        ([50, 180, 290, 210], 0, "c1-2"),
        ([370, 180, 610, 210], 0, "c2-2"),
        ([690, 180, 930, 210], 0, "c3-2"),
        ([50, 240, 290, 270], 0, "c1-3"),
        ([370, 240, 610, 270], 0, "c2-3"),
        ([690, 240, 930, 270], 0, "c3-3"),
    ]
    assert order_pdf_entries_xycut(three_col_entries) == [
        "banner",
        "c1-1",
        "c1-2",
        "c1-3",
        "c2-1",
        "c2-2",
        "c2-3",
        "c3-1",
        "c3-2",
        "c3-3",
    ]

    single_col_entries = [
        ([80, 300, 880, 330], 0, "line-3"),
        ([80, 100, 880, 130], 0, "line-1"),
        ([80, 200, 880, 230], 0, "line-2"),
    ]
    assert order_pdf_entries_xycut(single_col_entries) == ["line-1", "line-2", "line-3"]


# ---------------------------------------------------------------------------
# PR30-AC02: 数字 PDF 字号与加粗信号驱动无编号标题层级树
# ---------------------------------------------------------------------------


def test_pr30_ac02_digital_pdf_font_size_and_bold_heading_tree() -> None:
    """PR30-AC02: 无编号数字 PDF 提取准确 font_size_pt/is_bold，经组装与修复生成层级标题树。"""
    raw_pdf = _build_typographic_heading_pdf()
    raw_dom = decode_pdf(raw_pdf)

    by_text = {node.text: node for node in raw_dom.root_nodes if node.kind == "paragraph"}
    assert by_text["System Architecture Overview"].font_size_pt == 18.0
    assert by_text["System Architecture Overview"].is_bold is True
    assert by_text["Storage Engine Design"].font_size_pt == 14.0
    assert by_text["Storage Engine Design"].is_bold is True
    assert by_text["Deployment Strategy"].font_size_pt == 18.0
    assert by_text["Deployment Strategy"].is_bold is True
    assert by_text["This section introduces the core design principles of the modular service."].font_size_pt == 10.5
    assert by_text["This section introduces the core design principles of the modular service."].is_bold is False

    raw_dom.source = _make_source("architecture_spec.pdf", raw_pdf)
    handlers = build_ingest_handlers(
        doc_title="Architecture Spec",
        tenant_id="tenant-pr30",
        kb_id="kb-pr30",
        doc_uid="doc-pr30-ac02",
        doc_version=1,
        build_uid="build-pr30-ac02",
        vision_policy="strict",
        vision_resolver=None,
        vision_registry=None,
    )
    assembled = asyncio.run(handlers["dom.assemble@1.0.0"](raw_dom, {}, {"tenant_id": "tenant-pr30"}))
    repaired = handlers["structure.repair@1.0.0"](assembled, {}, {"tenant_id": "tenant-pr30"})

    top_headings = [node for node in repaired.root_nodes if node.kind == "heading"]
    assert [h.title for h in top_headings] == ["System Architecture Overview", "Deployment Strategy"]
    assert all(h.level == 1 for h in top_headings)

    # 14pt 粗体子标题应作为 level=2 挂载在第一个 18pt 标题下
    sub_headings = [child for child in top_headings[0].children if child.kind == "heading"]
    assert len(sub_headings) == 1
    assert sub_headings[0].title == "Storage Engine Design"
    assert sub_headings[0].level == 2
    assert any("relational tables" in c.text for c in sub_headings[0].children)


# ---------------------------------------------------------------------------
# PR30-AC03: 三线表有界二阶段检出与双栏正文防误报
# ---------------------------------------------------------------------------


def test_pr30_ac03_three_line_table_and_two_column_no_false_positive() -> None:
    """PR30-AC03: 3 条横线无竖线三线表检出为 3x3 TableGrid；纯双栏正文（含装饰横线）零误报。"""
    three_line_dom = decode_pdf(_build_three_line_table_pdf())
    tables = [node for node in three_line_dom.root_nodes if node.kind == "table"]
    assert len(tables) == 1
    grid = tables[0].table_grid
    assert grid is not None
    assert grid.num_rows == 3
    assert grid.num_cols == 3
    expanded = grid.to_expanded_rows()
    assert expanded[0] == ["Model", "Accuracy", "Latency"]
    assert expanded[1] == ["Baseline", "82.4%", "18ms"]
    assert expanded[2] == ["Proposed", "91.7%", "12ms"]

    # 纯双栏长正文 PDF（即使含 3 条横线）绝不可误检为表格
    prose_dom = decode_pdf(_build_two_column_prose_with_rules_pdf())
    prose_tables = [node for node in prose_dom.root_nodes if node.kind == "table"]
    assert prose_tables == []
    assert len([node for node in prose_dom.root_nodes if node.kind == "paragraph"]) >= 4


# ---------------------------------------------------------------------------
# PR30-AC04: 图文混排数字 PDF 内嵌 XObject 图片抽取
# ---------------------------------------------------------------------------


def test_pr30_ac04_digital_pdf_embedded_xobject_image_extraction() -> None:
    """PR30-AC04: 图文混排数字 PDF 抽取 >=48x48 大图 XObject 注册进 dom.assets，过滤 16x16 微图。"""
    dom = decode_pdf(_build_digital_pdf_with_xobject_images())
    assert len(dom.pages) == 1
    assert dom.pages[0].is_scan_page is False

    assert len(dom.assets) == 1
    asset = next(iter(dom.assets.values()))
    assert asset.width == 120
    assert asset.height == 80
    assert asset.mime_type == "image/png"

    figures = [node for node in dom.root_nodes if node.kind == "figure"]
    assert len(figures) == 1
    fig = figures[0]
    assert fig.asset_ref == f"assets/{asset.filename}"
    assert fig.meta.get("asset_id") == asset.asset_id
    assert fig.precision == BBoxPrecision.EXACT_ELEMENT


# ---------------------------------------------------------------------------
# PR30-AC05: 扫描页 figure/chart 按框裁图贯通 PR28 pdf-multimodal DAG -> vision.figure_parse
# ---------------------------------------------------------------------------


class _FakePageAndElementVisionProvider:
    """同时支持整页解析与元素级 VLM 精解的双角色测试桩。"""

    kind: VisionProviderKind = VisionProviderKind.QWEN_VLM
    model_ver: str = "vlm-pr30-test"

    def __init__(self) -> None:
        self.page_calls: int = 0
        self.element_calls: list[dict[str, Any]] = []

    def is_available(self) -> bool:
        return True

    async def parse_page(
        self,
        image_bytes: bytes,
        *,
        page_no: int,
        mime_type: str = "image/png",
        tenant_id: str = "",
        kb_id: str = "",
        prompt: str | None = None,
        max_tokens: int | None = None,
        **kwargs: Any,
    ) -> VisionPageResult:
        del mime_type, tenant_id, kb_id, max_tokens, kwargs
        # 有 prompt 时为 vision.figure_parse 发起的元素级 VLM 调用；无 prompt 时为整页视觉解析
        if prompt:
            self.element_calls.append({"page_no": page_no, "bytes_len": len(image_bytes), "prompt": prompt})
            return VisionPageResult(
                page_no=page_no,
                blocks=[
                    VisionBlock(
                        kind="paragraph",
                        text="系统数据流向图：采集节点经消息队列流向解析服务并写入检索索引。",
                    ),
                ],
                provider_kind=self.kind,
            )

        self.page_calls += 1
        return VisionPageResult(
            page_no=page_no,
            blocks=[
                VisionBlock(kind="heading", title="1 系统总体框图", text="", level=1, bbox=[60, 40, 620, 90]),
                # 合法图框：面积占比 750*400 / 1_000_000 = 30%，位于 [1.5%, 90%]
                VisionBlock(kind="chart", title="图1 系统数据流向图", text="", bbox=[125, 250, 875, 650]),
                # 噪点微框：面积占比 40*40 = 0.16% < 1.5%，不应裁切
                VisionBlock(kind="figure", title="", text="", bbox=[10, 10, 50, 50]),
                # 整页壳框：面积占比 990*990 = 98% > 90%，不应裁切
                VisionBlock(kind="figure", title="", text="", bbox=[5, 5, 995, 995]),
                VisionBlock(kind="paragraph", text="图1 展示了核心数据流的端到端处理过程。", bbox=[60, 700, 900, 760]),
            ],
            provider_kind=self.kind,
        )


def test_pr30_ac05_scan_pdf_vision_crop_to_figure_parse_e2e() -> None:
    """PR30-AC05: 扫描页经完整 pdf-multimodal DAG，vision.page_parse 裁图并释放整页图，vision.figure_parse 自动调 VLM。"""
    scan_pdf = _build_scan_pdf_with_diagram_page()
    provider = _FakePageAndElementVisionProvider()
    vis_registry = VisionProviderRegistry(providers=[provider])

    op_registry = ensure_builtin_operators_registered(OperatorRegistry())
    compiled = compile_pipeline(DEFAULT_PDF_INGEST_PIPELINE, registry=op_registry)
    handlers = build_ingest_handlers(
        doc_title="scan_diagram.pdf",
        tenant_id="tenant-pr30",
        kb_id="kb-pr30",
        doc_uid="doc-pr30-scan",
        doc_version=1,
        build_uid="build-pr30-scan",
        vision_policy="strict",
        vision_resolver=None,
        vision_registry=vis_registry,
    )

    bundle, traces = asyncio.run(
        execute_pipeline(
            compiled=compiled,
            initial_input=_make_source("scan_diagram.pdf", scan_pdf),
            handlers=handlers,
            context={"tenant_id": "tenant-pr30"},
        ),
    )

    assert isinstance(bundle, IndexBundle)
    trace_ops = [trace.op for trace in traces]
    assert trace_ops.index("vision.page_parse@1.0.0") < trace_ops.index("dom.assemble@1.0.0")
    assert trace_ops.index("structure.repair@1.0.0") < trace_ops.index("vision.figure_parse@1.0.0")

    # 扫描页整页图像必须在裁图后照常释放
    assert len(bundle.dom.pages) == 1
    assert bundle.dom.pages[0].image_bytes is None

    # 仅 30% 的合法 chart 框被裁入 dom.assets（噪点框与整页壳框均被拦截）
    assert len(bundle.dom.assets) == 1
    cropped_asset = next(iter(bundle.dom.assets.values()))
    assert cropped_asset.width >= 48
    assert cropped_asset.height >= 48
    assert cropped_asset.mime_type == "image/png"

    # 下游 vision.figure_parse 必须自动调用假 VLM 并将图解写入对应 figure 节点
    assert provider.page_calls == 1
    assert len(provider.element_calls) == 1

    all_nodes = _walk_dom_nodes(bundle.dom.root_nodes)
    cropped_figures = [n for n in all_nodes if n.kind == "figure" and n.meta.get("cropped_from_vision_page") is True]
    assert len(cropped_figures) == 1
    fig_node = cropped_figures[0]
    assert fig_node.meta.get("vision_block_kind") == "chart"
    assert fig_node.asset_ref == f"assets/{cropped_asset.filename}"
    assert "系统数据流向图：采集节点经消息队列流向解析服务并写入检索索引" in fig_node.text
    assert any("采集节点经消息队列流向解析服务" in chunk.chunk_text for chunk in bundle.chunks)


def test_generality_scale_invariant_pdf_line_merge_and_medium_font_not_bold() -> None:
    """通用性回归：24pt 宽字距单栏标题合并为一行、10pt 双栏保持分栏、Medium(500) 字体不误判加粗。"""
    from app.documents.decoders import _coalesce_pdfium_line_items
    from app.documents.pdf_layout import _BOLD_FONT_NAME_RE

    # 1) 24pt 单栏标题（高 34，两段间距 60 < 34*2.4=82）：应合并为完整标题
    title_items = [
        {"text": "第一章", "bbox": [120, 80, 260, 114]},
        {"text": "总则", "bbox": [320, 80, 410, 114]},
    ]
    merged_title = _coalesce_pdfium_line_items(title_items)
    assert len(merged_title) == 1
    assert merged_title[0]["text"] == "第一章 总则"

    # 2) 10pt 双栏正文（高 14，栏间距 45 > max(34, 14*2.4)=34）：不得跨栏合并
    two_col_items = [
        {"text": "Left column sentence", "bbox": [80, 200, 460, 214]},
        {"text": "Right column sentence", "bbox": [505, 200, 890, 214]},
    ]
    kept_two_col = _coalesce_pdfium_line_items(two_col_items)
    assert len(kept_two_col) == 2

    # 3) 正文常用的 Medium(500) 字体不得误判为粗体，真正 Bold/SimHei 应命中
    assert _BOLD_FONT_NAME_RE.search("NotoSansCJK-Medium") is None
    assert _BOLD_FONT_NAME_RE.search("PingFangSC-Medium") is None
    assert _BOLD_FONT_NAME_RE.search("NotoSansCJK-Bold") is not None
    assert _BOLD_FONT_NAME_RE.search("SimHei") is not None
