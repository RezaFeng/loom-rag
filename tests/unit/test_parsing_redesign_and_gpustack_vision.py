# -*- coding: utf-8 -*-
# @Time    : 2026-12-25 22:18:00
# @Author  : yangyuexiong
# @File    : test_parsing_redesign_and_gpustack_vision.py
"""TOC 剥离、多信号伪标题否决、表格逻辑前向填充、跨页连续切块与 GPUStack OpenAI 多模态视觉回归测试。"""

import asyncio
import io
from typing import Any

from PIL import Image

from app.core.config import BaseConfig
from app.core.enums import ContentLayer, VisionProviderKind
from app.documents.chunker import chunk_unified_dom
from app.documents.figure_triage import (
    FigureCandidate,
    FigureTier,
    analyze_image_metrics,
    build_figure_prompt,
    plan_document_figure_budget,
    prepare_vlm_image_bytes,
)
from app.documents.structure_analyzer import (
    detect_heading_multisignal,
    is_pseudo_heading,
    repair_dom_structure,
)
from app.documents.table_span import compile_logical_table
from app.integrations.vision_spi import (
    PaddleOCRProvider,
    QwenVlmFallbackProvider,
    VisionProviderRegistry,
)
from app.pipelines.contracts import DOMNode, UnifiedDOM


def _make_png(width: int, height: int, *, colorful: bool = False) -> bytes:
    """生成指定尺寸与色彩复杂度的测试 PNG 图像字节。"""
    img = Image.new("RGB", (width, height), (255, 255, 255))
    pixels = img.load()
    if pixels is not None:
        for y in range(height):
            for x in range(width):
                if colorful:
                    pixels[x, y] = ((x * 7) % 256, (y * 11) % 256, ((x + y) * 5) % 256)
                elif (x + y) % 9 == 0:
                    pixels[x, y] = (20, 20, 20)
    buf = io.BytesIO()
    img.save(buf, format="PNG")
    return buf.getvalue()


def test_toc_demotion_pseudo_heading_veto_and_broken_heading_merge() -> None:
    """验证 TOC 降级至 FURNITURE、断标题合并、伪标题与条款正文否决以及 DOM 展平重建。"""
    # 模拟高支模方案.docx 与 安全规程.doc 的典型畸形 DOM
    dom = UnifiedDOM(
        doc_title="施工方案模板——110千伏北上设备站高支模方案（盘扣）.docx",
        std_series_key=None,
        std_year=None,
        is_draft=False,
        root_nodes=[
            DOMNode(node_id="n1", parent_id=None, kind="paragraph", title="", text="目 录", level=1, page_no=1),
            DOMNode(
                node_id="n2",
                parent_id=None,
                kind="paragraph",
                title="",
                text="第 1 章    工程概况.........................................................1",
                level=1,
                page_no=1,
            ),
            DOMNode(
                node_id="n3",
                parent_id=None,
                kind="paragraph",
                title="",
                text="第 2 章    编制依据.........................................................5",
                level=1,
                page_no=1,
            ),
            DOMNode(
                node_id="n4",
                parent_id=None,
                kind="heading",
                title="第1章 工程概况",
                text="",
                level=1,
                page_no=2,
                children=[
                    DOMNode(
                        node_id="n5",
                        parent_id="n4",
                        kind="heading",
                        title="1.1 工程基本情",
                        text="",
                        level=2,
                        page_no=2,
                        meta={"heading_source": "outline_lvl"},
                        children=[
                            DOMNode(node_id="n6", parent_id="n5", kind="paragraph", title="", text="况", level=3, page_no=2),
                            DOMNode(
                                node_id="n7",
                                parent_id="n5",
                                kind="heading",
                                title="本工程高支模架体采用盘扣式钢管脚手架搭设。",
                                text="",
                                level=2,
                                page_no=2,
                                meta={"heading_source": "outline_lvl"},
                                children=[
                                    DOMNode(
                                        node_id="n8",
                                        parent_id="n7",
                                        kind="heading",
                                        title="质量等级：合格。",
                                        text="",
                                        level=3,
                                        page_no=2,
                                        meta={"heading_source": "outline_lvl"},
                                    ),
                                    DOMNode(
                                        node_id="n9",
                                        parent_id="n7",
                                        kind="heading",
                                        title="2、测量人员施测前必须学习，熟悉施工图纸。",
                                        text="",
                                        level=3,
                                        page_no=2,
                                        meta={"heading_source": "outline_lvl"},
                                    ),
                                ],
                            ),
                        ],
                    ),
                ],
            ),
        ],
    )

    stats = repair_dom_structure(dom)
    assert stats["toc_demoted"] >= 3
    assert stats["broken_headings_merged"] >= 1
    assert stats["pseudo_headings_demoted"] >= 3

    toc_nodes = [n for n in dom.root_nodes if n.layer == ContentLayer.FURNITURE]
    assert len(toc_nodes) >= 3

    chunks = chunk_unified_dom(
        dom,
        tenant_id="t1",
        kb_id="kb1",
        doc_uid="d1",
        doc_version=1,
        build_uid="b1",
    )
    all_chunk_text = "\n".join(c.chunk_text for c in chunks)
    assert "目 录" not in all_chunk_text
    assert "1.1 工程基本情况" in all_chunk_text
    assert all("质量等级：合格。" not in c.heading_path for c in chunks)
    assert all("本工程高支模架体采用盘扣式钢管脚手架搭设。" not in c.heading_path for c in chunks)

    # 验证规程条文句子不再被误判为标题，而 1 级数字章可正常识别
    assert is_pseudo_heading("1.1 本文件规定了公司35kV及以上电压等级厂站的作业现场工作人员的基本安全要求。")
    assert detect_heading_multisignal("1 范围") is not None
    assert detect_heading_multisignal("110 kV 设备站") is None


def test_table_forward_fill_and_cross_page_colon_cohesion() -> None:
    """验证表格 ^ 纵向合并前向填充无哨兵泄露，以及跨页冒号引导句与措施列表保持连贯不腰斩。"""
    raw_rows = [
        ["类别", "名称", "编号"],
        ["法律法规部门规章", "中华人民共和国建筑法", "主席令第29号"],
        ["^", "建设工程质量管理条例", "国务院令第279号"],
        ["^", "建设工程安全生产管理条例", "国务院令第393号"],
    ]
    grid = compile_logical_table(raw_rows)
    assert grid.header_row == ["类别", "名称", "编号"]
    assert all("^" not in cell for row in grid.logical_rows for cell in row)
    assert grid.logical_rows[1][0] == "法律法规部门规章"
    assert grid.logical_rows[2][0] == "法律法规部门规章"

    dom = UnifiedDOM(
        doc_title="《作业安全工作规程》.doc",
        std_series_key="Q/CSG_1205056.1",
        std_year=2022,
        is_draft=False,
        root_nodes=[
            DOMNode(
                node_id="h1",
                parent_id=None,
                kind="heading",
                title="6 保证安全的技术措施",
                text="",
                level=1,
                page_no=19,
                children=[
                    DOMNode(
                        node_id="h2",
                        parent_id="h1",
                        kind="heading",
                        title="6.4 接地",
                        text="",
                        level=2,
                        page_no=19,
                        children=[
                            DOMNode(
                                node_id="p1",
                                parent_id="h2",
                                kind="paragraph",
                                title="",
                                text="当验明检修的低压回路确无电压后，至少应采取以下措施之一防止反送电：",
                                level=3,
                                page_no=19,
                                bbox=[50, 880, 950, 940],
                            ),
                            DOMNode(
                                node_id="p2",
                                parent_id="h2",
                                kind="paragraph",
                                title="",
                                text="所有相线和零线接地并短路；",
                                level=3,
                                page_no=20,
                                bbox=[50, 60, 950, 120],
                            ),
                            DOMNode(
                                node_id="p3",
                                parent_id="h2",
                                kind="paragraph",
                                title="",
                                text="解开连接线且装设绝缘遮蔽；",
                                level=3,
                                page_no=20,
                                bbox=[50, 130, 950, 190],
                            ),
                        ],
                    ),
                ],
            ),
        ],
    )
    chunks = chunk_unified_dom(
        dom,
        tenant_id="t1",
        kb_id="kb1",
        doc_uid="d2",
        doc_version=1,
        build_uid="b2",
    )
    assert len(chunks) == 1
    assert "防止反送电：" in chunks[0].raw_text
    assert "所有相线和零线接地并短路" in chunks[0].raw_text
    prov_pages = {box["page_no"] for box in chunks[0].prov_boxes}
    assert prov_pages == {19, 20}


def test_figure_triage_compute_funnel_and_gpustack_openai_vision_protocol() -> None:
    """验证四级视觉算力漏斗（装饰过滤/XML零成本/VLM分级预算）与 GPUStack OpenAI 多模态协议。"""
    tiny_logo = _make_png(24, 24, colorful=False)
    diagram_png = _make_png(800, 600, colorful=True)

    candidates = [
        FigureCandidate(
            asset_id="img_logo",
            sha256="1111" * 16,
            mime_type="image/png",
            image_bytes=tiny_logo,
            page_no=1,
            in_furniture_layer=True,
        ),
        FigureCandidate(
            asset_id="chart_xml",
            sha256="2222" * 16,
            mime_type="application/vnd.ooxml.chart",
            image_bytes=b"",
            page_no=2,
            caption="图2-1 荷载分布图",
            native_chart_rows=[["构件", "荷载(kN)"], ["立杆", "18.5"]],
        ),
        FigureCandidate(
            asset_id="img_cad",
            sha256="3333" * 16,
            mime_type="image/png",
            image_bytes=diagram_png,
            page_no=5,
            caption="图4-2 盘扣架立杆剖面大样图",
            surrounding_text="立杆纵横向间距详见下图所示：",
            heading_path="第4章 施工工艺技术 > 4.2 模架设计",
        ),
    ]

    decisions, stats = plan_document_figure_budget(candidates, max_vision_elements=10, max_vlm_elements=5)
    assert decisions["img_logo"].tier == FigureTier.SKIP_DECORATIVE
    assert decisions["chart_xml"].tier == FigureTier.ZERO_COST_XML
    assert decisions["img_cad"].tier == FigureTier.VLM_DIAGRAM
    assert decisions["img_cad"].preferred_provider == "qwen_vlm"
    assert stats["skipped_decorative_total"] == 1
    assert stats["zero_cost_xml_total"] == 1

    metrics = analyze_image_metrics(diagram_png, "image/png")
    assert metrics.width == 800
    assert metrics.height == 600
    vlm_bytes, vlm_mime = prepare_vlm_image_bytes(diagram_png)
    assert vlm_bytes
    assert vlm_mime == "image/jpeg"
    prompt = build_figure_prompt(FigureTier.VLM_DIAGRAM, caption="图4-2 盘扣架立杆剖面大样图")
    assert "图4-2" in prompt

    # 验证 GPUStack OpenAI 多模态 /v1/chat/completions 协议构造与路由
    captured: list[dict[str, Any]] = []

    def _mock_transport(payload: dict[str, Any]) -> dict[str, Any]:
        captured.append(payload)
        return {
            "choices": [
                {
                    "message": {
                        "content": f"模型 {payload['model']} 识别结果：立杆步距 1.5m",
                    },
                },
            ],
        }

    cfg = BaseConfig(
        KB_VISION_PROVIDERS=["paddleocr", "qwen_vlm"],
        MODEL_VISION_PROTOCOL="openai_chat",
        MODEL_PADDLEOCR_NAME="paddleocr-vl-1.8",
        MODEL_VISION_VLM_NAME="qwen4-35b-a3b-fp8",
    )
    registry = VisionProviderRegistry.from_settings(cfg)
    paddle = registry.get(VisionProviderKind.PADDLEOCR)
    qwen = registry.get(VisionProviderKind.QWEN_VLM)
    assert isinstance(paddle, PaddleOCRProvider)
    assert isinstance(qwen, QwenVlmFallbackProvider)
    assert paddle.use_openai_chat is True
    assert paddle.model_name == "paddleocr-vl-1.8"
    assert qwen.use_openai_chat is True
    assert qwen.model_name == "qwen4-35b-a3b-fp8"

    paddle._transport = _mock_transport
    qwen._transport = _mock_transport

    res_vlm = asyncio.run(
        registry.parse_element_with_fallback(
            diagram_png,
            page_no=5,
            mime_type="image/png",
            tier="vlm_diagram",
            preferred_provider="qwen_vlm",
            prompt=prompt,
            max_tokens=512,
        ),
    )
    assert res_vlm.provider_kind == VisionProviderKind.QWEN_VLM
    assert "qwen4-35b-a3b-fp8" in res_vlm.text
    assert captured[-1]["model"] == "qwen4-35b-a3b-fp8"
    assert captured[-1]["messages"][0]["content"][0]["type"] == "image_url"

    res_ocr = asyncio.run(
        registry.parse_element_with_fallback(
            diagram_png,
            page_no=5,
            mime_type="image/png",
            tier="ocr_only",
            preferred_provider="paddleocr",
            prompt="OCR:",
            max_tokens=512,
        ),
    )
    assert res_ocr.provider_kind == VisionProviderKind.PADDLEOCR
    assert "paddleocr-vl-1.8" in res_ocr.text
    assert captured[-1]["model"] == "paddleocr-vl-1.8"


def test_local_dense_vector_sidecar_and_cosine_recall() -> None:
    """验证本地模式 float32 稠密向量旁路打包/解包与 HybridChunkIndexStore 真实余弦语义召回。"""
    from app.pipelines.contracts import ChunkRecord, QueryPlan
    from app.retrieval.index_backend import (
        HybridChunkIndexStore,
        build_dense_vector_sidecar_key,
        pack_dense_vectors_payload,
        unpack_dense_vectors_payload,
    )

    key = build_dense_vector_sidecar_key("build-001", "bge-m3")
    assert key == "embeddings/bge-m3/build-001.f32.bin"

    payload = pack_dense_vectors_payload(
        ["c1", "c2"],
        [[1.0, 0.0, 0.0, 0.0], [0.0, 1.0, 0.0, 0.0]],
        model_name="bge-m3",
    )
    model_name, unpacked = unpack_dense_vectors_payload(payload)
    assert model_name == "bge-m3"
    assert set(unpacked.keys()) == {"c1", "c2"}

    store = HybridChunkIndexStore()
    c1 = ChunkRecord(
        chunk_uid="c1",
        tenant_id="t1",
        kb_id="kb1",
        doc_uid="d1",
        doc_version=1,
        build_uid="build-001",
        chunk_index=0,
        node_id="n1",
        parent_node_id=None,
        doc_title="施工方案",
        heading_path="第4章 > 可调托撑",
        chunk_text="悬臂长度不应超过650mm",
        raw_text="悬臂长度不应超过650mm",
        page_start=12,
        std_code=None,
        doc_year=None,
        tag_facets=[],
        prov_boxes=[],
        token_count=20,
    )
    c2 = ChunkRecord(
        chunk_uid="c2",
        tenant_id="t1",
        kb_id="kb1",
        doc_uid="d1",
        doc_version=1,
        build_uid="build-001",
        chunk_index=1,
        node_id="n2",
        parent_node_id=None,
        doc_title="施工方案",
        heading_path="第1章 > 工程概况",
        chunk_text="本工程位于顺德区",
        raw_text="本工程位于顺德区",
        page_start=1,
        std_code=None,
        doc_year=None,
        tag_facets=[],
        prov_boxes=[],
        token_count=15,
    )
    store.upsert_build("t1", "kb1", "d1", "build-001", [c1, c2])
    assert store.has_dense_vectors("t1", "kb1", "d1", "build-001") is False

    attached = store.attach_dense_vectors("t1", "kb1", "d1", "build-001", unpacked)
    assert attached == 2
    assert store.has_dense_vectors("t1", "kb1", "d1", "build-001") is True

    # 词面完全无关，但稠密查询向量指向 c1
    plan = QueryPlan(raw_query="completely unrelated words", expanded_terms=[])
    hits = store.search_dense("t1", "kb1", plan, limit=5, query_vector=[0.99, 0.01, 0.0, 0.0])
    assert len(hits) == 2
    assert hits[0].chunk.chunk_uid == "c1"
    assert hits[0].score > 0.99
