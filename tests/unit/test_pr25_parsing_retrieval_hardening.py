# -*- coding: utf-8 -*-
"""PR25 验收回归套件：原生 PDF 解析加固、无特权检索主链路收口与在线检索低延迟优化（PR25-AC01 ~ PR25-AC08）。"""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pikepdf
import pytest
from qdrant_client import models as qmodels
from qdrant_client.http.exceptions import UnexpectedResponse

from app.components.parsing import (
    _build_page_vision_payload,
    _demote_running_furniture,
    _stitch_cross_page_tables,
    build_ingest_handlers,
)
from app.core.config import get_config
from app.core.enums import BBoxPrecision, ContentLayer
from app.documents.chunker import chunk_unified_dom
from app.documents.decoders import (
    _coalesce_pdfium_line_items,
    _sort_leaf_text_rects,
    _xy_cut_layout_order,
    bind_document_ir_source,
    decode_pdf,
)
from app.documents.precheck import probe_text_garbled
from app.documents.table_span import count_common_leading_header_rows
from app.integrations.model_gateway import ModelGatewayClient
from app.integrations.qdrant import QdrantHybridVectorStore
from app.integrations.vector_store import VectorCollectionTarget
from app.pipelines.contracts import (
    ChunkRecord,
    DocumentPage,
    DOMNode,
    PageProbeReport,
    QueryPlan,
    RecallHit,
    UnifiedDOM,
)
from app.pipelines.templates import (
    DEFAULT_HYBRID_RETRIEVE_PIPELINE,
    DEFAULT_LEXICAL_RETRIEVE_PIPELINE,
    DEFAULT_ONTOLOGY_RETRIEVE_PIPELINE,
)
from app.retrieval.fusion_dpp import fuse_adaptive_dbsf, rerank_cholesky_dpp
from app.retrieval.query_ops import analyze_query
from app.retrieval.rerank_multihop import (
    extract_high_idf_expansion_terms,
    rerank_cross_encoder,
    rerank_mmr,
    should_trigger_stat_multihop,
)
from app.services.evidence.search import _chunk_matches_clause, _collect_parent_preamble_hits
from app.services.publication.indexer import build_chunk_doc_id, index_and_verify_build
from app.utils.html_table import TableCellSpec, TableGrid
from app.utils.sparse_encoder import (
    encode_document_sparse_terms,
    encode_query_sparse_terms,
    token_to_sparse_id,
    tokenize_bilingual_terms,
)
from app.utils.term_match import term_appears_in_query
from tests.fakes import InMemoryHybridVectorStore


def _make_pdf_bytes(page_streams: list[str], *, width: int = 600, height: int = 800) -> bytes:
    """使用 pikepdf 构造含精确矢量线条/文本/色块的原生多页 PDF 字节流。"""
    import io

    pdf = pikepdf.Pdf.new()
    font = pdf.make_indirect(
        pikepdf.Dictionary(
            Type=pikepdf.Name.Font,
            Subtype=pikepdf.Name.Type1,
            BaseFont=pikepdf.Name.Helvetica,
        ),
    )
    resources = pikepdf.Dictionary(Font=pikepdf.Dictionary(F1=font))
    for stream_text in page_streams:
        page_dict = pikepdf.Dictionary(
            Type=pikepdf.Name.Page,
            MediaBox=pikepdf.Array([0, 0, width, height]),
            Resources=resources,
            Contents=pdf.make_stream(stream_text.encode("latin-1")),
        )
        pdf.pages.append(pikepdf.Page(page_dict))
    buf = io.BytesIO()
    pdf.save(buf)
    pdf.close()
    return buf.getvalue()


def _make_table_grid(rows: list[list[str]], *, page_no: int = 1, title: str = "") -> TableGrid:
    num_rows = len(rows)
    num_cols = max(len(r) for r in rows)
    cells = tuple(
        TableCellSpec(row=r_idx, col=c_idx, row_span=1, col_span=1, text=val, is_header=(r_idx == 0))
        for r_idx, row in enumerate(rows)
        for c_idx, val in enumerate(row)
    )
    return TableGrid(
        num_rows=num_rows,
        num_cols=num_cols,
        cells=cells,
        title=title,
        row_pages=tuple([page_no] * num_rows),
    )


def _make_dom(doc_title: str, *, doc_format: str = "pdf") -> UnifiedDOM:
    return UnifiedDOM(
        doc_title=doc_title,
        std_series_key=None,
        std_year=None,
        is_draft=False,
        root_nodes=[],
        doc_format=doc_format,
    )


def _make_chunk(
    uid: str,
    text: str,
    *,
    raw_text: str | None = None,
    doc_uid: str = "doc-1",
    build_uid: str = "build-1",
    node_id: str = "n-1",
    parent_node_id: str | None = None,
    heading_path: str = "第1章",
    doc_title: str = "测试文档",
    chunk_index: int = 0,
    tag_facets: list[str] | None = None,
) -> ChunkRecord:
    return ChunkRecord(
        chunk_uid=uid,
        tenant_id="t-1",
        kb_id="kb-1",
        doc_uid=doc_uid,
        doc_version=1,
        build_uid=build_uid,
        chunk_index=chunk_index,
        node_id=node_id,
        parent_node_id=parent_node_id,
        doc_title=doc_title,
        heading_path=heading_path,
        chunk_text=text,
        raw_text=text if raw_text is None else raw_text,
        page_start=1,
        std_code=None,
        doc_year=2025,
        tag_facets=list(tag_facets or []),
        prov_boxes=[{"page_no": 1, "bbox": [50, 50, 900, 120], "precision": "exact_element"}],
        token_count=max(1, len(text) // 2),
    )


# ---------------------------------------------------------------------------
# PR25-AC01: 双栏 XY-Cut + 悬挂缩进护栏 + 45° 水印隔离 + 上下标保留
# ---------------------------------------------------------------------------


def test_pr25_ac01_xy_cut_two_column_hanging_indent_watermark_and_superscript() -> None:
    """PR25-AC01: 双栏先左后右、悬挂缩进不误切、45° 水印不吞正文并降级、m² 上下标保留同行。"""
    # 1) 通栏标题 + 基线对齐双栏正文 + 通栏表格
    layout_items = [
        {"kind": "text", "text": "FULL_WIDTH_TITLE", "bbox": [100, 40, 900, 70]},
        # 左右两栏故意同基线（y=120..136, 150..166, 180..196），且交错传入
        {"kind": "text", "text": "R1", "bbox": [540, 120, 920, 136]},
        {"kind": "text", "text": "L1", "bbox": [60, 120, 450, 136]},
        {"kind": "text", "text": "R2", "bbox": [540, 150, 920, 166]},
        {"kind": "text", "text": "L2", "bbox": [60, 150, 450, 166]},
        {"kind": "text", "text": "R3", "bbox": [540, 180, 920, 196]},
        {"kind": "text", "text": "L3", "bbox": [60, 180, 450, 196]},
        {"kind": "table", "text": "BOTTOM_TABLE", "bbox": [80, 260, 920, 380]},
    ]
    leaves = _xy_cut_layout_order(layout_items)
    ordered_texts: list[str] = []
    for leaf in leaves:
        texts = [it for it in leaf if it["kind"] == "text"]
        tables = [it for it in leaf if it["kind"] == "table"]
        ordered_texts.extend(merged["text"] for merged in _coalesce_pdfium_line_items(_sort_leaf_text_rects(texts)))
        ordered_texts.extend(tbl["text"] for tbl in tables)

    assert ordered_texts == ["FULL_WIDTH_TITLE", "L1", "L2", "L3", "R1", "R2", "R3", "BOTTOM_TABLE"]

    # 2) 悬挂缩进编号列表（左序号宽 25 < 180）绝不能被 X-Cut 误切为两栏
    hanging_items = [
        {"kind": "text", "text": "1.", "bbox": [60, 100, 85, 116]},
        {"kind": "text", "text": "第一条正文", "bbox": [112, 100, 880, 116]},
        {"kind": "text", "text": "2.", "bbox": [60, 130, 85, 146]},
        {"kind": "text", "text": "第二条正文", "bbox": [112, 130, 880, 146]},
        {"kind": "text", "text": "3.", "bbox": [60, 160, 85, 176]},
        {"kind": "text", "text": "第三条正文", "bbox": [112, 160, 880, 176]},
    ]
    hanging_leaves = _xy_cut_layout_order(hanging_items)
    hanging_texts: list[str] = []
    for leaf in hanging_leaves:
        hanging_texts.extend(merged["text"] for merged in _coalesce_pdfium_line_items(_sort_leaf_text_rects(leaf)))
    assert hanging_texts == ["1. 第一条正文", "2. 第二条正文", "3. 第三条正文"]

    # 3) 45° 斜向大框水印（h=300）严禁吞噬正文（h=14），且跨 3 页重复自动降级为 FURNITURE
    watermark_items = [
        {"text": "正文第一行", "bbox": [80, 200, 420, 214]},
        {"text": "CONFIDENTIAL_WATERMARK", "bbox": [150, 100, 750, 400]},
        {"text": "正文第二行", "bbox": [80, 230, 420, 244]},
    ]
    wm_merged = _coalesce_pdfium_line_items(watermark_items)
    assert [m["text"] for m in wm_merged] == ["正文第一行", "CONFIDENTIAL_WATERMARK", "正文第二行"]

    wm_dom = _make_dom("水印测试")
    page_bodies = {1: "变压器油温巡检记录", 2: "断路器气压校验步骤", 3: "避雷器泄漏电流检测"}
    for pno in (1, 2, 3):
        wm_dom.pages.append(DocumentPage(page_no=pno, raw_text=f"CONFIDENTIAL_WATERMARK\n{page_bodies[pno]}"))
        wm_dom.root_nodes.append(
            DOMNode(
                node_id=f"wm-{pno}",
                parent_id=None,
                kind="paragraph",
                title="",
                text="CONFIDENTIAL_WATERMARK",
                level=0,
                layer=ContentLayer.BODY,
                page_no=pno,
                bbox=[150, 100, 750, 400],
            ),
        )
        wm_dom.root_nodes.append(
            DOMNode(
                node_id=f"body-{pno}",
                parent_id=None,
                kind="paragraph",
                title="",
                text=page_bodies[pno],
                level=0,
                layer=ContentLayer.BODY,
                page_no=pno,
                bbox=[80, 200, 420, 214],
            ),
        )
    demoted = _demote_running_furniture(wm_dom, min_repeat_pages=3)
    assert demoted >= 3
    for node in wm_dom.root_nodes:
        if node.text == "CONFIDENTIAL_WATERMARK":
            assert node.layer == ContentLayer.FURNITURE
        else:
            assert node.layer == ContentLayer.BODY

    # 4) 上下标 m² / 10³ 纵向投影重叠 >= 0.4 * min_h 且行高比 <= 2.5，保持同行合并
    sup_items = [
        {"text": "面积为 10", "bbox": [80, 200, 160, 214]},
        {"text": "³", "bbox": [161, 198, 168, 206]},
        {"text": "m", "bbox": [170, 200, 182, 214]},
        {"text": "²", "bbox": [183, 198, 190, 206]},
    ]
    sup_merged = _coalesce_pdfium_line_items(_sort_leaf_text_rects(sup_items))
    assert len(sup_merged) == 1
    assert "10³m²" in sup_merged[0]["text"]

    # 5) 真实双栏 PDF（含通栏标题 + 顶部短居中作者行 + 双栏正文 + 底部短居中页码 '- 1 -'，间距 < 40）经 decode_pdf 端到端验证顺序
    pdf_bytes = _make_pdf_bytes(
        [
            "\n".join(
                [
                    "BT /F1 14 Tf 100 740 Td (MAIN_HEADER_BANNER_ACROSS_COLUMNS) Tj ET",
                    "BT /F1 10 Tf 275 712 Td (Author Name) Tj ET",
                    "BT /F1 11 Tf 40 660 Td (LEFT_COL_LINE_ONE_TEXT) Tj ET",
                    "BT /F1 11 Tf 340 660 Td (RIGHT_COL_LINE_ONE_TEXT) Tj ET",
                    "BT /F1 11 Tf 40 630 Td (LEFT_COL_LINE_TWO_TEXT) Tj ET",
                    "BT /F1 11 Tf 340 630 Td (RIGHT_COL_LINE_TWO_TEXT) Tj ET",
                    "BT /F1 11 Tf 40 600 Td (LEFT_COL_LINE_THREE_TEXT) Tj ET",
                    "BT /F1 11 Tf 340 600 Td (RIGHT_COL_LINE_THREE_TEXT) Tj ET",
                    "BT /F1 10 Tf 290 578 Td (- 1 -) Tj ET",
                ],
            ),
        ],
    )
    decoded = decode_pdf(pdf_bytes)
    para_texts = [n.text for n in decoded.root_nodes if n.kind == "paragraph"]
    idx_l1 = next(i for i, t in enumerate(para_texts) if "LEFT_COL_LINE_ONE_TEXT" in t)
    idx_l3 = next(i for i, t in enumerate(para_texts) if "LEFT_COL_LINE_THREE_TEXT" in t)
    idx_r1 = next(i for i, t in enumerate(para_texts) if "RIGHT_COL_LINE_ONE_TEXT" in t)
    idx_r3 = next(i for i, t in enumerate(para_texts) if "RIGHT_COL_LINE_THREE_TEXT" in t)
    assert idx_l1 < idx_l3 < idx_r1 < idx_r3, f"带居中作者/页码的双栏 PDF 应先左栏后右栏，实际顺序: {para_texts}"


# ---------------------------------------------------------------------------
# PR25-AC02: 跨页多级表头续表、孤立页码跳过、贴边无表头续表、同页防误拼、跨页 prov_boxes 与受控三线表
# ---------------------------------------------------------------------------


def test_pr25_ac02_cross_page_table_stitching_prov_boxes_and_three_line_table(monkeypatch: pytest.MonkeyPatch) -> None:
    """PR25-AC02: 多级表头剥离、2 页孤立页码不打断、贴边无表头续表、同页不误拼、跨页 prov_boxes 与三线表。"""
    monkeypatch.setenv("PDF_ONNX_LAYOUT_ENABLED", "true")
    get_config.cache_clear()
    # 1) 共享最长公共表头行数计算（含 2 级复合表头识别 + 防吞跨页相同首条数据行）
    assert (
        count_common_leading_header_rows(
            [["项目", "上限", "上限"], ["项目", "A相", "B相"], ["温度", "85", "85"]],
            [["项目", "上限", "上限"], ["项目", "A相", "B相"], ["压力", "0.5", "0.5"]],
        )
        == 2
    )
    assert (
        count_common_leading_header_rows(
            [["项目", "结论"], ["巡视检查", "合格"]],
            [["项目", "结论"], ["巡视检查", "合格"], ["接地检查", "合格"]],
        )
        == 1
    )
    assert count_common_leading_header_rows([["1", "100"], ["2", "200"]], [["1", "100"], ["3", "300"]]) == 0
    assert count_common_leading_header_rows([["A", "B"], ["1", "2"]], [["X", "Y"], ["3", "4"]]) == 0

    # 2) 2 页 2 级复合表头续表 + 夹杂孤立页码短行 -> 正确拼接且子表头零残留，记录 page_bboxes
    t1_grid = _make_table_grid(
        [
            ["参数", "限值", "限值"],
            ["参数", "正常", "告警"],
            ["油温", "75", "85"],
        ],
        page_no=1,
    )
    t2_grid = _make_table_grid(
        [
            ["参数", "限值", "限值"],
            ["参数", "正常", "告警"],
            ["绕组温度", "85", "95"],
        ],
        page_no=2,
    )
    dom = _make_dom("跨页表测试")
    dom.pages = [DocumentPage(page_no=1, raw_text="p1"), DocumentPage(page_no=2, raw_text="p2")]
    dom.root_nodes = [
        DOMNode(
            node_id="t1",
            parent_id=None,
            kind="table",
            title="表1",
            text="",
            level=0,
            layer=ContentLayer.BODY,
            page_no=1,
            bbox=[60, 620, 940, 920],
            precision=BBoxPrecision.EXACT_ELEMENT,
            table_grid=t1_grid,
        ),
        DOMNode(
            node_id="pg-num",
            parent_id=None,
            kind="paragraph",
            title="",
            text="第 1 页 共 2 页",
            level=0,
            layer=ContentLayer.BODY,
            page_no=1,
            bbox=[450, 950, 550, 975],
            precision=BBoxPrecision.EXACT_ELEMENT,
        ),
        DOMNode(
            node_id="t2",
            parent_id=None,
            kind="table",
            title="",
            text="",
            level=0,
            layer=ContentLayer.BODY,
            page_no=2,
            bbox=[60, 80, 940, 320],
            precision=BBoxPrecision.EXACT_ELEMENT,
            table_grid=t2_grid,
        ),
    ]
    stitched = _stitch_cross_page_tables(dom)
    assert stitched == 1
    tables = [n for n in dom.root_nodes if n.kind == "table"]
    assert len(tables) == 1
    expanded = tables[0].table_grid.to_expanded_rows()  # type: ignore[union-attr]
    # 2 行表头 + 2 行数据 = 4 行，子表头零残留
    assert len(expanded) == 4
    assert expanded[2][0] == "油温"
    assert expanded[3][0] == "绕组温度"
    assert tables[0].meta["page_bboxes"] == {"1": [60, 620, 940, 920], "2": [60, 80, 940, 320]}

    # 3) chunker 跨页表格 prov_boxes 指向各自页真实表框
    chunks = chunk_unified_dom(dom, tenant_id="t1", kb_id="kb1", doc_uid="tbl-doc", doc_version=1, build_uid="b1")
    table_chunks = [c for c in chunks if "绕组温度" in c.chunk_text]
    assert table_chunks
    boxes_by_page = {box["page_no"]: box["bbox"] for box in table_chunks[0].prov_boxes}
    assert boxes_by_page[1] == [60, 620, 940, 920]
    assert boxes_by_page[2] == [60, 80, 940, 320]

    # 4) 贴边对齐无重复表头跨页续表（P1-2）& 同页非显式续表不误拼
    edge_dom = _make_dom("贴边续表测试")
    edge_dom.root_nodes = [
        DOMNode(
            node_id="e1",
            parent_id=None,
            kind="table",
            title="表A",
            text="",
            level=0,
            layer=ContentLayer.BODY,
            page_no=1,
            bbox=[80, 700, 900, 880],
            precision=BBoxPrecision.EXACT_ELEMENT,
            table_grid=_make_table_grid([["序号", "名称"], ["1", "甲"]], page_no=1),
        ),
        DOMNode(
            node_id="e2",
            parent_id=None,
            kind="table",
            title="",
            text="",
            level=0,
            layer=ContentLayer.BODY,
            page_no=2,
            bbox=[85, 110, 895, 280],
            precision=BBoxPrecision.EXACT_ELEMENT,
            table_grid=_make_table_grid([["2", "乙"], ["3", "丙"]], page_no=2),
        ),
        # 同页另一张相同表头的独立表（无“续表”标题）绝不能误拼
        DOMNode(
            node_id="e3",
            parent_id=None,
            kind="table",
            title="表B",
            text="",
            level=0,
            layer=ContentLayer.BODY,
            page_no=2,
            bbox=[85, 400, 895, 560],
            precision=BBoxPrecision.EXACT_ELEMENT,
            table_grid=_make_table_grid([["序号", "名称"], ["10", "丁"]], page_no=2),
        ),
    ]
    assert _stitch_cross_page_tables(edge_dom) == 1
    edge_tables = [n for n in edge_dom.root_nodes if n.kind == "table"]
    assert len(edge_tables) == 2
    assert len(edge_tables[0].table_grid.to_expanded_rows()) == 4  # type: ignore[union-attr]

    # 5) 受控三线表（仅 3 条宽水平线、零竖线）局部提取成功，且表外段落不被误判为表
    three_line_pdf = _make_pdf_bytes(
        [
            "\n".join(
                [
                    "BT /F1 11 Tf 60 720 Td (Introductory prose paragraph outside table.) Tj ET",
                    "1 w",
                    "60 640 m 540 640 l S",
                    "BT /F1 11 Tf 80 622 Td (Metric) Tj ET",
                    "BT /F1 11 Tf 320 622 Td (Limit) Tj ET",
                    "60 612 m 540 612 l S",
                    "BT /F1 11 Tf 80 594 Td (Voltage) Tj ET",
                    "BT /F1 11 Tf 320 594 Td (220kV) Tj ET",
                    "BT /F1 11 Tf 80 576 Td (Current) Tj ET",
                    "BT /F1 11 Tf 320 576 Td (1250A) Tj ET",
                    "60 566 m 540 566 l S",
                ],
            ),
        ],
    )
    decoded_3line = decode_pdf(three_line_pdf)
    extracted_tables = [n for n in decoded_3line.root_nodes if n.kind == "table"]
    extracted_paras = [n for n in decoded_3line.root_nodes if n.kind == "paragraph"]
    assert len(extracted_tables) == 1
    assert extracted_tables[0].table_grid is not None
    assert extracted_tables[0].table_grid.num_rows >= 2
    assert extracted_tables[0].table_grid.num_cols >= 2
    assert any("Introductory prose paragraph" in p.text for p in extracted_paras)


# ---------------------------------------------------------------------------
# PR25-AC03: CMap 乱码探针（C0/C1 控制符、Latin-1 乱码 vs 纯 ASCII 英文）
# ---------------------------------------------------------------------------


def test_pr25_ac03_garbled_probe_c0_c1_latin1_and_clean_english() -> None:
    """PR25-AC03: C0/C1 控制符与高密 Latin-1 乱码判 True，纯英文技术段落零误报。"""
    is_g_ctrl, ratio_ctrl, _ = probe_text_garbled("\x01\x02\x03\x04\x05\x06\x07\x08")
    assert is_g_ctrl is True
    assert ratio_ctrl >= 0.9

    is_g_lat, _, _ = probe_text_garbled("ÀÁÂÃÄÅÆÇÈÉÊËÌÍÎÏ")
    assert is_g_lat is True

    is_g_eng, ratio_eng, _ = probe_text_garbled(
        "The transformer oil temperature shall not exceed 85.5 degrees Celsius during continuous operation.",
    )
    assert is_g_eng is False
    assert ratio_eng == 0.0

    # 算术乘号 × (U+00D7) 与除号 ÷ (U+00F7) 绝不能误判为 Latin-1 乱码
    is_g_math, ratio_math, _ = probe_text_garbled("10×20×30×40÷5")
    assert is_g_math is False
    assert ratio_math == 0.0

    # page.probe 算子必须同步采纳非 CJK 乱码判定
    handlers = build_ingest_handlers(
        doc_title="garbled",
        tenant_id="t1",
        kb_id="kb1",
        doc_uid="d1",
        doc_version=1,
        build_uid="b1",
    )
    dom = _make_dom("garbled")
    dom.pages = [DocumentPage(page_no=1, raw_text="ÀÁÂÃÄÅÆÇÈÉÊËÌÍÎÏ")]
    probed = handlers["page.probe@1.0.0"](dom, {}, {})
    assert probed.pages[0].probe is not None
    assert probed.pages[0].probe.is_garbled is True
    assert probed.pages[0].probe.needs_vision is True


# ---------------------------------------------------------------------------
# PR25-AC04: Option A 干净切口、_chunk_matches_clause 边界与同义词边界统一
# ---------------------------------------------------------------------------


def test_pr25_ac04_query_ops_clause_boundary_and_synonym_matching() -> None:
    """PR25-AC04: 零特权锚点、普通小数/版本号不劫持、AMENDS 条款边界精确、同义词大小写与英文词边界统一。"""
    plan_std = analyze_query("GB/T 50001-2024 第12.3.4条要求")
    assert plan_std.intent == "StandardHybrid"
    assert not hasattr(plan_std, "std_code")
    assert not hasattr(plan_std, "clause_no")
    assert not hasattr(plan_std, "year")

    plan_temp = analyze_query("变压器油温超过 85.5 度怎么办")
    assert plan_temp.intent == "StandardHybrid"

    plan_ver = analyze_query("Qdrant 1.21.0 升级参数")
    assert plan_ver.intent == "StandardHybrid"

    # _chunk_matches_clause 精确边界：1.1 绝不误配 11.1 / 1.10；5 绝不误配 35kV / 2025年
    c_11_1 = _make_chunk("c1", "第11.1条 附则要求", heading_path="第11章 > 11.1")
    c_1_10 = _make_chunk("c2", "1.10 补充条款", heading_path="第1章 > 1.10")
    c_1_1 = _make_chunk("c3", "1.1 总则要求", heading_path="第1章 > 1.1")
    assert _chunk_matches_clause(c_11_1, "1.1") is False
    assert _chunk_matches_clause(c_1_10, "1.1") is False
    assert _chunk_matches_clause(c_1_1, "1.1") is True

    c_35kv = _make_chunk("c4", "35kV 变电站 2025年 运行记录", heading_path="总览")
    c_art5 = _make_chunk("c5", "第 5 条 保护定值校核", heading_path="第5条")
    assert _chunk_matches_clause(c_35kv, "5") is False
    assert _chunk_matches_clause(c_art5, "5") is True

    # 同义词大小写不敏感 + 英文词边界保护
    synonyms = {
        "GIS": ["气体绝缘金属封闭开关设备"],
        "CT": ["电流互感器"],
        "OS": ["操作系统"],
    }
    plan_gis = analyze_query("gis巡视检查项目", synonyms=synonyms)
    assert "气体绝缘金属封闭开关设备" in plan_gis.expanded_terms

    plan_sql = analyze_query("SELECT cosmos FROM table", synonyms=synonyms)
    assert "电流互感器" not in plan_sql.expanded_terms
    assert "操作系统" not in plan_sql.expanded_terms
    assert term_appears_in_query("GIS", "gis巡视") is True
    assert term_appears_in_query("CT", "select") is False


# ---------------------------------------------------------------------------
# PR25-AC05: 默认模板减法、40 窗口 3 段精排、纯净 DBSF、DPP 负 logit、stat_multihop、sparse_encoder
# ---------------------------------------------------------------------------


def test_pr25_ac05_templates_rerank_quota_pure_dbsf_dpp_and_sparse_encoder() -> None:
    """PR25-AC05: 默认模板减法、Cross-Encoder 40 窗口 3 段配额、纯净 DBSF、DPP 负 logit 与稀疏编码升级。"""
    # 1) 默认模板减法校验
    hybrid_ops = [n["op"] for n in DEFAULT_HYBRID_RETRIEVE_PIPELINE["nodes"]]
    assert "recall.anchor@1.0.0" not in hybrid_ops
    assert "recall.stat_multihop@1.0.0" not in hybrid_ops
    assert "rank.dpp@1.0.0" not in hybrid_ops
    rerank_node = next(n for n in DEFAULT_HYBRID_RETRIEVE_PIPELINE["nodes"] if n["op"] == "rank.cross_encoder@1.0.0")
    assert rerank_node["with"]["limit"] == 40

    lexical_ops = [n["op"] for n in DEFAULT_LEXICAL_RETRIEVE_PIPELINE["nodes"]]
    assert "recall.anchor@1.0.0" not in lexical_ops
    assert "fusion.rrf@1.0.0" not in lexical_ops

    onto_ops = [n["op"] for n in DEFAULT_ONTOLOGY_RETRIEVE_PIPELINE["nodes"]]
    assert "rank.dpp@1.0.0" not in onto_ops

    # 2) Cross-Encoder 40 窗口 3 段保底配额（取消 32 暗截断，队尾 is_ref_walk 保底进远端精排）
    hits: list[RecallHit] = [
        RecallHit(chunk=_make_chunk("amend-1", "修订通知"), score=2.0, channel="amends_pin", is_amendment=True, protected=True),
    ]
    hits.extend(RecallHit(chunk=_make_chunk(f"main-{i}", f"主召回块 {i}"), score=1.0 - i * 0.01, channel="dbsf") for i in range(50))
    hits.extend(RecallHit(chunk=_make_chunk(f"walk-{i}", f"扩展证据 {i}"), score=0.35 - i * 0.01, channel="ref_walk", is_ref_walk=True) for i in range(6))

    observed_docs: list[str] = []

    class _FakeRerankGateway(ModelGatewayClient):
        def __init__(self) -> None:
            super().__init__(base_url="http://fake-rerank.local")

        async def post_json(self, path: str, *, payload: dict[str, Any], timeout_seconds: float | None = None) -> dict[str, Any]:
            del path, timeout_seconds
            docs = list(payload["documents"])
            observed_docs.extend(docs)
            return {"results": [{"index": idx, "relevance_score": 1.0 - idx * 0.001} for idx in range(len(docs))]}

    reranked = asyncio.run(
        rerank_cross_encoder(
            QueryPlan(raw_query="查询测试", expanded_terms=[]),
            hits,
            limit=40,
            model_gateway=_FakeRerankGateway(),
        ),
    )
    assert len(observed_docs) == 40
    assert len(reranked) == 40
    assert sum(1 for d in observed_docs if "扩展证据" in d) == 6

    # 2b) 精排同分时严格保持上游融合名次 orig_idx，严禁按随机 UUID 洗牌
    tie_hits = [
        RecallHit(chunk=_make_chunk("zzzz-first", "上游第一"), score=0.95, channel="dbsf"),
        RecallHit(chunk=_make_chunk("aaaa-second", "上游第二"), score=0.60, channel="dbsf"),
    ]

    class _TieRerankGateway(ModelGatewayClient):
        def __init__(self) -> None:
            super().__init__(base_url="http://fake-rerank-tie.local")

        async def post_json(self, path: str, *, payload: dict[str, Any], timeout_seconds: float | None = None) -> dict[str, Any]:
            del path, timeout_seconds
            return {"results": [{"index": idx, "relevance_score": 1.0} for idx in range(len(payload["documents"]))]}

    tie_out = asyncio.run(
        rerank_cross_encoder(
            QueryPlan(raw_query="查询测试", expanded_terms=[]),
            tie_hits,
            limit=2,
            model_gateway=_TieRerankGateway(),
        ),
    )
    assert [h.chunk.chunk_uid for h in tie_out] == ["zzzz-first", "aaaa-second"]

    # 3) 纯净等权 3-Sigma DBSF：单命中 0.85、零方差局部容错、抗 QuDAR 反例
    single_sparse = [RecallHit(chunk=_make_chunk("rare-1", "ERR_QUORUM_9981"), score=4.2, channel="bm25")]
    dense_many = [RecallHit(chunk=_make_chunk(f"d-{i}", f"密集块 {i}"), score=0.92 - i * 0.003, channel="dense") for i in range(12)]
    fused, metrics = fuse_adaptive_dbsf([single_sparse, dense_many])
    assert metrics["method"] == "dbsf"
    assert metrics["fallback_rrf"] is False
    assert "channel_deltas" not in metrics
    assert metrics["channel_weights"]["bm25"] == pytest.approx(0.5)
    assert metrics["channel_weights"]["dense"] == pytest.approx(0.5)
    rare_hit = next(h for h in fused if h.chunk.chunk_uid == "rare-1")
    # 单命中 norm=0.85，双路等权 => 0.5 * 0.85 = 0.425
    assert rare_hit.score == pytest.approx(0.425, abs=1e-4)

    # 零方差通道局部容错，不连坐另一路
    flat_bm25 = [RecallHit(chunk=_make_chunk(f"f-{i}", f"平分块 {i}"), score=1.0, channel="bm25") for i in range(3)]
    fused_flat, metrics_flat = fuse_adaptive_dbsf([flat_bm25, dense_many])
    assert metrics_flat["method"] == "dbsf"
    assert metrics_flat["fallback_rrf"] is False
    f0 = next(h for h in fused_flat if h.chunk.chunk_uid == "f-0")
    f1 = next(h for h in fused_flat if h.chunk.chunk_uid == "f-1")
    assert f0.score > f1.score

    # 4) DPP 负 logit 单调正映射 & raw_text 相似度（消除标题前缀共线性）
    dpp_hits = [
        RecallHit(
            chunk=_make_chunk("rel-1", "相同长标题前缀 > 正文关于变压器油温保护定值", raw_text="变压器油温保护定值85度"),
            score=-0.3,
            channel="cross_encoder",
        ),
        RecallHit(
            chunk=_make_chunk("noise-1", "相同长标题前缀 > 完全无关的食堂菜谱", raw_text="今日食堂午餐红烧肉"),
            score=-9.5,
            channel="cross_encoder",
        ),
    ]
    dpp_out = rerank_cholesky_dpp(dpp_hits, top_k=2, relevance_weight=0.75)
    assert dpp_out[0].chunk.chunk_uid == "rel-1"

    mmr_out = rerank_mmr(dpp_hits, top_k=2, lambda_mult=0.75)
    assert mmr_out[0].chunk.chunk_uid == "rel-1"

    # 5) stat_multihop 仅抽高区分度 ASCII 标识与书名/引号实体，且串联 ref_walk 时 RRF 高分不盲触
    mh_plan = QueryPlan(raw_query="为什么鉴权失败", expanded_terms=[], intent="DeepMultiHop")
    mh_seed = [
        RecallHit(
            chunk=_make_chunk("s1", "请参考《配电自动化规范》与 QUORUM_LEASE_EXPIRED 错误码说明。"),
            score=0.031,
            channel="rrf",
        ),
        RecallHit(
            chunk=_make_chunk("s2-ref", "引用条款扩展块"),
            score=0.25,
            channel="ref_walk",
            is_ref_walk=True,
        ),
    ]
    assert should_trigger_stat_multihop(mh_plan, mh_seed, confidence_threshold=0.55) is False
    extracted_terms = extract_high_idf_expansion_terms(mh_plan, mh_seed, max_terms=4)
    assert "QUORUM_LEASE_EXPIRED" in extracted_terms
    assert "配电自动化规范" in extracted_terms

    # 6) sparse_encoder.py：NFKC/破折号归一、两级 ASCII 子词、跨界词、正文 doc_len、查询单字降权与保留否定词
    toks_em = set(tokenize_bilingual_terms("GB/T 50065—2011"))
    toks_fw = set(tokenize_bilingual_terms("ＧＢ／Ｔ ５００６５－２０１１"))
    toks_ascii = set(tokenize_bilingual_terms("GB/T 50065-2011"))
    assert toks_em == toks_fw == toks_ascii

    toks_part = set(tokenize_bilingual_terms("NB/T 47013.2-2015"))
    assert "47013.2" in toks_part
    assert "47013" in toks_part

    toks_nospace = set(tokenize_bilingual_terms("GB/T50001-2024 SF6-252kV-LW30"))
    assert "50001" in toks_nospace
    assert "lw30" in toks_nospace
    assert "252kv" in toks_nospace

    # 下划线非词边界（UAX #29）：原子 snake_case 标识符不得因前缀拆词产生假阳性碰撞
    snake_q = encode_query_sparse_terms("AC06_V1_TAIL_MARKER")
    snake_doc = encode_document_sparse_terms("AC06_V2_EXACT_CLAUSE", doc_title="ac06-doc-a.md")
    assert set(snake_q).isdisjoint(snake_doc)

    toks_cross = set(tokenize_bilingual_terms("国网运检〔2025〕18号 第4.2条"))
    assert "18号" in toks_cross
    assert "第4.2" in toks_cross
    assert "4.2条" in toks_cross

    # doc_len 仅计正文，不被超长标题/路径/拼音撑大压扁正文 TF
    short_vec = encode_document_sparse_terms("主变油温保护定值", doc_title="短标题", heading_path="短标题 > 第1章")
    long_vec = encode_document_sparse_terms(
        "主变油温保护定值",
        doc_title="超长企业电力系统变电站运行维护管理技术规范总则标准手册",
        heading_path="超长企业电力系统变电站运行维护管理技术规范总则标准手册 > 第1章 总则与基本要求说明",
    )
    dim_body = token_to_sparse_id("油温")
    assert short_vec[dim_body] == pytest.approx(long_vec[dim_body], rel=1e-5)

    # 查询侧单字 0.35，过滤语法疑问虚词，严禁过滤否定词
    q_vec = encode_query_sparse_terms("请问不得严禁什么规定")
    assert token_to_sparse_id("什么") not in q_vec
    assert token_to_sparse_id("请问") not in q_vec
    assert token_to_sparse_id("不得") in q_vec
    assert token_to_sparse_id("严禁") in q_vec
    assert q_vec[token_to_sparse_id("不")] == pytest.approx(0.35)
    assert q_vec[token_to_sparse_id("不得")] == pytest.approx(1.0)


# ---------------------------------------------------------------------------
# PR25-AC06: 扫描/乱码 PDF 低内存红章与歪斜探针 + 零 page.image_bytes 驻留
# ---------------------------------------------------------------------------


def test_pr25_ac06_scan_and_garbled_pil_probes_without_image_bytes_retention() -> None:
    """PR25-AC06: 普通扫描页与乱码页真实触发红章探针，且均不持久化临时 PNG 到 page.image_bytes。"""
    # 构造一页无文本、带大块鲜红色印章方块的扫描 PDF
    red_seal_pdf = _make_pdf_bytes(
        [
            "0.95 0.05 0.05 rg 200 300 180 180 re f",
        ],
    )
    dom_scan = decode_pdf(red_seal_pdf)
    assert len(dom_scan.pages) == 1
    page = dom_scan.pages[0]
    assert page.is_scan_page is True
    assert page.has_red_seal is True
    assert page.image_bytes is None

    # 乱码页经 _build_page_vision_payload 光栅化时补跑红章探针，且不写回 page.image_bytes
    from app.pipelines.contracts import SourceRef

    dom_garbled = _make_dom("乱码红章")
    bind_document_ir_source(
        dom_garbled,
        source=SourceRef(
            filename="garbled.pdf",
            mime_type="application/pdf",
            sha256="0" * 64,
            size_bytes=len(red_seal_pdf),
            raw_bytes=red_seal_pdf,
            object_key="raw/garbled.pdf",
        ),
        input_family="pdf_ofd",
    )
    g_page = DocumentPage(
        page_no=1,
        raw_text="ÀÁÂÃÄÅÆÇÈÉÊËÌÍ",
        is_scan_page=False,
        has_red_seal=False,
        probe=PageProbeReport(
            page_no=1,
            visible_chars=14,
            bad_char_ratio=0.0,
            cjk_coverage=1.0,
            is_garbled=True,
            needs_vision=True,
            has_red_seal=False,
        ),
    )
    dom_garbled.pages = [g_page]
    png_bytes, mime = _build_page_vision_payload(g_page, dom_garbled)
    assert mime == "image/png"
    assert len(png_bytes) > 100
    assert g_page.has_red_seal is True
    assert g_page.probe is not None
    assert g_page.probe.has_red_seal is True
    assert g_page.image_bytes is None


# ---------------------------------------------------------------------------
# PR25-AC07: 父块单次批量 SQL、Qdrant 无前置 collection_exists/无在线 ALL、局部重试 PG 全量补齐
# ---------------------------------------------------------------------------


def test_pr25_ac07_batch_parent_sql_qdrant_search_rpc_and_partial_retry_pg_write(isolated_db: Path) -> None:
    """PR25-AC07: 父块单次 SQL、Qdrant search_hybrid 零 collection_exists 且无 ALL、only_doc_ids 重试 PG 全量写入。"""
    del isolated_db

    # 1) _collect_parent_preamble_hits 单次批量 SQL（3 个不同文档的父块只发 1 次 db.execute）
    parent_rows: list[Any] = []
    hits: list[RecallHit] = []
    for idx in range(3):
        b_uid = f"b-{idx}"
        d_uid = f"d-{idx}"
        p_nid = f"p-{idx}"
        row = MagicMock()
        row.chunk_uid = f"parent-chk-{idx}"
        row.point_id = f"pt-parent-{idx}"
        row.tenant_id = "t-1"
        row.kb_id = "kb-1"
        row.doc_uid = d_uid
        row.doc_version = 1
        row.build_uid = b_uid
        row.chunk_index = 0
        row.node_id = p_nid
        row.parent_node_id = None
        row.doc_title = f"文档 {idx}"
        row.heading_path = f"第{idx + 1}章"
        row.chunk_text = f"父章节前导正文 {idx}"
        row.raw_text = f"父章节前导正文 {idx}"
        row.raw_text_offset = 0
        row.page_start = 1
        row.std_code = None
        row.doc_year = 2025
        row.tag_facets_json = []
        row.prov_boxes_json = []
        row.token_count = 20
        parent_rows.append(row)
        hits.append(
            RecallHit(
                chunk=_make_chunk(f"child-{idx}", f"子条款 {idx}", doc_uid=d_uid, build_uid=b_uid, node_id=f"c-{idx}", parent_node_id=p_nid),
                score=0.8,
                channel="dbsf",
            ),
        )

    fake_result = MagicMock()
    fake_result.scalars.return_value.all.return_value = parent_rows
    fake_db = MagicMock()
    fake_db.execute = AsyncMock(return_value=fake_result)
    fake_storage = MagicMock()

    parent_hits = asyncio.run(
        _collect_parent_preamble_hits(
            fake_db,
            storage=fake_storage,
            tenant_id="t-1",
            kb_id="kb-1",
            hits=hits,
            visibility_map={},
            existing_chunk_uids={h.chunk.chunk_uid for h in hits},
            max_extra=4,
        ),
    )
    assert len(parent_hits) == 3
    assert fake_db.execute.await_count == 1

    # 2) QdrantHybridVectorStore.search_hybrid 不调 collection_exists、不传 ReadConsistencyType.ALL、404 返回空
    from app.core.config import BaseConfig

    store = QdrantHybridVectorStore(settings=BaseConfig(ENV="test", QDRANT_URL="http://127.0.0.1:6333"))
    mock_client = MagicMock()
    mock_client.collection_exists = AsyncMock(side_effect=AssertionError("search_hybrid 不得调用 collection_exists"))
    reply_obj = MagicMock()
    reply_obj.points = []
    mock_client.query_batch_points = AsyncMock(return_value=[reply_obj])
    store._get_client = MagicMock(return_value=mock_client)  # type: ignore[method-assign]

    target = VectorCollectionTarget(
        tenant_id="t-1",
        kb_id="kb-1",
        generation=1,
        dimensions=4,
        model="embedding-default",
        allow_lexical_fallback=True,
    )
    res = asyncio.run(store.search_hybrid(target, dense_vector=[0.5, 0.5, 0.5, 0.5], sparse_vector=None, limit=10))
    assert res.dense_hits == []
    assert mock_client.collection_exists.await_count == 0
    call_kwargs = mock_client.query_batch_points.call_args.kwargs
    assert "consistency" not in call_kwargs or call_kwargs["consistency"] != qmodels.ReadConsistencyType.ALL

    # 404 UnexpectedResponse 平滑返回空结果
    mock_client.query_batch_points = AsyncMock(
        side_effect=UnexpectedResponse(status_code=404, reason_phrase="Not Found", content=b"Collection not found", headers={}),
    )
    res_404 = asyncio.run(store.search_hybrid(target, dense_vector=[0.5, 0.5, 0.5, 0.5], sparse_vector=None, limit=10))
    assert res_404.dense_hits == []
    assert res_404.sparse_hits == []

    # gRPC NOT_FOUND 异常平滑返回空结果（不抛 50310）
    class _FakeGrpcStatus:
        name = "NOT_FOUND"

    class _FakeGrpcNotFoundError(Exception):
        def code(self) -> _FakeGrpcStatus:
            return _FakeGrpcStatus()

    mock_client.query_batch_points = AsyncMock(side_effect=_FakeGrpcNotFoundError("Collection not found"))
    res_grpc_404 = asyncio.run(store.search_hybrid(target, dense_vector=[0.5, 0.5, 0.5, 0.5], sparse_vector=None, limit=10))
    assert res_grpc_404.dense_hits == []
    assert res_grpc_404.sparse_hits == []

    # 3) index_and_verify_build 在 only_doc_ids 局部重试时仍全量写 PG kb_chunk_evidences 通过双目标核验
    from app.db.session import AsyncSessionLocal
    from tests.fakes.embedding_fake import DeterministicEmbeddingGateway

    fake_vs = InMemoryHybridVectorStore()
    fake_embed = DeterministicEmbeddingGateway(dimensions=16)
    chunks = [
        _make_chunk("chk-0", "第一条正文内容", doc_uid="doc-retry", build_uid="build-retry", chunk_index=0),
        _make_chunk("chk-1", "第二条正文内容", doc_uid="doc-retry", build_uid="build-retry", chunk_index=1),
        _make_chunk("chk-2", "第三条正文内容", doc_uid="doc-retry", build_uid="build-retry", chunk_index=2),
    ]
    retry_target = VectorCollectionTarget(
        tenant_id="t-1",
        kb_id="kb-1",
        generation=1,
        dimensions=16,
        model="embedding-default",
        allow_lexical_fallback=True,
    )

    async def _run_partial_retry() -> None:
        # 先把前 2 块写入 Qdrant（模拟首次 Qdrant 部分写入后崩溃，PG 尚未提交 0 行）
        first_two_ids = [build_chunk_doc_id("build-retry", 0), build_chunk_doc_id("build-retry", 1)]
        third_id = [build_chunk_doc_id("build-retry", 2)]
        await index_and_verify_build(
            vector_store=fake_vs,
            model_gateway=fake_embed,
            tenant_id="t-1",
            kb_id="kb-1",
            doc_uid="doc-retry",
            doc_version=1,
            generation=1,
            build_uid="build-retry",
            chunks=chunks[:2],
            target=retry_target,
            embedding_dim=16,
            only_doc_ids=first_two_ids,
        )
        # 模拟首次 PG 未写入（仅剩最后 1 块通过 only_doc_ids 局部重试）
        async with AsyncSessionLocal() as db:
            from sqlalchemy import delete

            from app.models.document import KbChunkEvidence

            await db.execute(delete(KbChunkEvidence).where(KbChunkEvidence.build_uid == "build-retry"))
            await db.commit()

            retry_result = await index_and_verify_build(
                vector_store=fake_vs,
                model_gateway=fake_embed,
                db=db,
                tenant_id="t-1",
                kb_id="kb-1",
                doc_uid="doc-retry",
                doc_version=1,
                generation=1,
                build_uid="build-retry",
                chunks=chunks,
                target=retry_target,
                embedding_dim=16,
                only_doc_ids=third_id,
            )
            assert retry_result.verified is True, f"局部重试应全量补齐 PG 证据表并通过双目标核验: {retry_result.error_detail}"

    asyncio.run(_run_partial_retry())
