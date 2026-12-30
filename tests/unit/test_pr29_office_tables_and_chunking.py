# -*- coding: utf-8 -*-
# @Time    : 2026-12-30 11:20:00
# @Author  : yangyuexiong
# @File    : test_pr29_office_tables_and_chunking.py
"""PR29 单元测试：Office 列表与表格内嵌图/分页、表格对齐与多级数字表头/横幅、OOXML 零成本直提与切块双预算。"""

from __future__ import annotations

import io
import zipfile

from PIL import Image

from app.core.enums import BBoxPrecision, ContentLayer
from app.documents.chunker import _decompose_unit_to_atoms, chunk_unified_dom
from app.documents.decoders import (
    DocumentFormat,
    _emit_office_content_images,
    _emit_office_elements,
    _office_block_text,
    _office_table_grid,
    _RawDOMBuilder,
    decode_office,
)
from app.documents.ooxml_enrich import extract_ooxml_chart_tables, extract_ooxml_omath_latex
from app.documents.table_span import (
    compile_logical_table,
    format_table_markdown,
    partition_table_rows_safecut,
)
from app.pipelines.contracts import DOMNode, UnifiedDOM
from app.utils.html_table import TableCellSpec, TableGrid

_RELS_XML = """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
  <Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="word/document.xml"/>
</Relationships>"""

_NUMBERING_XML = """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<w:numbering xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main">
  <w:abstractNum w:abstractNumId="0">
    <w:lvl w:ilvl="0"><w:start w:val="1"/><w:numFmt w:val="decimal"/><w:lvlText w:val="%1."/></w:lvl>
    <w:lvl w:ilvl="1"><w:start w:val="1"/><w:numFmt w:val="lowerLetter"/><w:lvlText w:val="%2)"/></w:lvl>
  </w:abstractNum>
  <w:abstractNum w:abstractNumId="1">
    <w:lvl w:ilvl="0"><w:numFmt w:val="bullet"/><w:lvlText w:val="•"/></w:lvl>
  </w:abstractNum>
  <w:num w:numId="1"><w:abstractNumId w:val="0"/></w:num>
  <w:num w:numId="2"><w:abstractNumId w:val="1"/></w:num>
</w:numbering>"""


def _make_png_bytes(width: int = 64, height: int = 64, color: tuple[int, int, int] = (30, 120, 210)) -> bytes:
    """生成用于内嵌图片测试的最小有效 PNG 字节流（>= 32x32 避开微图过滤）。"""
    img = Image.new("RGB", (width, height), color)
    buf = io.BytesIO()
    img.save(buf, format="PNG")
    return buf.getvalue()


def _build_docx_bytes(
    document_xml: str,
    *,
    doc_rels_xml: str | None = None,
    extra_parts: dict[str, bytes | str] | None = None,
    include_numbering: bool = True,
) -> bytes:
    """使用 zipfile 构造可被 office-oxide 真实解析的最小合规 .docx 字节流。"""
    ct_overrides = [
        '<Override PartName="/word/document.xml" ContentType="application/vnd.openxmlformats-officedocument.wordprocessingml.document.main+xml"/>',
    ]
    if include_numbering:
        ct_overrides.append(
            '<Override PartName="/word/numbering.xml" ContentType="application/vnd.openxmlformats-officedocument.wordprocessingml.numbering+xml"/>',
        )
    if extra_parts:
        ct_overrides.extend(
            f'<Override PartName="/{part_name}" ContentType="application/vnd.openxmlformats-officedocument.drawingml.chart+xml"/>'
            for part_name in extra_parts
            if part_name.endswith(".xml") and "charts/" in part_name
        )
    content_types_xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
        '<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
        '<Default Extension="xml" ContentType="application/xml"/>'
        '<Default Extension="png" ContentType="image/png"/>'
        f"{''.join(ct_overrides)}"
        "</Types>"
    )
    default_doc_rels = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        + (
            '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/numbering" Target="numbering.xml"/>'
            if include_numbering
            else ""
        )
        + "</Relationships>"
    )

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("[Content_Types].xml", content_types_xml)
        zf.writestr("_rels/.rels", _RELS_XML)
        zf.writestr("word/_rels/document.xml.rels", doc_rels_xml or default_doc_rels)
        if include_numbering:
            zf.writestr("word/numbering.xml", _NUMBERING_XML)
        zf.writestr("word/document.xml", document_xml)
        for name, payload in (extra_parts or {}).items():
            zf.writestr(name, payload)
    return buf.getvalue()


def test_pr29_ac01_docx_lists_nested_and_in_table_cells() -> None:
    """PR29-AC01：正文有序/无序/嵌套列表及表格单元格内列表全部落入 DOM 与切块。"""
    doc_xml = """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
    <w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main">
      <w:body>
        <w:p><w:pPr><w:numPr><w:ilvl w:val="0"/><w:numId w:val="1"/></w:numPr></w:pPr><w:r><w:t>设备验收总则第一条</w:t></w:r></w:p>
        <w:p><w:pPr><w:numPr><w:ilvl w:val="1"/><w:numId w:val="1"/></w:numPr></w:pPr><w:r><w:t>子项核查外观标识</w:t></w:r></w:p>
        <w:p><w:pPr><w:numPr><w:ilvl w:val="0"/><w:numId w:val="1"/></w:numPr></w:pPr><w:r><w:t>设备验收总则第二条</w:t></w:r></w:p>
        <w:p><w:pPr><w:numPr><w:ilvl w:val="0"/><w:numId w:val="2"/></w:numPr></w:pPr><w:r><w:t>无序补充说明要点</w:t></w:r></w:p>
        <w:tbl>
          <w:tr>
            <w:tc><w:p><w:r><w:t>检查项</w:t></w:r></w:p></w:tc>
            <w:tc><w:p><w:r><w:t>明细要求</w:t></w:r></w:p></w:tc>
          </w:tr>
          <w:tr>
            <w:tc><w:p><w:r><w:t>台账核对</w:t></w:r></w:p></w:tc>
            <w:tc>
              <w:p><w:pPr><w:numPr><w:ilvl w:val="0"/><w:numId w:val="1"/></w:numPr></w:pPr><w:r><w:t>表内要点一核对编号</w:t></w:r></w:p>
              <w:p><w:pPr><w:numPr><w:ilvl w:val="0"/><w:numId w:val="1"/></w:numPr></w:pPr><w:r><w:t>表内要点二核对日期</w:t></w:r></w:p>
            </w:tc>
          </w:tr>
        </w:tbl>
      </w:body>
    </w:document>"""

    raw_docx = _build_docx_bytes(doc_xml)
    dom = decode_office(raw_docx, DocumentFormat.DOCX)

    para_texts = [n.text for n in dom.root_nodes if n.kind == "paragraph"]
    assert any("1. 设备验收总则第一条" in t for t in para_texts)
    assert any("子项核查外观标识" in t for t in para_texts)
    assert any("2. 设备验收总则第二条" in t for t in para_texts)
    assert any("- 无序补充说明要点" in t for t in para_texts)

    table_nodes = [n for n in dom.root_nodes if n.kind == "table"]
    assert len(table_nodes) == 1
    assert "表内要点一核对编号" in table_nodes[0].text
    assert "表内要点二核对日期" in table_nodes[0].text

    chunks = chunk_unified_dom(
        dom,
        tenant_id="t1",
        kb_id="kb1",
        doc_uid="doc-pr29-ac01",
        doc_version=1,
        build_uid="b1",
    )
    joined_chunks = "\n".join(c.chunk_text for c in chunks)
    for expected in (
        "设备验收总则第一条",
        "子项核查外观标识",
        "设备验收总则第二条",
        "无序补充说明要点",
        "表内要点一核对编号",
        "表内要点二核对日期",
    ):
        assert expected in joined_chunks


def test_pr29_ac01_textbox_list_and_list_embedded_image() -> None:
    """PR29-AC01 补充：文本框内列表与列表项内嵌图片递归提取且保留字号/加粗/字体特征。"""
    import base64

    png_b64 = base64.b64encode(_make_png_bytes(64, 64)).decode("ascii")
    builder = _RawDOMBuilder(DocumentFormat.DOCX)
    elements = [
        {
            "type": "text_box",
            "content": [
                {
                    "type": "list",
                    "ordered": True,
                    "level": 0,
                    "items": [
                        {
                            "content": [
                                {
                                    "type": "paragraph",
                                    "content": [
                                        {"type": "text", "text": "文本框内列表项", "bold": True, "font_size_half_pt": 28, "font_name": "黑体"},
                                        {"type": "image", "format": "png", "data": png_b64, "alt": "列表内附图"},
                                    ],
                                },
                            ],
                        },
                    ],
                },
            ],
        },
    ]
    assert "1. 文本框内列表项" in _office_block_text(elements[0]["content"])
    _emit_office_elements(
        elements,
        builder=builder,
        page_no=1,
        layer=ContentLayer.BODY,
        page_width_emu=0.0,
        page_height_emu=0.0,
    )
    para_nodes = [n for n in builder.nodes if n.kind == "paragraph"]
    fig_nodes = [n for n in builder.nodes if n.kind == "figure"]
    assert any(n.text == "1. 文本框内列表项" and n.is_bold and n.font_size_pt == 14.0 and n.meta.get("font_names") == ["黑体"] for n in para_nodes)
    assert len(fig_nodes) >= 1
    assert len(builder.assets) == 1

    # 直接验证 _emit_office_content_images 也能递归穿过 list 抽图
    builder2 = _RawDOMBuilder(DocumentFormat.DOCX)
    extracted = _emit_office_content_images(
        elements[0]["content"],
        builder=builder2,
        page_no=1,
        layer=ContentLayer.BODY,
        bbox=None,
        precision=BBoxPrecision.PAGE_ANCHOR,
    )
    assert len(extracted) == 1
    assert len(builder2.assets) == 1


def test_pr29_ac02_table_cell_embedded_image_and_page_breaks() -> None:
    """PR29-AC02：表内 PNG 注册进 dom.assets 并产出 figure 节点；3 处 page_break 递增逻辑页码 1..4。"""
    png_bytes = _make_png_bytes(80, 60)
    doc_rels = """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
    <Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
      <Relationship Id="rIdImg1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/image" Target="media/image1.png"/>
    </Relationships>"""
    doc_xml = """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
    <w:document
      xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main"
      xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"
      xmlns:wp="http://schemas.openxmlformats.org/drawingml/2006/wordprocessingDrawing"
      xmlns:a="http://schemas.openxmlformats.org/drawingml/2006/main"
      xmlns:pic="http://schemas.openxmlformats.org/drawingml/2006/picture">
      <w:body>
        <w:p><w:r><w:t>第一页正文内容</w:t></w:r></w:p>
        <w:tbl>
          <w:tr>
            <w:tc><w:p><w:r><w:t>现场照片</w:t></w:r></w:p></w:tc>
            <w:tc>
              <w:p>
                <w:r>
                  <w:drawing>
                    <wp:inline>
                      <wp:extent cx="914400" cy="685800"/>
                      <wp:docPr id="1" name="表内示意图"/>
                      <a:graphic>
                        <a:graphicData uri="http://schemas.openxmlformats.org/drawingml/2006/picture">
                          <pic:pic>
                            <pic:nvPicPr><pic:cNvPr id="0" name="image1.png"/><pic:cNvPicPr/></pic:nvPicPr>
                            <pic:blipFill><a:blip r:embed="rIdImg1"/><a:stretch><a:fillRect/></a:stretch></pic:blipFill>
                            <pic:spPr><a:xfrm><a:off x="0" y="0"/><a:ext cx="914400" cy="685800"/></a:xfrm><a:prstGeom prst="rect"/></pic:spPr>
                          </pic:pic>
                        </a:graphicData>
                      </a:graphic>
                    </wp:inline>
                  </w:drawing>
                </w:r>
              </w:p>
            </w:tc>
          </w:tr>
        </w:tbl>
        <w:p><w:r><w:br w:type="page"/></w:r></w:p>
        <w:p><w:r><w:t>第二页正文内容</w:t></w:r></w:p>
        <w:p><w:r><w:br w:type="page"/></w:r></w:p>
        <w:p><w:r><w:t>第三页正文内容</w:t></w:r></w:p>
        <w:p><w:r><w:br w:type="page"/></w:r></w:p>
        <w:p><w:r><w:t>第四页正文内容</w:t></w:r></w:p>
      </w:body>
    </w:document>"""

    raw_docx = _build_docx_bytes(
        doc_xml,
        doc_rels_xml=doc_rels,
        extra_parts={"word/media/image1.png": png_bytes},
        include_numbering=False,
    )
    dom = decode_office(raw_docx, DocumentFormat.DOCX)

    fig_nodes = [n for n in dom.root_nodes if n.kind == "figure"]
    assert len(fig_nodes) >= 1
    assert fig_nodes[0].asset_ref is not None
    assert len(dom.assets) >= 1

    page_nos = [p.page_no for p in dom.pages]
    assert page_nos == [1, 2, 3, 4]
    assert "第一页正文内容" in dom.pages[0].raw_text
    assert "第二页正文内容" in dom.pages[1].raw_text
    assert "第三页正文内容" in dom.pages[2].raw_text
    assert "第四页正文内容" in dom.pages[3].raw_text


def test_pr29_ac03_ragged_doc_table_vmerge_numeric_subheader_and_banner() -> None:
    """PR29-AC03：缺列行补齐、纵向合并多级数字子表头识别与全宽单值横幅标题剥离。"""
    # 1) 缺列 .doc 表格矩形对齐
    ragged_table_elem = {
        "type": "table",
        "rows": [
            {"is_header": True, "cells": [{"content": [{"type": "text", "text": f"列{i}"}]} for i in range(1, 6)]},
            {"is_header": False, "cells": [{"content": [{"type": "text", "text": f"值{i}"}]} for i in range(1, 4)]},
        ],
    }
    grid, _ = _office_table_grid(ragged_table_elem, page_no=1)
    assert grid is not None
    assert grid.num_rows == 2
    assert grid.num_cols == 5
    covered = {(c.row + dr, c.col + dc) for c in grid.cells for dr in range(c.row_span) for dc in range(c.col_span)}
    assert len(covered) == grid.num_rows * grid.num_cols
    expanded = grid.to_expanded_rows()
    assert len(expanded) == 2
    assert all(len(row) == 5 for row in expanded)
    assert expanded[1] == ["值1", "值2", "值3", "", ""]

    # 2) 显式 vmerge_coords 下的多级纯数字子表头（10月 -> 10 / 11 / 13）
    schedule_grid = TableGrid(
        num_rows=3,
        num_cols=5,
        cells=(
            TableCellSpec(row=0, col=0, row_span=2, col_span=1, text="序号", is_header=False),
            TableCellSpec(row=0, col=1, row_span=2, col_span=1, text="作业项目", is_header=False),
            TableCellSpec(row=0, col=2, row_span=1, col_span=3, text="10月", is_header=False),
            TableCellSpec(row=1, col=2, row_span=1, col_span=1, text="10", is_header=False),
            TableCellSpec(row=1, col=3, row_span=1, col_span=1, text="11", is_header=False),
            TableCellSpec(row=1, col=4, row_span=1, col_span=1, text="13", is_header=False),
            TableCellSpec(row=2, col=0, row_span=1, col_span=1, text="1", is_header=False),
            TableCellSpec(row=2, col=1, row_span=1, col_span=1, text="巡检A", is_header=False),
            TableCellSpec(row=2, col=2, row_span=1, col_span=1, text="完成", is_header=False),
            TableCellSpec(row=2, col=3, row_span=1, col_span=1, text="进行中", is_header=False),
            TableCellSpec(row=2, col=4, row_span=1, col_span=1, text="计划", is_header=False),
        ),
    )
    # 校验 to_expanded_rows 既有水平填充语义不变
    sched_rows = schedule_grid.to_expanded_rows()
    assert sched_rows[0] == ["序号", "作业项目", "10月", "10月", "10月"]

    raw_rows, explicit_hdr, vmerge_set, allow_caret = schedule_grid.compile_inputs()
    compiled_sched = compile_logical_table(
        raw_rows,
        max_header_rows=3,
        explicit_header_rows=explicit_hdr,
        vmerge_coords=vmerge_set,
        allow_caret_sentinel=allow_caret,
    )
    assert compiled_sched is not None
    assert compiled_sched.header_row_count == 2
    assert compiled_sched.header_row == ["序号", "作业项" if False else "作业项目", "10月/10", "10月/11", "10月/13"]
    assert compiled_sched.logical_rows == [["1", "巡检A", "完成", "进行中", "计划"]]

    # 3) 全宽单值横幅标题剥离，不再拼进每一列列名
    banner_text = "审批单1：年度设备台账与检修排班汇总表"
    banner_grid = TableGrid(
        num_rows=3,
        num_cols=4,
        cells=(
            TableCellSpec(row=0, col=0, row_span=1, col_span=4, text=banner_text, is_header=True),
            TableCellSpec(row=1, col=0, row_span=1, col_span=1, text="编号", is_header=True),
            TableCellSpec(row=1, col=1, row_span=1, col_span=1, text="设备名称", is_header=True),
            TableCellSpec(row=1, col=2, row_span=1, col_span=1, text="负责人", is_header=True),
            TableCellSpec(row=1, col=3, row_span=1, col_span=1, text="状态", is_header=True),
            TableCellSpec(row=2, col=0, row_span=1, col_span=1, text="EQ-01", is_header=False),
            TableCellSpec(row=2, col=1, row_span=1, col_span=1, text="水泵机组", is_header=False),
            TableCellSpec(row=2, col=2, row_span=1, col_span=1, text="张三", is_header=False),
            TableCellSpec(row=2, col=3, row_span=1, col_span=1, text="正常", is_header=False),
        ),
    )
    b_rows, b_hdr, b_vmerge, b_caret = banner_grid.compile_inputs()
    compiled_banner = compile_logical_table(
        b_rows,
        max_header_rows=3,
        explicit_header_rows=b_hdr,
        vmerge_coords=b_vmerge,
        allow_caret_sentinel=b_caret,
    )
    assert compiled_banner is not None
    assert compiled_banner.banner_title == banner_text
    assert compiled_banner.header_row == ["编号", "设备名称", "负责人", "状态"]
    md = format_table_markdown(
        compiled_banner.header_row,
        compiled_banner.logical_rows,
        banner_title=compiled_banner.banner_title,
        allow_caret_sentinel=b_caret,
    )
    assert md.count(banner_text) == 1
    assert f"表格标题: {banner_text}" in md


def test_pr29_ac04_ooxml_chart_and_omath_zero_cost_extraction() -> None:
    """PR29-AC04：零 VLM 调用直提 OOXML <c:chart> 数值表与复杂 <m:oMath> LaTeX 公式。"""
    chart_xml = """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
    <c:chartSpace xmlns:c="http://schemas.openxmlformats.org/drawingml/2006/chart"
                  xmlns:a="http://schemas.openxmlformats.org/drawingml/2006/main">
      <c:chart>
        <c:title>
          <c:tx><c:rich><a:bodyPr/><a:lstStyle/><a:p><a:r><a:t>季度产量对比</a:t></a:r></a:p></c:rich></c:tx>
        </c:title>
        <c:plotArea>
          <c:barChart>
            <c:ser>
              <c:tx><c:strRef><c:strCache><c:pt idx="0"><c:v>计划产量</c:v></c:pt></c:strCache></c:strRef></c:tx>
              <c:cat><c:strRef><c:strCache>
                <c:pt idx="0"><c:v>Q1</c:v></c:pt>
                <c:pt idx="1"><c:v>Q2</c:v></c:pt>
              </c:strCache></c:strRef></c:cat>
              <c:val><c:numRef><c:numCache>
                <c:pt idx="0"><c:v>120</c:v></c:pt>
                <c:pt idx="1"><c:v>150</c:v></c:pt>
              </c:numCache></c:numRef></c:val>
            </c:ser>
            <c:ser>
              <c:tx><c:strRef><c:strCache><c:pt idx="0"><c:v>实际产量</c:v></c:pt></c:strCache></c:strRef></c:tx>
              <c:cat><c:strRef><c:strCache>
                <c:pt idx="0"><c:v>Q1</c:v></c:pt>
                <c:pt idx="1"><c:v>Q2</c:v></c:pt>
              </c:strCache></c:strRef></c:cat>
              <c:val><c:numRef><c:numCache>
                <c:pt idx="0"><c:v>118</c:v></c:pt>
                <c:pt idx="1"><c:v>162</c:v></c:pt>
              </c:numCache></c:numRef></c:val>
            </c:ser>
          </c:barChart>
        </c:plotArea>
      </c:chart>
    </c:chartSpace>"""

    doc_xml = """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
    <w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main"
                xmlns:m="http://schemas.openxmlformats.org/officeDocument/2006/math">
      <w:body>
        <w:p><w:r><w:t>性能指标计算公式如下：</w:t></w:r></w:p>
        <w:p>
          <m:oMath>
            <m:r><m:t>E=</m:t></m:r>
            <m:f>
              <m:num><m:sSup><m:e><m:r><m:t>x</m:t></m:r></m:e><m:sup><m:r><m:t>2</m:t></m:r></m:sup></m:sSup></m:num>
              <m:den><m:rad><m:e><m:sSub><m:e><m:r><m:t>y</m:t></m:r></m:e><m:sub><m:r><m:t>0</m:t></m:r></m:sub></m:sSub></m:e></m:rad></m:den>
            </m:f>
          </m:oMath>
        </w:p>
      </w:body>
    </w:document>"""

    raw_docx = _build_docx_bytes(
        doc_xml,
        extra_parts={"word/charts/chart1.xml": chart_xml},
        include_numbering=False,
    )

    charts = extract_ooxml_chart_tables(raw_docx)
    assert len(charts) == 1
    chart_title, chart_rows = charts[0]
    assert chart_title == "季度产量对比"
    assert chart_rows == [
        ["类别", "计划产量", "实际产量"],
        ["Q1", "120", "118"],
        ["Q2", "150", "162"],
    ]

    formulas = extract_ooxml_omath_latex(raw_docx)
    assert len(formulas) == 1
    assert r"\frac{x^{2}}{\sqrt{y_{0}}}" in formulas[0]

    dom = decode_office(raw_docx, DocumentFormat.DOCX)
    chart_assets = [a for a in dom.assets.values() if a.native_chart_rows]
    math_assets = [a for a in dom.assets.values() if a.math_latex]
    assert len(chart_assets) == 1
    assert len(math_assets) == 1

    chunks = chunk_unified_dom(
        dom,
        tenant_id="t1",
        kb_id="kb1",
        doc_uid="doc-pr29-ac04",
        doc_version=1,
        build_uid="b1",
    )
    all_text = "\n".join(c.chunk_text for c in chunks)
    assert "162" in all_text
    assert r"\frac{x^{2}}{\sqrt{y_{0}}}" in all_text


def test_pr29_ac05_table_dual_budget_chinese_hard_split_and_heading_rollup() -> None:
    """PR29-AC05：表格行数+Token双约束、无标点中文硬切步长控制、兄弟短子节合并后 section_heading 上卷。"""
    # 1) 每行 220+ 汉字的 12 行评审表，在 target_tokens=480 下自动拆为多块且每块不超预算
    long_desc = "本项目评审意见要求严格核查工艺参数与施工验收记录确保全部指标满足国家规范要求并完成现场复核归档留痕" * 4
    cells: list[TableCellSpec] = [
        TableCellSpec(row=0, col=0, text="序号", is_header=True),
        TableCellSpec(row=0, col=1, text="评审事项", is_header=True),
        TableCellSpec(row=0, col=2, text="详细说明", is_header=True),
    ]
    for r in range(1, 13):
        cells.append(TableCellSpec(row=r, col=0, text=str(r), is_header=False))
        cells.append(TableCellSpec(row=r, col=1, text=f"评审条目{r}", is_header=False))
        cells.append(TableCellSpec(row=r, col=2, text=f"条目{r}：{long_desc}", is_header=False))

    big_grid = TableGrid(num_rows=13, num_cols=3, cells=tuple(cells))
    raw_rows, explicit_hdr, vmerge_set, allow_caret = big_grid.compile_inputs()
    compiled = compile_logical_table(
        raw_rows,
        explicit_header_rows=explicit_hdr,
        vmerge_coords=vmerge_set,
        allow_caret_sentinel=allow_caret,
    )
    assert compiled is not None
    token_batches = partition_table_rows_safecut(compiled, max_rows_per_chunk=12, max_tokens_per_chunk=420, header_tokens=20)
    assert len(token_batches) >= 4
    assert sum(len(b) for b in token_batches) == 12

    table_dom = UnifiedDOM(
        doc_title="评审记录表",
        std_series_key=None,
        std_year=None,
        is_draft=False,
        root_nodes=[
            DOMNode(
                node_id="tbl-1",
                parent_id=None,
                kind="table",
                title="",
                text="",
                layer=ContentLayer.BODY,
                page_no=1,
                table_grid=big_grid,
            ),
        ],
    )
    table_chunks = chunk_unified_dom(
        table_dom,
        tenant_id="t1",
        kb_id="kb1",
        doc_uid="doc-table",
        doc_version=1,
        build_uid="b-tbl",
        target_tokens=480,
        max_table_rows_per_chunk=12,
    )
    assert len(table_chunks) >= 4
    assert all(chunk.token_count <= 520 for chunk in table_chunks)

    # 2) 1500 字无标点中文段硬切：每个原子 <= body_budget，绝不膨胀至 2 * cap
    no_punct_cn = "设备安装调试运行维护规范条款验证说明" * 100  # 1600 汉字
    para_node = DOMNode(
        node_id="p-long",
        parent_id=None,
        kind="paragraph",
        title="",
        text=no_punct_cn,
        layer=ContentLayer.BODY,
        page_no=1,
    )
    atoms = _decompose_unit_to_atoms(para_node, no_punct_cn, max_atom_tokens=300)
    assert len(atoms) >= 5
    assert all(atom.tokens <= 300 for atom in atoms)
    assert "".join(atom.text for atom in atoms) == no_punct_cn

    # 3) 兄弟短子节合并后 section_heading 上卷至父章，parent_node_id / node_id 准确指向父章
    p1 = DOMNode(node_id="p-sub1", parent_id="h-sub1", kind="paragraph", title="", text="子节一简要说明内容。", layer=ContentLayer.BODY, page_no=1)
    p2 = DOMNode(node_id="p-sub2", parent_id="h-sub2", kind="paragraph", title="", text="子节二简要说明内容。", layer=ContentLayer.BODY, page_no=1)
    h_sub1 = DOMNode(
        node_id="h-sub1",
        parent_id="h-parent",
        kind="heading",
        title="2.1 外观检查",
        text="",
        level=2,
        layer=ContentLayer.BODY,
        page_no=1,
        children=[p1],
    )
    h_sub2 = DOMNode(
        node_id="h-sub2",
        parent_id="h-parent",
        kind="heading",
        title="2.2 功能检查",
        text="",
        level=2,
        layer=ContentLayer.BODY,
        page_no=1,
        children=[p2],
    )
    h_parent = DOMNode(
        node_id="h-parent",
        parent_id=None,
        kind="heading",
        title="第二章 现场验收",
        text="",
        level=1,
        layer=ContentLayer.BODY,
        page_no=1,
        children=[h_sub1, h_sub2],
    )
    rollup_dom = UnifiedDOM(
        doc_title="验收手册",
        std_series_key=None,
        std_year=None,
        is_draft=False,
        root_nodes=[h_parent],
    )
    rollup_chunks = chunk_unified_dom(
        rollup_dom,
        tenant_id="t1",
        kb_id="kb1",
        doc_uid="doc-rollup",
        doc_version=1,
        build_uid="b-rollup",
        target_tokens=640,
        profile="manual",
    )
    assert len(rollup_chunks) == 1
    merged_chunk = rollup_chunks[0]
    assert merged_chunk.heading_path == "验收手册 > 第二章 现场验收"
    assert "【2.1 外观检查】" in merged_chunk.raw_text
    assert "【2.2 功能检查】" in merged_chunk.raw_text
    assert merged_chunk.parent_node_id == "h-parent" or merged_chunk.node_id == "h-parent"
    assert merged_chunk.parent_node_id != "h-sub1"


def _make_emf_with_text_and_optional_png(texts: list[str], *, embedded_png: bytes = b"") -> bytes:
    """构造最小合法 EMF 二进制流（含 EMR_HEADER + EMR_EXTTEXTOUTW / 可选 EMR_GDICOMMENT PNG + EMR_EOF）。"""
    import struct

    # 88-byte minimal EMR_HEADER with " EMF" signature at offset 40 and bounds 0..120 x 0..60
    hdr = bytearray(88)
    struct.pack_into("<II", hdr, 0, 1, 88)
    struct.pack_into("<iiii", hdr, 8, 0, 0, 120, 60)
    hdr[40:44] = b" EMF"
    out = bytearray(hdr)

    for txt in texts:
        enc = txt.encode("utf-16-le")
        padded = enc + b"\x00" * ((4 - (len(enc) % 4)) % 4)
        off_str = 76
        rsize = off_str + len(padded)
        rec = bytearray(rsize)
        struct.pack_into("<II", rec, 0, 84, rsize)
        struct.pack_into("<II", rec, 44, len(txt), off_str)
        rec[off_str : off_str + len(enc)] = enc
        out.extend(rec)

    if embedded_png:
        payload = b"EMF+" + embedded_png
        padded = payload + b"\x00" * ((4 - (len(payload) % 4)) % 4)
        rsize = 12 + len(padded)
        rec = bytearray(rsize)
        struct.pack_into("<III", rec, 0, 70, rsize, len(payload))
        rec[12 : 12 + len(payload)] = payload
        out.extend(rec)

    eof = struct.pack("<IIIII", 14, 20, 0, 16, 20)
    out.extend(eof)
    return bytes(out)


def test_emf_vector_text_extraction_and_uncaptioned_photo_budget_fallback() -> None:
    """验证 EMF 附件/矢量图零成本文本抽取、EMF+ 内嵌 PNG 解包及无题注照片 VLM 配额满时降级 OCR。"""
    from app.documents.figure_triage import (
        FigureCandidate,
        FigureTier,
        analyze_image_metrics,
        classify_figure_tier,
        extract_emf_embedded_png,
        extract_vector_metafile_text,
        plan_document_figure_budget,
    )

    emf_bytes = _make_emf_with_text_and_optional_png(["风险管控措", "施清单.docx"])
    assert extract_vector_metafile_text(emf_bytes, "image/x-emf") == "风险管控措施清单.docx"
    cand_emf = FigureCandidate(asset_id="emf-1", sha256="a" * 64, mime_type="image/x-emf", image_bytes=emf_bytes)
    dec_emf = classify_figure_tier(cand_emf, analyze_image_metrics(emf_bytes, "image/x-emf"))
    assert dec_emf.tier == FigureTier.ZERO_COST_XML
    assert dec_emf.reason == "vector_metafile_embedded_text"

    png_bytes = _make_png_bytes(80, 60)
    emf_plus = _make_emf_with_text_and_optional_png([], embedded_png=png_bytes)
    assert extract_vector_metafile_text(emf_plus, "image/x-emf") == ""
    unwrapped = extract_emf_embedded_png(emf_plus)
    assert unwrapped.startswith(b"\x89PNG\r\n\x1a\n")

    # 构造高熵彩色照片，无题注且 max_vlm_elements=0 时应降级 OCR_ONLY 而非退回无提供方死占位
    from PIL import Image

    photo_img = Image.new("RGB", (200, 150))
    px = photo_img.load()
    assert px is not None
    for y in range(150):
        for x in range(200):
            px[x, y] = ((x * 37 + y * 13) % 256, (x * 19 + y * 53) % 256, (x * 71 + y * 29) % 256)
    buf = io.BytesIO()
    photo_img.save(buf, format="PNG")
    photo_bytes = buf.getvalue()
    cand_photo = FigureCandidate(asset_id="photo-1", sha256="b" * 64, mime_type="image/png", image_bytes=photo_bytes, caption="")
    decisions, _ = plan_document_figure_budget([cand_photo], max_vision_elements=4, max_vlm_elements=0)
    assert decisions["photo-1"].tier == FigureTier.OCR_ONLY
    assert decisions["photo-1"].preferred_provider != "none"


def test_generality_table_headers_ooxml_page_anchor_and_spatial_emf_wmf_dib() -> None:
    """通用性回归：无横跨表头绝不误吞纵向合并数据行、OOXML 图表公式按真实页码锚定、Visio 空间 EMF / WMF / GDI DIB 通用提取。"""
    import struct

    from app.documents.figure_triage import extract_emf_embedded_png, extract_vector_metafile_text, is_attachment_filename_text
    from app.documents.ooxml_enrich import extract_ooxml_chart_items, extract_ooxml_omath_items

    # 1) 无横向 colspan 的数据表（col 0 从 row 0 起纵向合并 3 行）：不得误吞数据行为表头
    headless_grid = TableGrid(
        num_rows=3,
        num_cols=3,
        cells=(
            TableCellSpec(row=0, col=0, row_span=3, col_span=1, text="准备阶段", is_header=False),
            TableCellSpec(row=0, col=1, row_span=1, col_span=1, text="检查项A", is_header=False),
            TableCellSpec(row=0, col=2, row_span=1, col_span=1, text="合格", is_header=False),
            TableCellSpec(row=1, col=1, row_span=1, col_span=1, text="检查项B", is_header=False),
            TableCellSpec(row=1, col=2, row_span=1, col_span=1, text="合格", is_header=False),
            TableCellSpec(row=2, col=1, row_span=1, col_span=1, text="检查项C", is_header=False),
            TableCellSpec(row=2, col=2, row_span=1, col_span=1, text="待复检", is_header=False),
        ),
    )
    raw_h, exp_h, vm_h, caret_h = headless_grid.compile_inputs()
    compiled_h = compile_logical_table(raw_h, explicit_header_rows=exp_h, vmerge_coords=vm_h, allow_caret_sentinel=caret_h)
    assert compiled_h is not None
    assert compiled_h.header_row_count == 1
    assert len(compiled_h.logical_rows) == 2

    # 2) 全宽单值横幅后紧跟纯数字数据行：不得把纯数字数据行吞进表头
    banner_num_grid = TableGrid(
        num_rows=3,
        num_cols=3,
        cells=(
            TableCellSpec(row=0, col=0, row_span=1, col_span=3, text="季度指标汇总", is_header=False),
            TableCellSpec(row=1, col=0, row_span=1, col_span=1, text="100", is_header=False),
            TableCellSpec(row=1, col=1, row_span=1, col_span=1, text="200", is_header=False),
            TableCellSpec(row=1, col=2, row_span=1, col_span=1, text="300", is_header=False),
            TableCellSpec(row=2, col=0, row_span=1, col_span=1, text="400", is_header=False),
            TableCellSpec(row=2, col=1, row_span=1, col_span=1, text="500", is_header=False),
            TableCellSpec(row=2, col=2, row_span=1, col_span=1, text="600", is_header=False),
        ),
    )
    raw_bn, exp_bn, vm_bn, caret_bn = banner_num_grid.compile_inputs()
    compiled_bn = compile_logical_table(raw_bn, explicit_header_rows=exp_bn, vmerge_coords=vm_bn, allow_caret_sentinel=caret_bn)
    assert compiled_bn is not None
    assert compiled_bn.header_row_count == 1
    assert len(compiled_bn.logical_rows) == 2

    # 3) 多页 DOCX：第 2 页图与公式按 OPC 关系与分页符落到 page_no=2，而非硬塞 page_no=1
    doc_rels = """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
    <Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
      <Relationship Id="rIdChart2" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/chart" Target="charts/chart1.xml"/>
    </Relationships>"""
    doc_xml = """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
    <w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main"
                xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"
                xmlns:c="http://schemas.openxmlformats.org/drawingml/2006/chart"
                xmlns:m="http://schemas.openxmlformats.org/officeDocument/2006/math">
      <w:body>
        <w:p><w:r><w:t>第一页概述</w:t></w:r></w:p>
        <w:p><w:r><w:br w:type="page"/></w:r></w:p>
        <w:p><w:r><w:t>第二页性能指标分析</w:t></w:r></w:p>
        <w:p><w:r><w:drawing><c:chart r:id="rIdChart2"/></w:drawing></w:r></w:p>
        <w:p><m:oMath><m:f><m:num><m:r><m:t>U</m:t></m:r></m:num><m:den><m:r><m:t>R</m:t></m:r></m:den></m:f></m:oMath></w:p>
      </w:body>
    </w:document>"""
    chart_xml = """<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
    <c:chartSpace xmlns:c="http://schemas.openxmlformats.org/drawingml/2006/chart"
                  xmlns:a="http://schemas.openxmlformats.org/drawingml/2006/main">
      <c:chart>
        <c:title><c:tx><c:rich><a:p><a:r><a:t>吞吐对比</a:t></a:r></a:p></c:rich></c:tx></c:title>
        <c:plotArea><c:barChart><c:ser>
          <c:tx><c:v>QPS</c:v></c:tx>
          <c:cat><c:strRef><c:strCache><c:pt idx="0"><c:v>V1</c:v></c:pt><c:pt idx="1"><c:v>V2</c:v></c:pt></c:strCache></c:strRef></c:cat>
          <c:val><c:numRef><c:numCache><c:pt idx="0"><c:v>100</c:v></c:pt><c:pt idx="1"><c:v>500</c:v></c:pt></c:numCache></c:numRef></c:val>
        </c:ser></c:barChart></c:plotArea>
      </c:chart>
    </c:chartSpace>"""
    multi_docx = _build_docx_bytes(doc_xml, doc_rels_xml=doc_rels, extra_parts={"word/charts/chart1.xml": chart_xml.encode("utf-8")}, include_numbering=False)
    chart_items = extract_ooxml_chart_items(multi_docx)
    math_items = extract_ooxml_omath_items(multi_docx)
    assert len(chart_items) == 1
    assert chart_items[0].page_no == 2
    assert "第二页性能指标分析" in chart_items[0].anchor_text
    assert len(math_items) == 1
    assert math_items[0].page_no == 2
    decoded_multi = decode_office(multi_docx, DocumentFormat.DOCX)
    chart_nodes = [n for n in decoded_multi.root_nodes if n.meta.get("source") == "ooxml_chart"]
    math_nodes = [n for n in decoded_multi.root_nodes if n.meta.get("source") == "ooxml_omath"]
    assert len(chart_nodes) == 1
    assert chart_nodes[0].page_no == 2
    assert len(math_nodes) == 1
    assert math_nodes[0].page_no == 2

    # 4) 多框 Visio 空间 EMF（按 rclBounds 保留 | 与换行，不粘连成一串，也不误判为附件）
    hdr = bytearray(88)
    struct.pack_into("<II", hdr, 0, 1, 88)
    struct.pack_into("<iiii", hdr, 8, 0, 0, 600, 300)
    hdr[40:44] = b" EMF"
    visio_emf = bytearray(hdr)
    for left, top, right, bottom, label in [
        (300, 20, 420, 44, "审核通过"),
        (20, 20, 120, 44, "提交申请"),
        (20, 140, 120, 164, "现场实施"),
        (300, 140, 420, 164, "验收归档"),
    ]:
        enc = label.encode("utf-16-le")
        padded = enc + b"\x00" * ((4 - (len(enc) % 4)) % 4)
        rsize = 76 + len(padded)
        rec = bytearray(rsize)
        struct.pack_into("<II", rec, 0, 84, rsize)
        struct.pack_into("<iiii", rec, 8, left, top, right, bottom)
        struct.pack_into("<II", rec, 44, len(label), 76)
        rec[76 : 76 + len(enc)] = enc
        visio_emf.extend(rec)
    visio_emf.extend(struct.pack("<IIIII", 14, 20, 0, 16, 20))
    spatial_text = extract_vector_metafile_text(bytes(visio_emf), "image/x-emf")
    assert spatial_text == "提交申请 | 审核通过\n现场实施 | 验收归档"
    assert not is_attachment_filename_text(spatial_text)

    # 5) 传统 WMF（META_EXTTEXTOUT 0x0A32，标准 18 字节 WMF 头）零成本文本抽取
    wmf_hdr = struct.pack("<HHHIHIH", 1, 9, 0x0300, 30, 0, 16, 0)
    txt_b = "流程步骤A".encode("gb18030")
    txt_pad = txt_b + (b"\x00" if len(txt_b) % 2 else b"")
    rec_bytes = 14 + len(txt_pad)
    wmf_rec = struct.pack("<IHhhHH", rec_bytes // 2, 0x0A32, 20, 10, len(txt_b), 0) + txt_pad
    wmf_eof = struct.pack("<IH", 3, 0)
    wmf_raw = wmf_hdr + wmf_rec + wmf_eof
    assert extract_vector_metafile_text(wmf_raw, "image/x-wmf") == "流程步骤A"

    # 6) 经典 GDI EMF 内嵌 24-bit DIB（EMR_STRETCHDIBITS = 81）无损解包为 PNG
    from PIL import Image

    dib_buf = io.BytesIO()
    Image.new("RGB", (64, 56), (12, 128, 220)).save(dib_buf, format="BMP")
    bmp_full = dib_buf.getvalue()
    pixel_off = struct.unpack_from("<I", bmp_full, 10)[0]
    bmi_part = bmp_full[14:pixel_off]
    bits_part = bmp_full[pixel_off:]
    dib_hdr = bytearray(88)
    struct.pack_into("<II", dib_hdr, 0, 1, 88)
    struct.pack_into("<iiii", dib_hdr, 8, 0, 0, 64, 56)
    dib_hdr[40:44] = b" EMF"
    off_bmi = 80
    off_bits = off_bmi + len(bmi_part)
    dib_payload_len = off_bits + len(bits_part)
    dib_rsize = (dib_payload_len + 3) & ~3
    dib_rec = bytearray(dib_rsize)
    struct.pack_into("<II", dib_rec, 0, 81, dib_rsize)
    struct.pack_into("<IIII", dib_rec, 48, off_bmi, len(bmi_part), off_bits, len(bits_part))
    dib_rec[off_bmi : off_bmi + len(bmi_part)] = bmi_part
    dib_rec[off_bits : off_bits + len(bits_part)] = bits_part
    gdi_emf = bytes(dib_hdr) + bytes(dib_rec) + struct.pack("<IIIII", 14, 20, 0, 16, 20)
    unwrapped_dib = extract_emf_embedded_png(gdi_emf)
    assert unwrapped_dib.startswith(b"\x89PNG\r\n\x1a\n")
    with Image.open(io.BytesIO(unwrapped_dib)) as decoded_img:
        assert decoded_img.size == (64, 56)
