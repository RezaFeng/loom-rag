# -*- coding: utf-8 -*-
"""纯离线确定性合成真值集生成器（覆盖 PDF 矢量合并表、Word 多级章表、Excel 多表与扫描视觉磁带）。

零 ``app`` 依赖，仅使用标准库与底层文档构造原语，供离线 CI 在数秒内完成全格式回归验证。
"""

from __future__ import annotations

import io
import zipfile
import zlib
from dataclasses import dataclass
from pathlib import Path
from xml.sax.saxutils import escape as xml_escape

from PIL import Image

from tools.parsing_eval.cassette import VisionCassette
from tools.parsing_eval.schema import EvalHeadingNode, GroundTruthSpec


@dataclass(frozen=True, slots=True)
class SyntheticSample:
    """单条内存合成测试样本（原件字节 + 精确 Ground Truth）。"""

    filename: str
    raw_bytes: bytes
    ground_truth: GroundTruthSpec


def _build_tounicode_cmap(chars: str) -> bytes:
    unique = sorted(set(chars))
    blocks: list[str] = []
    for idx in range(0, len(unique), 100):
        chunk = unique[idx : idx + 100]
        lines = [f"{len(chunk)} beginbfchar"]
        for ch in chunk:
            hex_u = ch.encode("utf-16-be").hex().upper()
            lines.append(f"<{hex_u}> <{hex_u}>")
        lines.append("endbfchar")
        blocks.append("\n".join(lines))
    cmap = (
        "/CIDInit /ProcSet findresource begin\n12 dict begin\nbegincmap\n"
        "/CIDSystemInfo << /Registry (Adobe) /Ordering (UCS) /Supplement 0 >> def\n"
        "/CMapName /Adobe-Identity-UCS def\n/CMapType 2 def\n"
        "1 begincodespacerange\n<0000> <FFFF>\nendcodespacerange\n" + "\n".join(blocks) + "\nendcmap\nCMapName currentdict /CMap defineresource pop\nend\nend\n"
    )
    return cmap.encode("ascii")


def _encode_ucs2(text: str) -> bytes:
    return b"<" + text.encode("utf-16-be").hex().upper().encode("ascii") + b">"


def _assemble_pdf(objects: list[bytes]) -> bytes:
    out = bytearray(b"%PDF-1.4\n%\xe2\xe3\xcf\xd3\n")
    offsets: list[int] = [0]
    for obj_num, body in enumerate(objects, start=1):
        offsets.append(len(out))
        out.extend(f"{obj_num} 0 obj\n".encode("ascii"))
        out.extend(body)
        out.extend(b"\nendobj\n")
    xref = len(out)
    out.extend(f"xref\n0 {len(objects) + 1}\n0000000000 65535 f \n".encode("ascii"))
    for off in offsets[1:]:
        out.extend(f"{off:010d} 00000 n \n".encode("ascii"))
    out.extend(f"trailer\n<< /Size {len(objects) + 1} /Root 1 0 R >>\nstartxref\n{xref}\n%%EOF\n".encode("ascii"))
    return bytes(out)


def _build_chinese_vector_table_pdf() -> SyntheticSample:
    """构造带多级中文标题与 3x3 矢量线框合并表的原生 PDF。"""
    lines_stream_items: list[tuple[float, float, float, str]] = [
        (72, 780, 16, "第1章 保护定值与接地要求"),
        (72, 752, 13, "1.1 保护接地电阻限值"),
        (72, 728, 11, "第4.2.1条 有效接地系统保护接地电阻最大不得超过5欧姆，检修前必须核验接地引下线完好。"),
        (72, 700, 13, "1.2 典型设备参数表"),
    ]
    # 矢量表格坐标（PDF 左下角为原点）
    x_cols = [72.0, 210.0, 360.0, 510.0]
    y_rows = [675.0, 645.0, 615.0, 585.0]
    cell_texts: list[tuple[float, float, str]] = [
        (82, 655, "设备类型"),
        (220, 655, "额定电压"),
        (370, 655, "耐压标准"),
        (82, 600, "主变压器"),  # 跨第 2、3 行（rowspan=2）
        (220, 625, "110kV"),
        (370, 625, "200kV"),
        (220, 595, "220kV"),
        (370, 595, "395kV"),
    ]
    all_chars = "".join(t for _, _, _, t in lines_stream_items) + "".join(t for _, _, t in cell_texts)
    cmap_z = zlib.compress(_build_tounicode_cmap(all_chars))

    stream_parts: list[bytes] = [b"0.8 w\n"]
    # 外框与横线（第 2 条横线从第 2 列起画，形成首列 rowspan=2）
    stream_parts.append(f"{x_cols[0]} {y_rows[0]} m {x_cols[-1]} {y_rows[0]} l S\n".encode("ascii"))
    stream_parts.append(f"{x_cols[0]} {y_rows[1]} m {x_cols[-1]} {y_rows[1]} l S\n".encode("ascii"))
    stream_parts.append(f"{x_cols[1]} {y_rows[2]} m {x_cols[-1]} {y_rows[2]} l S\n".encode("ascii"))
    stream_parts.append(f"{x_cols[0]} {y_rows[3]} m {x_cols[-1]} {y_rows[3]} l S\n".encode("ascii"))
    stream_parts.extend(f"{x} {y_rows[0]} m {x} {y_rows[-1]} l S\n".encode("ascii") for x in x_cols)
    stream_parts.extend(b"BT /F1 " + f"{sz} Tf 1 0 0 1 {x} {y} Tm ".encode("ascii") + _encode_ucs2(txt) + b" Tj ET\n" for x, y, sz, txt in lines_stream_items)
    stream_parts.extend(b"BT /F1 11 Tf 1 0 0 1 " + f"{x} {y} Tm ".encode("ascii") + _encode_ucs2(txt) + b" Tj ET\n" for x, y, txt in cell_texts)
    content_bytes = b"".join(stream_parts)

    objects = [
        b"<< /Type /Catalog /Pages 2 0 R >>",
        b"<< /Type /Pages /Kids [ 7 0 R ] /Count 1 >>",
        b"<< /Type /Font /Subtype /Type0 /BaseFont /STSong-Light /Encoding /UniGB-UCS2-H /DescendantFonts [ 4 0 R ] /ToUnicode 6 0 R >>",
        (
            b"<< /Type /Font /Subtype /CIDFontType0 /BaseFont /STSong-Light "
            b"/CIDSystemInfo << /Registry (Adobe) /Ordering (GB1) /Supplement 4 >> /FontDescriptor 5 0 R /DW 1000 >>"
        ),
        (
            b"<< /Type /FontDescriptor /FontName /STSong-Light /Flags 4 "
            b"/FontBBox [ -250 -250 1200 1000 ] /ItalicAngle 0 /Ascent 880 /Descent -120 /CapHeight 750 /StemV 80 >>"
        ),
        f"<< /Length {len(cmap_z)} /Filter /FlateDecode >>\nstream\n".encode("ascii") + cmap_z + b"\nendstream",
        b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 595 842] /Resources << /Font << /F1 3 0 R >> >> /Contents 8 0 R >>",
        f"<< /Length {len(content_bytes)} >>\nstream\n".encode("ascii") + content_bytes + b"\nendstream",
    ]
    raw_pdf = _assemble_pdf(objects)
    gt_html = (
        "<table>"
        "<tr><td>设备类型</td><td>额定电压</td><td>耐压标准</td></tr>"
        '<tr><td rowspan="2">主变压器</td><td>110kV</td><td>200kV</td></tr>'
        "<tr><td>220kV</td><td>395kV</td></tr>"
        "</table>"
    )
    gt = GroundTruthSpec(
        doc_id="synth_pdf_vector_table",
        source_path="memory://synth_pdf_vector_table.pdf",
        dataset="synthetic",
        filename="synth_pdf_vector_table.pdf",
        expected_text=(
            "第1章 保护定值与接地要求 1.1 保护接地电阻限值 "
            "第4.2.1条 有效接地系统保护接地电阻最大不得超过5欧姆，检修前必须核验接地引下线完好。 "
            "1.2 典型设备参数表 设备类型 额定电压 耐压标准 主变压器 110kV 200kV 220kV 395kV"
        ),
        expected_outline=[
            EvalHeadingNode(level=1, title="第1章 保护定值与接地要求", page_no=1),
            EvalHeadingNode(level=2, title="1.1 保护接地电阻限值", page_no=1),
            EvalHeadingNode(level=2, title="1.2 典型设备参数表", page_no=1),
        ],
        expected_tables_html=[gt_html],
        must_contain_probes=["有效接地系统保护接地电阻最大不得超过5欧姆", "主变压器", "395kV"],
        atomic_chunk_probes=["第4.2.1条 有效接地系统保护接地电阻最大不得超过5欧姆，检修前必须核验接地引下线完好。"],
        expect_exact_bbox=True,
    )
    return SyntheticSample(filename=gt.filename, raw_bytes=raw_pdf, ground_truth=gt)


def _build_chinese_docx_spec() -> SyntheticSample:
    """构造带多级章标题与合并单元格表格的最小合规 OOXML ``.docx``。"""
    w_ns = "http://schemas.openxmlformats.org/wordprocessingml/2006/main"

    def _p(text: str, *, style: str = "", bold: bool = False, size_half_pt: int | None = None) -> str:
        ppr = f'<w:pPr><w:pStyle w:val="{xml_escape(style)}"/></w:pPr>' if style else ""
        rpr_items: list[str] = []
        if bold:
            rpr_items.append("<w:b/>")
        if size_half_pt is not None:
            rpr_items.append(f'<w:sz w:val="{size_half_pt}"/><w:szCs w:val="{size_half_pt}"/>')
        rpr = f"<w:rPr>{''.join(rpr_items)}</w:rPr>" if rpr_items else ""
        return f'<w:p>{ppr}<w:r>{rpr}<w:t xml:space="preserve">{xml_escape(text)}</w:t></w:r></w:p>'

    table_xml = (
        "<w:tbl>"
        "<w:tr>"
        '<w:tc><w:tcPr><w:vMerge w:val="restart"/></w:tcPr><w:p><w:r><w:t>安全距离</w:t></w:r></w:p></w:tc>'
        '<w:tc><w:tcPr><w:gridSpan w:val="2"/></w:tcPr><w:p><w:r><w:t>电压等级参数</w:t></w:r></w:p></w:tc>'
        "</w:tr>"
        "<w:tr>"
        "<w:tc><w:tcPr><w:vMerge/></w:tcPr><w:p/></w:tc>"
        "<w:tc><w:p><w:r><w:t>110kV</w:t></w:r></w:p></w:tc>"
        "<w:tc><w:p><w:r><w:t>1.5m</w:t></w:r></w:p></w:tc>"
        "</w:tr>"
        "</w:tbl>"
    )

    body_xml = (
        _p("第1章 总则", style="Heading1", bold=True, size_half_pt=32)
        + _p("1.1 适用范围", style="Heading2", bold=True, size_half_pt=28)
        + _p("本规程适用于发变电设备检修及带电作业安全管控，作业前必须办理相应工作票。")
        + _p("第2章 安全距离要求", style="Heading1", bold=True, size_half_pt=32)
        + _p("2.1 邻近带电体最小距离", style="Heading2", bold=True, size_half_pt=28)
        + table_xml
    )
    doc_xml = f'<?xml version="1.0" encoding="UTF-8" standalone="yes"?><w:document xmlns:w="{w_ns}"><w:body>{body_xml}</w:body></w:document>'
    styles_xml = (
        f'<?xml version="1.0" encoding="UTF-8" standalone="yes"?><w:styles xmlns:w="{w_ns}">'
        '<w:style w:type="paragraph" w:styleId="Heading1"><w:name w:val="heading 1"/><w:pPr><w:outlineLvl w:val="0"/></w:pPr></w:style>'
        '<w:style w:type="paragraph" w:styleId="Heading2"><w:name w:val="heading 2"/><w:pPr><w:outlineLvl w:val="1"/></w:pPr></w:style>'
        "</w:styles>"
    )
    content_types = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
        '<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
        '<Default Extension="xml" ContentType="application/xml"/>'
        '<Override PartName="/word/document.xml" ContentType="application/vnd.openxmlformats-officedocument.wordprocessingml.document.main+xml"/>'
        '<Override PartName="/word/styles.xml" ContentType="application/vnd.openxmlformats-officedocument.wordprocessingml.styles+xml"/>'
        "</Types>"
    )
    root_rels = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="word/document.xml"/>'
        "</Relationships>"
    )
    doc_rels = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/styles" Target="styles.xml"/>'
        "</Relationships>"
    )
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("[Content_Types].xml", content_types)
        zf.writestr("_rels/.rels", root_rels)
        zf.writestr("word/document.xml", doc_xml)
        zf.writestr("word/styles.xml", styles_xml)
        zf.writestr("word/_rels/document.xml.rels", doc_rels)

    gt_html = '<table><tr><td rowspan="2">安全距离</td><td colspan="2">电压等级参数</td></tr><tr><td>110kV</td><td>1.5m</td></tr></table>'
    gt = GroundTruthSpec(
        doc_id="synth_docx_merged_table",
        source_path="memory://synth_docx_merged_table.docx",
        dataset="synthetic",
        filename="synth_docx_merged_table.docx",
        expected_outline=[
            EvalHeadingNode(level=1, title="第1章 总则", page_no=1),
            EvalHeadingNode(level=2, title="1.1 适用范围", page_no=1),
            EvalHeadingNode(level=1, title="第2章 安全距离要求", page_no=1),
            EvalHeadingNode(level=2, title="2.1 邻近带电体最小距离", page_no=1),
        ],
        expected_tables_html=[gt_html],
        must_contain_probes=["本规程适用于发变电设备检修及带电作业安全管控", "电压等级参数", "1.5m"],
        atomic_chunk_probes=["本规程适用于发变电设备检修及带电作业安全管控，作业前必须办理相应工作票。"],
    )
    return SyntheticSample(filename=gt.filename, raw_bytes=buf.getvalue(), ground_truth=gt)


def _build_xlsx_ledger() -> SyntheticSample:
    """构造带表头合并与单位列的最小合规 OOXML ``.xlsx`` 台账。"""
    sheet_xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
        "<sheetData>"
        '<row r="1">'
        '<c r="A1" t="inlineStr"><is><t>设备编号</t></is></c>'
        '<c r="B1" t="inlineStr"><is><t>电压等级(kV)</t></is></c>'
        '<c r="C1" t="inlineStr"><is><t>运维班组</t></is></c>'
        "</row>"
        '<row r="2">'
        '<c r="A2" t="inlineStr"><is><t>TR-01</t></is></c>'
        '<c r="B2"><v>220</v></c>'
        '<c r="C2" t="inlineStr"><is><t>变电运维一班</t></is></c>'
        "</row>"
        '<row r="3">'
        '<c r="A3" t="inlineStr"><is><t>TR-02</t></is></c>'
        '<c r="B3"><v>500</v></c>'
        '<c r="C3" t="inlineStr"><is><t>变电运维二班</t></is></c>'
        "</row>"
        "</sheetData>"
        "</worksheet>"
    )
    workbook_xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" '
        'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
        '<sheets><sheet name="主变台账" sheetId="1" r:id="rId1"/></sheets>'
        "</workbook>"
    )
    wb_rels = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/>'
        "</Relationships>"
    )
    root_rels = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/>'
        "</Relationships>"
    )
    content_types = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
        '<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
        '<Default Extension="xml" ContentType="application/xml"/>'
        '<Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>'
        '<Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>'
        "</Types>"
    )
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("[Content_Types].xml", content_types)
        zf.writestr("_rels/.rels", root_rels)
        zf.writestr("xl/workbook.xml", workbook_xml)
        zf.writestr("xl/_rels/workbook.xml.rels", wb_rels)
        zf.writestr("xl/worksheets/sheet1.xml", sheet_xml)

    gt_html = (
        "<table>"
        "<tr><td>设备编号</td><td>电压等级(kV)</td><td>运维班组</td></tr>"
        "<tr><td>TR-01</td><td>220</td><td>变电运维一班</td></tr>"
        "<tr><td>TR-02</td><td>500</td><td>变电运维二班</td></tr>"
        "</table>"
    )
    gt = GroundTruthSpec(
        doc_id="synth_xlsx_ledger",
        source_path="memory://synth_xlsx_ledger.xlsx",
        dataset="synthetic",
        filename="synth_xlsx_ledger.xlsx",
        expected_tables_html=[gt_html],
        must_contain_probes=["TR-01", "220", "变电运维一班", "TR-02", "500"],
    )
    return SyntheticSample(filename=gt.filename, raw_bytes=buf.getvalue(), ground_truth=gt)


def _build_scanned_image_with_cassette(cassette_dir: Path | None = None) -> tuple[SyntheticSample, VisionCassette | None]:
    """构造扫描 PNG 图像并写入一条对应的本地视觉磁带（用于离线免 GPU 视觉回放验证）。"""
    img = Image.new("RGB", (400, 300), (255, 255, 255))
    buf = io.BytesIO()
    img.save(buf, format="PNG")
    img_bytes = buf.getvalue()

    cassette: VisionCassette | None = None
    if cassette_dir is not None:
        cassette = VisionCassette(cassette_dir=cassette_dir, mode="replay", provider_label="synthetic_ocr", strict_replay=True)
        cassette.put_record(
            img_bytes,
            {
                "text": "第1章 扫描检修记录\n1.1 绝缘测试结果\n本次主变绕组绝缘电阻测试值为3200兆欧，满足投运条件。",
                "tables": [],
                "bbox_precision": "exact_element",
                "provider_kind": "synthetic_ocr",
                "nodes": [
                    {
                        "kind": "heading",
                        "title": "第1章 扫描检修记录",
                        "text": "第1章 扫描检修记录",
                        "level": 1,
                        "bbox": [60, 40, 620, 95],
                        "precision": "exact_element",
                    },
                    {
                        "kind": "heading",
                        "title": "1.1 绝缘测试结果",
                        "text": "1.1 绝缘测试结果",
                        "level": 2,
                        "bbox": [60, 115, 500, 160],
                        "precision": "exact_element",
                    },
                    {
                        "kind": "paragraph",
                        "title": "",
                        "text": "本次主变绕组绝缘电阻测试值为3200兆欧，满足投运条件。",
                        "level": 0,
                        "bbox": [60, 180, 920, 260],
                        "precision": "exact_element",
                    },
                ],
            },
        )

    gt = GroundTruthSpec(
        doc_id="synth_scan_cassette_png",
        source_path="memory://synth_scan_cassette_png.png",
        dataset="synthetic",
        filename="synth_scan_cassette_png.png",
        expected_text="第1章 扫描检修记录 1.1 绝缘测试结果 本次主变绕组绝缘电阻测试值为3200兆欧，满足投运条件。",
        expected_outline=[
            EvalHeadingNode(level=1, title="第1章 扫描检修记录", page_no=1),
            EvalHeadingNode(level=2, title="1.1 绝缘测试结果", page_no=1),
        ],
        must_contain_probes=["绝缘电阻测试值为3200兆欧", "满足投运条件"],
        atomic_chunk_probes=["本次主变绕组绝缘电阻测试值为3200兆欧，满足投运条件。"],
        expect_exact_bbox=True,
    )
    return SyntheticSample(filename=gt.filename, raw_bytes=img_bytes, ground_truth=gt), cassette


def build_synthetic_suite(cassette_dir: Path | None = None) -> tuple[list[SyntheticSample], VisionCassette | None]:
    """构造 4 份全格式离线确定性合成真值样本及配套视觉回放磁带。"""
    scan_sample, cassette = _build_scanned_image_with_cassette(cassette_dir)
    samples = [
        _build_chinese_vector_table_pdf(),
        _build_chinese_docx_spec(),
        _build_xlsx_ledger(),
        scan_sample,
    ]
    return samples, cassette
