# -*- coding: utf-8 -*-
"""测试用 OOXML / 长尾办公文档构造工具（零第三方办公解析库依赖）。"""

from __future__ import annotations

import base64
import io
import struct
import zipfile
from collections.abc import Mapping, Sequence
from typing import Any
from xml.sax.saxutils import escape as _xml_escape

import office_oxide
from PIL import Image

_CT_NS = "http://schemas.openxmlformats.org/package/2006/content-types"
_REL_NS = "http://schemas.openxmlformats.org/package/2006/relationships"
_W_NS = "http://schemas.openxmlformats.org/wordprocessingml/2006/main"
_R_NS = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"
_WP_NS = "http://schemas.openxmlformats.org/drawingml/2006/wordprocessingDrawing"
_A_NS = "http://schemas.openxmlformats.org/drawingml/2006/main"
_PIC_NS = "http://schemas.openxmlformats.org/drawingml/2006/picture"
_P_NS = "http://schemas.openxmlformats.org/presentationml/2006/main"


def make_solid_png(width: int = 40, height: int = 40, color: tuple[int, int, int] = (200, 30, 30)) -> bytes:
    """生成可被 Pillow 与文档解析器识别的纯色 PNG 字节流。"""
    buf = io.BytesIO()
    Image.new("RGB", (width, height), color).save(buf, format="PNG")
    return buf.getvalue()


def make_solid_jpeg(width: int = 40, height: int = 40, color: tuple[int, int, int] = (30, 120, 200)) -> bytes:
    """生成可被 Pillow 与 office-oxide 识别的纯色 JPEG 字节流。"""
    buf = io.BytesIO()
    Image.new("RGB", (width, height), color).save(buf, format="JPEG")
    return buf.getvalue()


def make_minimal_wmf_bytes() -> bytes:
    """生成带标准 WMF 可放置头魔数的矢量图元字节流（用于 WMF 保留与告警路径）。"""
    return b"\xd7\xcd\xc6\x9a" + b"\x00" * 18 + b"\x00\x00\x03\x00" + b"\x00" * 32


def build_zip_bytes(entries: Mapping[str, bytes | str]) -> bytes:
    """将条目字典打包为 DEFLATE ZIP 字节流。"""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, mode="w", compression=zipfile.ZIP_DEFLATED) as archive:
        for name, content in entries.items():
            archive.writestr(name, content.encode("utf-8") if isinstance(content, str) else content)
    return buf.getvalue()


def _patch_zip(entries: Mapping[str, bytes | str]) -> bytes:
    return build_zip_bytes(entries)


def docx_drawing_xml(rel_id: str, *, cx: int = 952500, cy: int = 952500, doc_pr_id: int = 1) -> str:
    """构造 WordprocessingML 内嵌图片 drawing XML。"""
    return (
        "<w:p><w:r><w:drawing>"
        '<wp:inline distT="0" distB="0" distL="0" distR="0">'
        f'<wp:extent cx="{cx}" cy="{cy}"/>'
        f'<wp:docPr id="{doc_pr_id}" name="Picture {doc_pr_id}"/>'
        '<wp:cNvGraphicFramePr><a:graphicFrameLocks noChangeAspect="1"/></wp:cNvGraphicFramePr>'
        '<a:graphic><a:graphicData uri="http://schemas.openxmlformats.org/drawingml/2006/picture">'
        "<pic:pic><pic:nvPicPr>"
        f'<pic:cNvPr id="{doc_pr_id}" name="image{doc_pr_id}.png"/>'
        "<pic:cNvPicPr/></pic:nvPicPr>"
        f'<pic:blipFill><a:blip r:embed="{rel_id}"/><a:stretch><a:fillRect/></a:stretch></pic:blipFill>'
        "<pic:spPr><a:xfrm>"
        '<a:off x="0" y="0"/>'
        f'<a:ext cx="{cx}" cy="{cy}"/>'
        '</a:xfrm><a:prstGeom prst="rect"><a:avLst/></a:prstGeom></pic:spPr>'
        "</pic:pic></a:graphicData></a:graphic></wp:inline></w:drawing></w:r></w:p>"
    )


def docx_paragraph_xml(
    text: str,
    *,
    style: str = "",
    bold: bool = False,
    italic: bool = False,
    font_size_pt: float | None = None,
    east_asia_font: str = "",
    color: str = "",
) -> str:
    """构造 WordprocessingML 段落 XML（支持样式、字号、加粗、斜体与中文字体）。"""
    ppr = f'<w:pPr><w:pStyle w:val="{_xml_escape(style)}"/></w:pPr>' if style else ""
    rpr_parts: list[str] = []
    if east_asia_font:
        font = _xml_escape(east_asia_font)
        rpr_parts.append(f'<w:rFonts w:ascii="{font}" w:hAnsi="{font}" w:eastAsia="{font}"/>')
    if bold:
        rpr_parts.append("<w:b/>")
    if italic:
        rpr_parts.append("<w:i/>")
    if color:
        rpr_parts.append(f'<w:color w:val="{_xml_escape(color)}"/>')
    if font_size_pt is not None:
        half_points = round(font_size_pt * 2)
        rpr_parts.append(f'<w:sz w:val="{half_points}"/><w:szCs w:val="{half_points}"/>')
    rpr = f"<w:rPr>{''.join(rpr_parts)}</w:rPr>" if rpr_parts else ""
    return f'<w:p>{ppr}<w:r>{rpr}<w:t xml:space="preserve">{_xml_escape(text)}</w:t></w:r></w:p>'


def docx_table_xml(
    rows: Sequence[Sequence[str]],
    *,
    merges: Sequence[tuple[int, int, int, int]] = (),
) -> str:
    """构造 WordprocessingML 表格 XML，支持 ``(row, col, row_span, col_span)`` 合并单元格。"""
    num_rows = len(rows)
    num_cols = max((len(row) for row in rows), default=0)
    if num_rows == 0 or num_cols == 0:
        return ""
    anchors: dict[tuple[int, int], tuple[int, int]] = {}
    horiz_covered: set[tuple[int, int]] = set()
    vert_cont: dict[tuple[int, int], int] = {}
    for row, col, row_span, col_span in merges:
        rs = max(1, row_span)
        cs = max(1, col_span)
        anchors[(row, col)] = (rs, cs)
        for dc in range(1, cs):
            horiz_covered.add((row, col + dc))
        for dr in range(1, rs):
            vert_cont[(row + dr, col)] = cs
    grid_cols = "".join('<w:gridCol w:w="2400"/>' for _ in range(num_cols))
    row_xml_parts: list[str] = []
    for r_idx in range(num_rows):
        row_cells: list[str] = []
        source_row = rows[r_idx] if r_idx < len(rows) else ()
        c_idx = 0
        while c_idx < num_cols:
            if (r_idx, c_idx) in horiz_covered:
                c_idx += 1
                continue
            val = str(source_row[c_idx]) if c_idx < len(source_row) and source_row[c_idx] is not None else ""
            tcpr: list[str] = ['<w:tcW w:w="2400" w:type="dxa"/>']
            if (r_idx, c_idx) in anchors:
                rs, cs = anchors[(r_idx, c_idx)]
                if cs > 1:
                    tcpr.append(f'<w:gridSpan w:val="{cs}"/>')
                if rs > 1:
                    tcpr.append('<w:vMerge w:val="restart"/>')
            elif (r_idx, c_idx) in vert_cont:
                cs = vert_cont[(r_idx, c_idx)]
                if cs > 1:
                    tcpr.append(f'<w:gridSpan w:val="{cs}"/>')
                tcpr.append("<w:vMerge/>")
                val = ""
            tcpr.append('<w:vAlign w:val="center"/>')
            text_xml = f"<w:p><w:r><w:t>{_xml_escape(val)}</w:t></w:r></w:p>" if val else "<w:p/>"
            row_cells.append(f"<w:tc><w:tcPr>{''.join(tcpr)}</w:tcPr>{text_xml}</w:tc>")
            if (r_idx, c_idx) in anchors:
                c_idx += anchors[(r_idx, c_idx)][1]
            elif (r_idx, c_idx) in vert_cont:
                c_idx += vert_cont[(r_idx, c_idx)]
            else:
                c_idx += 1
        row_xml_parts.append(f"<w:tr>{''.join(row_cells)}</w:tr>")
    return (
        '<w:tbl><w:tblPr><w:tblW w:w="0" w:type="auto"/>'
        '<w:tblBorders><w:top w:val="single"/><w:left w:val="single"/>'
        '<w:bottom w:val="single"/><w:right w:val="single"/>'
        '<w:insideH w:val="single"/><w:insideV w:val="single"/></w:tblBorders>'
        "</w:tblPr>"
        f"<w:tblGrid>{grid_cols}</w:tblGrid>{''.join(row_xml_parts)}</w:tbl>"
    )


def build_docx_bytes(
    body_xml: str,
    *,
    rels: Sequence[tuple[str, str, str]] = (),
    extra_parts: Mapping[str, bytes | str] | None = None,
    header_text: str = "",
    footer_text: str = "",
    styles_xml: str = "",
) -> bytes:
    """组装合法 DOCX（完整内容类型、主文档关系、样式表、页眉页脚与内嵌媒体关系）。"""
    overrides = [
        '<Override PartName="/word/document.xml" ContentType="application/vnd.openxmlformats-officedocument.wordprocessingml.document.main+xml"/>',
    ]
    doc_rels: list[str] = []
    entries: dict[str, bytes | str] = {}
    sect_refs: list[str] = []
    overrides.append(
        '<Override PartName="/word/styles.xml" ContentType="application/vnd.openxmlformats-officedocument.wordprocessingml.styles+xml"/>',
    )
    doc_rels.append(
        '<Relationship Id="rIdStyles" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/styles" Target="styles.xml"/>',
    )
    entries["word/styles.xml"] = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        f'<w:styles xmlns:w="{_W_NS}">'
        '<w:style w:type="paragraph" w:default="1" w:styleId="Normal">'
        '<w:name w:val="Normal"/></w:style>'
        '<w:style w:type="paragraph" w:styleId="Heading1"><w:name w:val="heading 1"/>'
        '<w:basedOn w:val="Normal"/><w:pPr><w:outlineLvl w:val="0"/></w:pPr>'
        '<w:rPr><w:b/><w:sz w:val="32"/></w:rPr></w:style>'
        '<w:style w:type="paragraph" w:styleId="Heading2"><w:name w:val="heading 2"/>'
        '<w:basedOn w:val="Normal"/><w:pPr><w:outlineLvl w:val="1"/></w:pPr></w:style>'
        '<w:style w:type="paragraph" w:styleId="Heading3"><w:name w:val="heading 3"/>'
        '<w:basedOn w:val="Normal"/><w:pPr><w:outlineLvl w:val="2"/></w:pPr></w:style>'
        f"{styles_xml}</w:styles>"
    )
    if header_text:
        entries["word/header1.xml"] = (
            f'<?xml version="1.0" encoding="UTF-8" standalone="yes"?><w:hdr xmlns:w="{_W_NS}">{docx_paragraph_xml(header_text)}</w:hdr>'
        )
        doc_rels.append(
            '<Relationship Id="rIdHeader1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/header" Target="header1.xml"/>',
        )
        overrides.append(
            '<Override PartName="/word/header1.xml" ContentType="application/vnd.openxmlformats-officedocument.wordprocessingml.header+xml"/>',
        )
        sect_refs.append('<w:headerReference w:type="default" r:id="rIdHeader1"/>')
    if footer_text:
        entries["word/footer1.xml"] = (
            f'<?xml version="1.0" encoding="UTF-8" standalone="yes"?><w:ftr xmlns:w="{_W_NS}">{docx_paragraph_xml(footer_text)}</w:ftr>'
        )
        doc_rels.append(
            '<Relationship Id="rIdFooter1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/footer" Target="footer1.xml"/>',
        )
        overrides.append(
            '<Override PartName="/word/footer1.xml" ContentType="application/vnd.openxmlformats-officedocument.wordprocessingml.footer+xml"/>',
        )
        sect_refs.append('<w:footerReference w:type="default" r:id="rIdFooter1"/>')
    for rel_id, rel_type, target in rels:
        doc_rels.append(
            f'<Relationship Id="{_xml_escape(rel_id)}" Type="{_xml_escape(rel_type)}" Target="{_xml_escape(target)}"/>',
        )
    if doc_rels:
        entries["word/_rels/document.xml.rels"] = (
            f'<?xml version="1.0" encoding="UTF-8" standalone="yes"?><Relationships xmlns="{_REL_NS}">{"".join(doc_rels)}</Relationships>'
        )
    sect_xml = f"<w:sectPr>{''.join(sect_refs)}</w:sectPr>" if sect_refs else ""
    entries["word/document.xml"] = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        f'<w:document xmlns:w="{_W_NS}" xmlns:r="{_R_NS}" xmlns:wp="{_WP_NS}" '
        f'xmlns:a="{_A_NS}" xmlns:pic="{_PIC_NS}">'
        f"<w:body>{body_xml}{sect_xml}</w:body></w:document>"
    )
    entries["[Content_Types].xml"] = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        f'<Types xmlns="{_CT_NS}">'
        '<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
        '<Default Extension="xml" ContentType="application/xml"/>'
        '<Default Extension="png" ContentType="image/png"/>'
        '<Default Extension="jpg" ContentType="image/jpeg"/>'
        '<Default Extension="jpeg" ContentType="image/jpeg"/>'
        '<Default Extension="wmf" ContentType="image/x-wmf"/>'
        '<Default Extension="emf" ContentType="image/x-emf"/>'
        f"{''.join(overrides)}</Types>"
    )
    entries["_rels/.rels"] = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        f'<Relationships xmlns="{_REL_NS}">'
        '<Relationship Id="rId1" '
        'Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" '
        'Target="word/document.xml"/>'
        "</Relationships>"
    )
    if extra_parts:
        entries.update(extra_parts)
    return build_zip_bytes(entries)


def build_minimal_docx(
    body_text: str = "正常通用技术文档正文内容示例",
    *,
    heading_text: str = "",
) -> bytes:
    """构造最小合法 DOCX（含完整 [Content_Types].xml 与根关系，可选一级标题）。"""
    body = (docx_paragraph_xml(heading_text, style="Heading1") if heading_text else "") + docx_paragraph_xml(body_text)
    return build_docx_bytes(body)


def build_docx_shell_scan_bytes(
    image_bytes: bytes | None = None,
    *,
    text: str = "扫描封皮",
    media_name: str = "image1.png",
    extra_parts: Mapping[str, bytes | str] | None = None,
) -> bytes:
    """构造包含内嵌图片的 DOCX 字节流（用于壳套图与图文混排测试）。"""
    img = image_bytes if image_bytes is not None else make_solid_png()
    body_xml = docx_paragraph_xml(text) + docx_drawing_xml("rIdImg1")
    parts: dict[str, bytes | str] = {f"word/media/{media_name}": img}
    if extra_parts:
        parts.update(extra_parts)
    return build_docx_bytes(
        body_xml,
        rels=[
            (
                "rIdImg1",
                "http://schemas.openxmlformats.org/officeDocument/2006/relationships/image",
                f"media/{media_name}",
            ),
        ],
        extra_parts=parts,
    )


def build_docx_image_bytes(image_bytes: bytes, *, media_name: str = "image1.png", text: str = "图片说明") -> bytes:
    """构造含单张内嵌图片的 DOCX。"""
    return build_docx_shell_scan_bytes(image_bytes, text=text, media_name=media_name)


def build_xlsx_sheets_bytes(
    sheets: Sequence[tuple[str, Sequence[Sequence[Any]], Sequence[tuple[int, int, int, int]]]],
    *,
    hidden_sheets: Sequence[str] = (),
) -> bytes:
    """使用 office-oxide XlsxWriter 构造多工作表合法 XLSX（每项含表名、行与合并区间，可标记隐藏表）。"""
    writer = office_oxide.XlsxWriter()
    for sheet_name, rows, merges in sheets:
        sheet = writer.add_sheet(sheet_name)
        for r_idx, row in enumerate(rows):
            for c_idx, value in enumerate(row):
                if value is not None:
                    writer.set_cell(sheet, r_idx, c_idx, value)
        for row, col, row_span, col_span in merges:
            writer.merge_cells(sheet, row, col, row_span, col_span)
    raw = writer.to_bytes()
    hidden_set = {name for name in hidden_sheets if name}
    if not hidden_set:
        return raw
    with zipfile.ZipFile(io.BytesIO(raw)) as archive:
        entries = {name: archive.read(name) for name in archive.namelist()}
    workbook_xml = entries["xl/workbook.xml"].decode("utf-8")
    for sheet_name in hidden_set:
        marker = f'name="{sheet_name}"'
        idx = workbook_xml.find(marker)
        if idx < 0:
            continue
        attrs = workbook_xml[idx : workbook_xml.find("/>", idx)]
        if "state=" not in attrs:
            workbook_xml = workbook_xml.replace(
                f"<sheet {marker}",
                f'<sheet {marker} state="hidden"',
                1,
            )
    entries["xl/workbook.xml"] = workbook_xml.encode("utf-8")
    return build_zip_bytes(entries)


def build_xlsx_bytes(
    rows: Sequence[Sequence[Any]],
    *,
    sheet_name: str = "QuotaSheet",
    merges: Sequence[tuple[int, int, int, int]] = (),
) -> bytes:
    """使用 office-oxide XlsxWriter 构造含合并单元格的合法 XLSX。"""
    return build_xlsx_sheets_bytes([(sheet_name, rows, merges)])


def build_pptx_bytes(
    slides: Sequence[tuple[str, Sequence[str]]],
    *,
    notes: Mapping[int, str] | None = None,
    images: Sequence[tuple[int, bytes, str]] = (),
) -> bytes:
    """使用 office-oxide PptxWriter 构造 PPTX，并按需注入演讲者备注与内嵌图片。"""
    writer = office_oxide.PptxWriter()
    for title, paragraphs in slides:
        slide = writer.add_slide()
        writer.set_slide_title(slide, title)
        for paragraph in paragraphs:
            writer.add_slide_text(slide, paragraph)
    for slide_idx, image_bytes, image_format in images:
        writer.add_slide_image(slide_idx, image_bytes, image_format, 0, 0, 952500, 952500)
    base = writer.to_bytes()
    if not notes:
        return base
    with zipfile.ZipFile(io.BytesIO(base)) as archive:
        entries: dict[str, bytes] = {name: archive.read(name) for name in archive.namelist()}
    content_types = entries["[Content_Types].xml"].decode("utf-8")
    new_overrides: list[str] = []
    for slide_idx, note_text in sorted(notes.items()):
        note_part = f"ppt/notesSlides/notesSlide{slide_idx + 1}.xml"
        entries[note_part] = (
            '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
            f'<p:notes xmlns:p="{_P_NS}" xmlns:a="{_A_NS}">'
            "<p:cSld><p:spTree>"
            '<p:nvGrpSpPr><p:cNvPr id="1" name=""/><p:cNvGrpSpPr/><p:nvPr/></p:nvGrpSpPr><p:grpSpPr/>'
            "<p:sp><p:nvSpPr>"
            '<p:cNvPr id="2" name="Notes Placeholder"/>'
            '<p:cNvSpPr><a:spLocks noGrp="1"/></p:cNvSpPr>'
            '<p:nvPr><p:ph type="body" idx="1"/></p:nvPr></p:nvSpPr><p:spPr/>'
            "<p:txBody><a:bodyPr/><a:lstStyle/><a:p><a:r>"
            f"<a:t>{note_text}</a:t>"
            "</a:r></a:p></p:txBody></p:sp>"
            "</p:spTree></p:cSld></p:notes>"
        ).encode()
        rels_part = f"ppt/slides/_rels/slide{slide_idx + 1}.xml.rels"
        rels = entries[rels_part].decode("utf-8")
        rel_xml = (
            '<Relationship Id="rIdNotes" '
            'Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/notesSlide" '
            f'Target="../notesSlides/notesSlide{slide_idx + 1}.xml"/>'
        )
        rels = rels.replace("</Relationships>", f"  {rel_xml}\n</Relationships>")
        entries[rels_part] = rels.encode("utf-8")
        new_overrides.append(
            f'<Override PartName="/{note_part}" ContentType="application/vnd.openxmlformats-officedocument.presentationml.notesSlide+xml"/>',
        )
    master_part = "ppt/notesMasters/notesMaster1.xml"
    entries[master_part] = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        f'<p:notesMaster xmlns:p="{_P_NS}" xmlns:a="{_A_NS}">'
        '<p:cSld><p:spTree><p:nvGrpSpPr><p:cNvPr id="1" name=""/><p:cNvGrpSpPr/><p:nvPr/>'
        "</p:nvGrpSpPr><p:grpSpPr/></p:spTree></p:cSld></p:notesMaster>"
    ).encode()
    new_overrides.append(
        f'<Override PartName="/{master_part}" ContentType="application/vnd.openxmlformats-officedocument.presentationml.notesMaster+xml"/>',
    )
    content_types = content_types.replace("</Types>", f"{''.join(new_overrides)}</Types>")
    entries["[Content_Types].xml"] = content_types.encode("utf-8")
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, mode="w", compression=zipfile.ZIP_DEFLATED) as archive:
        for name, payload in entries.items():
            archive.writestr(name, payload)
    return buf.getvalue()


def png_base64(width: int = 40, height: int = 40, color: tuple[int, int, int] = (30, 120, 200)) -> str:
    """返回可直接嵌入 OOXML 的 PNG base64 字符串。"""
    return base64.b64encode(make_solid_png(width, height, color)).decode("ascii")


def _biff12_varint(value: int) -> bytes:
    out = bytearray()
    val = value
    while True:
        byte = val & 0x7F
        val >>= 7
        if val:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            break
    return bytes(out)


def _biff12_rec(rec_id: int, payload: bytes) -> bytes:
    return _biff12_varint(rec_id) + _biff12_varint(len(payload)) + payload


def _biff12_wide_str(text: str) -> bytes:
    return struct.pack("<I", len(text)) + text.encode("utf-16-le")


def build_xlsb_bytes() -> bytes:
    """构造可被 python-calamine 解析的含合并单元格 BIFF12 XLSB。"""
    sst_items = ["服务组件", "指标名称", "目标上限", "索引引擎", "内存配额GB", "查询并发数"]
    sst = _biff12_rec(0x009F, struct.pack("<II", len(sst_items), len(sst_items))) + b"".join(
        _biff12_rec(0x0013, b"\x00" + _biff12_wide_str(text)) for text in sst_items
    )
    rels_xml = (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" '
        'Target="worksheets/sheet1.bin"/>'
        "</Relationships>"
    )
    rel_id = "rId1"
    workbook_bin = (
        _biff12_rec(0x0083, b"")
        + _biff12_rec(
            0x009C,
            struct.pack("<III", 0, 1, len(rel_id)) + rel_id.encode("utf-16-le") + _biff12_wide_str("容器配额矩阵"),
        )
        + _biff12_rec(0x0090, b"")
        + _biff12_rec(0x0084, b"")
    )
    rk_64 = (64 << 2) | 0x02
    rk_1024 = (1024 << 2) | 0x02
    sheet_bin = b"".join(
        [
            _biff12_rec(0x0081, b""),
            _biff12_rec(0x0094, struct.pack("<IIII", 0, 2, 0, 2)),
            _biff12_rec(0x0091, b""),
            _biff12_rec(0x0000, struct.pack("<I", 0) + b"\x00" * 8),
            _biff12_rec(0x0007, struct.pack("<III", 0, 0, 0)),
            _biff12_rec(0x0007, struct.pack("<III", 1, 0, 1)),
            _biff12_rec(0x0007, struct.pack("<III", 2, 0, 2)),
            _biff12_rec(0x0000, struct.pack("<I", 1) + b"\x00" * 8),
            _biff12_rec(0x0007, struct.pack("<III", 0, 0, 3)),
            _biff12_rec(0x0007, struct.pack("<III", 1, 0, 4)),
            _biff12_rec(0x0002, struct.pack("<III", 2, 0, rk_64)),
            _biff12_rec(0x0000, struct.pack("<I", 2) + b"\x00" * 8),
            _biff12_rec(0x0007, struct.pack("<III", 1, 0, 5)),
            _biff12_rec(0x0002, struct.pack("<III", 2, 0, rk_1024)),
            _biff12_rec(0x0092, b""),
            _biff12_rec(0x00B1, b""),
            _biff12_rec(0x00B0, struct.pack("<IIII", 1, 2, 0, 0)),
            _biff12_rec(0x00B2, b""),
            _biff12_rec(0x0082, b""),
        ],
    )
    return build_zip_bytes(
        {
            "xl/workbook.bin": workbook_bin,
            "xl/_rels/workbook.bin.rels": rels_xml,
            "xl/sharedStrings.bin": sst,
            "xl/worksheets/sheet1.bin": sheet_bin,
        },
    )


def build_ods_bytes(
    rows: Sequence[Sequence[str]] = (
        ("设备名称", "阈值", "说明"),
        ("服务器", "110kV", "额定电压"),
    ),
    *,
    sheet_name: str = "规程定值",
) -> bytes:
    """构造最小合法 ODS 表格（office:spreadsheet + mimetype/manifest）。"""
    table_rows: list[str] = []
    for row in rows:
        cells = "".join(f'<table:table-cell office:value-type="string"><text:p>{cell}</text:p></table:table-cell>' for cell in row)
        table_rows.append(f"<table:table-row>{cells}</table:table-row>")
    content = (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<office:document-content xmlns:office="urn:oasis:names:tc:opendocument:xmlns:office:1.0" '
        'xmlns:table="urn:oasis:names:tc:opendocument:xmlns:table:1.0" '
        'xmlns:text="urn:oasis:names:tc:opendocument:xmlns:text:1.0" office:version="1.2">'
        "<office:body><office:spreadsheet>"
        f'<table:table table:name="{sheet_name}">{"".join(table_rows)}</table:table>'
        "</office:spreadsheet></office:body></office:document-content>"
    )
    manifest = (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<manifest:manifest xmlns:manifest="urn:oasis:names:tc:opendocument:xmlns:manifest:1.0" '
        'manifest:version="1.2">'
        '<manifest:file-entry manifest:full-path="/" '
        'manifest:media-type="application/vnd.oasis.opendocument.spreadsheet"/>'
        '<manifest:file-entry manifest:full-path="content.xml" manifest:media-type="text/xml"/>'
        "</manifest:manifest>"
    )
    return build_zip_bytes(
        {
            "mimetype": "application/vnd.oasis.opendocument.spreadsheet",
            "content.xml": content,
            "META-INF/manifest.xml": manifest,
        },
    )


def build_ole2_compound(streams: Mapping[str, bytes]) -> bytes:
    """纯标准库构建合法 MS-CFB (OLE2 v3, 512B 扇区) 复合文档字节流。"""
    sector_size = 512
    endofchain = 0xFFFFFFFE
    freesect = 0xFFFFFFFF
    fatsect = 0xFFFFFFFD

    def _pad_sector(data: bytes) -> bytes:
        rem = len(data) % sector_size
        return data if rem == 0 else data + b"\x00" * (sector_size - rem)

    data_sectors: list[bytes] = []
    fat_links: list[int] = []
    stream_meta: list[tuple[str, int, int]] = []
    for name, payload in streams.items():
        if not payload:
            stream_meta.append((name, endofchain, 0))
            continue
        padded = _pad_sector(payload)
        start_sid = len(data_sectors)
        sec_count = len(padded) // sector_size
        for idx in range(sec_count):
            data_sectors.append(padded[idx * sector_size : (idx + 1) * sector_size])
            fat_links.append(start_sid + idx + 1 if idx + 1 < sec_count else endofchain)
        stream_meta.append((name, start_sid, len(payload)))

    def _make_dir_entry(
        name: str,
        obj_type: int,
        start_sid: int,
        size: int,
        *,
        left_sid: int = freesect,
        right_sid: int = freesect,
        child_sid: int = freesect,
    ) -> bytes:
        utf16_name = (name + "\x00").encode("utf-16-le")
        entry = bytearray(128)
        entry[0:64] = utf16_name[:64].ljust(64, b"\x00")
        struct.pack_into("<H", entry, 0x40, min(len(utf16_name), 64))
        entry[0x42] = obj_type
        entry[0x43] = 1
        struct.pack_into("<III", entry, 0x44, left_sid, right_sid, child_sid)
        struct.pack_into("<I", entry, 0x74, start_sid)
        struct.pack_into("<I", entry, 0x78, size)
        return bytes(entry)

    dir_entries = [_make_dir_entry("Root Entry", 5, endofchain, 0, child_sid=1 if stream_meta else freesect)]
    for idx, (name, start_sid, size) in enumerate(stream_meta):
        right_sid = idx + 2 if idx + 1 < len(stream_meta) else freesect
        dir_entries.append(_make_dir_entry(name, 2, start_sid, size, right_sid=right_sid))
    dir_raw = _pad_sector(b"".join(dir_entries))
    first_dir_sid = len(data_sectors)
    dir_sec_count = len(dir_raw) // sector_size
    for idx in range(dir_sec_count):
        data_sectors.append(dir_raw[idx * sector_size : (idx + 1) * sector_size])
        fat_links.append(first_dir_sid + idx + 1 if idx + 1 < dir_sec_count else endofchain)

    fat_entries_per_sec = sector_size // 4
    num_fat_sectors = 1
    while (len(data_sectors) + num_fat_sectors) > num_fat_sectors * fat_entries_per_sec:
        num_fat_sectors += 1

    fat_sids: list[int] = []
    for _ in range(num_fat_sectors):
        sid = len(data_sectors)
        fat_sids.append(sid)
        fat_links.append(fatsect)
        data_sectors.append(b"")
    while len(fat_links) < num_fat_sectors * fat_entries_per_sec:
        fat_links.append(freesect)
    for idx, fat_sid in enumerate(fat_sids):
        chunk = fat_links[idx * fat_entries_per_sec : (idx + 1) * fat_entries_per_sec]
        data_sectors[fat_sid] = struct.pack(f"<{fat_entries_per_sec}I", *chunk)

    header = bytearray(sector_size)
    header[0:8] = b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1"
    struct.pack_into("<H", header, 0x18, 0x003E)
    struct.pack_into("<H", header, 0x1A, 0x0003)
    struct.pack_into("<H", header, 0x1C, 0xFFFE)
    struct.pack_into("<H", header, 0x1E, 9)
    struct.pack_into("<H", header, 0x20, 6)
    struct.pack_into("<I", header, 0x2C, num_fat_sectors)
    struct.pack_into("<I", header, 0x30, first_dir_sid)
    struct.pack_into("<I", header, 0x38, 4096)
    struct.pack_into("<I", header, 0x3C, endofchain)
    struct.pack_into("<I", header, 0x40, 0)
    struct.pack_into("<I", header, 0x44, endofchain)
    struct.pack_into("<I", header, 0x48, 0)

    difat = [freesect] * 109
    for idx, fat_sid in enumerate(fat_sids):
        difat[idx] = fat_sid
    struct.pack_into("<109I", header, 0x4C, *difat)
    return bytes(header) + b"".join(data_sectors)


def wrap_blip_png(png_bytes: bytes) -> bytes:
    """将 PNG 封装为 OfficeArt BLIP 记录，供 office_oxide 扫描 DOC Data / PPT Pictures 流。"""
    inst = 0x6E0
    ver_inst = (inst << 4) & 0xFFFF
    uid_tag_size = 17
    rec_len = uid_tag_size + len(png_bytes)
    return struct.pack("<HHI", ver_inst, 0xF01E, rec_len) + b"\x00" * uid_tag_size + png_bytes


def build_legacy_doc_bytes(
    text: str,
    *,
    encrypted: bool = False,
    pictures: bytes | None = None,
) -> bytes:
    """构造带合法 FIB + 1Table Clx Piece Table 的传统 Word (.doc) 二进制文件。"""
    csw = 14
    cslw = 22
    cb_rg_fc_lcb = 66
    fib_len = 0x20 + 2 + csw * 2 + 2 + cslw * 4 + 2 + cb_rg_fc_lcb * 8
    text_offset = ((fib_len + 15) // 16) * 16

    encoded_text = text.encode("utf-16-le")
    char_count = len(text)
    plc_pcd = struct.pack("<II", 0, char_count) + struct.pack("<HIH", 0, text_offset, 0)
    clx = b"\x02" + struct.pack("<I", len(plc_pcd)) + plc_pcd

    word_doc = bytearray(text_offset)
    struct.pack_into("<H", word_doc, 0x00, 0xA5EC)
    struct.pack_into("<H", word_doc, 0x02, 0x00C1)
    flags = 0x0200 | (0x0100 if encrypted else 0)
    struct.pack_into("<H", word_doc, 0x0A, flags)
    struct.pack_into("<I", word_doc, 0x18, text_offset)

    pos = 0x20
    struct.pack_into("<H", word_doc, pos, csw)
    pos += 2 + csw * 2
    struct.pack_into("<H", word_doc, pos, cslw)
    lw_start = pos + 2
    struct.pack_into("<I", word_doc, lw_start + 12, char_count)
    pos = lw_start + cslw * 4
    struct.pack_into("<H", word_doc, pos, cb_rg_fc_lcb)
    fc_lcb_start = pos + 2
    struct.pack_into("<II", word_doc, fc_lcb_start + 33 * 8, 0, len(clx))

    word_doc.extend(encoded_text)
    streams: dict[str, bytes] = {
        "WordDocument": bytes(word_doc),
        "1Table": clx,
    }
    if pictures is not None:
        streams["Data"] = wrap_blip_png(pictures)
    return build_ole2_compound(streams)


def _biff8_rec(rec_id: int, payload: bytes) -> bytes:
    return struct.pack("<HH", rec_id, len(payload)) + payload


def _biff8_xl_string(text: str, *, short_len: bool = False) -> bytes:
    encoded = text.encode("utf-16-le")
    if short_len:
        return struct.pack("<BB", len(text), 0x01) + encoded
    return struct.pack("<HB", len(text), 0x01) + encoded


def build_legacy_xls_bytes(*, encrypted: bool = False) -> bytes:
    """构造含 BOUNDSHEET/SST/LABELSST/RK/MERGECELLS 的真实 BIFF8 (.xls) 工作簿。"""
    sst_strings = ["子系统名称", "指标项", "阈值", "缓存网关", "P99延迟毫秒", "吞吐量QPS"]
    sst_payload = bytearray(struct.pack("<II", len(sst_strings), len(sst_strings)))
    for item in sst_strings:
        sst_payload.extend(_biff8_xl_string(item, short_len=False))

    rk_120 = (120 << 2) | 0x02
    rk_4500 = (4500 << 2) | 0x02
    sheet_stream = b"".join(
        [
            _biff8_rec(0x0809, struct.pack("<HH", 0x0600, 0x0010) + b"\x00" * 12),
            _biff8_rec(0x00FD, struct.pack("<HHHI", 0, 0, 0, 0)),
            _biff8_rec(0x00FD, struct.pack("<HHHI", 0, 1, 0, 1)),
            _biff8_rec(0x00FD, struct.pack("<HHHI", 0, 2, 0, 2)),
            _biff8_rec(0x00FD, struct.pack("<HHHI", 1, 0, 0, 3)),
            _biff8_rec(0x00FD, struct.pack("<HHHI", 1, 1, 0, 4)),
            _biff8_rec(0x027E, struct.pack("<HHHI", 1, 2, 0, rk_120)),
            _biff8_rec(0x00FD, struct.pack("<HHHI", 2, 1, 0, 5)),
            _biff8_rec(0x027E, struct.pack("<HHHI", 2, 2, 0, rk_4500)),
            _biff8_rec(0x00E5, struct.pack("<HHHHH", 1, 1, 2, 0, 0)),
            _biff8_rec(0x000A, b""),
        ],
    )

    sheet_name_bytes = _biff8_xl_string("性能基线表", short_len=True)
    bof_global = _biff8_rec(0x0809, struct.pack("<HH", 0x0600, 0x0005) + b"\x00" * 12)
    filepass_rec = _biff8_rec(0x002F, b"\x01\x00" + b"\x00" * 16) if encrypted else b""
    codepage_rec = _biff8_rec(0x0042, struct.pack("<H", 65001))
    placeholder_boundsheet = _biff8_rec(0x0085, struct.pack("<IBB", 0, 0, 0) + sheet_name_bytes)
    sst_rec = _biff8_rec(0x00FC, bytes(sst_payload))
    eof_global = _biff8_rec(0x000A, b"")

    sheet_offset = len(bof_global) + len(filepass_rec) + len(codepage_rec) + len(placeholder_boundsheet) + len(sst_rec) + len(eof_global)
    boundsheet_rec = _biff8_rec(0x0085, struct.pack("<IBB", sheet_offset, 0, 0) + sheet_name_bytes)
    workbook_stream = bof_global + filepass_rec + codepage_rec + boundsheet_rec + sst_rec + eof_global + sheet_stream
    return build_ole2_compound({"Workbook": workbook_stream})


def _ppt_rec(ver: int, inst: int, rec_type: int, payload: bytes) -> bytes:
    ver_inst = ((inst & 0x0FFF) << 4) | (ver & 0x000F)
    return struct.pack("<HHI", ver_inst, rec_type, len(payload)) + payload


def _ppt_current_user_bytes(offset_to_current_edit: int) -> bytes:
    body = struct.pack("<II", 0, 0) + struct.pack("<I", offset_to_current_edit) + struct.pack("<HH", 0, 0) + b"\x00\x00" + struct.pack("<H", 0)
    return _ppt_rec(0, 0, 0x0FF6, body)


def build_legacy_ppt_bytes(
    slide_lines: list[str],
    notes_lines: list[str],
    *,
    pictures: bytes | None = None,
) -> bytes:
    """构造含合法 PersistDirectory、SlideListWithText、Slide 与 Notes 容器的传统 PowerPoint (.ppt)。"""
    slide_id = 256
    notes_id = 512
    slide_text_parts = [_ppt_rec(0, 0, 0x0F9F, struct.pack("<I", 1 if idx > 0 else 0)) for idx in range(len(slide_lines))]
    slide_text_parts.extend(_ppt_rec(0, 0, 0x0FA0, line.encode("utf-16-le")) for line in slide_lines)
    slide_body_parts = (
        [_ppt_rec(0, 0, 0x03EF, struct.pack("<IIIII", 0, 0, 0, 0, notes_id if notes_lines else 0))]
        if notes_lines
        else [_ppt_rec(0, 0, 0x03EF, struct.pack("<IIIII", 0, 0, 0, 0, 0))]
    )
    slide_container = _ppt_rec(0x0F, 0, 0x03EE, b"".join(slide_body_parts + slide_text_parts))

    notes_container_bytes = b""
    notes_list = b""
    if notes_lines:
        notes_parts = [_ppt_rec(0, 0, 0x03F1, struct.pack("<II", slide_id, 0))]
        notes_parts.append(_ppt_rec(0, 0, 0x0F9F, struct.pack("<I", 2)))
        notes_parts.extend(_ppt_rec(0, 0, 0x0FA0, line.encode("utf-16-le")) for line in notes_lines)
        notes_container_bytes = _ppt_rec(0x0F, 0, 0x03F0, b"".join(notes_parts))
        notes_list = _ppt_rec(
            0x0F,
            2,
            0x0FF0,
            _ppt_rec(0, 0, 0x03F3, struct.pack("<IIIIII", 3, 0, 0, notes_id, 0, 0)),
        )

    slides_list = _ppt_rec(
        0x0F,
        0,
        0x0FF0,
        _ppt_rec(0, 0, 0x03F3, struct.pack("<IIIIII", 2, 0, 0, slide_id, 0, 0)),
    )
    doc_container = _ppt_rec(0x0F, 0, 0x03E8, slides_list + notes_list)

    slide_offset = len(doc_container)
    notes_offset = slide_offset + len(slide_container)
    pd_entries = [(1, 0), (2, slide_offset)]
    if notes_lines:
        pd_entries.append((3, notes_offset))
    persist_payload = struct.pack("<I", 1 | (len(pd_entries) << 20))
    for _, offset in pd_entries:
        persist_payload += struct.pack("<I", offset)
    persist_directory = _ppt_rec(0, 0, 0x1772, persist_payload)
    stream = bytearray(doc_container + slide_container + notes_container_bytes)
    pd_offset = len(stream)
    stream.extend(persist_directory)
    edit_offset = len(stream)
    edit_body = struct.pack(
        "<IIIIIII",
        0,
        0,
        0,
        pd_offset,
        1,
        0,
        0,
    )
    stream.extend(_ppt_rec(0, 0, 0x0FF5, edit_body))

    streams: dict[str, bytes] = {
        "PowerPoint Document": bytes(stream),
        "Current User": _ppt_current_user_bytes(edit_offset),
    }
    if pictures is not None:
        streams["Pictures"] = wrap_blip_png(pictures)
    return build_ole2_compound(streams)
