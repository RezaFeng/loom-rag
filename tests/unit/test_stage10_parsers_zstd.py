# -*- coding: utf-8 -*-
# @Time    : 2026-12-25 11:30:00
# @Author  : yangyuexiong
# @File    : test_stage10_parsers_zstd.py
"""Stage 10 Slice 4 测试：DocPack Zstd Codec 93、xxhash64、离线 Docling、PDFium/QPDF、Pillow L2 探针与成熟格式解码器。"""

from __future__ import annotations

import asyncio
import hashlib
import io
import json
import os
import struct
import zipfile
import zlib
from typing import Any

import docx
import openpyxl
import pikepdf
import pptx
import pytest
import xxhash
import zstandard
from docling_core.types.doc import BoundingBox, CoordOrigin, DocItemLabel, DoclingDocument, ProvenanceItem, Size
from PIL import Image, ImageDraw

from app.components.parsing import build_ingest_handlers
from app.core.custom_exception import CustomException
from app.core.enums import ContentLayer
from app.documents.decoders import (
    DocumentFormat,
    decode_document,
    decode_docx,
    decode_html,
    decode_ofd,
    decode_pdf,
    decode_pptx,
    decode_text_or_markdown,
    decode_xls,
    decode_xlsb,
    decode_xlsx,
    extract_pdf_outline,
    extract_pdf_page_text_and_bboxes,
    is_encrypted_ooxml_ole2,
    render_pdf_page_jpeg_aligned,
    render_pdf_page_png,
    slice_sub_pdf,
)
from app.documents.docling_adapter import (
    adapt_docling_document_to_pages,
    adapt_docling_document_to_unit_stream,
    convert_bytes_with_docling,
)
from app.documents.docpack import (
    ZIP_METHOD_DEFLATE,
    ZIP_METHOD_STORE,
    ZIP_METHOD_ZSTD,
    DocPackRangeReader,
    build_indexed_zip64_docpack,
    zstd_decompress_bounded,
)
from app.documents.precheck import precheck_upload, probe_image_red_seal, probe_image_skew_angle
from app.documents.preview import PNG_MAGIC, render_page_preview
from app.documents.tagging import compute_skeleton_template_hash, normalize_h1_skeleton
from app.pipelines.contracts import SourceRef


class _InMemoryRangeStorage:
    """实现 ``RangeReadableStorage`` 协议的内存对象存储测试桩。"""

    def __init__(self, payload: bytes) -> None:
        self._payload = payload
        self.range_calls: int = 0

    async def head_object(self, bucket: str, key: str) -> dict[str, Any]:
        del bucket, key
        return {"ContentLength": len(self._payload)}

    async def get_object_range(
        self,
        bucket: str,
        key: str,
        start: int | None = None,
        end: int | None = None,
    ) -> bytes:
        del bucket, key
        self.range_calls += 1
        s = 0 if start is None else max(0, start)
        e = len(self._payload) - 1 if end is None else min(len(self._payload) - 1, end)
        return self._payload[s : e + 1]


def _build_real_pdf_bytes(
    page_texts: list[str],
    *,
    invisible_text_page1: str = "",
    password: str | None = None,
    outline_titles: list[str] | None = None,
    extra_vector_ops_page1: int = 0,
) -> bytes:
    """使用 ``pikepdf`` 构造标准多页 PDF（支持 3 Tr 隐形层、书签、矢量路径与密码加密）。"""
    pdf = pikepdf.new()
    font = pikepdf.Dictionary(Type=pikepdf.Name.Font, Subtype=pikepdf.Name.Type1, BaseFont=pikepdf.Name.Helvetica)

    for idx, text in enumerate(page_texts):
        page = pdf.add_blank_page(page_size=(595, 842))
        page.Resources = pikepdf.Dictionary(Font=pikepdf.Dictionary(F1=font))
        escaped = text.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")
        stream_parts = [f"BT /F1 14 Tf 72 720 Td ({escaped}) Tj ET\n".encode("latin-1")]
        if idx == 0 and invisible_text_page1:
            inv_esc = invisible_text_page1.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")
            stream_parts.append(f"q BT /F1 12 Tf 3 Tr 72 680 Td ({inv_esc}) Tj ET Q\n".encode("latin-1"))
        if idx == 0 and extra_vector_ops_page1 > 0:
            stream_parts.append(b"0 0 1 1 re\n" * extra_vector_ops_page1)
        page.Contents = pdf.make_stream(b"".join(stream_parts))

    if outline_titles:
        with pdf.open_outline() as outline:
            for idx, title in enumerate(outline_titles):
                if idx < len(pdf.pages):
                    outline.root.append(pikepdf.OutlineItem(title, idx))

    buf = io.BytesIO()
    if password is not None:
        pdf.save(buf, encryption=pikepdf.Encryption(user=password, owner=password, R=4))
    else:
        pdf.save(buf)
    return buf.getvalue()


def _build_real_docx_bytes() -> bytes:
    """使用 ``python-docx`` 构造含页眉页脚、标题、正文与合并单元格表格的真实 DOCX。"""
    doc = docx.Document()
    doc.sections[0].header.paragraphs[0].text = "ENTERPRISE HEADER FURNITURE"
    doc.sections[0].footer.paragraphs[0].text = "CONFIDENTIAL FOOTER FURNITURE"
    doc.add_heading("Architecture Specification", level=1)
    doc.add_paragraph("Docling offline adapter converts office layouts into normalized blocks.")
    table = doc.add_table(rows=3, cols=2)
    table.cell(0, 0).text = "Region"
    table.cell(0, 1).text = "SLO"
    table.cell(1, 0).text = "Core"
    table.cell(1, 1).text = "99.95%"
    table.cell(2, 0).text = "Edge"
    table.cell(2, 1).text = "99.90%"
    table.cell(1, 0).merge(table.cell(2, 0))
    buf = io.BytesIO()
    doc.save(buf)
    return buf.getvalue()


def _build_real_pptx_bytes() -> bytes:
    """使用 ``python-pptx`` 构造含多页幻灯片与演讲者备注的真实 PPTX。"""
    prs = pptx.Presentation()
    slide1 = prs.slides.add_slide(prs.slide_layouts[1])
    slide1.shapes.title.text = "Slide One Overview"
    slide1.placeholders[1].text = "Primary slide body content for Docling extraction."
    slide1.notes_slide.notes_text_frame.text = "PRIVATE_SPEAKER_NOTES_771"

    slide2 = prs.slides.add_slide(prs.slide_layouts[1])
    slide2.shapes.title.text = "Slide Two Details"
    slide2.placeholders[1].text = "Second slide engineering metrics."
    buf = io.BytesIO()
    prs.save(buf)
    return buf.getvalue()


def _build_real_xlsx_bytes() -> bytes:
    """使用 ``openpyxl`` 构造含可见表（合并单元格）、无合并快速表及隐藏工作表的真实 XLSX。"""
    wb = openpyxl.Workbook()
    ws1 = wb.active
    assert ws1 is not None
    ws1.title = "MergedMetrics"
    ws1["A1"] = "Cluster Summary"
    ws1.merge_cells("A1:B1")
    ws1["A2"] = "Core"
    ws1["B2"] = 120
    ws1["B3"] = 140
    ws1.merge_cells("A2:A3")

    ws2 = wb.create_sheet(title="FastPlain")
    ws2.append(["Metric", "Threshold"])
    ws2.append(["latency_ms", 150])
    ws2.append(["rps", 2000])

    ws3 = wb.create_sheet(title="HiddenAudit")
    ws3.sheet_state = "hidden"
    ws3.append(["SecretCol", "InternalFlag"])
    ws3.append(["HIDDEN_SHEET_TOKEN_99", "YES"])

    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def _build_minimal_xlsb_bytes() -> bytes:
    """构造最小合法 BIFF12 XLSB 压缩包（含 workbook.bin、sharedStrings.bin 与 sheet1.bin）。"""

    def _biff12_varint(val: int) -> bytes:
        out = bytearray()
        while True:
            byte = val & 0x7F
            val >>= 7
            if val:
                out.append(byte | 0x80)
            else:
                out.append(byte)
                break
        return bytes(out)

    def _rec(rec_id: int, payload: bytes) -> bytes:
        return _biff12_varint(rec_id) + _biff12_varint(len(payload)) + payload

    def _wstr(text: str) -> bytes:
        enc = text.encode("utf-16-le")
        return struct.pack("<I", len(text)) + enc

    wb_bin = _rec(0x009C, struct.pack("<II", 0, 1) + _wstr("rId1") + _wstr("BinarySheet"))
    wb_rels = (
        b'<?xml version="1.0" encoding="UTF-8"?>'
        b'<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        b'<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.bin"/>'
        b"</Relationships>"
    )
    sst_bin = _rec(0x0013, b"\x00" + _wstr("MetricKey")) + _rec(0x0013, b"\x00" + _wstr("XLSB_VALUE_42"))
    sheet_bin = _rec(0x0000, struct.pack("<I", 0)) + _rec(0x0007, struct.pack("<III", 0, 0, 0)) + _rec(0x0007, struct.pack("<III", 1, 0, 1))
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("xl/workbook.bin", wb_bin)
        zf.writestr("xl/_rels/workbook.bin.rels", wb_rels)
        zf.writestr("xl/sharedStrings.bin", sst_bin)
        zf.writestr("xl/worksheets/sheet1.bin", sheet_bin)
    return buf.getvalue()


def _build_ole2_compound(streams: dict[str, bytes]) -> bytes:
    """构造最小合法 MS-CFB OLE2 复合文档容器（可被 ``olefile.OleFileIO`` 解析）。"""
    sector_size = 512
    dir_sid = 1
    next_sid = 2
    stream_meta: list[tuple[str, int, bytes, int]] = []
    for name, payload in streams.items():
        # 统一扩充到 >=4096 字节以免依赖 MiniFAT 链，确保 olefile 100% 兼容
        padded_len = max(len(payload), 4096)
        n_sec = (padded_len + sector_size - 1) // sector_size
        stream_meta.append((name, next_sid, payload, n_sec))
        next_sid += n_sec
    total_sectors = next_sid

    header = bytearray(sector_size)
    header[0:8] = b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1"
    struct.pack_into("<H", header, 0x18, 0x003E)
    struct.pack_into("<H", header, 0x1A, 0x0003)
    struct.pack_into("<H", header, 0x1C, 0xFFFE)
    struct.pack_into("<H", header, 0x1E, 9)
    struct.pack_into("<H", header, 0x20, 6)
    struct.pack_into("<I", header, 0x2C, 1)
    struct.pack_into("<I", header, 0x30, dir_sid)
    struct.pack_into("<I", header, 0x38, 0x00001000)
    struct.pack_into("<I", header, 0x3C, 0xFFFFFFFE)
    struct.pack_into("<I", header, 0x40, 0)
    struct.pack_into("<I", header, 0x44, 0xFFFFFFFE)
    struct.pack_into("<I", header, 0x48, 0)
    difat = [0xFFFFFFFF] * 109
    difat[0] = 0
    struct.pack_into("<109I", header, 0x4C, *difat)

    fat = [0xFFFFFFFF] * (sector_size // 4)
    fat[0] = 0xFFFFFFFD
    fat[dir_sid] = 0xFFFFFFFE
    for _, start_sid, _, n_sec in stream_meta:
        for i in range(n_sec):
            fat[start_sid + i] = start_sid + i + 1 if i + 1 < n_sec else 0xFFFFFFFE
    fat_bytes = struct.pack(f"<{sector_size // 4}I", *fat)

    def _dir_entry(
        name: str,
        obj_type: int,
        start_sid: int,
        size: int,
        *,
        left: int = 0xFFFFFFFF,
        right: int = 0xFFFFFFFF,
        child: int = 0xFFFFFFFF,
    ) -> bytes:
        entry = bytearray(128)
        encoded = (name + "\x00").encode("utf-16-le")
        entry[: len(encoded)] = encoded
        struct.pack_into("<H", entry, 0x40, len(encoded))
        entry[0x42] = obj_type
        entry[0x43] = 1
        struct.pack_into("<III", entry, 0x44, left, right, child)
        struct.pack_into("<I", entry, 0x74, start_sid)
        struct.pack_into("<I", entry, 0x78, size)
        return bytes(entry)

    dir_sector = bytearray(sector_size)
    first_child = 1 if stream_meta else 0xFFFFFFFF
    dir_sector[0:128] = _dir_entry("Root Entry", 5, 0xFFFFFFFE, 0, child=first_child)
    for idx, (name, start_sid, payload, _) in enumerate(stream_meta, start=1):
        right_sid = idx + 1 if idx < len(stream_meta) else 0xFFFFFFFF
        dir_sector[idx * 128 : (idx + 1) * 128] = _dir_entry(name, 2, start_sid, max(len(payload), 4096), right=right_sid)

    body = bytearray(total_sectors * sector_size)
    body[0:sector_size] = fat_bytes
    body[dir_sid * sector_size : (dir_sid + 1) * sector_size] = dir_sector
    for _, start_sid, payload, _ in stream_meta:
        body[start_sid * sector_size : start_sid * sector_size + len(payload)] = payload
    return bytes(header) + bytes(body)


def _build_minimal_xls_bytes() -> bytes:
    """构造最小合法 BIFF8 XLS OLE2 工作簿字节流。"""

    def _rec(rec_id: int, payload: bytes) -> bytes:
        return struct.pack("<HH", rec_id, len(payload)) + payload

    ws_bof = _rec(0x0809, struct.pack("<HHHHII", 0x0600, 0x0010, 0x0DBB, 0x07CC, 0, 0))
    lbl_text = "XLS_CELL_900".encode("latin-1")
    ws_label = _rec(0x0204, struct.pack("<HHHHB", 0, 0, 0, len(lbl_text), 0) + lbl_text)
    ws_num = _rec(0x0203, struct.pack("<HHHd", 0, 1, 0, 123.5))
    ws_eof = _rec(0x000A, b"")
    ws_stream = ws_bof + ws_label + ws_num + ws_eof

    sheet_name = b"LegacyData"
    wb_bof = _rec(0x0809, struct.pack("<HHHHII", 0x0600, 0x0005, 0x0DBB, 0x07CC, 0, 0))
    codepage = _rec(0x0042, struct.pack("<H", 1252))
    placeholder_bs = _rec(0x0085, struct.pack("<IBBBB", 0, 0, 0, len(sheet_name), 0) + sheet_name)
    wb_eof = _rec(0x000A, b"")
    ws_offset = len(wb_bof) + len(codepage) + len(placeholder_bs) + len(wb_eof)
    boundsheet = _rec(0x0085, struct.pack("<IBBBB", ws_offset, 0, 0, len(sheet_name), 0) + sheet_name)
    workbook_stream = wb_bof + codepage + boundsheet + wb_eof + ws_stream
    return _build_ole2_compound({"Workbook": workbook_stream})


# ---------------------------------------------------------------------------
# 1. Native zstandard ZIP64 Codec 93 + Bomb Guard
# ---------------------------------------------------------------------------


def test_docpack_default_zstd_codec93_roundtrip_and_bomb_guard() -> None:
    """验证 DocPack 默认采用 Zstd Codec 93、Range 无损往返、STORE/DEFLATE 保留以及 Zstd 解压炸弹拦截。"""
    dom_payload = {
        "doc_title": "Zstd Codec 93 Archive Test",
        "root_nodes": [{"node_id": f"n{i}", "text": f"Enterprise document section {i} " * 8} for i in range(12)],
    }
    chunks_payload = [{"chunk_uid": f"c{i}", "chunk_text": f"Chunk content payload {i} " * 10} for i in range(10)]
    table_html = ("<table>" + "<tr><td>Row</td><td>Value</td></tr>" * 20 + "</table>").encode("utf-8")
    tiny_png = PNG_MAGIC + b"\x00" * 512

    pack_bytes = build_indexed_zip64_docpack(
        manifest={"doc_uid": "doc-zstd-1"},
        dom_payload=dom_payload,
        chunks_payload=chunks_payload,
        extra_entries={
            "tables/t1.html": table_html,
            "pages/p1.png": tiny_png,
        },
    )

    storage = _InMemoryRangeStorage(pack_bytes)

    async def _verify_range() -> None:
        index = await DocPackRangeReader.read_index(storage, "kb-docpack", "doc-zstd-1.zip")
        assert index.entries["manifest.json"].compression_method == ZIP_METHOD_STORE
        assert index.entries["pages/p1.png"].compression_method == ZIP_METHOD_STORE
        assert index.entries["dom.json"].compression_method == ZIP_METHOD_ZSTD
        assert index.entries["dom.json"].codec_name == "zstd"
        assert index.entries["chunks.json"].compression_method == ZIP_METHOD_ZSTD
        assert index.entries["tables/t1.html"].compression_method == ZIP_METHOD_ZSTD

        raw_dom = await DocPackRangeReader.read_entry(storage, "kb-docpack", "doc-zstd-1.zip", "dom.json", index=index)
        assert json.loads(raw_dom.decode("utf-8")) == dom_payload

        raw_chunks = await DocPackRangeReader.read_entry(storage, "kb-docpack", "doc-zstd-1.zip", "chunks.json", index=index)
        assert json.loads(raw_chunks.decode("utf-8")) == chunks_payload

        raw_table = await DocPackRangeReader.read_entry(storage, "kb-docpack", "doc-zstd-1.zip", "tables/t1.html", index=index)
        assert raw_table == table_html

        # 验证 read_entry 单条目解压炸弹上限校验
        with pytest.raises(ValueError, match="超出上限"):
            await DocPackRangeReader.read_entry(
                storage,
                "kb-docpack",
                "doc-zstd-1.zip",
                "dom.json",
                index=index,
                max_uncompressed_bytes=64,
            )

    asyncio.run(_verify_range())

    # 验证 DEFLATE 仍完全兼容
    deflate_pack = build_indexed_zip64_docpack(
        manifest={"doc_uid": "doc-deflate-1"},
        dom_payload=dom_payload,
        chunks_payload=chunks_payload,
        preferred_compression=ZIP_METHOD_DEFLATE,
    )
    deflate_storage = _InMemoryRangeStorage(deflate_pack)
    deflate_idx = asyncio.run(DocPackRangeReader.read_index(deflate_storage, "kb-docpack", "d.zip"))
    assert deflate_idx.entries["dom.json"].compression_method == ZIP_METHOD_DEFLATE
    assert json.loads(asyncio.run(DocPackRangeReader.read_entry(deflate_storage, "kb-docpack", "d.zip", "dom.json", index=deflate_idx))) == dom_payload

    # 验证 Zstd 已知长度帧与流式未知长度帧解压炸弹均被拦截
    known_bomb = zstandard.ZstdCompressor(level=3).compress(b"Z" * (2 * 1024 * 1024))
    with pytest.raises(ValueError, match="超出上限"):
        zstd_decompress_bounded(known_bomb, max_uncompressed_bytes=32_768)

    stream_buf = io.BytesIO()
    with zstandard.ZstdCompressor(level=3).stream_writer(stream_buf, closefd=False) as writer:
        writer.write(b"Z" * (2 * 1024 * 1024))
    streaming_bomb = stream_buf.getvalue()
    with pytest.raises(ValueError, match="超出上限"):
        zstd_decompress_bounded(streaming_bomb, max_uncompressed_bytes=32_768)


# ---------------------------------------------------------------------------
# 2. xxhash64 Skeleton Fingerprint
# ---------------------------------------------------------------------------


def test_skeleton_template_hash_matches_xxhash64() -> None:
    """验证 ``compute_skeleton_template_hash`` 与 ``xxhash.xxh64`` 十六进制摘要完全一致。"""
    headings = ["第一章 总体要求", "2. 系统架构", "Section 3: Security Controls"]
    normalized = "\n".join(normalize_h1_skeleton(headings))
    expected = xxhash.xxh64(normalized.encode("utf-8")).hexdigest()

    actual = compute_skeleton_template_hash(headings)
    assert actual == expected
    assert len(actual) == 16
    assert compute_skeleton_template_hash(["1. 总体要求", "第2章 系统架构", "3. Security Controls"]) == actual


# ---------------------------------------------------------------------------
# 3. Offline Docling Adapter
# ---------------------------------------------------------------------------


def test_docling_offline_conversion_for_docx_pptx_html_md_and_pdf() -> None:
    """验证离线 Docling（HF_HUB_OFFLINE=1）转换 DOCX/PPTX/HTML/MD/PDF 并适配为 DecodedPage 与 UnitStream。"""
    assert os.environ.get("HF_HUB_OFFLINE") == "1"
    assert os.environ.get("TRANSFORMERS_OFFLINE") == "1"

    docx_bytes = _build_real_docx_bytes()
    docx_doc = convert_bytes_with_docling(docx_bytes, "spec.docx", DocumentFormat.DOCX)
    assert isinstance(docx_doc, DoclingDocument)
    docx_pages = adapt_docling_document_to_pages(docx_doc)
    assert docx_pages
    assert any(b.kind == "heading" and "Architecture Specification" in b.title for b in docx_pages[0].blocks)
    docx_tables = [b for b in docx_pages[0].blocks if b.kind == "table" and b.table_rows]
    assert docx_tables
    assert any("^" in row for row in docx_tables[0].table_rows or [])

    pptx_bytes = _build_real_pptx_bytes()
    pptx_doc = convert_bytes_with_docling(pptx_bytes, "deck.pptx", DocumentFormat.PPTX)
    assert isinstance(pptx_doc, DoclingDocument)
    pptx_pages = adapt_docling_document_to_pages(pptx_doc)
    assert len(pptx_pages) == 2
    assert "Slide One Overview" in pptx_pages[0].raw_text
    assert any(b.bbox is not None and all(0 <= c <= 1000 for c in b.bbox) for b in pptx_pages[0].blocks)

    html_bytes = (
        b"<html><body><h1>Service Matrix</h1><p>Offline HTML body.</p><table><tr><th>K</th><th>V</th></tr><tr><td>A</td><td>1</td></tr></table></body></html>"
    )
    html_doc = convert_bytes_with_docling(html_bytes, "page.html", DocumentFormat.HTML)
    assert isinstance(html_doc, DoclingDocument)
    html_pages = adapt_docling_document_to_pages(html_doc)
    assert any(b.kind == "table" for b in html_pages[0].blocks)

    md_bytes = b"# Offline Markdown\n\nDocling markdown paragraph.\n\n| Name | Value |\n| --- | --- |\n| Alpha | 10 |\n"
    md_doc = convert_bytes_with_docling(md_bytes, "readme.md", DocumentFormat.MARKDOWN)
    assert isinstance(md_doc, DoclingDocument)
    source = SourceRef(
        filename="readme.md",
        mime_type="text/markdown",
        sha256=hashlib.sha256(md_bytes).hexdigest(),
        size_bytes=len(md_bytes),
        raw_bytes=md_bytes,
        object_key="readme.md",
    )
    unit_stream = adapt_docling_document_to_unit_stream(md_doc, source=source, doc_format=DocumentFormat.MARKDOWN, input_family="web_markdown")
    assert unit_stream.pages
    assert "Offline Markdown" in unit_stream.pages[0].raw_text

    pdf_bytes = _build_real_pdf_bytes(["Docling PyPdfium Offline Page"])
    pdf_doc = convert_bytes_with_docling(pdf_bytes, "offline.pdf", DocumentFormat.PDF)
    assert isinstance(pdf_doc, DoclingDocument)
    pdf_pages = adapt_docling_document_to_pages(pdf_doc)
    assert "Docling PyPdfium Offline Page" in pdf_pages[0].raw_text
    assert any(b.bbox is not None and all(0 <= c <= 1000 for c in b.bbox) for b in pdf_pages[0].blocks)


# ---------------------------------------------------------------------------
# 4. pypdfium2 + pikepdf (Text/BBox, SliceSubPDF, PNG/JPEG, Outline, 3 Tr, OOM, Encrypted 42202)
# ---------------------------------------------------------------------------


def test_pypdfium2_and_pikepdf_text_bbox_slice_raster_outline_and_encryption() -> None:
    """验证 PDFium 文本与 [0, 1000] BBox、SliceSubPDF 3->2 页、真实 PNG/28px JPEG 渲染、3 Tr 隔离、大纲与加密 42202。"""
    pdf_3p = _build_real_pdf_bytes(
        [
            "Page 1 Visible Specification Text",
            "Page 2 Operational Requirements",
            "Page 3 Appendix Checklist",
        ],
        invisible_text_page1="HIDDEN_3TR_OCR_LAYER_888",
        outline_titles=["Chapter 1 Spec", "Chapter 2 Ops", "Chapter 3 Appendix"],
    )

    # 1) Text + normalized [0, 1000] BBox extraction
    text_p1, bboxes_p1 = extract_pdf_page_text_and_bboxes(pdf_3p, 1)
    assert "Page 1 Visible Specification Text" in text_p1
    assert bboxes_p1
    for item in bboxes_p1:
        x0, y0, x1, y1 = item["bbox"]
        assert 0 <= x0 <= x1 <= 1000
        assert 0 <= y0 <= y1 <= 1000

    # 2) decode_pdf separates 3 Tr invisible text and extracts outline
    decoded_pdf = decode_pdf(pdf_3p)
    assert decoded_pdf.page_count == 3
    assert "Page 1 Visible Specification Text" in decoded_pdf.full_text
    assert "HIDDEN_3TR_OCR_LAYER_888" not in decoded_pdf.full_text
    assert any("HIDDEN_3TR_OCR_LAYER_888" in blk.text and blk.layer == ContentLayer.INVISIBLE for blk in decoded_pdf.pages[0].invisible_blocks)
    outline = extract_pdf_outline(pdf_3p)
    assert [item["title"] for item in outline] == ["Chapter 1 Spec", "Chapter 2 Ops", "Chapter 3 Appendix"]
    assert [item["page_no"] for item in outline] == [1, 2, 3]

    # 3) slice_sub_pdf: 3-page -> 2-page slice
    sliced_2p = slice_sub_pdf(pdf_3p, 2, 3)
    sliced_doc = decode_pdf(sliced_2p)
    assert sliced_doc.page_count == 2
    assert "Page 2 Operational Requirements" in sliced_doc.pages[0].raw_text
    assert "Page 3 Appendix Checklist" in sliced_doc.pages[1].raw_text

    # 4) render_pdf_page_png + render_page_preview integration + 28px-aligned JPEG q=85
    png_bytes = render_pdf_page_png(pdf_3p, 1, dpi=150)
    assert png_bytes.startswith(PNG_MAGIC)
    with Image.open(io.BytesIO(png_bytes)) as rendered_im:
        assert rendered_im.width > 500
        assert rendered_im.height > 700

    preview = render_page_preview(
        doc_title="spec.pdf",
        page_no=1,
        raw_bytes=pdf_3p,
        mime_type="application/pdf",
        enable_cli_renderer=False,
    )
    assert preview.media_type == "image/png"
    assert preview.renderer == "pypdfium2"
    assert preview.content.startswith(PNG_MAGIC)

    svg_fallback = render_page_preview(
        doc_title="not-a-pdf.pdf",
        page_no=1,
        excerpt="Synthetic non-pdf fallback",
        raw_bytes=b"plain text bytes",
        mime_type="application/pdf",
        enable_cli_renderer=False,
    )
    assert svg_fallback.media_type == "image/svg+xml"
    assert svg_fallback.renderer == "svg_fallback"

    jpeg_bytes = render_pdf_page_jpeg_aligned(pdf_3p, 1, dpi=150, quality=85, align_px=28)
    assert jpeg_bytes.startswith(b"\xff\xd8\xff")
    with Image.open(io.BytesIO(jpeg_bytes)) as jpeg_im:
        assert jpeg_im.width % 28 == 0
        assert jpeg_im.height % 28 == 0

    # 5) >50,000 vector path OOM guard
    heavy_vec_pdf = _build_real_pdf_bytes(["Vector heavy CAD page"], extra_vector_ops_page1=50_010)
    heavy_decoded = decode_pdf(heavy_vec_pdf)
    assert heavy_decoded.pages[0].vector_oom_guard_triggered is True
    assert heavy_decoded.pages[0].vector_path_count > 50_000
    assert heavy_decoded.pages[0].is_scan_page is True
    assert heavy_decoded.pages[0].image_bytes is not None
    assert heavy_decoded.pages[0].image_bytes.startswith(PNG_MAGIC)

    # 6) Encrypted PDF raises 422/42202 across decode_pdf, slice_sub_pdf, and precheck_upload
    enc_pdf = _build_real_pdf_bytes(["Top secret"], password="secret-password")
    with pytest.raises(CustomException) as dec_exc:
        decode_pdf(enc_pdf)
    assert dec_exc.value.status_code == 422
    assert dec_exc.value.custom_code == 42202

    with pytest.raises(CustomException) as slice_exc:
        slice_sub_pdf(enc_pdf, 1, 1)
    assert slice_exc.value.status_code == 422
    assert slice_exc.value.custom_code == 42202

    with pytest.raises(CustomException) as pre_exc:
        precheck_upload(enc_pdf, "application/pdf", 10 * 1024 * 1024, vision_providers=[], filename="locked.pdf")
    assert pre_exc.value.status_code == 422
    assert pre_exc.value.custom_code == 42202


# ---------------------------------------------------------------------------
# 5. Pillow L2 Probes (Red Seal + Skew Angle) & Multi-Page TIFF
# ---------------------------------------------------------------------------


def test_pillow_l2_red_seal_skew_probes_and_multipage_tiff() -> None:
    """验证 Pillow L2 红章双空间探针、投影方差歪斜角探针（|θ| >= 0.8°）与多页 TIFF 解码。"""
    clean_img = Image.new("RGB", (800, 1000), (255, 255, 255))
    draw = ImageDraw.Draw(clean_img)
    for y in range(100, 900, 42):
        draw.rectangle([90, y, 710, y + 10], fill=(25, 25, 25))
    clean_buf = io.BytesIO()
    clean_img.save(clean_buf, format="PNG")
    clean_png = clean_buf.getvalue()

    seal_img = clean_img.copy()
    seal_draw = ImageDraw.Draw(seal_img)
    seal_draw.ellipse([520, 700, 660, 840], outline=(215, 25, 25), width=9)
    seal_draw.rectangle([555, 755, 625, 785], fill=(210, 30, 30))
    seal_buf = io.BytesIO()
    seal_img.save(seal_buf, format="PNG")
    seal_png = seal_buf.getvalue()

    has_seal_clean, ratio_clean = probe_image_red_seal(clean_png)
    assert has_seal_clean is False
    assert ratio_clean == 0.0

    has_seal_stamp, ratio_stamp = probe_image_red_seal(seal_png)
    assert has_seal_stamp is True
    assert ratio_stamp > 0.001

    angle_clean, deskew_clean = probe_image_skew_angle(clean_png)
    assert abs(angle_clean) < 0.8
    assert deskew_clean is False

    tilted_img = clean_img.rotate(4.2, resample=Image.Resampling.BILINEAR, fillcolor=(255, 255, 255))
    tilted_buf = io.BytesIO()
    tilted_img.save(tilted_buf, format="PNG")
    angle_tilted, deskew_tilted = probe_image_skew_angle(tilted_buf.getvalue())
    assert abs(angle_tilted) >= 0.8
    assert deskew_tilted is True

    # Multi-page TIFF (page 1 clean, page 2 red seal)
    tiff_buf = io.BytesIO()
    clean_img.copy().save(tiff_buf, format="TIFF", save_all=True, append_images=[seal_img.copy()])
    decoded_tiff = decode_document("scan.tiff", tiff_buf.getvalue(), mime_type="image/tiff")
    assert decoded_tiff.doc_format == DocumentFormat.TIFF
    assert decoded_tiff.page_count == 2
    assert decoded_tiff.pages[0].has_red_seal is False
    assert decoded_tiff.pages[1].has_red_seal is True
    assert decoded_tiff.pages[0].image_bytes is not None
    assert decoded_tiff.pages[1].image_bytes is not None


# ---------------------------------------------------------------------------
# 6. Mature Spreadsheets, Office, OLE2, BeautifulSoup, markdown-it-py, XXE-safe lxml OFD
# ---------------------------------------------------------------------------


def test_mature_spreadsheets_office_ole2_html_markdown_and_xxe_safe_ofd() -> None:
    """验证 openpyxl/calamine/xlrd/pyxlsb、python-docx/python-pptx、olefile、BS4、markdown-it 与 lxml XXE 拦截。"""
    # 1) XLSX: openpyxl merged_cells + hidden sheet isolation + calamine fast path
    xlsx_doc = decode_xlsx(_build_real_xlsx_bytes())
    assert xlsx_doc.page_count == 3
    merged_tbl = next(b for b in xlsx_doc.pages[0].blocks if b.kind == "table")
    assert merged_tbl.table_rows is not None
    assert merged_tbl.table_rows[0][:2] == ["Cluster Summary", "Cluster Summary"]
    assert merged_tbl.table_rows[2][0] == "^"
    assert "latency_ms" in xlsx_doc.pages[1].raw_text
    assert "HIDDEN_SHEET_TOKEN_99" not in xlsx_doc.full_text
    assert any("HIDDEN_SHEET_TOKEN_99" in b.text and b.layer == ContentLayer.INVISIBLE for b in xlsx_doc.pages[2].invisible_blocks)

    # 2) XLS via olefile + xlrd/calamine/BIFF8
    xls_doc = decode_xls(_build_minimal_xls_bytes())
    assert xls_doc.page_count == 1
    assert "XLS_CELL_900" in xls_doc.full_text
    assert "123.5" in xls_doc.full_text

    # 3) XLSB via BoundedZipReader + pyxlsb/calamine/BIFF12
    xlsb_doc = decode_xlsb(_build_minimal_xlsb_bytes())
    assert xlsb_doc.page_count == 1
    assert "XLSB_VALUE_42" in xlsb_doc.full_text

    # 4) DOCX: python-docx header/footer -> FURNITURE + Docling body
    docx_doc = decode_docx(_build_real_docx_bytes())
    assert "Architecture Specification" in docx_doc.full_text
    assert any(b.layer == ContentLayer.FURNITURE and "ENTERPRISE HEADER FURNITURE" in b.text for b in docx_doc.pages[0].furniture_blocks)

    # 5) PPTX: Docling slides + python-pptx speaker notes -> NOTES (never in full_text)
    pptx_doc = decode_pptx(_build_real_pptx_bytes())
    assert pptx_doc.page_count == 2
    assert "Slide One Overview" in pptx_doc.full_text
    assert "PRIVATE_SPEAKER_NOTES_771" not in pptx_doc.full_text
    assert any(b.layer == ContentLayer.NOTES and "PRIVATE_SPEAKER_NOTES_771" in b.text for b in pptx_doc.pages[0].notes_blocks)

    # 6) Encrypted OOXML OLE2 via olefile.OleFileIO
    enc_ole2 = _build_ole2_compound({"EncryptionInfo": b"\x04\x00\x04\x00<enc/>", "EncryptedPackage": b"\x00" * 64})
    assert is_encrypted_ooxml_ole2(enc_ole2) is True

    # 7) HTML via BeautifulSoup("lxml") with script stripping & rowspan/colspan
    html_raw = (
        b"<html><body><script>var x = 1;</script><h1>Matrix</h1>"
        b'<table><tr><th colspan="2">Group</th></tr><tr><td rowspan="2">A</td><td>1</td></tr><tr><td>2</td></tr></table>'
        b"</body></html>"
    )
    html_doc = decode_html(html_raw)
    assert "var x" not in html_doc.full_text
    html_tbl = next(b for b in html_doc.pages[0].blocks if b.kind == "table")
    assert html_tbl.table_rows is not None
    assert html_tbl.table_rows[0] == ["Group", "Group"]
    assert html_tbl.table_rows[2][0] == "^"

    # 8) Markdown via markdown-it-py
    md_doc = decode_text_or_markdown(b"# MD Heading\n\n| K | V |\n| --- | --- |\n| x | 9 |\n", DocumentFormat.MARKDOWN)
    assert any(b.kind == "heading" and b.title == "MD Heading" for b in md_doc.pages[0].blocks)
    assert any(b.kind == "table" and b.table_rows == [["K", "V"], ["x", "9"]] for b in md_doc.pages[0].blocks)

    # 9) OFD via BoundedZipReader + XXE-safe lxml parser
    xxe_ofd_buf = io.BytesIO()
    with zipfile.ZipFile(xxe_ofd_buf, "w") as zf:
        zf.writestr(
            "OFD.xml",
            b'<?xml version="1.0"?><!DOCTYPE foo [<!ENTITY xxe SYSTEM "file:///etc/passwd">]><OFD><DocBody><DocRoot>&xxe;</DocRoot></DocBody></OFD>',
        )
    with pytest.raises(ValueError, match=r"DOCTYPE|ENTITY"):
        decode_ofd(xxe_ofd_buf.getvalue())


# ---------------------------------------------------------------------------
# 7. Live Pipeline Regression Tests (P1-2, P1-3, P1-4)
# ---------------------------------------------------------------------------


def _build_png_bomb_header(width: int = 9000, height: int = 9000) -> bytes:
    """构造仅几十字节的 >64M 像素 PNG 解压炸弹头部（9000x9000 = 81M 像素），零内存开销触发 Pillow 像素炸弹护栏。"""

    def _chunk(chunk_type: bytes, data: bytes) -> bytes:
        crc = zlib.crc32(chunk_type + data) & 0xFFFFFFFF
        return struct.pack(">I", len(data)) + chunk_type + data + struct.pack(">I", crc)

    ihdr = struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0)
    return b"\x89PNG\r\n\x1a\n" + _chunk(b"IHDR", ihdr) + _chunk(b"IDAT", zlib.compress(b"")) + _chunk(b"IEND", b"")


def _make_source_ref(filename: str, raw_bytes: bytes, mime_type: str) -> SourceRef:
    """构造用于入库算子端到端回归测试的 SourceRef。"""
    return SourceRef(
        filename=filename,
        mime_type=mime_type,
        sha256=hashlib.sha256(raw_bytes).hexdigest(),
        size_bytes=len(raw_bytes),
        raw_bytes=raw_bytes,
        object_key=f"raw/test/{filename}",
    )


def _collect_all_dom_nodes(nodes: list[Any]) -> list[Any]:
    """前序展平 UnifiedDOM 全部节点（含子节点）。"""
    collected: list[Any] = []
    for node in nodes:
        collected.append(node)
        if node.children:
            collected.extend(_collect_all_dom_nodes(node.children))
    return collected


def test_live_image_decode_and_precheck_enforce_bomb_guard_and_l2_probes() -> None:
    """验证 precheck_upload 与 image.decode@1.0.0 拦截 >64M 像素炸弹（413/41302）并写入真实红章与歪斜探针结果。"""
    bomb_png = _build_png_bomb_header(9000, 9000)

    # 1) precheck_upload 即使 has_vision=True 也必须在上传入口以 413/41302 拦截像素炸弹
    with pytest.raises(CustomException) as precheck_bomb_exc:
        precheck_upload(
            bomb_png,
            mime_type="image/png",
            max_upload_bytes=10 * 1024 * 1024,
            vision_providers=["paddleocr"],
            filename="bomb.png",
        )
    assert precheck_bomb_exc.value.status_code == 413
    assert precheck_bomb_exc.value.custom_code == 41302

    handlers = build_ingest_handlers(
        doc_title="image-probe-test",
        tenant_id="tenant-s10",
        kb_id="kb-s10",
        doc_uid="doc-img-s10",
        doc_version=1,
        build_uid="build-img-s10",
    )

    # 2) image.decode@1.0.0 同样拦截 >64M 像素炸弹（413/41302）
    with pytest.raises(CustomException) as decode_bomb_exc:
        handlers["image.decode@1.0.0"](_make_source_ref("bomb.png", bomb_png, "image/png"), {}, {})
    assert decode_bomb_exc.value.status_code == 413
    assert decode_bomb_exc.value.custom_code == 41302

    # 3) 红章 + 歪斜 PNG 经 image.decode@1.0.0 实时回填 has_red_seal=True、skew_angle/needs_deskew，并保持原字节 image_bytes
    base_img = Image.new("RGB", (800, 1000), (255, 255, 255))
    draw = ImageDraw.Draw(base_img)
    for y in range(100, 900, 42):
        draw.rectangle([90, y, 710, y + 10], fill=(25, 25, 25))
    tilted_seal_img = base_img.rotate(4.2, resample=Image.Resampling.BILINEAR, fillcolor=(255, 255, 255))
    seal_draw = ImageDraw.Draw(tilted_seal_img)
    seal_draw.ellipse([520, 700, 660, 840], outline=(215, 25, 25), width=9)
    seal_draw.rectangle([555, 755, 625, 785], fill=(210, 30, 30))
    seal_buf = io.BytesIO()
    tilted_seal_img.save(seal_buf, format="PNG")
    seal_png = seal_buf.getvalue()

    seal_stream = handlers["image.decode@1.0.0"](_make_source_ref("sealed.png", seal_png, "image/png"), {}, {})
    assert len(seal_stream.pages) == 1
    assert seal_stream.pages[0].has_red_seal is True
    assert seal_stream.pages[0].needs_deskew is True
    assert abs(seal_stream.pages[0].skew_angle) >= 0.8
    assert seal_stream.pages[0].image_bytes == seal_png
    assert seal_stream.metrics["red_seal_pages"] == [1]
    assert seal_stream.metrics["needs_deskew"] is True
    assert len(seal_stream.metrics["deskew_pages"]) == 1

    # 4) 多页 TIFF 在 image.decode@1.0.0 中保留每页红章结果，并为每帧产出独立 PNG 字节以隔离 VisionPageCache 缓存键
    tiff_buf = io.BytesIO()
    base_img.copy().save(tiff_buf, format="TIFF", save_all=True, append_images=[tilted_seal_img.copy()])
    tiff_bytes = tiff_buf.getvalue()
    tiff_stream = handlers["image.decode@1.0.0"](_make_source_ref("scan.tiff", tiff_bytes, "image/tiff"), {}, {})
    assert len(tiff_stream.pages) == 2
    assert tiff_stream.pages[0].has_red_seal is False
    assert tiff_stream.pages[1].has_red_seal is True
    frame_bytes = [page.image_bytes for page in tiff_stream.pages]
    assert all(raw is not None and raw.startswith(b"\x89PNG\r\n\x1a\n") for raw in frame_bytes)
    assert all(page.image_mime_type == "image/png" for page in tiff_stream.pages)
    assert frame_bytes[0] != frame_bytes[1]
    assert tiff_stream.metrics["red_seal_pages"] == [2]


def test_live_docx_and_docling_preserve_furniture_layer_and_normalized_bbox() -> None:
    """验证真实 DOCX/Docling 页眉页脚以 ContentLayer.FURNITURE 落入 UnifiedDOM，且 PDF/Docling 非默认 BBox 端到端保留至 ChunkRecord。"""
    handlers = build_ingest_handlers(
        doc_title="stage10-live-e2e",
        tenant_id="tenant-s10",
        kb_id="kb-s10",
        doc_uid="doc-s10-bbox",
        doc_version=1,
        build_uid="build-s10-bbox",
    )

    # 1) 真实 DOCX 经 office.decode -> dom.assemble -> chunk.hybrid：页眉页脚进入 ContentLayer.FURNITURE 且不污染正文切块
    docx_bytes = _build_real_docx_bytes()
    docx_src = _make_source_ref(
        "spec.docx",
        docx_bytes,
        "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
    )
    docx_stream = handlers["office.decode@1.0.0"](docx_src, {}, {})
    assert any("ENTERPRISE HEADER FURNITURE" in blk.text for blk in docx_stream.pages[0].furniture_blocks)

    docx_dom = asyncio.run(handlers["dom.assemble@1.0.0"](docx_stream, {}, {}))
    all_docx_nodes = _collect_all_dom_nodes(docx_dom.root_nodes)
    furn_nodes = [node for node in all_docx_nodes if node.layer == ContentLayer.FURNITURE]
    assert any("ENTERPRISE HEADER FURNITURE" in node.text for node in furn_nodes)
    assert any("CONFIDENTIAL FOOTER FURNITURE" in node.text for node in furn_nodes)

    docx_chunks = asyncio.run(handlers["chunk.hybrid@1.0.0"](docx_dom, {}, {}))
    assert docx_chunks
    assert all("ENTERPRISE HEADER FURNITURE" not in chunk.chunk_text for chunk in docx_chunks)
    assert all("CONFIDENTIAL FOOTER FURNITURE" not in chunk.chunk_text for chunk in docx_chunks)

    # 2) 带真实坐标的 DoclingDocument（DOCX/页眉/正文）经 adapt_docling_document_to_unit_stream -> dom.assemble -> chunk.hybrid 保留 BBox 与 FURNITURE
    docling_doc = DoclingDocument(name="layout.docx")
    docling_doc.add_page(page_no=1, size=Size(width=595.0, height=842.0))
    docling_doc.add_text(
        label=DocItemLabel.PAGE_HEADER,
        text="DOCLING RUNNING HEADER",
        prov=ProvenanceItem(
            page_no=1,
            bbox=BoundingBox(l=60.0, t=20.0, r=420.0, b=48.0, coord_origin=CoordOrigin.TOPLEFT),
            charspan=(0, 22),
        ),
    )
    docling_doc.add_text(
        label=DocItemLabel.TEXT,
        text="Docling positioned paragraph body text.",
        prov=ProvenanceItem(
            page_no=1,
            bbox=BoundingBox(l=72.0, t=120.0, r=500.0, b=180.0, coord_origin=CoordOrigin.TOPLEFT),
            charspan=(0, 39),
        ),
    )
    docling_stream = adapt_docling_document_to_unit_stream(docling_doc, source=docx_src, doc_format=DocumentFormat.DOCX)
    assert len(docling_stream.pages[0].furniture_blocks) == 1
    docling_dom = asyncio.run(handlers["dom.assemble@1.0.0"](docling_stream, {}, {}))
    docling_nodes = _collect_all_dom_nodes(docling_dom.root_nodes)
    docling_furn = [n for n in docling_nodes if n.layer == ContentLayer.FURNITURE]
    assert len(docling_furn) == 1
    assert docling_furn[0].bbox != [0, 0, 1000, 1000]
    assert all(0 <= c <= 1000 for c in docling_furn[0].bbox)
    docling_body = [n for n in docling_nodes if n.layer == ContentLayer.BODY and "Docling positioned paragraph" in n.text]
    assert len(docling_body) == 1
    assert docling_body[0].bbox != [0, 0, 1000, 1000]
    docling_chunks = asyncio.run(handlers["chunk.hybrid@1.0.0"](docling_dom, {}, {}))
    assert docling_chunks
    assert docling_chunks[0].prov_boxes[0]["bbox"] == docling_body[0].bbox
    assert docling_chunks[0].prov_boxes[0]["bbox"] != [0, 0, 1000, 1000]

    # 3) 真实 PPTX（Docling 原生坐标）经 office.decode -> dom.assemble -> chunk.hybrid 保留非默认 [0, 1000] BBox
    pptx_bytes = _build_real_pptx_bytes()
    pptx_src = _make_source_ref(
        "deck.pptx",
        pptx_bytes,
        "application/vnd.openxmlformats-officedocument.presentationml.presentation",
    )
    pptx_stream = handlers["office.decode@1.0.0"](pptx_src, {}, {})
    pptx_dom = asyncio.run(handlers["dom.assemble@1.0.0"](pptx_stream, {}, {}))
    pptx_nodes = [n for n in _collect_all_dom_nodes(pptx_dom.root_nodes) if n.layer == ContentLayer.BODY]
    assert any(n.bbox != [0, 0, 1000, 1000] and all(0 <= c <= 1000 for c in n.bbox) for n in pptx_nodes)
    pptx_chunks = asyncio.run(handlers["chunk.hybrid@1.0.0"](pptx_dom, {}, {}))
    assert pptx_chunks
    assert any(box["bbox"] != [0, 0, 1000, 1000] and all(0 <= c <= 1000 for c in box["bbox"]) for chunk in pptx_chunks for box in chunk.prov_boxes)

    # 4) 真实 PDF（pypdfium2 原生坐标）经 pdf.decode -> dom.assemble -> chunk.hybrid 保留非默认 [0, 1000] BBox
    pdf_bytes = _build_real_pdf_bytes(["Live PyPDFium2 BBox Verification Paragraph"])
    pdf_src = _make_source_ref("bbox_live.pdf", pdf_bytes, "application/pdf")
    pdf_stream = handlers["pdf.decode@1.0.0"](pdf_src, {}, {})
    pdf_dom = asyncio.run(handlers["dom.assemble@1.0.0"](pdf_stream, {}, {}))
    pdf_body_nodes = [n for n in _collect_all_dom_nodes(pdf_dom.root_nodes) if n.layer == ContentLayer.BODY and "PyPDFium2" in n.text]
    assert pdf_body_nodes
    assert pdf_body_nodes[0].bbox != [0, 0, 1000, 1000]
    assert all(0 <= c <= 1000 for c in pdf_body_nodes[0].bbox)
    pdf_chunks = asyncio.run(handlers["chunk.hybrid@1.0.0"](pdf_dom, {}, {}))
    assert pdf_chunks
    assert pdf_chunks[0].prov_boxes[0]["bbox"] == pdf_body_nodes[0].bbox
    assert pdf_chunks[0].prov_boxes[0]["bbox"] != [0, 0, 1000, 1000]
