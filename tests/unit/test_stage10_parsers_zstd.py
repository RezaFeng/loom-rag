# -*- coding: utf-8 -*-
# @Time    : 2026-12-25 11:30:00
# @Author  : yangyuexiong
# @File    : test_stage10_parsers_zstd.py
"""Stage 10 Slice 4 测试：DocPack Zstd Codec 93、xxhash64、office-oxide/calamine/pdfium 原生解码、Pillow L2 探针与成熟格式解码器。"""

from __future__ import annotations

import asyncio
import hashlib
import io
import json
import struct
import zipfile
import zlib
from typing import Any

import pikepdf
import pytest
import xxhash
import zstandard
from PIL import Image, ImageDraw

from app.components.parsing import build_ingest_handlers
from app.core.custom_exception import CustomException
from app.core.enums import ContentLayer
from app.documents.decoders import (
    DocumentFormat,
    decode_document,
    decode_html,
    decode_ofd,
    decode_pdf,
    decode_text_or_markdown,
    extract_pdf_outline,
    extract_pdf_page_text_and_bboxes,
    is_encrypted_ooxml_ole2,
    probe_image_red_seal,
    probe_image_skew_angle,
    render_pdf_page_jpeg_aligned,
    render_pdf_page_png,
    slice_sub_pdf,
)
from app.documents.docpack import (
    ZIP_METHOD_DEFLATE,
    ZIP_METHOD_STORE,
    ZIP_METHOD_ZSTD,
    DocPackRangeReader,
    build_indexed_zip64_docpack,
    zstd_decompress_bounded,
)
from app.documents.precheck import precheck_upload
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
    """使用共享构建器构造含页眉页脚、标题、正文与纵向合并单元格表格的 DOCX。"""
    from tests.fixtures.office_builders import (
        build_docx_bytes,
        docx_paragraph_xml,
        docx_table_xml,
    )

    body_xml = (
        docx_paragraph_xml("Architecture Specification", style="Heading1")
        + docx_paragraph_xml("Native office_oxide conversion into normalized 2D DOM blocks.")
        + docx_table_xml(
            [
                ["Region", "SLO"],
                ["Core", "99.95%"],
                ["Edge", "99.90%"],
            ],
            merges=[(1, 0, 2, 1)],
        )
    )
    return build_docx_bytes(
        body_xml,
        header_text="ENTERPRISE HEADER FURNITURE",
        footer_text="CONFIDENTIAL FOOTER FURNITURE",
    )


def _build_real_pptx_bytes() -> bytes:
    """使用共享构建器构造含多页幻灯片与演讲者备注的 PPTX。"""
    from tests.fixtures.office_builders import build_pptx_bytes

    return build_pptx_bytes(
        [
            ("Slide One Overview", ["Primary slide body content for native extraction."]),
            ("Slide Two Details", ["Second slide engineering metrics."]),
        ],
        notes={0: "PRIVATE_SPEAKER_NOTES_771"},
    )


def _build_real_xlsx_bytes() -> bytes:
    """构造含合并表、普通表与隐藏工作表的 XLSX。"""
    from tests.fixtures.office_builders import build_xlsx_sheets_bytes

    return build_xlsx_sheets_bytes(
        [
            (
                "MergedMetrics",
                [
                    ["Cluster Summary", None],
                    ["Core", 120],
                    [None, 140],
                ],
                [(0, 0, 1, 2), (1, 0, 2, 1)],
            ),
            (
                "FastPlain",
                [["Metric", "Threshold"], ["latency_ms", 150], ["rps", 2000]],
                [],
            ),
            (
                "HiddenAudit",
                [["SecretCol", "InternalFlag"], ["HIDDEN_SHEET_TOKEN_99", "YES"]],
                [],
            ),
        ],
        hidden_sheets=["HiddenAudit"],
    )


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
# 3. Native office-oxide / calamine decoding
# ---------------------------------------------------------------------------


def test_native_format_decode_builds_unified_document_ir() -> None:
    """验证统一原生解码入口将 DOCX/PPTX/HTML/MD/PDF 输出为 document_ir/v1 的 UnifiedDOM。"""
    docx_doc = decode_document("spec.docx", _build_real_docx_bytes(), mime_type="application/vnd.openxmlformats-officedocument.wordprocessingml.document")
    assert docx_doc.schema_version == "document_ir/v1"
    assert docx_doc.doc_format == DocumentFormat.DOCX.value
    assert any(n.kind == "table" and n.table_grid is not None for n in docx_doc.root_nodes)
    assert any(n.layer == ContentLayer.FURNITURE and "ENTERPRISE HEADER FURNITURE" in n.text for n in docx_doc.root_nodes)

    pptx_doc = decode_document("deck.pptx", _build_real_pptx_bytes(), mime_type="application/vnd.openxmlformats-officedocument.presentationml.presentation")
    assert pptx_doc.page_count == 2
    assert "Slide One Overview" in pptx_doc.full_text
    assert "PRIVATE_SPEAKER_NOTES_771" not in pptx_doc.full_text
    assert any(n.layer == ContentLayer.NOTES and "PRIVATE_SPEAKER_NOTES_771" in n.text for n in pptx_doc.root_nodes)

    html_doc = decode_document(
        "page.html",
        b"<html><body><h1>Service Matrix</h1><p>Offline HTML body.</p><table><tr><th>K</th><th>V</th></tr><tr><td>A</td><td>1</td></tr></table></body></html>",
        mime_type="text/html",
    )
    assert any(n.kind == "table" and n.table_grid is not None for n in html_doc.root_nodes)

    md_bytes = b"# Offline Markdown\n\nNative markdown paragraph.\n\n| Name | Value |\n| --- | --- |\n| Alpha | 10 |\n"
    md_doc = decode_document("readme.md", md_bytes, mime_type="text/markdown")
    assert any(n.kind == "heading" and n.title == "Offline Markdown" for n in md_doc.root_nodes)
    assert any(n.kind == "table" and n.table_grid is not None for n in md_doc.root_nodes)
    assert md_doc.pages
    assert "Offline Markdown" in md_doc.pages[0].raw_text

    pdf_doc = decode_document("offline.pdf", _build_real_pdf_bytes(["Native PyPDFium2 Offline Page"]), mime_type="application/pdf")
    assert "Native PyPDFium2 Offline Page" in pdf_doc.pages[0].raw_text
    assert pdf_doc.root_nodes
    assert any(n.bbox != [0, 0, 1000, 1000] and all(0 <= c <= 1000 for c in n.bbox) for n in pdf_doc.root_nodes)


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
    assert any("HIDDEN_3TR_OCR_LAYER_888" in n.text and n.layer == ContentLayer.INVISIBLE for n in decoded_pdf.root_nodes)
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
    """验证 office-oxide/calamine/BS4/markdown-it 与 lxml XXE 拦截等原生格式解码行为。"""
    # 1) XLSX: 合并单元格展开 + 隐藏工作表隔离
    xlsx_doc = decode_document("metrics.xlsx", _build_real_xlsx_bytes())
    assert xlsx_doc.doc_format == DocumentFormat.XLSX.value
    assert xlsx_doc.page_count == 3
    merged_tbl = next(n for n in xlsx_doc.root_nodes if n.kind == "table" and n.page_no == 1)
    assert merged_tbl.table_grid is not None
    merged_rows = merged_tbl.table_grid.to_expanded_rows()
    assert merged_rows[0][:2] == ["Cluster Summary", "Cluster Summary"]
    assert merged_rows[1][0] == "Core"
    assert merged_rows[2][0] == "Core"
    assert "latency_ms" in xlsx_doc.pages[1].raw_text
    assert "HIDDEN_SHEET_TOKEN_99" not in xlsx_doc.full_text
    assert any("HIDDEN_SHEET_TOKEN_99" in n.text and n.layer == ContentLayer.INVISIBLE for n in xlsx_doc.root_nodes)

    # 2) XLS via office-oxide（BIFF8）
    from tests.fixtures.office_builders import build_legacy_xls_bytes

    xls_doc = decode_document("legacy.xls", build_legacy_xls_bytes())
    assert xls_doc.doc_format == DocumentFormat.XLS.value
    assert xls_doc.page_count == 1
    assert "子系统名称" in xls_doc.full_text
    assert "缓存网关" in xls_doc.full_text
    assert "120" in xls_doc.full_text
    assert "4500" in xls_doc.full_text

    # 3) XLSB via python-calamine（BIFF12）
    from tests.fixtures.office_builders import build_xlsb_bytes

    xlsb_doc = decode_document("legacy.xlsb", build_xlsb_bytes())
    assert xlsb_doc.doc_format == DocumentFormat.XLSB.value
    assert xlsb_doc.page_count == 1
    assert "索引引擎" in xlsb_doc.full_text

    # 4) DOCX: office-oxide 页眉页脚 -> FURNITURE，正文表格 -> TableGrid
    docx_doc = decode_document("spec.docx", _build_real_docx_bytes())
    assert "Architecture Specification" in docx_doc.full_text
    assert any(n.layer == ContentLayer.FURNITURE and "ENTERPRISE HEADER FURNITURE" in n.text for n in docx_doc.root_nodes)
    assert any(n.kind == "table" and n.table_grid is not None for n in docx_doc.root_nodes)

    # 5) PPTX: office-oxide 幻灯片 + 演讲者备注 -> NOTES（永不进入 full_text）
    pptx_doc = decode_document("deck.pptx", _build_real_pptx_bytes())
    assert pptx_doc.page_count == 2
    assert "Slide One Overview" in pptx_doc.full_text
    assert "PRIVATE_SPEAKER_NOTES_771" not in pptx_doc.full_text
    assert any(n.layer == ContentLayer.NOTES and "PRIVATE_SPEAKER_NOTES_771" in n.text for n in pptx_doc.root_nodes)

    # 6) Encrypted OOXML OLE2 容器探测
    from tests.fixtures.office_builders import build_ole2_compound

    enc_ole2 = build_ole2_compound({"EncryptionInfo": b"\x04\x00\x04\x00<enc/>", "EncryptedPackage": b"\x00" * 64})
    assert is_encrypted_ooxml_ole2(enc_ole2) is True

    # 7) HTML via BeautifulSoup("lxml") with script stripping & rowspan/colspan
    html_raw = (
        b"<html><body><script>var x = 1;</script><h1>Matrix</h1>"
        b'<table><tr><th colspan="2">Group</th></tr><tr><td rowspan="2">A</td><td>1</td></tr><tr><td>2</td></tr></table>'
        b"</body></html>"
    )
    html_doc = decode_html(html_raw)
    assert "var x" not in html_doc.full_text
    html_tbl = next(n for n in html_doc.root_nodes if n.kind == "table")
    assert html_tbl.table_grid is not None
    assert html_tbl.table_grid.to_expanded_rows() == [["Group", "Group"], ["A", "1"], ["A", "2"]]

    # 8) Markdown via markdown-it-py
    md_doc = decode_text_or_markdown(b"# MD Heading\n\n| K | V |\n| --- | --- |\n| x | 9 |\n", DocumentFormat.MARKDOWN)
    assert any(n.kind == "heading" and n.title == "MD Heading" for n in md_doc.root_nodes)
    md_tbl = next(n for n in md_doc.root_nodes if n.kind == "table")
    assert md_tbl.table_grid is not None
    assert md_tbl.table_grid.to_expanded_rows() == [["K", "V"], ["x", "9"]]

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


def test_live_office_pdf_preserve_furniture_notes_and_bbox_to_chunks() -> None:
    """验证真实 DOCX/PPTX 页眉页脚/备注层隔离及 PDF/DOCX/PPTX 经算子链入库切块保留出处。"""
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
    assert any(n.layer == ContentLayer.FURNITURE and "ENTERPRISE HEADER FURNITURE" in n.text for n in docx_stream.root_nodes)

    docx_dom = asyncio.run(handlers["dom.assemble@1.0.0"](docx_stream, {}, {}))
    all_docx_nodes = _collect_all_dom_nodes(docx_dom.root_nodes)
    furn_nodes = [node for node in all_docx_nodes if node.layer == ContentLayer.FURNITURE]
    assert any("ENTERPRISE HEADER FURNITURE" in node.text for node in furn_nodes)
    assert any("CONFIDENTIAL FOOTER FURNITURE" in node.text for node in furn_nodes)

    docx_chunks = asyncio.run(handlers["chunk.hybrid@1.0.0"](docx_dom, {}, {}))
    assert docx_chunks
    assert all("ENTERPRISE HEADER FURNITURE" not in chunk.chunk_text for chunk in docx_chunks)
    assert all("CONFIDENTIAL FOOTER FURNITURE" not in chunk.chunk_text for chunk in docx_chunks)

    # 2) 真实 PPTX 经 office.decode -> dom.assemble -> chunk.hybrid：备注隔离在 NOTES 层
    pptx_bytes = _build_real_pptx_bytes()
    pptx_src = _make_source_ref(
        "deck.pptx",
        pptx_bytes,
        "application/vnd.openxmlformats-officedocument.presentationml.presentation",
    )
    pptx_stream = handlers["office.decode@1.0.0"](pptx_src, {}, {})
    pptx_dom = asyncio.run(handlers["dom.assemble@1.0.0"](pptx_stream, {}, {}))
    pptx_nodes = _collect_all_dom_nodes(pptx_dom.root_nodes)
    assert any(n.layer == ContentLayer.NOTES and "PRIVATE_SPEAKER_NOTES_771" in n.text for n in pptx_nodes)
    pptx_chunks = asyncio.run(handlers["chunk.hybrid@1.0.0"](pptx_dom, {}, {}))
    assert pptx_chunks
    assert all("PRIVATE_SPEAKER_NOTES_771" not in chunk.chunk_text for chunk in pptx_chunks)

    # 3) 真实 PDF（pypdfium2 原生坐标）经 pdf.decode -> dom.assemble -> chunk.hybrid 保留非默认 [0, 1000] BBox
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
