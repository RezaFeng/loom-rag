# -*- coding: utf-8 -*-
# @Time    : 2026-12-27 01:45:00
# @Author  : yangyuexiong
# @File    : test_pr10_format_matrix.py
"""PR10 复杂文档格式矩阵、视觉降级与预算、跨页续表/13行合并、双轨 Parquet/DuckDB 与安全预算单元测试（PR10-AC01..AC09）。"""

from __future__ import annotations

import asyncio
import hashlib
import io
import struct
import zipfile
from pathlib import Path
from typing import Any

import duckdb
import pikepdf
import pytest
from PIL import Image

from app.components.builtin import ensure_builtin_operators_registered
from app.components.parsing import build_ingest_handlers
from app.core.custom_exception import CustomException
from app.core.enums import BBoxPrecision, ContentLayer, VisionProviderKind
from app.documents.chunker import chunk_unified_dom
from app.documents.decoders import (
    BoundedZipReader,
    DocumentFormat,
    decode_csv,
    decode_document,
    decode_html,
    decode_ofd,
    decode_pdf,
    decode_text_or_markdown,
    is_encrypted_ooxml_ole2,
    resolve_decoder_provenance,
    sample_pdf_pages,
    validate_zip_archive_bounded,
)
from app.documents.precheck import precheck_upload, precheck_upload_file
from app.documents.table_span import compile_logical_table, partition_table_rows_safecut
from app.documents.table_store import (
    MAX_IN_FILTER_VALUES,
    MAX_QUERY_AGGREGATIONS,
    MAX_QUERY_FILTERS,
    MAX_QUERY_GROUP_BY,
    PARQUET_MAGIC,
    build_structured_table_from_rows,
    create_locked_duckdb_sandbox,
    deserialize_parquet_arrow_table,
    execute_arrow_table_query,
    execute_table_query,
    extract_structured_tables,
    serialize_columnar_table,
    validate_readonly_duckdb_sql,
)
from app.documents.window_runner import VisionResolvedPage, WindowBudgetConfig, WindowedPassRunner, _grid_from_rows
from app.integrations.vision_spi import (
    MinerUProvider,
    PaddleOCRProvider,
    QwenVlmFallbackProvider,
    VisionProviderError,
    VisionProviderRegistry,
    VisionRoutingState,
)
from app.pipelines.compiler import compile_pipeline
from app.pipelines.contracts import DocumentPage, DOMNode, SourceRef, UnifiedDOM
from app.pipelines.executor import execute_pipeline
from app.pipelines.templates import DEFAULT_PDF_INGEST_PIPELINE
from tests.fakes import (
    FakeMineruClient,
    decode_paddle_payload_page_count,
    paddle_block,
    paddle_layout_response,
)

# ---------------------------------------------------------------------------
# 真实多格式样本构造器（零伪造内容）
# ---------------------------------------------------------------------------


def _make_png_bytes(width: int = 32, height: int = 24, color: tuple[int, int, int] = (240, 240, 240)) -> bytes:
    buf = io.BytesIO()
    Image.new("RGB", (width, height), color).save(buf, format="PNG")
    return buf.getvalue()


def _make_jpeg_bytes(width: int = 32, height: int = 24) -> bytes:
    buf = io.BytesIO()
    Image.new("RGB", (width, height), (200, 210, 220)).save(buf, format="JPEG")
    return buf.getvalue()


def _make_tiff_bytes(page_count: int = 3) -> bytes:
    frames = [Image.new("RGB", (32, 24), (20 * idx, 100, 180)) for idx in range(1, page_count + 1)]
    buf = io.BytesIO()
    if len(frames) == 1:
        frames[0].save(buf, format="TIFF")
    else:
        frames[0].save(buf, format="TIFF", save_all=True, append_images=frames[1:])
    return buf.getvalue()


def _make_pdf_bytes(page_texts: list[str | None], *, encrypt_password: str | None = None) -> bytes:
    """用 pikepdf 生成真实多页 PDF（None 表示纯扫描空白页，字符串表示数字文本页）。"""
    pdf = pikepdf.new()
    for text in page_texts:
        page = pdf.add_blank_page(page_size=(595, 842))
        if text is not None:
            font = pikepdf.Dictionary(Type=pikepdf.Name("/Font"), Subtype=pikepdf.Name("/Type1"), BaseFont=pikepdf.Name("/Helvetica"))
            page.Resources = pikepdf.Dictionary(Font=pikepdf.Dictionary(F1=pdf.make_indirect(font)))
            safe = text.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")
            stream = f"BT /F1 12 Tf 72 720 Td ({safe}) Tj ET".encode("latin-1", errors="ignore")
            page.Contents = pdf.make_stream(stream)
    buf = io.BytesIO()
    if encrypt_password:
        pdf.save(buf, encryption=pikepdf.Encryption(owner=encrypt_password, user=encrypt_password, R=4))
    else:
        pdf.save(buf)
    return buf.getvalue()


def _make_docx_bytes() -> bytes:
    from tests.fixtures.office_builders import (
        build_docx_bytes,
        docx_paragraph_xml,
        docx_table_xml,
    )

    body_xml = (
        docx_paragraph_xml("1 核心设备运维总则", style="Heading1")
        + docx_paragraph_xml("本规程适用于 220kV 核心装置运行维护与故障处置。")
        + docx_table_xml(
            [
                ["设备编号", "额定电压", "状态"],
                ["TX-001", "220kV", "运行"],
                ["TX-002", "110kV", "备用"],
            ],
        )
    )
    return build_docx_bytes(body_xml)


def _make_xlsx_bytes() -> bytes:
    from tests.fixtures.office_builders import build_xlsx_sheets_bytes

    return build_xlsx_sheets_bytes(
        [
            ("设备台账", [["设备编号", "额定容量", "损耗"], ["TX-101", "180MVA", "12.5kW"], ["TX-102", "240MVA", "15.2kW"]], []),
            ("试验记录", [["项目", "测试值"], ["绝缘电阻", "5000MΩ"]], []),
        ],
    )


def _make_pptx_bytes() -> bytes:
    from tests.fixtures.office_builders import build_pptx_bytes

    return build_pptx_bytes(
        [
            ("季度安全通报", ["第一页核心结论：生产系统零故障。"]),
            ("整改计划", ["第二页整改项：完善参数定值复核。"]),
        ],
        notes={0: "演讲者备注：强调操作票核验。"},
    )


def _make_ofd_with_signature_bytes() -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(
            "OFD.xml",
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<ofd:OFD xmlns:ofd="http://www.ofdspec.org/2016" Version="1.1">'
            "<ofd:DocBody><ofd:DocRoot>Doc_0/Document.xml</ofd:DocRoot>"
            "<ofd:Signatures>Doc_0/Signs/Signatures.xml</ofd:Signatures>"
            "</ofd:DocBody></ofd:OFD>",
        )
        zf.writestr(
            "Doc_0/Document.xml",
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<ofd:Document xmlns:ofd="http://www.ofdspec.org/2016">'
            '<ofd:Pages><ofd:Page ID="1" BaseLoc="Pages/Page_0/Content.xml"/>'
            '<ofd:Page ID="2" BaseLoc="Pages/Page_1/Content.xml"/></ofd:Pages>'
            "</ofd:Document>",
        )
        zf.writestr(
            "Doc_0/Pages/Page_0/Content.xml",
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<ofd:Page xmlns:ofd="http://www.ofdspec.org/2016">'
            "<ofd:Content><ofd:Layer><ofd:TextObject>"
            "<ofd:TextCode>红头文件：关于加强安全生产管理的通知</ofd:TextCode>"
            "</ofd:TextObject></ofd:Layer></ofd:Content></ofd:Page>",
        )
        zf.writestr(
            "Doc_0/Pages/Page_1/Content.xml",
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<ofd:Page xmlns:ofd="http://www.ofdspec.org/2016">'
            "<ofd:Content><ofd:Layer><ofd:TextObject>"
            "<ofd:TextCode>第二页正文：严格执行两票三制。</ofd:TextCode>"
            "</ofd:TextObject></ofd:Layer></ofd:Content></ofd:Page>",
        )
        zf.writestr(
            "Doc_0/Signs/Signatures.xml",
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<ofd:Signatures xmlns:ofd="http://www.ofdspec.org/2016">'
            '<ofd:Signature ID="s001" Type="Seal" BaseLoc="Sign_0/Signature.xml"/>'
            "</ofd:Signatures>",
        )
        zf.writestr(
            "Doc_0/Signs/Sign_0/Signature.xml",
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<ofd:Signature xmlns:ofd="http://www.ofdspec.org/2016">'
            "<ofd:SignedInfo>"
            '<ofd:Provider ProviderName="NationalGridCA" Version="2.3.1" Company="StateGrid"/>'
            "<ofd:SignatureMethod>1.2.156.10197.1.501</ofd:SignatureMethod>"
            "<ofd:SignatureDateTime>2026-12-27T01:00:00Z</ofd:SignatureDateTime>"
            "<ofd:Seal><ofd:BaseLoc>Seal.esl</ofd:BaseLoc></ofd:Seal>"
            '<ofd:StampAnnot ID="st1" PageRef="1" Boundary="120 200 42 42"/>'
            "</ofd:SignedInfo>"
            "<ofd:SignedValue>Doc_0/Signs/Sign_0/SignedValue.dat</ofd:SignedValue>"
            "</ofd:Signature>",
        )
    return buf.getvalue()


# ---------------------------------------------------------------------------
# PR10-AC01: 扫描/混合 PDF + PNG/JPEG/单多页 TIFF + 视觉组合 + 精度防伪造
# ---------------------------------------------------------------------------


def test_pr10_ac01_vision_spi_combinations_and_no_fake_cell_bboxes() -> None:
    """PR10-AC01: 验证双接/单接/VLM 兜底组合、数字页直提零视觉调用及低精度绝不伪造单元格坐标。"""

    async def _run() -> None:
        calls: list[tuple[str, int]] = []

        def _paddle_transport(payload: dict[str, Any]) -> dict[str, Any]:
            assert payload["visualize"] is False
            assert payload["restructurePages"] is False
            page_count = decode_paddle_payload_page_count(payload)
            # 混合 PDF 中仅第 2 页为扫描页，子 PDF 微批应恰好切出 1 页
            assert page_count == 1
            calls.append(("paddleocr", 2))
            return paddle_layout_response(
                [[paddle_block("text", "PaddleOCR 第2页正文", [40, 60, 960, 220])]],
            )

        def _mineru_blocks(call_idx: int, _img: Image.Image) -> list[dict[str, Any]]:
            calls.append(("mineru", call_idx))
            return [
                {
                    "type": "text",
                    "bbox": [0.1, 0.1, 0.9, 0.2],
                    "angle": 0,
                    "content": f"MinerU 第{call_idx}页版面正文",
                },
            ]

        def _vlm_transport(payload: dict[str, Any]) -> dict[str, Any]:
            calls.append(("qwen_vlm", 1))
            # 单图元素级 VLM 仅返回文本，绝不产出伪造表格或单元格坐标
            return {
                "choices": [
                    {
                        "message": {
                            "content": "QwenVLM 第1页兜底识别",
                        },
                    },
                ],
            }

        # 1. 双接（PaddleOCR + MinerU）+ 混合 PDF：第 1 页数字直提（0 视觉调用），第 2 页扫描走 PaddleOCR /layout-parsing
        mixed_pdf = _make_pdf_bytes(["Digital page 1 native content for direct extraction.", None])
        dual_registry = VisionProviderRegistry(
            providers=[
                PaddleOCRProvider(transport=_paddle_transport),
                MinerUProvider(mineru_client=FakeMineruClient(_mineru_blocks)),
            ],
        )
        assert dual_registry.state == VisionRoutingState.SINGLE_OCR  # 无 VLM 时的双 OCR 注册
        ensure_builtin_operators_registered()
        compiled = compile_pipeline(DEFAULT_PDF_INGEST_PIPELINE)
        handlers = build_ingest_handlers(
            doc_title="mixed.pdf",
            tenant_id="t1",
            kb_id="kb1",
            doc_uid="doc-ac01-mixed",
            doc_version=1,
            build_uid="b1",
            vision_registry=dual_registry,
        )
        source = SourceRef(
            filename="mixed.pdf",
            mime_type="application/pdf",
            sha256="a" * 64,
            size_bytes=len(mixed_pdf),
            raw_bytes=mixed_pdf,
            object_key="raw/mixed.pdf",
        )
        bundle, _ = await execute_pipeline(compiled=compiled, initial_input=source, handlers=handlers, context={})
        dom = bundle["dom"]
        assert calls == [("paddleocr", 2)], f"数字页第 1 页不得触发视觉调用，实际调用={calls}"
        probes_by_page = {p.page_no: p for p in dom.page_probes}
        assert probes_by_page[1].vision_provider == "native"
        assert probes_by_page[2].vision_provider == "paddleocr"
        assert probes_by_page[2].bbox_precision == BBoxPrecision.EXACT_ELEMENT.value

        # 2. VLM 兜底 + 多页 TIFF（3 页）+ PNG + JPEG：保留页序/提供方/精度，且绝不伪造单元格坐标
        calls.clear()
        vlm_registry = VisionProviderRegistry(providers=[QwenVlmFallbackProvider(transport=_vlm_transport)])
        for fname, raw_img, mime, expected_pages in (
            ("single.png", _make_png_bytes(), "image/png", 1),
            ("photo.jpg", _make_jpeg_bytes(), "image/jpeg", 1),
            ("one.tif", _make_tiff_bytes(1), "image/tiff", 1),
            ("multi.tif", _make_tiff_bytes(3), "image/tiff", 3),
        ):
            decoded = decode_document(fname, raw_img, mime_type=mime)
            assert decoded.page_count == expected_pages
            assert [p.page_no for p in decoded.pages] == list(range(1, expected_pages + 1))

        # 对 3 页 TIFF 执行 VLM 兜底解析，校验防幻觉铁笼（PAGE_ANCHOR、无伪造单元格坐标）
        tiff_3p = _make_tiff_bytes(3)
        for pno in (1, 2, 3):
            res = await vlm_registry.parse_page_with_fallback(tiff_3p, page_no=pno, mime_type="image/tiff", use_cache=False)
            assert res.provider_kind == VisionProviderKind.QWEN_VLM
            assert res.bbox_precision == BBoxPrecision.PAGE_ANCHOR
            assert res.table_blocks() == []
            assert all(blk.bbox is None for blk in res.blocks)

        # 3. 单接 MinerU 返回真实块级归一化 bbox 与 EXACT_ELEMENT 精度
        calls.clear()
        mineru_only = VisionProviderRegistry(providers=[MinerUProvider(mineru_client=FakeMineruClient(_mineru_blocks))])
        m_res = await mineru_only.parse_page_with_fallback(_make_png_bytes(), page_no=1, mime_type="image/png", use_cache=False)
        assert m_res.provider_kind == VisionProviderKind.MINERU
        assert m_res.bbox_precision == BBoxPrecision.EXACT_ELEMENT
        assert m_res.blocks[0].bbox == [100, 100, 900, 200]
        assert "MinerU 第1页版面正文" in m_res.plain_text()

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# PR10-AC02: Office 现代/传统格式工具版本出处与 OFD 签章追溯
# ---------------------------------------------------------------------------


def test_pr10_ac02_office_formats_ofd_signatures_and_honest_failure() -> None:
    """PR10-AC02: 验证 DOCX/XLSX/PPTX/OFD 真实解码、工具版本出处、签章元数据及损坏旧格式诚实报错。"""
    d_docx = decode_document("spec.docx", _make_docx_bytes())
    assert d_docx.doc_format == DocumentFormat.DOCX
    assert "220kV 核心装置" in d_docx.full_text
    assert d_docx.decoder_tool
    assert d_docx.decoder_version

    d_xlsx = decode_document("ledger.xlsx", _make_xlsx_bytes())
    assert d_xlsx.doc_format == DocumentFormat.XLSX
    assert d_xlsx.page_count == 2
    assert "设备台账" in d_xlsx.pages[0].raw_text
    assert "试验记录" in d_xlsx.pages[1].raw_text
    assert d_xlsx.decoder_tool
    assert d_xlsx.decoder_version

    d_pptx = decode_document("brief.pptx", _make_pptx_bytes())
    assert d_pptx.doc_format == DocumentFormat.PPTX
    assert d_pptx.page_count == 2
    assert "季度安全通报" in d_pptx.pages[0].raw_text
    assert any(n.layer == ContentLayer.NOTES and "演讲者备注" in n.text for n in d_pptx.root_nodes)
    assert "整改计划" in d_pptx.pages[1].raw_text

    d_ofd = decode_ofd(_make_ofd_with_signature_bytes())
    assert d_ofd.doc_format == DocumentFormat.OFD
    assert d_ofd.page_count == 2
    assert d_ofd.has_signatures is True
    assert len(d_ofd.signature_metadata) == 1
    sig = d_ofd.signature_metadata[0]
    assert sig["signature_id"] == "s001"
    assert sig["provider_name"] == "NationalGridCA"
    assert sig["provider_version"] == "2.3.1"
    assert sig["seal_page_ref"] == "1"
    assert sig["seal_boundary"] == "120 200 42 42"

    # .xlsb 工具版本出处（python-calamine 单轨）与损坏容器诚实报错
    from tests.fixtures.office_builders import build_xlsb_bytes

    xlsb_tool, xlsb_ver = resolve_decoder_provenance(DocumentFormat.XLSB)
    assert xlsb_tool == "python-calamine"
    assert xlsb_ver
    d_xlsb = decode_document("sample.xlsb", build_xlsb_bytes())
    assert d_xlsb.doc_format == DocumentFormat.XLSB
    assert d_xlsb.decoder_tool == "python-calamine"
    assert d_xlsb.decoder_version
    empty_xlsb_buf = io.BytesIO()
    with zipfile.ZipFile(empty_xlsb_buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("xl/workbook.bin", b"\x00\x01\x02")
    with pytest.raises(CustomException) as exc_corrupt_xlsb:
        decode_document("sample.xlsb", empty_xlsb_buf.getvalue())
    assert exc_corrupt_xlsb.value.custom_code == 42204
    with pytest.raises(CustomException) as exc_bad_xlsb:
        precheck_upload(
            b"PK\x03\x04corrupt-xlsb-payload",
            "application/vnd.ms-excel.sheet.binary.macroenabled.12",
            10 * 1024 * 1024,
            vision_providers=[],
            filename="broken.xlsb",
        )
    assert exc_bad_xlsb.value.status_code == 422
    assert exc_bad_xlsb.value.custom_code == 42204

    # 损坏的传统 .doc / .xls / .ppt 必须显式报错（绝不编造内容）
    corrupt_ole2 = b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1" + b"\x00" * 128
    for legacy_name in ("broken.doc", "broken.xls", "broken.ppt"):
        with pytest.raises((ValueError, CustomException)):
            decode_document(legacy_name, corrupt_ole2)


# ---------------------------------------------------------------------------
# PR10-AC03: HTML / CSV / TXT / Markdown 编码与普通字符 ^ 原样保留
# ---------------------------------------------------------------------------


def test_pr10_ac03_html_csv_txt_md_encoding_and_literal_caret_preserved() -> None:
    """PR10-AC03: 验证 UTF-8/GB18030 解码、标题与列对应，以及普通字符 ^（含独立单元格 ^）原样保留。"""
    # 1. HTML（GB18030 编码 + 独立单元格 ^ + 真实 rowspan）
    html_src = (
        "<html><body><h1>运算符号说明</h1>"
        "<table><tr><th>类别</th><th>符号</th><th>含义</th></tr>"
        "<tr><td rowspan='2'>位运算</td><td>^</td><td>按位异或 XOR (2^10=1024)</td></tr>"
        "<tr><td>&amp;</td><td>按位与 AND</td></tr>"
        "</table></body></html>"
    )
    d_html = decode_html(html_src.encode("gb18030"))
    assert "运算符号说明" in d_html.full_text
    source_html = SourceRef("ops.html", "text/html", "b" * 64, len(html_src), html_src.encode("gb18030"), "raw/ops.html")
    dom_html, _ = WindowedPassRunner().run_sync(d_html, source=source_html, doc_title="ops.html")
    chunks_html = chunk_unified_dom(dom_html, tenant_id="t1", kb_id="kb1", doc_uid="d-html", doc_version=1, build_uid="b1")
    combined_html = "\n".join(c.raw_text for c in chunks_html)
    assert "| 位运算 | ^ | 按位异或 XOR (2^10=1024) |" in combined_html
    assert "| 位运算 | & | 按位与 AND |" in combined_html

    # 2. CSV（GB18030 编码 + 独立单元格 ^）
    csv_src = "运算符,符号,示例\n异或,^,a^b\n乘方,^,2^8\n"
    d_csv = decode_csv(csv_src.encode("gb18030"))
    source_csv = SourceRef("ops.csv", "text/csv", "c" * 64, len(csv_src), csv_src.encode("gb18030"), "raw/ops.csv")
    dom_csv, _ = WindowedPassRunner().run_sync(d_csv, source=source_csv, doc_title="ops.csv")
    chunks_csv = chunk_unified_dom(dom_csv, tenant_id="t1", kb_id="kb1", doc_uid="d-csv", doc_version=1, build_uid="b1")
    combined_csv = "\n".join(c.raw_text for c in chunks_csv)
    assert "| 异或 | ^ | a^b |" in combined_csv
    assert "| 乘方 | ^ | 2^8 |" in combined_csv

    # 3. Markdown（独立单元格 ^ 与行内 ^）
    md_src = "# 正则与位运算\n\n锚点符号 `^` 表示行首。\n\n| 名称 | 字符 | 说明 |\n| --- | --- | --- |\n| 异或 | ^ | 按位异或 |\n| 脱字号 | ^ | 匹配行首 |\n"
    d_md = decode_text_or_markdown(md_src.encode("utf-8"), DocumentFormat.MARKDOWN)
    source_md = SourceRef("ops.md", "text/markdown", "d" * 64, len(md_src), md_src.encode("utf-8"), "raw/ops.md")
    dom_md, _ = WindowedPassRunner().run_sync(d_md, source=source_md, doc_title="ops.md")
    chunks_md = chunk_unified_dom(dom_md, tenant_id="t1", kb_id="kb1", doc_uid="d-md", doc_version=1, build_uid="b1")
    combined_md = "\n".join(c.raw_text for c in chunks_md)
    assert "| 异或 | ^ | 按位异或 |" in combined_md
    assert "| 脱字号 | ^ | 匹配行首 |" in combined_md

    # 4. TXT（GB18030 + ^）
    txt_src = "纯文本测试：表达式 x^2 + y^2 = r^2，独立符号 ^ 保持原样。"
    d_txt = decode_text_or_markdown(txt_src.encode("gb18030"), DocumentFormat.TEXT)
    assert "x^2 + y^2 = r^2" in d_txt.full_text
    assert "独立符号 ^ 保持原样" in d_txt.full_text


# ---------------------------------------------------------------------------
# PR10-AC04: 无视觉 422、零预算零调用、窗口中断严格拦截 vs allow_partial 降级
# ---------------------------------------------------------------------------


def test_pr10_ac04_vision_budget_zero_and_mid_window_outage_strict_vs_partial() -> None:
    """PR10-AC04: 验证纯扫描 422、视觉预算=0 保证零调用、中断严格阻断与 allow_partial 显式缺页告警。"""
    # 1. 纯扫描 PDF 无视觉 -> 同步预检 422/42201
    pure_scan_pdf = _make_pdf_bytes([None, None])
    with pytest.raises(CustomException) as exc_pure:
        precheck_upload(pure_scan_pdf, "application/pdf", 10 * 1024 * 1024, vision_providers=[], filename="scan.pdf")
    assert exc_pure.value.status_code == 422
    assert exc_pure.value.custom_code == 42201

    async def _run() -> None:
        mixed_pdf = _make_pdf_bytes(
            [
                "Digital page 1 valid regulatory content.",
                None,  # 第 2 页扫描页
                "Digital page 3 valid appendix content.",
                None,  # 第 4 页扫描页
            ],
        )
        source = SourceRef("mixed4.pdf", "application/pdf", "e" * 64, len(mixed_pdf), mixed_pdf, "raw/mixed4.pdf")
        ensure_builtin_operators_registered()
        compiled = compile_pipeline(DEFAULT_PDF_INGEST_PIPELINE)

        # 2. 视觉预算 = 0 -> 保证 0 次视觉提供方调用！
        invoke_count = 0

        async def _counting_resolver(page_no: int, _b: bytes, _m: str) -> VisionResolvedPage:
            nonlocal invoke_count
            invoke_count += 1
            return VisionResolvedPage(page_no=page_no, text=f"OCR {page_no}")

        # 2a. 严格模式（allow_partial=False）阻断发布
        strict_handlers = build_ingest_handlers(
            doc_title="mixed4.pdf",
            tenant_id="t1",
            kb_id="kb1",
            doc_uid="d-budget0-strict",
            doc_version=1,
            build_uid="b1",
            vision_policy="strict",
            vision_resolver=_counting_resolver,
        )
        with pytest.raises(CustomException) as exc_strict_zero:
            await execute_pipeline(
                compiled=compiled,
                initial_input=source,
                handlers=strict_handlers,
                context={"vision_policy": "strict", "max_vision_pages": 0},
            )
        assert exc_strict_zero.value.status_code == 422
        assert exc_strict_zero.value.custom_code == 42205
        assert invoke_count == 0, "视觉预算为 0 时必须保证 0 次提供方调用"

        # 2b. allow_partial=True 放行数字页并标出缺页告警，且仍保证 0 次调用
        partial_handlers = build_ingest_handlers(
            doc_title="mixed4.pdf",
            tenant_id="t1",
            kb_id="kb1",
            doc_uid="d-budget0-partial",
            doc_version=1,
            build_uid="b2",
            vision_policy="allow_partial",
            vision_resolver=_counting_resolver,
        )
        bundle_p, _ = await execute_pipeline(
            compiled=compiled,
            initial_input=source,
            handlers=partial_handlers,
            context={"vision_policy": "allow_partial", "max_vision_pages": 0},
        )
        assert invoke_count == 0
        dom_p = bundle_p["dom"]
        assert any(w.get("code") == "PARTIAL_VISION_SKIPPED" and w.get("reason") == "vision_budget_exhausted" for w in dom_p.warnings)
        assert any(w.get("code") == "VISION_SKIP_PAGE" and w.get("page_no") == 2 for w in dom_p.warnings)
        assert any(w.get("code") == "VISION_SKIP_PAGE" and w.get("page_no") == 4 for w in dom_p.warnings)

        # 3. 窗口中途视觉服务中断（第 2 页成功，第 4 页抛 VisionProviderError）
        async def _flaky_resolver(page_no: int, _b: bytes, _m: str) -> VisionResolvedPage:
            if page_no == 4:
                raise VisionProviderError("vision backend 503 outage mid-window")
            return VisionResolvedPage(
                page_no=page_no,
                text=f"第{page_no}页视觉成功识别内容",
                bbox_precision=BBoxPrecision.EXACT_ELEMENT,
                provider_kind="paddleocr",
            )

        # 3a. 严格模式阻断缺页发布
        outage_strict_handlers = build_ingest_handlers(
            doc_title="mixed4.pdf",
            tenant_id="t1",
            kb_id="kb1",
            doc_uid="d-outage-strict",
            doc_version=1,
            build_uid="b3",
            vision_policy="strict",
            vision_resolver=_flaky_resolver,
        )
        with pytest.raises(CustomException) as exc_outage:
            await execute_pipeline(
                compiled=compiled,
                initial_input=source,
                handlers=outage_strict_handlers,
                context={"vision_policy": "strict"},
            )
        assert exc_outage.value.status_code == 502
        assert exc_outage.value.custom_code == 50201

        # 3b. allow_partial 放行第 1/2/3 页并明确标出第 4 页中断缺页
        outage_partial_handlers = build_ingest_handlers(
            doc_title="mixed4.pdf",
            tenant_id="t1",
            kb_id="kb1",
            doc_uid="d-outage-partial",
            doc_version=1,
            build_uid="b4",
            vision_policy="allow_partial",
            vision_resolver=_flaky_resolver,
        )
        bundle_op, _ = await execute_pipeline(
            compiled=compiled,
            initial_input=source,
            handlers=outage_partial_handlers,
            context={"vision_policy": "allow_partial"},
        )
        dom_op = bundle_op["dom"]
        assert any(w.get("code") == "VISION_OUTAGE_PAGE_SKIPPED" and w.get("page_no") == 4 for w in dom_op.warnings)
        assert any(w.get("code") == "VISION_SKIP_PAGE" and w.get("page_no") == 4 for w in dom_op.warnings)
        joined_chunks = "\n".join(c.raw_text for c in bundle_op["chunks"])
        assert "第2页视觉成功识别内容" in joined_chunks
        assert "Digital page 3 valid appendix content." in joined_chunks

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# PR10-AC05: 第 32->33 页跨窗口续表 + 13 行 rowspan 合并组无重行漏行
# ---------------------------------------------------------------------------


def test_pr10_ac05_cross_window_32_33_continuation_and_13_row_rowspan_safecut() -> None:
    """PR10-AC05: 验证 32->33 页跨窗续表与 13 行 rowspan 合并组保留表头、合并范围、顺序与原页坐标，零重行漏行。"""
    pages: list[DocumentPage] = []
    raw_nodes: list[DOMNode] = []
    for pno in range(1, 32):
        txt = f"第 {pno} 页正文：系统运行规范第 {pno} 条。"
        pages.append(DocumentPage(page_no=pno, raw_text=txt, is_scan_page=False, visible_char_count=len(txt)))

    # 第 32 页（窗口 0 末页）：表头 + 13 行 rowspan 合并组的前 7 行（row 1..7）
    p32_rows = [["保护分组", "定值项", "整定值"]]
    for idx in range(1, 8):
        if idx == 1:
            p32_rows.append(["差动保护组A", f"定值项-{idx:02d}", f"{idx * 10}ms"])
        else:
            p32_rows.append(["^", f"定值项-{idx:02d}", f"{idx * 10}ms"])
    p32_grid = _grid_from_rows(p32_rows, page_no=32, explicit_vmerge_only=False)
    assert p32_grid is not None

    pages.append(DocumentPage(page_no=32, raw_text="附表A 继保定值跨页明细", is_scan_page=False, visible_char_count=30))
    raw_nodes.extend(
        [
            DOMNode(
                node_id="raw-h32",
                parent_id=None,
                kind="heading",
                title="附表A 继保定值跨页明细",
                text="附表A 继保定值跨页明细",
                level=2,
                page_no=32,
            ),
            DOMNode(
                node_id="raw-t32",
                parent_id=None,
                kind="table",
                title="附表A 继保定值跨页明细",
                text="\n".join(" | ".join(r) for r in p32_rows),
                page_no=32,
                table_grid=p32_grid,
            ),
        ],
    )

    # 第 33 页（窗口 1 首页）：重复表头 + 13 行 rowspan 合并组的后 6 行（row 8..13）+ 独立分组第 14 行
    p33_rows = [["保护分组", "定值项", "整定值"]] + [["^", f"定值项-{idx:02d}", f"{idx * 10}ms"] for idx in range(8, 14)]
    p33_rows.append(["后备保护组B", "定值项-14", "140ms"])
    p33_grid = _grid_from_rows(p33_rows, page_no=33, explicit_vmerge_only=False, fold_caret_spans=False)
    assert p33_grid is not None

    pages.append(DocumentPage(page_no=33, raw_text="续表 附表A 继保定值跨页明细", is_scan_page=False, visible_char_count=30))
    raw_nodes.append(
        DOMNode(
            node_id="raw-t33",
            parent_id=None,
            kind="table",
            title="续表 附表A 继保定值跨页明细",
            text="\n".join(" | ".join(r) for r in p33_rows),
            page_no=33,
            table_grid=p33_grid,
        ),
    )

    decoded = UnifiedDOM(
        doc_title="cross33.pdf",
        std_series_key=None,
        std_year=None,
        is_draft=False,
        root_nodes=raw_nodes,
        source=SourceRef("cross33.pdf", "application/pdf", "f" * 64, 1024, b"%PDF-1.4", "raw/cross33.pdf"),
        input_family="pdf_ofd",
        doc_format="pdf",
        pages=pages,
    )
    source = decoded.source
    assert source is not None
    runner = WindowedPassRunner(budget=WindowBudgetConfig(max_window_pages=32))
    dom, checkpoints = runner.run_sync(decoded, source=source, doc_title="cross33.pdf")

    assert len(checkpoints) == 2
    assert checkpoints[0]["page_end"] == 32
    assert checkpoints[1]["page_start"] == 33

    # 查找缝合后的唯一表格节点
    tables: list[Any] = []

    def _collect_tables(nodes: list[Any]) -> None:
        for n in nodes:
            if n.kind == "table":
                tables.append(n)
            _collect_tables(n.children)

    _collect_tables(dom.root_nodes)
    assert len(tables) == 1, "第 32、33 页续表应缝合为唯一表格节点"
    tbl_node = tables[0]
    table_grid = tbl_node.table_grid
    assert table_grid is not None
    # 1 行表头 + 14 行数据（零重行、零漏行）
    expanded_rows = table_grid.to_expanded_rows()
    assert len(expanded_rows) == 15
    assert expanded_rows[0] == ["保护分组", "定值项", "整定值"]
    assert table_grid.row_pages[1] == 32
    assert table_grid.row_pages[8] == 33

    # 编译逻辑网格并验证 13 行 rowspan 合并组完整性与 safeCut 切块无丢行
    rows, explicit_header_rows, vmerge_set, allow_caret_sentinel = table_grid.compile_inputs()
    grid = compile_logical_table(
        rows,
        explicit_header_rows=explicit_header_rows,
        vmerge_coords=vmerge_set,
        allow_caret_sentinel=allow_caret_sentinel,
    )
    assert grid is not None
    assert len(grid.logical_rows) == 14
    assert len(grid.rowspan_groups) == 2
    assert (grid.rowspan_groups[0].start_row, grid.rowspan_groups[0].end_row) == (0, 13)
    assert all(grid.logical_rows[i][0] == "差动保护组A" for i in range(13))
    assert grid.logical_rows[13][0] == "后备保护组B"

    batches = partition_table_rows_safecut(grid, max_rows_per_chunk=12)
    flattened_items = [row[1] for batch in batches for row in batch]
    assert flattened_items == [f"定值项-{i:02d}" for i in range(1, 15)]

    # 验证切块 prov_boxes 保留跨页出处 [32, 33]
    chunks = chunk_unified_dom(dom, tenant_id="t1", kb_id="kb1", doc_uid="d-cross33", doc_version=1, build_uid="b1", max_table_rows_per_chunk=12)
    tbl_chunks = [c for c in chunks if "定值项-" in c.raw_text]
    assert len(tbl_chunks) == 3
    all_prov_pages = {box["page_no"] for c in tbl_chunks for box in c.prov_boxes}
    assert {32, 33} <= all_prov_pages


# ---------------------------------------------------------------------------
# PR10-AC06 & PR10-AC07: 双轨 19/20/异构表分流 + 单位列 + DuckDB 只读与预算门禁
# ---------------------------------------------------------------------------


def test_pr10_ac06_and_ac07_dual_track_tables_and_duckdb_sandbox_budgets() -> None:
    """PR10-AC06/AC07: 19 行规则表与异构表留检索轨，20 行规则表导 Parquet 含单位，DuckDB 锁定只读与预算校验。"""
    # 1. 19 行规则表 -> 不导出 Parquet（返回 None）
    rows_19 = [["设备", "电压", "延迟"]] + [[f"D-{i:02d}", f"{110 + i}kV", f"{10.5 + i}ms"] for i in range(19)]
    assert build_structured_table_from_rows(rows_19) is None

    # 2. 22 行异构表（含跨 3 列分组条带 + 行宽参差）-> 不导出 Parquet（返回 None）
    rows_hetero = [["设备", "电压", "延迟", "备注"]]
    for i in range(22):
        if i in {0, 11}:
            rows_hetero.append(["第一分段参数", "第一分段参数", "第一分段参数", "第一分段参数"])
        else:
            rows_hetero.append([f"H-{i:02d}", f"{220}kV", f"{5.0 + i}ms", "正常"])
    assert build_structured_table_from_rows(rows_hetero) is None

    rows_ragged = [["设备", "电压", "延迟"]] + [[f"R-{i:02d}", "220kV"] if i == 5 else [f"R-{i:02d}", "220kV", f"{i}ms"] for i in range(20)]
    assert build_structured_table_from_rows(rows_ragged) is None

    # 3. 20 行规则表 -> 导出 Parquet，保留数值可算列与原列/量纲
    rows_20 = [["设备", "电压", "延迟", "费用"]] + [[f"DEV-{i:02d}", f"{110 + (i % 3) * 110}kV", f"{12.5 + i}ms", f"￥{1000 + i * 50}.00"] for i in range(20)]
    extracted = build_structured_table_from_rows(rows_20, table_title="规则台账20行")
    assert extracted is not None
    assert extracted.row_count == 20
    assert extracted.schema_json["unit_map"]["电压"] == "kV"
    assert extracted.schema_json["unit_map"]["延迟"] == "ms"
    assert extracted.schema_json["unit_map"]["费用"] == "￥"

    payload = extracted.to_columnar_payload(table_uid="tbl-20")
    blob = serialize_columnar_table(payload)
    assert blob[:4] == PARQUET_MAGIC

    arrow_tbl, meta = deserialize_parquet_arrow_table(blob)
    res = execute_arrow_table_query(
        arrow_tbl,
        meta,
        {
            "filters": [{"column": "电压", "op": "gte", "value": "220kV"}],
            "order_by": "-延迟",
            "limit": 5,
        },
    )
    assert res["returned_rows"] == 5
    assert res["column_units"]["电压"] == "kV"
    assert res["column_units"]["延迟"] == "ms"
    assert res["raw_rows"][0]["电压"].endswith("kV")
    assert res["summary_stats"]["columns"]["延迟"]["unit"] == "ms"

    # 4. PR10-AC07: DuckDB 只读外部访问被锁定禁止 + SQLGlot 拦截 + 超预算 DSL 明确报错
    conn = create_locked_duckdb_sandbox(arrow_tbl)
    try:
        with pytest.raises(duckdb.Error):
            conn.execute("SELECT * FROM read_csv_auto('/etc/passwd')")
        with pytest.raises(duckdb.Error):
            conn.execute("SET enable_external_access = true")
    finally:
        conn.close()

    with pytest.raises(CustomException) as exc_bad_col:
        execute_arrow_table_query(arrow_tbl, meta, {"select": ["non_existent_secret_col"]})
    assert exc_bad_col.value.status_code == 400
    assert exc_bad_col.value.custom_code == 40041

    with pytest.raises(CustomException) as exc_too_many_filters:
        execute_arrow_table_query(
            arrow_tbl,
            meta,
            {"filters": [{"column": "设备", "op": "ne", "value": f"x{i}"} for i in range(MAX_QUERY_FILTERS + 1)]},
        )
    assert exc_too_many_filters.value.status_code == 400
    assert exc_too_many_filters.value.custom_code == 40049

    with pytest.raises(CustomException) as exc_in_budget:
        execute_arrow_table_query(
            arrow_tbl,
            meta,
            {"filters": [{"column": "设备", "op": "in", "value": [f"DEV-{i}" for i in range(MAX_IN_FILTER_VALUES + 1)]}]},
        )
    assert exc_in_budget.value.status_code == 400
    assert exc_in_budget.value.custom_code == 40049

    with pytest.raises(CustomException) as exc_group_budget:
        execute_arrow_table_query(arrow_tbl, meta, {"group_by": ["设备"] * (MAX_QUERY_GROUP_BY + 1)})
    assert exc_group_budget.value.status_code == 400
    assert exc_group_budget.value.custom_code == 40049

    with pytest.raises(CustomException) as exc_agg_budget:
        execute_arrow_table_query(
            arrow_tbl,
            meta,
            {"aggregations": [{"column": "延迟", "func": "avg"} for _ in range(MAX_QUERY_AGGREGATIONS + 1)]},
        )
    assert exc_agg_budget.value.status_code == 400
    assert exc_agg_budget.value.custom_code == 40049

    with pytest.raises(CustomException) as exc_scan_budget:
        execute_arrow_table_query(arrow_tbl, meta, {"limit": 5}, max_scan_rows=10)
    assert exc_scan_budget.value.status_code == 413
    assert exc_scan_budget.value.custom_code == 41303

    with pytest.raises(CustomException):
        validate_readonly_duckdb_sql("SELECT * FROM read_parquet('https://evil.invalid/a.parquet')", allowed_columns={"设备"})


# ---------------------------------------------------------------------------
# PR10-AC08: 压缩炸弹、Zip-Slip/盘符/空字节、加密文档、像素炸弹拦截
# ---------------------------------------------------------------------------


def test_pr10_ac08_security_and_resource_budgets(tmp_path: Path) -> None:
    """PR10-AC08: 验证 ZIP 解压炸弹、路径穿越/盘符/空字节、加密 PDF 与超大像素炸弹全路径拦截。"""
    # 1. ZIP 解压炸弹（高压缩比）
    bomb_buf = io.BytesIO()
    with zipfile.ZipFile(bomb_buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("word/document.xml", b"0" * (2 * 1024 * 1024))
    bomb_bytes = bomb_buf.getvalue()
    with pytest.raises(CustomException) as exc_bomb:
        validate_zip_archive_bounded(bomb_bytes, max_uncompressed_bytes=512 * 1024, max_compression_ratio=50.0, check_zip_slip=True)
    assert exc_bomb.value.status_code == 413

    # 2. Zip-Slip 路径穿越 + Windows 盘符 + 绝对路径（内存与落盘双入口均拦截）
    for evil_name in ("../../etc/passwd", "C:\\Windows\\system.ini", "/etc/shadow"):
        slip_buf = io.BytesIO()
        with zipfile.ZipFile(slip_buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
            zf.writestr(evil_name, b"evil")
        slip_bytes = slip_buf.getvalue()
        with pytest.raises(CustomException) as exc_slip:
            precheck_upload(slip_bytes, "application/zip", 10 * 1024 * 1024, vision_providers=[], filename="evil.zip")
        assert exc_slip.value.status_code == 422

        slip_file = tmp_path / f"slip_{abs(hash(evil_name))}.zip"
        slip_file.write_bytes(slip_bytes)
        with pytest.raises(CustomException) as exc_slip_file:
            precheck_upload_file(
                slip_file,
                byte_size=len(slip_bytes),
                mime_type="application/zip",
                max_upload_bytes=10 * 1024 * 1024,
                vision_providers=[],
                filename="evil.zip",
            )
        assert exc_slip_file.value.status_code == 422

    # 3. 加密 PDF 拦截
    encrypted_pdf = _make_pdf_bytes(["Secret"], encrypt_password="secret-password")
    with pytest.raises(CustomException) as exc_enc:
        precheck_upload(encrypted_pdf, "application/pdf", 10 * 1024 * 1024, vision_providers=["paddleocr"], filename="enc.pdf")
    assert exc_enc.value.status_code == 422
    assert exc_enc.value.custom_code == 42202

    # 4. 超大像素炸弹 PNG（9000x9000 = 81M > 64M 上限）在内存与文件预检均拦截 413/41302
    pixel_bomb_buf = io.BytesIO()
    Image.new("1", (9000, 9000), 0).save(pixel_bomb_buf, format="PNG")
    pixel_bomb_bytes = pixel_bomb_buf.getvalue()
    with pytest.raises(CustomException) as exc_px:
        precheck_upload(pixel_bomb_bytes, "image/png", 50 * 1024 * 1024, vision_providers=["paddleocr"], filename="bomb.png")
    assert exc_px.value.status_code == 413
    assert exc_px.value.custom_code == 41302

    px_file = tmp_path / "pixel_bomb.png"
    px_file.write_bytes(pixel_bomb_bytes)
    with pytest.raises(CustomException) as exc_px_file:
        precheck_upload_file(
            px_file,
            byte_size=len(pixel_bomb_bytes),
            mime_type="image/png",
            max_upload_bytes=50 * 1024 * 1024,
            vision_providers=["paddleocr"],
            filename="bomb.png",
        )
    assert exc_px_file.value.status_code == 413
    assert exc_px_file.value.custom_code == 41302


# ---------------------------------------------------------------------------
# 保留 extract_structured_tables + execute_table_query 回归覆盖
# ---------------------------------------------------------------------------


def test_extract_structured_tables_preserves_literal_caret_in_parquet() -> None:
    """验证 CSV/Markdown 达标 20 行表中含独立字符 ^ 时写入 Parquet 与 DuckDB 查询均原样保留 ^。"""
    csv_lines = ["编号,符号,延迟"] + [f"ROW-{i:02d},^,{10 + i}ms" for i in range(20)]
    decoded = decode_csv("\n".join(csv_lines).encode("utf-8"))
    source = SourceRef("caret20.csv", "text/csv", "1" * 64, 512, "\n".join(csv_lines).encode("utf-8"), "raw/caret20.csv")
    dom, _ = WindowedPassRunner().run_sync(decoded, source=source, doc_title="caret20.csv")
    tables = extract_structured_tables(dom, min_rows=20)
    assert len(tables) == 1
    payload = tables[0].to_columnar_payload(table_uid="tbl-caret-20")
    res = execute_table_query(payload, {"filters": [{"column": "符号", "op": "eq", "value": "^"}], "limit": 5})
    assert res["total_matched_rows"] == 20
    assert all(row["符号"] == "^" for row in res["rows"])


def _build_minimal_docx(body_text: str) -> bytes:
    """构造最小合法 DOCX 压缩包字节流。"""
    from tests.fixtures.office_builders import build_minimal_docx

    return build_minimal_docx(body_text)


def _build_zip_with_encrypted_flag(entry_name: str = "word/document.xml") -> bytes:
    """构造带加密标记位（flag_bits & 0x1）的 ZIP 容器字节流。"""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_STORED) as zf:
        zf.writestr(entry_name, b"ciphertext-payload")
    raw = bytearray(buf.getvalue())

    # 置位本地文件头 (PK\x03\x04) offset +6 的 general purpose bit flag bit 0
    lfh = raw.find(b"PK\x03\x04")
    assert lfh != -1
    lfh_flags = struct.unpack_from("<H", raw, lfh + 6)[0]
    struct.pack_into("<H", raw, lfh + 6, lfh_flags | 0x0001)

    # 置位中央目录头 (PK\x01\x02) offset +8 的 general purpose bit flag bit 0
    cdh = raw.find(b"PK\x01\x02")
    assert cdh != -1
    cdh_flags = struct.unpack_from("<H", raw, cdh + 8)[0]
    struct.pack_into("<H", raw, cdh + 8, cdh_flags | 0x0001)
    return bytes(raw)


def _build_incompressible_bytes(size: int) -> bytes:
    """生成不可压缩的确定性伪随机字节流，用于测试累计解压字节上限而非压缩比上限。"""
    chunks: list[bytes] = []
    produced = 0
    counter = 0
    while produced < size:
        digest = hashlib.sha256(f"block-{counter}".encode()).digest()
        chunks.append(digest)
        produced += len(digest)
        counter += 1
    return b"".join(chunks)[:size]


def _build_pdf_with_objstm_and_tounicode() -> bytes:
    """构造 PDF 1.5 对象流（/ObjStm）+ /ToUnicode CMap 的中文样本。"""
    from tests.fixtures.pdf_builders import build_text_and_scan_pdf

    base = build_text_and_scan_pdf([("系统规范 ABC12",)])
    with pikepdf.open(io.BytesIO(base)) as pdf:
        out = io.BytesIO()
        pdf.save(out, object_stream_mode=pikepdf.ObjectStreamMode.generate, compress_streams=True)
        return out.getvalue()


def test_zip_bomb_ratio_total_bytes_spoofed_header_and_entry_limit() -> None:
    """验证高压缩比、累计超限、伪造 file_size 头及超条目数 ZIP 炸弹均抛出 413/41302。"""
    # 1. 高压缩比炸弹（2MB 零字节压缩后仅数 KB，压缩比 > 100x）
    ratio_buf = io.BytesIO()
    with zipfile.ZipFile(ratio_buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("word/document.xml", b"0" * (2 * 1024 * 1024))
    ratio_bomb = ratio_buf.getvalue()

    with pytest.raises(CustomException) as ratio_exc:
        precheck_upload(
            ratio_bomb,
            mime_type="application/vnd.openxmlformats-officedocument.wordprocessingml.document",
            max_upload_bytes=10 * 1024 * 1024,
            vision_providers=[],
            filename="bomb.docx",
        )
    assert ratio_exc.value.status_code == 413
    assert ratio_exc.value.custom_code == 41302

    with pytest.raises(CustomException) as decode_ratio_exc:
        decode_document("bomb.docx", ratio_bomb)
    assert decode_ratio_exc.value.status_code == 413
    assert decode_ratio_exc.value.custom_code == 41302

    # 2. 不可压缩大文件触发累计解压字节上限（低压缩比 ~1.0，排除压缩比路径）
    incompressible = _build_incompressible_bytes(100_000)
    large_zip_buf = io.BytesIO()
    with zipfile.ZipFile(large_zip_buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("payload.bin", incompressible)

    with pytest.raises(CustomException) as size_exc:
        precheck_upload(
            large_zip_buf.getvalue(),
            mime_type="application/zip",
            max_upload_bytes=10 * 1024 * 1024,
            vision_providers=[],
            filename="oversize.zip",
            max_zip_uncompressed_bytes=64 * 1024,
            max_zip_compression_ratio=100.0,
        )
    assert size_exc.value.status_code == 413
    assert size_exc.value.custom_code == 41302

    # 3. 验证分块流式读取在声明 file_size 偏小时仍实时累加并在越界块立即中止，不耗尽后续流
    small_buf = io.BytesIO()
    with zipfile.ZipFile(small_buf, "w", compression=zipfile.ZIP_STORED) as zf:
        zf.writestr("stream.bin", b"x" * 16)
    chunks_served = 0

    class _OverproducingStream(io.RawIOBase):
        """模拟声明体积偏小但持续吐出超出上限解压块的恶意流。"""

        def read(self, size: int = -1) -> bytes:
            nonlocal chunks_served
            del size
            chunks_served += 1
            return b"A" * 32_768

    with BoundedZipReader(small_buf.getvalue(), max_uncompressed_bytes=50_000, max_compression_ratio=100_000.0) as stream_reader:
        stream_reader._archive.open = lambda *_args, **_kwargs: _OverproducingStream()  # type: ignore[method-assign]
        with pytest.raises(CustomException) as stream_exc:
            stream_reader.read("stream.bin")
    assert stream_exc.value.status_code == 413
    assert stream_exc.value.custom_code == 41302
    assert chunks_served == 2  # 32KB + 32KB > 50KB，第二块立即中止

    # 4. 多条目累计未压缩字节超限
    multi_buf = io.BytesIO()
    with zipfile.ZipFile(multi_buf, "w", compression=zipfile.ZIP_STORED) as zf:
        zf.writestr("a.txt", b"a" * 40_000)
        zf.writestr("b.txt", b"b" * 40_000)
    with pytest.raises(CustomException) as cum_exc, BoundedZipReader(multi_buf.getvalue(), max_uncompressed_bytes=60_000) as reader:
        reader.read("a.txt")
    assert cum_exc.value.status_code == 413
    assert cum_exc.value.custom_code == 41302

    # 5. 超条目数限制
    many_buf = io.BytesIO()
    with zipfile.ZipFile(many_buf, "w", compression=zipfile.ZIP_STORED) as zf:
        for idx in range(12):
            zf.writestr(f"f_{idx}.txt", b"ok")
    with pytest.raises(CustomException) as entries_exc:
        precheck_upload(
            many_buf.getvalue(),
            mime_type="application/zip",
            max_upload_bytes=10 * 1024 * 1024,
            vision_providers=[],
            filename="many.zip",
            max_zip_entries=10,
        )
    assert entries_exc.value.status_code == 413
    assert entries_exc.value.custom_code == 41302

    # 6. 正常 DOCX 通过预检并成功解码
    ok_docx = _build_minimal_docx("这是一段包含超过三十个字符的正常通用技术文档正文内容示例。")
    assert (
        precheck_upload(
            ok_docx,
            mime_type="application/vnd.openxmlformats-officedocument.wordprocessingml.document",
            max_upload_bytes=10 * 1024 * 1024,
            vision_providers=[],
            filename="normal.docx",
        )
        == []
    )
    decoded = decode_document("normal.docx", ok_docx)
    assert "正常通用技术文档正文内容示例" in decoded.full_text


def test_encrypted_zip_and_encrypted_ooxml_ole2_raise_42202() -> None:
    """验证加密 ZIP 条目与密码加密 OOXML OLE2 容器均准确返回 422/42202（ERR_DOC_ENCRYPTED）。"""
    # 1. 加密 ZIP 条目
    enc_zip = _build_zip_with_encrypted_flag("word/document.xml")
    with pytest.raises(CustomException) as zip_pre_exc:
        precheck_upload(
            enc_zip,
            mime_type="application/vnd.openxmlformats-officedocument.wordprocessingml.document",
            max_upload_bytes=10 * 1024 * 1024,
            vision_providers=[],
            filename="locked.docx",
        )
    assert zip_pre_exc.value.status_code == 422
    assert zip_pre_exc.value.custom_code == 42202

    with pytest.raises(CustomException) as zip_dec_exc:
        decode_document("locked.docx", enc_zip)
    assert zip_dec_exc.value.status_code == 422
    assert zip_dec_exc.value.custom_code == 42202

    # 2. 完整 OLE2 加密 OOXML 容器（EncryptionInfo + EncryptedPackage）
    from tests.fixtures.office_builders import build_ole2_compound

    enc_ole2_full = build_ole2_compound(
        {
            "EncryptionInfo": b"\x04\x00\x04\x00\x40\x00\x00\x00" + b"<encryption/>" * 40,
            "EncryptedPackage": b"\x00" * 600,
        },
    )
    assert is_encrypted_ooxml_ole2(enc_ole2_full) is True

    with pytest.raises(CustomException) as ole2_pre_exc:
        precheck_upload(
            enc_ole2_full,
            mime_type="application/vnd.openxmlformats-officedocument.wordprocessingml.document",
            max_upload_bytes=10 * 1024 * 1024,
            vision_providers=[],
            filename="password_protected.docx",
        )
    assert ole2_pre_exc.value.status_code == 422
    assert ole2_pre_exc.value.custom_code == 42202

    with pytest.raises(CustomException) as ole2_dec_exc:
        decode_document("password_protected.docx", enc_ole2_full)
    assert ole2_dec_exc.value.status_code == 422
    assert ole2_dec_exc.value.custom_code == 42202

    with pytest.raises(CustomException) as ole2_docx_exc:
        decode_document("password_protected.docx", enc_ole2_full)
    assert ole2_docx_exc.value.status_code == 422
    assert ole2_docx_exc.value.custom_code == 42202

    # 3. 精简 OLE2 头 + UTF-16LE 目录名称标记
    minimal_ole2_enc = (
        b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1" + b"\x00" * 64 + "EncryptionInfo".encode("utf-16-le") + b"\x00" * 16 + "EncryptedPackage".encode("utf-16-le")
    )
    assert is_encrypted_ooxml_ole2(minimal_ole2_enc) is True
    with pytest.raises(CustomException) as min_exc:
        precheck_upload(
            minimal_ole2_enc,
            mime_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            max_upload_bytes=10 * 1024 * 1024,
            vision_providers=[],
            filename="locked.xlsx",
        )
    assert min_exc.value.status_code == 422
    assert min_exc.value.custom_code == 42202


def test_pdf_decoder_parses_objstm_and_tounicode_cmap() -> None:
    """验证标准库 PDF 解码器正确展开 PDF 1.5+ /ObjStm 并经由 /ToUnicode CMap 还原可读文本。"""
    pdf_bytes = _build_pdf_with_objstm_and_tounicode()

    decoded = decode_pdf(pdf_bytes)
    assert decoded.is_encrypted is False
    assert decoded.page_count == 1
    assert "系统规范" in decoded.full_text
    assert "ABC12" in decoded.full_text
    assert decoded.pages[0].is_scan_page is False

    sampled = sample_pdf_pages(pdf_bytes)
    assert sampled.is_encrypted is False
    assert sampled.total_pages == 1
    assert sampled.digital_pages == 1
    assert sampled.scan_pages == 0
    assert sampled.sampled_pages[0].visible_chars >= 9
