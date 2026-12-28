# -*- coding: utf-8 -*-
"""PR16 原生解析栈统一（office-oxide + pdfplumber/pypdfium2）与单一 2D IR 验收测试（PR16-AC01..AC04）。"""

from __future__ import annotations

import re
import tomllib
from pathlib import Path
from typing import Any

import pytest

from app.core.custom_exception import CustomException
from app.core.enums import ContentLayer
from app.documents.decoders import (
    DocumentFormat,
    decode_document,
    decode_pdf,
    decode_spreadsheet,
    resolve_decoder_provenance,
)
from app.documents.structure_analyzer import repair_dom_structure
from app.documents.table_store import (
    PARQUET_MAGIC,
    create_locked_duckdb_sandbox,
    deserialize_parquet_arrow_table,
    execute_arrow_table_query,
    extract_structured_tables,
    serialize_columnar_table,
)
from tests.fixtures.office_builders import (
    build_docx_bytes,
    build_legacy_doc_bytes,
    build_legacy_ppt_bytes,
    build_legacy_xls_bytes,
    build_ods_bytes,
    build_ole2_compound,
    build_pptx_bytes,
    build_xlsb_bytes,
    build_xlsx_sheets_bytes,
    docx_drawing_xml,
    docx_paragraph_xml,
    docx_table_xml,
    make_minimal_wmf_bytes,
    make_solid_jpeg,
    make_solid_png,
)
from tests.fixtures.pdf_builders import build_pdf_with_vector_table, build_text_and_scan_pdf

_REPO_ROOT = Path(__file__).resolve().parents[2]


def _find_table_with_text(dom: Any, expected_text: str) -> Any:
    """在解码结果中定位包含指定单元格文本的 TableGrid 节点。"""
    for node in dom.root_nodes:
        if node.kind == "table" and node.table_grid is not None and any(cell.text == expected_text for cell in node.table_grid.cells):
            return node
    raise AssertionError(f"未找到包含文本 {expected_text!r} 的表格节点")


def _collect_nodes(nodes: list[Any]) -> list[Any]:
    """前序遍历收集节点树中的全部节点。"""
    collected: list[Any] = []
    for node in nodes:
        collected.append(node)
        if node.children:
            collected.extend(_collect_nodes(node.children))
    return collected


# ---------------------------------------------------------------------------
# PR16-AC01: 6 种 MS Office 原生 IR、合并表、中文样式/字体、页眉页脚、备注与图片
# ---------------------------------------------------------------------------


def test_pr16_ac01_six_office_formats_merged_tables_styles_media_and_notes() -> None:
    """验证 6 种 Office 均经 office-oxide 输出统一 2D DOM，合并拓扑/中文排版/隔离层/配图完整保留。"""
    png_bytes = make_solid_png(64, 64)
    jpeg_bytes = make_solid_jpeg(64, 64)
    wmf_bytes = make_minimal_wmf_bytes()
    custom_styles = (
        '<w:style w:type="paragraph" w:styleId="CnChapterTitle">'
        '<w:name w:val="章节标题"/><w:basedOn w:val="Normal"/>'
        '<w:pPr><w:outlineLvl w:val="0"/></w:pPr>'
        '<w:rPr><w:b/><w:sz w:val="36"/></w:rPr>'
        "</w:style>"
    )
    cell_heading_table = (
        "<w:tbl><w:tblPr/><w:tr>"
        '<w:tc><w:p><w:pPr><w:pStyle w:val="Heading1"/></w:pPr>'
        "<w:r><w:t>单元格内标题样式</w:t></w:r></w:p></w:tc>"
        "<w:tc><w:p><w:r><w:t>单元格正文</w:t></w:r></w:p></w:tc>"
        "</w:tr></w:tbl>"
    )
    docx_body = (
        docx_paragraph_xml("第一章 总则", style="Heading1")
        + docx_paragraph_xml(
            "变电站运行规程",
            style="CnChapterTitle",
            bold=True,
            font_size_pt=18,
            east_asia_font="仿宋",
        )
        + docx_paragraph_xml("本规程适用于 220kV 变电站运行维护。")
        + docx_table_xml(
            [
                ["设备编号", "额定参数", ""],
                ["", "电压等级", "频率"],
                ["TX-001", "220kV", "50Hz"],
            ],
            merges=[(0, 0, 2, 1), (0, 1, 1, 2)],
        )
        + cell_heading_table
        + docx_drawing_xml("rIdPng", doc_pr_id=1)
        + docx_drawing_xml("rIdJpg", doc_pr_id=2)
        + docx_drawing_xml("rIdWmf", doc_pr_id=3)
    )
    docx_raw = build_docx_bytes(
        docx_body,
        rels=[
            ("rIdPng", "http://schemas.openxmlformats.org/officeDocument/2006/relationships/image", "media/image1.png"),
            ("rIdJpg", "http://schemas.openxmlformats.org/officeDocument/2006/relationships/image", "media/image2.jpeg"),
            ("rIdWmf", "http://schemas.openxmlformats.org/officeDocument/2006/relationships/image", "media/image3.wmf"),
        ],
        extra_parts={
            "word/media/image1.png": png_bytes,
            "word/media/image2.jpeg": jpeg_bytes,
            "word/media/image3.wmf": wmf_bytes,
        },
        header_text="南方电网页眉",
        footer_text="内部资料页脚",
        styles_xml=custom_styles,
    )
    docx_dom = decode_document("complex.docx", docx_raw)
    assert docx_dom.doc_format == DocumentFormat.DOCX.value
    assert docx_dom.schema_version == "document_ir/v1"
    assert docx_dom.decoder_tool == "office-oxide"
    assert docx_dom.decoder_version

    headings = [node for node in docx_dom.root_nodes if node.kind == "heading"]
    heading_titles = {node.title for node in headings}
    assert {"第一章 总则", "变电站运行规程"} <= heading_titles
    custom_heading = next(node for node in headings if node.title == "变电站运行规程")
    assert custom_heading.font_size_pt == 18.0
    assert custom_heading.is_bold is True
    assert custom_heading.meta.get("font_names") == ["仿宋"]

    merged_table = _find_table_with_text(docx_dom, "设备编号")
    merged_cells = {(cell.row, cell.col): cell for cell in merged_table.table_grid.cells}
    assert (merged_cells[(0, 0)].row_span, merged_cells[(0, 0)].col_span) == (2, 1)
    assert (merged_cells[(0, 1)].row_span, merged_cells[(0, 1)].col_span) == (1, 2)
    assert merged_cells[(1, 1)].text == "电压等级"
    assert merged_cells[(2, 0)].text == "TX-001"
    assert merged_table.table_grid.to_expanded_rows() == [
        ["设备编号", "额定参数", "额定参数"],
        ["设备编号", "电压等级", "频率"],
        ["TX-001", "220kV", "50Hz"],
    ]

    furniture = [node for node in docx_dom.root_nodes if node.layer == ContentLayer.FURNITURE]
    furniture_text = "\n".join(node.text for node in furniture)
    assert "南方电网页眉" in furniture_text
    assert "内部资料页脚" in furniture_text
    assert "南方电网页眉" not in docx_dom.full_text
    assert "内部资料页脚" not in docx_dom.full_text

    figures = [node for node in docx_dom.root_nodes if node.kind == "figure"]
    assert len(figures) == 3
    assert all(node.asset_ref and node.asset_ref.startswith("assets/") for node in figures)
    assets_by_mime = {asset.mime_type: asset for asset in docx_dom.assets.values()}
    assert set(assets_by_mime) == {"image/png", "image/jpeg", "image/x-wmf"}
    assert assets_by_mime["image/png"].image_bytes == png_bytes
    assert assets_by_mime["image/jpeg"].image_bytes == jpeg_bytes
    assert assets_by_mime["image/x-wmf"].image_bytes == wmf_bytes
    assert assets_by_mime["image/x-wmf"].is_vector_metafile is True
    assert any(warning.get("code") == "OFFICE_VECTOR_METAFILE" for warning in docx_dom.warnings)

    repair_dom_structure(docx_dom)
    repaired_nodes = _collect_nodes(docx_dom.root_nodes)
    repaired_heading_titles = {node.title for node in repaired_nodes if node.kind == "heading"}
    assert "单元格内标题样式" not in repaired_heading_titles
    assert any(
        node.kind == "table" and node.table_grid is not None and any(cell.text == "单元格内标题样式" for cell in node.table_grid.cells)
        for node in repaired_nodes
    )

    doc_dom = decode_document("legacy.doc", build_legacy_doc_bytes("安全规程中文正文", pictures=png_bytes))
    assert doc_dom.decoder_tool == "office-oxide"
    assert "安全规程中文正文" in doc_dom.full_text
    assert len(doc_dom.assets) == 1
    assert any(node.kind == "figure" and node.asset_ref for node in doc_dom.root_nodes)

    xls_dom = decode_document("legacy.xls", build_legacy_xls_bytes())
    assert xls_dom.decoder_tool == "office-oxide"
    assert "缓存网关" in xls_dom.full_text
    xls_table = _find_table_with_text(xls_dom, "子系统名称")
    xls_cells = {(cell.row, cell.col): cell for cell in xls_table.table_grid.cells}
    assert (xls_cells[(1, 0)].row_span, xls_cells[(1, 0)].col_span) == (2, 1)
    assert xls_table.table_grid.to_expanded_rows()[2][0] == "缓存网关"
    assert xls_table.table_grid.to_expanded_rows()[2][2] == "4500"

    xlsx_raw = build_xlsx_sheets_bytes(
        [
            (
                "设备台账",
                [
                    ["区域", "参数组合", None],
                    ["华东", "额定电压", "220kV"],
                    [None, "频率", "50Hz"],
                ],
                [(0, 0, 1, 2), (1, 0, 2, 1)],
            ),
        ],
    )
    xlsx_dom = decode_document("ledger.xlsx", xlsx_raw)
    assert xlsx_dom.decoder_tool == "office-oxide"
    xlsx_table = _find_table_with_text(xlsx_dom, "区域")
    xlsx_cells = {(cell.row, cell.col): cell for cell in xlsx_table.table_grid.cells}
    assert (xlsx_cells[(0, 0)].row_span, xlsx_cells[(0, 0)].col_span) == (1, 2)
    assert (xlsx_cells[(1, 0)].row_span, xlsx_cells[(1, 0)].col_span) == (2, 1)
    assert xlsx_table.table_grid.to_expanded_rows() == [
        ["区域", "区域", ""],
        ["华东", "额定电压", "220kV"],
        ["华东", "频率", "50Hz"],
    ]

    ppt_dom = decode_document(
        "legacy.ppt",
        build_legacy_ppt_bytes(["第一页标题", "第一页正文"], ["内部汇报提示"], pictures=png_bytes),
    )
    assert ppt_dom.decoder_tool == "office-oxide"
    assert "第一页标题" in ppt_dom.full_text
    assert "内部汇报提示" not in ppt_dom.full_text
    assert any(node.layer == ContentLayer.NOTES and "内部汇报提示" in node.text for node in ppt_dom.root_nodes)
    assert len(ppt_dom.assets) == 1

    pptx_dom = decode_document(
        "brief.pptx",
        build_pptx_bytes(
            [("季度安全通报", ["第一页核心结论：生产系统零故障。"])],
            notes={0: "强调操作票核验"},
            images=[(0, png_bytes, "png")],
        ),
    )
    assert pptx_dom.decoder_tool == "office-oxide"
    assert "季度安全通报" in pptx_dom.full_text
    assert "强调操作票核验" not in pptx_dom.full_text
    assert any(node.layer == ContentLayer.NOTES and "强调操作票核验" in node.text for node in pptx_dom.root_nodes)
    assert len(pptx_dom.assets) == 1
    assert any(node.kind == "figure" and node.asset_ref for node in pptx_dom.root_nodes)


# ---------------------------------------------------------------------------
# PR16-AC02: 中文 CID PDF + 数字 PDF 矢量合并表 + Parquet/DuckDB 贯通
# ---------------------------------------------------------------------------


def test_pr16_ac02_chinese_cid_pdf_vector_tables_and_parquet_duckdb_flow() -> None:
    """验证中文 CID 无乱码、pdfplumber+pypdfium2 恢复矢量合并表，并贯通 Parquet 与 DuckDB 查询。"""
    cid_pdf = build_text_and_scan_pdf([("中文规程定值表", "主变压器额定电压 220kV")])
    cid_dom = decode_document("cid.pdf", cid_pdf, mime_type="application/pdf")
    assert cid_dom.decoder_tool == "pypdfium2+pdfplumber+pikepdf"
    assert "中文规程定值表" in cid_dom.full_text
    assert "主变压器额定电压 220kV" in cid_dom.full_text
    assert "(cid:" not in cid_dom.full_text
    assert all("(cid:" not in node.text for node in cid_dom.root_nodes)
    assert cid_dom.pages[0].is_scan_page is False
    assert cid_dom.pages[0].visible_char_count > 0

    table_pdf = build_pdf_with_vector_table(
        [
            ["设备编号", "额定参数", "额定参数"],
            ["TX-001", "220kV", "50Hz"],
        ],
        merges=[(0, 0, 2, 1), (0, 1, 1, 2)],
        title="数字PDF规程定值表",
    )
    table_dom = decode_pdf(table_pdf)
    assert "(cid:" not in table_dom.full_text
    assert any(node.kind == "paragraph" and node.text == "数字PDF规程定值表" for node in table_dom.root_nodes)
    assert all("TX-001" not in node.text for node in table_dom.root_nodes if node.kind != "table")
    pdf_table = _find_table_with_text(table_dom, "设备编号")
    pdf_cells = {(cell.row, cell.col): cell for cell in pdf_table.table_grid.cells}
    assert (pdf_cells[(0, 0)].row_span, pdf_cells[(0, 0)].col_span) == (2, 1)
    assert (pdf_cells[(0, 1)].row_span, pdf_cells[(0, 1)].col_span) == (1, 2)
    assert pdf_cells[(0, 1)].text == "额定参数"
    assert pdf_cells[(1, 1)].text == "220kV"
    assert pdf_cells[(1, 2)].text == "50Hz"
    assert pdf_table.table_grid.to_expanded_rows() == [
        ["设备编号", "额定参数", "额定参数"],
        ["设备编号", "220kV", "50Hz"],
    ]

    ledger_rows: list[list[str]] = [["设备编号", "额定电压", "延迟", "备注"]]
    ledger_rows.extend([f"DEV-{idx:02d}", f"{110 + (idx % 3) * 110}kV", f"{12.5 + idx}ms", "正常"] for idx in range(20))
    ledger_pdf = build_pdf_with_vector_table(ledger_rows, title="数字PDF定值台账")
    ledger_dom = decode_document("ledger.pdf", ledger_pdf, mime_type="application/pdf")
    assert "(cid:" not in ledger_dom.full_text
    extracted = extract_structured_tables(ledger_dom, min_rows=20)
    assert len(extracted) == 1
    structured = extracted[0]
    assert structured.row_count == 20
    assert structured.schema_json["unit_map"]["额定电压"] == "kV"
    assert structured.schema_json["unit_map"]["延迟"] == "ms"

    payload = structured.to_columnar_payload(table_uid="pdf-ledger-20")
    parquet_blob = serialize_columnar_table(payload)
    assert parquet_blob.startswith(PARQUET_MAGIC)
    assert parquet_blob.endswith(PARQUET_MAGIC)
    arrow_table, meta = deserialize_parquet_arrow_table(parquet_blob)
    query_result = execute_arrow_table_query(
        arrow_table,
        meta,
        {
            "filters": [{"column": "额定电压", "op": "eq", "value": "220kV"}],
            "order_by": "-延迟",
            "limit": 3,
        },
    )
    assert query_result["returned_rows"] == 3
    assert [row["设备编号"] for row in query_result["raw_rows"]] == ["DEV-19", "DEV-16", "DEV-13"]
    assert query_result["column_units"]["额定电压"] == "kV"

    conn = create_locked_duckdb_sandbox(arrow_table)
    try:
        groups = conn.execute(
            'SELECT "额定电压", COUNT(*) FROM authorized_table GROUP BY 1 ORDER BY 1',
        ).fetchall()
        assert groups == [(110, 7), (220, 7), (330, 6)]
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# PR16-AC03: .xlsb/.ods（python-calamine）与加密/损坏 Office 规范错误码
# ---------------------------------------------------------------------------


def test_pr16_ac03_calamine_spreadsheets_and_encrypted_corrupt_office_errors() -> None:
    """验证 .xlsb/.ods 经 python-calamine 提取，加密返回 42202，损坏返回 42204 且错误信息有界。"""
    assert resolve_decoder_provenance(DocumentFormat.XLSB)[0] == "python-calamine"
    assert resolve_decoder_provenance(DocumentFormat.ODS)[0] == "python-calamine"

    xlsb_dom = decode_document("quota.xlsb", build_xlsb_bytes())
    assert xlsb_dom.doc_format == DocumentFormat.XLSB.value
    assert xlsb_dom.decoder_tool == "python-calamine"
    assert xlsb_dom.decoder_version
    for token in ("容器配额矩阵", "索引引擎", "内存配额GB", "1024", "查询并发数"):
        assert token in xlsb_dom.full_text
    assert any(node.kind == "table" and node.table_grid is not None for node in xlsb_dom.root_nodes)
    assert any(node.meta.get("source") == "python_calamine" for node in xlsb_dom.root_nodes)

    ods_dom = decode_spreadsheet(build_ods_bytes(), DocumentFormat.ODS)
    assert ods_dom.doc_format == DocumentFormat.ODS.value
    assert ods_dom.decoder_tool == "python-calamine"
    for token in ("规程定值", "设备名称", "服务器", "110kV", "额定电压"):
        assert token in ods_dom.full_text
    assert any(node.kind == "table" and node.table_grid is not None for node in ods_dom.root_nodes)

    encrypted_ooxml = build_ole2_compound(
        {
            "EncryptionInfo": b"\x04\x00\x04\x00<enc/>",
            "EncryptedPackage": b"\x00" * 64,
        },
    )
    encrypted_cases = [
        ("secret.docx", encrypted_ooxml),
        ("secret.doc", build_legacy_doc_bytes("机密中文正文", encrypted=True)),
        ("secret.xls", build_legacy_xls_bytes(encrypted=True)),
    ]
    for filename, raw in encrypted_cases:
        with pytest.raises(CustomException) as exc_info:
            decode_document(filename, raw)
        assert exc_info.value.status_code == 422
        assert exc_info.value.custom_code == 42202
        assert "机密中文正文" not in exc_info.value.detail

    corrupt_cases = [
        ("broken.docx", b"PK\x03\x04corrupt-office-container"),
        ("broken.xlsx", b"not-a-zip-workbook"),
        ("broken.pptx", b"PK\x03\x04broken-presentation"),
        ("broken.doc", b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1" + b"\x00" * 128),
        ("broken.xls", b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1" + b"\x00" * 64),
        ("broken.ppt", b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1" + b"\x00" * 64),
        ("broken.xlsb", b"PK\x03\x04broken-biff12"),
        ("broken.ods", b"not-an-opendocument-archive"),
    ]
    for filename, raw in corrupt_cases:
        with pytest.raises(CustomException) as exc_info:
            decode_document(filename, raw)
        assert exc_info.value.status_code == 422
        assert exc_info.value.custom_code == 42204
        assert len(exc_info.value.detail) <= 400


# ---------------------------------------------------------------------------
# PR16-AC04: 依赖树、锁文件与旧解析栈零引用收口
# ---------------------------------------------------------------------------


def test_pr16_ac04_dependency_tree_and_zero_legacy_cutover() -> None:
    """验证依赖与锁文件无已卸载旧栈，docling_adapter 已删除，生产与测试代码零旧实现残留。"""
    banned_packages = {
        "docling",
        "docling-core",
        "torch",
        "torchvision",
        "python-docx",
        "python-pptx",
        "openpyxl",
        "xlrd",
        "pyxlsb",
        "olefile",
    }
    required_packages = {"office-oxide", "pdfplumber", "python-calamine", "pypdfium2", "pillow"}

    pyproject_path = _REPO_ROOT / "pyproject.toml"
    pyproject_text = pyproject_path.read_text(encoding="utf-8")
    pyproject = tomllib.loads(pyproject_text)
    deps = {re.split(r"[<>=!~;\[]", item)[0].strip().lower() for item in pyproject["project"]["dependencies"]}
    assert deps.isdisjoint(banned_packages)
    assert required_packages <= deps
    assert "pytorch-cpu" not in pyproject_text.lower()
    assert "torch" not in pyproject_text.lower()

    lock_data = tomllib.loads((_REPO_ROOT / "uv.lock").read_text(encoding="utf-8"))
    lock_packages = {str(pkg.get("name", "")).lower() for pkg in lock_data.get("package", [])}
    assert lock_packages.isdisjoint(banned_packages)
    assert required_packages <= lock_packages

    assert not (_REPO_ROOT / "app/documents/docling_adapter.py").exists()

    forbidden_tokens = [
        "DecodedBlock",
        "UnitStream",
        "UnitPage",
        "unit_stream" + "/v1",
        "docling" + "_adapter",
        "import " + "docling",
        "from " + "docling",
        "\n" + "docling",
        "import " + "docx",
        "from " + "docx",
        "import " + "pptx",
        "from " + "pptx",
        "import " + "openpyxl",
        "from " + "openpyxl",
        "import " + "xlrd",
        "from " + "xlrd",
        "import " + "pyxlsb",
        "from " + "pyxlsb",
        "import " + "olefile",
        "from " + "olefile",
        "import " + "torch",
        "from " + "torch",
        "." + "save_as(",
    ]
    scan_paths: list[Path] = list((_REPO_ROOT / "app").rglob("*.py")) + list((_REPO_ROOT / "tests").rglob("*.py"))
    scan_paths.extend(
        path
        for path in (
            _REPO_ROOT / "Dockerfile",
            _REPO_ROOT / "docker-compose.yml",
            _REPO_ROOT / "pyproject.toml",
            _REPO_ROOT / "web/tests/pr12-integrations-console.test.tsx",
        )
        if path.is_file()
    )
    this_file = Path(__file__).resolve()
    for path in scan_paths:
        if path.resolve() == this_file:
            continue
        content = path.read_text(encoding="utf-8", errors="ignore")
        for token in forbidden_tokens:
            assert token not in content, f"退役解析栈残留: {token!r} in {path.relative_to(_REPO_ROOT)}"
