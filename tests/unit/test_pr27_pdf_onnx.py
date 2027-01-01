# -*- coding: utf-8 -*-
"""PR27 数字 PDF 纯 CPU ONNX 管线（PP_DOC_LAYOUTV2 + SLANet_plus 零 OCR）验收测试（PR27-AC01/AC04/AC06）。"""

from __future__ import annotations

import ast
import io
import os
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pikepdf
import pytest

from app.core.config import BaseConfig, get_config
from app.core.enums import ContentLayer
from app.documents import decoders, pdf_onnx
from app.documents.decoders import decode_pdf
from app.documents.pdf_onnx import (
    LayoutRegion,
    extract_native_table_spans_from_pdfium,
    get_layout_engine,
    get_table_engine,
    reconstruct_native_digital_table_grid,
    resolve_layout_model_path,
    resolve_table_model_path,
)
from tests.fixtures.pdf_builders import build_pdf_with_vector_table

_REPO_ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture(autouse=True)
def _enable_pdf_onnx_for_module(monkeypatch: pytest.MonkeyPatch) -> None:
    """本文件专测 ONNX PDF 解析管线，显式开启 PDF_ONNX_LAYOUT_ENABLED。"""
    monkeypatch.setenv("PDF_ONNX_LAYOUT_ENABLED", "true")
    get_config.cache_clear()


def _make_pdf_bytes(page_streams: list[str], *, width: int = 600, height: int = 800) -> bytes:
    """使用 pikepdf 构造含矢量线条与 Helvetica 文本的原生数字 PDF 字节流。"""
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


def test_pr27_ac01_synthetic_three_line_and_borderless_decimal_tables() -> None:
    """PR27-AC01: 三线表与无线小数表经 PP_DOC_LAYOUTV2 + SLANet_plus 零 OCR 还原且小数点零丢失。"""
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
    tables_3line = [n for n in decoded_3line.root_nodes if n.kind == "table"]
    paras_3line = [n for n in decoded_3line.root_nodes if n.kind == "paragraph" and n.layer == ContentLayer.BODY]
    assert len(tables_3line) == 1
    assert tables_3line[0].table_grid is not None
    assert tables_3line[0].table_grid.num_rows >= 2
    assert tables_3line[0].table_grid.num_cols >= 2
    assert any("Introductory prose paragraph" in p.text for p in paras_3line)
    assert "220kV" in tables_3line[0].text
    assert "1250A" in tables_3line[0].text

    borderless_decimal_pdf = _make_pdf_bytes(
        [
            "\n".join(
                [
                    "BT /F1 11 Tf 60 740 Td (Benchmark Summary) Tj ET",
                    "1.2 w",
                    "60 690 m 540 690 l S",
                    "BT /F1 10 Tf 75 670 Td (Model) Tj ET",
                    "BT /F1 10 Tf 230 670 Td (F1) Tj ET",
                    "BT /F1 10 Tf 335 670 Td (EM) Tj ET",
                    "BT /F1 10 Tf 440 670 Td (Availability) Tj ET",
                    "0.7 w",
                    "60 660 m 540 660 l S",
                    "BT /F1 10 Tf 75 640 Td (Alpha) Tj ET",
                    "BT /F1 10 Tf 230 640 Td (72.5) Tj ET",
                    "BT /F1 10 Tf 335 640 Td (89.5) Tj ET",
                    "BT /F1 10 Tf 440 640 Td (99.95%) Tj ET",
                    "BT /F1 10 Tf 75 618 Td (Beta) Tj ET",
                    "BT /F1 10 Tf 230 618 Td (74.2) Tj ET",
                    "BT /F1 10 Tf 335 618 Td (90.1) Tj ET",
                    "BT /F1 10 Tf 440 618 Td (99.98%) Tj ET",
                    "1.2 w",
                    "60 606 m 540 606 l S",
                ],
            ),
        ],
    )
    decoded_dec = decode_pdf(borderless_decimal_pdf)
    dec_tables = [n for n in decoded_dec.root_nodes if n.kind == "table"]
    assert len(dec_tables) == 1
    assert dec_tables[0].table_grid is not None
    assert dec_tables[0].table_grid.num_rows >= 3
    assert dec_tables[0].table_grid.num_cols >= 4
    tbl_text = dec_tables[0].text
    for expected in ("72.5", "89.5", "99.95%", "74.2", "90.1", "99.98%"):
        assert expected in tbl_text, f"缺失精确小数 {expected!r}: {tbl_text!r}"


def test_pr27_ac01_chinese_merged_ruled_table_preserved_via_pdfplumber() -> None:
    """PR27-AC01: 6x4 + 5 处合并格的中文有线闭合表继续由 pdfplumber 矢量几何精确还原。"""
    rows = [
        ["区域", "设备指标", "设备指标", "备注"],
        ["华东", "变压器", "220kV", "主变参数"],
        ["华东", "开关柜", "110kV", "正常"],
        ["华北", "互感器", "500kV", "重点"],
        ["华南", "避雷器", "额定电压", "已投运"],
        ["华南", "电缆", "35kV", "待复核"],
    ]
    merges = [
        (0, 1, 1, 2),  # 表头跨 2 列
        (1, 0, 2, 1),  # 华东跨 2 行
        (1, 3, 2, 1),  # 备注跨 2 行
        (4, 0, 2, 1),  # 华南跨 2 行
        (4, 2, 1, 2),  # 第 5 行末两列横向合并
    ]
    pdf_bytes = build_pdf_with_vector_table(rows, merges=merges, title="中文6x4合并表")
    dom = decode_pdf(pdf_bytes)
    tables = [n for n in dom.root_nodes if n.kind == "table" and n.table_grid is not None]
    assert len(tables) == 1
    grid = tables[0].table_grid
    assert grid is not None
    assert (grid.num_rows, grid.num_cols) == (6, 4)
    cell_map = {(c.row, c.col): c for c in grid.cells}
    for r, c, rs, cs in merges:
        assert (cell_map[(r, c)].row_span, cell_map[(r, c)].col_span) == (rs, cs)
    assert cell_map[(0, 1)].text == "设备指标"
    assert cell_map[(1, 0)].text == "华东"
    assert cell_map[(4, 0)].text == "华南"
    assert any(n.layer == ContentLayer.BODY and n.kind == "paragraph" and "中文6x4合并表" in n.text for n in dom.root_nodes)


def test_pr27_ac01_figure_suppression_giant_guard_furniture_and_slanet_fallback() -> None:
    """PR27-AC01: 抑制图内杂字与图内假表、保护题注与 >85% 超大误检图框、页眉页脚归入 FURNITURE、SLANet 失败不丢字。"""
    pdf_bytes = _make_pdf_bytes(
        [
            "\n".join(
                [
                    "BT /F1 10 Tf 60 760 Td (Top Running Header 2027) Tj ET",
                    "BT /F1 11 Tf 60 660 Td (Normal body paragraph above figure.) Tj ET",
                    # 图内杂字 + 图内闭合小框（假表）
                    "0.5 w 100 420 220 120 re S",
                    "100 480 m 320 480 l S",
                    "210 420 m 210 540 l S",
                    "BT /F1 9 Tf 115 510 Td (NodeA) Tj ET",
                    "BT /F1 9 Tf 225 510 Td (NodeB) Tj ET",
                    "BT /F1 9 Tf 115 450 Td (EdgeNoise) Tj ET",
                    "BT /F1 9 Tf 225 450 Td (FlowNoise) Tj ET",
                    # 题注落在 figure bbox 内，但被 figure_title 保护
                    "BT /F1 10 Tf 100 390 Td (Figure 1 Architecture caption kept.) Tj ET",
                    # 无线表区域：当 SLANet 返回 None 时正文必须完整保留
                    "BT /F1 10 Tf 60 260 Td (FallbackAlpha) Tj ET",
                    "BT /F1 10 Tf 260 260 Td (88.75) Tj ET",
                    # 底部页脚
                    "BT /F1 9 Tf 260 35 Td (Page 1 of 1) Tj ET",
                ],
            ),
        ],
    )
    fake_regions = [
        LayoutRegion(label="header", bbox_norm=[50, 20, 950, 90], bbox_px=(0, 0, 100, 100), score=0.92),
        LayoutRegion(label="image", bbox_norm=[120, 280, 620, 560], bbox_px=(0, 0, 100, 100), score=0.90),
        LayoutRegion(label="figure_title", bbox_norm=[120, 495, 760, 540], bbox_px=(0, 0, 100, 100), score=0.88),
        LayoutRegion(label="table", bbox_norm=[80, 630, 800, 720], bbox_px=(0, 0, 100, 100), score=0.85),
        LayoutRegion(label="number", bbox_norm=[350, 920, 650, 980], bbox_px=(0, 0, 100, 100), score=0.91),
    ]
    with (
        patch.object(decoders, "detect_pdf_page_layout", return_value=fake_regions),
        patch.object(decoders, "extract_table_grid_with_slanet", return_value=None),
    ):
        dom = decode_pdf(pdf_bytes)

    body_text = "\n".join(n.text for n in dom.root_nodes if n.layer == ContentLayer.BODY)
    furn_text = "\n".join(n.text for n in dom.root_nodes if n.layer == ContentLayer.FURNITURE)
    assert "Top Running Header 2027" in furn_text
    assert "Page 1 of 1" in furn_text
    assert "Top Running Header 2027" not in body_text
    assert "Page 1 of 1" not in body_text
    assert "Normal body paragraph above figure." in body_text
    assert "Figure 1 Architecture caption kept." in body_text
    assert "EdgeNoise" not in body_text
    assert "FlowNoise" not in body_text
    assert "NodeA" not in body_text
    assert [n for n in dom.root_nodes if n.kind == "table"] == []
    # SLANet 返回 None 时原生文本不丢失
    assert "FallbackAlpha" in body_text
    assert "88.75" in body_text

    # >85% 页面面积的超大误检 image 框不得误删整页正文
    giant_regions = [
        LayoutRegion(label="image", bbox_norm=[20, 20, 980, 980], bbox_px=(0, 0, 100, 100), score=0.99),
    ]
    with patch.object(decoders, "detect_pdf_page_layout", return_value=giant_regions):
        giant_dom = decode_pdf(pdf_bytes)
    giant_body = "\n".join(n.text for n in giant_dom.root_nodes if n.layer == ContentLayer.BODY)
    assert "Normal body paragraph above figure." in giant_body
    assert "FallbackAlpha" in giant_body
    assert "88.75" in giant_body

    # 位于页面中部的 header/footer 标签不满足 y1<=150 或 y0>=850 约束，留在 BODY
    mid_header_regions = [
        LayoutRegion(label="header", bbox_norm=[50, 160, 950, 210], bbox_px=(0, 0, 100, 100), score=0.95),
    ]
    with patch.object(decoders, "detect_pdf_page_layout", return_value=mid_header_regions):
        mid_dom = decode_pdf(pdf_bytes)
    assert any("Normal body paragraph above figure." in n.text and n.layer == ContentLayer.BODY for n in mid_dom.root_nodes)

    # 高置信 text 区域内的 pdfplumber 闭合框（如着色高亮文本块）不得误判为表格，且正文必须保留
    text_highlight_regions = [
        LayoutRegion(label="text", bbox_norm=[120, 280, 620, 560], bbox_px=(0, 0, 100, 100), score=0.95),
    ]
    with patch.object(decoders, "detect_pdf_page_layout", return_value=text_highlight_regions):
        text_dom = decode_pdf(pdf_bytes)
    assert [n for n in text_dom.root_nodes if n.kind == "table"] == []
    text_body = "\n".join(n.text for n in text_dom.root_nodes if n.layer == ContentLayer.BODY)
    assert "NodeA" in text_body
    assert "EdgeNoise" in text_body


def test_pr27_ac04_thread_caps_singleton_cache_and_offline_strict_fail_fast(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """PR27-AC04: 验证线程上限收口、单例缓存键与离线缺模型快速抛 FileNotFoundError。"""
    missing_layout = tmp_path / "missing_layout.onnx"
    missing_table = tmp_path / "missing_table.onnx"

    with pytest.raises(FileNotFoundError):
        resolve_layout_model_path(str(missing_layout), offline_strict=True)
    with pytest.raises(FileNotFoundError):
        resolve_table_model_path(str(missing_table), offline_strict=True)
    with pytest.raises(FileNotFoundError):
        resolve_layout_model_path(str(missing_layout), offline_strict=False)
    with pytest.raises(FileNotFoundError):
        resolve_table_model_path(str(missing_table), offline_strict=False)

    monkeypatch.setattr(pdf_onnx, "_default_layout_model_path", lambda: missing_layout)
    monkeypatch.setattr(pdf_onnx, "_default_table_model_path", lambda: missing_table)
    with pytest.raises(FileNotFoundError, match="PP_DOC_LAYOUTV2"):
        resolve_layout_model_path("", offline_strict=True)
    with pytest.raises(FileNotFoundError, match="SLANet_plus"):
        resolve_table_model_path("", offline_strict=True)

    # P2-1: 0 字节损坏权重在显式路径与默认路径下均快速失败
    zero_layout = tmp_path / "zero_layout.onnx"
    zero_table = tmp_path / "zero_table.onnx"
    zero_layout.write_bytes(b"")
    zero_table.write_bytes(b"")
    with pytest.raises(FileNotFoundError, match="为空"):
        resolve_layout_model_path(str(zero_layout), offline_strict=True)
    with pytest.raises(FileNotFoundError, match="为空"):
        resolve_table_model_path(str(zero_table), offline_strict=True)
    with pytest.raises(FileNotFoundError, match="为空"):
        resolve_layout_model_path(str(zero_layout), offline_strict=False)
    with pytest.raises(FileNotFoundError, match="为空"):
        resolve_table_model_path(str(zero_table), offline_strict=False)
    monkeypatch.setattr(pdf_onnx, "_default_layout_model_path", lambda: zero_layout)
    monkeypatch.setattr(pdf_onnx, "_default_table_model_path", lambda: zero_table)
    with pytest.raises(FileNotFoundError, match="PP_DOC_LAYOUTV2"):
        resolve_layout_model_path("", offline_strict=True)
    with pytest.raises(FileNotFoundError, match="SLANet_plus"):
        resolve_table_model_path("", offline_strict=True)
    assert resolve_layout_model_path("", offline_strict=False) is None
    assert resolve_table_model_path("", offline_strict=False) is None

    # 通过 decode_pdf 正常入口触发显式缺失路径时快速失败
    pdf_bytes = _make_pdf_bytes(["BT /F1 12 Tf 60 700 Td (Offline fail fast test) Tj ET"])
    bad_cfg = BaseConfig(
        PDF_ONNX_LAYOUT_ENABLED=True,
        PDF_ONNX_LAYOUT_MODEL_PATH=str(missing_layout),
        KB_OFFLINE_STRICT=True,
    )
    with patch.object(decoders, "get_config", return_value=bad_cfg), pytest.raises(FileNotFoundError):
        decode_pdf(pdf_bytes)

    # 关闭 PDF_ONNX_LAYOUT_ENABLED 或遇纯空白扫描页时完全跳过 ONNX 布局推理
    disabled_cfg = BaseConfig(PDF_ONNX_LAYOUT_ENABLED=False)
    with (
        patch.object(decoders, "get_config", return_value=disabled_cfg),
        patch.object(decoders, "detect_pdf_page_layout") as mock_layout,
    ):
        decode_pdf(pdf_bytes)
        mock_layout.assert_not_called()

    blank_pdf = _make_pdf_bytes([""])
    with patch.object(decoders, "detect_pdf_page_layout") as mock_layout_scan:
        scan_dom = decode_pdf(blank_pdf)
        mock_layout_scan.assert_not_called()
        assert scan_dom.pages[0].is_scan_page is True

    # 验证线程配置传入 RapidLayout / RapidTable 并按 (path, intra, inter) 复用单例
    dummy_model = tmp_path / "dummy.onnx"
    dummy_model.write_bytes(b"stub")
    created_layout_cfgs: list[Any] = []
    created_table_cfgs: list[Any] = []

    class _FakeLayout:
        def __init__(self, cfg: Any) -> None:
            created_layout_cfgs.append(cfg)

    class _FakeTable:
        def __init__(self, cfg: Any) -> None:
            created_table_cfgs.append(cfg)

    saved_layouts = dict(pdf_onnx._LAYOUT_ENGINES)
    saved_tables = dict(pdf_onnx._TABLE_ENGINES)
    pdf_onnx._LAYOUT_ENGINES.clear()
    pdf_onnx._TABLE_ENGINES.clear()
    try:
        monkeypatch.setattr(pdf_onnx, "RapidLayout", _FakeLayout)
        monkeypatch.setattr(pdf_onnx, "RapidTable", _FakeTable)
        cpu_cap = max(1, os.cpu_count() or 1)
        eng1 = get_layout_engine(model_path=str(dummy_model), intra_threads=99, inter_threads=2, offline_strict=True)
        eng2 = get_layout_engine(model_path=str(dummy_model), intra_threads=99, inter_threads=2, offline_strict=True)
        assert eng1 is eng2
        assert len(created_layout_cfgs) == 1
        assert created_layout_cfgs[0].engine_cfg == {
            "intra_op_num_threads": cpu_cap,
            "inter_op_num_threads": min(2, cpu_cap),
            "enable_cpu_mem_arena": False,
        }

        t1 = get_table_engine(model_path=str(dummy_model), intra_threads=1, inter_threads=1, offline_strict=True)
        t2 = get_table_engine(model_path=str(dummy_model), intra_threads=1, inter_threads=1, offline_strict=True)
        assert t1 is t2
        assert len(created_table_cfgs) == 1
        assert created_table_cfgs[0].use_ocr is False
        assert created_table_cfgs[0].engine_cfg == {
            "intra_op_num_threads": 1,
            "inter_op_num_threads": 1,
            "enable_cpu_mem_arena": False,
        }
    finally:
        pdf_onnx._LAYOUT_ENGINES.clear()
        pdf_onnx._LAYOUT_ENGINES.update(saved_layouts)
        pdf_onnx._TABLE_ENGINES.clear()
        pdf_onnx._TABLE_ENGINES.update(saved_tables)


def test_pr27_ac01_native_span_extraction_splits_columns_and_keeps_decimals() -> None:
    """PR27-AC01: 逐字符聚合在无空格列间隙处切分单元格，并保留小数点不拆行。"""
    import pypdfium2

    pdf_bytes = _make_pdf_bytes(
        [
            "\n".join(
                [
                    "BT /F1 10 Tf 100 600 Td (72.5) Tj ET",
                    "BT /F1 10 Tf 200 600 Td (89.5) Tj ET",
                    "BT /F1 10 Tf 300 600 Td (99.95%) Tj ET",
                ],
            ),
        ],
    )
    doc = pypdfium2.PdfDocument(pdf_bytes)
    try:
        page = doc[0]
        textpage = page.get_textpage()
        page_w, page_h = page.get_size()
        boxes, texts = extract_native_table_spans_from_pdfium(
            textpage,
            page_width=page_w,
            page_height=page_h,
            crop_bbox_norm=[100, 200, 700, 300],
            crop_width=600,
            crop_height=200,
        )
        textpage.close()
        page.close()
    finally:
        doc.close()

    assert texts == ["72.5", "89.5", "99.95%"]
    assert len(boxes) == 3
    assert boxes[0][2] < boxes[1][0] < boxes[1][2] < boxes[2][0]


def test_pr27_ac06_retirement_zero_openvino_and_zero_ocr_in_digital_pdf_pipeline() -> None:
    """PR27-AC06: 确认退役函数彻底删除，数字 PDF ONNX 模块零 OpenVINO、零 RapidOCR、零 pytest 旁路。"""
    pdf_onnx_src = (_REPO_ROOT / "app/documents/pdf_onnx.py").read_text(encoding="utf-8")
    decoders_src = (_REPO_ROOT / "app/documents/decoders.py").read_text(encoding="utf-8")

    assert "_extract_controlled_three_line_tables" not in decoders_src
    for forbidden in ("openvino", "rapidocr", "RapidOCR", "PYTEST_CURRENT_TEST"):
        assert forbidden not in pdf_onnx_src, f"pdf_onnx.py 禁止出现 {forbidden}"
    assert "openvino" not in decoders_src.lower()
    assert "PYTEST_CURRENT_TEST" not in decoders_src

    tree = ast.parse(pdf_onnx_src)
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module:
            assert not node.module.startswith("app.integrations"), f"pdf_onnx.py 禁止导入 {node.module}"
        elif isinstance(node, ast.Import):
            for alias in node.names:
                assert not alias.name.startswith("app.integrations"), f"pdf_onnx.py 禁止导入 {alias.name}"


def test_pr27_p2_decode_pdf_closes_handles_on_render_exception(monkeypatch: pytest.MonkeyPatch) -> None:
    """PR27 P2-2: 当 bitmap.to_pil() 抛出异常时，bitmap、textpage 与 pdfium_page 均必须在 finally 中关闭。"""
    pdf_bytes = _make_pdf_bytes(["BT /F1 12 Tf 60 700 Td (Cleanup regression check) Tj ET"])
    events: list[str] = []

    class _FakeBitmap:
        def to_pil(self) -> Any:
            raise RuntimeError("boom in to_pil")

        def close(self) -> None:
            events.append("bitmap.close")

    class _FakeTextPage:
        def get_text_range(self) -> str:
            return "Cleanup regression check"

        def count_rects(self) -> int:
            return 0

        def close(self) -> None:
            events.append("textpage.close")

    class _FakePage:
        def get_size(self) -> tuple[float, float]:
            return (600.0, 800.0)

        def get_textpage(self) -> _FakeTextPage:
            return _FakeTextPage()

        def render(self, scale: float) -> _FakeBitmap:
            del scale
            return _FakeBitmap()

        def close(self) -> None:
            events.append("page.close")

    class _FakeDoc:
        def __init__(self, raw: bytes) -> None:
            del raw
            self._page = _FakePage()

        def __len__(self) -> int:
            return 1

        def __getitem__(self, idx: int) -> _FakePage:
            del idx
            return self._page

        def close(self) -> None:
            events.append("doc.close")

    monkeypatch.setattr(decoders.pypdfium2, "PdfDocument", _FakeDoc)
    with pytest.raises(RuntimeError, match="boom in to_pil"):
        decode_pdf(pdf_bytes)

    assert events.count("bitmap.close") == 1
    assert events.count("textpage.close") == 2
    assert events.count("page.close") == 2
    assert events.count("doc.close") == 1


def test_pr27_default_pdf_onnx_enabled_when_env_unset(monkeypatch: pytest.MonkeyPatch) -> None:
    """生产默认配置（未设环境变量时）必须保持 PDF_ONNX_LAYOUT_ENABLED=True。"""
    monkeypatch.delenv("PDF_ONNX_LAYOUT_ENABLED", raising=False)
    assert BaseConfig(_env_file=None).PDF_ONNX_LAYOUT_ENABLED is True


def test_pr27_aside_text_margin_demotion_and_mid_page_protection() -> None:
    """页边 aside_text（x1<=150 或 x0>=850）归入 FURNITURE，页面中部 aside_text 保留在 BODY。"""
    pdf_bytes = _make_pdf_bytes(
        [
            "\n".join(
                [
                    "0 1 -1 0 36 300 Tm /F1 10 Tf (arXiv:1810.04805v2) Tj",
                    "BT /F1 11 Tf 180 650 Td (Abstract body text remains clean.) Tj ET",
                    "BT /F1 10 Tf 200 450 Td (Mid-page callout note stays in body.) Tj ET",
                    "0 1 -1 0 560 320 Tm /F1 10 Tf (BindingMarginStamp) Tj",
                ],
            ),
        ],
    )
    regions = [
        LayoutRegion(label="aside_text", bbox_norm=[20, 400, 90, 680], bbox_px=(0, 0, 100, 100), score=0.94),
        LayoutRegion(label="aside_text", bbox_norm=[300, 400, 700, 470], bbox_px=(0, 0, 100, 100), score=0.92),
        LayoutRegion(label="aside_text", bbox_norm=[900, 400, 960, 660], bbox_px=(0, 0, 100, 100), score=0.91),
    ]
    with patch.object(decoders, "detect_pdf_page_layout", return_value=regions):
        dom = decode_pdf(pdf_bytes)
    body_text = "\n".join(n.text for n in dom.root_nodes if n.layer == ContentLayer.BODY)
    furn_text = "\n".join(n.text for n in dom.root_nodes if n.layer == ContentLayer.FURNITURE)
    assert "arXiv:1810.04805v2" in furn_text
    assert "BindingMarginStamp" in furn_text
    assert "arXiv:1810.04805v2" not in body_text
    assert "BindingMarginStamp" not in body_text
    assert "Abstract body text remains clean." in body_text
    assert "Mid-page callout note stays in body." in body_text


def test_pr27_rotated_table_text_ccw_and_cw_intact() -> None:
    """PR27 P2-5: 90°/270° 旋转表内标签按阅读方向完整聚合成词，不拆成逆序单字。"""
    import pypdfium2

    pdf_bytes = _make_pdf_bytes(
        [
            "\n".join(
                [
                    "BT /F1 10 Tf 1 0 0 1 120 600 Tm (NormalValue) Tj ET",
                    "BT /F1 10 Tf 0 1 -1 0 60 520 Tm (RotatedLabel) Tj ET",
                    "BT /F1 10 Tf 0 -1 1 0 500 620 Tm (DownLabel) Tj ET",
                ],
            ),
        ],
    )
    doc = pypdfium2.PdfDocument(pdf_bytes)
    try:
        page = doc[0]
        pw, ph = page.get_size()
        tp = page.get_textpage()
        try:
            _boxes, texts = extract_native_table_spans_from_pdfium(
                tp,
                page_width=pw,
                page_height=ph,
                crop_bbox_norm=[0, 0, 1000, 1000],
                crop_width=600,
                crop_height=800,
            )
        finally:
            tp.close()
            page.close()
    finally:
        doc.close()

    assert "NormalValue" in texts
    assert "RotatedLabel" in texts
    assert "DownLabel" in texts
    assert "l" not in texts
    assert "R" not in texts


def test_pr27_native_column_track_grid_multirow_and_slanet_fallback() -> None:
    r"""PR27 P2-3: 原生列轨道重建精准对齐多词标签、多列数值、跨列标题与 \\multirow{2}，失败时回退 SLANet_plus。"""
    import pypdfium2

    pdf_bytes = _make_pdf_bytes(
        [
            "\n".join(
                [
                    "BT /F1 10 Tf 70 680 Td (Model) Tj ET",
                    "BT /F1 10 Tf 230 680 Td (Jeopardy) Tj ET",
                    "BT /F1 10 Tf 360 680 Td (Label Acc.) Tj ET",
                    "BT /F1 9 Tf 205 664 Td (B-1) Tj ET",
                    "BT /F1 9 Tf 265 664 Td (QB-1) Tj ET",
                    "BT /F1 9 Tf 345 664 Td (FVR3) Tj ET",
                    "BT /F1 9 Tf 410 664 Td (FVR2) Tj ET",
                    "BT /F1 9 Tf 70 644 Td (OpenAI GPT) Tj ET",
                    "BT /F1 9 Tf 205 644 Td (15.1) Tj ET",
                    "BT /F1 9 Tf 265 644 Td (19.7) Tj ET",
                    "BT /F1 9 Tf 345 644 Td (64.0) Tj ET",
                    "BT /F1 9 Tf 410 644 Td (81.1) Tj ET",
                    "BT /F1 9 Tf 70 624 Td (RAG better) Tj ET",
                    "BT /F1 9 Tf 205 624 Td (17.3) Tj ET",
                    "BT /F1 9 Tf 265 624 Td (22.2) Tj ET",
                    # 骑缝中间行（multirow=2）
                    "BT /F1 9 Tf 345 614 Td (72.5) Tj ET",
                    "BT /F1 9 Tf 410 614 Td (89.5) Tj ET",
                    "BT /F1 9 Tf 70 604 Td (RAG-Seq.) Tj ET",
                    "BT /F1 9 Tf 205 604 Td (14.7) Tj ET",
                    "BT /F1 9 Tf 265 604 Td (21.4) Tj ET",
                ],
            ),
        ],
    )
    doc = pypdfium2.PdfDocument(pdf_bytes)
    try:
        page = doc[0]
        pw, ph = page.get_size()
        tp = page.get_textpage()
        try:
            grid = reconstruct_native_digital_table_grid(
                tp,
                page_width=pw,
                page_height=ph,
                table_bbox_norm=[80, 120, 800, 280],
                page_no=1,
            )
        finally:
            tp.close()
            page.close()
    finally:
        doc.close()

    assert grid is not None
    assert (grid.num_rows, grid.num_cols) == (5, 5)
    rows = grid.to_expanded_rows()
    assert rows[2] == ["OpenAI GPT", "15.1", "19.7", "64.0", "81.1"]
    assert rows[3] == ["RAG better", "17.3", "22.2", "72.5", "89.5"]
    assert rows[4] == ["RAG-Seq.", "14.7", "21.4", "72.5", "89.5"]
    cell_map = {(c.row, c.col): c for c in grid.cells}
    assert cell_map[(3, 3)].row_span == 2
    assert cell_map[(3, 4)].row_span == 2
    assert cell_map[(0, 1)].col_span == 2
    assert cell_map[(0, 3)].col_span == 2

    # 当原生列轨道重建返回 None 时，decode_pdf 仍必须回退调用 SLANet_plus
    regions = [LayoutRegion(label="table", bbox_norm=[80, 120, 800, 280], bbox_px=(0, 0, 100, 100), score=0.90)]
    slanet_called = 0

    def _fake_slanet(*args: Any, **kwargs: Any) -> Any:
        nonlocal slanet_called
        slanet_called += 1
        return None

    with (
        patch.object(decoders, "detect_pdf_page_layout", return_value=regions),
        patch.object(decoders, "reconstruct_native_digital_table_grid", return_value=None),
        patch.object(decoders, "extract_table_grid_with_slanet", side_effect=_fake_slanet),
    ):
        decode_pdf(pdf_bytes)
    assert slanet_called == 1
