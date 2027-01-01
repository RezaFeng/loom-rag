# -*- coding: utf-8 -*-
"""PR27 数字 PDF 纯 CPU ONNX 管线（PP_DOC_LAYOUTV2 + LynxTSR 零 OCR）验收测试（PR27-AC01/AC04/AC06）。"""

from __future__ import annotations

import ast
import io
import os
import threading
from pathlib import Path
from typing import Any
from unittest.mock import patch

import numpy as np
import pikepdf
import pytest

from app.core.config import BaseConfig, get_config
from app.core.enums import ContentLayer
from app.documents import decoders, pdf_onnx
from app.documents.decoders import decode_pdf
from app.documents.pdf_onnx import (
    LayoutRegion,
    _snap_col_edges_to_pdf_gutters,
    extract_native_table_spans_from_pdfium,
    extract_table_grid_with_lynxtsr,
    get_layout_engine,
    get_table_engine,
    resolve_layout_model_path,
    resolve_table_model_dir,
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
    """PR27-AC01: 三线表与无线小数表经 PP_DOC_LAYOUTV2 + LynxTSR 零 OCR 还原且小数点零丢失。"""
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


def test_pr27_ac01_figure_suppression_giant_guard_furniture_and_table_fallback() -> None:
    """PR27-AC01: 抑制图内杂字与图内假表、保护题注与 >85% 超大误检图框、页眉页脚归入 FURNITURE、LynxTSR 失败不丢字。"""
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
                    # 无线表区域：当 LynxTSR 返回 None 时正文必须完整保留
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
        patch.object(decoders, "extract_table_grid_with_lynxtsr", return_value=None),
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
    # LynxTSR 返回 None 时原生文本不丢失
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
    """PR27-AC04: 验证线程上限收口、单例缓存键与离线缺 LynxTSR 权重目录快速抛 FileNotFoundError。"""
    monkeypatch.delenv("LYNXTSR_WEIGHTS", raising=False)
    missing_layout = tmp_path / "missing_layout.onnx"
    missing_table_dir = tmp_path / "missing_lynx_dir"

    with pytest.raises(FileNotFoundError):
        resolve_layout_model_path(str(missing_layout), offline_strict=True)
    with pytest.raises(FileNotFoundError, match="LynxTSR"):
        resolve_table_model_dir(str(missing_table_dir), offline_strict=True)
    with pytest.raises(FileNotFoundError):
        resolve_layout_model_path(str(missing_layout), offline_strict=False)
    with pytest.raises(FileNotFoundError, match="LynxTSR"):
        resolve_table_model_dir(str(missing_table_dir), offline_strict=False)

    # 仅含 eyes_splitter.onnx、缺少 head.onnx 的残缺目录必须快速失败
    partial_dir = tmp_path / "partial_lynx"
    partial_dir.mkdir()
    (partial_dir / "eyes_splitter.onnx").write_bytes(b"stub")
    with pytest.raises(FileNotFoundError, match="LynxTSR"):
        resolve_table_model_dir(str(partial_dir), offline_strict=True)

    # 0 字节损坏权重在显式路径与默认路径下均快速失败
    zero_layout = tmp_path / "zero_layout.onnx"
    zero_layout.write_bytes(b"")
    zero_lynx_dir = tmp_path / "zero_lynx"
    zero_lynx_dir.mkdir()
    (zero_lynx_dir / "eyes_splitter.onnx").write_bytes(b"")
    (zero_lynx_dir / "head.onnx").write_bytes(b"stub")
    with pytest.raises(FileNotFoundError, match="为空"):
        resolve_layout_model_path(str(zero_layout), offline_strict=True)
    with pytest.raises(FileNotFoundError, match="为空"):
        resolve_layout_model_path(str(zero_layout), offline_strict=False)
    with pytest.raises(FileNotFoundError, match="LynxTSR"):
        resolve_table_model_dir(str(zero_lynx_dir), offline_strict=True)
    with pytest.raises(FileNotFoundError, match="LynxTSR"):
        resolve_table_model_dir(str(zero_lynx_dir), offline_strict=False)

    # LYNXTSR_WEIGHTS 环境变量支持有效目录与无效目录快速失败
    valid_lynx_dir = tmp_path / "valid_lynx"
    valid_lynx_dir.mkdir()
    (valid_lynx_dir / "eyes_splitter.onnx").write_bytes(b"splitter")
    (valid_lynx_dir / "head.onnx").write_bytes(b"head")
    monkeypatch.setenv("LYNXTSR_WEIGHTS", str(valid_lynx_dir))
    assert resolve_table_model_dir("", offline_strict=True) == valid_lynx_dir
    monkeypatch.setenv("LYNXTSR_WEIGHTS", str(partial_dir))
    with pytest.raises(FileNotFoundError, match="LYNXTSR_WEIGHTS"):
        resolve_table_model_dir("", offline_strict=True)
    monkeypatch.delenv("LYNXTSR_WEIGHTS", raising=False)

    # 默认缓存缺失时 offline_strict=True 抛错，False 返 None
    monkeypatch.setattr(pdf_onnx, "_default_layout_model_path", lambda: missing_layout)
    monkeypatch.setattr(pdf_onnx, "_default_table_model_dir", lambda: None)
    with pytest.raises(FileNotFoundError, match="PP_DOC_LAYOUTV2"):
        resolve_layout_model_path("", offline_strict=True)
    with pytest.raises(FileNotFoundError, match="LynxTSR"):
        resolve_table_model_dir("", offline_strict=True)
    monkeypatch.setattr(pdf_onnx, "_default_layout_model_path", lambda: zero_layout)
    with pytest.raises(FileNotFoundError, match="PP_DOC_LAYOUTV2"):
        resolve_layout_model_path("", offline_strict=True)
    assert resolve_layout_model_path("", offline_strict=False) is None
    assert resolve_table_model_dir("", offline_strict=False) is None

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

    # 验证线程配置传入 RapidLayout / TableReader 并按缓存键复用单例（TableReader 返回 (reader, lock)）
    dummy_model = tmp_path / "dummy.onnx"
    dummy_model.write_bytes(b"stub")
    created_layout_cfgs: list[Any] = []
    created_table_kwargs: list[dict[str, Any]] = []

    class _FakeLayout:
        def __init__(self, cfg: Any) -> None:
            created_layout_cfgs.append(cfg)

    class _FakeTableReader:
        def __init__(self, **kwargs: Any) -> None:
            created_table_kwargs.append(kwargs)

    saved_layouts = dict(pdf_onnx._LAYOUT_ENGINES)
    saved_tables = dict(pdf_onnx._TABLE_ENGINES)
    pdf_onnx._LAYOUT_ENGINES.clear()
    pdf_onnx._TABLE_ENGINES.clear()
    try:
        monkeypatch.setattr(pdf_onnx, "RapidLayout", _FakeLayout)
        monkeypatch.setattr(pdf_onnx, "TableReader", _FakeTableReader)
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

        t1, lock1 = get_table_engine(model_dir=str(valid_lynx_dir), intra_threads=99, offline_strict=True)
        t2, lock2 = get_table_engine(model_dir=str(valid_lynx_dir), intra_threads=99, offline_strict=True)
        assert t1 is t2
        assert lock1 is lock2
        assert isinstance(lock1, type(threading.Lock()))
        assert len(created_table_kwargs) == 1
        assert created_table_kwargs[0] == {
            "weights": str(valid_lynx_dir),
            "device": "cpu",
            "build": "fp32",
            "threads": cpu_cap,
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
    """PR27-AC06: 确认退役函数彻底删除，数字 PDF ONNX 模块零 rapid_table、零 OpenVINO、零 RapidOCR、零 pytest 旁路。"""
    pdf_onnx_src = (_REPO_ROOT / "app/documents/pdf_onnx.py").read_text(encoding="utf-8")
    decoders_src = (_REPO_ROOT / "app/documents/decoders.py").read_text(encoding="utf-8")

    for retired in (
        "_extract_controlled_three_line_tables",
        "extract_table_grid_with_slanet",
        "reconstruct_native_digital_table_grid",
    ):
        assert retired not in decoders_src
        assert retired not in pdf_onnx_src
    for forbidden in ("rapid_table", "openvino", "rapidocr", "RapidOCR", "PYTEST_CURRENT_TEST"):
        assert forbidden not in pdf_onnx_src, f"pdf_onnx.py 禁止出现 {forbidden}"
    assert "openvino" not in decoders_src.lower()
    assert "rapid_table" not in decoders_src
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


def test_pr27_lynxtsr_single_col_gate_and_gutter_snap() -> None:
    """PR27: 验证 LynxTSR 单列/单行门禁拦截、内列切线空白列缝微吸附与推理锁保护。"""
    from lynxtsr import Table as LynxTable
    from PIL import Image

    # (a) 空白列缝吸附：仅在普通词框被切线刺穿时 ±8px 微调，宽跨列表头与干净切线不动
    dt_boxes = [
        (10.0, 10.0, 140.0, 22.0),  # 宽跨列表头，不应阻止或参与切线判定
        (10.0, 30.0, 48.0, 42.0),  # 左列词框
        (54.0, 30.0, 92.0, 42.0),  # 右列词框（空白列缝中点 = 51.0）
        (102.0, 30.0, 140.0, 42.0),  # 第三列词框（空白列缝中点 = 97.0）
    ]
    # 第 1 条内切线 45.0 刺穿 (10, 48) -> 吸附到 51.0（偏移 +6px <= 8px）
    # 第 2 条内切线 97.0 已在空白列缝 -> 保持 97.0 不动
    snapped = _snap_col_edges_to_pdf_gutters([0.0, 45.0, 97.0, 150.0], dt_boxes, max_shift_px=8.0)
    assert snapped == [0.0, 51.0, 97.0, 150.0]

    # 偏移超过 max_shift_px 时保持原切线不动
    unchanged = _snap_col_edges_to_pdf_gutters([0.0, 30.0, 97.0, 150.0], dt_boxes, max_shift_px=8.0)
    assert unchanged == [0.0, 30.0, 97.0, 150.0]

    # (b) 单列（Prompt 框）与单行输出必须返回 None；多行多列必须持有锁并按吸附后切线填字
    class _SpyLock:
        def __init__(self) -> None:
            self.enter_count = 0
            self.exit_count = 0
            self.held = False

        def __enter__(self) -> _SpyLock:
            self.enter_count += 1
            self.held = True
            return self

        def __exit__(self, *args: object) -> None:
            self.held = False
            self.exit_count += 1

    class _FakeReader:
        def __init__(self, table: LynxTable, spy_lock: _SpyLock) -> None:
            self._table = table
            self._lock = spy_lock
            self.lock_held_on_read = False

        def read(self, image: Image.Image) -> LynxTable:
            del image
            self.lock_held_on_read = self._lock.held
            return self._table

    crop = Image.new("RGB", (160, 60), color=(255, 255, 255))
    one_col_table = LynxTable(
        grid=np.zeros((3, 1), dtype=np.int64),
        row_edges=[0.0, 20.0, 40.0, 60.0],
        col_edges=[0.0, 160.0],
    )
    one_row_table = LynxTable(
        grid=np.zeros((1, 3), dtype=np.int64),
        row_edges=[0.0, 60.0],
        col_edges=[0.0, 50.0, 100.0, 160.0],
    )
    spy = _SpyLock()
    for rejected in (one_col_table, one_row_table):
        with patch.object(pdf_onnx, "get_table_engine", return_value=(_FakeReader(rejected, spy), spy)):
            assert extract_table_grid_with_lynxtsr(crop, dt_boxes=dt_boxes, texts=["H", "A", "B", "C"]) is None
    assert spy.enter_count == 2
    assert spy.exit_count == 2

    # 正常 2x3 表格：切线 45.0 刺穿 Val0 (x=42..48) 并被吸附到空白列缝 51.0 后，Val0（中心 x=45.0）正确落入第 0 列
    good_table = LynxTable(
        grid=np.zeros((2, 3), dtype=np.int64),
        row_edges=[0.0, 26.0, 60.0],
        col_edges=[0.0, 45.0, 97.0, 150.0],
    )
    edge_boxes = [
        (10.0, 6.0, 44.0, 20.0),
        (56.0, 6.0, 90.0, 20.0),
        (104.0, 6.0, 138.0, 20.0),
        (42.0, 32.0, 48.0, 44.0),  # 刺穿 45.0；吸附到 51.0 后中心 45.0 < 51.0 -> 列 0
        (54.0, 32.0, 92.0, 44.0),  # 与左侧词框构成空白列缝 [48, 54]，中点 51.0
        (102.0, 32.0, 140.0, 44.0),
    ]
    edge_texts = ["H0", "H1", "H2", "Val0", "Val1", "Val2"]
    reader = _FakeReader(good_table, spy)
    with patch.object(pdf_onnx, "get_table_engine", return_value=(reader, spy)):
        grid = extract_table_grid_with_lynxtsr(crop, dt_boxes=edge_boxes, texts=edge_texts, page_no=3)
    assert reader.lock_held_on_read is True
    assert grid is not None
    assert (grid.num_rows, grid.num_cols) == (2, 3)
    assert grid.row_pages == (3, 3)
    assert grid.to_expanded_rows() == [["H0", "H1", "H2"], ["Val0", "Val1", "Val2"]]
