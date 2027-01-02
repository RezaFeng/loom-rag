# -*- coding: utf-8 -*-
"""PR39 纯 CPU 扫描页版面分区、非 Guillotine 拓扑阅读序、原生分辨率对焦与扫描表 LynxTSR 结构化验收测试。"""

from __future__ import annotations

import asyncio
import io
import random
import threading
from pathlib import Path
from typing import Any
from unittest.mock import patch

import numpy as np
import pytest
from lynxtsr import Table as LynxTable
from PIL import Image, ImageDraw, ImageFont

from app.core.config import BaseConfig
from app.core.enums import BBoxPrecision, VisionProviderKind
from app.integrations import local_ocr
from app.integrations.local_ocr import (
    DEFAULT_DET_AREA_BUDGET,
    DEFAULT_MAX_CROPS,
    DEFAULT_PAGE_DEADLINE_MS,
    DEFAULT_REC_AREA_BUDGET,
    _deduplicate_ocr_lines,
    _PageOcrBudget,
    _run_foveated_ocr,
    _UprightOcrLine,
    extract_scanned_table_grid,
    get_local_ocr_engine,
    run_local_ocr,
)
from app.integrations.vision_spi import (
    LocalRapidOCRProvider,
    PaddleOCRProvider,
    VisionProviderRegistry,
    VisionProviderUnavailableError,
    VisionRoutingState,
)
from app.utils import onnx_layout_table
from app.utils.onnx_layout_table import (
    LayoutRegion,
    clear_pdf_onnx_engine_cache,
    get_layout_engine,
    get_optional_table_engine,
    resolve_layout_model_path,
)
from app.utils.reading_order import OrderableBlock, sort_blocks_topological_reading_order

_CJK_FONT_CANDIDATES: tuple[str, ...] = (
    "/usr/share/fonts/truetype/wqy/wqy-zenhei.ttc",
    "/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc",
    "/usr/share/fonts/opentype/noto/NotoSansCJK-Bold.ttc",
)


def _load_cjk_font(size: int = 28) -> ImageFont.FreeTypeFont | ImageFont.ImageFont:
    """加载系统已安装的中文字体用于渲染合成扫描文档。"""
    for candidate in _CJK_FONT_CANDIDATES:
        if Path(candidate).is_file():
            return ImageFont.truetype(candidate, size=size)
    return ImageFont.load_default()


def _pil_to_png_bytes(img: Image.Image) -> bytes:
    """将 PIL 图像编码为 PNG 字节流。"""
    buf = io.BytesIO()
    img.save(buf, format="PNG")
    return buf.getvalue()


def test_pr39_ac01_non_guillotine_topological_reading_order_and_permutation_invariance() -> None:
    """PR39-AC01: 3 栏、L 型环绕嵌图、跨栏标题与硬/软环路 20 次随机打乱输出 100% 一致、无丢无重无环。"""
    rng = random.Random(2027039)  # noqa: S311

    # 1. 跨栏标题 + 3 栏报纸正文 + 底部页脚
    three_col_blocks = [
        OrderableBlock("title", (60, 40, 940, 110), kind="heading"),
        OrderableBlock("c1_p1", (50, 150, 310, 430), kind="paragraph"),
        OrderableBlock("c1_p2", (50, 460, 310, 780), kind="paragraph"),
        OrderableBlock("c2_p1", (350, 150, 610, 430), kind="paragraph"),
        OrderableBlock("c2_p2", (350, 460, 610, 780), kind="paragraph"),
        OrderableBlock("c3_p1", (650, 150, 910, 430), kind="paragraph"),
        OrderableBlock("c3_p2", (650, 460, 910, 780), kind="paragraph"),
        OrderableBlock("footer", (300, 890, 700, 940), kind="furniture"),
    ]
    base_3col, diag_3col = sort_blocks_topological_reading_order(three_col_blocks)
    expected_3col = ["title", "c1_p1", "c1_p2", "c2_p1", "c2_p2", "c3_p1", "c3_p2", "footer"]
    assert [b.block_id for b in base_3col] == expected_3col
    assert diag_3col.xy_cut_splits >= 3
    for _ in range(20):
        shuffled = list(three_col_blocks)
        rng.shuffle(shuffled)
        got, _ = sort_blocks_topological_reading_order(shuffled)
        assert [b.block_id for b in got] == expected_3col
        assert len(got) == len(three_col_blocks)
        assert len({b.block_id for b in got}) == len(three_col_blocks)

    # 2. 经典非 Guillotine 风车 / L 型环绕嵌图（任何水平或垂直直线均无法无切割拆分）
    pinwheel_blocks = [
        OrderableBlock("top_left_lead", (40, 100, 620, 260), kind="heading"),
        OrderableBlock("right_col_tall", (660, 100, 930, 560), kind="paragraph"),
        OrderableBlock("left_col_tall", (40, 290, 310, 820), kind="paragraph"),
        OrderableBlock("center_fig", (350, 290, 620, 560), kind="figure", is_atomic=True),
        OrderableBlock("bottom_right_span", (350, 600, 930, 820), kind="table", is_atomic=True),
    ]
    base_pw, diag_pw = sort_blocks_topological_reading_order(pinwheel_blocks)
    assert diag_pw.dag_subproblems >= 1
    pw_ids = [b.block_id for b in base_pw]
    assert pw_ids == ["top_left_lead", "left_col_tall", "center_fig", "right_col_tall", "bottom_right_span"]
    for _ in range(20):
        shuffled = list(pinwheel_blocks)
        rng.shuffle(shuffled)
        got, _ = sort_blocks_topological_reading_order(shuffled)
        assert [b.block_id for b in got] == pw_ids

    # 3. 含软边成环的非平凡非 Guillotine SCC（|C| <= 7）：
    #    u_top_right -> v_mid_span (hard) -> w_bot_left (hard) -> u_top_right (soft)，
    #    辅以右侧边栏与底锚阻断 XY-Cut，强迫进入 Tarjan SCC 精确最小违约求解
    soft_cycle_blocks = [
        OrderableBlock("u_top_right", (360, 60, 820, 200), kind="paragraph"),
        OrderableBlock("v_mid_span", (200, 220, 700, 360), kind="paragraph"),
        OrderableBlock("w_bot_left", (40, 380, 320, 520), kind="paragraph"),
        OrderableBlock("side_pillar", (860, 60, 960, 420), kind="paragraph"),
        OrderableBlock("bottom_anchor", (500, 440, 960, 520), kind="paragraph"),
    ]
    base_sc, diag_sc = sort_blocks_topological_reading_order(soft_cycle_blocks)
    sc_ids = [b.block_id for b in base_sc]
    assert diag_sc.dag_subproblems >= 1
    assert diag_sc.scc_conflicts >= 1
    assert diag_sc.soft_edges_broken >= 1
    assert diag_sc.hard_cycle_fallback is False
    assert sc_ids.index("u_top_right") < sc_ids.index("v_mid_span") < sc_ids.index("w_bot_left")
    assert sc_ids.index("side_pillar") < sc_ids.index("bottom_anchor")
    for _ in range(20):
        shuffled = list(soft_cycle_blocks)
        rng.shuffle(shuffled)
        got, _ = sort_blocks_topological_reading_order(shuffled)
        assert [b.block_id for b in got] == sc_ids

    # 4. 规模 > 7 的大软环非 Guillotine SCC（贪心确定性逐条剥离最弱软边 + 20 次随机打乱一致）
    #    9 级斜阶梯硬边链（chain_0 -> ... -> chain_8）+ 右侧纵柱与底锚阻断 XY-Cut，末尾回连前段软边成大 SCC
    large_scc_blocks = [OrderableBlock(f"chain_{i}", (480 - i * 50, 40 + i * 70, 820 - i * 50, 100 + i * 70), kind="paragraph") for i in range(9)] + [
        OrderableBlock("lg_pillar", (860, 40, 960, 620), kind="paragraph"),
        OrderableBlock("lg_anchor", (520, 640, 960, 720), kind="paragraph"),
    ]
    base_lg, diag_lg = sort_blocks_topological_reading_order(large_scc_blocks)
    lg_ids = [b.block_id for b in base_lg]
    assert diag_lg.dag_subproblems >= 1
    assert diag_lg.scc_conflicts >= 1
    assert diag_lg.soft_edges_broken >= 1
    assert diag_lg.hard_cycle_fallback is False
    chain_positions = [lg_ids.index(f"chain_{i}") for i in range(9)]
    assert chain_positions == sorted(chain_positions)
    for _ in range(20):
        shuffled = list(large_scc_blocks)
        rng.shuffle(shuffled)
        got, _ = sort_blocks_topological_reading_order(shuffled)
        assert [b.block_id for b in got] == lg_ids

    # 5. 病态重叠硬边成环（双薄框互为正上方）：安全确定性几何回退并置 hard_cycle_fallback=True
    hard_cycle_blocks = [
        OrderableBlock("dup_b", (100, 200, 500, 203), kind="paragraph"),
        OrderableBlock("dup_a", (100, 200, 500, 203), kind="paragraph"),
    ]
    hc_res, diag_hc = sort_blocks_topological_reading_order(hard_cycle_blocks)
    assert diag_hc.hard_cycle_fallback is True
    assert [b.block_id for b in hc_res] == ["dup_a", "dup_b"]
    for _ in range(20):
        shuffled = list(hard_cycle_blocks)
        rng.shuffle(shuffled)
        got, got_diag = sort_blocks_topological_reading_order(shuffled)
        assert got_diag.hard_cycle_fallback is True
        assert [b.block_id for b in got] == ["dup_a", "dup_b"]

    # 6. 退化零高度贴边块（如满页表格底边紧邻零高度附注）：严格终止、无重复、排列不变
    degenerate_touching = [
        OrderableBlock("full_table", (0, 0, 1000, 1000), kind="table", is_atomic=True),
        OrderableBlock("zero_h_note_r", (500, 1000, 900, 1000), kind="paragraph"),
        OrderableBlock("zero_h_note_l", (100, 1000, 400, 1000), kind="paragraph"),
    ]
    deg_res, _ = sort_blocks_topological_reading_order(degenerate_touching)
    assert [b.block_id for b in deg_res] == ["full_table", "zero_h_note_l", "zero_h_note_r"]
    for _ in range(20):
        shuffled = list(degenerate_touching)
        rng.shuffle(shuffled)
        got, _ = sort_blocks_topological_reading_order(shuffled)
        assert [b.block_id for b in got] == ["full_table", "zero_h_note_l", "zero_h_note_r"]

    # 7. P1-1 反例①：3 栏报纸（标题下间距 25 < 栏内段距 30）不得腰斩 3 栏纵向列流
    three_col_tight_title = [
        OrderableBlock("title", (60, 40, 940, 110), kind="heading"),
        OrderableBlock("c1_p1", (50, 135, 310, 430), kind="paragraph"),
        OrderableBlock("c1_p2", (50, 460, 310, 780), kind="paragraph"),
        OrderableBlock("c2_p1", (350, 135, 610, 430), kind="paragraph"),
        OrderableBlock("c2_p2", (350, 460, 610, 780), kind="paragraph"),
        OrderableBlock("c3_p1", (650, 135, 910, 430), kind="paragraph"),
        OrderableBlock("c3_p2", (650, 460, 910, 780), kind="paragraph"),
    ]
    expected_tight_3col = ["title", "c1_p1", "c1_p2", "c2_p1", "c2_p2", "c3_p1", "c3_p2"]
    res_t3, _ = sort_blocks_topological_reading_order(three_col_tight_title)
    assert [b.block_id for b in res_t3] == expected_tight_3col
    for _ in range(20):
        shuffled = list(three_col_tight_title)
        rng.shuffle(shuffled)
        got, _ = sort_blocks_topological_reading_order(shuffled)
        assert [b.block_id for b in got] == expected_tight_3col

    # 8. P1-1 反例②：左下 1.5 栏 L 型环绕嵌图（齐平与错位双形态，均严禁跨栏横跳且错位形态进入 DAG 整体求解）
    l_wrap_aligned = [
        OrderableBlock("c1_p1", (40, 60, 460, 240), kind="paragraph"),
        OrderableBlock("c1_p2", (40, 275, 460, 480), kind="paragraph"),
        OrderableBlock("fig_bl", (40, 505, 700, 860), kind="figure", is_atomic=True),
        OrderableBlock("c2_p1", (500, 60, 940, 240), kind="paragraph"),
        OrderableBlock("c2_p2", (500, 275, 940, 480), kind="paragraph"),
        OrderableBlock("c2_p3_narrow", (740, 505, 940, 860), kind="paragraph"),
    ]
    l_wrap_staggered = [
        OrderableBlock("c1_p1", (40, 60, 460, 240), kind="paragraph"),
        OrderableBlock("c1_p2", (40, 275, 460, 520), kind="paragraph"),
        OrderableBlock("fig_bl", (40, 550, 700, 860), kind="figure", is_atomic=True),
        OrderableBlock("c2_p1", (500, 60, 940, 240), kind="paragraph"),
        OrderableBlock("c2_p2", (500, 275, 940, 460), kind="paragraph"),
        OrderableBlock("c2_p3_narrow", (740, 490, 940, 860), kind="paragraph"),
    ]
    for is_staggered, lw_case in ((False, l_wrap_aligned), (True, l_wrap_staggered)):
        res_lw, diag_lw = sort_blocks_topological_reading_order(lw_case)
        lw_ids = [b.block_id for b in res_lw]
        if is_staggered:
            assert diag_lw.dag_subproblems >= 1
        assert lw_ids == ["c1_p1", "c1_p2", "c2_p1", "c2_p2", "fig_bl", "c2_p3_narrow"]
        for _ in range(20):
            shuffled = list(lw_case)
            rng.shuffle(shuffled)
            got, _ = sort_blocks_topological_reading_order(shuffled)
            assert [b.block_id for b in got] == lw_ids

    # 9. P1-1 反例③：双栏 + 底部通栏表（栏内段距 25 > 表上间距 20）输出严格先读完双栏再读通栏表
    two_col_bot_table = [
        OrderableBlock("c1_p1", (50, 100, 460, 350), kind="paragraph"),
        OrderableBlock("c1_p2", (50, 375, 460, 620), kind="paragraph"),
        OrderableBlock("c2_p1", (520, 100, 940, 350), kind="paragraph"),
        OrderableBlock("c2_p2", (520, 375, 940, 620), kind="paragraph"),
        OrderableBlock("bot_tbl", (50, 640, 940, 900), kind="table", is_atomic=True),
    ]
    expected_bot_tbl = ["c1_p1", "c1_p2", "c2_p1", "c2_p2", "bot_tbl"]
    res_bt, _ = sort_blocks_topological_reading_order(two_col_bot_table)
    assert [b.block_id for b in res_bt] == expected_bot_tbl
    for _ in range(20):
        shuffled = list(two_col_bot_table)
        rng.shuffle(shuffled)
        got, _ = sort_blocks_topological_reading_order(shuffled)
        assert [b.block_id for b in got] == expected_bot_tbl

    # 10. P1-1-Residual 反例：非对称长短段双栏 + 底部通栏表（单块行高窗口失效场景），及下方短标题对称变体
    asym_2col = [
        OrderableBlock("c1_p1", (50, 100, 460, 200), kind="paragraph"),
        OrderableBlock("c1_p2", (50, 220, 460, 320), kind="paragraph"),
        OrderableBlock("c1_p3", (50, 380, 460, 430), kind="paragraph"),
        OrderableBlock("c1_p4", (50, 460, 460, 700), kind="paragraph"),
        OrderableBlock("c2_p1", (520, 100, 940, 360), kind="paragraph"),
        OrderableBlock("c2_p2", (520, 460, 940, 700), kind="paragraph"),
        OrderableBlock("bot_tbl", (50, 720, 940, 900), kind="table", is_atomic=True),
    ]
    expected_asym = ["c1_p1", "c1_p2", "c1_p3", "c1_p4", "c2_p1", "c2_p2", "bot_tbl"]
    res_asym, _ = sort_blocks_topological_reading_order(asym_2col)
    assert [b.block_id for b in res_asym] == expected_asym
    for _ in range(20):
        shuffled = list(asym_2col)
        rng.shuffle(shuffled)
        got, _ = sort_blocks_topological_reading_order(shuffled)
        assert [b.block_id for b in got] == expected_asym

    asym_2col_lower_short = [
        OrderableBlock("top_title", (50, 40, 940, 90), kind="heading"),
        OrderableBlock("c1_p1", (50, 110, 460, 340), kind="paragraph"),
        OrderableBlock("c1_sub", (50, 370, 460, 415), kind="heading"),
        OrderableBlock("c1_p2", (50, 440, 460, 700), kind="paragraph"),
        OrderableBlock("c2_p1", (520, 110, 940, 340), kind="paragraph"),
        OrderableBlock("c2_p2", (520, 440, 940, 700), kind="paragraph"),
    ]
    expected_asym_lower = ["top_title", "c1_p1", "c1_sub", "c1_p2", "c2_p1", "c2_p2"]
    res_asym_low, _ = sort_blocks_topological_reading_order(asym_2col_lower_short)
    assert [b.block_id for b in res_asym_low] == expected_asym_lower
    for _ in range(20):
        shuffled = list(asym_2col_lower_short)
        rng.shuffle(shuffled)
        got, _ = sort_blocks_topological_reading_order(shuffled)
        assert [b.block_id for b in got] == expected_asym_lower

    # 11. 不等高双栏尾页（右栏提前结束）与错位交错双栏：禁止跨栏横跳，保持 20 次排列不变性
    unequal_tail_2col = [
        OrderableBlock("L1", (50, 100, 450, 140), kind="paragraph"),
        OrderableBlock("L2", (50, 160, 450, 200), kind="paragraph"),
        OrderableBlock("L3", (50, 220, 450, 260), kind="paragraph"),
        OrderableBlock("R1", (550, 100, 950, 140), kind="paragraph"),
        OrderableBlock("R2", (550, 160, 950, 200), kind="paragraph"),
    ]
    staggered_2col = [
        OrderableBlock("L1", (50, 100, 450, 140), kind="paragraph"),
        OrderableBlock("L2", (50, 220, 450, 260), kind="paragraph"),
        OrderableBlock("R1", (550, 160, 950, 200), kind="paragraph"),
        OrderableBlock("R2", (550, 280, 950, 320), kind="paragraph"),
    ]
    for layout_blocks, expected_ids in (
        (unequal_tail_2col, ["L1", "L2", "L3", "R1", "R2"]),
        (staggered_2col, ["L1", "L2", "R1", "R2"]),
    ):
        res_col, _ = sort_blocks_topological_reading_order(layout_blocks)
        assert [b.block_id for b in res_col] == expected_ids
        for _ in range(20):
            shuffled = list(layout_blocks)
            rng.shuffle(shuffled)
            got, _ = sort_blocks_topological_reading_order(shuffled)
            assert [b.block_id for b in got] == expected_ids


def test_pr39_ac02_real_cdla_layout_furniture_isolation_and_shared_singleton(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """PR39-AC02: 真实本地 layout_cdla.onnx + PP-OCRv6 处理页眉页脚与多栏正文，furniture 隔离且默认离线零报错。"""
    # 1. 校验共享层回退策略：未配置显式路径且默认 pp_doc_layoutv2.onnx 缺失时，allow_cdla_fallback=True 无缝命中内置 layout_cdla.onnx
    missing_v2 = tmp_path / "missing_v2.onnx"
    monkeypatch.setattr(onnx_layout_table, "_default_layout_model_path", lambda: missing_v2)
    cdla_resolved = resolve_layout_model_path("", offline_strict=True, allow_cdla_fallback=True)
    assert cdla_resolved is not None
    assert cdla_resolved.name == "layout_cdla.onnx"
    assert cdla_resolved.is_file()
    # 数字 PDF 保持严格契约：allow_cdla_fallback=False 时继续快抛 FileNotFoundError
    with pytest.raises(FileNotFoundError, match="PP_DOC_LAYOUTV2"):
        resolve_layout_model_path("", offline_strict=True, allow_cdla_fallback=False)
    # 显式指定不存在路径，即使 allow_cdla_fallback=True 也必须快抛
    with pytest.raises(FileNotFoundError):
        resolve_layout_model_path(str(missing_v2), offline_strict=True, allow_cdla_fallback=True)

    # 进程内单例共享：相同参数返回同一对象引用
    clear_pdf_onnx_engine_cache()
    eng_a = get_layout_engine(offline_strict=True, allow_cdla_fallback=True)
    eng_b = get_layout_engine(offline_strict=True, allow_cdla_fallback=True)
    assert eng_a is eng_b

    # 2. 合成带页眉、标题、双栏正文、页脚的真实中文扫描页，经 LocalRapidOCRProvider 完整解析
    font_title = _load_cjk_font(36)
    font_body = _load_cjk_font(24)
    font_small = _load_cjk_font(18)

    img = Image.new("RGB", (1200, 1600), (255, 255, 255))
    draw = ImageDraw.Draw(img)
    draw.text((80, 35), "企业知识库白皮书内部审阅页眉", fill=(85, 85, 85), font=font_small)
    draw.line([(60, 72), (1140, 72)], fill=(150, 150, 150), width=2)
    draw.text((220, 115), "多栏扫描版面分区验收文档", fill=(10, 10, 10), font=font_title)

    left_col = [
        "左栏第一行：系统采用模块化单体，",
        "所有检索链路严格保留可追溯坐标。",
        "文档解析阶段自动区分标题与段落，",
        "避免非正文噪音进入向量索引空间。",
        "左栏第五行：校验码 LEFT-8801。",
    ]
    right_col = [
        "右栏第一行：复杂双栏与三栏版面，",
        "均由拓扑阅读序求解器稳定排序。",
        "页眉页脚与页码保留在独立层，",
        "正文投影自动过滤重复页眉页脚。",
        "右栏第五行：校验码 RIGHT-9902。",
    ]
    for idx, text in enumerate(left_col):
        draw.text((80, 230 + idx * 48), text, fill=(18, 18, 18), font=font_body)
    for idx, text in enumerate(right_col):
        draw.text((640, 230 + idx * 48), text, fill=(18, 18, 18), font=font_body)

    draw.line([(60, 1490), (1140, 1490)], fill=(150, 150, 150), width=2)
    draw.text((510, 1515), "第 1 页 共 10 页", fill=(85, 85, 85), font=font_small)

    cfg = BaseConfig(ENV="test", KB_OFFLINE_STRICT=True)
    registry = VisionProviderRegistry.from_settings(cfg)
    assert registry.state == VisionRoutingState.LOCAL_CPU_OCR

    page_res = asyncio.run(registry.parse_page_with_fallback(_pil_to_png_bytes(img), page_no=1, use_cache=False))
    assert page_res.provider_kind == VisionProviderKind.LOCAL_OCR
    assert page_res.bbox_precision == BBoxPrecision.EXACT_ELEMENT
    assert page_res.degraded is False

    furniture_blocks = [blk for blk in page_res.blocks if blk.kind == "furniture"]
    assert furniture_blocks, f"预期检出页眉/页脚 furniture 块，实际块类型: {[(b.kind, b.text[:16]) for b in page_res.blocks]}"
    for fblk in furniture_blocks:
        assert fblk.bbox is not None
        assert len(fblk.bbox) == 4
        assert all(0 <= v <= 1000 for v in fblk.bbox)
        assert fblk.bbox[3] <= 120 or fblk.bbox[1] >= 880

    plain = page_res.plain_text()
    markdown = page_res.to_markdown()
    assert "LEFT-8801" in plain
    assert "RIGHT-9902" in plain
    assert plain.index("LEFT-8801") < plain.index("RIGHT-9902")
    assert any(blk.kind == "heading" for blk in page_res.blocks)
    # furniture 块文本被 plain_text() 与 to_markdown() 自动排除
    for fblk in furniture_blocks:
        f_txt = fblk.text.strip()
        if f_txt:
            assert f_txt not in plain
            assert f_txt not in markdown


def test_pr39_ac03_high_res_foveation_boundary_line_protection_and_tensor_budget() -> None:
    """PR39-AC03: 3200x4400 密集小字原生对焦优于整页压缩、跨界行完整不双读、压低预算触发平滑降级且严不越界。"""
    w, h = 3200, 4400
    img = Image.new("RGB", (w, h), (255, 255, 255))
    draw = ImageDraw.Draw(img)
    small_font = _load_cjk_font(26)

    # 在 3200x4400 上绘制高密度细小文字，且特意在内部切线 y=1467 与 x=1600 处放置跨边界文字行
    tiny_font = _load_cjk_font(18)
    draw.text((160, 260), "高分辨率左栏样本：精确指标 ALPHA-3901 数值 98.765%", fill=(18, 18, 18), font=small_font)
    draw.text((1780, 260), "高分辨率右栏样本：精确指标 BETA-3902 数值 12.345%", fill=(18, 18, 18), font=small_font)
    draw.text((160, 360), "微字号对照样本：TINY-4401 小数 0.00875 精密校验", fill=(18, 18, 18), font=tiny_font)
    draw.text((1780, 360), "微字号对照样本：TINY-4402 小数 3.14159 精密校验", fill=(18, 18, 18), font=tiny_font)
    # 故意跨垂直中缝 x=1600（与水平切线 y=1467 附近）的通栏小字行，验证补裁不断字不双读
    cross_x_text = "跨垂直切线通栏核验行：编号 CROSS-X-7749 完整无截断无双读确认"
    draw.text((1120, 1100), cross_x_text, fill=(18, 18, 18), font=small_font)
    cross_y_text = "跨水平切线核验行：编号 CROSS-Y-8851 位于切线中心不丢失"
    draw.text((160, 1456), cross_y_text, fill=(18, 18, 18), font=small_font)
    # 底部行，用于验证预算耗尽后回退基线仍不崩溃
    draw.text((160, 3850), "页底常规核验行：BOTTOM-9920", fill=(18, 18, 18), font=small_font)

    hi_res_png = _pil_to_png_bytes(img)

    # 对照组：整页 2000px 压缩放基线（max_crops=0）
    baseline_only = run_local_ocr(
        hi_res_png,
        offline_strict=True,
        layout_enabled=False,
        det_area_budget=DEFAULT_DET_AREA_BUDGET,
        rec_area_budget=DEFAULT_REC_AREA_BUDGET,
        max_crops=0,
    )
    assert baseline_only.crops_used == 0
    assert baseline_only.budget_degraded is True
    joined_base = "\n".join(ln.text for ln in baseline_only.lines)

    # 1. 正常预算下执行原生分辨率对焦（关闭 layout 以确定性测试整页 2x3 核心网格切分与跨切线补裁）
    foveated_res = run_local_ocr(
        hi_res_png,
        offline_strict=True,
        layout_enabled=False,
        det_area_budget=20_000_000,
        rec_area_budget=DEFAULT_REC_AREA_BUDGET,
        max_crops=DEFAULT_MAX_CROPS,
        page_deadline_ms=DEFAULT_PAGE_DEADLINE_MS,
    )
    assert foveated_res.crops_used >= 2
    assert foveated_res.det_area_used <= 20_000_000
    assert foveated_res.rec_area_used <= DEFAULT_REC_AREA_BUDGET
    assert foveated_res.crops_used <= DEFAULT_MAX_CROPS
    joined_fov = "\n".join(ln.text for ln in foveated_res.lines)
    targets = ("ALPHA-3901", "98.765%", "BETA-3902", "12.345%", "TINY-4401", "0.00875", "TINY-4402", "3.14159", "CROSS-X-7749", "CROSS-Y-8851")
    fov_hits = sum(1 for t in targets if t in joined_fov)
    base_hits = sum(1 for t in targets if t in joined_base)
    assert fov_hits == len(targets), f"原生对焦缺失关键小字: {joined_fov}"
    assert fov_hits >= base_hits
    assert "0.00875" in joined_fov
    assert "3.14159" in joined_fov
    # 跨垂直与水平内部切线的文字完整恢复且仅出现一次（无截断、无双读）
    assert "CROSS-X-7749" in joined_fov
    assert "完整无截断无双读确认" in joined_fov
    assert joined_fov.count("CROSS-X-7749") == 1
    assert "CROSS-Y-8851" in joined_fov
    assert joined_fov.count("CROSS-Y-8851") == 1

    # 2. 联合去重绝不误删不同位置的合法重复字段（例如表格中多次出现的“合格”）
    dup_samples = [
        _UprightOcrLine("合格", ((100.0, 100.0), (180.0, 100.0), (180.0, 130.0), (100.0, 130.0)), (100.0, 100.0, 180.0, 130.0), 0.95, 1),
        _UprightOcrLine("合格", ((100.0, 180.0), (180.0, 180.0), (180.0, 210.0), (100.0, 210.0)), (100.0, 180.0, 180.0, 210.0), 0.96, 1),
        _UprightOcrLine("合格", ((102.0, 101.0), (179.0, 101.0), (179.0, 129.0), (102.0, 129.0)), (102.0, 101.0, 179.0, 129.0), 0.88, 0),
    ]
    deduped = _deduplicate_ocr_lines(dup_samples)
    assert len(deduped) == 2
    assert [ln.text for ln in deduped] == ["合格", "合格"]

    # 3. 压低 det_area_budget：严格不超预算，平滑降级并标记 budget_degraded=True
    tight_det_budget = 1_500_000
    det_limited = run_local_ocr(
        hi_res_png,
        offline_strict=True,
        layout_enabled=False,
        det_area_budget=tight_det_budget,
        rec_area_budget=DEFAULT_REC_AREA_BUDGET,
        max_crops=DEFAULT_MAX_CROPS,
    )
    assert det_limited.budget_degraded is True
    assert det_limited.det_area_used <= tight_det_budget

    # 4. 压低 max_crops=1：严格不超裁片上限，触发优雅降级并标记 budget_degraded=True
    crop_limited = run_local_ocr(
        hi_res_png,
        offline_strict=True,
        layout_enabled=False,
        det_area_budget=DEFAULT_DET_AREA_BUDGET,
        rec_area_budget=DEFAULT_REC_AREA_BUDGET,
        max_crops=1,
    )
    assert crop_limited.budget_degraded is True
    assert crop_limited.crops_used <= 1
    assert crop_limited.lines  # 基线结果仍平滑交付

    # 5. P1-2 反例：压低 rec_area_budget = 48 * 320 跑 5 行短文本，spy 实际 ONNX infer_argmax 张量面积严格不超预算
    short5_img = Image.new("RGB", (600, 420), (255, 255, 255))
    s5_draw = ImageDraw.Draw(short5_img)
    s5_font = _load_cjk_font(28)
    for row_i, word in enumerate(("甲一", "乙二", "丙三", "丁四", "戊五")):
        s5_draw.text((40, 25 + row_i * 74), word, fill=(15, 15, 15), font=s5_font)
    short5_png = _pil_to_png_bytes(short5_img)

    tight_rec_budget = 48 * 320
    real_engine = get_local_ocr_engine(offline_strict=True)
    rec_model = real_engine._load_rec_model()
    orig_infer = rec_model.session.infer_argmax
    observed_rec_tensor_area = 0

    def _spy_infer_argmax(batch_tensor: np.ndarray) -> Any:
        nonlocal observed_rec_tensor_area
        observed_rec_tensor_area += int(batch_tensor.shape[0]) * int(batch_tensor.shape[2]) * int(batch_tensor.shape[3])
        return orig_infer(batch_tensor)

    with patch.object(rec_model.session, "infer_argmax", side_effect=_spy_infer_argmax):
        rec_limited = run_local_ocr(
            short5_png,
            offline_strict=True,
            layout_enabled=False,
            det_area_budget=DEFAULT_DET_AREA_BUDGET,
            rec_area_budget=tight_rec_budget,
            max_crops=DEFAULT_MAX_CROPS,
        )
    assert rec_limited.budget_degraded is True
    assert observed_rec_tensor_area > 0
    assert observed_rec_tensor_area <= tight_rec_budget
    assert rec_limited.rec_area_used <= tight_rec_budget
    assert rec_limited.rec_area_used == observed_rec_tensor_area

    # 6. P1-3 反例：1000x3200（内部切线 y=1600）亚像素质心抖动（顶片 cy=1600.3、底片 cy=1599.7）必触发补裁且不丢行
    jitter_rgb = np.full((3200, 1000, 3), 255, dtype=np.uint8)
    baseline_jitter = [
        _UprightOcrLine(
            "跨切线亚像素抖动核验行",
            ((120.0, 1588.0), (860.0, 1588.0), (860.0, 1612.0), (120.0, 1612.0)),
            (120.0, 1588.0, 860.0, 1612.0),
            0.91,
            0,
        ),
    ]
    strip_recrop_called = 0

    def _fake_crop_runner(
        _engine: Any,
        _rgb_crop: np.ndarray,
        *,
        offset_x: int,
        offset_y: int,
        max_side_len: int,
        budget: _PageOcrBudget,
        medium_rec: Any,
        source_rank: int,
        allow_shrink_to_budget: bool = False,
    ) -> tuple[list[_UprightOcrLine], bool]:
        nonlocal strip_recrop_called
        del _engine, _rgb_crop, offset_x, max_side_len, budget, medium_rec, allow_shrink_to_budget
        if source_rank == 2:
            strip_recrop_called += 1
            return (
                [
                    _UprightOcrLine(
                        "跨切线亚像素抖动核验行",
                        ((120.0, 1588.0), (860.0, 1588.0), (860.0, 1612.0), (120.0, 1612.0)),
                        (120.0, 1588.0, 860.0, 1612.0),
                        0.98,
                        2,
                    ),
                ],
                True,
            )
        if offset_y == 0:
            # 顶片核心 [0, 1600)：检测框下移 +0.3px -> cy=1600.3 >= 1600（落出顶片核心）
            return (
                [
                    _UprightOcrLine(
                        "跨切线亚像素抖动核验行",
                        ((120.0, 1588.3), (860.0, 1588.3), (860.0, 1612.3), (120.0, 1612.3)),
                        (120.0, 1588.3, 860.0, 1612.3),
                        0.95,
                        1,
                    ),
                ],
                True,
            )
        # 底片核心 [1600, 3200]：检测框上移 -0.3px -> cy=1599.7 < 1600（落出底片核心）
        return (
            [
                _UprightOcrLine(
                    "跨切线亚像素抖动核验行",
                    ((120.0, 1587.7), (860.0, 1587.7), (860.0, 1611.7), (120.0, 1611.7)),
                    (120.0, 1587.7, 860.0, 1611.7),
                    0.95,
                    1,
                ),
            ],
            True,
        )

    import time

    with patch.object(local_ocr, "_run_det_ribbon_rec_on_crop", side_effect=_fake_crop_runner):
        # 6a. 预算充足：必触发 boundary_lines 补裁，且最终仅保留 1 条完整行
        b_ok = _PageOcrBudget(DEFAULT_DET_AREA_BUDGET, DEFAULT_REC_AREA_BUDGET, 8, time.monotonic() + 30.0)
        res_jitter_ok = _run_foveated_ocr(object(), jitter_rgb, baseline_jitter, [], budget=b_ok, medium_rec=None)
        assert strip_recrop_called == 1
        assert [ln.text for ln in res_jitter_ok] == ["跨切线亚像素抖动核验行"]

        # 6b. 预算刚好耗尽于双片后（max_crops=2，无法执行补裁）：回退保留跨界候选与基线行去重，绝不丢行
        strip_recrop_called = 0
        b_tight = _PageOcrBudget(DEFAULT_DET_AREA_BUDGET, DEFAULT_REC_AREA_BUDGET, 2, time.monotonic() + 30.0)
        res_jitter_tight = _run_foveated_ocr(object(), jitter_rgb, baseline_jitter, [], budget=b_tight, medium_rec=None)
        assert strip_recrop_called == 0
        assert b_tight.degraded is True
        assert [ln.text for ln in res_jitter_tight] == ["跨切线亚像素抖动核验行"]

    # 6c. P1-3-Residual 反例：3200x1000 垂直切线 x=1600、max_crops=2 预算耗尽，完整基线行提升至 source_rank=2 淘汰两侧截断残片
    xcut_rgb = np.full((1000, 3200, 3), 255, dtype=np.uint8)
    baseline_xcut = [
        _UprightOcrLine(
            "CROSS-LEFT-HALF-RIGHT-HALF-END",
            ((1100.0, 488.0), (2100.0, 488.0), (2100.0, 512.0), (1100.0, 512.0)),
            (1100.0, 488.0, 2100.0, 512.0),
            0.90,
            0,
        ),
    ]

    def _fake_xcut_crop_runner(
        _engine: Any,
        _rgb_crop: np.ndarray,
        *,
        offset_x: int,
        offset_y: int,
        max_side_len: int,
        budget: _PageOcrBudget,
        medium_rec: Any,
        source_rank: int,
        allow_shrink_to_budget: bool = False,
    ) -> tuple[list[_UprightOcrLine], bool]:
        del _engine, _rgb_crop, offset_y, max_side_len, budget, medium_rec, source_rank, allow_shrink_to_budget
        if offset_x == 0:
            return (
                [
                    _UprightOcrLine(
                        "CROSS-LEFT-HALF",
                        ((1100.0, 488.0), (1728.0, 488.0), (1728.0, 512.0), (1100.0, 512.0)),
                        (1100.0, 488.0, 1728.0, 512.0),
                        0.96,
                        1,
                    ),
                ],
                True,
            )
        return (
            [
                _UprightOcrLine(
                    "RIGHT-HALF-END",
                    ((1472.0, 488.0), (2100.0, 488.0), (2100.0, 512.0), (1472.0, 512.0)),
                    (1472.0, 488.0, 2100.0, 512.0),
                    0.96,
                    1,
                ),
            ],
            True,
        )

    with patch.object(local_ocr, "_run_det_ribbon_rec_on_crop", side_effect=_fake_xcut_crop_runner):
        b_xcut_tight = _PageOcrBudget(DEFAULT_DET_AREA_BUDGET, DEFAULT_REC_AREA_BUDGET, 2, time.monotonic() + 30.0)
        res_xcut = _run_foveated_ocr(object(), xcut_rgb, baseline_xcut, [], budget=b_xcut_tight, medium_rec=None)
        assert b_xcut_tight.degraded is True
        assert [ln.text for ln in res_xcut] == ["CROSS-LEFT-HALF-RIGHT-HALF-END"]

    # 7. P2-1 反例：页级截止时间 1ms 触发超时降级（budget_degraded=True、跳过高密对焦）并返回有效基线结果
    deadline_res = run_local_ocr(
        hi_res_png,
        offline_strict=True,
        layout_enabled=False,
        det_area_budget=DEFAULT_DET_AREA_BUDGET,
        rec_area_budget=DEFAULT_REC_AREA_BUDGET,
        max_crops=DEFAULT_MAX_CROPS,
        page_deadline_ms=1,
    )
    assert deadline_res.budget_degraded is True
    assert deadline_res.crops_used == 0
    assert deadline_res.lines
    assert any("ALPHA-3901" in ln.text or "BOTTOM-9920" in ln.text for ln in deadline_res.lines)


def test_pr39_ac04_scanned_table_lynxtsr_single_assignment_fallback_and_offline_fail_fast(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PR39-AC04: 3x3 合并表 + 跨列整行拆分单次归属、单列/非法/无权重安全降级不造假表、显式损坏路径快抛不可用错误。"""
    # 渲染真实带边框的 3x3 含合并格扫描表格图像（Row 0 前两列 colspan=2，Col 0 后两行 rowspan=2）
    tw, th = 600, 260
    tbl_img = Image.new("RGB", (tw, th), (255, 255, 255))
    tdraw = ImageDraw.Draw(tbl_img)
    tdraw.rectangle((10, 10, 590, 190), outline=(20, 20, 20), width=3)
    tdraw.line([(10, 70), (590, 70)], fill=(20, 20, 20), width=2)
    tdraw.line([(200, 130), (590, 130)], fill=(20, 20, 20), width=2)
    tdraw.line([(200, 70), (200, 190)], fill=(20, 20, 20), width=2)
    tdraw.line([(400, 10), (400, 190)], fill=(20, 20, 20), width=2)
    crop_rgb = np.asarray(tbl_img, dtype=np.uint8)

    # 构造 3x3 LynxTable（OTSL 编码：0=START, 1=LEFT, 2=UP；row 0: colspan=2 + col 2; col 0 rows 1..2: rowspan=2）
    grid_3x3 = np.array(
        [
            [0, 1, 0],
            [0, 0, 0],
            [2, 0, 0],
        ],
        dtype=np.int64,
    )
    merged_table = LynxTable(
        grid=grid_3x3,
        row_edges=[10.0, 70.0, 130.0, 190.0],
        col_edges=[10.0, 200.0, 400.0, 590.0],
    )

    class _MockTableReader:
        def __init__(self, result_table: LynxTable | None) -> None:
            self._table = result_table

        def read(self, _image: Image.Image) -> LynxTable | None:
            return self._table

    # 构造 OCR 词元框，其中 Row 1 与 Row 2 故意包含跨多列的整行 OCR 框，以及一条落在网格底线外的表注
    ocr_lines_local = [
        ((30.0, 22.0, 360.0, 56.0), "核心指标汇总"),  # 跨合并表头 (0, 0, colspan=2)，严禁拆开
        ((430.0, 22.0, 560.0, 56.0), "备注说明"),
        ((30.0, 105.0, 160.0, 145.0), "华东大区"),  # rowspan=2
        ((215.0, 82.0, 570.0, 118.0), "98.5% 达标"),  # 跨 col 1 与 col 2 的整行 OCR 框！
        ((215.0, 142.0, 570.0, 178.0), "99.1% 优秀"),  # 跨 col 1 与 col 2 的整行 OCR 框！
        ((20.0, 212.0, 320.0, 242.0), "注：数据统计口径为年度均值"),  # 表外附注，必须守恒保留
    ]

    with patch.object(local_ocr, "get_optional_table_engine", return_value=(_MockTableReader(merged_table), threading.Lock())):
        extracted = extract_scanned_table_grid(crop_rgb, ocr_lines_local, offline_strict=True)
    assert extracted is not None
    grid, notes = extracted
    assert (grid.num_rows, grid.num_cols) == (3, 3)

    cell_by_pos = {(c.row, c.col): c for c in grid.cells}
    assert cell_by_pos[(0, 0)].col_span == 2
    assert cell_by_pos[(0, 0)].text == "核心指标汇总"
    assert cell_by_pos[(0, 2)].text == "备注说明"
    assert cell_by_pos[(1, 0)].row_span == 2
    assert cell_by_pos[(1, 0)].text == "华东大区"
    # 关键：跨列整行框按列拆分为唯一子单元，严禁整行文本被复制填入多格！
    assert cell_by_pos[(1, 1)].text == "98.5%"
    assert cell_by_pos[(1, 2)].text == "达标"
    assert cell_by_pos[(2, 1)].text == "99.1%"
    assert cell_by_pos[(2, 2)].text == "优秀"
    all_cell_texts = [c.text for c in grid.cells]
    assert sum("98.5%" in t for t in all_cell_texts) == 1
    assert sum("达标" in t for t in all_cell_texts) == 1
    assert sum("99.1%" in t for t in all_cell_texts) == 1
    assert sum("优秀" in t for t in all_cell_texts) == 1
    # 未归属表内附注守恒保留
    assert [txt for _, txt in notes] == ["注：数据统计口径为年度均值"]

    # 端到端通过 LocalRapidOCRProvider.parse_page()（真实 RapidOCR + 表格区 OCR 行注入）验证产出合法 VisionBlock(kind="table") 与附注块
    table_upright_lines = [
        _UprightOcrLine(
            text=txt,
            polygon_px=((bx0, by0), (bx1, by0), (bx1, by1), (bx0, by1)),
            bbox_px=(bx0, by0, bx1, by1),
            confidence=0.96,
        )
        for (bx0, by0, bx1, by1), txt in ocr_lines_local
    ]

    def _mock_table_crop_lines(*_args: Any, **_kwargs: Any) -> tuple[list[_UprightOcrLine], bool]:
        return (list(table_upright_lines), True)

    full_table_region = [LayoutRegion(label="table", bbox_norm=[0, 0, 1000, 1000], score=0.95)]
    provider = LocalRapidOCRProvider(offline_strict=True)
    with (
        patch.object(local_ocr, "_run_det_ribbon_rec_on_crop", side_effect=_mock_table_crop_lines),
        patch.object(local_ocr, "detect_page_layout_regions", return_value=full_table_region),
        patch.object(local_ocr, "get_optional_table_engine", return_value=(_MockTableReader(merged_table), threading.Lock())),
    ):
        spi_page = asyncio.run(provider.parse_page(_pil_to_png_bytes(tbl_img), page_no=1))

    # 纯白无墨迹空白图即使 LynxTSR 输出假网格也必须被视觉证据守卫拦截
    white_rgb = np.full((th, tw, 3), 255, dtype=np.uint8)
    with patch.object(local_ocr, "get_optional_table_engine", return_value=(_MockTableReader(merged_table), threading.Lock())):
        assert extract_scanned_table_grid(white_rgb, ocr_lines_local, offline_strict=True) is None

    tbl_blocks = spi_page.table_blocks()
    assert len(tbl_blocks) == 1
    t_blk = tbl_blocks[0]
    assert t_blk.kind == "table"
    assert 'colspan="2"' in t_blk.html
    assert 'rowspan="2"' in t_blk.html
    assert len(t_blk.table_rows) == 3
    assert t_blk.table_span_meta is not None
    assert t_blk.table_span_meta["num_rows"] == 3
    assert t_blk.table_span_meta["num_cols"] == 3
    assert "98.5%" in t_blk.text
    assert "达标" in t_blk.text
    # 表外附注以紧随 paragraph 块保留在 plain_text() 中
    assert "注：数据统计口径为年度均值" in spi_page.plain_text()

    # 2. 单列/非法网格/假表正文/无权重场景：安全降级为有序 paragraph 块，绝不伪造假表
    one_col = LynxTable(
        grid=np.zeros((3, 1), dtype=np.int64),
        row_edges=[10.0, 70.0, 130.0, 190.0],
        col_edges=[10.0, 590.0],
    )
    non_monotonic = LynxTable(
        grid=np.zeros((2, 2), dtype=np.int64),
        row_edges=[10.0, 130.0, 70.0],  # 乱序非法边界
        col_edges=[10.0, 200.0, 590.0],
    )
    for invalid_tbl in (one_col, non_monotonic):
        with patch.object(local_ocr, "get_optional_table_engine", return_value=(_MockTableReader(invalid_tbl), threading.Lock())):
            assert extract_scanned_table_grid(crop_rgb, ocr_lines_local, offline_strict=True) is None

    # 纯连续正文（无表线、无列空白缝）喂入假 2x2 网格时，视觉与形态学交叉校验必须拒绝，绝不造假表
    prose_img = Image.new("RGB", (600, 180), (255, 255, 255))
    pdraw = ImageDraw.Draw(prose_img)
    pfont = _load_cjk_font(24)
    pdraw.text((20, 30), "这是一段连续无分栏无表格线的纯中文正文段落内容示例", fill=(15, 15, 15), font=pfont)
    pdraw.text((20, 95), "所有字符连续铺满整行中间不存在空白列缝与表格框线", fill=(15, 15, 15), font=pfont)
    prose_rgb = np.asarray(prose_img, dtype=np.uint8)
    fake_2x2 = LynxTable(
        grid=np.zeros((2, 2), dtype=np.int64),
        row_edges=[10.0, 80.0, 160.0],
        col_edges=[10.0, 300.0, 590.0],
    )
    prose_lines = [
        ((20.0, 30.0, 580.0, 62.0), "这是一段连续无分栏无表格线的纯中文正文段落内容示例"),
        ((20.0, 95.0, 580.0, 127.0), "所有字符连续铺满整行中间不存在空白列缝与表格框线"),
    ]
    with patch.object(local_ocr, "get_optional_table_engine", return_value=(_MockTableReader(fake_2x2), threading.Lock())):
        assert extract_scanned_table_grid(prose_rgb, prose_lines, offline_strict=True) is None

    # 英文连续正文（含空格但无表线且无真实列空白缝）同样必须被拒绝
    en_prose_img = Image.new("RGB", (600, 180), (255, 255, 255))
    epdraw = ImageDraw.Draw(en_prose_img)
    epdraw.text((20, 30), "This is a continuous English paragraph without column gaps.", fill=(15, 15, 15), font=pfont)
    epdraw.text((20, 95), "Every word flows continuously across the center without gutters.", fill=(15, 15, 15), font=pfont)
    en_prose_rgb = np.asarray(en_prose_img, dtype=np.uint8)
    en_prose_lines = [
        ((20.0, 30.0, 580.0, 62.0), "This is a continuous English paragraph without column gaps."),
        ((20.0, 95.0, 580.0, 127.0), "Every word flows continuously across the center without gutters."),
    ]
    with patch.object(local_ocr, "get_optional_table_engine", return_value=(_MockTableReader(fake_2x2), threading.Lock())):
        assert extract_scanned_table_grid(en_prose_rgb, en_prose_lines, offline_strict=True) is None

    # 无 LynxTSR 本地权重且未显式配置路径：安全返回 None，通过 SPI 降级为有序 paragraph 块且零丢字
    monkeypatch.delenv("LYNXTSR_WEIGHTS", raising=False)
    monkeypatch.setattr(onnx_layout_table, "_default_table_model_dir", lambda: None)
    assert get_optional_table_engine(model_dir="", offline_strict=True) is None
    with (
        patch.object(local_ocr, "_run_det_ribbon_rec_on_crop", side_effect=_mock_table_crop_lines),
        patch.object(local_ocr, "detect_page_layout_regions", return_value=full_table_region),
    ):
        fallback_page = asyncio.run(provider.parse_page(_pil_to_png_bytes(tbl_img), page_no=1))
    assert fallback_page.table_blocks() == []
    assert all(blk.kind == "paragraph" for blk in fallback_page.blocks)
    fallback_plain = fallback_page.plain_text()
    assert "核心指标汇总" in fallback_plain
    assert "98.5%" in fallback_plain
    assert "99.1%" in fallback_plain

    # 4. P1-4 反例：2 行 6 列有线表 + 跨全行 OCR 框，6 列全部独立归属无首尾粘连无空列
    t6_w, t6_h = 620, 140
    t6_img = Image.new("RGB", (t6_w, t6_h), (255, 255, 255))
    t6_draw = ImageDraw.Draw(t6_img)
    t6_draw.rectangle((10, 10, 610, 130), outline=(20, 20, 20), width=3)
    t6_draw.line([(10, 70), (610, 70)], fill=(20, 20, 20), width=2)
    for col_x in (110, 210, 310, 410, 510):
        t6_draw.line([(col_x, 10), (col_x, 130)], fill=(20, 20, 20), width=2)
    t6_rgb = np.asarray(t6_img, dtype=np.uint8)
    six_col_table = LynxTable(
        grid=np.zeros((2, 6), dtype=np.int64),
        row_edges=[10.0, 70.0, 130.0],
        col_edges=[10.0, 110.0, 210.0, 310.0, 410.0, 510.0, 610.0],
    )
    six_col_lines = [
        ((20.0, 24.0, 600.0, 54.0), "科目 一季 二季 三季 四季 全年"),
        ((20.0, 84.0, 600.0, 114.0), "营收 100 200 300 400 1000"),
    ]
    with patch.object(local_ocr, "get_optional_table_engine", return_value=(_MockTableReader(six_col_table), threading.Lock())):
        six_extracted = extract_scanned_table_grid(t6_rgb, six_col_lines, offline_strict=True)
    assert six_extracted is not None
    six_grid, six_notes = six_extracted
    assert six_notes == []
    assert (six_grid.num_rows, six_grid.num_cols) == (2, 6)
    assert six_grid.to_expanded_rows() == [
        ["科目", "一季", "二季", "三季", "四季", "全年"],
        ["营收", "100", "200", "300", "400", "1000"],
    ]

    # 3. 显式损坏 table_model_dir + offline_strict=True：快抛 FileNotFoundError -> VisionProviderUnavailableError
    broken_dir = tmp_path / "broken_lynxtsr"
    broken_dir.mkdir()
    (broken_dir / "eyes_splitter.onnx").write_bytes(b"")  # 0 字节损坏文件
    broken_provider = LocalRapidOCRProvider(table_model_dir=str(broken_dir), offline_strict=True)
    with (
        patch.object(local_ocr, "_run_det_ribbon_rec_on_crop", side_effect=_mock_table_crop_lines),
        patch.object(local_ocr, "detect_page_layout_regions", return_value=full_table_region),
        pytest.raises(VisionProviderUnavailableError, match="LynxTSR"),
    ):
        asyncio.run(broken_provider.parse_page(_pil_to_png_bytes(tbl_img), page_no=1))


def test_pr39_ac05_settings_forwarding_and_strict_gpu_exclusivity(tmp_path: Path) -> None:
    """PR39-AC05: BaseConfig 新增预算参数正确透传至 LocalRapidOCRProvider，且远端 GPU 互斥 100% 保持。"""
    custom_layout = str(tmp_path / "custom_layout.onnx")
    custom_table_dir = str(tmp_path / "custom_table_dir")
    cfg_local = BaseConfig(
        ENV="test",
        VISION_LOCAL_OCR_LAYOUT_ENABLED=False,
        VISION_LOCAL_OCR_DET_AREA_BUDGET=8_000_000,
        VISION_LOCAL_OCR_REC_AREA_BUDGET=2_500_000,
        VISION_LOCAL_OCR_MAX_CROPS=12,
        VISION_LOCAL_OCR_PAGE_DEADLINE_MS=15_000,
        PDF_ONNX_LAYOUT_MODEL_PATH=custom_layout,
        PDF_ONNX_TABLE_MODEL_DIR=custom_table_dir,
    )
    reg_local = VisionProviderRegistry.from_settings(cfg_local)
    assert reg_local.state == VisionRoutingState.LOCAL_CPU_OCR
    provider = reg_local.get(VisionProviderKind.LOCAL_OCR)
    assert isinstance(provider, LocalRapidOCRProvider)
    assert provider.layout_enabled is False
    assert provider.det_area_budget == 8_000_000
    assert provider.rec_area_budget == 2_500_000
    assert provider.max_crops == 12
    assert provider.page_deadline_ms == 15_000
    assert provider.layout_model_path == custom_layout
    assert provider.table_model_dir == custom_table_dir

    # P1-2: VISION_LOCAL_OCR_MAX_CROPS=0 必须精确透传为 0，禁止被 `or DEFAULT_MAX_CROPS` 静默覆盖为 24
    cfg_zero_crops = BaseConfig(ENV="test", VISION_LOCAL_OCR_MAX_CROPS=0)
    reg_zero = VisionProviderRegistry.from_settings(cfg_zero_crops)
    zero_provider = reg_zero.get(VisionProviderKind.LOCAL_OCR)
    assert isinstance(zero_provider, LocalRapidOCRProvider)
    assert zero_provider.max_crops == 0

    # 校验 PR38 弧长条带展开在 run_local_ocr 主链路中生效（弯曲圆弧行输出密集多边形并准确识别）
    import math

    arc_text = "合同编号 HT-2027-3908 弧长展开核验"
    arc_font = _load_cjk_font(34)
    arc_img = Image.new("RGB", (1000, 440), (255, 255, 255))
    tmp_d = ImageDraw.Draw(arc_img)
    advs = [max(12, int(tmp_d.textbbox((0, 0), ch, font=arc_font)[2] - tmp_d.textbbox((0, 0), ch, font=arc_font)[0]) + 4) for ch in arc_text]
    arc_r, arc_cx, arc_cy = 400.0, 500.0, 515.0
    s_cur = -float(sum(advs)) / 2.0
    for ch, adv in zip(arc_text, advs, strict=True):
        th = (s_cur + adv / 2.0) / arc_r
        px = arc_cx + arc_r * math.sin(th)
        py = arc_cy - arc_r * math.cos(th)
        patch_ch = Image.new("RGBA", (88, 88), (255, 255, 255, 0))
        pd = ImageDraw.Draw(patch_ch)
        bb = pd.textbbox((0, 0), ch, font=arc_font)
        pd.text((44.0 - (bb[2] - bb[0]) / 2.0 - bb[0], 44.0 - (bb[3] - bb[1]) / 2.0 - bb[1]), ch, fill=(15, 15, 15, 255), font=arc_font)
        rot_ch = patch_ch.rotate(-math.degrees(th), resample=Image.Resampling.BICUBIC)
        arc_img.paste(rot_ch, (round(px - 44.0), round(py - 44.0)), rot_ch)
        s_cur += float(adv)

    arc_res = run_local_ocr(_pil_to_png_bytes(arc_img), offline_strict=True, layout_enabled=False)
    assert arc_res.illumination_flattened is False
    assert any("HT-2027-3908" in ln.text for ln in arc_res.lines), f"弯曲行识别失败: {[ln.text for ln in arc_res.lines]}"
    assert any(len(ln.polygon) >= 12 for ln in arc_res.lines)

    # 任意远端 GPU 视觉配置存在时，local_ocr 严格不可注册且不参与回退
    cfg_gpu = BaseConfig(
        ENV="test",
        VISION_PADDLEOCR_BASE_URL="http://paddle.internal:8000",
        VISION_LOCAL_OCR_ENABLED=True,
        VISION_LOCAL_OCR_LAYOUT_ENABLED=True,
    )
    assert "local_ocr" not in cfg_gpu.configured_vision_providers()
    reg_gpu = VisionProviderRegistry.from_settings(cfg_gpu)
    assert reg_gpu.get(VisionProviderKind.LOCAL_OCR) is None
    assert reg_gpu.list_kinds() == [VisionProviderKind.PADDLEOCR]
    mixed = VisionProviderRegistry([PaddleOCRProvider(base_url="http://paddle.internal:8000"), provider])
    assert mixed.list_kinds() == [VisionProviderKind.PADDLEOCR]
