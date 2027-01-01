# -*- coding: utf-8 -*-
"""P0/P1 回归测试：PaddleOCR 单图坐标、PP-DocLayoutV4 标签与探针联动、裁切元素单步提取及 KbChunkEvidence 去重。"""

from __future__ import annotations

import asyncio
import base64
import io
import sqlite3
from pathlib import Path
from typing import Any

import pikepdf
import pytest
from alembic import command
from alembic.config import Config
from fastapi.testclient import TestClient
from PIL import Image
from sqlalchemy import select

from app.components.parsing import _vision_page_result_to_resolved
from app.core.config import BaseConfig
from app.core.custom_exception import CustomException, QoSDeferred
from app.core.enums import BBoxPrecision, CircuitCompartment, CircuitState, ContentLayer, QoSPriority, VisionProviderKind
from app.db import session as db_session
from app.documents.decoders import slice_sub_pdf
from app.documents.structure_analyzer import repair_dom_structure
from app.documents.window_runner import _WindowedDOMAccumulator
from app.integrations.model_gateway import ModelGatewayHTTPError
from app.integrations.qos import (
    CompartmentCircuitBreaker,
    QoSGovernor,
    WeightedLeaseSemaphore,
    WindowedMinRttAimd,
)
from app.integrations.storage import RustFSClient
from app.integrations.vision_spi import (
    MinerUProvider,
    PaddleOCRProvider,
    QwenVlmFallbackProvider,
    VisionBlock,
    VisionPageResult,
    VisionProviderRegistry,
    build_vision_cache_key,
    compute_image_sha256,
    escape_markdown_table_cell,
    render_vision_table_markdown,
)
from app.models.document import KbChunkEvidence
from app.pipelines.contracts import ChunkRecord, DocumentPage, DOMNode, SourceRef, UnifiedDOM
from app.retrieval.hybrid_recall import hydrate_chunk_from_mapping
from app.services.evidence.search import _hydrate_evidences_from_pg
from app.services.publication.mutations import upsert_build_chunk_evidences_in_tx
from app.utils.evidence_text import encode_evidence_raw_text, resolve_evidence_raw_text
from app.utils.uuid_tools import deterministic_uuid5
from tests.fakes.vision_fake import (
    FakeMineruClient,
    decode_paddle_payload_page_count,
    paddle_block,
    paddle_layout_response,
    paddle_single_image_layout_response,
)
from tests.ingest_support import create_ingest_app

_REPO_ROOT = Path(__file__).resolve().parents[2]


def _make_png(size: tuple[int, int] = (800, 400), color: tuple[int, int, int] = (245, 245, 245)) -> bytes:
    """构造指定尺寸与颜色的 PNG 字节流。"""
    buf = io.BytesIO()
    Image.new("RGB", size, color).save(buf, format="PNG")
    return buf.getvalue()


def _make_blank_pdf(page_count: int) -> bytes:
    """使用 pikepdf 构造指定页数的空白 PDF。"""
    pdf = pikepdf.new()
    for _ in range(page_count):
        pdf.add_blank_page(page_size=(595, 842))
    buf = io.BytesIO()
    pdf.save(buf)
    return buf.getvalue()


def test_paddle_single_image_datainfo_and_pillow_fallback_preserve_exact_bboxes() -> None:
    """单图 fileType=1 响应不含 dataInfo.pages 时保留 EXACT_ELEMENT 坐标，缺失 dataInfo 时回退图像头尺寸。"""
    img_bytes = _make_png(size=(800, 400))

    # 1. 官方单图 dataInfo: {"type": "image", "width": 2000, "height": 1000}（无 pages 数组、prunedResult 无宽高）
    def _single_info_transport(_payload: dict[str, Any]) -> dict[str, Any]:
        return paddle_single_image_layout_response(
            [paddle_block("text", "单图精确坐标段落", [200, 100, 1400, 500])],
            width=2000,
            height=1000,
            include_data_info=True,
        )

    provider_info = PaddleOCRProvider(transport=_single_info_transport)
    res_info = asyncio.run(provider_info.parse_page(img_bytes, page_no=1, mime_type="image/png"))
    assert res_info.bbox_precision == BBoxPrecision.EXACT_ELEMENT
    assert res_info.blocks[0].bbox == [100, 100, 700, 500]
    assert res_info.blocks[0].polygon == [[100, 100], [700, 100], [700, 500], [100, 500]]

    # 2. 缺失 dataInfo 且 prunedResult 无宽高 -> 回退 Pillow 真实图像头 (800, 400)
    def _missing_info_transport(_payload: dict[str, Any]) -> dict[str, Any]:
        return paddle_single_image_layout_response(
            [paddle_block("text", "Pillow 兜底坐标", [80, 40, 400, 200])],
            include_data_info=False,
        )

    provider_fb = PaddleOCRProvider(transport=_missing_info_transport)
    res_fb = asyncio.run(provider_fb.parse_page(img_bytes, page_no=1, mime_type="image/png"))
    assert res_fb.bbox_precision == BBoxPrecision.EXACT_ELEMENT
    assert res_fb.blocks[0].bbox == [100, 100, 500, 500]
    assert res_fb.blocks[0].polygon == [[100, 100], [500, 100], [500, 500], [100, 500]]


def test_paddle_and_mineru_labels_toc_demotion_and_footnote_group_bbox() -> None:
    """补齐 PP-DocLayoutV4 number/content/vision_footnote 与 MinerU index/table_footnote，并验证标题前注脚不丢失。"""
    # 1. 纯目录页（PP-DocLayoutV4 content / MinerU index）在 has_content 中有效，并在 repair_dom_structure 中校准大纲且降级为 FURNITURE
    toc_text = "第1章 总则 ........ 1\n1.1 适用范围 ........ 2\n1.2 规范性引用文件 ........ 3"
    paddle_toc_provider = PaddleOCRProvider(
        transport=lambda _p: paddle_single_image_layout_response(
            [
                paddle_block("content", toc_text, [100, 100, 900, 500]),
                paddle_block("number", "- 1 -", [450, 940, 550, 980]),
            ],
            width=1000,
            height=1000,
        ),
    )
    toc_res = asyncio.run(paddle_toc_provider.parse_page(_make_png((1000, 1000)), page_no=1))
    assert toc_res.has_content() is True
    assert toc_res.blocks[0].kind == "toc"
    assert toc_res.blocks[1].kind == "furniture"
    assert toc_text in toc_res.plain_text()
    assert "- 1 -" not in toc_res.plain_text()

    mineru_toc_provider = MinerUProvider(
        mineru_client=FakeMineruClient(
            lambda _idx, _img: [
                {"type": "index", "bbox": [0.1, 0.1, 0.9, 0.5], "angle": 0, "content": toc_text},
                {"type": "doc_title", "bbox": [0.1, 0.02, 0.9, 0.08], "angle": 0, "content": "主文档标题"},
            ],
        ),
    )
    mineru_toc_res = asyncio.run(mineru_toc_provider.parse_page(_make_png((200, 200)), page_no=1))
    assert mineru_toc_res.blocks[0].kind == "toc"
    assert mineru_toc_res.blocks[1].kind == "heading"
    assert mineru_toc_res.blocks[1].level == 1

    toc_dom = UnifiedDOM(
        doc_title="目录校准测试",
        std_series_key=None,
        std_year=None,
        is_draft=False,
        root_nodes=[
            DOMNode(node_id="n-toc", parent_id=None, kind="toc", title="", text=toc_text, layer=ContentLayer.BODY, page_no=1),
            DOMNode(node_id="n-ch1", parent_id=None, kind="heading", title="第1章 总则", text="第1章 总则", level=1, page_no=1),
            DOMNode(node_id="n-s1", parent_id=None, kind="paragraph", title="", text="1.1 适用范围", page_no=2),
            DOMNode(node_id="n-p1", parent_id=None, kind="paragraph", title="", text="适用范围正文内容。", page_no=2),
            DOMNode(node_id="n-s2", parent_id=None, kind="paragraph", title="", text="1.2 规范性引用文件", page_no=3),
            DOMNode(node_id="n-p2", parent_id=None, kind="paragraph", title="", text="引用文件正文内容。", page_no=3),
        ],
    )
    stats = repair_dom_structure(toc_dom)
    assert stats["toc_demoted"] == 1
    assert stats["toc_calibrated_headings"] >= 2
    assert any(n.kind == "toc" and n.layer == ContentLayer.FURNITURE for n in toc_dom.root_nodes)
    chapter_node = next(n for n in toc_dom.root_nodes if n.kind == "heading" and n.title == "第1章 总则")
    child_headings = {(c.title, c.kind, c.level) for c in chapter_node.children if c.kind == "heading"}
    assert ("1.1 适用范围", "heading", 2) in child_headings
    assert ("1.2 规范性引用文件", "heading", 2) in child_headings

    # 2. table_title + table + vision_footnote（且紧随 heading）：保留上方 title，group_bbox 覆盖三者，注脚文本不丢失
    table_html = "<table><tr><th>项目</th><th>值</th></tr><tr><td>电压</td><td>110kV</td></tr></table>"
    paddle_tbl_provider = PaddleOCRProvider(
        transport=lambda _p: paddle_single_image_layout_response(
            [
                paddle_block("table_title", "表1-1 参数汇总", [100, 100, 900, 150]),
                paddle_block("table", table_html, [100, 160, 900, 500]),
                paddle_block("vision_footnote", "注：本表数值在 20℃ 环境下测得。", [100, 510, 900, 560]),
                paddle_block("paragraph_title", "1.2 下一章节", [100, 620, 900, 680]),
            ],
            width=1000,
            height=1000,
        ),
    )
    tbl_res = asyncio.run(paddle_tbl_provider.parse_page(_make_png((1000, 1000)), page_no=2))
    assert [b.kind for b in tbl_res.blocks] == ["caption", "table", "paragraph", "heading"]
    tbl_blk = tbl_res.blocks[1]
    assert tbl_blk.title == "表1-1 参数汇总"
    assert tbl_blk.group_bbox == [100, 100, 900, 560]

    # 3. MinerU table_footnote 同样并入 group_bbox 且紧跟 heading 不丢内容
    mineru_tbl_provider = MinerUProvider(
        mineru_client=FakeMineruClient(
            lambda _idx, _img: [
                {"type": "table_caption", "bbox": [0.1, 0.1, 0.9, 0.15], "angle": 0, "content": "表2-1 试验结果"},
                {"type": "table", "bbox": [0.1, 0.16, 0.9, 0.5], "angle": 0, "content": table_html},
                {"type": "table_footnote", "bbox": [0.1, 0.51, 0.9, 0.57], "angle": 0, "content": "注：不含备用回路。"},
                {"type": "paragraph_title", "bbox": [0.1, 0.62, 0.9, 0.68], "angle": 0, "content": "2.2 结论"},
            ],
        ),
    )
    mtbl_res = asyncio.run(mineru_tbl_provider.parse_page(_make_png((500, 500)), page_no=3))
    assert mtbl_res.blocks[1].title == "表2-1 试验结果"
    assert mtbl_res.blocks[1].group_bbox == [100, 100, 900, 570]

    # 4. 经 WindowedDOMAssembler 组装时，未绑定到视觉块的 caption 遇到 heading 亦不得静默丢失
    orphan_caption_res = asyncio.run(
        PaddleOCRProvider(
            transport=lambda _p: paddle_single_image_layout_response(
                [
                    paddle_block("table_title", "独立题注文本不得丢失", [100, 100, 900, 150]),
                    paddle_block("paragraph_title", "第3章 后续章节", [100, 200, 900, 260]),
                ],
                width=1000,
                height=1000,
            ),
        ).parse_page(_make_png((1000, 1000)), page_no=4),
    )
    page_4 = DocumentPage(page_no=4, raw_text="", is_scan_page=True)
    raw_dom = UnifiedDOM(doc_title="注脚留存测试", std_series_key=None, std_year=None, is_draft=False, root_nodes=[], pages=[page_4])
    source_ref = SourceRef(
        filename="caption.png",
        mime_type="image/png",
        sha256="0" * 64,
        size_bytes=0,
        raw_bytes=b"",
        object_key="raw/caption.png",
    )
    accumulator = _WindowedDOMAccumulator(raw_dom, source=source_ref, doc_title="注脚留存测试")
    attached = accumulator._apply_vision_resolution(page_4, _vision_page_result_to_resolved(orphan_caption_res))
    assert attached is True
    dom_built = accumulator.finalize()

    def _collect_text(nodes: list[DOMNode]) -> str:
        parts: list[str] = []
        for n in nodes:
            parts.extend([n.title, n.text])
            if n.children:
                parts.append(_collect_text(n.children))
        return "\n".join(p for p in parts if p)

    assert "独立题注文本不得丢失" in _collect_text(dom_built.root_nodes)


def test_paddle_probe_flags_seal_recognition_and_deskew_without_fading() -> None:
    """CPU 探针 has_red_seal 与 needs_deskew 联动下发官方参数且不淡化印章像素，干净页不附带额外键。"""
    seal_img = Image.new("RGB", (64, 64), (255, 255, 255))
    pixels = seal_img.load()
    assert pixels is not None
    for x in range(10, 20):
        for y in range(10, 20):
            pixels[x, y] = (220, 20, 20)
    buf = io.BytesIO()
    seal_img.save(buf, format="PNG")
    seal_png = buf.getvalue()

    captured: list[dict[str, Any]] = []

    def _transport(payload: dict[str, Any]) -> dict[str, Any]:
        captured.append(dict(payload))
        if int(payload["fileType"]) == 0:
            cnt = decode_paddle_payload_page_count(payload)
            return paddle_layout_response([[paddle_block("text", f"pdf-ok-{i}")] for i in range(cnt)])
        return paddle_single_image_layout_response([paddle_block("text", "img-ok")], width=64, height=64)

    provider = PaddleOCRProvider(transport=_transport)

    # 1. 干净页：不附带 useSealRecognition / useDocUnwarping / useLayoutDeform
    asyncio.run(provider.parse_page(seal_png, page_no=1, has_red_seal=False, needs_deskew=False))
    clean_payload = captured[-1]
    assert "useSealRecognition" not in clean_payload
    assert "useDocUnwarping" not in clean_payload
    assert "useLayoutDeform" not in clean_payload
    assert base64.b64decode(clean_payload["file"]) == seal_png

    # 2. 探针命中红章 + 歪斜：原图像素保持不变，payload 携带官方识别与矫正参数
    asyncio.run(provider.parse_page(seal_png, page_no=1, has_red_seal=True, needs_deskew=True))
    flagged_payload = captured[-1]
    assert flagged_payload["useSealRecognition"] is True
    assert flagged_payload["useDocUnwarping"] is True
    assert flagged_payload["useLayoutDeform"] is True
    assert base64.b64decode(flagged_payload["file"]) == seal_png

    # 3. 批量 PDF 微批同样透传 red_seal_pages / deskew_pages
    pdf_2 = _make_blank_pdf(2)
    asyncio.run(
        provider.parse_pdf_batch(
            pdf_2,
            page_nos=[1, 2],
            slice_fn=slice_sub_pdf,
            red_seal_pages={2},
            deskew_pages={1},
        ),
    )
    batch_payload = captured[-1]
    assert batch_payload["useSealRecognition"] is True
    assert batch_payload["useDocUnwarping"] is True
    assert batch_payload["useLayoutDeform"] is True


def test_parse_element_single_step_formula_and_mineru_tight_crop_rescue() -> None:
    """裁切公式条带走单步提取（MinerU aio_content_extract / PaddleOCR promptLabel=formula），ocr_only 空检触发救援。"""
    strip_png = _make_png(size=(240, 48))

    # 1. MinerU layout_formula 直接调 aio_content_extract(type="equation")，不触发两阶段 aio_two_step_extract
    formula_client = FakeMineruClient(
        lambda _idx, _img: (_ for _ in ()).throw(AssertionError("layout_formula 不得走两阶段整页提取")),
        content_extract_factory=lambda kind, _img: r"$$E = mc^2$$" if kind == "equation" else None,
    )
    mineru_reg = VisionProviderRegistry(providers=[MinerUProvider(mineru_client=formula_client)])
    formula_res = asyncio.run(
        mineru_reg.parse_element_with_fallback(
            strip_png,
            tier="layout_formula",
            preferred_provider="mineru",
            use_cache=False,
        ),
    )
    assert len(formula_client.calls) == 0
    assert formula_client.content_extract_calls == [("equation", (240, 48))]
    assert formula_res.blocks[0].kind == "formula"
    assert formula_res.blocks[0].text == r"$$E = mc^2$$"

    # 2. MinerU ocr_only 紧裁切图两阶段返回空 -> 自动用 aio_content_extract(type="text") 救援
    rescue_client = FakeMineruClient(
        lambda _idx, _img: [],
        content_extract_factory=lambda kind, _img: "SF6-252kV 额定电流 3150A" if kind == "text" else None,
    )
    rescue_reg = VisionProviderRegistry(providers=[MinerUProvider(mineru_client=rescue_client)])
    rescue_res = asyncio.run(
        rescue_reg.parse_element_with_fallback(
            strip_png,
            tier="ocr_only",
            preferred_provider="mineru",
            use_cache=False,
        ),
    )
    assert len(rescue_client.calls) == 1
    assert rescue_client.content_extract_calls == [("text", (240, 48))]
    assert rescue_res.plain_text() == "SF6-252kV 额定电流 3150A"

    # 3. PaddleOCR layout_formula 关闭版面检测并发送 promptLabel="formula"，极简 markdown.text 兜底标为 formula
    paddle_payloads: list[dict[str, Any]] = []

    def _formula_paddle(payload: dict[str, Any]) -> dict[str, Any]:
        paddle_payloads.append(dict(payload))
        return {
            "result": {
                "layoutParsingResults": [
                    {
                        "prunedResult": {},
                        "markdown": {"text": r"I = \frac{U}{R}"},
                    },
                ],
                "dataInfo": {"type": "image", "width": 240, "height": 48},
            },
        }

    paddle_reg = VisionProviderRegistry(providers=[PaddleOCRProvider(transport=_formula_paddle)])
    p_formula_res = asyncio.run(
        paddle_reg.parse_element_with_fallback(
            strip_png,
            tier="layout_formula",
            preferred_provider="paddleocr",
            use_cache=False,
        ),
    )
    assert paddle_payloads[0]["useLayoutDetection"] is False
    assert paddle_payloads[0]["promptLabel"] == "formula"
    assert p_formula_res.blocks[0].kind == "formula"
    assert p_formula_res.blocks[0].text == r"I = \frac{U}{R}"


def test_evidence_raw_text_offset_dedup_roundtrip_and_hydration(isolated_db: Path) -> None:
    """KbChunkEvidence 对相同/后缀 raw_text 存 NULL+offset，仅差异文本落盘，回读与词库提取无损一致。"""
    del isolated_db

    # 1. 纯函数边界
    assert encode_evidence_raw_text("正文A", "正文A") == (None, 0)
    assert encode_evidence_raw_text("标题 > 1.1\n正文A", "正文A") == (None, len("标题 > 1.1\n"))
    assert encode_evidence_raw_text("标题 > 1.1", "") == (None, len("标题 > 1.1"))
    assert encode_evidence_raw_text("包装后正文", "独立差异原文") == ("独立差异原文", 0)
    assert resolve_evidence_raw_text("标题 > 1.1\n正文A", None, len("标题 > 1.1\n")) == "正文A"
    assert resolve_evidence_raw_text("标题 > 1.1\n正文A", None, 999) == ""

    # 2. DB 写入、底层存储检查、search 回读与 resolved_raw_text
    build_uid = deterministic_uuid5("build", "dedup-test")
    chunks = [
        ChunkRecord(
            chunk_uid=deterministic_uuid5("chunk", build_uid, 0),
            tenant_id="t-dedup",
            kb_id="kb-dedup",
            doc_uid="doc-dedup",
            doc_version=1,
            build_uid=build_uid,
            chunk_index=0,
            node_id="n0",
            parent_node_id=None,
            doc_title="规范",
            heading_path="规范 > 1.1",
            chunk_text="规范 > 1.1\n主变压器绝缘电阻不低于 1000MΩ。",
            raw_text="主变压器绝缘电阻不低于 1000MΩ。",
            page_start=1,
            std_code=None,
            doc_year=None,
            tag_facets=[],
            prov_boxes=[],
            token_count=12,
        ),
        ChunkRecord(
            chunk_uid=deterministic_uuid5("chunk", build_uid, 1),
            tenant_id="t-dedup",
            kb_id="kb-dedup",
            doc_uid="doc-dedup",
            doc_version=1,
            build_uid=build_uid,
            chunk_index=1,
            node_id="n1",
            parent_node_id=None,
            doc_title="规范",
            heading_path="",
            chunk_text="无前缀原始条款正文。",
            raw_text="无前缀原始条款正文。",
            page_start=2,
            std_code=None,
            doc_year=None,
            tag_facets=[],
            prov_boxes=[],
            token_count=12,
        ),
        ChunkRecord(
            chunk_uid=deterministic_uuid5("chunk", build_uid, 2),
            tenant_id="t-dedup",
            kb_id="kb-dedup",
            doc_uid="doc-dedup",
            doc_version=1,
            build_uid=build_uid,
            chunk_index=2,
            node_id="n2",
            parent_node_id=None,
            doc_title="规范",
            heading_path="规范 > 附注",
            chunk_text="经结构化拼接后的展示文本（含说明）",
            raw_text="原始未加工独立差异文本",
            page_start=3,
            std_code=None,
            doc_year=None,
            tag_facets=[],
            prov_boxes=[],
            token_count=12,
        ),
    ]

    async def _run() -> None:
        async with db_session.AsyncSessionLocal() as db:
            inserted = await upsert_build_chunk_evidences_in_tx(
                db,
                tenant_id="t-dedup",
                kb_id="kb-dedup",
                doc_uid="doc-dedup",
                doc_version=1,
                generation=1,
                build_uid=build_uid,
                chunks=chunks,
            )
            assert inserted == 3
            await db.commit()

            rows = list(
                (await db.execute(select(KbChunkEvidence).where(KbChunkEvidence.build_uid == build_uid).order_by(KbChunkEvidence.chunk_index.asc())))
                .scalars()
                .all(),
            )
            assert rows[0].raw_text is None
            assert rows[0].raw_text_offset == len("规范 > 1.1\n")
            assert rows[0].resolved_raw_text == "主变压器绝缘电阻不低于 1000MΩ。"
            assert rows[1].raw_text is None
            assert rows[1].raw_text_offset == 0
            assert rows[1].resolved_raw_text == "无前缀原始条款正文。"
            assert rows[2].raw_text == "原始未加工独立差异文本"
            assert rows[2].raw_text_offset == 0
            assert rows[2].resolved_raw_text == "原始未加工独立差异文本"

            hydrated = await _hydrate_evidences_from_pg(
                db,
                tenant_id="t-dedup",
                kb_id="kb-dedup",
                point_ids=[c.chunk_uid for c in chunks],
            )
            for chunk in chunks:
                got = hydrated[chunk.chunk_uid]
                assert got.chunk_text == chunk.chunk_text
                assert got.raw_text == chunk.raw_text

            mapped = hydrate_chunk_from_mapping(
                {
                    "tenant_id": rows[0].tenant_id,
                    "kb_id": rows[0].kb_id,
                    "doc_uid": rows[0].doc_uid,
                    "doc_version": rows[0].doc_version,
                    "build_uid": rows[0].build_uid,
                    "chunk_uid": rows[0].chunk_uid,
                    "chunk_index": rows[0].chunk_index,
                    "chunk_text": rows[0].chunk_text,
                    "raw_text": rows[0].raw_text,
                    "raw_text_offset": rows[0].raw_text_offset,
                },
                fallback_tenant_id="t-dedup",
                fallback_kb_id="kb-dedup",
            )
            assert mapped is not None
            assert mapped.raw_text == "主变压器绝缘电阻不低于 1000MΩ。"

    asyncio.run(_run())


def test_alembic_0015_upgrade_backfill_and_downgrade_lossless(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """验证 Alembic 0014 -> 0015 回填去重 -> downgrade 0014 无损恢复 -> upgrade head 全链路可逆。"""
    db_file = tmp_path / "mig_0015.db"
    monkeypatch.setenv("ENV", "test")
    monkeypatch.setenv("SQLITE_DATABASE", str(db_file))
    # 清理配置缓存使 migrations/env.py 读取临时隔离库
    from app.core.config import get_config

    get_config.cache_clear()
    try:
        alembic_cfg = Config(str(_REPO_ROOT / "alembic.ini"))
        alembic_cfg.set_main_option("script_location", str(_REPO_ROOT / "migrations"))
        command.upgrade(alembic_cfg, "0014_pr23_qdrant_chunk_evidences")

        # 插入 3 类存量记录（同文、后缀、独立差异）
        with sqlite3.connect(db_file) as conn:
            conn.executemany(
                """
                INSERT INTO kb_chunk_evidences (
                    tenant_id, kb_id, doc_uid, doc_version, generation, build_uid,
                    point_id, chunk_uid, chunk_index, node_id, parent_node_id,
                    doc_title, heading_path, chunk_text, raw_text, page_start,
                    std_code, clause_no, doc_year, tag_facets_json, prov_boxes_json, token_count
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    ("t", "k", "d", 1, 1, "b", "p0", "c0", 0, "n0", None, "T", "", "完全相同正文", "完全相同正文", 1, None, None, None, "[]", "[]", 5),
                    ("t", "k", "d", 1, 1, "b", "p1", "c1", 1, "n1", None, "T", "H", "前缀标题\n后缀正文", "后缀正文", 1, None, None, None, "[]", "[]", 8),
                    ("t", "k", "d", 1, 1, "b", "p2", "c2", 2, "n2", None, "T", "H", "展示文本X", "独立差异文本Y", 1, None, None, None, "[]", "[]", 6),
                ],
            )
            conn.commit()

        # upgrade -> 0015
        command.upgrade(alembic_cfg, "0015_dedup_evidence_raw_text")
        with sqlite3.connect(db_file) as conn:
            rows = conn.execute(
                "SELECT chunk_index, chunk_text, raw_text, raw_text_offset FROM kb_chunk_evidences ORDER BY chunk_index",
            ).fetchall()
        assert rows == [
            (0, "完全相同正文", None, 0),
            (1, "前缀标题\n后缀正文", None, len("前缀标题\n")),
            (2, "展示文本X", "独立差异文本Y", 0),
        ]

        # downgrade -> 0014：raw_text 必须无损恢复且非空
        command.downgrade(alembic_cfg, "0014_pr23_qdrant_chunk_evidences")
        with sqlite3.connect(db_file) as conn:
            restored = conn.execute(
                "SELECT chunk_index, raw_text FROM kb_chunk_evidences ORDER BY chunk_index",
            ).fetchall()
        assert restored == [
            (0, "完全相同正文"),
            (1, "后缀正文"),
            (2, "独立差异文本Y"),
        ]

        # 再次 upgrade head 确认幂等
        command.upgrade(alembic_cfg, "head")
        with sqlite3.connect(db_file) as conn:
            final_rows = conn.execute(
                "SELECT chunk_index, raw_text, raw_text_offset FROM kb_chunk_evidences ORDER BY chunk_index",
            ).fetchall()
            cols = {row[1] for row in conn.execute("PRAGMA table_info(kb_chunk_evidences)").fetchall()}
        assert "raw_text_offset" in cols
        assert final_rows == [
            (0, None, 0),
            (1, None, len("前缀标题\n")),
            (2, "独立差异文本Y", 0),
        ]
    finally:
        get_config.cache_clear()


def _build_test_governor(*, failure_threshold: int = 2) -> QoSGovernor:
    """构造用于单元测试的内存态 QoSGovernor 实例。"""
    return QoSGovernor(
        semaphore=WeightedLeaseSemaphore(total_capacity=12, reserved_p0=4, reserved_p1=4),
        aimd=WindowedMinRttAimd(initial_window=4, min_window=1, max_window=4, throttle_lock_seconds=5.0),
        circuit_breaker=CompartmentCircuitBreaker(failure_threshold=failure_threshold, recovery_timeout_seconds=30.0),
    )


def test_vision_registry_qos_acquire_success_failure_release_and_lifespan_wiring(
    isolated_db: Path,
    isolated_rustfs_local_dir: Path,
) -> None:
    """验证 VisionProviderRegistry 接入 QoSGovernor 的租约申请/释放、成功与失败记账，以及 lifespan 装配。"""
    del isolated_db

    async def _run() -> None:
        governor = _build_test_governor(failure_threshold=2)
        observed_active_leases: list[int] = []

        def _ok_transport(_payload: dict[str, Any]) -> dict[str, Any]:
            # 调用进行中应持有 PADDLEOCR 分舱租约，退出后必须释放
            observed_active_leases.append(governor.semaphore.snapshot()["active_leases"])
            return paddle_layout_response(
                [[paddle_block("text", "Clean vision parsed content", [20, 20, 500, 100])]],
            )

        registry = VisionProviderRegistry(
            providers=[PaddleOCRProvider(transport=_ok_transport)],
            qos_governor=governor,
        )

        res = await registry.recognize_page(
            b"\x89PNG\r\n\x1a\nQOS_OK_PAGE",
            page_no=1,
            priority=QoSPriority.P1_FASTTRACK,
            use_cache=False,
        )
        assert res.plain_text() == "Clean vision parsed content"
        assert observed_active_leases == [1]
        assert governor.semaphore.snapshot()["active_leases"] == 0
        assert governor.aimd.base_rtt is not None
        assert governor.circuit_breaker.get_state(CircuitCompartment.VISION_PADDLEOCR) == CircuitState.CLOSED

        # 1. 首次 P2_BULK 命中 429：记录失败、触发离线冷却，且不泄漏租约
        throttle_calls = 0

        def _throttle_transport(_payload: dict[str, Any]) -> dict[str, Any]:
            nonlocal throttle_calls
            throttle_calls += 1
            raise ModelGatewayHTTPError(status_code=429, message="rate limited")

        failing_registry = VisionProviderRegistry(
            providers=[PaddleOCRProvider(transport=_throttle_transport)],
            qos_governor=governor,
        )
        with pytest.raises(QoSDeferred, match="pool_cooldown"):
            await failing_registry.recognize_page(
                b"\x89PNG\r\n\x1a\nQOS_FAIL_PAGE",
                page_no=1,
                priority=QoSPriority.P2_BULK,
                use_cache=False,
            )
        assert throttle_calls == 1
        assert governor.semaphore.snapshot()["active_leases"] == 0
        assert governor.aimd.is_in_cooldown() is True

        # 冷却期内后续 P2_BULK 请求直接被 QoS 拒绝，不再触发底层调用
        with pytest.raises(QoSDeferred, match="pool_cooldown"):
            await failing_registry.recognize_page(
                b"\x89PNG\r\n\x1a\nQOS_FAIL_PAGE_2",
                page_no=1,
                priority=QoSPriority.P2_BULK,
                use_cache=False,
            )
        assert throttle_calls == 1

        # 2. P1_FASTTRACK 不受批量冷却阻塞，服务限流单独计入 AIMD
        with pytest.raises(QoSDeferred, match="pool_cooldown"):
            await failing_registry.recognize_page(
                b"\x89PNG\r\n\x1a\nQOS_FAIL_P1",
                page_no=1,
                priority=QoSPriority.P1_FASTTRACK,
                use_cache=False,
            )
        assert throttle_calls == 2
        assert governor.semaphore.snapshot()["active_leases"] == 0
        assert governor.circuit_breaker.get_state(CircuitCompartment.VISION_PADDLEOCR) == CircuitState.CLOSED
        for _ in range(2):
            await governor.record_failure_async(CircuitCompartment.VISION_PADDLEOCR)
        assert governor.circuit_breaker.get_state(CircuitCompartment.VISION_PADDLEOCR) == CircuitState.OPEN

        # 熔断打开后即使提供方恢复正常，QoS 也应直接拒绝（不再调用底层传输）
        called_while_open = 0

        def _never_called(_payload: dict[str, Any]) -> dict[str, Any]:
            nonlocal called_while_open
            called_while_open += 1
            return paddle_layout_response([[paddle_block("text", "should not run")]])

        blocked_registry = VisionProviderRegistry(
            providers=[PaddleOCRProvider(transport=_never_called)],
            qos_governor=governor,
        )
        with pytest.raises(CustomException) as blocked_exc:
            await blocked_registry.recognize_page(
                b"\x89PNG\r\n\x1a\nQOS_BLOCKED_PAGE",
                page_no=1,
                priority=QoSPriority.P1_FASTTRACK,
                use_cache=False,
            )
        assert blocked_exc.value.custom_code == 50201
        assert called_while_open == 0

    asyncio.run(_run())

    # 验证 lifespan 启动时将同一 app.state.qos_governor 注入 ModelGatewayClient 与 VisionProviderRegistry
    app = create_ingest_app(
        BaseConfig(
            ENV="test",
            RUSTFS_LOCAL_DIR=str(isolated_rustfs_local_dir),
            KB_VISION_PROVIDERS=["paddleocr"],
        ),
        inject_fakes=False,
    )
    with TestClient(app):
        assert app.state.qos_governor is not None
        assert app.state.model_gateway is not None
        assert app.state.vision_registry is not None
        assert app.state.model_gateway.qos_governor is app.state.qos_governor
        assert app.state.vision_registry.qos_governor is app.state.qos_governor


def test_vision_cache_key_isolation_prefer_layout_and_markdown_table_rendering(
    isolated_rustfs_local_dir: Path,
) -> None:
    """验证 (provider_kind, model_ver, sha256, page_no) 缓存隔离、prefer_layout 透传与表格 Markdown 渲染转义。"""

    async def _run() -> None:
        storage = RustFSClient(enabled=False, local_dir=isolated_rustfs_local_dir)
        png_buf = io.BytesIO()
        Image.new("RGB", (64, 48), (245, 245, 245)).save(png_buf, format="PNG")
        same_raw_bytes = png_buf.getvalue()
        digest = compute_image_sha256(same_raw_bytes)

        # 缓存键包含 provider_kind / model_ver / sha256 / page_no，且彼此严格隔离
        k_p1_v1 = build_vision_cache_key(VisionProviderKind.PADDLEOCR, digest, page_no=1, model_ver="ocr-v1")
        k_p2_v1 = build_vision_cache_key(VisionProviderKind.PADDLEOCR, digest, page_no=2, model_ver="ocr-v1")
        k_p1_v2 = build_vision_cache_key(VisionProviderKind.PADDLEOCR, digest, page_no=1, model_ver="ocr-v2")
        k_mineru_p1_v1 = build_vision_cache_key(VisionProviderKind.MINERU, digest, page_no=1, model_ver="ocr-v1")
        assert len({k_p1_v1, k_p2_v1, k_p1_v2, k_mineru_p1_v1}) == 4
        assert "ocr-v1" in k_p1_v1
        assert "_p1.json" in k_p1_v1
        assert "_p2.json" in k_p2_v1

        calls: list[dict[str, Any]] = []

        def _paddle_transport(payload: dict[str, Any]) -> dict[str, Any]:
            calls.append(payload)
            call_idx = len(calls)
            return paddle_layout_response(
                [[paddle_block("text", f"paddle-call{call_idx}", [30, 30, 600, 150])]],
            )

        mineru_client = FakeMineruClient(
            lambda call_idx, _img: [
                {
                    "type": "text",
                    "bbox": [0.1, 0.1, 0.9, 0.2],
                    "angle": 0,
                    "content": f"mineru-layout=True-call{call_idx}",
                },
            ],
        )

        def _vlm_transport(_payload: dict[str, Any]) -> dict[str, Any]:
            return {"choices": [{"message": {"content": "fallback"}}]}

        registry = VisionProviderRegistry(
            providers=[
                PaddleOCRProvider(transport=_paddle_transport, model_ver="ocr-v1"),
                MinerUProvider(mineru_client=mineru_client, model_ver="mineru-v2"),
                QwenVlmFallbackProvider(transport=_vlm_transport),
            ],
            storage=storage,
        )

        # 相同原始字节（不拼接 #page=N 破坏字节流），page_no=1 与 page_no=2 必须隔离缓存
        r_p1 = await registry.recognize_page(same_raw_bytes, page_no=1, use_cache=True)
        r_p2 = await registry.recognize_page(same_raw_bytes, page_no=2, use_cache=True)
        assert r_p1.cached is False
        assert r_p2.cached is False
        assert r_p1.plain_text() != r_p2.plain_text()
        assert base64.b64decode(calls[0]["file"]) == same_raw_bytes
        assert base64.b64decode(calls[1]["file"]) == same_raw_bytes
        assert calls[0]["fileType"] == 1
        assert calls[0]["visualize"] is False

        # 再次读取 page_no=1 命中缓存，且指定不同 model_ver 时必须未命中并重新解析
        r_p1_hit = await registry.recognize_page(same_raw_bytes, page_no=1, use_cache=True)
        assert r_p1_hit.cached is True
        assert r_p1_hit.plain_text() == r_p1.plain_text()
        assert len(calls) == 2

        r_p1_new_ver = await registry.recognize_page(same_raw_bytes, page_no=1, model_ver="ocr-v2", use_cache=True)
        assert r_p1_new_ver.cached is False
        assert len(calls) == 3

        # prefer_layout=True 路由至 MinerU（mineru-vl-utils）并返回真实块级 bbox
        layout_res = await registry.recognize_page(
            same_raw_bytes,
            page_no=1,
            prefer_layout=True,
            use_cache=False,
        )
        assert layout_res.provider_kind == VisionProviderKind.MINERU
        assert "mineru-layout=True" in layout_res.plain_text()
        assert layout_res.blocks[0].bbox == [100, 100, 900, 200]
        assert len(mineru_client.calls) == 1

    asyncio.run(_run())

    # 验证视觉表格 Markdown 渲染保留 title 且转义单元格中的管道符 | -> \|
    assert escape_markdown_table_cell("A | B\nC") == r"A \| B C"
    table_dict = {
        "title": "表 3-1 参数对照表",
        "headers": ["指标名称", "取值范围 | 单位"],
        "rows": [
            ["吞吐量", "100 | 200 req/s"],
            ["延迟", "P99 <= 50ms"],
        ],
    }
    rendered_table = render_vision_table_markdown(table_dict)
    assert "表 3-1 参数对照表" in rendered_table
    assert r"取值范围 \| 单位" in rendered_table
    assert r"100 \| 200 req/s" in rendered_table

    page_res = VisionPageResult(
        page_no=1,
        blocks=[
            VisionBlock(kind="paragraph", text="性能指标摘要", bbox=[20, 20, 800, 80]),
            VisionBlock(
                kind="table",
                title="表 3-1 参数对照表",
                table_rows=[
                    ["指标名称", "取值范围 | 单位"],
                    ["吞吐量", "100 | 200 req/s"],
                    ["延迟", "P99 <= 50ms"],
                ],
                text=render_vision_table_markdown(table_dict),
                bbox=[20, 100, 900, 400],
            ),
        ],
        provider_kind=VisionProviderKind.MINERU,
    )
    rendered_md = page_res.to_markdown()
    assert rendered_md.startswith("性能指标摘要")
    assert "### 表 3-1 参数对照表" in rendered_md
    assert r"| 吞吐量 | 100 \| 200 req/s |" in rendered_md
