# -*- coding: utf-8 -*-
"""PR26 解耦式文档解析评测与回放工具单元测试与架构边界守卫（PR26-AC01..AC05）。"""

from __future__ import annotations

import ast
import asyncio
import json
from pathlib import Path

from tools.parsing_eval.adapters.rag_pro import RagProPipelineAdapter
from tools.parsing_eval.cassette import IntermediateCache, VisionCassette
from tools.parsing_eval.datasets import load_manifest_specs
from tools.parsing_eval.html_report import render_visual_diagnostic_html
from tools.parsing_eval.metrics import compute_table_teds_pair, evaluate_document, evaluate_outline
from tools.parsing_eval.schema import CanonicalParseOutput, EvalChunkItem, EvalHeadingNode, EvalTableBlock, GroundTruthSpec
from tools.parsing_eval.snapshots import compare_snapshot_dirs, write_canonical_snapshots
from tools.parsing_eval.synthetic import build_synthetic_suite

REPO_ROOT = Path(__file__).resolve().parents[2]
APP_ROOT = REPO_ROOT / "app"
TOOLS_EVAL_ROOT = REPO_ROOT / "tools" / "parsing_eval"
ALLOWED_APP_IMPORTER = (TOOLS_EVAL_ROOT / "adapters" / "rag_pro.py").resolve()


def _extract_imported_roots(py_file: Path) -> set[str]:
    tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
    roots: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                roots.add(alias.name.split(".")[0])
        elif isinstance(node, ast.ImportFrom) and node.module:
            roots.add(node.module.split(".")[0])
    return roots


def test_pr26_ac01_ast_complete_decoupling_from_app() -> None:
    """PR26-AC01: app/ 零 tools 导入；评测核心除 adapters/rag_pro.py 外零 app 导入；Dockerfile 不包含 tools/。"""
    app_violations = [str(py_file.relative_to(REPO_ROOT)) for py_file in sorted(APP_ROOT.rglob("*.py")) if "tools" in _extract_imported_roots(py_file)]
    assert app_violations == [], f"app/ 禁止反向导入 tools/: {app_violations}"

    eval_violations: list[str] = []
    for py_file in sorted(TOOLS_EVAL_ROOT.rglob("*.py")):
        if py_file.resolve() == ALLOWED_APP_IMPORTER:
            continue
        if "app" in _extract_imported_roots(py_file):
            eval_violations.append(str(py_file.relative_to(REPO_ROOT)))
    assert eval_violations == [], f"评测核心禁止直接导入 app/: {eval_violations}"

    dockerfile_text = (REPO_ROOT / "Dockerfile").read_text(encoding="utf-8")
    assert "COPY tools/" not in dockerfile_text
    gitignore_text = (REPO_ROOT / ".gitignore").read_text(encoding="utf-8")
    assert "/tests/datasets/" in gitignore_text


def test_pr26_ac02_synthetic_and_academic_gt_evaluators(tmp_path: Path) -> None:
    """PR26-AC02: 离线合成真值集全格式评测通过；若本地存在学术集 manifest 则抽样验证三类学术真值。"""
    samples, cassette = build_synthetic_suite(cassette_dir=tmp_path / "cassettes")
    adapter = RagProPipelineAdapter(vision_policy="allow_partial")

    async def _run_synth() -> None:
        for sample in samples:
            parsed = await adapter.parse_bytes(
                doc_id=sample.ground_truth.doc_id,
                filename=sample.filename,
                raw_bytes=sample.raw_bytes,
                vision_cassette=cassette,
            )
            score = evaluate_document(parsed, sample.ground_truth, elapsed_ms=1.0)
            assert score.chunk_count >= 1
            assert score.garbled_hits == 0
            if sample.ground_truth.must_contain_probes:
                assert score.probe_recall is not None
                assert score.probe_recall >= 0.99
            if sample.ground_truth.expected_outline:
                assert score.outline_f1 is not None
                assert score.outline_f1 >= 0.75
                assert score.outline_teds is not None
                assert score.outline_teds >= 0.70
            if sample.ground_truth.expected_tables_html:
                assert score.table_teds_struct is not None
                assert score.table_teds_struct >= 0.75
                assert score.table_teds_full is not None
                assert score.table_teds_full >= 0.75

    asyncio.run(_run_synth())

    academic_manifest = REPO_ROOT / "tests" / "datasets" / "academic" / "manifest.json"
    if academic_manifest.exists():
        loaded = load_manifest_specs(academic_manifest)
        seen_ds: set[str] = set()
        sampled = []
        for path, spec in loaded:
            if spec.dataset not in seen_ds and path.exists():
                seen_ds.add(spec.dataset)
                sampled.append((path, spec))
        assert {"omnidocbench", "hrdoc", "readoc"}.issubset(seen_ds)

        async def _run_acad() -> None:
            for path, spec in sampled:
                parsed = await adapter.parse_bytes(
                    doc_id=spec.doc_id,
                    filename=spec.filename or path.name,
                    raw_bytes=path.read_bytes(),
                )
                score = evaluate_document(parsed, spec, elapsed_ms=1.0)
                assert score.page_count >= 1
                assert score.chunk_count >= 1

        asyncio.run(_run_acad())


def test_pr26_ac03_snapshot_export_and_exact_parity_diff(tmp_path: Path) -> None:
    """PR26-AC03: 三件套快照两次落盘 100% 一致，篡改单行后精确捕获 unified diff。"""
    samples, _ = build_synthetic_suite()
    docx_sample = next(s for s in samples if s.ground_truth.doc_id == "synth_docx_merged_table")
    adapter = RagProPipelineAdapter()

    parsed_a = asyncio.run(adapter.parse_bytes(doc_id=docx_sample.ground_truth.doc_id, filename=docx_sample.filename, raw_bytes=docx_sample.raw_bytes))
    parsed_b = asyncio.run(adapter.parse_bytes(doc_id=docx_sample.ground_truth.doc_id, filename=docx_sample.filename, raw_bytes=docx_sample.raw_bytes))

    base_dir = tmp_path / "base"
    cand_dir = tmp_path / "cand"
    write_canonical_snapshots(parsed_a, base_dir)
    write_canonical_snapshots(parsed_b, cand_dir)

    identical_report = compare_snapshot_dirs(base_dir, cand_dir)
    assert identical_report.is_identical is True
    assert identical_report.changed_docs == []

    # 篡改候选目录的 outline.txt，验证精确定位差异
    outline_file = cand_dir / "synth_docx_merged_table" / "outline.txt"
    outline_file.write_text(outline_file.read_text(encoding="utf-8") + "L2 [p.1] 误判伪标题行\n", encoding="utf-8")
    diff_report = compare_snapshot_dirs(base_dir, cand_dir)
    assert diff_report.is_identical is False
    assert diff_report.changed_docs == ["synth_docx_merged_table"]
    assert "+L2 [p.1] 误判伪标题行" in diff_report.to_text()


def test_pr26_ac04_vision_cassette_ir_hot_replay_and_metric_sensitivity(tmp_path: Path) -> None:
    """PR26-AC04: 视觉磁带零实时调用回放、IR 跳步热回放零差异、四维算分器对结构破坏严格扣分。"""
    # 1. VisionCassette 录制一次后二次离线回放 live_calls == 0
    cassette = VisionCassette(cassette_dir=tmp_path / "vcr", mode="record", provider_label="mock_ocr")
    live_invocations = 0

    async def _fake_live(page_no: int, img_bytes: bytes, mime: str) -> dict[str, object]:
        nonlocal live_invocations
        del page_no, img_bytes, mime
        live_invocations += 1
        return {"text": "实时识别正文", "tables": [], "nodes": [], "bbox_precision": "exact_element"}

    rec_1 = asyncio.run(cassette.resolve_page(1, b"fake-png-bytes", "image/png", live_fetcher=_fake_live))
    assert rec_1 is not None
    assert live_invocations == 1

    replay_cassette = VisionCassette(cassette_dir=tmp_path / "vcr", mode="replay", provider_label="mock_ocr", strict_replay=True)
    rec_2 = asyncio.run(replay_cassette.resolve_page(1, b"fake-png-bytes", "image/png", live_fetcher=_fake_live))
    assert rec_2 == rec_1
    assert live_invocations == 1
    assert replay_cassette.hits == 1
    assert replay_cassette.live_calls == 0

    # 2. IR 缓存热回放与全链路三件套快照 100% 等价
    samples, _ = build_synthetic_suite()
    pdf_sample = next(s for s in samples if s.ground_truth.doc_id == "synth_pdf_vector_table")
    adapter = RagProPipelineAdapter()
    ir_cache = IntermediateCache(cache_dir=tmp_path / "ir_cache")

    full_out = asyncio.run(adapter.parse_bytes(doc_id="pdf_full", filename=pdf_sample.filename, raw_bytes=pdf_sample.raw_bytes))
    warm_out = asyncio.run(
        adapter.parse_bytes(
            doc_id="pdf_full",
            filename=pdf_sample.filename,
            raw_bytes=pdf_sample.raw_bytes,
            ir_cache=ir_cache,
            hot_replay_from_ir=True,
        ),
    )
    assert ir_cache.writes == 1
    assert ir_cache.hits == 0
    hot_out = asyncio.run(
        adapter.parse_bytes(
            doc_id="pdf_full",
            filename=pdf_sample.filename,
            raw_bytes=pdf_sample.raw_bytes,
            ir_cache=ir_cache,
            hot_replay_from_ir=True,
        ),
    )
    assert ir_cache.hits == 1
    write_canonical_snapshots(full_out, tmp_path / "snap_full")
    write_canonical_snapshots(warm_out, tmp_path / "snap_warm")
    write_canonical_snapshots(hot_out, tmp_path / "snap_hot")
    assert compare_snapshot_dirs(tmp_path / "snap_full", tmp_path / "snap_hot").is_identical is True

    # 3. 指标破坏敏感度反例：
    # 3a) 目录注入伪标题导致 outline_f1 与 outline_teds 严格下降
    gt_outline = [
        EvalHeadingNode(level=1, title="第1章 总则"),
        EvalHeadingNode(level=2, title="1.1 适用范围"),
    ]
    perfect_o = evaluate_outline(gt_outline, gt_outline)
    corrupted_o = evaluate_outline([*gt_outline, EvalHeadingNode(level=2, title="这是一句被误判的正文段落")], gt_outline)
    assert perfect_o["f1"] == 1.0
    assert perfect_o["teds"] == 1.0
    assert corrupted_o["f1"] < perfect_o["f1"]
    assert corrupted_o["teds"] < perfect_o["teds"]

    # 3b) 表格丢弃 rowspan 导致 table_teds_struct 与 table_teds_full 严格下降
    gt_table = '<table><tr><td rowspan="2">主变</td><td>110kV</td></tr><tr><td>220kV</td></tr></table>'
    broken_table = "<table><tr><td>主变</td><td>110kV</td></tr><tr><td>220kV</td></tr></table>"
    s_ok, f_ok, _ = compute_table_teds_pair(gt_table, gt_table)
    s_bad, f_bad, _ = compute_table_teds_pair(broken_table, gt_table)
    assert s_ok == 1.0
    assert f_ok == 1.0
    assert s_bad < s_ok
    assert f_bad < f_ok

    # 3c) 切断原子条款 + 退化整页假框导致 chunk_contract_score 严格下降
    gt_spec = GroundTruthSpec(
        doc_id="chunk_probe_test",
        source_path="memory://x",
        dataset="synthetic",
        atomic_chunk_probes=["有效接地系统保护接地电阻最大不得超过5欧姆"],
        expect_exact_bbox=True,
    )
    good_out = CanonicalParseOutput(
        doc_id="chunk_probe_test",
        filename="x.pdf",
        detected_format="pdf",
        page_count=1,
        full_text="有效接地系统保护接地电阻最大不得超过5欧姆",
        outline=[EvalHeadingNode(level=1, title="第1章")],
        tables=[EvalTableBlock(html=gt_table, page_no=1, rows=2, cols=2)],
        chunks=[
            EvalChunkItem(
                index=0,
                text="有效接地系统保护接地电阻最大不得超过5欧姆",
                raw_text="有效接地系统保护接地电阻最大不得超过5欧姆",
                heading_path="第1章",
                page_start=1,
                token_count=30,
                bbox=(70, 120, 520, 200),
                precision="exact_element",
            ),
        ],
    )
    bad_out = CanonicalParseOutput(
        doc_id="chunk_probe_test",
        filename="x.pdf",
        detected_format="pdf",
        page_count=1,
        full_text="有效接地系统保护接地电阻最大不得超过5欧姆",
        outline=[EvalHeadingNode(level=1, title="第1章")],
        chunks=[
            EvalChunkItem(
                index=0,
                text="有效接地系统保护接地电阻",
                raw_text="有效接地系统保护接地电阻",
                heading_path="",
                page_start=1,
                token_count=12,
                bbox=(0, 0, 1000, 1000),
                precision="page_anchor",
            ),
            EvalChunkItem(
                index=1,
                text="最大不得超过5欧姆",
                raw_text="最大不得超过5欧姆",
                heading_path="",
                page_start=1,
                token_count=10,
                bbox=(0, 0, 1000, 1000),
                precision="page_anchor",
            ),
        ],
    )
    good_score = evaluate_document(good_out, gt_spec)
    bad_score = evaluate_document(bad_out, gt_spec)
    assert good_score.chunk_contract_score > bad_score.chunk_contract_score
    assert good_score.exact_bbox_ratio == 1.0
    assert bad_score.exact_bbox_ratio == 0.0
    assert good_score.atomic_probe_intact_rate == 1.0
    assert bad_score.atomic_probe_intact_rate == 0.0


def test_pr26_ac05_self_contained_2d_bbox_html_report() -> None:
    """PR26-AC05: 单文件 2D 画框 HTML 诊断报告包含内嵌页图、SVG 框、HTML 表且零外部链接。"""
    samples, _ = build_synthetic_suite()
    pdf_sample = next(s for s in samples if s.ground_truth.doc_id == "synth_pdf_vector_table")
    adapter = RagProPipelineAdapter()
    parsed = asyncio.run(adapter.parse_bytes(doc_id=pdf_sample.ground_truth.doc_id, filename=pdf_sample.filename, raw_bytes=pdf_sample.raw_bytes))
    score = evaluate_document(parsed, pdf_sample.ground_truth, elapsed_ms=12.3)

    html_doc = render_visual_diagnostic_html(parsed, pdf_sample.raw_bytes, score=score, snapshot_diff="--- a\n+++ b\n+test\n")
    assert "data:image/webp;base64," in html_doc
    assert '<svg class="bbox-svg"' in html_doc
    assert "<table" in html_doc
    assert "http://" not in html_doc
    assert "https://" not in html_doc

    # 验证 JSON 往返序列化完整性
    roundtrip = CanonicalParseOutput.from_dict(json.loads(json.dumps(parsed.to_dict(), ensure_ascii=False)))
    assert roundtrip.doc_id == parsed.doc_id
    assert len(roundtrip.chunks) == len(parsed.chunks)
