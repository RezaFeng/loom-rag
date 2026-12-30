# -*- coding: utf-8 -*-
"""PR27 解析算子模块化拆解、正交算子补齐与参数契约收口单元测试（PR27-AC01..AC05）。"""

from __future__ import annotations

import asyncio
import hashlib
from pathlib import Path
from typing import Any

from app.components.builtin import build_ingest_handlers, ensure_builtin_operators_registered
from app.components.parsing import PARSING_OPERATOR_SPECS
from app.core.enums import BBoxPrecision, ContentLayer
from app.documents.tagging import TaxonomyTagSpec
from app.documents.window_runner import VisionResolvedPage
from app.pipelines.compiler import compile_pipeline
from app.pipelines.contracts import DOMNode, IndexBundle, MediaAsset, SourceRef, UnifiedDOM
from app.pipelines.executor import execute_pipeline
from app.pipelines.registry import OperatorRegistry
from app.utils.html_table import TableCellSpec, TableGrid
from tests.fixtures.office_builders import make_solid_png
from tests.fixtures.pdf_builders import build_text_and_scan_pdf
from tools.parsing_eval.adapters.rag_pro import RagProPipelineAdapter
from tools.parsing_eval.snapshots import compare_snapshot_dirs, write_canonical_snapshots
from tools.parsing_eval.synthetic import build_synthetic_suite

REPO_ROOT = Path(__file__).resolve().parents[2]
PARSING_PKG_DIR = REPO_ROOT / "app" / "components" / "parsing"


def _make_source(filename: str, raw_bytes: bytes, mime_type: str = "text/markdown") -> SourceRef:
    digest = hashlib.sha256(raw_bytes).hexdigest()
    return SourceRef(
        filename=filename,
        mime_type=mime_type,
        sha256=digest,
        size_bytes=len(raw_bytes),
        raw_bytes=raw_bytes,
        object_key=f"raw/{digest[:8]}/{filename}",
    )


def _sample_handlers(**extra: Any) -> dict[str, Any]:
    return build_ingest_handlers(
        doc_title="PR27 测试规范文档",
        tenant_id="tenant_pr27",
        kb_id="kb_pr27",
        doc_uid="doc_pr27",
        doc_version=1,
        build_uid="build_pr27",
        **extra,
    )


def test_pr27_ac01_subpackage_modularity_and_16_operator_specs() -> None:
    """PR27-AC01: 单体 parsing.py 已删除，子包各文件职责单一且 15 个解析算子全部注册（vision.resolve 已于 PR28 退役）。"""
    assert not (REPO_ROOT / "app" / "components" / "parsing.py").exists()
    assert PARSING_PKG_DIR.is_dir()

    py_files = sorted(PARSING_PKG_DIR.glob("*.py"))
    assert len(py_files) >= 12
    for py_file in py_files:
        line_count = len(py_file.read_text(encoding="utf-8").splitlines())
        assert line_count < 650, f"{py_file.name} 行数 {line_count} 超过模块化上限 650"

    reg = OperatorRegistry()
    ensure_builtin_operators_registered(reg)
    assert len(PARSING_OPERATOR_SPECS) == 15
    op_ids = {spec.op_id for spec in PARSING_OPERATOR_SPECS}
    expected_new = {
        "vision.page_parse@1.0.0",
        "vision.figure_parse@1.0.0",
        "table.normalize@1.0.0",
        "tag.skeleton@1.0.0",
    }
    assert expected_new.issubset(op_ids)
    for op_id in op_ids:
        assert reg.get(op_id).op_id == op_id


def test_pr27_ac02_complete_structure_repair_and_chunk_hybrid_params_compile_and_execute() -> None:
    """PR27-AC02: structure.repair 全 8 参数与 chunk.hybrid 全 8 参数均可通过编译校验并确定性生效。"""
    ensure_builtin_operators_registered()
    pipeline_def: dict[str, Any] = {
        "kind": "ingest",
        "name": "pr27-full-params-test",
        "version": 1,
        "input": "source_ref/v1",
        "nodes": [
            {"id": "decoded", "op": "text.decode@1.0.0", "from": "input"},
            {"id": "tree", "op": "dom.assemble@1.0.0", "from": "decoded", "with": {"window_pages": 16}},
            {
                "id": "repaired",
                "op": "structure.repair@1.0.0",
                "from": "tree",
                "with": {
                    "demote_toc_blocks": True,
                    "veto_pseudo_headings": True,
                    "merge_broken_headings": True,
                    "calibrate_outline_from_toc": True,
                    "demote_leaf_clause_headings": True,
                    "demote_running_furniture": True,
                    "furniture_min_repeat_pages": 3,
                    "normalize_heading_levels": True,
                },
            },
            {
                "id": "chunks",
                "op": "chunk.hybrid@1.0.0",
                "from": "repaired",
                "with": {
                    "target_tokens": 512,
                    "max_table_rows_per_chunk": 8,
                    "min_chunk_tokens": 32,
                    "overlap_tokens": 16,
                    "max_heading_tokens": 48,
                    "profile": "laws",
                    "always_emit_headings": True,
                    "table_str_augment": True,
                },
            },
            {"id": "bundle", "op": "index.prepare@1.0.0", "from": ["repaired", "chunks"]},
        ],
        "output": "bundle",
    }
    compiled = compile_pipeline(pipeline_def)
    md_bytes = ("# 第1章 总则\n\n## 1.1 空节标题\n\n## 1.2 参数指标\n\n| 指标项 | 限值 |\n| --- | --- |\n| 响应延迟 | 50ms |\n| 吞吐率 | 1000qps |\n").encode()
    src = _make_source("spec.md", md_bytes)
    bundle, _traces = asyncio.run(execute_pipeline(compiled=compiled, initial_input=src, handlers=_sample_handlers()))
    assert isinstance(bundle, IndexBundle)
    assert bundle.chunk_count >= 2
    joined = "\n".join(c.chunk_text for c in bundle.chunks)
    # always_emit_headings=True 保留空节标题，table_str_augment=True 生成列名=值行摘要
    assert "1.1 空节标题" in joined
    assert "指标项=响应延迟" in joined
    assert "repair" in bundle.operator_metrics


def test_pr27_ac03_orthogonal_operators_compose_in_custom_dag() -> None:
    """PR27-AC03: 4 个新正交算子（vision.page_parse/vision.figure_parse/table.normalize/tag.skeleton）可在自定义 DAG 独立组合。"""
    ensure_builtin_operators_registered()

    # 1. 页级视觉独立算子 DAG（不触发元素级图表）
    page_calls: list[int] = []

    async def _fake_page_vision(page_no: int, img_bytes: bytes, mime: str) -> VisionResolvedPage:
        del img_bytes, mime
        page_calls.append(page_no)
        return VisionResolvedPage(
            page_no=page_no,
            text="# 第1章 扫描正文\n扫描页 OCR 提取文本。",
            bbox_precision=BBoxPrecision.EXACT_ELEMENT,
            provider_kind="fake_ocr",
        )

    pdf_page_dag: dict[str, Any] = {
        "kind": "ingest",
        "name": "pr27-page-vision-dag",
        "version": 1,
        "input": "source_ref/v1",
        "nodes": [
            {"id": "decoded", "op": "pdf.decode@1.0.0", "from": "input"},
            {"id": "probed", "op": "page.probe@1.0.0", "from": "decoded"},
            {"id": "paged", "op": "vision.page_parse@1.0.0", "from": "probed", "with": {"window_pages": 8}},
            {"id": "tree", "op": "dom.assemble@1.0.0", "from": "paged"},
            {"id": "chunks", "op": "chunk.hybrid@1.0.0", "from": "tree"},
            {"id": "bundle", "op": "index.prepare@1.0.0", "from": ["tree", "chunks"]},
        ],
        "output": "bundle",
    }
    compiled_page = compile_pipeline(pdf_page_dag)
    scan_src = _make_source("scan.pdf", build_text_and_scan_pdf([None]), mime_type="application/pdf")
    page_bundle, _ = asyncio.run(
        execute_pipeline(
            compiled=compiled_page,
            initial_input=scan_src,
            handlers=_sample_handlers(vision_resolver=_fake_page_vision),
        ),
    )
    assert page_calls == [1]
    assert any("扫描页 OCR 提取文本" in c.raw_text for c in page_bundle.chunks)
    assert "vision_page" in page_bundle.operator_metrics

    # 2. table.normalize + vision.figure_parse + tag.skeleton 独立组合在树形 DOM 后半段
    downstream_dag: dict[str, Any] = {
        "kind": "ingest",
        "name": "pr27-modular-post-dom-dag",
        "version": 1,
        "input": "dom_ref/v1",
        "nodes": [
            {
                "id": "tables",
                "op": "table.normalize@1.0.0",
                "from": "input",
                "with": {"split_kv_headers": True, "stitch_cross_page_tables": True, "drop_empty_tables": True},
            },
            {
                "id": "figures",
                "op": "vision.figure_parse@1.0.0",
                "from": "tables",
                "with": {"max_vision_elements": 8, "max_vlm_elements": 4, "skip_decorative": True, "enable_zero_cost_xml": True},
            },
            {"id": "chunks", "op": "chunk.hybrid@1.0.0", "from": "figures"},
            {"id": "tagged", "op": "tag.skeleton@1.0.0", "from": ["figures", "chunks"], "with": {"enable_llm": False}},
            {"id": "bundle", "op": "index.prepare@1.0.0", "from": ["figures", "tagged"]},
        ],
        "output": "bundle",
    }
    compiled_post = compile_pipeline(downstream_dag)

    # 构造树形 DOM：包含 1 张空表（应被 drop_empty_tables 清理）、1 个原生公式图（零成本直提）、1 张装饰微图（应被过滤）
    small_icon = make_solid_png(16, 16)
    chart_png = make_solid_png(200, 120)
    empty_grid = TableGrid(num_rows=1, num_cols=2, cells=(TableCellSpec(0, 0, text=""), TableCellSpec(0, 1, text="")))
    dom = UnifiedDOM(
        doc_title="系统高可用架构运维手册",
        std_series_key=None,
        std_year=2026,
        is_draft=False,
        root_nodes=[
            DOMNode(
                node_id="h1",
                parent_id=None,
                kind="heading",
                title="第1章 灾备切换规范",
                text="",
                level=1,
                layer=ContentLayer.BODY,
                page_no=1,
                children=[
                    DOMNode(
                        node_id="p1",
                        parent_id="h1",
                        kind="paragraph",
                        title="",
                        text="核心数据库主备切换应在30秒内完成并执行健康校验。",
                        level=1,
                        layer=ContentLayer.BODY,
                        page_no=1,
                    ),
                    DOMNode(
                        node_id="t_empty",
                        parent_id="h1",
                        kind="table",
                        title="",
                        text="",
                        level=1,
                        layer=ContentLayer.BODY,
                        page_no=1,
                        table_grid=empty_grid,
                    ),
                    DOMNode(
                        node_id="fig_icon",
                        parent_id="h1",
                        kind="figure",
                        title="",
                        text="",
                        level=1,
                        layer=ContentLayer.BODY,
                        page_no=1,
                        meta={"asset_id": "a_icon"},
                    ),
                    DOMNode(
                        node_id="fig_math",
                        parent_id="h1",
                        kind="figure",
                        title="公式1",
                        text="",
                        level=1,
                        layer=ContentLayer.BODY,
                        page_no=1,
                        meta={"asset_id": "a_math"},
                    ),
                ],
            ),
        ],
        assets={
            "a_icon": MediaAsset(asset_id="a_icon", sha256="1" * 64, mime_type="image/png", image_bytes=small_icon, width=16, height=16),
            "a_math": MediaAsset(
                asset_id="a_math",
                sha256="2" * 64,
                mime_type="image/png",
                image_bytes=chart_png,
                width=200,
                height=120,
                math_latex=r"R_{avail} = 99.99\%",
            ),
        },
    )

    taxonomy_pool = (
        TaxonomyTagSpec(
            dimension="topic_domain",
            canonical_name="灾备运维",
            aliases=("主备切换", "高可用"),
        ),
    )

    async def _load_pool(_ctx: dict[str, Any]) -> tuple[TaxonomyTagSpec, ...]:
        return taxonomy_pool

    post_bundle, _ = asyncio.run(
        execute_pipeline(
            compiled=compiled_post,
            initial_input=dom,
            handlers=_sample_handlers(taxonomy_pool_port=_load_pool),
        ),
    )
    assert isinstance(post_bundle, IndexBundle)
    assert post_bundle.operator_metrics["table_normalize"]["dropped_empty_tables"] == 1
    assert post_bundle.operator_metrics["vision_figure"]["element_filtered_decorative"] == 1
    assert post_bundle.operator_metrics["vision_figure"]["element_zero_cost_xml"] == 1
    assert post_bundle.operator_metrics["tagging"]["applied"] is True
    all_chunk_text = "\n".join(c.chunk_text for c in post_bundle.chunks)
    assert r"99.99\%" in all_chunk_text
    assert any("topic_domain:灾备运维" in c.tag_facets for c in post_bundle.chunks)
    # 确认树形子树中的空表和装饰微图已清理
    remaining_ids = {child.node_id for child in dom.root_nodes[0].children}
    assert "t_empty" not in remaining_ids
    assert "fig_icon" not in remaining_ids


def test_pr27_ac04_zero_retired_alias_and_stub_references() -> None:
    """PR27-AC04: 全仓生产代码、YAML 模板、评测工具与测试中零 page.resolve@1.0.0 与 index.write@1.0.0 残留。"""
    retired_tokens = (
        "page." + "resolve@1.0.0",
        "index." + "write@1.0.0",
    )
    scan_roots = (
        REPO_ROOT / "app",
        REPO_ROOT / "pipelines",
        REPO_ROOT / "tools",
        REPO_ROOT / "tests",
    )
    self_path = Path(__file__).resolve()
    violations: list[str] = []
    for root in scan_roots:
        for file_path in sorted(root.rglob("*")):
            if not file_path.is_file() or file_path.suffix not in {".py", ".yaml", ".yml"}:
                continue
            if file_path.resolve() == self_path:
                continue
            text = file_path.read_text(encoding="utf-8")
            violations.extend(f"{file_path.relative_to(REPO_ROOT)}:{tok}" for tok in retired_tokens if tok in text)
    assert violations == [], f"发现已退役解析算子残留引用: {violations}"


def test_pr27_ac05_synthetic_suite_deterministic_parity(tmp_path: Path) -> None:
    """PR27-AC05: 拆解模块化后离线合成集全格式两次运行快照 100% 零差异。"""
    samples, cassette = build_synthetic_suite(cassette_dir=tmp_path / "vcr")
    adapter = RagProPipelineAdapter(vision_policy="allow_partial")
    snap_a = tmp_path / "snap_a"
    snap_b = tmp_path / "snap_b"

    async def _run_into(target_dir: Path) -> None:
        for sample in samples:
            parsed = await adapter.parse_bytes(
                doc_id=sample.ground_truth.doc_id,
                filename=sample.filename,
                raw_bytes=sample.raw_bytes,
                vision_cassette=cassette,
            )
            assert len(parsed.chunks) >= 1
            write_canonical_snapshots(parsed, target_dir)

    asyncio.run(_run_into(snap_a))
    asyncio.run(_run_into(snap_b))
    diff = compare_snapshot_dirs(snap_a, snap_b)
    assert diff.is_identical is True
    assert diff.changed_docs == []
