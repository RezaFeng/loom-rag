# -*- coding: utf-8 -*-
"""PR28 分族入库流水线定型、视觉算子拆分与目录树瘦身单元测试（PR28-AC01..AC05）。"""

from __future__ import annotations

import asyncio
import hashlib
import io
from pathlib import Path
from typing import Any

import pytest
import yaml
from PIL import Image, ImageDraw

from app.components.builtin import build_ingest_handlers, ensure_builtin_operators_registered
from app.components.parsing import PARSING_OPERATOR_SPECS
from app.core.custom_exception import CustomException
from app.documents.tagging import TaxonomyTagSpec
from app.integrations.vision_spi import VisionBlock, VisionPageResult, VisionProviderKind, VisionProviderRegistry
from app.pipelines.compiler import compile_pipeline
from app.pipelines.contracts import (
    DOMNode,
    IndexBundle,
    MediaAsset,
    SourceRef,
    UnifiedDOM,
    build_slim_outline_roots,
)
from app.pipelines.executor import execute_pipeline
from app.pipelines.registry import OperatorRegistry
from app.pipelines.templates import (
    DEFAULT_IMAGE_INGEST_PIPELINE,
    DEFAULT_NATIVE_PDF_INGEST_PIPELINE,
    DEFAULT_OFFICE_INGEST_PIPELINE,
    DEFAULT_PDF_INGEST_PIPELINE,
    DEFAULT_SPREADSHEET_INGEST_PIPELINE,
    DEFAULT_TEXT_INGEST_PIPELINE,
    INGEST_PIPELINE_TEMPLATES,
    resolve_pipeline_reference,
)
from app.utils.html_table import TableCellSpec, TableGrid
from tests.fixtures.office_builders import make_solid_png
from tests.fixtures.pdf_builders import build_text_and_scan_pdf

REPO_ROOT = Path(__file__).resolve().parents[2]
PIPELINES_DIR = REPO_ROOT / "pipelines"
_RETIRED_COMPOSITE_VISION_OP = "vision." + "resolve@1.0.0"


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


def _walk_dict_nodes(nodes: list[dict[str, Any]]) -> list[dict[str, Any]]:
    collected: list[dict[str, Any]] = []
    for item in nodes:
        collected.append(item)
        children = item.get("children") or []
        if children:
            collected.extend(_walk_dict_nodes(children))
    return collected


# ---------------------------------------------------------------------------
# PR28-AC01: 15 个解析算子注册 & 6 套 YAML 与 Python 模板摘要 100% 一致
# ---------------------------------------------------------------------------


def test_pr28_ac01_six_family_yaml_and_template_parity() -> None:
    """PR28-AC01: 15 个解析算子全部注册；6 个入库 YAML 与 Python 模板编译摘要与节点拓扑 100% 一致。"""
    registry = ensure_builtin_operators_registered(OperatorRegistry())

    assert len(PARSING_OPERATOR_SPECS) == 15
    op_ids = {spec.op_id for spec in PARSING_OPERATOR_SPECS}
    assert _RETIRED_COMPOSITE_VISION_OP not in op_ids
    for op_id in op_ids:
        assert registry.get(op_id).op_id == op_id

    expected_pairs: dict[str, dict[str, Any]] = {
        "pdf-multimodal": DEFAULT_PDF_INGEST_PIPELINE,
        "native-pdf": DEFAULT_NATIVE_PDF_INGEST_PIPELINE,
        "office-document": DEFAULT_OFFICE_INGEST_PIPELINE,
        "image-vision": DEFAULT_IMAGE_INGEST_PIPELINE,
        "spreadsheet-table": DEFAULT_SPREADSHEET_INGEST_PIPELINE,
        "structured-text": DEFAULT_TEXT_INGEST_PIPELINE,
    }

    digests: dict[str, str] = {}
    for name, py_tpl in expected_pairs.items():
        assert INGEST_PIPELINE_TEMPLATES[name] == py_tpl
        assert resolve_pipeline_reference(f"{name}@1") == py_tpl
        yaml_text = (PIPELINES_DIR / f"{name}.yaml").read_text(encoding="utf-8")
        yaml_obj = yaml.safe_load(yaml_text)
        assert yaml_obj["name"] == name

        compiled_yaml = compile_pipeline(yaml_text, registry=registry)
        compiled_py = compile_pipeline(py_tpl, registry=registry)
        assert compiled_yaml.compiled_digest == compiled_py.compiled_digest
        digests[name] = compiled_py.compiled_digest

    # native-pdf 必须独立于 pdf-multimodal，零视觉算子且开启 allow_partial_vision
    assert digests["native-pdf"] != digests["pdf-multimodal"]
    native_ops = [n["op"] for n in DEFAULT_NATIVE_PDF_INGEST_PIPELINE["nodes"]]
    assert len(native_ops) == 8
    assert "vision.page_parse@1.0.0" not in native_ops
    assert "vision.figure_parse@1.0.0" not in native_ops
    tree_node = next(n for n in DEFAULT_NATIVE_PDF_INGEST_PIPELINE["nodes"] if n["id"] == "tree")
    assert tree_node["with"]["allow_partial_vision"] is True

    # pdf-multimodal / office-document / image-vision 均为 10 节点，视觉拆分顺序严格正确
    for multimodal_name in ("pdf-multimodal", "office-document", "image-vision"):
        ops = [n["op"] for n in expected_pairs[multimodal_name]["nodes"]]
        assert len(ops) == 10
        assert ops.index("vision.page_parse@1.0.0") < ops.index("dom.assemble@1.0.0")
        assert ops.index("structure.repair@1.0.0") < ops.index("vision.figure_parse@1.0.0")
        assert ops.index("vision.figure_parse@1.0.0") < ops.index("table.normalize@1.0.0")
        assert ops.index("tag.skeleton@1.0.0") < ops.index("index.prepare@1.0.0")

    # spreadsheet-table 挂入 vision.figure_parse，关闭跨页拼表并启用 table profile
    sheet_nodes = {n["id"]: n for n in DEFAULT_SPREADSHEET_INGEST_PIPELINE["nodes"]}
    assert len(sheet_nodes) == 8
    assert sheet_nodes["figures"]["op"] == "vision.figure_parse@1.0.0"
    assert sheet_nodes["tables"]["with"]["stitch_cross_page_tables"] is False
    assert sheet_nodes["tables"]["with"]["drop_empty_tables"] is True
    assert sheet_nodes["chunks"]["with"]["profile"] == "table"


# ---------------------------------------------------------------------------
# PR28-AC02: 静态编译器拒绝已退役 vision.resolve 与 structure.repair 旧表格参数
# ---------------------------------------------------------------------------


def test_pr28_ac02_compiler_rejects_retired_vision_resolve_and_removed_repair_table_params() -> None:
    """PR28-AC02: 引用已退役复合视觉算子或给 structure.repair 传旧表格参数必须被编译器拒绝。"""
    registry = ensure_builtin_operators_registered(OperatorRegistry())

    repair_spec = registry.get("structure.repair@1.0.0")
    assert "stitch_cross_page_tables" not in repair_spec.allowed_params
    assert "split_kv_headers" not in repair_spec.allowed_params
    assert len(repair_spec.allowed_params) == 8

    # 1. 引用已退役复合视觉算子触发未知算子拒绝
    retired_vision_pipeline: dict[str, Any] = {
        "kind": "ingest",
        "name": "retired-vision-test",
        "version": 1,
        "input": "source_ref/v1",
        "nodes": [
            {"id": "pages", "op": "pdf.decode@1.0.0", "from": "input"},
            {"id": "probed", "op": "page.probe@1.0.0", "from": "pages"},
            {"id": "resolved", "op": _RETIRED_COMPOSITE_VISION_OP, "from": "probed"},
            {"id": "tree", "op": "dom.assemble@1.0.0", "from": "resolved"},
            {"id": "chunks", "op": "chunk.hybrid@1.0.0", "from": "tree"},
            {"id": "bundle", "op": "index.prepare@1.0.0", "from": ["tree", "chunks"]},
        ],
        "output": "bundle",
    }
    with pytest.raises(CustomException) as retired_exc:
        compile_pipeline(retired_vision_pipeline, registry=registry)
    assert retired_exc.value.status_code == 400

    # 2. 给 structure.repair@1.0.0 传入已删除表格参数触发 40031 拒绝
    for removed_param in ("stitch_cross_page_tables", "split_kv_headers"):
        bad_repair_pipeline: dict[str, Any] = {
            "kind": "ingest",
            "name": f"bad-repair-{removed_param}",
            "version": 1,
            "input": "source_ref/v1",
            "nodes": [
                {"id": "decoded", "op": "text.decode@1.0.0", "from": "input"},
                {"id": "tree", "op": "dom.assemble@1.0.0", "from": "decoded"},
                {
                    "id": "repaired",
                    "op": "structure.repair@1.0.0",
                    "from": "tree",
                    "with": {removed_param: True},
                },
                {"id": "chunks", "op": "chunk.hybrid@1.0.0", "from": "repaired"},
                {"id": "bundle", "op": "index.prepare@1.0.0", "from": ["repaired", "chunks"]},
            ],
            "output": "bundle",
        }
        with pytest.raises(CustomException) as param_exc:
            compile_pipeline(bad_repair_pipeline, registry=registry)
        assert param_exc.value.status_code == 400
        assert param_exc.value.custom_code == 40031


# ---------------------------------------------------------------------------
# PR28-AC03: native-pdf 纯 CPU 优雅占位 & pdf-multimodal 插图视觉后置顺序
# ---------------------------------------------------------------------------


class _RecordingFigureVisionProvider:
    """记录视觉调用次数的轻量桩提供方，用于验证装饰性页眉 Logo 不消耗视觉调用。"""

    kind: VisionProviderKind = VisionProviderKind.QWEN_VLM
    model_ver: str = "vlm-pr28-test"

    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    def is_available(self) -> bool:
        return True

    async def parse_page(
        self,
        image_bytes: bytes,
        *,
        page_no: int,
        mime_type: str = "image/png",
        tenant_id: str = "",
        kb_id: str = "",
        prompt: str | None = None,
        max_tokens: int | None = None,
        **kwargs: Any,
    ) -> VisionPageResult:
        del image_bytes, mime_type, tenant_id, kb_id, max_tokens, kwargs
        self.calls.append({"page_no": page_no, "prompt": prompt or ""})
        return VisionPageResult(
            page_no=page_no,
            blocks=[VisionBlock(kind="paragraph", text="系统架构拓扑示意图：网关层通过负载均衡转发至检索服务。")],
            provider_kind=self.kind,
        )


def test_pr28_ac03_native_pdf_graceful_placeholder_and_figure_parse_after_repair() -> None:
    """PR28-AC03: native-pdf 无视觉模型优雅占位完成；pdf-multimodal 先修结构再解析正文插图且跳过页眉 Logo。"""
    registry = ensure_builtin_operators_registered(OperatorRegistry())

    # 1. 含 1 页数字页 + 1 页扫描页的混合 PDF 走 native-pdf@1（无视觉提供方）
    mixed_pdf = build_text_and_scan_pdf(
        [
            ("# 第1章 系统概述", "本系统采用模块化分层架构，支持离线稳定运行。"),
            None,
        ],
    )
    native_compiled = compile_pipeline(DEFAULT_NATIVE_PDF_INGEST_PIPELINE, registry=registry)
    native_handlers = build_ingest_handlers(
        doc_title="mixed_native.pdf",
        tenant_id="tenant-pr28",
        kb_id="kb-pr28",
        doc_uid="doc-pr28-native",
        doc_version=1,
        build_uid="build-pr28-native",
        vision_policy="strict",
        vision_resolver=None,
        vision_registry=None,
    )
    bundle, traces = asyncio.run(
        execute_pipeline(
            compiled=native_compiled,
            initial_input=_make_source("mixed_native.pdf", mixed_pdf, "application/pdf"),
            handlers=native_handlers,
            context={"tenant_id": "tenant-pr28"},
        ),
    )
    assert isinstance(bundle, IndexBundle)
    assert bundle.chunk_count >= 1
    trace_ops = [t.op for t in traces]
    assert "vision.page_parse@1.0.0" not in trace_ops
    assert "vision.figure_parse@1.0.0" not in trace_ops
    assert any(w.get("code") == "VISION_SKIP_PAGE" and w.get("page_no") == 2 for w in bundle.dom.warnings)

    # 2. pdf-multimodal 顺序验证：structure.repair 先于 vision.figure_parse，页眉 Logo 不触发视觉调用
    provider = _RecordingFigureVisionProvider()
    vis_registry = VisionProviderRegistry(providers=[provider])
    logo_bytes = make_solid_png(20, 20)
    # 构造非纯色的多块连线架构图，避免被 figure_triage 误判为纯色装饰图
    img = Image.new("RGB", (640, 480), color=(255, 255, 255))
    draw = ImageDraw.Draw(img)
    for idx in range(6):
        x0 = 40 + idx * 90
        y0 = 60 + (idx % 3) * 110
        draw.rectangle([x0, y0, x0 + 70, y0 + 70], fill=(30 + idx * 35, 100, 220 - idx * 25), outline=(0, 0, 0), width=3)
        draw.line([x0 + 70, y0 + 35, x0 + 95, y0 + 80], fill=(200, 40, 40), width=4)
    buf = io.BytesIO()
    img.save(buf, format="PNG")
    diagram_bytes = buf.getvalue()

    raw_dom = UnifiedDOM(
        doc_title="架构设计手册",
        std_series_key=None,
        std_year=None,
        is_draft=False,
        root_nodes=[
            DOMNode(
                node_id="h1",
                parent_id=None,
                kind="heading",
                title="第1章 核心架构",
                text="",
                level=1,
                page_no=1,
                children=[
                    DOMNode(
                        node_id="fig_logo",
                        parent_id="h1",
                        kind="figure",
                        title="",
                        text="",
                        level=2,
                        page_no=1,
                        meta={"asset_id": "asset_logo"},
                    ),
                    DOMNode(
                        node_id="fig_arch",
                        parent_id="h1",
                        kind="figure",
                        title="图1 系统架构图",
                        text="",
                        level=2,
                        page_no=1,
                        meta={"asset_id": "asset_arch", "caption": "图1 系统架构图"},
                    ),
                ],
            ),
        ],
        assets={
            "asset_logo": MediaAsset(
                asset_id="asset_logo",
                sha256=hashlib.sha256(logo_bytes).hexdigest(),
                mime_type="image/png",
                image_bytes=logo_bytes,
                width=20,
                height=20,
                in_furniture_layer=True,
                occurrence_count=5,
            ),
            "asset_arch": MediaAsset(
                asset_id="asset_arch",
                sha256=hashlib.sha256(diagram_bytes).hexdigest(),
                mime_type="image/png",
                image_bytes=diagram_bytes,
                width=640,
                height=480,
                in_furniture_layer=False,
                occurrence_count=1,
            ),
        },
    )

    # 通过最小编译 DAG 验证 structure.repair -> vision.figure_parse -> table.normalize -> chunk -> tag -> bundle 顺序
    sub_pipeline = compile_pipeline(
        {
            "kind": "ingest",
            "name": "pr28-figure-order-check",
            "version": 1,
            "input": "dom_ref/v1",
            "nodes": [
                {"id": "repaired", "op": "structure.repair@1.0.0", "from": "input"},
                {"id": "figures", "op": "vision.figure_parse@1.0.0", "from": "repaired"},
                {"id": "tables", "op": "table.normalize@1.0.0", "from": "figures"},
                {"id": "chunks", "op": "chunk.hybrid@1.0.0", "from": "tables"},
                {"id": "tagged", "op": "tag.skeleton@1.0.0", "from": ["tables", "chunks"]},
                {"id": "bundle", "op": "index.prepare@1.0.0", "from": ["tables", "tagged"]},
            ],
            "output": "bundle",
        },
        registry=registry,
    )
    fig_handlers = build_ingest_handlers(
        doc_title="架构设计手册",
        tenant_id="tenant-pr28",
        kb_id="kb-pr28",
        doc_uid="doc-pr28-fig",
        doc_version=1,
        build_uid="build-pr28-fig",
        vision_registry=vis_registry,
    )
    fig_bundle, fig_traces = asyncio.run(
        execute_pipeline(
            compiled=sub_pipeline,
            initial_input=raw_dom,
            handlers=fig_handlers,
            context={"tenant_id": "tenant-pr28"},
        ),
    )
    fig_ops = [t.op for t in fig_traces]
    assert fig_ops.index("structure.repair@1.0.0") < fig_ops.index("vision.figure_parse@1.0.0")
    assert len(provider.calls) == 1
    assert "第1章 核心架构" in provider.calls[0]["prompt"]
    assert fig_bundle.dom.metrics["vision_figure"]["element_filtered_decorative"] == 1
    assert fig_bundle.dom.metrics["vision_figure"]["element_resolved_total"] == 1


# ---------------------------------------------------------------------------
# PR28-AC04: 图内 tag.skeleton@1.0.0 生效且 worker_runner.py 无图外打标
# ---------------------------------------------------------------------------


def test_pr28_ac04_in_dag_skeleton_tagging_and_no_out_of_graph_tagging_in_worker() -> None:
    """PR28-AC04: tag.skeleton@1.0.0 在 DAG 内部为切块注入标签分面，worker_runner.py 无图外打标。"""
    worker_src = (REPO_ROOT / "app" / "services" / "ingestion" / "worker_runner.py").read_text(encoding="utf-8")
    assert "tag_document_with_llm_skeleton" not in worker_src

    registry = ensure_builtin_operators_registered(OperatorRegistry())
    compiled = compile_pipeline(DEFAULT_TEXT_INGEST_PIPELINE, registry=registry)

    pool_calls = 0

    async def _taxonomy_pool_port(_ctx: dict[str, Any]) -> list[TaxonomyTagSpec]:
        nonlocal pool_calls
        pool_calls += 1
        return [
            TaxonomyTagSpec(
                dimension="doc_domain",
                canonical_name="云原生架构",
                aliases=("微服务", "容器编排"),
                match_hints=("云原生", "Kubernetes", "网关"),
            ),
        ]

    handlers = build_ingest_handlers(
        doc_title="云原生网关治理指南",
        tenant_id="tenant-pr28",
        kb_id="kb-pr28",
        doc_uid="doc-pr28-tag",
        doc_version=1,
        build_uid="build-pr28-tag",
        taxonomy_pool_port=_taxonomy_pool_port,
    )
    md_bytes = "# 第1章 云原生网关规范\n所有微服务必须通过统一 Kubernetes 网关接入并记录审计日志。\n".encode()
    bundle, traces = asyncio.run(
        execute_pipeline(
            compiled=compiled,
            initial_input=_make_source("gateway_guide.md", md_bytes),
            handlers=handlers,
            context={
                "tenant_id": "tenant-pr28",
                "llm_tagging_enabled": False,
                "llm_tagging_model_name": "custom-tag-model",
            },
        ),
    )

    trace_ops = [t.op for t in traces]
    assert "tag.skeleton@1.0.0" in trace_ops
    assert trace_ops.index("tag.skeleton@1.0.0") < trace_ops.index("index.prepare@1.0.0")
    assert pool_calls == 1
    assert bundle.dom.metrics["tagging"]["applied"] is True
    assert "云原生架构" in bundle.dom.tags.get("doc_domain", [])
    assert any("doc_domain:云原生架构" in chunk.tag_facets for chunk in bundle.chunks)


# ---------------------------------------------------------------------------
# PR28-AC05: KbDocTree.tree_json 目录树瘦身与无标题文档兜底根骨架
# ---------------------------------------------------------------------------


def test_pr28_ac05_slim_outline_prunes_paragraph_leaves_and_keeps_fallback_root() -> None:
    """PR28-AC05: 瘦身目录树裁剪纯段落叶子并聚合 token_count；无标题纯文本保留 1 个紧凑根摘要骨架。"""
    # 1. 多章节文档含 120 个段落叶子、1 张表格与 1 张附图
    para_children = [
        DOMNode(
            node_id=f"p{idx}",
            parent_id="h1",
            kind="paragraph",
            title="",
            text="这是一段用于验证目录树瘦身裁剪与字数聚合的标准正文内容。" * 2,
            level=2,
            page_no=1 + (idx // 20),
        )
        for idx in range(120)
    ]
    sample_table = DOMNode(
        node_id="t1",
        parent_id="h1",
        kind="table",
        title="表1 性能指标",
        text="指标 | 阈值\nP99 | 50ms",
        level=2,
        page_no=2,
        table_grid=TableGrid(
            num_rows=2,
            num_cols=2,
            cells=(
                TableCellSpec(row=0, col=0, text="指标", is_header=True),
                TableCellSpec(row=0, col=1, text="阈值", is_header=True),
                TableCellSpec(row=1, col=0, text="P99"),
                TableCellSpec(row=1, col=1, text="50ms"),
            ),
        ),
    )
    sample_figure = DOMNode(
        node_id="f1",
        parent_id="h1",
        kind="figure",
        title="图1 部署拓扑",
        text="拓扑说明",
        level=2,
        page_no=3,
        asset_ref="assets/f1.png",
    )
    root_heading = DOMNode(
        node_id="h1",
        parent_id=None,
        kind="heading",
        title="第1章 性能设计",
        text="",
        level=1,
        page_no=1,
        children=[*para_children, sample_table, sample_figure],
    )
    chunk_ranges = {"h1": (0, 18), "t1": (16, 17), "f1": (17, 18)}

    slim_roots = build_slim_outline_roots([root_heading], chunk_ranges, doc_title="性能规范")
    assert len(slim_roots) == 1
    all_slim_nodes = _walk_dict_nodes(slim_roots)
    kinds = [n["kind"] for n in all_slim_nodes]
    assert "paragraph" not in kinds
    assert kinds == ["heading", "table", "figure"]
    assert slim_roots[0]["chunk_start"] == 0
    assert slim_roots[0]["chunk_end"] == 18
    # 120 个段落叶子的估算 Token 必须聚合到父章节 token_count
    expected_para_tokens = sum((len(p.text) + 1) // 2 for p in para_children)
    assert slim_roots[0]["token_count"] == expected_para_tokens
    for node in all_slim_nodes:
        assert "text" not in node
        assert "table_grid" not in node

    # 2. 纯无标题扁平文档（仅 paragraph 根节点）保留 1 个紧凑根摘要骨架节点
    flat_paras = [
        DOMNode(node_id="fp1", parent_id=None, kind="paragraph", title="", text="第一段纯文本记录。", level=0, page_no=1),
        DOMNode(node_id="fp2", parent_id=None, kind="paragraph", title="", text="第二段补充说明文本。", level=0, page_no=1),
    ]
    flat_ranges = {"fp1": (0, 1), "fp2": (1, 2)}
    fallback_roots = build_slim_outline_roots(flat_paras, flat_ranges, doc_title="无标题备忘录")
    assert len(fallback_roots) == 1
    summary = fallback_roots[0]
    assert summary["node_id"] == "fp1"
    assert summary["kind"] == "section"
    assert summary["title"] == "无标题备忘录"
    assert summary["level"] == 1
    assert summary["chunk_start"] == 0
    assert summary["chunk_end"] == 2
    assert summary["token_count"] == sum((len(p.text) + 1) // 2 for p in flat_paras)
    assert "text" not in summary
    assert "table_grid" not in summary

    # 缺省标题回退为 "正文"
    default_title_roots = build_slim_outline_roots(flat_paras, flat_ranges, doc_title="")
    assert default_title_roots[0]["title"] == "正文"
