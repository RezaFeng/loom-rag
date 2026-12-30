# -*- coding: utf-8 -*-
"""解耦文档解析评测与回放 CLI（``fetch-academic`` / ``run`` / ``diff``，零 ``app`` 直接依赖）。"""

from __future__ import annotations

import argparse
import asyncio
import importlib
import json
import sys
import time
from pathlib import Path
from typing import Any

from tools.parsing_eval.adapters.base import ParserAdapter
from tools.parsing_eval.cassette import IntermediateCache, VisionCassette
from tools.parsing_eval.datasets import discover_local_corpus, fetch_academic_datasets, load_manifest_specs
from tools.parsing_eval.html_report import build_index_html, render_visual_diagnostic_html
from tools.parsing_eval.metrics import aggregate_suite_report, evaluate_document
from tools.parsing_eval.schema import DocumentEvalScore, GroundTruthSpec
from tools.parsing_eval.snapshots import compare_snapshot_dirs, sanitize_doc_dir_name, write_canonical_snapshots


def _load_adapter(
    adapter_spec: str,
    *,
    vision_mode: str = "off",
    force_page_vision: bool = False,
) -> ParserAdapter:
    """按注册名或 ``module:Class`` 动态加载解析器适配器，保持 CLI 核心零 ``app`` 依赖。"""
    target = "tools.parsing_eval.adapters.rag_pro:RagProPipelineAdapter" if adapter_spec == "rag-pro" else adapter_spec
    if ":" not in target:
        msg = f"无效适配器格式: {adapter_spec}（期望 'rag-pro' 或 'module:Class'）"
        raise ValueError(msg)
    mod_name, cls_name = target.split(":", 1)
    module = importlib.import_module(mod_name)
    cls = getattr(module, cls_name)
    if adapter_spec == "rag-pro":
        return cls(vision_mode=vision_mode, force_page_vision=force_page_vision)
    return cls()


def _run_evaluation(
    *,
    input_path: Path,
    adapter: ParserAdapter,
    snapshot_dir: Path | None,
    baseline_dir: Path | None,
    html_dir: Path | None,
    cassette_dir: Path | None,
    ir_cache_dir: Path | None,
    json_out: Path | None,
    limit: int | None,
) -> int:
    if input_path.is_file() and input_path.suffix.lower() == ".json":
        items = load_manifest_specs(input_path)
    elif input_path.is_dir():
        items = discover_local_corpus(input_path)
    elif input_path.is_file():
        items = [
            (
                input_path,
                GroundTruthSpec(
                    doc_id=f"file_{input_path.stem[:48]}",
                    source_path=str(input_path),
                    dataset="single_file",
                    filename=input_path.name,
                ),
            ),
        ]
    else:
        sys.stderr.write(f"输入路径不存在: {input_path}\n")
        return 2

    if limit is not None and limit > 0:
        items = items[:limit]

    cassette = VisionCassette(cassette_dir=cassette_dir, mode="replay") if cassette_dir is not None else None
    ir_cache = IntermediateCache(cache_dir=ir_cache_dir) if ir_cache_dir is not None else None

    scores: list[DocumentEvalScore] = []
    html_links: dict[str, str] = {}
    suite_started = time.perf_counter()

    if html_dir is not None:
        html_dir.mkdir(parents=True, exist_ok=True)

    with asyncio.Runner() as runner:
        for src_path, gt_spec in items:
            t0 = time.perf_counter()
            raw_bytes = src_path.read_bytes()
            filename = gt_spec.filename or src_path.name
            try:
                parsed = runner.run(
                    adapter.parse_bytes(
                        doc_id=gt_spec.doc_id,
                        filename=filename,
                        raw_bytes=raw_bytes,
                        vision_cassette=cassette,
                        ir_cache=ir_cache,
                        hot_replay_from_ir=ir_cache is not None,
                    ),
                )
                elapsed_ms = (time.perf_counter() - t0) * 1000.0
                score = evaluate_document(parsed, gt_spec, elapsed_ms=elapsed_ms)
                scores.append(score)

                if snapshot_dir is not None:
                    write_canonical_snapshots(parsed, snapshot_dir)

                if html_dir is not None:
                    safe_name = f"{sanitize_doc_dir_name(parsed.doc_id)}.html"
                    html_str = render_visual_diagnostic_html(parsed, raw_bytes, score=score)
                    (html_dir / safe_name).write_text(html_str, encoding="utf-8")
                    html_links[parsed.doc_id] = safe_name
            except (OSError, ValueError, RuntimeError, KeyError) as exc:
                elapsed_ms = (time.perf_counter() - t0) * 1000.0
                scores.append(
                    DocumentEvalScore(
                        doc_id=gt_spec.doc_id,
                        dataset=gt_spec.dataset,
                        filename=filename,
                        detected_format="error",
                        elapsed_ms=round(elapsed_ms, 2),
                        page_count=0,
                        heading_count=0,
                        table_count=0,
                        chunk_count=0,
                        error=f"{type(exc).__name__}: {exc}",
                    ),
                )

    total_ms = (time.perf_counter() - suite_started) * 1000.0
    report = aggregate_suite_report(adapter.name, scores, total_elapsed_ms=total_ms)
    report_dict: dict[str, Any] = report.to_dict()

    if baseline_dir is not None and snapshot_dir is not None:
        diff_res = compare_snapshot_dirs(baseline_dir, snapshot_dir)
        report_dict["snapshot_parity"] = {
            "is_identical": diff_res.is_identical,
            "changed_docs": diff_res.changed_docs,
            "missing_in_candidate": diff_res.missing_in_candidate,
            "extra_in_candidate": diff_res.extra_in_candidate,
        }
        sys.stdout.write(diff_res.to_text(max_lines=120))

    if html_dir is not None:
        (html_dir / "index.html").write_text(build_index_html(report_dict, html_links), encoding="utf-8")

    if json_out is not None:
        json_out.parent.mkdir(parents=True, exist_ok=True)
        json_out.write_text(json.dumps(report_dict, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    sys.stdout.write(
        json.dumps(
            {
                "adapter": report.adapter_name,
                "total_docs": report.total_docs,
                "succeeded_docs": report.succeeded_docs,
                "failed_docs": report.failed_docs,
                "total_elapsed_ms": report.total_elapsed_ms,
                "summary": report.summary,
                "by_dataset": report.by_dataset,
            },
            ensure_ascii=False,
            indent=2,
        )
        + "\n",
    )
    return 0 if report.failed_docs == 0 else 1


def build_parser() -> argparse.ArgumentParser:
    """构造 CLI 参数解析器。"""
    parser = argparse.ArgumentParser(prog="tools.parsing_eval", description="解耦式文档解析评测、录播回放与 2D 视觉诊断工具")
    sub = parser.add_subparsers(dest="command", required=True)

    p_fetch = sub.add_parser("fetch-academic", help="下载并转换 OmniDocBench + HRDoc + READoc 学术真值子集")
    p_fetch.add_argument("--out-dir", type=Path, default=Path("tests/datasets/academic"))
    p_fetch.add_argument(
        "--tracked-manifest",
        type=Path,
        default=Path("tools/parsing_eval/manifests/academic_samples.json"),
    )

    p_run = sub.add_parser("run", help="执行文档解析回放、四维算分、快照落盘与 2D 画框报告")
    p_run.add_argument("--input", type=Path, required=True, help="manifest.json、文档目录或单个文件路径")
    p_run.add_argument("--adapter", type=str, default="rag-pro", help="适配器名称或 module:Class")
    p_run.add_argument("--snapshot-dir", type=Path, default=None)
    p_run.add_argument("--baseline-dir", type=Path, default=None)
    p_run.add_argument("--html-dir", type=Path, default=None)
    p_run.add_argument("--cassette-dir", type=Path, default=None)
    p_run.add_argument("--ir-cache-dir", type=Path, default=None)
    p_run.add_argument("--json-out", type=Path, default=None)
    p_run.add_argument("--limit", type=int, default=None)
    p_run.add_argument(
        "--vision-mode",
        type=str,
        choices=("off", "auto", "mineru_vlm", "paddle_vlm"),
        default="off",
        help="视觉推理模式：off（纯 CPU）/ auto（按当前环境配置构建）/ mineru_vlm（MinerU 2.5 + Qwen VLM）/ paddle_vlm（PaddleOCR-VL OpenAI Chat + Qwen VLM）",
    )
    p_run.add_argument(
        "--force-page-vision",
        action="store_true",
        help="强制将 PDF 页面光栅化为 150 DPI 扫描页，直接评测整页视觉引擎对比纯 CPU",
    )

    p_diff = sub.add_parser("diff", help="比对两个三件套快照目录并输出统一 Diff")
    p_diff.add_argument("--baseline", type=Path, required=True)
    p_diff.add_argument("--candidate", type=Path, required=True)
    return parser


def main(argv: list[str] | None = None) -> int:
    """CLI 主入口。"""
    args = build_parser().parse_args(argv)
    if args.command == "fetch-academic":
        res = fetch_academic_datasets(args.out_dir, tracked_manifest_path=args.tracked_manifest)
        sys.stdout.write(
            json.dumps(
                {
                    "out_dir": str(args.out_dir),
                    "total_samples": res["total_samples"],
                    "manifest": str(args.out_dir / "manifest.json"),
                },
                ensure_ascii=False,
                indent=2,
            )
            + "\n",
        )
        return 0

    if args.command == "diff":
        diff_res = compare_snapshot_dirs(args.baseline, args.candidate)
        sys.stdout.write(diff_res.to_text(max_lines=400))
        return 0 if diff_res.is_identical else 1

    adapter = _load_adapter(
        args.adapter,
        vision_mode=str(getattr(args, "vision_mode", "off")),
        force_page_vision=bool(getattr(args, "force_page_vision", False)),
    )
    return _run_evaluation(
        input_path=args.input,
        adapter=adapter,
        snapshot_dir=args.snapshot_dir,
        baseline_dir=args.baseline_dir,
        html_dir=args.html_dir,
        cassette_dir=args.cassette_dir,
        ir_cache_dir=args.ir_cache_dir,
        json_out=args.json_out,
        limit=args.limit,
    )
