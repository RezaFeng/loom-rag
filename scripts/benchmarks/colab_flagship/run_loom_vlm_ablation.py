"""End-to-end loom-rag visual operator ablation (PR27 CPU vs PaddleOCR-VL pipeline vs MinerU2.5-Pro).

Calls loom-rag's actual ``VisionProviderRegistry.from_settings(cfg).recognize_page(...)``
with production skew/red-seal probes against real deployed services on the exact page
manifests exported by ``run_ocr_vision_3way.py``:
  - paddleocr: Official PaddleOCR-VL full pipeline serving ``POST /layout-parsing``
  - mineru:    MinerU2.5-Pro two-stage operator via ``mineru-vl-utils`` OpenAI ``/v1``

Produces separated 3-view metrics (``body_only_1_ned``, ``all_content_1_ned``,
``table_teds``, ``table_teds_struct``), source-page grouping (``group_by_source_page_id``),
and enforces strict zero-error/full-page completion gating via ``assert_complete_ocr_run``.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

try:
    from scripts.benchmarks.colab_flagship.ocr_error_attribution import (
        OcrErrorAttribution,
        aggregate_ocr_attributions,
        assert_complete_ocr_run,
        attribute_ocr_errors,
        compute_three_view_ocr_metrics,
        group_by_source_page_id,
        normalize_ocr_text,
    )
    from scripts.benchmarks.colab_flagship.run_ocr_vision_3way import (
        char_f1_rec,
        extract_vision_page_views,
        mean_optional,
        recognize_page_with_production_probes,
    )
except ModuleNotFoundError:
    from ocr_error_attribution import (  # type: ignore[no-redef]
        OcrErrorAttribution,
        aggregate_ocr_attributions,
        assert_complete_ocr_run,
        attribute_ocr_errors,
        compute_three_view_ocr_metrics,
        group_by_source_page_id,
        normalize_ocr_text,
    )
    from run_ocr_vision_3way import (  # type: ignore[no-redef]
        char_f1_rec,
        extract_vision_page_views,
        mean_optional,
        recognize_page_with_production_probes,
    )

logging.basicConfig(level=logging.INFO, format="[%(asctime)s] %(message)s", datefmt="%H:%M:%S")
log = logging.getLogger("run_loom_vlm_ablation")


def _eval_vidore_texts(
    args: argparse.Namespace,
    page_list: list[str],
    text_by_fn: dict[str, str],
    queries: list[dict[str, str]],
    kb_id: str,
) -> dict[str, Any]:
    """Delegate ViDoRe indexing & scoring to eval_vidore_helper.py inside loom-rag's venv."""
    helper = Path(__file__).resolve().with_name("eval_vidore_helper.py")
    if not helper.exists():
        helper = Path("/content/eval_vidore_helper.py")
    with tempfile.TemporaryDirectory() as tmpdir:
        inp = Path(tmpdir) / f"{kb_id}_in.json"
        out = Path(tmpdir) / f"{kb_id}_out.json"
        inp.write_text(
            json.dumps({"page_list": page_list, "text_by_fn": text_by_fn, "queries": queries, "kb_id": kb_id}, ensure_ascii=False),
            encoding="utf-8",
        )
        cmd = [
            args.loom_python,
            str(helper),
            str(inp),
            str(out),
            "--loom-root",
            args.loom_root,
            "--gpu-url",
            args.gpu_url,
            "--qdrant-url",
            args.qdrant_url,
        ]
        subprocess.check_call(cmd)  # noqa: S603
        return dict(json.loads(out.read_text(encoding="utf-8")))


def _nvidia_used_mb() -> float:
    """Query total GPU memory used via nvidia-smi in MiB."""
    try:
        out = subprocess.check_output(
            ["nvidia-smi", "--query-gpu=memory.used", "--format=csv,noheader,nounits"],  # noqa: S607
            text=True,
        ).strip()
        return float(out.splitlines()[0].strip())
    except (OSError, subprocess.SubprocessError, ValueError, IndexError):
        return 0.0


def _build_registry(args: argparse.Namespace, provider: str) -> Any:
    """Construct a real loom-rag VisionProviderRegistry targeting one isolated operator."""
    from app.core.config import BaseConfig
    from app.integrations.vision_spi import VisionProviderRegistry

    if provider == "paddleocr":
        cfg = BaseConfig(
            ENV="test",
            VISION_LOCAL_OCR_ENABLED=False,
            PDF_ONNX_LAYOUT_ENABLED=False,
            VISION_PADDLEOCR_BASE_URL=args.paddle_url,
            VISION_PADDLEOCR_MODEL=args.paddle_model,
            VISION_PADDLEOCR_TIMEOUT_SECONDS=args.timeout_seconds,
            VISION_MINERU_BASE_URL="",
            VISION_QWEN_VLM_BASE_URL="",
            KB_OFFLINE_STRICT=True,
        )
    elif provider == "mineru":
        cfg = BaseConfig(
            ENV="test",
            VISION_LOCAL_OCR_ENABLED=False,
            PDF_ONNX_LAYOUT_ENABLED=False,
            VISION_PADDLEOCR_BASE_URL="",
            VISION_MINERU_BASE_URL=args.mineru_url,
            VISION_MINERU_MODEL=args.mineru_model,
            VISION_MINERU_TIMEOUT_SECONDS=args.timeout_seconds,
            VISION_QWEN_VLM_BASE_URL="",
            KB_OFFLINE_STRICT=True,
        )
    else:
        raise ValueError(f"Unsupported provider: {provider}")
    return VisionProviderRegistry.from_settings(cfg)


async def _recognize_manifest(
    reg: Any,
    label: str,
    pages_info: list[dict[str, Any]],
) -> dict[str, Any]:
    """Run ``recognize_page`` with production skew/red-seal probes and emit 3-view + source-grouped metrics."""
    rows: list[dict[str, Any]] = []
    attrs: list[OcrErrorAttribution] = []
    for i, pi in enumerate(pages_info, 1):
        img_path = Path(pi["img_path"])
        img_bytes = await asyncio.to_thread(img_path.read_bytes)
        mime = "image/png" if img_path.suffix.lower() == ".png" else "image/jpeg"
        t0 = time.perf_counter()
        err: str | None = None
        pred_body = ""
        pred_all = ""
        pred_tables: list[str] = []
        pred_blocks: list[Any] = []
        provider_kind = ""
        bbox_precision = ""
        block_count = 0
        table_count = 0
        confidence = 0.0
        skew_angle = 0.0
        needs_deskew = False
        has_red_seal = False
        try:
            res, skew_angle, needs_deskew, has_red_seal = await recognize_page_with_production_probes(reg, img_bytes, page_no=1, mime_type=mime)
            pred_body, pred_all, pred_tables = extract_vision_page_views(res)
            pred_blocks = list(res.blocks)
            provider_kind = str(getattr(res.provider_kind, "value", res.provider_kind))
            bbox_precision = str(getattr(res.bbox_precision, "value", res.bbox_precision))
            block_count = len(res.blocks)
            table_count = len(res.table_blocks())
            confidence = round(float(res.confidence), 4)
        except Exception as exc:  # noqa: BLE001
            err = f"{type(exc).__name__}: {str(exc)[:220]}"
        elapsed = round(time.perf_counter() - t0, 2)
        gt_body = str(pi["gt_body_text"])
        gt_all = str(pi["gt_all_content_text"])
        gt_tables: list[str] = list(pi.get("gt_tables") or [])
        views = compute_three_view_ocr_metrics(
            gt_body_text=gt_body,
            pred_body_text=pred_body,
            gt_all_content_text=gt_all,
            pred_all_content_text=pred_all,
            gt_tables=gt_tables,
            pred_tables=pred_tables,
        )
        attr = attribute_ocr_errors(
            gt_body,
            pred_blocks,
            gt_tables=gt_tables,
            pred_tables=pred_tables,
            gt_furniture_text=str(pi.get("gt_furniture_text") or ""),
        )
        attrs.append(attr)
        cf = char_f1_rec(gt_all, pred_all)
        source_page_id = str(pi.get("source_page_id") or img_path.stem)
        rows.append(
            {
                "idx": i,
                "source_page_id": source_page_id,
                "category": pi.get("category"),
                "language": pi.get("language"),
                "gt_chars": len(normalize_ocr_text(gt_all)),
                "gt_body_chars": len(normalize_ocr_text(gt_body)),
                "s": elapsed,
                **views,
                **cf,
                "pred_chars": len(normalize_ocr_text(pred_all)),
                "provider_kind": provider_kind,
                "bbox_precision": bbox_precision,
                "block_count": block_count,
                "table_count": table_count,
                "conf": confidence,
                "skew_angle": skew_angle,
                "needs_deskew": needs_deskew,
                "has_red_seal": has_red_seal,
                "attribution": attr.to_dict(),
                "error": err,
            },
        )
        if i % 5 == 0 or i == len(pages_info) or err is not None:
            log.info(
                "  [%s] %d/%d last=%.2fs body=%.4f all=%.4f F1=%.4f blk=%d tbl=%d deskew=%s seal=%s err=%s",
                label,
                i,
                len(pages_info),
                elapsed,
                views["body_only_1_ned"],
                views["all_content_1_ned"],
                cf["char_f1"],
                block_count,
                table_count,
                needs_deskew,
                has_red_seal,
                err,
            )

    def _agg(sub: list[dict[str, Any]]) -> dict[str, Any]:
        n = max(1, len(sub))
        err_cnt = sum(1 for r in sub if r["error"])
        teds_vals = [r["table_teds"] for r in sub if r["table_teds"] is not None]
        teds_struct_vals = [r["table_teds_struct"] for r in sub if r["table_teds_struct"] is not None]
        return {
            "ok": len(sub) - err_cnt,
            "errors": err_cnt,
            "total": len(sub),
            "avg_s": round(sum(float(r["s"]) for r in sub) / n, 2),
            "avg_body_only_1_ned": round(sum(float(r["body_only_1_ned"]) for r in sub) / n, 4),
            "avg_all_content_1_ned": round(sum(float(r["all_content_1_ned"]) for r in sub) / n, 4),
            "avg_table_teds": mean_optional(teds_vals),
            "avg_table_teds_struct": mean_optional(teds_struct_vals),
            "table_pages": len(teds_vals),
            "avg_char_recall": round(sum(float(r["char_recall"]) for r in sub) / n, 4),
            "avg_char_f1": round(sum(float(r["char_f1"]) for r in sub) / n, 4),
            "avg_blocks": round(sum(int(r["block_count"]) for r in sub) / n, 2),
            "total_tables": sum(int(r["table_count"]) for r in sub),
            "exact_bbox_pages": sum(1 for r in sub if r["bbox_precision"] in {"exact_element", "PrecExactElement"}),
        }

    by_cat = {cat: _agg([r for r in rows if str(r["category"]) == cat]) for cat in sorted({str(r["category"]) for r in rows})}
    return {
        "n_pages": len(rows),
        "overall": _agg(rows),
        "by_category": by_cat,
        "source_page_grouped": group_by_source_page_id(rows),
        "error_attribution": aggregate_ocr_attributions(attrs),
        "pages": rows,
    }


async def _run_provider(
    args: argparse.Namespace,
    provider: str,
    manifest: dict[str, Any],
    vd_manifest: dict[str, Any],
) -> dict[str, Any]:
    """Evaluate one real loom-rag visual operator on s8a, s8b, and s7 ViDoRe."""
    reg = _build_registry(args, provider)
    label = "PaddleOCR-VL" if provider == "paddleocr" else "MinerU2.5-Pro"
    vram_start = _nvidia_used_mb()
    log.info("=== Running loom-rag SPI %s (VRAM=%.0f MiB) ===", label, vram_start)
    try:
        s8a = await _recognize_manifest(reg, f"{label}-s8a", manifest["s8a"])
        s8b = await _recognize_manifest(reg, f"{label}-s8b", manifest["s8b"])

        vd_pages = vd_manifest["pages"]
        vd_texts: dict[str, str] = {}
        vd_errors: list[dict[str, Any]] = []
        vd_exact_bbox = 0
        vd_tables = 0
        t_vd = time.perf_counter()
        for i, vp in enumerate(vd_pages, 1):
            img_path = Path(vp["img_path"])
            mime = "image/png" if img_path.suffix.lower() == ".png" else "image/jpeg"
            try:
                img_bytes = await asyncio.to_thread(img_path.read_bytes)
                res, _skew, _deskew, _seal = await recognize_page_with_production_probes(reg, img_bytes, page_no=1, mime_type=mime)
                _body, all_text, _tbls = extract_vision_page_views(res)
                vd_texts[vp["fn"]] = all_text
                if str(getattr(res.bbox_precision, "value", res.bbox_precision)) in {"exact_element", "PrecExactElement"}:
                    vd_exact_bbox += 1
                vd_tables += len(res.table_blocks())
            except Exception as exc:  # noqa: BLE001
                vd_texts[vp["fn"]] = ""
                vd_errors.append({"provider": provider, "suite": "s7_vidore", "page": vp["fn"], "error": f"{type(exc).__name__}: {exc}"})
                log.warning("  [%s-ViDoRe] err on %s: %s", label, vp["fn"], exc)
            if i % 10 == 0 or i == len(vd_pages):
                log.info(
                    "  [%s-ViDoRe] %d/%d (%.1fs, err=%d, exact_bbox=%d)",
                    label,
                    i,
                    len(vd_pages),
                    time.perf_counter() - t_vd,
                    len(vd_errors),
                    vd_exact_bbox,
                )
        vd_ocr_s = round(time.perf_counter() - t_vd, 2)
    finally:
        aclose = getattr(reg, "aclose", None)
        if callable(aclose):
            await aclose()

    vram_end = _nvidia_used_mb()
    vd_ret = _eval_vidore_texts(args, [p["fn"] for p in vd_pages], vd_texts, vd_manifest["queries"], f"vidore_{provider}_spi")
    return {
        "provider": provider,
        "mode": "loom_rag_vision_provider_registry",
        "endpoint": args.paddle_url if provider == "paddleocr" else args.mineru_url,
        "model": args.paddle_model if provider == "paddleocr" else args.mineru_model,
        "pipeline_meta": args.pipeline_meta,
        "total_gpu_used_mb_start": vram_start,
        "total_gpu_used_mb_end": vram_end,
        "s8a_omnidocbench_v15": s8a,
        "s8b_real5_omnidocbench": s8b,
        "s7_vidore_tatdqa": {
            "ocr_sec": vd_ocr_s,
            "processed_pages": len(vd_texts),
            "error_pages": len(vd_errors),
            "errors": vd_errors,
            "exact_bbox_pages": vd_exact_bbox,
            "total_tables": vd_tables,
            **vd_ret,
        },
    }


def main() -> None:
    """Run real loom-rag SPI visual operator ablation with strict zero-error completion gating."""
    parser = argparse.ArgumentParser(description="End-to-end loom-rag visual operator ablation via VisionProviderRegistry.")
    parser.add_argument("--results-dir", default="/content/results")
    parser.add_argument("--loom-root", default="/content/loom-rag")
    parser.add_argument("--loom-python", default="/content/loom-rag/.venv/bin/python")
    parser.add_argument("--gpu-url", default="http://127.0.0.1:8090")
    parser.add_argument("--qdrant-url", default="http://127.0.0.1:6333")
    parser.add_argument("--models", default="paddleocr,mineru", help="Comma-separated: paddleocr,mineru")
    parser.add_argument("--paddle-url", default="http://127.0.0.1:8118")
    parser.add_argument("--paddle-model", default="paddleocr-vl-pipeline")
    parser.add_argument("--mineru-url", default="http://127.0.0.1:8119")
    parser.add_argument("--mineru-model", default="mineru2.5-pro-2605-1.2b")
    parser.add_argument("--timeout-seconds", type=float, default=300.0)
    parser.add_argument("--pipeline-meta", default="")
    args = parser.parse_args()

    os.environ["ENV"] = "test"
    os.environ["KB_OFFLINE_STRICT"] = "true"
    os.environ["QDRANT_ENABLED"] = "true"
    os.environ["QDRANT_URL"] = args.qdrant_url
    os.environ["QDRANT_PREFER_GRPC"] = "false"

    results_dir = Path(args.results_dir)
    sys.path.insert(0, str(args.loom_root))
    manifest = json.loads((results_dir / "vision_manifest.json").read_text(encoding="utf-8"))
    vd_manifest = json.loads((results_dir / "vidore_manifest.json").read_text(encoding="utf-8"))
    selected = [m.strip().lower() for m in args.models.split(",") if m.strip()]
    out_path = results_dir / "s78_loom_vlm_comparison.json"
    out: dict[str, Any] = json.loads(out_path.read_text(encoding="utf-8")) if out_path.exists() else {}

    key_map = {"paddleocr": "paddleocr_vl_pipeline", "mineru": "mineru_2_5_pro"}
    pages_per_provider = len(manifest["s8a"]) + len(manifest["s8b"]) + len(vd_manifest["pages"])
    expected_pages = pages_per_provider * len(selected)
    processed_pages = 0
    error_count = 0
    error_details: list[dict[str, Any]] = []

    for provider in selected:
        if provider not in key_map:
            raise SystemExit(f"Unknown model/provider: {provider} (expected paddleocr or mineru)")
        out_key = key_map[provider]
        try:
            prov_res = asyncio.run(_run_provider(args, provider, manifest, vd_manifest))
            out[out_key] = prov_res
            for suite_key in ("s8a_omnidocbench_v15", "s8b_real5_omnidocbench"):
                for page_row in prov_res[suite_key].get("pages", []):
                    processed_pages += 1
                    if page_row.get("error"):
                        error_count += 1
                        error_details.append({"provider": provider, "suite": suite_key, "idx": page_row.get("idx"), "error": page_row["error"]})
            s7_res = prov_res["s7_vidore_tatdqa"]
            processed_pages += int(s7_res.get("processed_pages", 0))
            error_count += int(s7_res.get("error_pages", 0))
            error_details.extend(s7_res.get("errors", []))
        except Exception as exc:
            log.exception("%s failed: %s", provider, exc)
            err_msg = f"{type(exc).__name__}: {exc}"
            out[out_key] = {"error": err_msg}
            error_count += 1
            error_details.append({"provider": provider, "suite": "provider_fatal", "error": err_msg})
        out_path.write_text(json.dumps(out, indent=2, ensure_ascii=False), encoding="utf-8")
        log.info("Persisted %s to %s", out_key, out_path)

    assert_complete_ocr_run(
        expected_pages,
        processed_pages,
        error_count,
        results_dir / "VLM_ABLATION_DONE",
        failure_manifest_path=results_dir / "VLM_ABLATION_DONE.failed.json",
        error_details=error_details,
        suite_name="loom_vlm_ablation",
    )
    log.info("=== LOOM-RAG SPI VLM COMPARISON COMPLETE ===")


if __name__ == "__main__":
    main()
