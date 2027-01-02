"""End-to-end loom-rag visual operator ablation (PR27 CPU vs PaddleOCR-VL pipeline vs MinerU2.5-Pro).

Calls loom-rag's actual VisionProviderRegistry.from_settings(cfg).recognize_page(...)
against real deployed services on the exact page manifests exported by run_ocr_vision_3way.py:
  - paddleocr: Official PaddleOCR-VL full pipeline serving POST /layout-parsing
  - mineru:    MinerU2.5-Pro two-stage operator via mineru-vl-utils OpenAI /v1

Extract all non-failed, non-furniture blocks (including tables) for OCR scoring and
ViDoRe TAT-DQA indexing so table content is preserved consistently across providers.
"""

from __future__ import annotations

import argparse
import asyncio
import html
import json
import logging
import os
import re
import subprocess
import sys
import tempfile
import time
from collections import Counter
from difflib import SequenceMatcher
from pathlib import Path
from typing import Any

logging.basicConfig(level=logging.INFO, format="[%(asctime)s] %(message)s", datefmt="%H:%M:%S")
log = logging.getLogger("run_loom_vlm_ablation")


def norm_text(s: str) -> str:
    """Normalize HTML/whitespace/case for OCR comparison."""
    cleaned = html.unescape(s or "")
    cleaned = re.sub(r"<[^>]+>", " ", cleaned)
    return re.sub(r"\s+", "", cleaned).lower()


def text_sim(gt: str, pred: str) -> float:
    """Compute normalized edit similarity (1 - NED), preferring rapidfuzz when installed."""
    a, b = norm_text(gt), norm_text(pred)
    if not a and not b:
        return 1.0
    if not a or not b:
        return 0.0
    try:
        from rapidfuzz.distance import Levenshtein

        return max(0.0, 1.0 - Levenshtein.distance(a, b) / max(len(a), len(b)))
    except ImportError:
        return SequenceMatcher(None, a[:6000], b[:6000]).ratio()


def char_f1_rec(gt: str, pred: str) -> dict[str, float]:
    """Compute bag-of-characters precision, recall, and F1."""
    a, b = norm_text(gt), norm_text(pred)
    if not a:
        val = 1.0 if not b else 0.0
        return {"char_recall": val, "char_precision": val, "char_f1": val}
    ca, cb = Counter(a), Counter(b)
    inter = sum((ca & cb).values())
    rec = inter / len(a)
    prec = inter / max(1, len(b))
    f1 = 2.0 * prec * rec / max(1e-9, prec + rec)
    return {"char_recall": round(rec, 4), "char_precision": round(prec, 4), "char_f1": round(f1, 4)}


def extract_page_text(res: Any) -> str:
    """Extract all non-failed, non-furniture blocks including tables from a VisionPageResult."""
    return "\n".join(blk.text.strip() for blk in res.blocks if not blk.failed and blk.kind != "furniture" and str(blk.text or "").strip())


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
    """Run VisionProviderRegistry.recognize_page over every manifest page and aggregate metrics."""
    rows: list[dict[str, Any]] = []
    for i, pi in enumerate(pages_info, 1):
        img_path = Path(pi["img_path"])
        img_bytes = await asyncio.to_thread(img_path.read_bytes)
        mime = "image/png" if img_path.suffix.lower() == ".png" else "image/jpeg"
        t0 = time.perf_counter()
        err: str | None = None
        pred = ""
        provider_kind = ""
        bbox_precision = ""
        block_count = 0
        table_count = 0
        confidence = 0.0
        try:
            res = await reg.recognize_page(img_bytes, page_no=1, mime_type=mime, use_cache=False)
            pred = extract_page_text(res)
            provider_kind = str(getattr(res.provider_kind, "value", res.provider_kind))
            bbox_precision = str(getattr(res.bbox_precision, "value", res.bbox_precision))
            block_count = len(res.blocks)
            table_count = len(res.table_blocks())
            confidence = round(float(res.confidence), 4)
        except Exception as exc:  # noqa: BLE001
            err = f"{type(exc).__name__}: {str(exc)[:220]}"
        elapsed = round(time.perf_counter() - t0, 2)
        gt = str(pi["gt_text"])
        cf = char_f1_rec(gt, pred)
        sim = round(text_sim(gt, pred), 4)
        rows.append(
            {
                "idx": i,
                "category": pi.get("category"),
                "language": pi.get("language"),
                "gt_chars": len(norm_text(gt)),
                "s": elapsed,
                "sim": sim,
                **cf,
                "pred_chars": len(norm_text(pred)),
                "provider_kind": provider_kind,
                "bbox_precision": bbox_precision,
                "block_count": block_count,
                "table_count": table_count,
                "conf": confidence,
                "error": err,
            },
        )
        if i % 5 == 0 or i == len(pages_info) or err is not None:
            log.info(
                "  [%s] %d/%d last=%.2fs sim=%.4f F1=%.4f blk=%d tbl=%d bbox=%s err=%s",
                label,
                i,
                len(pages_info),
                elapsed,
                sim,
                cf["char_f1"],
                block_count,
                table_count,
                bbox_precision,
                err,
            )

    def _agg(sub: list[dict[str, Any]]) -> dict[str, Any]:
        n = max(1, len(sub))
        return {
            "ok": sum(1 for r in sub if not r["error"]),
            "total": len(sub),
            "avg_s": round(sum(float(r["s"]) for r in sub) / n, 2),
            "avg_sim_1_minus_ned": round(sum(float(r["sim"]) for r in sub) / n, 4),
            "avg_char_recall": round(sum(float(r["char_recall"]) for r in sub) / n, 4),
            "avg_char_f1": round(sum(float(r["char_f1"]) for r in sub) / n, 4),
            "avg_blocks": round(sum(int(r["block_count"]) for r in sub) / n, 2),
            "total_tables": sum(int(r["table_count"]) for r in sub),
            "exact_bbox_pages": sum(1 for r in sub if r["bbox_precision"] in {"exact_element", "PrecExactElement"}),
        }

    by_cat = {cat: _agg([r for r in rows if str(r["category"]) == cat]) for cat in sorted({str(r["category"]) for r in rows})}
    return {"n_pages": len(rows), "overall": _agg(rows), "by_category": by_cat, "pages": rows}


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
        vd_err = 0
        vd_exact_bbox = 0
        vd_tables = 0
        t_vd = time.perf_counter()
        for i, vp in enumerate(vd_pages, 1):
            img_path = Path(vp["img_path"])
            mime = "image/png" if img_path.suffix.lower() == ".png" else "image/jpeg"
            try:
                res = await reg.recognize_page(await asyncio.to_thread(img_path.read_bytes), page_no=1, mime_type=mime, use_cache=False)
                vd_texts[vp["fn"]] = extract_page_text(res)
                if str(getattr(res.bbox_precision, "value", res.bbox_precision)) in {"exact_element", "PrecExactElement"}:
                    vd_exact_bbox += 1
                vd_tables += len(res.table_blocks())
            except Exception as exc:  # noqa: BLE001
                vd_err += 1
                vd_texts[vp["fn"]] = ""
                log.warning("  [%s-ViDoRe] err on %s: %s", label, vp["fn"], exc)
            if i % 10 == 0 or i == len(vd_pages):
                log.info("  [%s-ViDoRe] %d/%d (%.1fs, err=%d, exact_bbox=%d)", label, i, len(vd_pages), time.perf_counter() - t_vd, vd_err, vd_exact_bbox)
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
            "error_pages": vd_err,
            "exact_bbox_pages": vd_exact_bbox,
            "total_tables": vd_tables,
            **vd_ret,
        },
    }


def main() -> None:
    """Run real loom-rag SPI visual operator ablation against saved page manifests."""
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
    for provider in selected:
        if provider not in key_map:
            raise SystemExit(f"Unknown model/provider: {provider} (expected paddleocr or mineru)")
        out_key = key_map[provider]
        try:
            out[out_key] = asyncio.run(_run_provider(args, provider, manifest, vd_manifest))
        except Exception as exc:
            log.exception("%s failed: %s", provider, exc)
            out[out_key] = {"error": f"{type(exc).__name__}: {exc}"}
        out_path.write_text(json.dumps(out, indent=2, ensure_ascii=False), encoding="utf-8")
        log.info("Persisted %s to %s", out_key, out_path)

    log.info("=== LOOM-RAG SPI VLM COMPARISON COMPLETE ===")


if __name__ == "__main__":
    main()
