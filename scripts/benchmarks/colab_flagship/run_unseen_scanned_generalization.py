"""Unseen scanned/degraded document generalization benchmark (PR38-39 CPU OCR vs GPU VLMs).

Evaluates ``loom-rag`` providers through production ``VisionProviderRegistry.from_settings(cfg)``
and ``recognize_page_with_production_probes(...)`` across 5 strictly unseen public benchmarks
(zero overlap with locked S7/S8a/S8b manifests):
  - U1: Disjoint held-out PaddlePaddle/Real5-OmniDocBench (30 pages, 6/category, ZH/multi-col/tables)
  - U2: nielsr/funsd test split (30 noisy scanned enterprise forms, reading-order GT + word F1)
  - U3: getomni-ai/ocr-benchmark PHOTO/LOW_QUALITY docs & tables (30 pages, strict CAPTCHA exclusion)
  - U4: vidore/docvqa_test_subsampled (40 unique scanned pages + queries, E2E Qdrant + rerank RAG)
  - U5: vidore/tabfquad_test_subsampled (35 unique FR/EN industrial table pages + queries, E2E RAG)

Exports a frozen ``unseen_manifest.json`` on first run so ``--provider cpu``, ``--provider paddleocr``,
and optional ``--provider mineru`` execute on byte-for-byte identical pages, GT, and queries.
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import html
import io
import json
import logging
import os
import re
import statistics
import subprocess
import sys
import tempfile
import time
from collections import Counter
from collections.abc import Mapping, Sequence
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
        _build_omnidoc_gt_index,
        _extract_gt,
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
        _build_omnidoc_gt_index,
        _extract_gt,
        char_f1_rec,
        extract_vision_page_views,
        mean_optional,
        recognize_page_with_production_probes,
    )

logging.basicConfig(level=logging.INFO, format="[%(asctime)s] %(message)s", datefmt="%H:%M:%S")
log = logging.getLogger("run_unseen_scanned_generalization")

REAL5_CATEGORIES: tuple[str, ...] = (
    "Real5-OmniDocBench-Scanning",
    "Real5-OmniDocBench-Skew",
    "Real5-OmniDocBench-Illumination",
    "Real5-OmniDocBench-Warping",
    "Real5-OmniDocBench-Screen-Photography",
)

ALLOWED_OMNI_QUALITIES: frozenset[str] = frozenset({"PHOTO", "LOW_QUALITY"})
ALLOWED_OMNI_FORMATS: frozenset[str] = frozenset(
    {
        "TABLE",
        "PHOTO_TABLE",
        "SCANNED_TABLE",
        "SCANNED_FORM",
        "FORM",
        "PHOTO_RECEIPT",
        "SHIPPING_INVOICE",
        "ACCOUNT_STATEMENT",
        "PATIENT_INTAKE",
        "COMMERCIAL_LEASE_AGREEMENT",
        "EQUIPMENT_INSPECTION",
        "PETITION_FORM",
        "DELIVERY_NOTE",
        "CREDIT_CARD_STATEMENT",
        "PATENT",
        "PAY_IN_SHEET",
        "SHIFT_SCHEDULE",
    },
)

_WORD_TOKEN_RE = re.compile(r"[a-z0-9]+")
_MD_SEP_ROW_RE = re.compile(r"^\s*\|?\s*:?-{3,}:?(?:\s*\|\s*:?-{3,}:?)*\s*\|?\s*$")
_MD_DECOR_RE = re.compile(r"(?:^\s{0,3}#{1,6}\s+|[*_`~]+)")


def is_allowed_omni_sample(metadata_raw: str | Mapping[str, Any] | None) -> tuple[bool, str, str]:
    """Check whether a getomni-ai/ocr-benchmark row is an allowed PHOTO/LOW_QUALITY document (never CAPTCHA)."""
    if isinstance(metadata_raw, Mapping):
        meta = dict(metadata_raw)
    elif isinstance(metadata_raw, str) and metadata_raw.strip():
        try:
            parsed = json.loads(metadata_raw)
            meta = parsed if isinstance(parsed, dict) else {}
        except json.JSONDecodeError:
            meta = {}
    else:
        meta = {}

    fmt = str(meta.get("format") or "").strip().upper()
    qual = str(meta.get("documentQuality") or "").strip().upper()
    if "CAPTCHA" in fmt or "CAPTCHA" in qual:
        return False, fmt, qual
    allowed = qual in ALLOWED_OMNI_QUALITIES and fmt in ALLOWED_OMNI_FORMATS
    return allowed, fmt, qual


def unwrap_markdown_literal(raw: Any) -> str:
    """Decode JSON-quoted Markdown strings when wrapped in quotes, otherwise return stripped text."""
    text = str(raw or "").strip()
    if not text or text.lower() == "null":
        return ""
    if len(text) >= 2 and text[0] == '"' and text[-1] == '"':
        try:
            decoded = json.loads(text)
            if isinstance(decoded, str):
                return decoded.strip()
        except json.JSONDecodeError:
            pass
    return text


def _split_md_pipe_row(line: str) -> list[str]:
    """Split one Markdown pipe table row into stripped cell strings."""
    stripped = line.strip()
    if stripped.startswith("|"):
        stripped = stripped[1:]
    if stripped.endswith("|"):
        stripped = stripped[:-1]
    return [cell.strip() for cell in stripped.split("|")]


def _clean_md_inline(text: str) -> str:
    """Remove simple Markdown inline emphasis and heading markers while preserving text."""
    return _MD_DECOR_RE.sub("", text).strip()


def markdown_to_gt_views(md_text: str) -> dict[str, Any]:
    """Split Markdown ground truth into body-only text, all-content text, and canonical HTML tables."""
    lines = (md_text or "").splitlines()
    body_parts: list[str] = []
    all_parts: list[str] = []
    gt_tables: list[str] = []
    idx = 0
    n = len(lines)

    while idx < n:
        cur = lines[idx]
        if "|" in cur and idx + 1 < n and _MD_SEP_ROW_RE.match(lines[idx + 1]):
            header_cells = [_clean_md_inline(c) for c in _split_md_pipe_row(cur)]
            rows: list[list[str]] = []
            j = idx + 2
            while j < n and "|" in lines[j] and lines[j].strip() and not _MD_SEP_ROW_RE.match(lines[j]):
                rows.append([_clean_md_inline(c) for c in _split_md_pipe_row(lines[j])])
                j += 1
            if header_cells and rows:
                tr_parts = [
                    "<tr>" + "".join(f"<th>{html.escape(c)}</th>" for c in header_cells) + "</tr>",
                    *("<tr>" + "".join(f"<td>{html.escape(c)}</td>" for c in r) + "</tr>" for r in rows),
                ]
                gt_tables.append("<table>" + "".join(tr_parts) + "</table>")
                for row_cells in (header_cells, *rows):
                    row_text = " ".join(c for c in row_cells if c)
                    if row_text:
                        all_parts.append(row_text)
                idx = j
                continue
        cleaned = _clean_md_inline(cur)
        if cleaned:
            body_parts.append(cleaned)
            all_parts.append(cleaned)
        idx += 1

    return {
        "gt_body_text": "\n".join(body_parts),
        "gt_all_content_text": "\n".join(all_parts),
        "gt_furniture_text": "",
        "gt_tables": gt_tables,
    }


def reconstruct_funsd_reading_order(
    words: Sequence[str],
    bboxes: Sequence[Sequence[int | float]],
) -> tuple[str, list[str]]:
    """Group entity-ordered FUNSD word boxes into deterministic top-to-bottom, left-to-right text lines."""
    items: list[tuple[float, float, float, float, str]] = []
    heights: list[float] = []
    for raw_word, raw_box in zip(words, bboxes, strict=False):
        word = str(raw_word or "").strip()
        if not word or len(raw_box) != 4:
            continue
        x0, y0, _x1, y1 = (float(v) for v in raw_box)
        yc = 0.5 * (y0 + y1)
        h = max(1.0, y1 - y0)
        heights.append(h)
        items.append((yc, x0, y0, h, word))

    if not items:
        return "", []

    med_h = statistics.median(heights)
    tol = max(8.0, 0.5 * med_h)
    items.sort(key=lambda it: (it[0], it[1], it[2]))

    lines: list[list[tuple[float, float, float, float, str]]] = []
    line_means: list[float] = []
    for it in items:
        if lines and abs(it[0] - line_means[-1]) <= tol:
            lines[-1].append(it)
            line_means[-1] = sum(x[0] for x in lines[-1]) / len(lines[-1])
        else:
            lines.append([it])
            line_means.append(it[0])

    ordered_lines = [line for _, line in sorted(zip(line_means, lines, strict=True), key=lambda pair: pair[0])]
    text_lines = [" ".join(tok[4] for tok in sorted(line, key=lambda x: (x[1], x[2]))) for line in ordered_lines]
    full_text = "\n".join(text_lines)
    tokens = _WORD_TOKEN_RE.findall(full_text.lower())
    return full_text, tokens


def word_f1_rec(gt_text: str, pred_text: str) -> dict[str, float]:
    """Compute bag-of-words precision, recall, and F1 over alphanumeric lowercased tokens."""
    gt_tokens = _WORD_TOKEN_RE.findall((gt_text or "").lower())
    pred_tokens = _WORD_TOKEN_RE.findall((pred_text or "").lower())
    if not gt_tokens:
        val = 1.0 if not pred_tokens else 0.0
        return {"word_recall": val, "word_precision": val, "word_f1": val}
    cg, cp = Counter(gt_tokens), Counter(pred_tokens)
    inter = sum((cg & cp).values())
    rec = inter / len(gt_tokens)
    prec = inter / max(1, len(pred_tokens))
    f1 = 2.0 * prec * rec / max(1e-9, prec + rec)
    return {"word_recall": round(rec, 4), "word_precision": round(prec, 4), "word_f1": round(f1, 4)}


def select_disjoint_real5_candidates(
    all_files: Sequence[str],
    gt_by_name: Mapping[str, dict[str, Any]],
    excluded_source_ids: set[str],
    *,
    per_cat: int = 6,
) -> list[dict[str, Any]]:
    """Select stratified held-out Real5-OmniDocBench candidates with zero source_page_id overlap."""
    selected: list[dict[str, Any]] = []
    for cat in REAL5_CATEGORIES:
        cat_label = cat.replace("Real5-OmniDocBench-", "")
        buckets: dict[tuple[bool, bool, bool, str, str], list[tuple[str, str, dict[str, Any]]]] = {}
        for f in sorted(all_files):
            if not f.startswith(cat + "/") or not f.lower().endswith((".png", ".jpg", ".jpeg")):
                continue
            it = gt_by_name.get(Path(f).name) or gt_by_name.get(Path(f).stem)
            if not it:
                continue
            pi = it.get("page_info") or {}
            pa = pi.get("page_attribute") or {}
            source_id = Path(str(pi.get("image_path") or Path(f).name)).stem
            if source_id in excluded_source_ids:
                continue
            dets = it.get("layout_dets") or []
            if not any(d.get("text") or d.get("html") for d in dets):
                continue
            ds_name = str(pa.get("data_source") or "other")
            lang = str(pa.get("language") or "other")
            has_tbl = any(str(d.get("category_type") or "").lower() == "table" for d in dets)
            bkey = (ds_name == "PPT2PDF", lang == "english", not has_tbl, ds_name, lang)
            buckets.setdefault(bkey, []).append((source_id, f, it))

        ordered_keys = sorted(buckets.keys())
        picked: list[tuple[str, str, dict[str, Any]]] = []
        seen_in_cat: set[str] = set()
        for round_idx in range(per_cat + 4):
            for bk in ordered_keys:
                if round_idx >= len(buckets[bk]):
                    continue
                sid, fpath, it = buckets[bk][round_idx]
                if sid in seen_in_cat:
                    continue
                seen_in_cat.add(sid)
                picked.append((sid, fpath, it))
                if len(picked) >= per_cat:
                    break
            if len(picked) >= per_cat:
                break

        for sid, fpath, it in picked:
            pa = (it.get("page_info") or {}).get("page_attribute") or {}
            selected.append(
                {
                    "repo_file": fpath,
                    "source_page_id": sid,
                    "category": cat_label,
                    "data_source": str(pa.get("data_source") or "other"),
                    "language": str(pa.get("language") or "other"),
                    "gt_item": it,
                },
            )
    return selected


def _prepare_vidore_subset(
    dataset_id: str,
    out_dir: Path,
    *,
    max_pages: int,
    prefix: str,
) -> dict[str, Any]:
    """Download a ViDoRe split and build collision-free page manifest + all matching queries."""
    from datasets import load_dataset

    out_dir.mkdir(parents=True, exist_ok=True)
    ds = load_dataset(dataset_id, split="test")
    logical_to_key: dict[tuple[str, str], str] = {}
    page_paths: dict[str, str] = {}
    queries: list[dict[str, str]] = []

    for row in ds:
        q = str(row.get("query") or "").strip()
        im = row.get("image")
        raw_fn = str(row.get("image_filename") or "")
        raw_page = str(row.get("page") or "")
        if not q or im is None:
            continue
        lkey = (raw_fn, raw_page)
        if lkey in logical_to_key:
            queries.append({"q": q, "fn": logical_to_key[lkey]})
            continue
        if len(page_paths) >= max_pages:
            continue
        buf = io.BytesIO()
        im.convert("RGB").save(buf, format="PNG")
        png_bytes = buf.getvalue()
        sha8 = hashlib.sha256(png_bytes).hexdigest()[:8]
        stem = re.sub(r"[^a-zA-Z0-9_-]+", "_", Path(raw_fn).stem or prefix)[:40]
        page_key = f"{stem}_p{raw_page}_{sha8}" if raw_page else f"{stem}_{sha8}"
        img_out = out_dir / f"{prefix}_{len(page_paths):03d}_{sha8}.png"
        img_out.write_bytes(png_bytes)
        logical_to_key[lkey] = page_key
        page_paths[page_key] = str(img_out)
        queries.append({"q": q, "fn": page_key})

    pages = [{"fn": fn, "img_path": page_paths[fn]} for fn in sorted(page_paths.keys())]
    return {"dataset": dataset_id, "pages": pages, "queries": queries}


def prepare_unseen_manifest(args: argparse.Namespace) -> dict[str, Any]:
    """Build and persist the frozen 5-suite unseen generalization manifest (165 pages, 0 overlap with S8a/S8b)."""
    from datasets import load_dataset
    from huggingface_hub import hf_hub_download, list_repo_files

    results_dir = Path(args.results_dir)
    unseen_dir = Path(args.unseen_dir)
    unseen_dir.mkdir(parents=True, exist_ok=True)
    manifest_path = results_dir / "unseen_manifest.json"
    if manifest_path.exists():
        log.info("Reusing frozen unseen manifest: %s", manifest_path)
        return dict(json.loads(manifest_path.read_text(encoding="utf-8")))

    vision_manifest_path = results_dir / "vision_manifest.json"
    excluded_ids: set[str] = set()
    if vision_manifest_path.exists():
        vm = json.loads(vision_manifest_path.read_text(encoding="utf-8"))
        for key in ("s8a", "s8b"):
            for item in vm.get(key) or []:
                sid = str(item.get("source_page_id") or "").strip()
                if sid:
                    excluded_ids.add(sid)
    log.info("Excluded locked S8a/S8b source_page_ids: %d", len(excluded_ids))

    # U1: Disjoint Real5-OmniDocBench (ZH / multi-column / tables across 5 degradations)
    log.info("Preparing U1 (disjoint Real5-OmniDocBench, %d/cat)...", args.u1_per_cat)
    _items, gt_by_name = _build_omnidoc_gt_index()
    all_real5_files = list_repo_files("PaddlePaddle/Real5-OmniDocBench", repo_type="dataset")
    u1_cands = select_disjoint_real5_candidates(all_real5_files, gt_by_name, excluded_ids, per_cat=args.u1_per_cat)
    u1_pages: list[dict[str, Any]] = []
    for cand in u1_cands:
        lp = hf_hub_download("PaddlePaddle/Real5-OmniDocBench", cand["repo_file"], repo_type="dataset")
        gt_views = _extract_gt(cand["gt_item"])
        u1_pages.append(
            {
                "img_path": lp,
                "source_page_id": cand["source_page_id"],
                "category": cand["category"],
                "data_source": cand["data_source"],
                "language": cand["language"],
                **gt_views,
            },
        )
    u1_overlap = len({p["source_page_id"] for p in u1_pages} & excluded_ids)
    if u1_overlap != 0:
        raise RuntimeError(f"Disjoint invariant violated: u1 overlap with S8a/S8b = {u1_overlap}")
    log.info("Prepared U1: %d pages (overlap=%d)", len(u1_pages), u1_overlap)

    # U2: nielsr/funsd test split (noisy scanned enterprise forms)
    log.info("Preparing U2 (nielsr/funsd test, %d pages)...", args.u2_pages)
    funsd_dir = unseen_dir / "funsd"
    funsd_dir.mkdir(parents=True, exist_ok=True)
    funsd_ds = load_dataset("nielsr/funsd", split="test")
    u2_pages: list[dict[str, Any]] = []
    for idx, row in enumerate(funsd_ds):
        if len(u2_pages) >= args.u2_pages:
            break
        im = row.get("image")
        if im is None:
            continue
        gt_text, _tokens = reconstruct_funsd_reading_order(row.get("words") or [], row.get("bboxes") or [])
        if not gt_text.strip():
            continue
        fid = str(row.get("id") or idx)
        p_out = funsd_dir / f"funsd_{idx:03d}_{fid}.png"
        im.convert("RGB").save(p_out, format="PNG")
        u2_pages.append(
            {
                "img_path": str(p_out),
                "source_page_id": f"funsd_test_{fid}",
                "category": "scanned_form",
                "language": "english",
                "gt_body_text": gt_text,
                "gt_all_content_text": gt_text,
                "gt_furniture_text": "",
                "gt_tables": [],
            },
        )
    log.info("Prepared U2: %d pages", len(u2_pages))

    # U3: getomni-ai/ocr-benchmark PHOTO / LOW_QUALITY docs & tables (strictly zero CAPTCHA)
    log.info("Preparing U3 (getomni-ai/ocr-benchmark PHOTO/LOW_QUALITY, %d pages)...", args.u3_pages)
    omni_dir = unseen_dir / "omni_photo"
    omni_dir.mkdir(parents=True, exist_ok=True)
    omni_ds = load_dataset("getomni-ai/ocr-benchmark", split="test")
    u3_pages: list[dict[str, Any]] = []
    for row in omni_ds:
        if len(u3_pages) >= args.u3_pages:
            break
        allowed, fmt, qual = is_allowed_omni_sample(row.get("metadata"))
        if not allowed:
            continue
        md = unwrap_markdown_literal(row.get("true_markdown_output"))
        im = row.get("image")
        if not md or im is None:
            continue
        views = markdown_to_gt_views(md)
        if not normalize_ocr_text(views["gt_all_content_text"]):
            continue
        oid = str(row.get("id") or len(u3_pages))
        p_out = omni_dir / f"omni_{len(u3_pages):03d}_id{oid}.png"
        im.convert("RGB").save(p_out, format="PNG")
        u3_pages.append(
            {
                "img_path": str(p_out),
                "source_page_id": f"omni_{oid}",
                "category": f"{qual}:{fmt}",
                "document_quality": qual,
                "document_format": fmt,
                "language": "english",
                **views,
            },
        )
    captcha_seen = sum(1 for p in u3_pages if "CAPTCHA" in str(p.get("document_format") or "").upper())
    if captcha_seen != 0:
        raise RuntimeError(f"CAPTCHA filter violated: {captcha_seen} rows found")
    log.info("Prepared U3: %d pages (captcha_count=0)", len(u3_pages))

    # U4: ViDoRe DocVQA (scanned industry/historical pages + queries)
    log.info("Preparing U4 (vidore/docvqa_test_subsampled, %d pages)...", args.u4_pages)
    u4_data = _prepare_vidore_subset("vidore/docvqa_test_subsampled", unseen_dir / "vidore_docvqa", max_pages=args.u4_pages, prefix="docvqa")
    log.info("Prepared U4: %d pages, %d queries", len(u4_data["pages"]), len(u4_data["queries"]))

    # U5: ViDoRe TabFQuAD (multilingual FR/EN industrial tables + queries)
    log.info("Preparing U5 (vidore/tabfquad_test_subsampled, %d pages)...", args.u5_pages)
    u5_data = _prepare_vidore_subset("vidore/tabfquad_test_subsampled", unseen_dir / "vidore_tabfquad", max_pages=args.u5_pages, prefix="tabfquad")
    log.info("Prepared U5: %d pages, %d queries", len(u5_data["pages"]), len(u5_data["queries"]))

    manifest = {
        "audit": {
            "excluded_locked_source_ids": len(excluded_ids),
            "s8a_s8b_overlap_count": u1_overlap,
            "u3_captcha_count": captcha_seen,
            "counts": {
                "u1_real5_disjoint_zh_multicol": len(u1_pages),
                "u2_funsd_scanned_forms": len(u2_pages),
                "u3_omni_photo_lowqual_docs": len(u3_pages),
                "u4_vidore_docvqa_scanned_rag": len(u4_data["pages"]),
                "u5_vidore_tabfquad_tables_rag": len(u5_data["pages"]),
            },
        },
        "u1_real5_disjoint_zh_multicol": u1_pages,
        "u2_funsd_scanned_forms": u2_pages,
        "u3_omni_photo_lowqual_docs": u3_pages,
        "u4_vidore_docvqa_scanned_rag": u4_data,
        "u5_vidore_tabfquad_tables_rag": u5_data,
    }
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    manifest_path.write_text(json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8")
    log.info("Persisted frozen unseen manifest to %s", manifest_path)
    return manifest


def _build_provider_registry(args: argparse.Namespace) -> Any:
    """Instantiate production VisionProviderRegistry for cpu, paddleocr, or mineru."""
    from app.core.config import BaseConfig
    from app.integrations.vision_spi import VisionProviderRegistry

    if args.provider == "cpu":
        os.environ["VISION_LOCAL_OCR_ENABLED"] = "true"
        os.environ["PDF_ONNX_LAYOUT_ENABLED"] = "true"
        os.environ["VISION_PADDLEOCR_BASE_URL"] = ""
        os.environ["VISION_MINERU_BASE_URL"] = ""
        os.environ["VISION_QWEN_VLM_BASE_URL"] = ""
        os.environ.setdefault("PDF_ONNX_LAYOUT_MODEL_PATH", "/content/loom-rag-models/layout/pp_doc_layoutv2.onnx")
        os.environ.setdefault("PDF_ONNX_TABLE_MODEL_DIR", "/content/loom-rag-models/lynxtsr")
        os.environ.setdefault("VISION_LOCAL_OCR_MODEL_DIR", "/content/loom-rag-models/rapidocr")
        os.environ["KB_OFFLINE_STRICT"] = "true"
        reg = VisionProviderRegistry.from_settings(BaseConfig())
        if str(reg.state.value) != "LOCAL_CPU_OCR":
            raise RuntimeError(f"Expected LOCAL_CPU_OCR routing state, got {reg.state.value}")
        return reg

    if args.provider == "paddleocr":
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
        return VisionProviderRegistry.from_settings(cfg)

    if args.provider == "mineru":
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
        return VisionProviderRegistry.from_settings(cfg)

    raise ValueError(f"Unsupported provider: {args.provider}")


def _eval_vidore_texts(
    args: argparse.Namespace,
    page_list: list[str],
    text_by_fn: dict[str, str],
    queries: list[dict[str, str]],
    kb_id: str,
) -> dict[str, Any]:
    """Run Qdrant hybrid + PR35 rerank evaluation via eval_vidore_helper.py."""
    helper = Path(__file__).resolve().with_name("eval_vidore_helper.py")
    if not helper.exists():
        helper = Path(args.loom_root) / "scripts/benchmarks/colab_flagship/eval_vidore_helper.py"
    with tempfile.TemporaryDirectory() as tmpdir:
        inp = Path(tmpdir) / f"{kb_id}_in.json"
        out = Path(tmpdir) / f"{kb_id}_out.json"
        inp.write_text(
            json.dumps({"page_list": page_list, "text_by_fn": text_by_fn, "queries": queries, "kb_id": kb_id}, ensure_ascii=False),
            encoding="utf-8",
        )
        subprocess.check_call(  # noqa: S603
            [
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
            ],
        )
        return dict(json.loads(out.read_text(encoding="utf-8")))


async def _eval_ocr_gt_suite(
    reg: Any,
    label: str,
    pages_info: list[dict[str, Any]],
    *,
    include_word_f1: bool = False,
) -> dict[str, Any]:
    """Evaluate one ground-truth OCR suite with 3-view metrics, source grouping, and 6-class attribution."""
    rows: list[dict[str, Any]] = []
    attrs: list[OcrErrorAttribution] = []

    for idx, pi in enumerate(pages_info, 1):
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
        wf = word_f1_rec(gt_all, pred_all) if include_word_f1 else {}
        rows.append(
            {
                "idx": idx,
                "source_page_id": str(pi.get("source_page_id") or img_path.stem),
                "category": pi.get("category"),
                "language": pi.get("language"),
                "gt_chars": len(normalize_ocr_text(gt_all)),
                "gt_body_chars": len(normalize_ocr_text(gt_body)),
                "s": elapsed,
                **views,
                **cf,
                **wf,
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
        if idx % 5 == 0 or idx == len(pages_info) or err is not None:
            log.info(
                "  [%s] %d/%d last=%.2fs body=%.4f all=%.4f F1=%.4f tbl=%d err=%s",
                label,
                idx,
                len(pages_info),
                elapsed,
                views["body_only_1_ned"],
                views["all_content_1_ned"],
                cf["char_f1"],
                table_count,
                err,
            )

    def _agg(sub: list[dict[str, Any]]) -> dict[str, Any]:
        n = max(1, len(sub))
        err_cnt = sum(1 for r in sub if r["error"])
        teds_vals = [r["table_teds"] for r in sub if r["table_teds"] is not None]
        teds_struct_vals = [r["table_teds_struct"] for r in sub if r["table_teds_struct"] is not None]
        out_agg: dict[str, Any] = {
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
        if include_word_f1:
            out_agg["avg_word_recall"] = round(sum(float(r["word_recall"]) for r in sub) / n, 4)
            out_agg["avg_word_precision"] = round(sum(float(r["word_precision"]) for r in sub) / n, 4)
            out_agg["avg_word_f1"] = round(sum(float(r["word_f1"]) for r in sub) / n, 4)
        return out_agg

    by_cat = {cat: _agg([r for r in rows if str(r["category"]) == cat]) for cat in sorted({str(r["category"]) for r in rows})}
    return {
        "n_pages": len(rows),
        "overall": _agg(rows),
        "by_category": by_cat,
        "source_page_grouped": group_by_source_page_id(rows),
        "error_attribution": aggregate_ocr_attributions(attrs),
        "pages": rows,
    }


async def _eval_vidore_suite(
    args: argparse.Namespace,
    reg: Any,
    label: str,
    suite_data: dict[str, Any],
    kb_id: str,
) -> dict[str, Any]:
    """Run OCR on a ViDoRe unseen subset and evaluate end-to-end Qdrant hybrid + PR35 rerank."""
    pages = suite_data["pages"]
    texts: dict[str, str] = {}
    errors: list[dict[str, Any]] = []
    exact_bbox = 0
    total_tables = 0
    t0 = time.perf_counter()

    for idx, vp in enumerate(pages, 1):
        img_path = Path(vp["img_path"])
        mime = "image/png" if img_path.suffix.lower() == ".png" else "image/jpeg"
        try:
            img_bytes = await asyncio.to_thread(img_path.read_bytes)
            res, _skew, _deskew, _seal = await recognize_page_with_production_probes(reg, img_bytes, page_no=1, mime_type=mime)
            _body, all_text, _tbls = extract_vision_page_views(res)
            texts[vp["fn"]] = all_text
            if str(getattr(res.bbox_precision, "value", res.bbox_precision)) in {"exact_element", "PrecExactElement"}:
                exact_bbox += 1
            total_tables += len(res.table_blocks())
        except Exception as exc:  # noqa: BLE001
            texts[vp["fn"]] = ""
            errors.append({"provider": args.provider, "suite": label, "page": vp["fn"], "error": f"{type(exc).__name__}: {exc}"})
            log.warning("  [%s] err on %s: %s", label, vp["fn"], exc)
        if idx % 10 == 0 or idx == len(pages):
            log.info("  [%s] %d/%d (%.1fs, err=%d, tbl=%d)", label, idx, len(pages), time.perf_counter() - t0, len(errors), total_tables)

    ocr_sec = round(time.perf_counter() - t0, 2)
    ret = _eval_vidore_texts(args, [p["fn"] for p in pages], texts, suite_data["queries"], kb_id)
    return {
        "dataset": suite_data.get("dataset"),
        "n_pages": len(pages),
        "n_queries": len(suite_data["queries"]),
        "ocr_sec": ocr_sec,
        "avg_s": round(ocr_sec / max(1, len(pages)), 2),
        "processed_pages": len(texts),
        "error_pages": len(errors),
        "errors": errors,
        "exact_bbox_pages": exact_bbox,
        "total_tables": total_tables,
        **ret,
    }


async def _run_all_unseen(args: argparse.Namespace, manifest: dict[str, Any]) -> dict[str, Any]:
    """Execute all 5 unseen scanned/degraded suites for one configured provider."""
    reg = _build_provider_registry(args)
    results_dir = Path(args.results_dir)
    out_path = results_dir / "unseen_generalization_comparison.json"
    store: dict[str, Any] = json.loads(out_path.read_text(encoding="utf-8")) if out_path.exists() else {}
    store["manifest_audit"] = manifest["audit"]

    key_map = {"cpu": "loom_pr39_cpu", "paddleocr": "paddleocr_vl_pipeline", "mineru": "mineru_2_5_pro"}
    out_key = key_map[args.provider]
    prov_out: dict[str, Any] = {
        "provider": args.provider,
        "pipeline_meta": args.pipeline_meta,
    }

    def _save() -> None:
        store[out_key] = prov_out
        out_path.write_text(json.dumps(store, indent=2, ensure_ascii=False), encoding="utf-8")

    try:
        log.info("=== [%s] U1: Disjoint Real5-OmniDocBench ===", args.provider)
        prov_out["u1_real5_disjoint_zh_multicol"] = await _eval_ocr_gt_suite(reg, f"{args.provider}-U1", manifest["u1_real5_disjoint_zh_multicol"])
        _save()

        log.info("=== [%s] U2: FUNSD Noisy Scanned Forms ===", args.provider)
        prov_out["u2_funsd_scanned_forms"] = await _eval_ocr_gt_suite(
            reg,
            f"{args.provider}-U2",
            manifest["u2_funsd_scanned_forms"],
            include_word_f1=True,
        )
        _save()

        log.info("=== [%s] U3: OmniAI Photo/Low-Quality Docs & Tables ===", args.provider)
        prov_out["u3_omni_photo_lowqual_docs"] = await _eval_ocr_gt_suite(reg, f"{args.provider}-U3", manifest["u3_omni_photo_lowqual_docs"])
        _save()

        log.info("=== [%s] U4: ViDoRe DocVQA Scanned RAG ===", args.provider)
        prov_out["u4_vidore_docvqa_scanned_rag"] = await _eval_vidore_suite(
            args,
            reg,
            f"{args.provider}-U4",
            manifest["u4_vidore_docvqa_scanned_rag"],
            f"u4_docvqa_{args.provider}",
        )
        _save()

        log.info("=== [%s] U5: ViDoRe TabFQuAD Industrial Table RAG ===", args.provider)
        prov_out["u5_vidore_tabfquad_tables_rag"] = await _eval_vidore_suite(
            args,
            reg,
            f"{args.provider}-U5",
            manifest["u5_vidore_tabfquad_tables_rag"],
            f"u5_tabfquad_{args.provider}",
        )
        _save()
    finally:
        aclose = getattr(reg, "aclose", None)
        if callable(aclose):
            await aclose()

    return prov_out


def main() -> None:
    """Parse CLI arguments, prepare/load frozen unseen manifest, and run selected provider."""
    parser = argparse.ArgumentParser(description="Unseen scanned/degraded document generalization benchmark.")
    parser.add_argument("--mode", choices=("run", "prepare"), default="run")
    parser.add_argument("--provider", choices=("cpu", "paddleocr", "mineru"), default="cpu")
    parser.add_argument("--results-dir", default="/content/results")
    parser.add_argument("--unseen-dir", default="/content/unseen_pages")
    parser.add_argument("--loom-root", default="/content/loom-rag")
    parser.add_argument("--loom-python", default="/content/loom-rag/.venv/bin/python")
    parser.add_argument("--gpu-url", default="http://127.0.0.1:8090")
    parser.add_argument("--qdrant-url", default="http://127.0.0.1:6333")
    parser.add_argument("--paddle-url", default="http://127.0.0.1:8118")
    parser.add_argument("--paddle-model", default="PaddleOCR-VL-1.8")
    parser.add_argument("--mineru-url", default="http://127.0.0.1:8119")
    parser.add_argument("--mineru-model", default="mineru2.5-pro-2605-1.2b")
    parser.add_argument("--timeout-seconds", type=float, default=300.0)
    parser.add_argument("--pipeline-meta", default="")
    parser.add_argument("--u1-per-cat", type=int, default=6)
    parser.add_argument("--u2-pages", type=int, default=30)
    parser.add_argument("--u3-pages", type=int, default=30)
    parser.add_argument("--u4-pages", type=int, default=40)
    parser.add_argument("--u5-pages", type=int, default=35)
    args = parser.parse_args()

    os.environ["ENV"] = "test"
    os.environ["KB_OFFLINE_STRICT"] = "true"
    os.environ["QDRANT_ENABLED"] = "true"
    os.environ["QDRANT_URL"] = args.qdrant_url
    os.environ["QDRANT_PREFER_GRPC"] = "false"
    sys.path.insert(0, str(args.loom_root))

    manifest = prepare_unseen_manifest(args)
    if args.mode == "prepare":
        log.info("Unseen manifest preparation complete.")
        return

    prov_out = asyncio.run(_run_all_unseen(args, manifest))
    expected_pages = sum(int(v) for v in manifest["audit"]["counts"].values())
    processed_pages = 0
    error_count = 0
    error_details: list[dict[str, Any]] = []

    for skey in ("u1_real5_disjoint_zh_multicol", "u2_funsd_scanned_forms", "u3_omni_photo_lowqual_docs"):
        srec = prov_out.get(skey) or {}
        for row in srec.get("pages") or []:
            processed_pages += 1
            if row.get("error"):
                error_count += 1
                error_details.append({"provider": args.provider, "suite": skey, "idx": row.get("idx"), "error": row["error"]})
    for skey in ("u4_vidore_docvqa_scanned_rag", "u5_vidore_tabfquad_tables_rag"):
        srec = prov_out.get(skey) or {}
        processed_pages += int(srec.get("processed_pages", 0))
        error_count += int(srec.get("error_pages", 0))
        error_details.extend(srec.get("errors") or [])

    results_dir = Path(args.results_dir)
    done_name = f"UNSEEN_{args.provider.upper()}_DONE"
    assert_complete_ocr_run(
        expected_pages,
        processed_pages,
        error_count,
        results_dir / done_name,
        failure_manifest_path=results_dir / f"{done_name}.failed.json",
        error_details=error_details,
        suite_name=f"unseen_generalization_{args.provider}",
    )
    log.info("=== UNSEEN GENERALIZATION BENCHMARK COMPLETE (%s: %d/%d pages) ===", args.provider, processed_pages, expected_pages)


if __name__ == "__main__":
    main()
