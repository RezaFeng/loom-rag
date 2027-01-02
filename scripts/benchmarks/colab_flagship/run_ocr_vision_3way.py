"""Suites 7, 8a, 8b, 9: Visual Document RAG, Scanned/Degraded OCR, and 3-Stack Footprint.

Supports two evaluation modes via --systems:
  - Internal horizontal ablation (generates manifests for GPU VLM comparison): --systems loom
  - External 3-way vertical comparison: --systems loom,ragflow,fastgpt

All datasets are authoritative public benchmarks (no ad-hoc arXiv PDFs):
  - Suite 7:  vidore/tatdqa_test (ViDoRe 2024-2025, End-to-End Visual Financial PDF RAG)
  - Suite 8a: opendatalab/OmniDocBench (CVPR 2025 v1.5, 24 stratified ZH/EN pages)
  - Suite 8b: PaddlePaddle/Real5-OmniDocBench (ECCV 2026, 25 degraded scan/photo pages)
  - Suite 9:  Full-stack RSS memory, disk usage, and GPU VRAM across all 3 stacks.
"""

from __future__ import annotations

import argparse
import asyncio
import html
import io
import json
import logging
import math
import os
import re
import subprocess
import sys
import time
import urllib.request
import uuid
from collections import Counter
from dataclasses import dataclass
from difflib import SequenceMatcher
from pathlib import Path
from typing import Any

import numpy as np
from PIL import Image

logging.basicConfig(level=logging.INFO, format="[%(asctime)s] %(message)s", datefmt="%H:%M:%S")
log = logging.getLogger("run_ocr_vision_3way")


@dataclass(frozen=True)
class VisionCtx:
    """Runtime endpoints and output directories for OCR/vision suites."""

    gpu_url: str
    qdrant_url: str
    results_dir: Path
    vidore_dir: Path
    mongo_uri: str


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


def http_json(method: str, url: str, payload: Any = None, headers: dict[str, str] | None = None, timeout: int = 120) -> Any:
    """Execute an HTTP JSON request and return the decoded response."""
    hdrs = dict(headers or {})
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    if data is not None:
        hdrs.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)  # noqa: S310
    with urllib.request.urlopen(req, timeout=timeout) as resp:  # noqa: S310
        return json.loads(resp.read().decode("utf-8"))


def upload_file_mp(
    url: str,
    field_name: str,
    fname: str,
    content: bytes,
    mime: str,
    headers: dict[str, str],
    extra_fields: dict[str, str] | None = None,
    timeout: int = 180,
) -> Any:
    """Upload a single file with optional form fields via multipart/form-data."""
    boundary = "----OCR3Way" + uuid.uuid4().hex
    parts: list[bytes] = []
    for key, val in (extra_fields or {}).items():
        parts.append(f'--{boundary}\r\nContent-Disposition: form-data; name="{key}"\r\n\r\n{val}\r\n'.encode())
    parts.append(f'--{boundary}\r\nContent-Disposition: form-data; name="{field_name}"; filename="{fname}"\r\nContent-Type: {mime}\r\n\r\n'.encode())
    parts.append(content)
    parts.append(f"\r\n--{boundary}--\r\n".encode())
    hdrs = {**headers, "Content-Type": f"multipart/form-data; boundary={boundary}"}
    req = urllib.request.Request(url, data=b"".join(parts), headers=hdrs, method="POST")  # noqa: S310
    with urllib.request.urlopen(req, timeout=timeout) as resp:  # noqa: S310
        return json.loads(resp.read().decode("utf-8"))


def img_to_pdf_bytes(img_bytes: bytes) -> bytes:
    """Wrap an image inside a single-page PDF at 150 DPI for RAGFlow/FastGPT ingestion."""
    with Image.open(io.BytesIO(img_bytes)) as im:
        rgb = im.convert("RGB")
        buf = io.BytesIO()
        rgb.save(buf, format="PDF", resolution=150.0)
        return buf.getvalue()


def gpu_embed(gpu_url: str, texts: list[str], batch_size: int = 32) -> np.ndarray:
    """Compute dense embeddings via the shared GPU server."""
    vecs: list[list[float]] = []
    for i in range(0, len(texts), batch_size):
        batch = [t[:8000] if t else " " for t in texts[i : i + batch_size]]
        res = http_json("POST", f"{gpu_url}/v1/embeddings", {"model": "BAAI/bge-m3", "input": batch}, timeout=120)
        ordered = sorted(res["data"], key=lambda x: x["index"])
        vecs.extend(x["embedding"] for x in ordered)
    return np.asarray(vecs, dtype=np.float32)


def gpu_rerank(gpu_url: str, query: str, docs: list[str]) -> list[float]:
    """Score candidate documents via the shared GPU reranker endpoint."""
    if not docs:
        return []
    res = http_json("POST", f"{gpu_url}/v1/rerank", {"model": "BAAI/bge-reranker-v2-m3", "query": query, "documents": docs, "max_length": 2048}, timeout=120)
    sc = [0.0] * len(docs)
    for it in res.get("results", []):
        sc[int(it["index"])] = float(it["relevance_score"])
    return sc


def _recall_metrics(ranks_list: list[list[str]], gold_list: list[str]) -> dict[str, float]:
    """Compute Recall@1/5/10, MRR@10, and nDCG@10 for single-gold page retrieval."""
    r1 = r5 = r10 = mrr = ndcg = 0.0
    n = max(1, len(gold_list))
    for ranked, gold in zip(ranks_list, gold_list, strict=True):
        dedup = list(dict.fromkeys(ranked))
        if gold in dedup[:1]:
            r1 += 1.0
        if gold in dedup[:5]:
            r5 += 1.0
        if gold in dedup[:10]:
            r10 += 1.0
            pos = dedup.index(gold) + 1
            mrr += 1.0 / pos
            ndcg += 1.0 / math.log2(pos + 1.0)
    return {
        "Recall@1": round(r1 / n, 4),
        "Recall@5": round(r5 / n, 4),
        "Recall@10": round(r10 / n, 4),
        "MRR@10": round(mrr / n, 4),
        "nDCG@10": round(ndcg / n, 4),
    }


def rf_parse_pdf(rf_auth: dict[str, Any], ds_id: str, fname: str, pdf_bytes: bytes, max_wait: int = 180) -> dict[str, Any]:
    """Upload one PDF to RAGFlow v1.1.0, trigger DeepDoc parsing, and fetch all chunk texts."""
    base, hdr = rf_auth["base_url"], {"Authorization": rf_auth["auth_header"]}
    t0 = time.perf_counter()
    try:
        up = upload_file_mp(f"{base}/api/v1/datasets/{ds_id}/documents", "file", fname, pdf_bytes, "application/pdf", hdr)
        data = up.get("data") or []
        if isinstance(data, dict):
            data = [data]
        doc_id = str(data[0]["id"])
        http_json("POST", f"{base}/api/v1/datasets/{ds_id}/documents/parse", {"document_ids": [doc_id]}, headers=hdr)
        status = "PENDING"
        while time.perf_counter() - t0 < max_wait:
            st = http_json("GET", f"{base}/api/v1/datasets/{ds_id}/documents?id={doc_id}", headers=hdr)
            docs = (st.get("data") or {}).get("docs") or []
            if docs:
                status = str(docs[0].get("ingestion_status") or docs[0].get("run") or "").upper()
                if status in ("COMPLETED", "DONE", "3", "SUCCESS", "FINISHED", "FAILED", "FAIL", "4", "CANCEL", "CANCELLED", "2", "ERROR"):
                    break
            time.sleep(2)
        elapsed = round(time.perf_counter() - t0, 2)
        if status not in ("COMPLETED", "DONE", "3", "SUCCESS", "FINISHED"):
            return {"ok": False, "doc_id": doc_id, "s": elapsed, "text": "", "tables": 0, "error": f"status={status}"}
        texts: list[str] = []
        tbls = 0
        page = 1
        while True:
            cr = http_json("GET", f"{base}/api/v1/datasets/{ds_id}/documents/{doc_id}/chunks?page={page}&page_size=100", headers=hdr)
            chs = (cr.get("data") or {}).get("chunks") or []
            if not chs:
                break
            for c in chs:
                txt = str(c.get("content") or c.get("content_with_weight") or "")
                texts.append(txt)
                tbls += txt.lower().count("<table")
            if len(chs) < 100:
                break
            page += 1
        return {"ok": True, "doc_id": doc_id, "s": elapsed, "text": "\n".join(texts), "tables": tbls, "error": None}
    except Exception as exc:  # noqa: BLE001
        return {"ok": False, "doc_id": "", "s": round(time.perf_counter() - t0, 2), "text": "", "tables": 0, "error": str(exc)[:200]}


def fg_parse_pdf(ctx: VisionCtx, fg_auth: dict[str, Any], ds_id: str, fname: str, pdf_bytes: bytes, max_wait: int = 120) -> dict[str, Any]:
    """Upload one PDF to FastGPT v4.18.4, wait for training drain, and collect extracted text from MongoDB."""
    import pymongo
    from bson import ObjectId

    base, hdr = fg_auth["base_url"], dict(fg_auth["auth_headers"])
    t0 = time.perf_counter()
    try:
        meta = json.dumps({"datasetId": ds_id, "trainingType": "chunk", "chunkSize": 512})
        up = upload_file_mp(
            f"{base}/api/core/dataset/collection/create/localFile",
            "file",
            fname,
            pdf_bytes,
            "application/pdf",
            hdr,
            extra_fields={"data": meta},
        )
        cid = str((up.get("data") or {}).get("collectionId") or "")
        if not cid:
            return {"ok": False, "col_id": "", "s": round(time.perf_counter() - t0, 2), "text": "", "tables": 0, "error": str(up)[:200]}
        mc: Any = pymongo.MongoClient(ctx.mongo_uri, directConnection=True)
        db = mc["fastgpt"]
        c_oid = ObjectId(cid)
        train_cols = [c for c in db.list_collection_names() if "training" in c.lower()]
        while time.perf_counter() - t0 < max_wait:
            pend = sum(db[c].count_documents({"collectionId": c_oid}) for c in train_cols)
            cnt = int(db["dataset_datas"].count_documents({"collectionId": c_oid}))
            if pend == 0 and (cnt > 0 or time.perf_counter() - t0 > 6):
                break
            time.sleep(1.5)
        docs = list(db["dataset_datas"].find({"collectionId": c_oid}, {"q": 1, "a": 1}))
        full_txt = "\n".join((str(d.get("q") or "") + " " + str(d.get("a") or "")).strip() for d in docs)
        return {
            "ok": True,
            "col_id": cid,
            "s": round(time.perf_counter() - t0, 2),
            "text": full_txt,
            "tables": full_txt.lower().count("<table"),
            "chunks": len(docs),
            "error": None,
        }
    except Exception as exc:  # noqa: BLE001
        return {"ok": False, "col_id": "", "s": round(time.perf_counter() - t0, 2), "text": "", "tables": 0, "error": str(exc)[:200]}


def _score_gt_pages(
    ctx: VisionCtx,
    pages_info: list[dict[str, Any]],
    rf_auth: dict[str, Any] | None,
    fg_auth: dict[str, Any] | None,
    reg: Any,
    label: str,
    systems: set[str],
) -> dict[str, Any]:
    """Run all selected systems on ground-truth OCR pages and aggregate overall + per-category stats."""
    rf_ds = None
    fg_ds = None
    if "ragflow" in systems and rf_auth is not None:
        rf_ds = http_json(
            "POST",
            f"{rf_auth['base_url']}/api/v1/datasets",
            {"name": f"ocr_{label}_{int(time.time()) % 10000}", "parser_id": "general", "parse_type": 1, "embedding_model": rf_auth["emb_uuid"]},
            headers={"Authorization": rf_auth["auth_header"]},
        )["data"]["id"]
    if "fastgpt" in systems and fg_auth is not None:
        fg_ds = http_json(
            "POST",
            f"{fg_auth['base_url']}/api/core/dataset/create",
            {"type": "dataset", "name": f"ocr_{label}_{int(time.time()) % 10000}", "intro": label, "vectorModelId": fg_auth["emb_model_id"]},
            headers=fg_auth["auth_headers"],
        )["data"]
    rows: list[dict[str, Any]] = []

    async def _ocr_loom(img_b: bytes, mime: str) -> tuple[str, float, str | None, float]:
        t0 = time.perf_counter()
        try:
            res = await reg.recognize_page(img_b, page_no=1, mime_type=mime, use_cache=False)
            return str(res.plain_text()), round(time.perf_counter() - t0, 2), None, round(float(res.confidence), 4)
        except Exception as exc:  # noqa: BLE001
            return "", round(time.perf_counter() - t0, 2), f"{type(exc).__name__}: {exc}", 0.0

    active_keys = [k for s, k in (("loom", "loom_pr27"), ("ragflow", "ragflow_deepdoc"), ("fastgpt", "fastgpt_pdf")) if s in systems]
    for i, pi in enumerate(pages_info, 1):
        img_bytes = Path(pi["img_path"]).read_bytes()
        mime = "image/png" if str(pi["img_path"]).lower().endswith(".png") else "image/jpeg"
        pdf_bytes = img_to_pdf_bytes(img_bytes) if ("ragflow" in systems or "fastgpt" in systems) else b""
        fname = f"{label}_{i:02d}.pdf"
        gt_text = str(pi["gt_text"])

        row: dict[str, Any] = {
            "idx": i,
            "category": pi.get("category"),
            "language": pi.get("language"),
            "gt_chars": len(norm_text(gt_text)),
            "gt_tables": pi.get("gt_tables", 0),
        }
        parts: list[str] = []
        if "loom" in systems and reg is not None:
            l_txt, l_s, l_err, l_conf = asyncio.run(_ocr_loom(img_bytes, mime))
            row["loom_pr27"] = {
                "s": l_s,
                "sim": round(text_sim(gt_text, l_txt), 4),
                **char_f1_rec(gt_text, l_txt),
                "conf": l_conf,
                "pred_chars": len(norm_text(l_txt)),
                "error": l_err,
            }
            parts.append(f"loom:{l_s}s/F1={row['loom_pr27']['char_f1']}")
        if "ragflow" in systems and rf_auth is not None and rf_ds is not None:
            rf_r = rf_parse_pdf(rf_auth, rf_ds, fname, pdf_bytes)
            row["ragflow_deepdoc"] = {
                "s": rf_r["s"],
                "sim": round(text_sim(gt_text, rf_r["text"]), 4),
                **char_f1_rec(gt_text, rf_r["text"]),
                "tables": rf_r["tables"],
                "pred_chars": len(norm_text(rf_r["text"])),
                "error": rf_r["error"],
            }
            parts.append(f"RF:{rf_r['s']}s/F1={row['ragflow_deepdoc']['char_f1']}")
        if "fastgpt" in systems and fg_auth is not None and fg_ds is not None:
            fg_r = fg_parse_pdf(ctx, fg_auth, fg_ds, fname, pdf_bytes)
            row["fastgpt_pdf"] = {
                "s": fg_r["s"],
                "sim": round(text_sim(gt_text, fg_r["text"]), 4),
                **char_f1_rec(gt_text, fg_r["text"]),
                "tables": fg_r["tables"],
                "pred_chars": len(norm_text(fg_r["text"])),
                "error": fg_r["error"],
            }
            parts.append(f"FG:{fg_r['s']}s/F1={row['fastgpt_pdf']['char_f1']}")
        rows.append(row)
        log.info("  [%s %d/%d] %s gt=%d | %s", label, i, len(pages_info), pi.get("category"), row["gt_chars"], " | ".join(parts))

    def _agg_sys(k: str, subset: list[dict[str, Any]]) -> dict[str, Any]:
        n = max(1, len(subset))
        return {
            "ok": sum(1 for r in subset if not r[k]["error"]),
            "total": len(subset),
            "avg_s": round(sum(float(r[k]["s"]) for r in subset) / n, 2),
            "avg_sim_1_minus_ned": round(sum(float(r[k]["sim"]) for r in subset) / n, 4),
            "avg_char_recall": round(sum(float(r[k]["char_recall"]) for r in subset) / n, 4),
            "avg_char_f1": round(sum(float(r[k]["char_f1"]) for r in subset) / n, 4),
        }

    by_cat = {cat: {k: _agg_sys(k, [r for r in rows if str(r["category"]) == cat]) for k in active_keys} for cat in sorted({str(r["category"]) for r in rows})}
    return {
        "n_pages": len(rows),
        "overall": {k: _agg_sys(k, rows) for k in active_keys},
        "by_category": by_cat,
        "pages": rows,
        "_manifest_pages": [
            {
                "img_path": str(pi["img_path"]),
                "gt_text": pi["gt_text"],
                "category": pi.get("category"),
                "language": pi.get("language"),
                "gt_tables": pi.get("gt_tables", 0),
            }
            for pi in pages_info
        ],
    }


def _build_omnidoc_gt_index() -> tuple[list[dict[str, Any]], dict[str, dict[str, Any]]]:
    """Download OmniDocBench.json and index ground truth entries by filename and stem."""
    from huggingface_hub import hf_hub_download

    items: list[dict[str, Any]] = json.loads(
        Path(hf_hub_download("opendatalab/OmniDocBench", "OmniDocBench.json", repo_type="dataset")).read_text(encoding="utf-8")
    )
    by_name: dict[str, dict[str, Any]] = {}
    for it in items:
        pi = it.get("page_info") or {}
        im = str(pi.get("image_path") or "")
        if im:
            by_name[Path(im).name] = it
            by_name[Path(im).stem] = it
    return items, by_name


def _extract_gt(it: dict[str, Any]) -> tuple[str, int]:
    """Extract reading-order text and table count from an OmniDocBench item."""
    dets = sorted(it.get("layout_dets") or [], key=lambda d: d.get("order") if isinstance(d.get("order"), (int, float)) else 9999)
    parts: list[str] = []
    tbls = 0
    for d in dets:
        ct = str(d.get("category_type") or "")
        if ct == "abandon":
            continue
        if ct == "table":
            tbls += 1
        if d.get("text"):
            parts.append(str(d["text"]))
    return "\n".join(parts), tbls


def run_suite_8a_omnidoc(
    ctx: VisionCtx,
    rf_auth: dict[str, Any] | None,
    fg_auth: dict[str, Any] | None,
    reg: Any,
    items: list[dict[str, Any]],
    systems: set[str],
    n_pages: int = 24,
) -> dict[str, Any]:
    """Run Suite 8a: OmniDocBench v1.5 stratified ZH/EN pages."""
    from huggingface_hub import hf_hub_download

    log.info("=== SUITE 8a: OmniDocBench (CVPR 2025 v1.5, %d Stratified ZH/EN Pages) ===", n_pages)
    buckets: dict[str, list[dict[str, Any]]] = {}
    for it in items:
        pi = it.get("page_info") or {}
        pa = pi.get("page_attribute") or {}
        dets = it.get("layout_dets") or []
        if not pi.get("image_path") or not any(d.get("text") for d in dets):
            continue
        has_tbl = any(d.get("category_type") == "table" for d in dets)
        key = f"{pa.get('data_source', 'other')}|{pa.get('language', 'other')}|{'tbl' if has_tbl else 'txt'}"
        buckets.setdefault(key, []).append(it)
    keys = sorted(buckets.keys(), key=lambda k: ("tbl" not in k, k))
    selected: list[dict[str, Any]] = []
    for r in range(8):
        for k in keys:
            if r < len(buckets[k]):
                selected.append(buckets[k][r])
                if len(selected) >= n_pages:
                    break
        if len(selected) >= n_pages:
            break
    pages_info: list[dict[str, Any]] = []
    for it in selected:
        pi = it["page_info"]
        pa = pi.get("page_attribute") or {}
        im = pi["image_path"]
        try:
            lp = hf_hub_download("opendatalab/OmniDocBench", f"images/{im}", repo_type="dataset")
        except Exception:  # noqa: BLE001
            try:
                lp = hf_hub_download("opendatalab/OmniDocBench", im, repo_type="dataset")
            except Exception as exc:  # noqa: BLE001
                log.debug("Skipping OmniDocBench image %s: %s", im, exc)
                continue
        gt_t, gt_tb = _extract_gt(it)
        pages_info.append(
            {
                "img_path": lp,
                "gt_text": gt_t,
                "gt_tables": gt_tb,
                "category": pa.get("data_source", "other"),
                "language": pa.get("language", "other"),
            },
        )
    return _score_gt_pages(ctx, pages_info, rf_auth, fg_auth, reg, "omnidoc_v15", systems)


def run_suite_8b_real5(
    ctx: VisionCtx,
    rf_auth: dict[str, Any] | None,
    fg_auth: dict[str, Any] | None,
    reg: Any,
    gt_by_name: dict[str, dict[str, Any]],
    systems: set[str],
    per_cat: int = 5,
) -> dict[str, Any]:
    """Run Suite 8b: Real5-OmniDocBench (ECCV 2026) across 5 real scan/capture degradations."""
    from huggingface_hub import hf_hub_download, list_repo_files

    log.info("=== SUITE 8b: Real5-OmniDocBench (ECCV 2026, %d Real Degraded Pages/Category) ===", per_cat)
    all_files = list_repo_files("PaddlePaddle/Real5-OmniDocBench", repo_type="dataset")
    cats = [
        "Real5-OmniDocBench-Scanning",
        "Real5-OmniDocBench-Skew",
        "Real5-OmniDocBench-Illumination",
        "Real5-OmniDocBench-Warping",
        "Real5-OmniDocBench-Screen-Photography",
    ]
    pages_info: list[dict[str, Any]] = []
    for cat in cats:
        cand = [f for f in all_files if f.startswith(cat + "/") and f.lower().endswith((".png", ".jpg", ".jpeg"))]
        matched = [f for f in cand if Path(f).name in gt_by_name or Path(f).stem in gt_by_name]
        picked = matched[:per_cat] if matched else cand[:per_cat]
        log.info("  %s: matched_gt=%d/%d, picked=%d", cat, len(matched), len(cand), len(picked))
        for f in picked:
            it = gt_by_name.get(Path(f).name) or gt_by_name.get(Path(f).stem)
            if not it:
                continue
            lp = hf_hub_download("PaddlePaddle/Real5-OmniDocBench", f, repo_type="dataset")
            gt_t, gt_tb = _extract_gt(it)
            pa = (it.get("page_info") or {}).get("page_attribute") or {}
            pages_info.append(
                {
                    "img_path": lp,
                    "gt_text": gt_t,
                    "gt_tables": gt_tb,
                    "category": cat.replace("Real5-OmniDocBench-", ""),
                    "language": pa.get("language", "other"),
                },
            )
    return _score_gt_pages(ctx, pages_info, rf_auth, fg_auth, reg, "real5", systems)


def run_suite_7_vidore_tatdqa(
    ctx: VisionCtx,
    rf_auth: dict[str, Any] | None,
    fg_auth: dict[str, Any] | None,
    reg: Any,
    systems: set[str],
    max_pages: int = 50,
) -> dict[str, Any]:
    """Run Suite 7: ViDoRe TAT-DQA end-to-end visual financial page PDF retrieval."""
    from datasets import load_dataset
    from qdrant_client import AsyncQdrantClient, models

    from app.core.config import BaseConfig
    from app.integrations.qdrant import DENSE_VECTOR_NAME, SPARSE_VECTOR_NAME, QdrantHybridVectorStore
    from app.integrations.vector_store import VectorCollectionTarget
    from app.utils.sparse_encoder import encode_document_sparse_terms, encode_query_sparse_terms

    log.info("=== SUITE 7: ViDoRe TAT-DQA (Visual Financial Page PDF E2E RAG) ===")
    ds = load_dataset("vidore/tatdqa_test", split="test")
    page_bytes: dict[str, bytes] = {}
    queries: list[tuple[str, str]] = []
    for r in ds:
        fn = str(r.get("image_filename") or "")
        q = str(r.get("query") or "").strip()
        im = r.get("image")
        if not fn or not q or im is None:
            continue
        if fn not in page_bytes:
            if len(page_bytes) >= max_pages:
                continue
            buf = io.BytesIO()
            im.convert("RGB").save(buf, format="PNG")
            page_bytes[fn] = buf.getvalue()
        queries.append((q, fn))
    page_list = sorted(page_bytes.keys())
    log.info("Selected %d unique financial pages, %d queries", len(page_list), len(queries))
    ctx.vidore_dir.mkdir(parents=True, exist_ok=True)
    vd_manifest: list[dict[str, str]] = []
    for idx, fn in enumerate(page_list):
        p_out = ctx.vidore_dir / f"vd_{idx:03d}.png"
        p_out.write_bytes(page_bytes[fn])
        vd_manifest.append({"fn": fn, "img_path": str(p_out)})
    (ctx.results_dir / "vidore_manifest.json").write_text(
        json.dumps({"pages": vd_manifest, "queries": [{"q": q, "fn": fn} for q, fn in queries]}, ensure_ascii=False),
        encoding="utf-8",
    )

    gold_list = [g for _, g in queries]
    out: dict[str, Any] = {"n_pages": len(page_list), "n_queries": len(queries)}

    if "loom" in systems and reg is not None:
        t0 = time.perf_counter()
        loom_texts: dict[str, str] = {}

        async def _ocr_all() -> None:
            for fn in page_list:
                res = await reg.recognize_page(page_bytes[fn], page_no=1, mime_type="image/png", use_cache=False)
                loom_texts[fn] = str(res.plain_text())

        asyncio.run(_ocr_all())
        ocr_s = round(time.perf_counter() - t0, 2)
        doc_vecs = gpu_embed(ctx.gpu_url, [loom_texts[fn] or " " for fn in page_list])
        q_vecs = gpu_embed(ctx.gpu_url, [q for q, _ in queries])
        loom_hybrid_ranks: list[list[str]] = []
        loom_rr_ranks: list[list[str]] = []

        async def _qdrant_vidore() -> None:
            cfg = BaseConfig(ENV="test", QDRANT_URL=ctx.qdrant_url, QDRANT_PREFER_GRPC=False)
            store = QdrantHybridVectorStore(settings=cfg)
            raw = AsyncQdrantClient(url=ctx.qdrant_url, check_compatibility=False, timeout=60)
            target = VectorCollectionTarget(
                tenant_id="bench",
                kb_id="vidore_tatdqa",
                generation=1,
                dimensions=int(doc_vecs.shape[1]),
                model="BAAI/bge-m3",
                allow_lexical_fallback=True,
            )
            try:
                if await raw.collection_exists(target.collection):
                    await raw.delete_collection(target.collection)
                await raw.create_collection(
                    target.collection,
                    vectors_config={DENSE_VECTOR_NAME: models.VectorParams(size=int(doc_vecs.shape[1]), distance=models.Distance.COSINE)},
                    sparse_vectors_config={SPARSE_VECTOR_NAME: models.SparseVectorParams(modifier=models.Modifier.IDF)},
                )
                pts: list[models.PointStruct] = []
                id_to_fn: dict[str, str] = {}
                for idx, fn in enumerate(page_list):
                    pid = str(uuid.uuid5(uuid.NAMESPACE_URL, f"vd:{fn}"))
                    id_to_fn[pid] = fn
                    sp = encode_document_sparse_terms(loom_texts[fn], doc_title=fn, enable_title_pinyin=False)
                    si = sorted(sp.keys())
                    pts.append(
                        models.PointStruct(
                            id=pid,
                            vector={
                                DENSE_VECTOR_NAME: doc_vecs[idx].tolist(),
                                SPARSE_VECTOR_NAME: models.SparseVector(indices=si, values=[float(sp[k]) for k in si]),
                            },
                            payload={"tenant_id": "bench", "kb_id": "vidore_tatdqa", "generation": 1, "doc_uid": fn, "build_uid": f"b_{idx}", "tags": []},
                        ),
                    )
                await raw.upsert(target.collection, points=pts, wait=True)
                cnt = int((await raw.count(target.collection, exact=True)).count)
                if cnt != len(page_list):
                    raise RuntimeError(f"Qdrant count mismatch: {cnt} != {len(page_list)}")
                for qi, (qt, _) in enumerate(queries):
                    qsp = encode_query_sparse_terms(qt, enable_title_pinyin=False)
                    res = await store.search_hybrid(target, dense_vector=q_vecs[qi].tolist(), sparse_vector=qsp or None, limit=20)
                    sc: dict[str, float] = {}
                    for lst in (res.dense_hits, res.sparse_hits):
                        for rnk, (pid, _) in enumerate(lst, 1):
                            fn = id_to_fn.get(pid)
                            if fn:
                                sc[fn] = sc.get(fn, 0.0) + 1.0 / (60 + rnk)
                    ranked = [k for k, _ in sorted(sc.items(), key=lambda x: -x[1])]
                    loom_hybrid_ranks.append(ranked)
                    top = ranked[:20]
                    r_sc = gpu_rerank(ctx.gpu_url, qt, [loom_texts[fn] for fn in top])
                    loom_rr_ranks.append([top[i] for i in sorted(range(len(top)), key=lambda i: -r_sc[i])])
            finally:
                await store.close()
                await raw.close()

        asyncio.run(_qdrant_vidore())
        out["loom_pr27"] = {"ocr_sec": ocr_s, "hybrid": _recall_metrics(loom_hybrid_ranks, gold_list), "rerank": _recall_metrics(loom_rr_ranks, gold_list)}

    if "ragflow" in systems and rf_auth is not None:
        rf_ds = http_json(
            "POST",
            f"{rf_auth['base_url']}/api/v1/datasets",
            {"name": f"vd_tatdqa_{int(time.time()) % 10000}", "parser_id": "general", "parse_type": 1, "embedding_model": rf_auth["emb_uuid"]},
            headers={"Authorization": rf_auth["auth_header"]},
        )["data"]["id"]
        rf_doc_map: dict[str, str] = {}
        t_rf = time.perf_counter()
        for i, fn in enumerate(page_list):
            r = rf_parse_pdf(rf_auth, rf_ds, f"vd_{i:03d}.pdf", img_to_pdf_bytes(page_bytes[fn]))
            if r["doc_id"]:
                rf_doc_map[r["doc_id"]] = fn
        rf_ing_s = round(time.perf_counter() - t_rf, 2)
        rf_ranks: list[list[str]] = []
        rf_rr_ranks: list[list[str]] = []
        for qt, _ in queries:
            s1 = http_json(
                "POST",
                f"{rf_auth['base_url']}/api/v1/datasets/{rf_ds}/search",
                {"question": qt, "page": 1, "page_size": 20, "similarity_threshold": 0.0, "vector_similarity_weight": 0.5},
                headers={"Authorization": rf_auth["auth_header"]},
            )
            rf_ranks.append([rf_doc_map.get(str(c.get("document_id")), "") for c in ((s1.get("data") or {}).get("chunks") or [])])
            s2 = http_json(
                "POST",
                f"{rf_auth['base_url']}/api/v1/datasets/{rf_ds}/search",
                {
                    "question": qt,
                    "page": 1,
                    "page_size": 20,
                    "similarity_threshold": 0.0,
                    "vector_similarity_weight": 0.5,
                    "rerank_id": rf_auth["rerank_uuid"],
                    "rerank_candidates_count": 20,
                },
                headers={"Authorization": rf_auth["auth_header"]},
            )
            rf_rr_ranks.append([rf_doc_map.get(str(c.get("document_id")), "") for c in ((s2.get("data") or {}).get("chunks") or [])])
        out["ragflow_v1_1_0"] = {"ingest_sec": rf_ing_s, "hybrid": _recall_metrics(rf_ranks, gold_list), "rerank": _recall_metrics(rf_rr_ranks, gold_list)}

    if "fastgpt" in systems and fg_auth is not None:
        fg_ds = http_json(
            "POST",
            f"{fg_auth['base_url']}/api/core/dataset/create",
            {"type": "dataset", "name": f"vd_tatdqa_{int(time.time()) % 10000}", "intro": "vidore", "vectorModelId": fg_auth["emb_model_id"]},
            headers=fg_auth["auth_headers"],
        )["data"]
        fg_col_map: dict[str, str] = {}
        t_fg = time.perf_counter()
        for i, fn in enumerate(page_list):
            r = fg_parse_pdf(ctx, fg_auth, fg_ds, f"vd_{i:03d}.pdf", img_to_pdf_bytes(page_bytes[fn]))
            if r["col_id"]:
                fg_col_map[r["col_id"]] = fn
        fg_ing_s = round(time.perf_counter() - t_fg, 2)
        fg_ranks: list[list[str]] = []
        fg_rr_ranks: list[list[str]] = []
        for qt, _ in queries:
            s1 = http_json(
                "POST",
                f"{fg_auth['base_url']}/api/core/dataset/searchTest",
                {"datasetId": fg_ds, "text": qt, "searchMode": "mixedRecall", "embeddingWeight": 0.5, "similarity": 0, "limit": 20000, "usingReRank": False},
                headers=fg_auth["auth_headers"],
            )
            fg_ranks.append([fg_col_map.get(str(c.get("collectionId")), "") for c in ((s1.get("data") or {}).get("list") or [])])
            s2 = http_json(
                "POST",
                f"{fg_auth['base_url']}/api/core/dataset/searchTest",
                {
                    "datasetId": fg_ds,
                    "text": qt,
                    "searchMode": "mixedRecall",
                    "embeddingWeight": 0.5,
                    "similarity": 0,
                    "limit": 20000,
                    "usingReRank": True,
                    "rerankModelId": fg_auth["rerank_model_id"],
                    "rerankCandidateNum": 20,
                },
                headers=fg_auth["auth_headers"],
            )
            fg_rr_ranks.append([fg_col_map.get(str(c.get("collectionId")), "") for c in ((s2.get("data") or {}).get("list") or [])])
        out["fastgpt_v4_18_4"] = {"ingest_sec": fg_ing_s, "hybrid": _recall_metrics(fg_ranks, gold_list), "rerank": _recall_metrics(fg_rr_ranks, gold_list)}

    return out


def collect_suite_9_resources() -> dict[str, Any]:
    """Snapshot RSS memory, disk usage, and GPU VRAM across all running stacks."""
    log.info("=== SUITE 9: 3-Stack System Resource Footprint ===")
    ps_out = subprocess.check_output(["ps", "-eo", "pid,rss,args", "--no-headers"], text=True)  # noqa: S607
    targets = {
        "qdrant": "/content/qdrant_bin/qdrant",
        "gpu_model_server": "gpu_model_server",
        "ragflow_server": "ragflow_server",
        "elasticsearch": "org.elasticsearch.bootstrap.Elasticsearch",
        "mysqld": "mysqld",
        "fastgpt_app": "next-server",
        "fastgpt_plugin": "fg_plugin_root",
        "postgres": "/usr/lib/postgresql/",
        "mongod": "/usr/local/bin/mongod",
        "redis": "redis-server",
        "nats": "nats-server",
        "silo_s3": "/usr/local/bin/minio",
    }
    rss_mb = dict.fromkeys(targets, 0.0)
    for line in ps_out.splitlines():
        parts = line.split(None, 2)
        if len(parts) < 3:
            continue
        kb, args = float(parts[1]), parts[2]
        for lbl, pat in targets.items():
            if pat in args:
                rss_mb[lbl] = round(rss_mb[lbl] + kb / 1024.0, 1)

    def _dmb(path_str: str) -> float:
        if not Path(path_str).exists():
            return 0.0
        return float(subprocess.check_output(["du", "-sm", path_str], text=True).split()[0])  # noqa: S603, S607

    return {
        "rss_mb": rss_mb,
        "stack_totals_rss_mb": {
            "loom_rag_qdrant_only": rss_mb["qdrant"],
            "ragflow_v1_1_0_full_stack": round(sum(rss_mb[k] for k in ("ragflow_server", "elasticsearch", "mysqld", "redis", "nats", "silo_s3")), 1),
            "fastgpt_v4_18_4_full_stack": round(sum(rss_mb[k] for k in ("fastgpt_app", "fastgpt_plugin", "postgres", "mongod", "redis", "silo_s3")), 1),
        },
        "disk_mb": {
            "qdrant_data": _dmb("/content/qdrant_data"),
            "elasticsearch_data": _dmb("/content/rf_es/elasticsearch-8.11.3/data"),
            "postgres_data": _dmb("/var/lib/postgresql"),
            "mongodb_data": _dmb("/content/fg_mongo"),
            "silo_minio_data": _dmb("/content/rf_minio"),
            "loom_onnx_models": _dmb("/content/loom-rag-models"),
        },
        "nvidia_smi": subprocess.check_output(
            ["nvidia-smi", "--query-gpu=name,memory.used,memory.total", "--format=csv,noheader"],  # noqa: S607
            text=True,
        ).strip(),
    }


def main() -> None:
    """Parse CLI options and execute OCR/vision/resource suites."""
    parser = argparse.ArgumentParser(description="OCR, vision RAG, and resource footprint benchmarks (Suites 7-9).")
    parser.add_argument("--systems", default="loom,ragflow,fastgpt")
    parser.add_argument("--results-dir", default="/content/results")
    parser.add_argument("--vidore-dir", default="/content/vidore_pages")
    parser.add_argument("--gpu-url", default="http://127.0.0.1:8090")
    parser.add_argument("--qdrant-url", default="http://127.0.0.1:6333")
    parser.add_argument("--loom-root", default="/content/loom-rag")
    parser.add_argument("--mongo-uri", default="mongodb://127.0.0.1:27017")
    parser.add_argument("--rf-auth", default="/content/ragflow_auth.json")
    parser.add_argument("--fg-auth", default="/content/fastgpt_auth.json")
    args = parser.parse_args()

    ctx = VisionCtx(
        gpu_url=args.gpu_url,
        qdrant_url=args.qdrant_url,
        results_dir=Path(args.results_dir),
        vidore_dir=Path(args.vidore_dir),
        mongo_uri=args.mongo_uri,
    )
    ctx.results_dir.mkdir(parents=True, exist_ok=True)
    sys.path.insert(0, str(args.loom_root))
    os.environ["ENV"] = "test"
    os.environ["VISION_LOCAL_OCR_ENABLED"] = "true"
    os.environ["PDF_ONNX_LAYOUT_ENABLED"] = "true"
    os.environ["VISION_PADDLEOCR_BASE_URL"] = ""
    os.environ["VISION_MINERU_BASE_URL"] = ""
    os.environ["VISION_QWEN_VLM_BASE_URL"] = ""
    os.environ.setdefault("PDF_ONNX_LAYOUT_MODEL_PATH", "/content/loom-rag-models/layout/pp_doc_layoutv2.onnx")
    os.environ.setdefault("PDF_ONNX_TABLE_MODEL_DIR", "/content/loom-rag-models/lynxtsr")
    os.environ.setdefault("VISION_LOCAL_OCR_MODEL_DIR", "/content/loom-rag-models/rapidocr")
    os.environ["KB_OFFLINE_STRICT"] = "true"
    os.environ["QDRANT_ENABLED"] = "true"
    os.environ["QDRANT_URL"] = ctx.qdrant_url
    os.environ["QDRANT_PREFER_GRPC"] = "false"

    from app.core.config import BaseConfig
    from app.integrations.vision_spi import VisionProviderRegistry

    systems = {s.strip().lower() for s in args.systems.split(",") if s.strip()}
    rf_auth = json.loads(Path(args.rf_auth).read_text(encoding="utf-8")) if "ragflow" in systems else None
    fg_auth = json.loads(Path(args.fg_auth).read_text(encoding="utf-8")) if "fastgpt" in systems else None
    reg = VisionProviderRegistry.from_settings(BaseConfig()) if "loom" in systems else None

    items, gt_by_name = _build_omnidoc_gt_index()
    s8a = run_suite_8a_omnidoc(ctx, rf_auth, fg_auth, reg, items, systems, n_pages=24)
    s8a_manifest = s8a.pop("_manifest_pages", [])
    (ctx.results_dir / "s8a_omnidocbench_v15.json").write_text(json.dumps(s8a, indent=2, ensure_ascii=False), encoding="utf-8")

    s8b = run_suite_8b_real5(ctx, rf_auth, fg_auth, reg, gt_by_name, systems, per_cat=5)
    s8b_manifest = s8b.pop("_manifest_pages", [])
    (ctx.results_dir / "s8b_real5_omnidocbench.json").write_text(json.dumps(s8b, indent=2, ensure_ascii=False), encoding="utf-8")

    (ctx.results_dir / "vision_manifest.json").write_text(json.dumps({"s8a": s8a_manifest, "s8b": s8b_manifest}, ensure_ascii=False), encoding="utf-8")

    s7 = run_suite_7_vidore_tatdqa(ctx, rf_auth, fg_auth, reg, systems, max_pages=50)
    (ctx.results_dir / "s7_vidore_tatdqa.json").write_text(json.dumps(s7, indent=2, ensure_ascii=False), encoding="utf-8")

    s9 = collect_suite_9_resources()
    (ctx.results_dir / "s9_resources_3way.json").write_text(json.dumps(s9, indent=2, ensure_ascii=False), encoding="utf-8")

    log.info("=== VISION / OCR / RESOURCE BENCHMARKS COMPLETE ===")


if __name__ == "__main__":
    main()
