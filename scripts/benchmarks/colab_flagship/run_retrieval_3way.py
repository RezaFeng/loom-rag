"""Flagship 3-Way Retrieval Benchmark Suite (2024-2026 Authoritative Datasets).

Supports two evaluation modes via --systems:
  - Internal horizontal ablation: --systems loom
  - External 3-way vertical comparison: --systems loom,ragflow,fastgpt

Compares systems on identical hardware using a shared FP16/BF16 GPU model server
serving BAAI/bge-m3 (1024-dim) and BAAI/bge-reranker-v2-m3:
  1. loom-rag (Qdrant v1.21.0 hybrid dense+sparse IDF + DBSF + BGE rerank)
  2. RAGFlow v1.1.0 (Go single-process + Elasticsearch 8.11.3)
  3. FastGPT v4.18.4 (Node.js + PostgreSQL 16 pgvector + MongoDB 8)

Datasets (Suites 1-6):
  - Suite 1: MultiHop-RAG (yixuantt/MultiHopRAG, 2024, EN multi-hop)
  - Suite 2: BRIGHT (xlangai/BRIGHT, ICLR 2025, EN reasoning-intensive, 5 domains)
  - Suite 3: LeCaRDv2 (mteb/LeCaRDv2, SIGIR 2024, ZH long legal docs + production rerank parity)
  - Suite 4: DuRetrieval (C-MTEB/DuRetrieval, ZH real search QA)
  - Suite 5: CmedqaRetrieval (mteb/CmedqaRetrieval, ZH medical QA)
  - Suite 6: RAGBench (galileo-ai/ragbench, 2024-2025, EN enterprise: finqa, techqa, cuad)
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import logging
import math
import os
import random
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
from collections import Counter, defaultdict
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np

logging.basicConfig(level=logging.INFO, format="[%(asctime)s] %(message)s", datefmt="%H:%M:%S")
log = logging.getLogger("run_retrieval_3way")

_DEFAULT_MULTIHOP_REV = "71ac0d0bd1f951d2d6b70311f7d2ae404e1ffa82"
_DEFAULT_LECARD_REV = "566865fc50a5"
_DEFAULT_DURETRIEVAL_REV = "a1a333e290fe30b10f3f56498e3a0d911a693ced"
_DEFAULT_DURETRIEVAL_QRELS_REV = "497b7bd1bbb25cb3757ff34d95a8be50a3de2279"

RERANK_SPECIAL_TOKENS = 4
DEFAULT_RERANK_MAX_PAIR_TOKENS = 512
DEFAULT_RERANK_MAX_QUERY_TOKENS = 128
RERANK_STATUS_BUCKETS: tuple[str, ...] = (
    "rerank_ok",
    "rerank_timeout",
    "rerank_http_error",
    "rerank_protocol_error",
    "rerank_capacity_skipped",
)

_TOKEN_UNIT_RE = re.compile(r"[\u4e00-\u9fff\u3400-\u4dbf]|[A-Za-z0-9_]+|[^\s]")
_BODY_SPAN_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_./-]*|[\u4e00-\u9fff\u3400-\u4dbf]|[^\sA-Za-z0-9\u4e00-\u9fff\u3400-\u4dbf]+|\s+")
_ASCII_IDENT_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_./-]*")
_CJK_RUN_RE = re.compile(r"[\u4e00-\u9fff\u3400-\u4dbf]+")


class RerankHTTPError(RuntimeError):
    """Remote reranker returned a non-2xx HTTP status code."""

    def __init__(self, status_code: int, message: str = "") -> None:
        """Store HTTP status code and error summary."""
        super().__init__(message or f"HTTP {status_code}")
        self.status_code = int(status_code)


class RerankProtocolError(RuntimeError):
    """Remote reranker returned malformed JSON, broken bijection, or non-finite scores."""


class RerankCapacitySkippedError(RuntimeError):
    """Reranker call was skipped before transport due to capacity or deadline budget."""


@dataclass(frozen=True)
class RerankInput:
    """Single candidate document payload passed into query-anchored rerank window selection."""

    body: str
    doc_title: str = ""
    heading_path: str = ""


@dataclass(frozen=True)
class RerankWindowResult:
    """Query-anchored rerank document window plus token accounting metadata."""

    text: str
    window_start: int
    window_end: int
    prefix_tokens: int
    body_tokens: int
    total_doc_tokens: int


@dataclass(frozen=True)
class Doc:
    """Single benchmark corpus document."""

    doc_id: str
    title: str
    text: str


@dataclass(frozen=True)
class Query:
    """Single benchmark query and graded relevance map."""

    query_id: str
    text: str
    qrels: dict[str, float]


@dataclass(frozen=True)
class BenchCtx:
    """Runtime endpoints, filesystem locations, and embedding/rerank contract shared across suites."""

    gpu_url: str
    qdrant_url: str
    results_dir: Path
    cache_dir: Path
    loom_root: Path
    mongo_uri: str
    embed_model: str = "BAAI/bge-m3"
    embed_dimensions: int = 1024
    query_instruction: str = ""
    normalize_embeddings: bool = True
    rerank_max_pair_tokens: int = DEFAULT_RERANK_MAX_PAIR_TOKENS
    rerank_max_query_tokens: int = DEFAULT_RERANK_MAX_QUERY_TOKENS


def http_json(method: str, url: str, payload: Any = None, headers: dict[str, str] | None = None, timeout: int = 120) -> Any:
    """Execute an HTTP JSON request and return the decoded response."""
    hdrs = dict(headers or {})
    data = None
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        hdrs.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)  # noqa: S310
    with urllib.request.urlopen(req, timeout=timeout) as resp:  # noqa: S310
        return json.loads(resp.read().decode("utf-8"))


def upload_multipart_batch(url: str, files: list[tuple[str, bytes]], headers: dict[str, str], timeout: int = 180) -> Any:
    """Upload a batch of UTF-8 text documents via multipart/form-data."""
    boundary = "----BenchRF" + uuid.uuid4().hex
    parts: list[bytes] = []
    for fname, content in files:
        parts.append(f"--{boundary}\r\n".encode())
        parts.append(f'Content-Disposition: form-data; name="file"; filename="{fname}"\r\n'.encode())
        parts.append(b"Content-Type: text/plain; charset=utf-8\r\n\r\n")
        parts.append(content)
        parts.append(b"\r\n")
    parts.append(f"--{boundary}--\r\n".encode())
    hdrs = dict(headers)
    hdrs["Content-Type"] = f"multipart/form-data; boundary={boundary}"
    req = urllib.request.Request(url, data=b"".join(parts), headers=hdrs, method="POST")  # noqa: S310
    with urllib.request.urlopen(req, timeout=timeout) as resp:  # noqa: S310
        return json.loads(resp.read().decode("utf-8"))


def compute_metrics(ranked_doc_ids: Sequence[str], qrels: Mapping[str, float]) -> dict[str, float]:
    """Compute deduplicated document-level nDCG@10, MRR@10, Recall@10, Recall@40, and All@10."""
    pos = {k: float(v) for k, v in qrels.items() if float(v) > 0}
    if not pos:
        return {"nDCG@10": 0.0, "MRR@10": 0.0, "Recall@10": 0.0, "Recall@40": 0.0, "All@10": 0.0}
    dedup: list[str] = []
    seen: set[str] = set()
    for doc_id in ranked_doc_ids:
        if doc_id not in seen:
            seen.add(doc_id)
            dedup.append(doc_id)

    def _at_k(k: int) -> tuple[float, float, float, float]:
        top = dedup[:k]
        dcg = 0.0
        mrr = 0.0
        hits = 0
        for rank, doc_id in enumerate(top, 1):
            rel = pos.get(doc_id, 0.0)
            if rel > 0:
                dcg += (2.0**rel - 1.0) / math.log2(rank + 1.0)
                if mrr == 0.0:
                    mrr = 1.0 / rank
                hits += 1
        ideal = sorted(pos.values(), reverse=True)[:k]
        idcg = sum((2.0**rel - 1.0) / math.log2(i + 1.0) for i, rel in enumerate(ideal, 1))
        ndcg = dcg / idcg if idcg > 0 else 0.0
        recall = hits / len(pos)
        all_ev = 1.0 if set(pos.keys()) <= set(top) else 0.0
        return ndcg, mrr, recall, all_ev

    n10, m10, r10, a10 = _at_k(10)
    _, _, r40, _ = _at_k(40)
    return {"nDCG@10": n10, "MRR@10": m10, "Recall@10": r10, "Recall@40": r40, "All@10": a10}


def aggregate(rows: list[dict[str, float]]) -> dict[str, float]:
    """Average per-query metric dicts rounded to 4 decimals."""
    n = max(1, len(rows))
    return {k: round(sum(r[k] for r in rows) / n, 4) for k in ("nDCG@10", "MRR@10", "Recall@10", "Recall@40", "All@10")}


def pct(vals: Sequence[float], p: float) -> float:
    """Compute a nearest-rank percentile rounded to 2 decimals."""
    if not vals:
        return 0.0
    arr = sorted(vals)
    idx = min(len(arr) - 1, max(0, round((len(arr) - 1) * p)))
    return round(float(arr[idx]), 2)


def compute_embedding_cache_fingerprint(
    *,
    corpus_texts: Sequence[str],
    model_name: str,
    dimensions: int,
    query_instruction: str = "",
    normalize: bool = True,
) -> str:
    """Compute a deterministic 64-hex SHA-256 cache fingerprint bound to corpus and embedding contract."""
    corpus_hasher = hashlib.sha256()
    for idx, text in enumerate(corpus_texts):
        encoded = str(text).encode("utf-8")
        corpus_hasher.update(f"{idx}:{len(encoded)}:".encode("ascii"))
        corpus_hasher.update(encoded)
        corpus_hasher.update(b"\n")
    contract = {
        "corpus_sha256": corpus_hasher.hexdigest(),
        "model_name": str(model_name),
        "dimensions": int(dimensions),
        "query_instruction": str(query_instruction),
        "normalize": bool(normalize),
    }
    canonical = json.dumps(contract, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def embedding_cache_path(cache_dir: Path, name: str, fingerprint: str) -> Path:
    """Build deterministic `.npz` embedding cache path embedding the 16-char fingerprint prefix."""
    safe_name = re.sub(r"[^a-zA-Z0-9_.-]", "_", name)
    return Path(cache_dir) / f"cache_emb_{safe_name}_{fingerprint[:16]}.npz"


def _extract_npz_scalar_str(npz: Any, key: str) -> str | None:
    """Read a scalar string field from a loaded `.npz` archive safely."""
    if key not in npz.files:
        return None
    arr = npz[key]
    if getattr(arr, "ndim", 0) == 0:
        return str(arr.item())
    if getattr(arr, "size", 0) == 1:
        return str(arr.reshape(-1)[0])
    return None


def _l2_normalize_rows(vecs: np.ndarray) -> np.ndarray:
    """Apply idempotent row-wise L2 normalization to a 2D float32 embedding array."""
    if vecs.size == 0:
        return vecs
    norms = np.maximum(np.linalg.norm(vecs, axis=1, keepdims=True), 1e-12)
    return (vecs / norms).astype(np.float32, copy=False)


def load_or_build_embedding_cache(
    *,
    cache_dir: Path,
    name: str,
    corpus_texts: Sequence[str],
    query_texts: Sequence[str],
    model_name: str,
    dimensions: int,
    query_instruction: str = "",
    normalize: bool = True,
    embed_fn: Callable[[Sequence[str]], np.ndarray],
) -> tuple[np.ndarray, np.ndarray, str, bool]:
    """Load embeddings from a fingerprint-verified `.npz` cache or rebuild and atomically persist."""
    fingerprint = compute_embedding_cache_fingerprint(
        corpus_texts=corpus_texts,
        model_name=model_name,
        dimensions=dimensions,
        query_instruction=query_instruction,
        normalize=normalize,
    )
    query_fingerprint = compute_embedding_cache_fingerprint(
        corpus_texts=query_texts,
        model_name=model_name,
        dimensions=dimensions,
        query_instruction=query_instruction,
        normalize=normalize,
    )
    cache_path = embedding_cache_path(cache_dir, name, fingerprint)
    expected_c_shape = (len(corpus_texts), int(dimensions))
    expected_q_shape = (len(query_texts), int(dimensions))

    if cache_path.exists():
        try:
            with np.load(cache_path, allow_pickle=False) as z:
                stored_fp = _extract_npz_scalar_str(z, "fingerprint")
                stored_q_fp = _extract_npz_scalar_str(z, "query_fingerprint")
                if stored_fp == fingerprint and stored_q_fp == query_fingerprint and "c" in z.files and "q" in z.files:
                    chunk_vecs = np.asarray(z["c"], dtype=np.float32)
                    q_vecs = np.asarray(z["q"], dtype=np.float32)
                    if chunk_vecs.shape == expected_c_shape and q_vecs.shape == expected_q_shape:
                        return chunk_vecs, q_vecs, fingerprint, True
                log.warning("Embedding cache invalidated for %s (fingerprint/shape mismatch); rebuilding.", cache_path.name)
        except Exception as exc:  # noqa: BLE001
            log.warning("Failed reading embedding cache %s (%s); rebuilding.", cache_path.name, exc)

    chunk_vecs = np.asarray(embed_fn(list(corpus_texts)), dtype=np.float32) if corpus_texts else np.empty(expected_c_shape, dtype=np.float32)
    formatted_queries = [f"{query_instruction}{q}" for q in query_texts] if query_instruction else list(query_texts)
    q_vecs = np.asarray(embed_fn(formatted_queries), dtype=np.float32) if query_texts else np.empty(expected_q_shape, dtype=np.float32)

    if chunk_vecs.shape != expected_c_shape:
        raise RuntimeError(f"Embedding corpus shape mismatch: got {chunk_vecs.shape}, expected {expected_c_shape}")
    if q_vecs.shape != expected_q_shape:
        raise RuntimeError(f"Embedding query shape mismatch: got {q_vecs.shape}, expected {expected_q_shape}")

    if normalize:
        chunk_vecs = _l2_normalize_rows(chunk_vecs)
        q_vecs = _l2_normalize_rows(q_vecs)

    cache_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = cache_path.with_name(f".{cache_path.name}.{uuid.uuid4().hex[:8]}.tmp")
    with tmp_path.open("wb") as fh:
        np.savez(
            fh,
            c=chunk_vecs,
            q=q_vecs,
            fingerprint=np.asarray(fingerprint),
            query_fingerprint=np.asarray(query_fingerprint),
        )
    tmp_path.replace(cache_path)
    return chunk_vecs, q_vecs, fingerprint, False


def estimate_rerank_tokens(text: str) -> int:
    """Conservatively estimate subword tokens matching PR35 production rerank budget accounting."""
    if not text:
        return 0
    total = 0
    for match in _TOKEN_UNIT_RE.finditer(text):
        tok = match.group(0)
        if len(tok) == 1:
            total += 1
        elif tok.isascii():
            total += math.ceil(len(tok) / 3.0)
        else:
            total += len(tok)
    return total


def truncate_text_to_token_budget(text: str, max_tokens: int) -> str:
    """Truncate text along ``_TOKEN_UNIT_RE`` boundaries so ``estimate_rerank_tokens(out) <= max_tokens``."""
    if max_tokens <= 0 or not text:
        return ""
    used = 0
    cut_pos = 0
    for match in _TOKEN_UNIT_RE.finditer(text):
        tok = match.group(0)
        tok_cost = 1 if len(tok) == 1 else (math.ceil(len(tok) / 3.0) if tok.isascii() else len(tok))
        if used + tok_cost > max_tokens:
            rem = max_tokens - used
            if rem > 0 and len(tok) > 1 and tok.isascii():
                cut_pos = match.start() + rem * 3
            return text[:cut_pos].strip()
        used += tok_cost
        cut_pos = match.end()
    return text.strip()


def _is_identifier_term(term: str) -> bool:
    """Return True when a term carries numeric or delimited identifier structure."""
    return any(ch.isdigit() or ch in "-/_" for ch in term)


def _extract_rerank_anchor_terms(text: str) -> list[str]:
    """Extract normalized ASCII words/identifiers and CJK unigrams/bigrams for window anchoring."""
    if not text:
        return []
    terms: list[str] = []
    for m in _ASCII_IDENT_RE.finditer(text):
        raw = m.group(0).strip("._/-").lower()
        if len(raw) >= 2:
            terms.append(raw)
            if any(sep in raw for sep in ("-", "/", "_", ".")):
                terms.extend(part for part in re.split(r"[-/_.]", raw) if len(part) >= 2)
    for m in _CJK_RUN_RE.finditer(text):
        run = m.group(0)
        if len(run) == 1:
            terms.append(run)
        else:
            for idx in range(len(run)):
                terms.append(run[idx])
                if idx + 1 < len(run):
                    terms.append(run[idx : idx + 2])
    return terms


def _build_dedup_prefix_and_body(item: RerankInput) -> tuple[str, str]:
    """Deduplicate title and heading prefix against body without mutating input."""
    body = item.body.strip()
    title = item.doc_title.strip()
    heading = item.heading_path.strip()

    prefix_parts: list[str] = []
    if title and (not heading or not heading.lower().startswith(title.lower())):
        prefix_parts.append(title)
    if heading:
        prefix_parts.append(heading)

    if body and prefix_parts:
        body_lower = body.lower()
        joined_prefix = " ".join(prefix_parts).strip()
        if joined_prefix and body_lower.startswith(joined_prefix.lower()):
            prefix_parts = []
        else:
            prefix_parts = [part for part in prefix_parts if not body_lower.startswith(part.lower())]

    return " ".join(prefix_parts).strip(), body


def select_query_anchored_rerank_window(
    item: RerankInput,
    query: str,
    *,
    candidate_df: Mapping[str, int],
    candidate_count: int,
    doc_token_budget: int,
) -> RerankWindowResult:
    """Select a contiguous query-anchored body window respecting ``doc_token_budget`` (PR35 parity)."""
    budget = max(0, int(doc_token_budget))
    if budget == 0:
        return RerankWindowResult(text="", window_start=0, window_end=0, prefix_tokens=0, body_tokens=0, total_doc_tokens=0)

    prefix_raw, body = _build_dedup_prefix_and_body(item)
    prefix_cap = budget // 4
    prefix = truncate_text_to_token_budget(prefix_raw, prefix_cap) if prefix_raw and prefix_cap > 0 else ""
    prefix_tokens = estimate_rerank_tokens(prefix)
    body_budget = max(0, budget - prefix_tokens)

    if not body or body_budget == 0:
        return RerankWindowResult(
            text=prefix,
            window_start=0,
            window_end=0,
            prefix_tokens=prefix_tokens,
            body_tokens=0,
            total_doc_tokens=prefix_tokens,
        )

    full_body_tokens = estimate_rerank_tokens(body)
    if full_body_tokens <= body_budget:
        combined = f"{prefix}\n{body}" if prefix else body
        return RerankWindowResult(
            text=combined,
            window_start=0,
            window_end=len(body),
            prefix_tokens=prefix_tokens,
            body_tokens=full_body_tokens,
            total_doc_tokens=prefix_tokens + full_body_tokens,
        )

    query_terms = set(_extract_rerank_anchor_terms(query))
    n_cands = max(1, int(candidate_count))
    term_weights: dict[str, float] = {
        term: 1.0 + math.log((n_cands + 1.0) / (float(candidate_df.get(term, 0)) + 1.0)) + (1.0 if _is_identifier_term(term) else 0.0) for term in query_terms
    }

    spans: list[tuple[int, int, int, tuple[str, ...]]] = []
    raw_matches = list(_BODY_SPAN_RE.finditer(body))
    for idx, match in enumerate(raw_matches):
        span_text = match.group(0)
        if span_text.isspace():
            spans.append((match.start(), match.end(), 0, ()))
            continue
        span_tokens = estimate_rerank_tokens(span_text)
        matched: set[str] = set()
        if query_terms:
            for t in _extract_rerank_anchor_terms(span_text):
                if t in query_terms:
                    matched.add(t)
            # Capture cross-span CJK bigram when consecutive single CJK chars form a query bigram
            if len(span_text) == 1 and _CJK_RUN_RE.fullmatch(span_text) and idx + 1 < len(raw_matches):
                nxt = raw_matches[idx + 1].group(0)
                if len(nxt) == 1 and _CJK_RUN_RE.fullmatch(nxt):
                    bg = span_text + nxt
                    if bg in query_terms:
                        matched.add(bg)
        spans.append((match.start(), match.end(), span_tokens, tuple(sorted(matched))))

    # Two-pointer sliding window maximizing deduplicated matched query term weight within body_budget
    best_weight = 0.0
    best_span_len = sys.maxsize
    best_start = 0
    best_end = 0
    best_tokens = 0

    left = 0
    cur_tokens = 0
    cur_weight = 0.0
    term_counts: Counter[str] = Counter()

    for right, (_r_start, r_end, r_toks, r_terms) in enumerate(spans):
        if r_toks > body_budget:
            left = right + 1
            cur_tokens = 0
            cur_weight = 0.0
            term_counts.clear()
            continue

        cur_tokens += r_toks
        for t in r_terms:
            if term_counts[t] == 0:
                cur_weight += term_weights[t]
            term_counts[t] += 1

        while cur_tokens > body_budget and left <= right:
            _, _, l_toks, l_terms = spans[left]
            cur_tokens -= l_toks
            for t in l_terms:
                term_counts[t] -= 1
                if term_counts[t] == 0:
                    cur_weight -= term_weights[t]
            left += 1

        # Trim leading whitespace spans without reducing weight
        while left < right and spans[left][2] == 0 and not spans[left][3]:
            left += 1

        if left <= right and cur_weight > 0.0:
            c_start = spans[left][0]
            c_end = r_end
            c_len = c_end - c_start
            if (
                cur_weight > best_weight + 1e-12
                or (abs(cur_weight - best_weight) <= 1e-12 and c_len < best_span_len)
                or (abs(cur_weight - best_weight) <= 1e-12 and c_len == best_span_len and c_start < best_start)
            ):
                best_weight = cur_weight
                best_span_len = c_len
                best_start = c_start
                best_end = c_end
                best_tokens = cur_tokens

    if best_weight <= 0.0:
        # Deterministic fallback to body prefix [0, c_end) when query has zero hits in body
        used = 0
        c_end = 0
        for _s_start, s_end, s_toks, _s_terms in spans:
            if used + s_toks > body_budget:
                break
            used += s_toks
            c_end = s_end
        if c_end == 0:
            window_body = truncate_text_to_token_budget(body, body_budget)
            best_start, best_end = 0, len(window_body)
            best_tokens = estimate_rerank_tokens(window_body)
        else:
            window_body = body[:c_end].strip()
            best_start, best_end = 0, len(window_body)
            best_tokens = estimate_rerank_tokens(window_body)
    else:
        window_body = body[best_start:best_end].strip()
        if estimate_rerank_tokens(window_body) > body_budget:
            window_body = truncate_text_to_token_budget(window_body, body_budget)
            best_end = best_start + len(window_body)
        best_tokens = estimate_rerank_tokens(window_body)

    combined = f"{prefix}\n{window_body}" if prefix and window_body else (prefix or window_body)
    return RerankWindowResult(
        text=combined,
        window_start=best_start,
        window_end=best_end,
        prefix_tokens=prefix_tokens,
        body_tokens=best_tokens,
        total_doc_tokens=prefix_tokens + best_tokens,
    )


def build_rerank_window_inputs(
    query: str,
    candidates: Sequence[RerankInput],
    *,
    max_pair_tokens: int = DEFAULT_RERANK_MAX_PAIR_TOKENS,
    max_query_tokens: int = DEFAULT_RERANK_MAX_QUERY_TOKENS,
) -> tuple[str, list[RerankWindowResult]]:
    """Construct truncated rerank query copy and query-anchored document windows under joint token budget."""
    available_pair_tokens = max(0, int(max_pair_tokens) - RERANK_SPECIAL_TOKENS)
    effective_query_cap = min(max(0, int(max_query_tokens)), available_pair_tokens)
    q_rerank = truncate_text_to_token_budget(query, effective_query_cap)
    q_tokens = estimate_rerank_tokens(q_rerank)
    doc_budget = max(0, available_pair_tokens - q_tokens)

    query_terms = set(_extract_rerank_anchor_terms(q_rerank))
    candidate_df: Counter[str] = Counter()
    for cand in candidates:
        _, body = _build_dedup_prefix_and_body(cand)
        if not body or not query_terms:
            continue
        for term in set(_extract_rerank_anchor_terms(body)) & query_terms:
            candidate_df[term] += 1

    windows = [
        select_query_anchored_rerank_window(
            cand,
            q_rerank,
            candidate_df=candidate_df,
            candidate_count=len(candidates),
            doc_token_budget=doc_budget,
        )
        for cand in candidates
    ]
    return q_rerank, windows


def make_rerank_status_counters() -> dict[str, int]:
    """Create a zero-initialized 5-bucket rerank outcome counter dict."""
    return dict.fromkeys(RERANK_STATUS_BUCKETS, 0)


def validate_rerank_response(response: Any, expected_count: int) -> list[float]:
    """Strictly verify ``results`` bijection onto ``{0..expected_count-1}`` and finite non-bool scores."""
    if not isinstance(response, Mapping):
        raise RerankProtocolError(f"Expected JSON object from rerank endpoint, got {type(response).__name__}")
    if expected_count < 0:
        raise RerankProtocolError(f"Invalid expected_count: {expected_count}")

    entries = response.get("results")
    if not isinstance(entries, list):
        raise RerankProtocolError("Rerank response missing 'results' list")
    if len(entries) != expected_count:
        raise RerankProtocolError(f"Rerank entry count mismatch: got {len(entries)}, expected {expected_count}")

    scores_by_idx: dict[int, float] = {}
    for pos, item in enumerate(entries):
        if not isinstance(item, Mapping):
            raise RerankProtocolError(f"Rerank entry at position {pos} is not an object")
        raw_idx = item.get("index")
        if isinstance(raw_idx, bool) or not isinstance(raw_idx, int):
            raise RerankProtocolError(f"Rerank entry at position {pos} has non-integer index: {raw_idx!r}")
        if raw_idx < 0 or raw_idx >= expected_count:
            raise RerankProtocolError(f"Rerank index out of range [0, {expected_count}): {raw_idx}")
        if raw_idx in scores_by_idx:
            raise RerankProtocolError(f"Duplicate rerank index: {raw_idx}")
        raw_score = item.get("relevance_score")
        if isinstance(raw_score, bool) or not isinstance(raw_score, (int, float)):
            raise RerankProtocolError(f"Rerank score for index {raw_idx} is not numeric: {raw_score!r}")
        score_val = float(raw_score)
        if not math.isfinite(score_val):
            raise RerankProtocolError(f"Rerank score for index {raw_idx} is non-finite: {raw_score!r}")
        scores_by_idx[raw_idx] = score_val

    return [scores_by_idx[idx] for idx in range(expected_count)]


def _gateway_exception_types() -> tuple[tuple[type[BaseException], ...], tuple[type[BaseException], ...], tuple[type[BaseException], ...]]:
    """Resolve optional production gateway exception classes for exact type-based classification."""
    try:
        from app.core.custom_exception import QoSDeferred
        from app.integrations.model_gateway import (
            ModelGatewayHTTPError,
            ModelGatewayQoSRejectedError,
            ModelGatewayTimeoutError,
        )

        return (ModelGatewayQoSRejectedError, QoSDeferred), (ModelGatewayHTTPError,), (ModelGatewayTimeoutError,)
    except ImportError:
        return (), (), ()


def classify_rerank_exception(exc: BaseException) -> str:
    """Classify a reranker exception chain by concrete exception type into one of four failure buckets."""
    cap_types, http_types, timeout_types = _gateway_exception_types()
    seen: set[int] = set()
    cur: BaseException | None = exc
    while cur is not None and id(cur) not in seen:
        seen.add(id(cur))
        if isinstance(cur, (RerankCapacitySkippedError, *cap_types)):
            return "rerank_capacity_skipped"
        if isinstance(cur, (RerankProtocolError, json.JSONDecodeError, UnicodeDecodeError)):
            return "rerank_protocol_error"
        if isinstance(cur, (RerankHTTPError, urllib.error.HTTPError, *http_types)):
            return "rerank_http_error"
        if isinstance(cur, (TimeoutError, *timeout_types)):
            return "rerank_timeout"
        if isinstance(cur, urllib.error.URLError):
            reason = cur.reason
            if isinstance(reason, BaseException):
                cur = reason
                continue
            return "rerank_http_error"
        cur = cur.__cause__ or cur.__context__
    return "rerank_protocol_error"


def gpu_embed(
    gpu_url: str,
    texts: Sequence[str],
    batch_size: int = 32,
    *,
    model_name: str = "BAAI/bge-m3",
    dimensions: int | None = None,
    normalize: bool = True,
) -> np.ndarray:
    """Embed texts via the shared GPU server with deterministic input ordering."""
    vecs: list[list[float]] = []
    t0 = time.perf_counter()
    for i in range(0, len(texts), batch_size):
        batch = [t[:8000] if t else " " for t in texts[i : i + batch_size]]
        payload: dict[str, Any] = {"model": model_name, "input": batch, "normalize": bool(normalize)}
        if dimensions is not None:
            payload["dimensions"] = int(dimensions)
        res = http_json("POST", f"{gpu_url}/v1/embeddings", payload, timeout=180)
        ordered = sorted(res["data"], key=lambda x: x["index"])
        vecs.extend(x["embedding"] for x in ordered)
        if len(texts) > 300 and (i // batch_size) % 20 == 0:
            log.info("  gpu_embed %d/%d (%.1fs)", min(i + batch_size, len(texts)), len(texts), time.perf_counter() - t0)
    return np.asarray(vecs, dtype=np.float32)


def gpu_rerank(
    gpu_url: str,
    query: str,
    docs: Sequence[str],
    *,
    max_length: int = 2048,
    timeout: float = 120.0,
    transport: Callable[[str, str, Any, float], Any] | None = None,
) -> tuple[list[float], float, int]:
    """Score query-document pairs via ``/v1/rerank`` with full ``top_n=len(docs)`` and strict validation."""
    doc_list = list(docs)
    if not doc_list:
        return [], 0.0, 0
    payload = {
        "model": "BAAI/bge-reranker-v2-m3",
        "query": query,
        "documents": doc_list,
        "top_n": len(doc_list),
        "max_length": max_length,
    }
    t0 = time.perf_counter()
    try:
        if transport is not None:
            res = transport("POST", f"{gpu_url}/v1/rerank", payload, timeout)
        else:
            res = http_json("POST", f"{gpu_url}/v1/rerank", payload, timeout=max(1, round(timeout)))
    except urllib.error.HTTPError as exc:
        raise RerankHTTPError(exc.code, f"HTTP {exc.code}: {exc.reason}") from exc
    except urllib.error.URLError as exc:
        if isinstance(exc.reason, TimeoutError):
            raise TimeoutError(str(exc.reason)) from exc
        raise RerankHTTPError(0, f"URLError: {exc.reason}") from exc
    except TimeoutError:
        raise
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise RerankProtocolError(f"Malformed JSON from rerank endpoint: {exc}") from exc

    ms = (time.perf_counter() - t0) * 1000.0
    scores = validate_rerank_response(res, len(doc_list))
    truncated = int(res.get("truncated_count", 0)) if isinstance(res, Mapping) else 0
    return scores, ms, truncated


def execute_rerank_with_accounting(
    *,
    query: str,
    docs: Sequence[str],
    counters: dict[str, int],
    gpu_url: str = "",
    max_length: int = 2048,
    timeout: float = 120.0,
    remaining_budget_ms: float | None = None,
    estimated_ms: float | None = None,
    transport: Callable[[str, str, Any, float], Any] | None = None,
) -> tuple[list[float] | None, float, int, str]:
    """Invoke remote reranker with pre-admission budget check and 5-bucket outcome accounting."""
    if remaining_budget_ms is not None and (remaining_budget_ms <= 0.0 or (estimated_ms is not None and estimated_ms > remaining_budget_ms)):
        counters["rerank_capacity_skipped"] = counters.get("rerank_capacity_skipped", 0) + 1
        return None, 0.0, 0, "rerank_capacity_skipped"

    t0 = time.perf_counter()
    try:
        scores, ms, trunc = gpu_rerank(
            gpu_url,
            query,
            docs,
            max_length=max_length,
            timeout=timeout,
            transport=transport,
        )
        counters["rerank_ok"] = counters.get("rerank_ok", 0) + 1
        return scores, ms, trunc, "rerank_ok"
    except Exception as exc:  # noqa: BLE001
        bucket = classify_rerank_exception(exc)
        counters[bucket] = counters.get(bucket, 0) + 1
        return None, (time.perf_counter() - t0) * 1000.0, 0, bucket


def _bm25_pool(docs: Sequence[Doc], queries: Sequence[Query], pool_size: int, max_queries: int = 150, seed: int = 2026) -> tuple[list[Doc], list[Query]]:
    """Build a deterministic pooled corpus containing gold docs plus BM25 hard and random distractors."""
    rng = random.Random(seed)  # noqa: S311
    doc_map = {d.doc_id: d for d in docs}
    valid_qs = [q for q in queries if q.qrels and all(g in doc_map for g in q.qrels)]
    if not valid_qs:
        valid_qs = [q for q in queries if any(g in doc_map for g in q.qrels)]
    if max_queries > 0 and len(valid_qs) > max_queries:
        idx = sorted(rng.sample(range(len(valid_qs)), max_queries))
        valid_qs = [valid_qs[i] for i in idx]

    gold_cap = int(pool_size * 0.7) if len(docs) > pool_size else len(docs)
    kept_qs: list[Query] = []
    gold_ids: set[str] = set()
    for q in valid_qs:
        q_golds = {g for g in q.qrels if g in doc_map}
        if not q_golds:
            continue
        if len(gold_ids | q_golds) <= gold_cap or not kept_qs:
            kept_qs.append(q)
            gold_ids.update(q_golds)
    if len(docs) <= pool_size:
        return list(docs), kept_qs

    selected: list[str] = sorted(gold_ids)
    selected_set = set(selected)
    tok_re = re.compile(r"[a-z0-9]{2,}|[\u4e00-\u9fff]{2}")
    inv: dict[str, list[int]] = defaultdict(list)
    for i, d in enumerate(docs):
        if d.doc_id in selected_set:
            continue
        seen_t: set[str] = set()
        for tok in tok_re.findall((d.title + " " + d.text[:2500]).lower()):
            if tok not in seen_t:
                seen_t.add(tok)
                inv[tok].append(i)
    n_docs = len(docs)
    df_cap = max(50, int(n_docs * 0.25))
    cand_scores: Counter[int] = Counter()
    for q in kept_qs:
        for tok in set(tok_re.findall(q.text.lower())):
            postings = inv.get(tok)
            if postings and len(postings) <= df_cap:
                weight = math.log((n_docs + 1) / (len(postings) + 1))
                for idx in postings[:150]:
                    cand_scores[idx] += weight

    hard_target = int((pool_size - len(selected)) * 0.75)
    target_hard_total = len(selected) + hard_target
    for idx, _ in cand_scores.most_common():
        if len(selected) >= target_hard_total:
            break
        did = docs[idx].doc_id
        if did not in selected_set:
            selected_set.add(did)
            selected.append(did)

    rem = [d.doc_id for d in docs if d.doc_id not in selected_set]
    rng.shuffle(rem)
    for did in rem:
        if len(selected) >= pool_size:
            break
        selected_set.add(did)
        selected.append(did)
    return [doc_map[k] for k in selected], kept_qs


# ---------- Dataset Loaders ----------


def load_multihop_rag(max_queries: int = 500) -> tuple[list[Doc], list[Query]]:
    """Load yixuantt/MultiHopRAG pinned to a verified commit revision."""
    from datasets import load_dataset

    corpus_ds = load_dataset("yixuantt/MultiHopRAG", "corpus", split="train", revision=_DEFAULT_MULTIHOP_REV)
    qa_ds = load_dataset("yixuantt/MultiHopRAG", "MultiHopRAG", split="train", revision=_DEFAULT_MULTIHOP_REV)
    url_to_id: dict[str, str] = {}
    docs: list[Doc] = []
    for i, row in enumerate(corpus_ds):
        url = str(row.get("url") or f"mh-{i}")
        did = f"mh_{i:04d}"
        url_to_id[url] = did
        docs.append(Doc(doc_id=did, title=str(row.get("title") or ""), text=str(row.get("body") or "")))
    queries: list[Query] = []
    for i, row in enumerate(qa_ds):
        qrels = {url_to_id[str(ev.get("url") or "")]: 1.0 for ev in (row.get("evidence_list") or []) if str(ev.get("url") or "") in url_to_id}
        if qrels:
            queries.append(Query(query_id=f"mh_q{i}", text=str(row["query"]), qrels=qrels))
    if max_queries > 0 and len(queries) > max_queries:
        rng = random.Random(2026)  # noqa: S311
        idx = sorted(rng.sample(range(len(queries)), max_queries))
        queries = [queries[i] for i in idx]
    return docs, queries


def load_bright_domain(domain: str, pool_size: int = 600, max_queries: int = 120) -> tuple[list[Doc], list[Query], int]:
    """Load one domain split from xlangai/BRIGHT (ICLR 2025)."""
    from datasets import load_dataset

    doc_ds = load_dataset("xlangai/BRIGHT", "documents", split=domain)
    ex_ds = load_dataset("xlangai/BRIGHT", "examples", split=domain)
    docs = [Doc(doc_id=str(r["id"]), title="", text=str(r["content"])) for r in doc_ds]
    queries = [Query(query_id=str(r["id"]), text=str(r["query"]), qrels={str(g): 1.0 for g in (r.get("gold_ids") or [])}) for r in ex_ds]
    pooled, kept_qs = _bm25_pool(docs, queries, pool_size=pool_size, max_queries=max_queries)
    return pooled, kept_qs, len(docs)


def load_lecardv2(pool_size: int = 600, max_queries: int = 159) -> tuple[list[Doc], list[Query], list[Doc], list[Query]]:
    """Load mteb/LeCaRDv2 returning both pooled and full corpus/query sets."""
    from datasets import load_dataset

    corpus_ds = load_dataset("mteb/LeCaRDv2", "corpus", split="corpus", revision=_DEFAULT_LECARD_REV)
    queries_ds = load_dataset("mteb/LeCaRDv2", "queries", split="queries", revision=_DEFAULT_LECARD_REV)
    qrels_ds = load_dataset("mteb/LeCaRDv2", "default", split="test", revision=_DEFAULT_LECARD_REV)
    docs = [Doc(doc_id=str(r["_id"]), title=str(r.get("title") or ""), text=str(r.get("text") or "")) for r in corpus_ds]
    qrels_by_q: dict[str, dict[str, float]] = {}
    for r in qrels_ds:
        sc = float(r["score"])
        if sc > 0:
            qrels_by_q.setdefault(str(r["query-id"]), {})[str(r["corpus-id"])] = sc
    all_queries = [Query(query_id=str(r["_id"]), text=str(r["text"]), qrels=qrels_by_q[str(r["_id"])]) for r in queries_ds if qrels_by_q.get(str(r["_id"]))]
    rng = random.Random(2026)  # noqa: S311
    doc_ids = {d.doc_id for d in docs}
    sampled_qs = list(all_queries)
    rng.shuffle(sampled_qs)
    pooled_docs, kept_qs = _bm25_pool(docs, sampled_qs, pool_size=pool_size, max_queries=max_queries)
    pool_set = {d.doc_id for d in pooled_docs}
    kept_qs = [Query(q.query_id, q.text, {k: v for k, v in q.qrels.items() if k in pool_set}) for q in kept_qs]
    kept_qs = [q for q in kept_qs if q.qrels]
    full_qs = [Query(q.query_id, q.text, {k: v for k, v in q.qrels.items() if k in doc_ids}) for q in all_queries]
    return pooled_docs, kept_qs, docs, full_qs


def load_duretrieval(pool_size: int = 600, max_queries: int = 150) -> tuple[list[Doc], list[Query], int]:
    """Load C-MTEB/DuRetrieval dev split with pinned revisions."""
    import pandas as pd
    from huggingface_hub import hf_hub_download

    repo = "C-MTEB/DuRetrieval"
    cdf = pd.read_parquet(hf_hub_download(repo, "data/corpus-00000-of-00001-19b9e924cb33e4d5.parquet", repo_type="dataset", revision=_DEFAULT_DURETRIEVAL_REV))
    qdf = pd.read_parquet(hf_hub_download(repo, "data/queries-00000-of-00001-7c7edb40be6b560c.parquet", repo_type="dataset", revision=_DEFAULT_DURETRIEVAL_REV))
    rdf = pd.read_parquet(
        hf_hub_download(repo + "-qrels", "data/dev-00000-of-00001-d3c385852a7c0c9d.parquet", repo_type="dataset", revision=_DEFAULT_DURETRIEVAL_QRELS_REV),
    )
    qrels_by_q: dict[str, dict[str, float]] = {}
    for qid, pid, score in rdf.itertuples(index=False, name=None):
        if float(score) > 0:
            qrels_by_q.setdefault(str(qid), {})[str(pid)] = float(score)
    docs = [Doc(doc_id=str(i), title="", text=str(t)) for i, t in zip(cdf["id"], cdf["text"], strict=True)]
    queries = [Query(query_id=str(i), text=str(t), qrels=qrels_by_q[str(i)]) for i, t in zip(qdf["id"], qdf["text"], strict=True) if qrels_by_q.get(str(i))]
    pooled, kept_qs = _bm25_pool(docs, queries, pool_size=pool_size, max_queries=max_queries)
    return pooled, kept_qs, len(docs)


def load_cmedqa(pool_size: int = 600, max_queries: int = 150) -> tuple[list[Doc], list[Query], int]:
    """Load mteb/CmedqaRetrieval dev split."""
    import pandas as pd
    from huggingface_hub import hf_hub_download

    repo = "mteb/CmedqaRetrieval"
    cdf = pd.read_parquet(hf_hub_download(repo, "corpus/dev-00000-of-00001.parquet", repo_type="dataset"))
    qdf = pd.read_parquet(hf_hub_download(repo, "queries/dev-00000-of-00001.parquet", repo_type="dataset"))
    rdf = pd.read_parquet(hf_hub_download(repo, "data/dev-00000-of-00001.parquet", repo_type="dataset"))
    qrels_by_q: dict[str, dict[str, float]] = {}
    for row in rdf.itertuples(index=False):
        qid = str(getattr(row, "query_id", None) or row[0])
        pid = str(getattr(row, "corpus_id", None) or row[1])
        sc = float(getattr(row, "score", row[2]))
        if sc > 0:
            qrels_by_q.setdefault(qid, {})[pid] = sc
    id_col = "_id" if "_id" in cdf.columns else "id"
    qid_col = "_id" if "_id" in qdf.columns else "id"
    titles = cdf["title"] if "title" in cdf.columns else [""] * len(cdf)
    docs = [Doc(doc_id=str(i), title=str(ti), text=str(tx)) for i, ti, tx in zip(cdf[id_col], titles, cdf["text"], strict=True)]
    queries = [
        Query(query_id=str(i), text=str(tx), qrels=qrels_by_q[str(i)]) for i, tx in zip(qdf[qid_col], qdf["text"], strict=True) if qrels_by_q.get(str(i))
    ]
    pooled, kept_qs = _bm25_pool(docs, queries, pool_size=pool_size, max_queries=max_queries)
    return pooled, kept_qs, len(docs)


def load_ragbench(subset: str, pool_size: int = 500, max_queries: int = 120) -> tuple[list[Doc], list[Query], int]:
    """Load one subset (finqa, techqa, cuad) from galileo-ai/ragbench."""
    import pandas as pd
    from huggingface_hub import hf_hub_download

    df = pd.read_parquet(hf_hub_download("galileo-ai/ragbench", f"{subset}/test-00000-of-00001.parquet", repo_type="dataset"))
    doc_to_id: dict[str, str] = {}
    docs: list[Doc] = []
    queries: list[Query] = []
    for i, row in enumerate(df.itertuples(index=False)):
        q_text = str(getattr(row, "question", "") or "").strip()
        raw_docs = getattr(row, "documents", None)
        if not q_text or raw_docs is None:
            continue
        qrels: dict[str, float] = {}
        for d_txt in list(raw_docs):
            s = str(d_txt or "").strip()
            if len(s) < 20:
                continue
            key = s[:4000]
            did = doc_to_id.get(key)
            if did is None:
                did = f"rb_{subset}_{len(docs):05d}"
                doc_to_id[key] = did
                docs.append(Doc(doc_id=did, title="", text=s))
            qrels[did] = 1.0
        if qrels:
            queries.append(Query(query_id=f"rb_{subset}_q{i}", text=q_text, qrels=qrels))
    pooled, kept_qs = _bm25_pool(docs, queries, pool_size=pool_size, max_queries=max_queries)
    return pooled, kept_qs, len(docs)


# ---------- System 1: loom-rag (Qdrant v1.21.0 + DBSF + BGE-Reranker-v2-M3) ----------


def build_dom_chunks(docs: Sequence[Doc], *, kb_id: str, target_tokens: int = 512) -> list[Any]:
    """Chunk benchmark documents using loom-rag's UnifiedDOM chunker with unique per-doc build_uid."""
    from app.documents.chunker import chunk_unified_dom
    from app.pipelines.contracts import DOMNode, UnifiedDOM

    out: list[Any] = []
    for d in docs:
        body = (d.text or "").strip()
        if not body:
            continue
        nodes: list[DOMNode] = []
        if d.title:
            nodes.append(DOMNode(node_id=f"{d.doc_id}-t", parent_id=None, kind="heading", title=d.title, text=d.title, level=1, page_no=1))
        paras = [p.strip() for p in re.split(r"\n{2,}", body) if p.strip()] or [body]
        for idx, p in enumerate(paras, 1):
            nodes.append(
                DOMNode(
                    node_id=f"{d.doc_id}-p{idx}",
                    parent_id=f"{d.doc_id}-t" if d.title else None,
                    kind="paragraph",
                    title="",
                    text=p,
                    level=2,
                    page_no=1,
                ),
            )
        dom = UnifiedDOM(doc_title=d.title or d.doc_id, std_series_key=None, std_year=None, is_draft=False, root_nodes=nodes)
        # chunk_uid = deterministic_uuid5("chunk", build_uid, chunk_index): each document MUST have a unique build_uid.
        chunks = chunk_unified_dom(
            dom,
            tenant_id="bench",
            kb_id=kb_id,
            doc_uid=d.doc_id,
            doc_version=1,
            build_uid=f"b_{d.doc_id}",
            target_tokens=target_tokens,
            profile="general",
        )
        out.extend(chunks)
    return out


async def eval_loom_rag(
    ctx: BenchCtx,
    name: str,
    docs: Sequence[Doc],
    queries: Sequence[Query],
    *,
    target_tokens: int = 512,
    budget_test: bool = False,
) -> dict[str, Any]:
    """Index chunks into Qdrant and evaluate dense, sparse, DBSF, rerank, blend, and optional budget check."""
    from qdrant_client import AsyncQdrantClient, models

    from app.core.config import BaseConfig
    from app.integrations.model_gateway import ModelGatewayClient
    from app.integrations.qdrant import DENSE_VECTOR_NAME, SPARSE_VECTOR_NAME, QdrantHybridVectorStore
    from app.integrations.vector_store import VectorCollectionTarget
    from app.pipelines.contracts import QueryPlan, RecallHit
    from app.retrieval.fusion_dpp import fuse_adaptive_dbsf
    from app.retrieval.rerank_multihop import rerank_cross_encoder
    from app.utils.sparse_encoder import encode_document_sparse_terms, encode_query_sparse_terms

    col_name = re.sub(r"[^a-zA-Z0-9_]", "_", f"b3_{name}_{len(docs)}")
    log.info("[loom-rag:%s] Chunking %d docs...", name, len(docs))
    t_ing0 = time.perf_counter()
    chunks = build_dom_chunks(docs, kb_id=col_name, target_tokens=target_tokens)
    unique_uids = {c.chunk_uid for c in chunks}
    if len(chunks) != len(unique_uids):
        raise RuntimeError(f"Duplicate chunk_uid detected: {len(chunks)} chunks vs {len(unique_uids)} unique UIDs")
    log.info("[loom-rag:%s] %d unique chunks in %.1fs. Embedding...", name, len(chunks), time.perf_counter() - t_ing0)

    chunk_vecs, q_vecs, emb_fingerprint, cache_hit = load_or_build_embedding_cache(
        cache_dir=ctx.cache_dir,
        name=name,
        corpus_texts=[c.chunk_text for c in chunks],
        query_texts=[q.text for q in queries],
        model_name=ctx.embed_model,
        dimensions=ctx.embed_dimensions,
        query_instruction=ctx.query_instruction,
        normalize=ctx.normalize_embeddings,
        embed_fn=lambda batch: gpu_embed(
            ctx.gpu_url,
            batch,
            batch_size=32,
            model_name=ctx.embed_model,
            dimensions=ctx.embed_dimensions,
            normalize=ctx.normalize_embeddings,
        ),
    )
    log.info("[loom-rag:%s] Embedding cache %s (fp=%s)", name, "HIT" if cache_hit else "REBUILT", emb_fingerprint[:16])

    dim = int(chunk_vecs.shape[1]) if chunk_vecs.size else int(ctx.embed_dimensions)
    cfg = BaseConfig(ENV="test", QDRANT_URL=ctx.qdrant_url, QDRANT_PREFER_GRPC=False)
    store = QdrantHybridVectorStore(settings=cfg)
    raw_client = AsyncQdrantClient(url=ctx.qdrant_url, check_compatibility=False, timeout=60)
    target = VectorCollectionTarget(tenant_id="bench", kb_id=col_name, generation=1, dimensions=dim, model=ctx.embed_model, allow_lexical_fallback=True)
    try:
        if await raw_client.collection_exists(target.collection):
            await raw_client.delete_collection(target.collection)
        await raw_client.create_collection(
            collection_name=target.collection,
            vectors_config={DENSE_VECTOR_NAME: models.VectorParams(size=dim, distance=models.Distance.COSINE, on_disk=False)},
            sparse_vectors_config={SPARSE_VECTOR_NAME: models.SparseVectorParams(modifier=models.Modifier.IDF)},
        )
        t_up = time.perf_counter()
        for start in range(0, len(chunks), 128):
            pts = []
            for offset, ch in enumerate(chunks[start : start + 128]):
                i = start + offset
                sp = encode_document_sparse_terms(ch.raw_text or ch.chunk_text, doc_title=ch.doc_title, heading_path=ch.heading_path, enable_title_pinyin=True)
                s_idx = sorted(sp.keys())
                pts.append(
                    models.PointStruct(
                        id=ch.chunk_uid,
                        vector={
                            DENSE_VECTOR_NAME: chunk_vecs[i].tolist(),
                            SPARSE_VECTOR_NAME: models.SparseVector(indices=s_idx, values=[float(sp[k]) for k in s_idx]),
                        },
                        payload={
                            "tenant_id": "bench",
                            "kb_id": col_name,
                            "generation": 1,
                            "doc_uid": ch.doc_uid,
                            "doc_version": 1,
                            "build_uid": ch.build_uid,
                            "chunk_index": ch.chunk_index,
                            "tags": [],
                        },
                    ),
                )
            await raw_client.upsert(collection_name=target.collection, points=pts, wait=True)
        cnt = int((await raw_client.count(collection_name=target.collection, exact=True)).count)
        if cnt != len(chunks):
            raise RuntimeError(f"Qdrant count mismatch: {cnt} != {len(chunks)}")
        ingest_sec = round(time.perf_counter() - t_ing0, 2)
        qdrant_up_sec = round(time.perf_counter() - t_up, 2)
        chunk_by_id = {c.chunk_uid: c for c in chunks}

        def to_hits(pairs: Sequence[tuple[str, float]], channel: str) -> list[RecallHit]:
            return [
                RecallHit(chunk=chunk_by_id[pid], score=float(sc), channel=channel, rank=r, channel_scores={channel: float(sc)})
                for r, (pid, sc) in enumerate(pairs, 1)
                if pid in chunk_by_id
            ]

        methods: dict[str, list[dict[str, float]]] = {
            "dense_only": [],
            "sparse_only": [],
            "dbsf_hybrid": [],
            "rerank_pure": [],
            "rerank_blend_50_50": [],
            "rerank_blend_30_70": [],
        }
        if budget_test:
            methods["rerank_budget_parity"] = []
        lat_h: list[float] = []
        lat_r: list[float] = []
        trunc_total = cand_total = 0
        rerank_status_counts = make_rerank_status_counters()
        budget_status_counts = make_rerank_status_counters()
        gw = ModelGatewayClient.from_settings(cfg) if budget_test else None
        try:
            for qi, q in enumerate(queries):
                t0 = time.perf_counter()
                q_sp = encode_query_sparse_terms(q.text, enable_title_pinyin=True)
                res = await store.search_hybrid(target, dense_vector=q_vecs[qi].tolist(), sparse_vector=q_sp or None, limit=80)
                dh = to_hits(res.dense_hits, "dense")
                sh = to_hits(res.sparse_hits, "bm25")
                dbsf, _ = fuse_adaptive_dbsf([sh, dh], k=80)
                lat_h.append((time.perf_counter() - t0) * 1000.0)

                methods["dense_only"].append(compute_metrics([h.chunk.doc_uid for h in dh], q.qrels))
                methods["sparse_only"].append(compute_metrics([h.chunk.doc_uid for h in sh], q.qrels))
                methods["dbsf_hybrid"].append(compute_metrics([h.chunk.doc_uid for h in dbsf], q.qrels))

                top_c = dbsf[:40]
                if top_c:
                    q_rerank, windows = build_rerank_window_inputs(
                        q.text,
                        [
                            RerankInput(
                                body=(h.chunk.raw_text or h.chunk.chunk_text),
                                doc_title=h.chunk.doc_title,
                                heading_path=h.chunk.heading_path,
                            )
                            for h in top_c
                        ],
                        max_pair_tokens=ctx.rerank_max_pair_tokens,
                        max_query_tokens=ctx.rerank_max_query_tokens,
                    )
                    rr_sc, rr_ms, tn, _status = execute_rerank_with_accounting(
                        query=q_rerank,
                        docs=[w.text for w in windows],
                        counters=rerank_status_counts,
                        gpu_url=ctx.gpu_url,
                        max_length=max(2048, ctx.rerank_max_pair_tokens),
                    )
                    lat_r.append(lat_h[-1] + rr_ms)
                    trunc_total += tn
                    cand_total += len(top_c)
                    tail = [h.chunk.doc_uid for h in dbsf[40:]]
                    if rr_sc is not None:
                        op = sorted(range(len(top_c)), key=lambda i: rr_sc[i], reverse=True)
                        methods["rerank_pure"].append(compute_metrics([top_c[i].chunk.doc_uid for i in op] + tail, q.qrels))
                        lo_r, hi_r = min(rr_sc), max(rr_sc)
                        sp_r = max(1e-6, hi_r - lo_r)
                        ds = [h.score for h in top_c]
                        lo_d, hi_d = min(ds), max(ds)
                        sp_d = max(1e-6, hi_d - lo_d)
                        o50 = sorted(range(len(top_c)), key=lambda i: 0.5 * ((ds[i] - lo_d) / sp_d) + 0.5 * ((rr_sc[i] - lo_r) / sp_r), reverse=True)
                        o30 = sorted(range(len(top_c)), key=lambda i: 0.3 * ((ds[i] - lo_d) / sp_d) + 0.7 * ((rr_sc[i] - lo_r) / sp_r), reverse=True)
                        methods["rerank_blend_50_50"].append(compute_metrics([top_c[i].chunk.doc_uid for i in o50] + tail, q.qrels))
                        methods["rerank_blend_30_70"].append(compute_metrics([top_c[i].chunk.doc_uid for i in o30] + tail, q.qrels))
                    else:
                        fallback_ids = [h.chunk.doc_uid for h in dbsf]
                        fallback_metrics = compute_metrics(fallback_ids, q.qrels)
                        methods["rerank_pure"].append(fallback_metrics)
                        methods["rerank_blend_50_50"].append(fallback_metrics)
                        methods["rerank_blend_30_70"].append(fallback_metrics)
                    if budget_test and gw is not None:
                        try:
                            qp = QueryPlan(raw_query=q.text, expanded_terms=[], intent="StandardHybrid")
                            rh = await rerank_cross_encoder(qp, dbsf, limit=40, model_gateway=gw, reranker_model="BAAI/bge-reranker-v2-m3")
                            budget_status_counts["rerank_ok"] += 1
                            methods["rerank_budget_parity"].append(compute_metrics([h.chunk.doc_uid for h in rh], q.qrels))
                        except Exception as exc:  # noqa: BLE001
                            bucket = classify_rerank_exception(exc)
                            budget_status_counts[bucket] += 1
                            methods["rerank_budget_parity"].append(compute_metrics([h.chunk.doc_uid for h in dbsf], q.qrels))
                else:
                    for mk in methods:
                        methods[mk].append(compute_metrics([], q.qrels))
        finally:
            if gw is not None:
                await gw.close()
        agg_metrics = {k: aggregate(v) for k, v in methods.items()}
        log.info(
            "[loom-rag:%s] DONE ingest=%.2fs dbsf_nDCG@10=%.4f rr_nDCG@10=%.4f status=%s",
            name,
            ingest_sec,
            agg_metrics["dbsf_hybrid"]["nDCG@10"],
            agg_metrics["rerank_pure"]["nDCG@10"],
            rerank_status_counts,
        )
        result: dict[str, Any] = {
            "system": "loom-rag (Qdrant v1.21.0)",
            "embedding_cache_fingerprint": emb_fingerprint,
            "embedding_cache_hit": cache_hit,
            "num_docs": len(docs),
            "num_chunks": len(chunks),
            "num_queries": len(queries),
            "ingest_sec": ingest_sec,
            "qdrant_upsert_sec": qdrant_up_sec,
            "hybrid_latency_ms": {"p50": pct(lat_h, 0.5), "p95": pct(lat_h, 0.95), "p99": pct(lat_h, 0.99)},
            "rerank_latency_ms": {"p50": pct(lat_r, 0.5), "p95": pct(lat_r, 0.95), "p99": pct(lat_r, 0.99)},
            "rerank_truncation_rate": round(trunc_total / max(1, cand_total), 4),
            "rerank_status_counts": rerank_status_counts,
            "metrics": agg_metrics,
        }
        if budget_test:
            result["budget_rerank_status_counts"] = budget_status_counts
        return result
    finally:
        await store.close()
        await raw_client.close()


# ---------- System 2: RAGFlow v1.1.0 (Go + ES 8.11.3) ----------


def _safe_fname(doc_id: str) -> str:
    """Convert an arbitrary doc_id into a deterministic safe .txt filename."""
    return re.sub(r"[^a-zA-Z0-9_.-]", "_", doc_id)[:80] + ".txt"


def eval_ragflow(
    name: str,
    docs: Sequence[Doc],
    queries: Sequence[Query],
    rf_auth: dict[str, Any],
    *,
    language: str = "English",
    existing_ds_id: str | None = None,
) -> dict[str, Any]:
    """Ingest documents into RAGFlow v1.1.0 and evaluate hybrid + rerank search configs."""
    base = rf_auth["base_url"]
    auth_hdr = {"Authorization": rf_auth["auth_header"]}
    rerank_id = rf_auth["rerank_uuid"]
    name_to_orig = {_safe_fname(d.doc_id): d.doc_id for d in docs}
    name_to_orig.update({Path(_safe_fname(d.doc_id)).stem: d.doc_id for d in docs})
    doc_id_to_orig: dict[str, str] = {}

    if existing_ds_id:
        ds_id = existing_ds_id
        log.info("[RAGFlow:%s] Reusing completed dataset %s", name, ds_id)
        ingest_sec = 0.0
        t_chk = 0
        page = 1
        while True:
            st = http_json("GET", f"{base}/api/v1/datasets/{ds_id}/documents?page={page}&page_size=100", headers=auth_hdr)
            bdocs = (st.get("data") or {}).get("docs") or []
            if not bdocs:
                break
            for bd in bdocs:
                t_chk += int(bd.get("chunk_count") or 0)
                nm = str(bd.get("name") or "")
                orig = name_to_orig.get(nm) or name_to_orig.get(Path(nm).name) or name_to_orig.get(Path(nm).stem)
                if orig:
                    doc_id_to_orig[str(bd["id"])] = orig
            if len(bdocs) < 100:
                break
            page += 1
        total_chunks, failed_docs = t_chk, 0
    else:
        ds_res = http_json(
            "POST",
            f"{base}/api/v1/datasets",
            {
                "name": f"b3_{name}_{len(docs)}_{int(time.time()) % 10000}",
                "parser_id": "general",
                "parse_type": 1,
                "language": language,
                "embedding_model": rf_auth["emb_uuid"],
            },
            headers=auth_hdr,
        )
        ds_id = (ds_res.get("data") or {}).get("id")
        if not ds_id:
            raise RuntimeError(f"RAGFlow CreateDataset failed: {ds_res}")
        log.info("[RAGFlow:%s] Created %s, uploading %d docs...", name, ds_id, len(docs))
        t_ing0 = time.perf_counter()
        all_rids: list[str] = []
        for start in range(0, len(docs), 20):
            batch = docs[start : start + 20]
            files = [(_safe_fname(d.doc_id), (f"{d.title}\n\n{d.text}" if d.title else d.text).encode("utf-8", errors="ignore")) for d in batch]
            up_res = upload_multipart_batch(f"{base}/api/v1/datasets/{ds_id}/documents", files, headers=auth_hdr)
            data = up_res.get("data") or []
            if isinstance(data, dict):
                data = [data]
            for it in data:
                rid = str(it.get("id") or "")
                nm = str(it.get("name") or "")
                if rid:
                    all_rids.append(rid)
                    orig = name_to_orig.get(nm) or name_to_orig.get(Path(nm).name) or name_to_orig.get(Path(nm).stem)
                    if orig:
                        doc_id_to_orig[rid] = orig
        for start in range(0, len(all_rids), 50):
            http_json("POST", f"{base}/api/v1/datasets/{ds_id}/documents/parse", {"document_ids": all_rids[start : start + 50]}, headers=auth_hdr)

        total_chunks = failed_docs = 0
        last_log = 0.0
        deadline = time.time() + 900
        while time.time() < deadline:
            done = fail = csum = 0
            page = 1
            while True:
                st = http_json("GET", f"{base}/api/v1/datasets/{ds_id}/documents?page={page}&page_size=100", headers=auth_hdr)
                bdocs = (st.get("data") or {}).get("docs") or []
                if not bdocs:
                    break
                for bd in bdocs:
                    status = str(bd.get("ingestion_status") or bd.get("run") or "").upper()
                    csum += int(bd.get("chunk_count") or 0)
                    if status in ("COMPLETED", "DONE", "3", "SUCCESS", "FINISHED"):
                        done += 1
                    elif status in ("FAILED", "FAIL", "4", "CANCEL", "CANCELLED", "2", "ERROR"):
                        fail += 1
                if len(bdocs) < 100:
                    break
                page += 1
            total_chunks, failed_docs = csum, fail
            if done + fail >= len(all_rids):
                break
            if time.time() - last_log > 25:
                log.info("[RAGFlow:%s] parse %d+%d/%d chunks=%d (%.0fs)", name, done, fail, len(all_rids), csum, time.perf_counter() - t_ing0)
                last_log = time.time()
            time.sleep(3)
        ingest_sec = round(time.perf_counter() - t_ing0, 2)

    configs: list[tuple[str, dict[str, Any]]] = [
        ("default_vw0.3_thr0.2", {"similarity_threshold": 0.2, "vector_similarity_weight": 0.3}),
        ("tuned_vw0.5_thr0.0", {"similarity_threshold": 0.0, "vector_similarity_weight": 0.5}),
        ("rerank_vw0.5_thr0.0", {"similarity_threshold": 0.0, "vector_similarity_weight": 0.5, "rerank_id": rerank_id, "rerank_candidates_count": 40}),
    ]
    rows_by_cfg: dict[str, list[dict[str, float]]] = {k: [] for k, _ in configs}
    lat_by_cfg: dict[str, list[float]] = {k: [] for k, _ in configs}
    empty_by_cfg = {k: 0 for k, _ in configs}
    err_by_cfg = {k: 0 for k, _ in configs}

    for qi, q in enumerate(queries):
        for cn, cp in configs:
            t0 = time.perf_counter()
            try:
                res = http_json(
                    "POST",
                    f"{base}/api/v1/datasets/{ds_id}/search",
                    {"question": q.text, "page": 1, "page_size": 40, "knn_top_k": 1024, **cp},
                    headers=auth_hdr,
                    timeout=60,
                )
                lat_by_cfg[cn].append((time.perf_counter() - t0) * 1000.0)
                chs = (res.get("data") or {}).get("chunks") or []
                if not chs:
                    empty_by_cfg[cn] += 1
                ranked = []
                for ch in chs:
                    rid = str(ch.get("document_id") or ch.get("doc_id") or "")
                    dn = str(ch.get("document_keyword") or ch.get("docnm_kwd") or "")
                    ranked.append(doc_id_to_orig.get(rid) or name_to_orig.get(dn) or name_to_orig.get(Path(dn).name) or rid)
                rows_by_cfg[cn].append(compute_metrics(ranked, q.qrels))
            except Exception as exc:  # noqa: BLE001
                err_by_cfg[cn] += 1
                if err_by_cfg[cn] <= 2:
                    log.warning("[RAGFlow:%s] %s: %s", name, cn, exc)
                rows_by_cfg[cn].append(compute_metrics([], q.qrels))
        if (qi + 1) % 100 == 0 or qi + 1 == len(queries):
            log.info("[RAGFlow:%s] query %d/%d", name, qi + 1, len(queries))

    agg_metrics = {k: aggregate(v) for k, v in rows_by_cfg.items()}
    log.info(
        "[RAGFlow:%s] DONE ingest=%.2fs chunks=%d def_nDCG@10=%.4f rr_nDCG@10=%.4f",
        name,
        ingest_sec,
        total_chunks,
        agg_metrics["default_vw0.3_thr0.2"]["nDCG@10"],
        agg_metrics["rerank_vw0.5_thr0.0"]["nDCG@10"],
    )
    return {
        "system": "RAGFlow v1.1.0 (Go + ES 8.11.3)",
        "dataset_id": ds_id,
        "num_docs": len(docs),
        "failed_docs": failed_docs,
        "num_chunks": total_chunks,
        "num_queries": len(queries),
        "ingest_sec": ingest_sec,
        "latency_ms": {k: {"p50": pct(v, 0.5), "p95": pct(v, 0.95), "p99": pct(v, 0.99)} for k, v in lat_by_cfg.items()},
        "empty_count": empty_by_cfg,
        "error_count": err_by_cfg,
        "metrics": agg_metrics,
    }


# ---------- System 3: FastGPT v4.18.4 (Node.js + PG 16 pgvector + MongoDB 8) ----------


def _pg_count_dataset(ds_id: str) -> int:
    """Count indexed vectors in FastGPT's PostgreSQL modeldata table."""
    safe_id = re.sub(r"[^a-zA-Z0-9_-]", "", ds_id)
    try:
        sql = f"SELECT count(*) FROM modeldata WHERE dataset_id = '{safe_id}';"  # noqa: S608
        out = subprocess.check_output(  # noqa: S603
            ["su", "-", "postgres", "-c", f'psql -tAc "{sql}"'],  # noqa: S607
            text=True,
            timeout=15,
            stderr=subprocess.DEVNULL,
        ).strip()
        return int(out) if out.isdigit() else 0
    except (OSError, subprocess.SubprocessError):
        return 0


def eval_fastgpt(ctx: BenchCtx, name: str, docs: Sequence[Doc], queries: Sequence[Query], fg_auth: dict[str, Any]) -> dict[str, Any]:
    """Ingest documents into FastGPT v4.18.4 and evaluate mixed, embedding, fulltext, and rerank modes."""
    base = fg_auth["base_url"]
    hdr = dict(fg_auth["auth_headers"])
    ds_res = http_json(
        "POST",
        f"{base}/api/core/dataset/create",
        {"type": "dataset", "name": f"b3_{name}_{len(docs)}_{int(time.time()) % 10000}", "intro": name, "vectorModelId": fg_auth["emb_model_id"]},
        headers=hdr,
    )
    ds_id = str(ds_res.get("data") or "")
    if not ds_id:
        raise RuntimeError(f"FastGPT CreateDataset failed: {ds_res}")
    log.info("[FastGPT:%s] Created %s, uploading %d text collections (4 workers)...", name, ds_id, len(docs))

    t_ing0 = time.perf_counter()
    col_to_orig: dict[str, str] = {}
    name_to_orig = {_safe_fname(d.doc_id): d.doc_id for d in docs}
    name_to_orig.update({Path(_safe_fname(d.doc_id)).stem: d.doc_id for d in docs})
    fail_up = 0

    def _upload_one(d: Doc) -> tuple[str | None, str]:
        txt = (f"{d.title}\n\n{d.text}" if d.title else d.text).strip() or " "
        nm = Path(_safe_fname(d.doc_id)).stem
        res = http_json(
            "POST",
            f"{base}/api/core/dataset/collection/create/text",
            {"datasetId": ds_id, "name": nm, "text": txt, "trainingType": "chunk", "chunkSize": 512},
            headers=hdr,
            timeout=90,
        )
        cid = (res.get("data") or {}).get("collectionId")
        return (str(cid) if cid else None), d.doc_id

    with ThreadPoolExecutor(max_workers=4) as pool:
        futs = [pool.submit(_upload_one, d) for d in docs]
        for idx, fut in enumerate(as_completed(futs), 1):
            try:
                cid, orig = fut.result()
                if cid:
                    col_to_orig[cid] = orig
                else:
                    fail_up += 1
            except Exception as exc:  # noqa: BLE001
                fail_up += 1
                if fail_up <= 3:
                    log.warning("[FastGPT:%s] upload: %s", name, exc)
            if idx % 150 == 0:
                log.info("[FastGPT:%s] uploaded %d/%d", name, idx, len(docs))

    import pymongo
    from bson import ObjectId

    mc: Any = pymongo.MongoClient(ctx.mongo_uri, directConnection=True)
    db = mc["fastgpt"]
    ds_oid = ObjectId(ds_id)
    last_log = 0.0
    deadline = time.time() + 900
    train_cols = [c for c in db.list_collection_names() if "training" in c.lower()]
    while time.time() < deadline:
        pending = sum(db[c].count_documents({"datasetId": ds_oid}) for c in train_cols)
        if pending == 0:
            break
        if time.time() - last_log > 20:
            log.info("[FastGPT:%s] training pending=%d (%.0fs)", name, pending, time.perf_counter() - t_ing0)
            last_log = time.time()
        time.sleep(2)
    time.sleep(2)
    total_chunks = max(_pg_count_dataset(ds_id), int(db["dataset_datas"].count_documents({"datasetId": ds_oid})))
    ingest_sec = round(time.perf_counter() - t_ing0, 2)
    log.info("[FastGPT:%s] Ingested in %.2fs: fail=%d, chunks=%d", name, ingest_sec, fail_up, total_chunks)

    configs: list[tuple[str, dict[str, Any]]] = [
        ("mixed_ew0.5", {"searchMode": "mixedRecall", "embeddingWeight": 0.5, "similarity": 0, "limit": 20000, "usingReRank": False}),
        ("embedding_only", {"searchMode": "embedding", "embeddingWeight": 1.0, "similarity": 0, "limit": 20000, "usingReRank": False}),
        ("fulltext_only", {"searchMode": "fullTextRecall", "embeddingWeight": 0.0, "similarity": 0, "limit": 20000, "usingReRank": False}),
        (
            "mixed_rerank",
            {
                "searchMode": "mixedRecall",
                "embeddingWeight": 0.5,
                "similarity": 0,
                "limit": 20000,
                "usingReRank": True,
                "rerankModelId": fg_auth["rerank_model_id"],
                "rerankCandidateNum": 40,
            },
        ),
    ]
    rows_by_cfg: dict[str, list[dict[str, float]]] = {k: [] for k, _ in configs}
    lat_by_cfg: dict[str, list[float]] = {k: [] for k, _ in configs}
    empty_by_cfg = {k: 0 for k, _ in configs}
    err_by_cfg = {k: 0 for k, _ in configs}
    rerank_active_count = 0

    for qi, q in enumerate(queries):
        for cn, cp in configs:
            t0 = time.perf_counter()
            try:
                res = http_json("POST", f"{base}/api/core/dataset/searchTest", {"datasetId": ds_id, "text": q.text, **cp}, headers=hdr, timeout=60)
                lat_by_cfg[cn].append((time.perf_counter() - t0) * 1000.0)
                data = res.get("data") or {}
                if cn == "mixed_rerank" and data.get("usingReRank"):
                    rerank_active_count += 1
                items = data.get("list") or []
                if not items:
                    empty_by_cfg[cn] += 1
                ranked = []
                for it in items:
                    cid = str(it.get("collectionId") or "")
                    sn = str(it.get("sourceName") or "")
                    ranked.append(col_to_orig.get(cid) or name_to_orig.get(sn) or name_to_orig.get(Path(sn).stem) or cid)
                rows_by_cfg[cn].append(compute_metrics(ranked, q.qrels))
            except Exception as exc:  # noqa: BLE001
                err_by_cfg[cn] += 1
                if err_by_cfg[cn] <= 2:
                    log.warning("[FastGPT:%s] %s: %s", name, cn, exc)
                rows_by_cfg[cn].append(compute_metrics([], q.qrels))
        if (qi + 1) % 100 == 0 or qi + 1 == len(queries):
            log.info("[FastGPT:%s] query %d/%d", name, qi + 1, len(queries))

    agg_metrics = {k: aggregate(v) for k, v in rows_by_cfg.items()}
    log.info(
        "[FastGPT:%s] DONE ingest=%.2fs chunks=%d mixed_nDCG@10=%.4f rr_nDCG@10=%.4f rr_active=%d/%d",
        name,
        ingest_sec,
        total_chunks,
        agg_metrics["mixed_ew0.5"]["nDCG@10"],
        agg_metrics["mixed_rerank"]["nDCG@10"],
        rerank_active_count,
        len(queries),
    )
    return {
        "system": "FastGPT v4.18.4 (Node.js + PG 16 pgvector + Mongo 8)",
        "dataset_id": ds_id,
        "num_docs": len(docs),
        "failed_docs": fail_up,
        "num_chunks": total_chunks,
        "num_queries": len(queries),
        "ingest_sec": ingest_sec,
        "rerank_active_count": rerank_active_count,
        "latency_ms": {k: {"p50": pct(v, 0.5), "p95": pct(v, 0.95), "p99": pct(v, 0.99)} for k, v in lat_by_cfg.items()},
        "empty_count": empty_by_cfg,
        "error_count": err_by_cfg,
        "metrics": agg_metrics,
    }


def _expected_keys(systems: set[str]) -> set[str]:
    """Map CLI system labels to output JSON keys."""
    mapping = {"loom": "loom_rag", "ragflow": "ragflow", "fastgpt": "fastgpt"}
    return {mapping[s] for s in systems if s in mapping}


def _load_existing(path: Path) -> dict[str, Any]:
    """Load an existing JSON result dict if readable."""
    if not path.exists():
        return {}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except (OSError, json.JSONDecodeError):
        return {}


def _has_existing(path: Path, expected_keys: set[str]) -> dict[str, Any] | None:
    """Return parsed JSON if path already contains non-empty entries for all expected systems."""
    data = _load_existing(path)
    if data and expected_keys.issubset(data.keys()) and all(data.get(k) for k in expected_keys):
        return data
    return None


def run_suite_3way(
    ctx: BenchCtx,
    name: str,
    docs: Sequence[Doc],
    queries: Sequence[Query],
    rf_auth: dict[str, Any] | None,
    fg_auth: dict[str, Any] | None,
    *,
    systems: set[str],
    existing: dict[str, Any] | None = None,
    out_path: Path | None = None,
    language: str = "English",
    target_tokens: int = 512,
    rf_existing_ds: str | None = None,
    budget_test: bool = False,
    extra_meta: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Run one benchmark suite across missing requested systems and persist incrementally."""
    out: dict[str, Any] = dict(existing or {})
    out.update({"dataset": name, "language": language, "num_docs": len(docs), "num_queries": len(queries), **(extra_meta or {})})
    if "loom" in systems and not out.get("loom_rag"):
        out["loom_rag"] = asyncio.run(eval_loom_rag(ctx, name, docs, queries, target_tokens=target_tokens, budget_test=budget_test))
        if out_path is not None:
            out_path.write_text(json.dumps(out, indent=2, ensure_ascii=False), encoding="utf-8")
    elif "loom" in systems and out.get("loom_rag"):
        log.info("[loom-rag:%s] Reusing existing result from %s", name, out_path)
    if "ragflow" in systems and rf_auth is not None and not out.get("ragflow"):
        out["ragflow"] = eval_ragflow(name, docs, queries, rf_auth, language=language, existing_ds_id=rf_existing_ds)
        if out_path is not None:
            out_path.write_text(json.dumps(out, indent=2, ensure_ascii=False), encoding="utf-8")
    elif "ragflow" in systems and out.get("ragflow"):
        log.info("[RAGFlow:%s] Reusing existing result from %s", name, out_path)
    if "fastgpt" in systems and fg_auth is not None and not out.get("fastgpt"):
        out["fastgpt"] = eval_fastgpt(ctx, name, docs, queries, fg_auth)
        if out_path is not None:
            out_path.write_text(json.dumps(out, indent=2, ensure_ascii=False), encoding="utf-8")
    elif "fastgpt" in systems and out.get("fastgpt"):
        log.info("[FastGPT:%s] Reusing existing result from %s", name, out_path)
    return out


def main() -> None:
    """Parse CLI options and execute selected retrieval suites."""
    parser = argparse.ArgumentParser(description="Flagship retrieval benchmark suite (Suites 1-6).")
    parser.add_argument("--suites", default="multihop,bright,lecard,duretrieval,cmedqa,ragbench")
    parser.add_argument("--systems", default="loom,ragflow,fastgpt")
    parser.add_argument("--results-dir", default="/content/results")
    parser.add_argument("--cache-dir", default="/content")
    parser.add_argument("--gpu-url", default="http://127.0.0.1:8090")
    parser.add_argument("--qdrant-url", default="http://127.0.0.1:6333")
    parser.add_argument("--loom-root", default="/content/loom-rag")
    parser.add_argument("--mongo-uri", default="mongodb://127.0.0.1:27017")
    parser.add_argument("--rf-auth", default="/content/ragflow_auth.json")
    parser.add_argument("--fg-auth", default="/content/fastgpt_auth.json")
    parser.add_argument("--rf-multihop-ds", default="")
    parser.add_argument("--embed-model", default="BAAI/bge-m3")
    parser.add_argument("--embed-dimensions", type=int, default=1024)
    parser.add_argument("--query-instruction", default="")
    parser.add_argument("--no-normalize-embeddings", action="store_true")
    parser.add_argument("--rerank-max-pair-tokens", type=int, default=DEFAULT_RERANK_MAX_PAIR_TOKENS)
    parser.add_argument("--rerank-max-query-tokens", type=int, default=DEFAULT_RERANK_MAX_QUERY_TOKENS)
    parser.add_argument("--skip-existing", action="store_true")
    args = parser.parse_args()

    ctx = BenchCtx(
        gpu_url=args.gpu_url,
        qdrant_url=args.qdrant_url,
        results_dir=Path(args.results_dir),
        cache_dir=Path(args.cache_dir),
        loom_root=Path(args.loom_root),
        mongo_uri=args.mongo_uri,
        embed_model=args.embed_model,
        embed_dimensions=args.embed_dimensions,
        query_instruction=args.query_instruction,
        normalize_embeddings=not args.no_normalize_embeddings,
        rerank_max_pair_tokens=args.rerank_max_pair_tokens,
        rerank_max_query_tokens=args.rerank_max_query_tokens,
    )
    ctx.results_dir.mkdir(parents=True, exist_ok=True)
    ctx.cache_dir.mkdir(parents=True, exist_ok=True)

    sys.path.insert(0, str(ctx.loom_root))
    os.environ["ENV"] = "test"
    os.environ["QDRANT_ENABLED"] = "true"
    os.environ["QDRANT_URL"] = ctx.qdrant_url
    os.environ["QDRANT_PREFER_GRPC"] = "false"
    os.environ["MODEL_GATEWAY_BASE_URL"] = ctx.gpu_url
    os.environ["MODEL_EMBEDDING_NAME"] = ctx.embed_model
    os.environ["MODEL_EMBEDDING_DIMENSIONS"] = str(ctx.embed_dimensions)
    os.environ["MODEL_RERANKER_NAME"] = "BAAI/bge-reranker-v2-m3"

    systems = {s.strip().lower() for s in args.systems.split(",") if s.strip()}
    expected = _expected_keys(systems)
    rf_auth = json.loads(Path(args.rf_auth).read_text(encoding="utf-8")) if "ragflow" in systems else None
    fg_auth = json.loads(Path(args.fg_auth).read_text(encoding="utf-8")) if "fastgpt" in systems else None
    selected = {s.strip() for s in args.suites.split(",") if s.strip()}

    if "multihop" in selected:
        p = ctx.results_dir / "s1_multihop_rag.json"
        if args.skip_existing and _has_existing(p, expected) is not None:
            log.info("Skipping existing %s", p)
        else:
            log.info("=== SUITE 1: MultiHop-RAG (2024, EN Multi-Hop, 609 docs / 500 queries) ===")
            docs, qs = load_multihop_rag(max_queries=500)
            existing = _load_existing(p) if args.skip_existing else None
            res = run_suite_3way(
                ctx,
                "multihop_rag",
                docs,
                qs,
                rf_auth,
                fg_auth,
                systems=systems,
                existing=existing,
                out_path=p,
                language="English",
                rf_existing_ds=args.rf_multihop_ds or None,
            )
            p.write_text(json.dumps(res, indent=2, ensure_ascii=False), encoding="utf-8")

    if "bright" in selected:
        log.info("=== SUITE 2: BRIGHT (ICLR 2025, EN Reasoning-Intensive, 5 Domains) ===")
        b_out: dict[str, Any] = {}
        for dom in ("biology", "economics", "earth_science", "stackoverflow", "robotics"):
            p = ctx.results_dir / f"s2_bright_{dom}.json"
            done = _has_existing(p, expected) if args.skip_existing else None
            if done is not None:
                log.info("Skipping existing %s", p)
                b_out[dom] = done
                continue
            docs, qs, full_n = load_bright_domain(dom, pool_size=600, max_queries=100)
            log.info("Loaded BRIGHT/%s: %d/%d docs, %d queries", dom, len(docs), full_n, len(qs))
            existing = _load_existing(p) if args.skip_existing else None
            res = run_suite_3way(
                ctx,
                f"bright_{dom}",
                docs,
                qs,
                rf_auth,
                fg_auth,
                systems=systems,
                existing=existing,
                out_path=p,
                language="English",
                extra_meta={"full_corpus_size": full_n},
            )
            b_out[dom] = res
            p.write_text(json.dumps(res, indent=2, ensure_ascii=False), encoding="utf-8")
        (ctx.results_dir / "s2_bright.json").write_text(json.dumps(b_out, indent=2, ensure_ascii=False), encoding="utf-8")

    if "lecard" in selected:
        p = ctx.results_dir / "s3_lecardv2.json"
        if args.skip_existing and _has_existing(p, expected) is not None:
            log.info("Skipping existing %s", p)
        else:
            log.info("=== SUITE 3: LeCaRDv2 (SIGIR 2024, ZH Long Legal Docs) ===")
            p_docs, p_qs, f_docs, f_qs = load_lecardv2(pool_size=600, max_queries=159)
            log.info("Loaded LeCaRDv2: pool=%d docs/%d qs, full=%d docs/%d qs", len(p_docs), len(p_qs), len(f_docs), len(f_qs))
            existing = _load_existing(p) if args.skip_existing else None
            res = run_suite_3way(
                ctx,
                "lecardv2_pool",
                p_docs,
                p_qs,
                rf_auth,
                fg_auth,
                systems=systems,
                existing=existing,
                out_path=p,
                language="Chinese",
                target_tokens=640,
                budget_test=True,
                extra_meta={"full_corpus_size": len(f_docs)},
            )
            if "loom" in systems and not res.get("loom_rag_full_3795"):
                res["loom_rag_full_3795"] = asyncio.run(eval_loom_rag(ctx, "lecardv2_full", f_docs, f_qs, target_tokens=640, budget_test=True))
            p.write_text(json.dumps(res, indent=2, ensure_ascii=False), encoding="utf-8")

    if "duretrieval" in selected:
        p = ctx.results_dir / "s4_duretrieval.json"
        if args.skip_existing and _has_existing(p, expected) is not None:
            log.info("Skipping existing %s", p)
        else:
            log.info("=== SUITE 4: C-MTEB DuRetrieval (ZH Real Search QA) ===")
            docs, qs, full_n = load_duretrieval(pool_size=600, max_queries=120)
            log.info("Loaded DuRetrieval: %d/%d docs, %d queries", len(docs), full_n, len(qs))
            existing = _load_existing(p) if args.skip_existing else None
            res = run_suite_3way(
                ctx,
                "duretrieval",
                docs,
                qs,
                rf_auth,
                fg_auth,
                systems=systems,
                existing=existing,
                out_path=p,
                language="Chinese",
                extra_meta={"full_corpus_size": full_n},
            )
            p.write_text(json.dumps(res, indent=2, ensure_ascii=False), encoding="utf-8")

    if "cmedqa" in selected:
        p = ctx.results_dir / "s5_cmedqa.json"
        if args.skip_existing and _has_existing(p, expected) is not None:
            log.info("Skipping existing %s", p)
        else:
            log.info("=== SUITE 5: C-MTEB CmedqaRetrieval (ZH Medical QA) ===")
            docs, qs, full_n = load_cmedqa(pool_size=600, max_queries=120)
            log.info("Loaded CmedqaRetrieval: %d/%d docs, %d queries", len(docs), full_n, len(qs))
            existing = _load_existing(p) if args.skip_existing else None
            res = run_suite_3way(
                ctx,
                "cmedqa",
                docs,
                qs,
                rf_auth,
                fg_auth,
                systems=systems,
                existing=existing,
                out_path=p,
                language="Chinese",
                extra_meta={"full_corpus_size": full_n},
            )
            p.write_text(json.dumps(res, indent=2, ensure_ascii=False), encoding="utf-8")

    if "ragbench" in selected:
        log.info("=== SUITE 6: Galileo RAGBench (2024-2025, EN Enterprise: finqa, techqa, cuad) ===")
        r_out: dict[str, Any] = {}
        for sub in ("finqa", "techqa", "cuad"):
            p = ctx.results_dir / f"s6_ragbench_{sub}.json"
            done = _has_existing(p, expected) if args.skip_existing else None
            if done is not None:
                log.info("Skipping existing %s", p)
                r_out[sub] = done
                continue
            docs, qs, full_n = load_ragbench(sub, pool_size=500, max_queries=100)
            log.info("Loaded RAGBench/%s: %d/%d docs, %d queries", sub, len(docs), full_n, len(qs))
            existing = _load_existing(p) if args.skip_existing else None
            res = run_suite_3way(
                ctx,
                f"ragbench_{sub}",
                docs,
                qs,
                rf_auth,
                fg_auth,
                systems=systems,
                existing=existing,
                out_path=p,
                language="English",
                extra_meta={"full_corpus_size": full_n},
            )
            r_out[sub] = res
            p.write_text(json.dumps(res, indent=2, ensure_ascii=False), encoding="utf-8")
        (ctx.results_dir / "s6_ragbench.json").write_text(json.dumps(r_out, indent=2, ensure_ascii=False), encoding="utf-8")

    log.info("=== FLAGSHIP RETRIEVAL BENCHMARKS COMPLETE ===")


if __name__ == "__main__":
    main()
