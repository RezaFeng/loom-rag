"""FastAPI GPU model server serving full BAAI/bge-m3 and BAAI/bge-reranker-v2-m3."""

from __future__ import annotations

import logging
import os
import threading
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import torch
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field
from transformers import AutoModel, AutoModelForSequenceClassification, AutoTokenizer

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("gpu_model_server")

EMBED_MODEL_ID = os.environ.get("EMBED_MODEL_ID", "BAAI/bge-m3")
RERANK_MODEL_ID = os.environ.get("RERANK_MODEL_ID", "BAAI/bge-reranker-v2-m3")
EMBED_MAX_LENGTH = int(os.environ.get("EMBED_MAX_LENGTH", "8192"))
RERANK_MAX_LENGTH = int(os.environ.get("RERANK_MAX_LENGTH", "2048"))
EMBED_BATCH_SIZE = int(os.environ.get("EMBED_BATCH_SIZE", "32"))
RERANK_BATCH_SIZE = int(os.environ.get("RERANK_BATCH_SIZE", "16"))

DEVICE = "cuda" if torch.cuda.is_available() else "cpu"
_cc_major = torch.cuda.get_device_capability(0)[0] if DEVICE == "cuda" else 0
# Tesla T4 (sm_75) lacks native BF16 tensor cores; prefer FP16 on < Ampere.
DTYPE = torch.bfloat16 if (DEVICE == "cuda" and _cc_major >= 8 and torch.cuda.is_bf16_supported()) else (torch.float16 if DEVICE == "cuda" else torch.float32)

_embed_lock = threading.Lock()
_rerank_lock = threading.Lock()
_embed_tok: Any = None
_embed_model: Any = None
_rerank_tok: Any = None
_rerank_model: Any = None


def _load_models() -> None:
    """Load embedding and reranker models onto the target device and run a warmup pass."""
    global _embed_tok, _embed_model, _rerank_tok, _rerank_model
    t0 = time.perf_counter()
    log.info("Loading %s on %s (%s)...", EMBED_MODEL_ID, DEVICE, DTYPE)
    _embed_tok = AutoTokenizer.from_pretrained(EMBED_MODEL_ID)
    _embed_model = AutoModel.from_pretrained(EMBED_MODEL_ID, torch_dtype=DTYPE).to(DEVICE).eval()
    log.info("Loaded %s in %.1fs", EMBED_MODEL_ID, time.perf_counter() - t0)

    t1 = time.perf_counter()
    log.info("Loading %s on %s (%s)...", RERANK_MODEL_ID, DEVICE, DTYPE)
    _rerank_tok = AutoTokenizer.from_pretrained(RERANK_MODEL_ID)
    _rerank_model = AutoModelForSequenceClassification.from_pretrained(RERANK_MODEL_ID, torch_dtype=DTYPE).to(DEVICE).eval()
    log.info("Loaded %s in %.1fs", RERANK_MODEL_ID, time.perf_counter() - t1)

    with torch.inference_mode():
        enc = _embed_tok(["warmup query", "warmup document"], padding=True, truncation=True, max_length=64, return_tensors="pt").to(DEVICE)
        _ = _embed_model(**enc).last_hidden_state[:, 0]
        renc = _rerank_tok([["warmup query", "warmup document"]], padding=True, truncation=True, max_length=64, return_tensors="pt").to(DEVICE)
        _ = _rerank_model(**renc).logits
    if DEVICE == "cuda":
        torch.cuda.synchronize()
        mem_mb = torch.cuda.memory_allocated() / 1024 / 1024
        log.info("Warmup complete. CUDA allocated=%.1f MiB", mem_mb)


@asynccontextmanager
async def _lifespan(_app: FastAPI) -> AsyncIterator[None]:
    """Load models once on server startup."""
    _load_models()
    yield


app = FastAPI(title="Colab GPU BGE-M3 + Reranker Server", lifespan=_lifespan)


class EmbedRequest(BaseModel):
    """OpenAI-compatible embedding request payload."""

    input: str | list[str]
    model: str = EMBED_MODEL_ID
    encoding_format: str | None = None
    dimensions: int | None = None
    normalize: bool = True


class RerankRequest(BaseModel):
    """Cohere/Jina/vLLM-compatible rerank request payload."""

    model: str = RERANK_MODEL_ID
    query: str
    documents: list[str] = Field(default_factory=list)
    texts: list[str] | None = None
    top_n: int | None = None
    max_length: int | None = None
    return_documents: bool = False
    # Jina/Cohere rerank APIs return probabilities in [0, 1]; raw negative logits cause FastGPT/RAGFlow to drop candidates.
    normalize: bool = True


@app.get("/health")
@app.get("/v1/health")
def health() -> dict[str, Any]:
    """Report server readiness, device precision, and CUDA memory allocation."""
    mem_mb = round(torch.cuda.memory_allocated() / 1024 / 1024, 1) if DEVICE == "cuda" else 0.0
    max_mem_mb = round(torch.cuda.max_memory_allocated() / 1024 / 1024, 1) if DEVICE == "cuda" else 0.0
    return {
        "status": "ok",
        "device": DEVICE,
        "dtype": str(DTYPE),
        "embed_model": EMBED_MODEL_ID,
        "rerank_model": RERANK_MODEL_ID,
        "cuda_alloc_mb": mem_mb,
        "cuda_peak_mb": max_mem_mb,
    }


@app.get("/v1/models")
def list_models() -> dict[str, Any]:
    """List served embedding and reranker model identifiers."""
    now = int(time.time())
    return {
        "object": "list",
        "data": [
            {"id": EMBED_MODEL_ID, "object": "model", "created": now, "owned_by": "BAAI"},
            {"id": RERANK_MODEL_ID, "object": "model", "created": now, "owned_by": "BAAI"},
        ],
    }


@app.post("/v1/embeddings")
def embeddings(req: EmbedRequest) -> dict[str, Any]:
    """Encode input strings into L2-normalized dense vectors with length-sorted batching."""
    texts = [req.input] if isinstance(req.input, str) else list(req.input)
    if not texts:
        return {"object": "list", "data": [], "model": req.model, "usage": {"prompt_tokens": 0, "total_tokens": 0}}
    texts = [t if isinstance(t, str) else str(t) for t in texts]

    order = sorted(range(len(texts)), key=lambda i: len(texts[i]))
    results: list[list[float] | None] = [None] * len(texts)
    total_tokens = 0

    with _embed_lock, torch.inference_mode():
        i = 0
        while i < len(order):
            probe_len = len(texts[order[min(i + EMBED_BATCH_SIZE - 1, len(order) - 1)]])
            bs = EMBED_BATCH_SIZE if probe_len < 1500 else (8 if probe_len < 4000 else 2)
            batch_idx = order[i : i + bs]
            batch_texts = [texts[k] for k in batch_idx]
            enc = _embed_tok(
                batch_texts,
                padding=True,
                truncation=True,
                max_length=EMBED_MAX_LENGTH,
                return_tensors="pt",
            ).to(DEVICE)
            total_tokens += int(enc["attention_mask"].sum().item())
            out = _embed_model(**enc)
            vecs = out.last_hidden_state[:, 0].float()
            if req.normalize:
                vecs = torch.nn.functional.normalize(vecs, p=2, dim=1)
            if req.dimensions is not None and 0 < req.dimensions < vecs.shape[1]:
                vecs = vecs[:, : req.dimensions]
                if req.normalize:
                    vecs = torch.nn.functional.normalize(vecs, p=2, dim=1)
            vecs_list = vecs.cpu().tolist()
            for idx, vec in zip(batch_idx, vecs_list, strict=True):
                results[idx] = vec
            i += bs

    data = [{"object": "embedding", "index": idx, "embedding": vec} for idx, vec in enumerate(results)]
    return {
        "object": "list",
        "data": data,
        "model": req.model or EMBED_MODEL_ID,
        "usage": {"prompt_tokens": total_tokens, "total_tokens": total_tokens},
    }


def _run_rerank(req: RerankRequest) -> dict[str, Any]:
    """Score query-document pairs with length-sorted batching and truncation tracking."""
    docs = list(req.documents) if req.documents else list(req.texts or [])
    if not docs:
        return {"model": req.model or RERANK_MODEL_ID, "results": [], "meta": {"billed_units": {"search_units": 0}}}

    max_len = min(max(64, req.max_length or RERANK_MAX_LENGTH), 8192)
    order = sorted(range(len(docs)), key=lambda i: len(docs[i]))
    raw_scores: list[float] = [0.0] * len(docs)
    truncated_flags: list[bool] = [False] * len(docs)

    with _rerank_lock, torch.inference_mode():
        i = 0
        while i < len(order):
            probe_len = len(docs[order[min(i + RERANK_BATCH_SIZE - 1, len(order) - 1)]])
            bs = RERANK_BATCH_SIZE if probe_len < 1500 else (8 if probe_len < 4000 else 4)
            batch_idx = order[i : i + bs]
            pairs = [[req.query, docs[k]] for k in batch_idx]
            enc = _rerank_tok(
                pairs,
                padding=True,
                truncation=True,
                max_length=max_len,
                return_tensors="pt",
            ).to(DEVICE)
            seq_len = enc["input_ids"].shape[1]
            attn_sums = enc["attention_mask"].sum(dim=1).tolist()
            enc_out = _rerank_model(**enc)
            logits = enc_out.logits.squeeze(-1).float()
            if logits.ndim == 0:
                logits = logits.unsqueeze(0)
            vals = torch.sigmoid(logits).cpu().tolist() if req.normalize else logits.cpu().tolist()
            for idx, val, alen in zip(batch_idx, vals, attn_sums, strict=True):
                raw_scores[idx] = float(val)
                if seq_len >= max_len and alen >= max_len:
                    truncated_flags[idx] = True
            i += bs

    items = [
        {
            "index": idx,
            "relevance_score": raw_scores[idx],
            "score": raw_scores[idx],
            "truncated": truncated_flags[idx],
            **({"document": {"text": docs[idx]}} if req.return_documents else {}),
        }
        for idx in range(len(docs))
    ]
    items.sort(key=lambda x: x["relevance_score"], reverse=True)
    if req.top_n is not None and req.top_n > 0:
        items = items[: req.top_n]
    return {
        "model": req.model or RERANK_MODEL_ID,
        "results": items,
        "data": items,
        "truncated_count": sum(truncated_flags),
    }


@app.post("/v1/rerank")
@app.post("/rerank")
def rerank(req: RerankRequest) -> dict[str, Any]:
    """Handle Jina/Cohere/RAGFlow/FastGPT-compatible reranking requests."""
    if not req.query:
        raise HTTPException(status_code=400, detail="query is required")
    return _run_rerank(req)


@app.post("/v1/score")
def tei_score(payload: dict[str, Any]) -> list[float]:
    """Handle TEI-style /v1/score requests returning normalized probabilities in input order."""
    query = str(payload.get("query", ""))
    texts = payload.get("texts", [])
    if not isinstance(texts, list):
        raise HTTPException(status_code=400, detail="texts must be list")
    res = _run_rerank(RerankRequest(query=query, documents=[str(t) for t in texts], normalize=True))
    score_by_idx = {it["index"]: it["relevance_score"] for it in res["results"]}
    return [score_by_idx.get(i, 0.0) for i in range(len(texts))]
