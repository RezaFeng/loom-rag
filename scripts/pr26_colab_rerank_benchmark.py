# -*- coding: utf-8 -*-
"""PR26 Colab GPU 长上下文精排与真实切块对比评测脚本。

在 Google Colab（T4 / L4 / A100）上可直接复制以下 4 行运行：

    !git clone <your-repo-url> loom-rag && cd loom-rag && git checkout fix/pr26-tier1-tests-rerank-chunker
    !pip -q install torch transformers sentence-transformers datasets huggingface_hub accelerate numpy
    !python scripts/pr26_colab_rerank_benchmark.py --datasets cmrc2018,multihop_rag,lecardv2 \
        --chunk-modes full,chunked --output-json /content/pr26_colab_results.json

本地零网络 CPU 冒烟验证（不修改 pyproject.toml / uv.lock）：

    uv run python scripts/pr26_colab_rerank_benchmark.py --smoke --output-json /tmp/pr26_smoke.json
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import statistics
import sys
import time
import uuid
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np

_REPO_ROOT = Path(__file__).resolve().parent.parent
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from app.documents.chunker import chunk_unified_dom  # noqa: E402
from app.pipelines.contracts import ChunkRecord, DOMNode, RecallHit, UnifiedDOM  # noqa: E402
from app.retrieval.fusion_dpp import fuse_adaptive_dbsf  # noqa: E402
from app.retrieval.rerank_multihop import _build_rerank_document_text  # noqa: E402
from app.utils.sparse_encoder import encode_document_sparse_terms, encode_query_sparse_terms  # noqa: E402

_LECARD_REV = "566865fc50a5"
_MULTIHOP_REV = "71ac0d0bd1f951d2d6b70311f7d2ae404e1ffa82"
_ZH_EMBED_MODEL = "BAAI/bge-small-zh-v1.5"
_EN_EMBED_MODEL = "BAAI/bge-small-en-v1.5"
_DEFAULT_GPU_RERANKERS = "bge-base-512,bge-v2-m3-1024,bge-v2-m3-2048,qwen3-0.6b-2048"
_STRATEGIES = ("hybrid_only", "pure_rerank", "blend_70_30", "blend_50_50", "truncation_guard")
_QWEN_PREFIX = (
    "<|im_start|>system\n"
    "Judge whether the Document meets the requirements based on the Query and the Instruct provided. "
    'Note that the answer can only be "yes" or "no".<|im_end|>\n'
    "<|im_start|>user\n"
)
_QWEN_SUFFIX = "<|im_end|>\n<|im_start|>assistant\n<think>\n\n</think>\n\n"
_QWEN_INSTRUCT = "Given a web search query, retrieve relevant passages that answer the query"


@dataclass(frozen=True, slots=True)
class BenchDoc:
    """评测语料单文档记录。"""

    doc_id: str
    title: str
    text: str


@dataclass(frozen=True, slots=True)
class BenchQuery:
    """评测查询与官方真值相关度。"""

    query_id: str
    text: str
    qrels: dict[str, float]


@dataclass(frozen=True, slots=True)
class RerankerSpec:
    """精排模型评测规格。"""

    key: str
    repo_id: str
    max_length: int
    kind: str  # "seq_cls" | "qwen_lm" | "mock"
    batch_size: int


_RERANKER_SPECS: dict[str, RerankerSpec] = {
    "bge-base-512": RerankerSpec(
        key="bge-base-512",
        repo_id="BAAI/bge-reranker-base",
        max_length=512,
        kind="seq_cls",
        batch_size=32,
    ),
    "bge-v2-m3-1024": RerankerSpec(
        key="bge-v2-m3-1024",
        repo_id="BAAI/bge-reranker-v2-m3",
        max_length=1024,
        kind="seq_cls",
        batch_size=16,
    ),
    "bge-v2-m3-2048": RerankerSpec(
        key="bge-v2-m3-2048",
        repo_id="BAAI/bge-reranker-v2-m3",
        max_length=2048,
        kind="seq_cls",
        batch_size=8,
    ),
    "qwen3-0.6b-2048": RerankerSpec(
        key="qwen3-0.6b-2048",
        repo_id="Qwen/Qwen3-Reranker-0.6B",
        max_length=2048,
        kind="qwen_lm",
        batch_size=8,
    ),
    "local-smoke": RerankerSpec(
        key="local-smoke",
        repo_id="local-deterministic-smoke",
        max_length=256,
        kind="mock",
        batch_size=16,
    ),
}


@dataclass(slots=True)
class RerankOutput:
    """单题精排输出与截断统计。"""

    scores: list[float]
    truncated_flags: list[bool]
    latency_ms: float


def _pct(vals: Sequence[float], p: float) -> float:
    if not vals:
        return 0.0
    ordered = sorted(vals)
    idx = min(len(ordered) - 1, max(0, round((len(ordered) - 1) * p)))
    return round(float(ordered[idx]), 2)


def _compute_metrics(ranked_doc_ids: Sequence[str], qrels: Mapping[str, float], k: int = 10) -> tuple[float, float, float]:
    positives = {doc_id: float(rel) for doc_id, rel in qrels.items() if float(rel) > 0.0}
    if not positives:
        return 0.0, 0.0, 0.0
    top = list(ranked_doc_ids[:k])
    dcg = 0.0
    mrr = 0.0
    hits = 0
    for rank_idx, doc_id in enumerate(top, start=1):
        rel = positives.get(doc_id, 0.0)
        if rel > 0.0:
            dcg += (2.0**rel - 1.0) / math.log2(rank_idx + 1.0)
            if mrr == 0.0:
                mrr = 1.0 / rank_idx
            hits += 1
    ideal_rels = sorted(positives.values(), reverse=True)[:k]
    idcg = sum((2.0**rel - 1.0) / math.log2(idx + 1.0) for idx, rel in enumerate(ideal_rels, start=1))
    ndcg = dcg / idcg if idcg > 0.0 else 0.0
    recall = hits / len(positives)
    return ndcg, mrr, recall


def _minmax(values: Sequence[float]) -> list[float]:
    if not values:
        return []
    lo = min(values)
    hi = max(values)
    span = hi - lo
    if span <= 1e-9:
        return [0.5 for _ in values]
    return [(val - lo) / span for val in values]


def _maxp_doc_ranking(chunks: Sequence[ChunkRecord], scores: Sequence[float]) -> list[str]:
    best_by_doc: dict[str, tuple[float, int]] = {}
    for idx, (chunk, score) in enumerate(zip(chunks, scores, strict=True)):
        prev = best_by_doc.get(chunk.doc_uid)
        if prev is None or score > prev[0]:
            best_by_doc[chunk.doc_uid] = (float(score), -idx)
    ordered = sorted(best_by_doc.items(), key=lambda item: (-item[1][0], -item[1][1], item[0]))
    return [doc_id for doc_id, _ in ordered]


def _apply_strategy(
    strategy: str,
    *,
    hybrid_scores: Sequence[float],
    rerank_scores: Sequence[float],
    truncated_flags: Sequence[bool],
) -> list[float]:
    if strategy == "hybrid_only":
        return list(hybrid_scores)
    if strategy == "pure_rerank":
        return list(rerank_scores)

    h_norm = _minmax(hybrid_scores)
    r_norm = _minmax(rerank_scores)
    if strategy == "blend_70_30":
        return [0.7 * r + 0.3 * h for r, h in zip(r_norm, h_norm, strict=True)]
    if strategy == "blend_50_50":
        return [0.5 * r + 0.5 * h for r, h in zip(r_norm, h_norm, strict=True)]
    if strategy == "truncation_guard":
        variance = statistics.pvariance(rerank_scores) if len(rerank_scores) >= 2 else 0.0
        has_trunc = any(truncated_flags)
        w_rerank = 0.5 if (has_trunc or variance < 1e-4) else 0.8
        w_hybrid = 1.0 - w_rerank
        return [w_rerank * r + w_hybrid * h for r, h in zip(r_norm, h_norm, strict=True)]
    raise ValueError(f"不支持的排序策略: {strategy}")


def _build_smoke_dataset() -> tuple[list[BenchDoc], list[BenchQuery]]:
    docs = [
        BenchDoc(
            doc_id="smoke-zh-1",
            title="备份与容灾规范",
            text=(
                "核心账务数据库必须每小时执行一次增量快照，并每日执行异地全量备份。"
                "RPO 目标不超过十五分钟，RTO 目标不超过三十分钟。"
                "每季度应组织一次完整容灾演练，保留审计报告三年以上。"
            ),
        ),
        BenchDoc(
            doc_id="smoke-zh-2",
            title="访问控制制度",
            text=(
                "所有生产接口必须开启双向 TLS 认证并遵循最小权限原则。"
                "高危运维操作需要双人复核，令牌有效期不得超过二十四小时。"
                "离职人员权限须在两小时内彻底回收并留存变更记录。"
            ),
        ),
        BenchDoc(
            doc_id="smoke-en-1",
            title="Distributed Consensus Note",
            text=(
                "Raft leader election uses randomized timeouts between 150ms and 300ms to prevent split votes. "
                "Log entries are committed only after replication to a strict majority quorum. "
                "Snapshots compact old entries while keeping cluster membership consistent."
            )
            * 5,
        ),
        BenchDoc(
            doc_id="smoke-en-2",
            title="Reranking Latency Report",
            text=(
                "Dr. Smith tested bge-reranker-v2-m3 with max_length 1024 and 2048 on legal documents. "
                "Chunking long passages into 500 to 800 characters eliminated severe truncation losses. "
                "Deduplicating document titles saved input tokens before scoring."
            ),
        ),
    ]
    queries = [
        BenchQuery(query_id="sq-1", text="核心账务数据库 RPO RTO 容灾备份周期", qrels={"smoke-zh-1": 1.0}),
        BenchQuery(query_id="sq-2", text="生产接口双向 TLS 认证与最小权限", qrels={"smoke-zh-2": 1.0}),
        BenchQuery(query_id="sq-3", text="Raft leader election majority quorum timeout", qrels={"smoke-en-1": 1.0}),
    ]
    return docs, queries


def _load_lecardv2(hf_cache: str | None) -> tuple[list[BenchDoc], list[BenchQuery]]:
    from datasets import load_dataset

    corpus_ds = load_dataset("mteb/LeCaRDv2", "corpus", split="corpus", revision=_LECARD_REV, cache_dir=hf_cache)
    queries_ds = load_dataset("mteb/LeCaRDv2", "queries", split="queries", revision=_LECARD_REV, cache_dir=hf_cache)
    qrels_ds = load_dataset("mteb/LeCaRDv2", "default", split="test", revision=_LECARD_REV, cache_dir=hf_cache)
    docs = [BenchDoc(doc_id=str(row["_id"]), title=str(row.get("title") or ""), text=str(row.get("text") or "")) for row in corpus_ds]
    qrels_by_q: dict[str, dict[str, float]] = {}
    for row in qrels_ds:
        qrels_by_q.setdefault(str(row["query-id"]), {})[str(row["corpus-id"])] = float(row["score"])
    queries = [
        BenchQuery(query_id=str(row["_id"]), text=str(row["text"]), qrels=qrels_by_q[str(row["_id"])]) for row in queries_ds if qrels_by_q.get(str(row["_id"]))
    ]
    return docs, queries


def _load_cmrc2018_dev(hf_cache: str | None) -> tuple[list[BenchDoc], list[BenchQuery]]:
    from datasets import load_dataset

    val_ds = load_dataset("hfl/cmrc2018", split="validation", cache_dir=hf_cache)
    ctx_to_doc_id: dict[str, str] = {}
    docs: list[BenchDoc] = []
    queries: list[BenchQuery] = []
    for row in val_ds:
        ctx = str(row["context"])
        doc_id = ctx_to_doc_id.get(ctx)
        if doc_id is None:
            doc_id = f"cmrc-{len(docs)}"
            ctx_to_doc_id[ctx] = doc_id
            docs.append(BenchDoc(doc_id=doc_id, title="", text=ctx))
        queries.append(BenchQuery(query_id=str(row["id"]), text=str(row["question"]), qrels={doc_id: 1.0}))
    return docs, queries


def _load_multihop_rag(hf_cache: str | None) -> tuple[list[BenchDoc], list[BenchQuery]]:
    from datasets import load_dataset

    corpus_ds = load_dataset("yixuantt/MultiHopRAG", "corpus", split="train", revision=_MULTIHOP_REV, cache_dir=hf_cache)
    qa_ds = load_dataset("yixuantt/MultiHopRAG", "MultiHopRAG", split="train", revision=_MULTIHOP_REV, cache_dir=hf_cache)
    url_to_doc_id: dict[str, str] = {}
    docs: list[BenchDoc] = []
    for idx, row in enumerate(corpus_ds):
        url = str(row.get("url") or f"mh-{idx}")
        doc_id = f"mh-{idx}"
        url_to_doc_id[url] = doc_id
        docs.append(BenchDoc(doc_id=doc_id, title=str(row.get("title") or ""), text=str(row.get("body") or "")))
    queries: list[BenchQuery] = []
    for idx, row in enumerate(qa_ds):
        qrels: dict[str, float] = {}
        for ev in row.get("evidence_list") or []:
            ev_url = str(ev.get("url") or "")
            if ev_url in url_to_doc_id:
                qrels[url_to_doc_id[ev_url]] = 1.0
        if qrels:
            queries.append(BenchQuery(query_id=f"q-{idx}", text=str(row["query"]), qrels=qrels))
    return docs, queries


def _load_dataset_by_name(name: str, *, hf_cache: str | None, max_queries: int) -> tuple[list[BenchDoc], list[BenchQuery], str]:
    if name == "smoke":
        docs, queries = _build_smoke_dataset()
        lang = "zh"
    elif name == "cmrc2018":
        docs, queries = _load_cmrc2018_dev(hf_cache)
        lang = "zh"
    elif name == "lecardv2":
        docs, queries = _load_lecardv2(hf_cache)
        lang = "zh"
    elif name == "multihop_rag":
        docs, queries = _load_multihop_rag(hf_cache)
        lang = "en"
    else:
        raise ValueError(f"不支持的数据集: {name}")
    if max_queries > 0:
        queries = queries[:max_queries]
    return docs, queries, lang


def _build_chunks_for_mode(docs: Sequence[BenchDoc], mode: str, *, chunk_size_tokens: int) -> list[ChunkRecord]:
    chunks: list[ChunkRecord] = []
    if mode == "full":
        for idx, doc in enumerate(docs):
            body = doc.text[:2000]
            prefix = doc.title.strip()
            chunk_text = f"{prefix}\n{body}" if prefix else body
            chunks.append(
                ChunkRecord(
                    chunk_uid=str(uuid.uuid5(uuid.NAMESPACE_URL, f"full:{doc.doc_id}")),
                    tenant_id="bench",
                    kb_id="bench",
                    doc_uid=doc.doc_id,
                    doc_version=1,
                    build_uid="pr26-full",
                    chunk_index=idx,
                    node_id=f"n-{idx}",
                    parent_node_id=None,
                    doc_title=doc.title,
                    heading_path=doc.title,
                    chunk_text=chunk_text,
                    raw_text=body,
                    page_start=1,
                    std_code=None,
                    doc_year=None,
                    tag_facets=[],
                    prov_boxes=[],
                    token_count=max(1, len(chunk_text) // 2),
                ),
            )
        return chunks

    if mode == "chunked":
        for doc in docs:
            nodes: list[DOMNode] = []
            if doc.title.strip():
                nodes.append(
                    DOMNode(
                        node_id=f"{doc.doc_id}-h0",
                        parent_id=None,
                        kind="heading",
                        title=doc.title.strip(),
                        text=doc.title.strip(),
                        level=1,
                        page_no=1,
                        bbox=[0, 0, 1000, 100],
                    ),
                )
            paragraphs = [seg.strip() for seg in doc.text.split("\n") if seg.strip()] or [doc.text.strip()]
            parent_id = f"{doc.doc_id}-h0" if doc.title.strip() else None
            for p_idx, para in enumerate(paragraphs):
                nodes.append(
                    DOMNode(
                        node_id=f"{doc.doc_id}-p{p_idx}",
                        parent_id=parent_id,
                        kind="paragraph",
                        title="",
                        text=para,
                        level=1,
                        page_no=1,
                        bbox=[0, 100, 1000, 900],
                    ),
                )
            dom = UnifiedDOM(
                doc_title=doc.title,
                std_series_key=None,
                std_year=None,
                is_draft=False,
                root_nodes=nodes,
            )
            doc_chunks = chunk_unified_dom(
                dom,
                tenant_id="bench",
                kb_id="bench",
                doc_uid=doc.doc_id,
                doc_version=1,
                build_uid="pr26-chunked",
                target_tokens=chunk_size_tokens,
            )
            chunks.extend(doc_chunks)
        return chunks

    raise ValueError(f"不支持的切块模式: {mode}")


def _hash_embed_texts(texts: Sequence[str], dim: int = 256) -> np.ndarray:
    mat = np.zeros((len(texts), dim), dtype=np.float32)
    for row_idx, text in enumerate(texts):
        lowered = text.lower()
        grams = [lowered[i : i + 3] for i in range(max(1, len(lowered) - 2))]
        if not grams:
            grams = [lowered]
        for gram in grams:
            digest = hashlib.blake2b(gram.encode("utf-8"), digest_size=4).digest()
            slot = int.from_bytes(digest, "little") % dim
            mat[row_idx, slot] += 1.0
        norm = float(np.linalg.norm(mat[row_idx]))
        if norm > 0.0:
            mat[row_idx] /= norm
    return mat


def _build_dense_encoder(lang: str, *, smoke: bool, cache_dir: str | None) -> Callable[[Sequence[str]], np.ndarray]:
    if smoke:
        return lambda texts: _hash_embed_texts(texts, dim=256)

    import torch
    from sentence_transformers import SentenceTransformer

    model_name = _ZH_EMBED_MODEL if lang == "zh" else _EN_EMBED_MODEL
    device = "cuda" if torch.cuda.is_available() else "cpu"
    model = SentenceTransformer(model_name, device=device, cache_folder=cache_dir)

    def _encode(texts: Sequence[str]) -> np.ndarray:
        arr = model.encode(
            list(texts),
            batch_size=128 if device == "cuda" else 32,
            normalize_embeddings=True,
            show_progress_bar=False,
        )
        return np.asarray(arr, dtype=np.float32)

    return _encode


def _sparse_dot(q_vec: Mapping[int, float], d_vec: Mapping[int, float]) -> float:
    if len(q_vec) > len(d_vec):
        q_vec, d_vec = d_vec, q_vec
    return float(sum(weight * d_vec.get(dim_id, 0.0) for dim_id, weight in q_vec.items()))


def _hybrid_recall_candidates(
    chunks: Sequence[ChunkRecord],
    queries: Sequence[BenchQuery],
    *,
    lang: str,
    smoke: bool,
    recall_k: int,
    hf_cache: str | None,
) -> list[list[RecallHit]]:
    chunk_texts = [_build_rerank_document_text(chunk) for chunk in chunks]
    sparse_docs = [
        encode_document_sparse_terms(
            chunk.raw_text or chunk.chunk_text,
            doc_title=chunk.doc_title,
            heading_path=chunk.heading_path,
        )
        for chunk in chunks
    ]
    dense_encode = _build_dense_encoder(lang, smoke=smoke, cache_dir=hf_cache)
    doc_embs = dense_encode(chunk_texts)
    query_embs = dense_encode([q.text for q in queries])

    all_candidates: list[list[RecallHit]] = []
    for q_idx, query in enumerate(queries):
        q_emb = query_embs[q_idx]
        dense_scores = doc_embs @ q_emb
        top_dense_idx = np.argsort(-dense_scores)[:recall_k]
        dense_hits = [
            RecallHit(
                chunk=chunks[int(idx)],
                score=float(dense_scores[int(idx)]),
                channel="dense",
                rank=rank_pos,
            )
            for rank_pos, idx in enumerate(top_dense_idx, start=1)
        ]

        q_sparse = encode_query_sparse_terms(query.text)
        sparse_scored: list[tuple[float, int]] = []
        for c_idx, d_sparse in enumerate(sparse_docs):
            sc = _sparse_dot(q_sparse, d_sparse)
            if sc > 0.0:
                sparse_scored.append((sc, c_idx))
        sparse_scored.sort(key=lambda item: (-item[0], item[1]))
        sparse_hits = [
            RecallHit(
                chunk=chunks[c_idx],
                score=score,
                channel="bm25",
                rank=rank_pos,
            )
            for rank_pos, (score, c_idx) in enumerate(sparse_scored[:recall_k], start=1)
        ]

        fused, _ = fuse_adaptive_dbsf([sparse_hits, dense_hits])
        all_candidates.append(fused[:recall_k])
    return all_candidates


def _build_mock_reranker(max_length: int) -> tuple[Callable[[str, Sequence[str]], RerankOutput], Callable[[], float]]:
    def _score(query: str, docs: Sequence[str]) -> RerankOutput:
        t0 = time.perf_counter()
        q_terms = set(query.lower().split()) | {query[i : i + 2].lower() for i in range(max(0, len(query) - 1))}
        scores: list[float] = []
        truncated: list[bool] = []
        for doc in docs:
            d_terms = set(doc.lower().split()) | {doc[i : i + 2].lower() for i in range(max(0, len(doc) - 1))}
            overlap = len(q_terms & d_terms) / max(1, len(q_terms))
            scores.append(round(float(overlap), 6))
            truncated.append(len(doc) > max_length * 2)
        elapsed = (time.perf_counter() - t0) * 1000.0
        return RerankOutput(scores=scores, truncated_flags=truncated, latency_ms=elapsed)

    return _score, lambda: 0.0


def _load_reranker(spec: RerankerSpec, *, cache_dir: str | None) -> tuple[Callable[[str, Sequence[str]], RerankOutput], Callable[[], float]]:
    if spec.kind == "mock":
        return _build_mock_reranker(spec.max_length)

    import torch
    from transformers import AutoModelForCausalLM, AutoModelForSequenceClassification, AutoTokenizer

    has_cuda = torch.cuda.is_available()
    device = "cuda" if has_cuda else "cpu"
    dtype = torch.float16 if has_cuda else torch.float32
    if has_cuda:
        torch.cuda.reset_peak_memory_stats()

    def _peak_vram_mb() -> float:
        if not has_cuda:
            return 0.0
        return round(float(torch.cuda.max_memory_allocated()) / (1024.0 * 1024.0), 1)

    if spec.kind == "seq_cls":
        tokenizer = AutoTokenizer.from_pretrained(spec.repo_id, cache_dir=cache_dir)
        model = AutoModelForSequenceClassification.from_pretrained(
            spec.repo_id,
            cache_dir=cache_dir,
            torch_dtype=dtype,
        ).to(device)
        model.eval()

        def _score_seq(query: str, docs: Sequence[str]) -> RerankOutput:
            if not docs:
                return RerankOutput(scores=[], truncated_flags=[], latency_ms=0.0)
            t0 = time.perf_counter()
            scores: list[float] = []
            truncated: list[bool] = []
            for start in range(0, len(docs), spec.batch_size):
                batch_docs = list(docs[start : start + spec.batch_size])
                pairs_q = [query] * len(batch_docs)
                raw_lens = tokenizer(
                    pairs_q,
                    batch_docs,
                    truncation=False,
                    padding=False,
                    add_special_tokens=True,
                )["input_ids"]
                truncated.extend(len(ids) > spec.max_length for ids in raw_lens)
                encoded = tokenizer(
                    pairs_q,
                    batch_docs,
                    padding=True,
                    truncation=True,
                    max_length=spec.max_length,
                    return_tensors="pt",
                ).to(device)
                with torch.no_grad():
                    logits = model(**encoded).logits
                    vals = logits.squeeze(-1).float().cpu().tolist() if logits.ndim == 2 and logits.shape[-1] == 1 else logits[:, -1].float().cpu().tolist()
                scores.extend(float(v) for v in vals)
            if has_cuda:
                torch.cuda.synchronize()
            return RerankOutput(scores=scores, truncated_flags=truncated, latency_ms=(time.perf_counter() - t0) * 1000.0)

        return _score_seq, _peak_vram_mb

    if spec.kind == "qwen_lm":
        tokenizer = AutoTokenizer.from_pretrained(spec.repo_id, padding_side="left", cache_dir=cache_dir)
        model = AutoModelForCausalLM.from_pretrained(
            spec.repo_id,
            cache_dir=cache_dir,
            torch_dtype=dtype,
        ).to(device)
        model.eval()
        token_false_id = tokenizer.convert_tokens_to_ids("no")
        token_true_id = tokenizer.convert_tokens_to_ids("yes")
        prefix_ids = tokenizer.encode(_QWEN_PREFIX, add_special_tokens=False)
        suffix_ids = tokenizer.encode(_QWEN_SUFFIX, add_special_tokens=False)
        body_budget = max(64, spec.max_length - len(prefix_ids) - len(suffix_ids))

        def _score_qwen(query: str, docs: Sequence[str]) -> RerankOutput:
            if not docs:
                return RerankOutput(scores=[], truncated_flags=[], latency_ms=0.0)
            t0 = time.perf_counter()
            scores: list[float] = []
            truncated: list[bool] = []
            for start in range(0, len(docs), spec.batch_size):
                prompts = [f"<Instruct>: {_QWEN_INSTRUCT}\n<Query>: {query}\n<Document>: {doc}" for doc in docs[start : start + spec.batch_size]]
                raw_batch = tokenizer(prompts, padding=False, truncation=False, add_special_tokens=False)["input_ids"]
                truncated.extend(len(ids) > body_budget for ids in raw_batch)
                full_ids = [prefix_ids + ids[:body_budget] + suffix_ids for ids in raw_batch]
                max_len = max(len(ids) for ids in full_ids)
                pad_id = tokenizer.pad_token_id if tokenizer.pad_token_id is not None else tokenizer.eos_token_id
                padded = [[pad_id] * (max_len - len(ids)) + ids for ids in full_ids]
                masks = [[0] * (max_len - len(ids)) + [1] * len(ids) for ids in full_ids]
                input_ids_t = torch.tensor(padded, dtype=torch.long, device=device)
                attn_t = torch.tensor(masks, dtype=torch.long, device=device)
                with torch.no_grad():
                    logits = model(input_ids=input_ids_t, attention_mask=attn_t).logits[:, -1, :]
                    pair_logits = torch.stack([logits[:, token_false_id], logits[:, token_true_id]], dim=1)
                    probs = torch.softmax(pair_logits.float(), dim=1)[:, 1].cpu().tolist()
                scores.extend(float(p) for p in probs)
            if has_cuda:
                torch.cuda.synchronize()
            return RerankOutput(scores=scores, truncated_flags=truncated, latency_ms=(time.perf_counter() - t0) * 1000.0)

        return _score_qwen, _peak_vram_mb

    raise ValueError(f"未知精排模型类型: {spec.kind}")


def _release_gpu_cache() -> None:
    try:
        import torch

        if torch.cuda.is_available():
            torch.cuda.empty_cache()
    except ImportError:
        return


def _evaluate_reranker_on_candidates(
    *,
    dataset: str,
    chunk_mode: str,
    spec: RerankerSpec,
    queries: Sequence[BenchQuery],
    candidates_per_query: Sequence[Sequence[RecallHit]],
    score_fn: Callable[[str, Sequence[str]], RerankOutput],
    peak_vram_fn: Callable[[], float],
) -> list[dict[str, Any]]:
    per_strategy: dict[str, list[tuple[float, float, float, float]]] = {s: [] for s in _STRATEGIES}
    latencies: list[float] = []
    total_pairs = 0
    truncated_pairs = 0

    for query, cand_hits in zip(queries, candidates_per_query, strict=True):
        if not cand_hits:
            for s in _STRATEGIES:
                per_strategy[s].append((0.0, 0.0, 0.0, 0.0))
            continue
        chunks = [h.chunk for h in cand_hits]
        hybrid_scores = [float(h.score) for h in cand_hits]
        doc_texts = [_build_rerank_document_text(chunk) for chunk in chunks]
        out = score_fn(query.text, doc_texts)
        latencies.append(out.latency_ms)
        total_pairs += len(doc_texts)
        truncated_pairs += sum(1 for flag in out.truncated_flags if flag)

        recall40_docs = _maxp_doc_ranking(chunks, hybrid_scores)
        _, _, rec40 = _compute_metrics(recall40_docs, query.qrels, k=40)

        for strategy in _STRATEGIES:
            comb = _apply_strategy(
                strategy,
                hybrid_scores=hybrid_scores,
                rerank_scores=out.scores,
                truncated_flags=out.truncated_flags,
            )
            ranked_docs = _maxp_doc_ranking(chunks, comb)
            ndcg10, mrr10, rec10 = _compute_metrics(ranked_docs, query.qrels, k=10)
            per_strategy[strategy].append((ndcg10, mrr10, rec10, rec40))

    trunc_rate = round(truncated_pairs / max(1, total_pairs), 4)
    p50_ms = _pct(latencies, 0.50)
    p95_ms = _pct(latencies, 0.95)
    peak_vram = peak_vram_fn()
    rows: list[dict[str, Any]] = []
    for strategy in _STRATEGIES:
        vals = per_strategy[strategy]
        n = max(1, len(vals))
        rows.append(
            {
                "dataset": dataset,
                "chunk_mode": chunk_mode,
                "reranker": spec.key,
                "max_length": spec.max_length,
                "strategy": strategy,
                "queries": len(queries),
                "nDCG@10": round(sum(x[0] for x in vals) / n, 4),
                "MRR@10": round(sum(x[1] for x in vals) / n, 4),
                "Recall@10": round(sum(x[2] for x in vals) / n, 4),
                "Recall@40": round(sum(x[3] for x in vals) / n, 4),
                "truncation_rate": trunc_rate if strategy != "hybrid_only" else 0.0,
                "latency_p50_ms": p50_ms if strategy != "hybrid_only" else 0.0,
                "latency_p95_ms": p95_ms if strategy != "hybrid_only" else 0.0,
                "peak_vram_mb": peak_vram if strategy != "hybrid_only" else 0.0,
            },
        )
    return rows


def _format_markdown_table(rows: Sequence[Mapping[str, Any]]) -> str:
    header = (
        "| Dataset | Mode | Reranker | Strategy | nDCG@10 | MRR@10 | Recall@10 | Recall@40 "
        "| Trunc% | P50 ms | P95 ms | VRAM MB |\n"
        "| --- | --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"
    )
    lines = [header]
    lines.extend(
        f"| {row['dataset']} | {row['chunk_mode']} | {row['reranker']} | {row['strategy']} "
        f"| {row['nDCG@10']:.4f} | {row['MRR@10']:.4f} | {row['Recall@10']:.4f} | {row['Recall@40']:.4f} "
        f"| {row['truncation_rate'] * 100:.1f}% | {row['latency_p50_ms']:.1f} | {row['latency_p95_ms']:.1f} "
        f"| {row['peak_vram_mb']:.1f} |"
        for row in rows
    )
    return "\n".join(lines)


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="PR26 Colab GPU 长上下文精排与真实切块对比评测脚本")
    parser.add_argument("--smoke", action="store_true", help="使用内置双语小样本和本地替身精排做离线 CPU 冒烟测试")
    parser.add_argument("--datasets", default="cmrc2018,multihop_rag,lecardv2", help="逗号分隔评测集名称")
    parser.add_argument("--chunk-modes", default="full,chunked", help="逗号分隔切块模式: full,chunked")
    parser.add_argument("--rerankers", default=_DEFAULT_GPU_RERANKERS, help="逗号分隔精排规格名")
    parser.add_argument("--chunk-size-tokens", type=int, default=300, help="chunked 模式切块预算（约 500–800 字符）")
    parser.add_argument("--recall-k", type=int, default=40, help="双路融合后送入精排的候选切块数")
    parser.add_argument("--max-queries", type=int, default=100, help="每个评测集最多评测题数（0 表示全量）")
    parser.add_argument("--hf-cache", default=None, help="HuggingFace 缓存目录")
    parser.add_argument("--output-json", default=None, help="可选：输出 JSON 结果路径")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    """运行 PR26 长上下文精排与切块对比评测并打印 Markdown 汇总表。"""
    args = _parse_args(argv)
    if args.smoke:
        datasets = ["smoke"]
        chunk_modes = [m.strip() for m in args.chunk_modes.split(",") if m.strip()]
        reranker_keys = ["local-smoke"]
    else:
        datasets = [d.strip() for d in args.datasets.split(",") if d.strip()]
        chunk_modes = [m.strip() for m in args.chunk_modes.split(",") if m.strip()]
        reranker_keys = [r.strip() for r in args.rerankers.split(",") if r.strip()]

    unknown_specs = [key for key in reranker_keys if key not in _RERANKER_SPECS]
    if unknown_specs:
        raise ValueError(f"未知精排规格: {unknown_specs}，可选: {sorted(_RERANKER_SPECS)}")

    all_rows: list[dict[str, Any]] = []
    skipped: list[dict[str, str]] = []

    for ds_name in datasets:
        docs, queries, lang = _load_dataset_by_name(ds_name, hf_cache=args.hf_cache, max_queries=args.max_queries)
        sys.stdout.write(f"\n=== Dataset: {ds_name} (docs={len(docs)}, queries={len(queries)}, lang={lang}) ===\n")
        sys.stdout.flush()
        for mode in chunk_modes:
            chunks = _build_chunks_for_mode(docs, mode, chunk_size_tokens=args.chunk_size_tokens)
            sys.stdout.write(f"  -> mode={mode}, chunks={len(chunks)}, recalling top-{args.recall_k} via DBSF ...\n")
            sys.stdout.flush()
            candidates = _hybrid_recall_candidates(
                chunks,
                queries,
                lang=lang,
                smoke=args.smoke,
                recall_k=args.recall_k,
                hf_cache=args.hf_cache,
            )
            for key in reranker_keys:
                spec = _RERANKER_SPECS[key]
                try:
                    score_fn, peak_vram_fn = _load_reranker(spec, cache_dir=args.hf_cache)
                    rows = _evaluate_reranker_on_candidates(
                        dataset=ds_name,
                        chunk_mode=mode,
                        spec=spec,
                        queries=queries,
                        candidates_per_query=candidates,
                        score_fn=score_fn,
                        peak_vram_fn=peak_vram_fn,
                    )
                    all_rows.extend(rows)
                    sys.stdout.write(
                        f"     done reranker={key} (trunc={rows[1]['truncation_rate'] * 100:.1f}%, p50={rows[1]['latency_p50_ms']:.1f}ms)\n",
                    )
                    sys.stdout.flush()
                except Exception as exc:  # noqa: BLE001
                    msg = f"{type(exc).__name__}: {exc}"
                    sys.stderr.write(f"     [SKIP] reranker={key} failed: {msg}\n")
                    sys.stderr.flush()
                    skipped.append({"dataset": ds_name, "chunk_mode": mode, "reranker": key, "reason": msg})
                finally:
                    _release_gpu_cache()

    table = _format_markdown_table(all_rows)
    sys.stdout.write("\n" + table + "\n\n")
    if skipped:
        sys.stderr.write(f"Skipped runs: {len(skipped)}\n")

    if args.output_json:
        out_path = Path(args.output_json)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(
            json.dumps({"results": all_rows, "skipped": skipped}, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        sys.stdout.write(f"Saved JSON report to {out_path}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
