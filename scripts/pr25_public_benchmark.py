# -*- coding: utf-8 -*-
"""PR25 公开评测集 A/B 对比脚本（真实 Qdrant v1.21.0 + ONNX 编码/精排 + dev@be6592f vs PR25 源码对照）。

使用临时依赖运行（不修改 pyproject.toml / uv.lock）：
    uv run --with datasets --with huggingface_hub --with onnxruntime --with tokenizers \
        python scripts/pr25_public_benchmark.py \
        --dev-wt /tmp/pr25_bench/dev_wt \
        --qdrant-url http://127.0.0.1:16333 \
        --cache-dir /tmp/pr25_bench
"""

from __future__ import annotations

import argparse
import asyncio
import importlib.util
import json
import math
import sys
import tempfile
import time
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from types import ModuleType
from typing import Any

import numpy as np
import onnxruntime as ort
from datasets import load_dataset
from huggingface_hub import hf_hub_download
from qdrant_client import AsyncQdrantClient, models
from tokenizers import Tokenizer

from app.core.config import BaseConfig
from app.documents.decoders import decode_pdf as pr25_decode_pdf
from app.integrations.qdrant import DENSE_VECTOR_NAME, SPARSE_VECTOR_NAME, QdrantHybridVectorStore
from app.integrations.vector_store import VectorCollectionTarget
from app.pipelines.contracts import ChunkRecord, RecallHit
from app.retrieval.fusion_dpp import (
    fuse_adaptive_dbsf as pr25_fuse_dbsf,
)
from app.retrieval.fusion_dpp import (
    fuse_rrf as pr25_fuse_rrf,
)
from app.retrieval.fusion_dpp import (
    rerank_cholesky_dpp as pr25_rerank_dpp,
)
from app.utils.sparse_encoder import (
    encode_document_sparse_terms as pr25_encode_doc_sparse,
)
from app.utils.sparse_encoder import (
    encode_query_sparse_terms as pr25_encode_query_sparse,
)

_LECARD_REV = "566865fc50a5"
_MULTIHOP_REV = "71ac0d0bd1f951d2d6b70311f7d2ae404e1ffa82"
_ZH_BGE_REPO = "Xenova/bge-small-zh-v1.5"
_EN_BGE_REPO = "Xenova/bge-small-en-v1.5"
_RERANK_REPO = "Xenova/bge-reranker-base"


@dataclass(frozen=True, slots=True)
class BenchDoc:
    """评测语料单文档记录。"""

    doc_id: str
    point_id: str
    title: str
    text: str


@dataclass(frozen=True, slots=True)
class BenchQuery:
    """评测查询及官方真值相关度。"""

    query_id: str
    text: str
    qrels: dict[str, float]


def _load_module_from_path(module_name: str, file_path: Path) -> ModuleType:
    spec = importlib.util.spec_from_file_location(module_name, str(file_path))
    if spec is None or spec.loader is None:
        raise RuntimeError(f"无法加载模块: {file_path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module


def _make_chunk(doc: BenchDoc, idx: int) -> ChunkRecord:
    excerpt = doc.text[:2000]
    return ChunkRecord(
        chunk_uid=doc.point_id,
        tenant_id="bench",
        kb_id="bench",
        doc_uid=doc.doc_id,
        doc_version=1,
        build_uid="b1",
        chunk_index=idx,
        node_id=f"n-{idx}",
        parent_node_id=None,
        doc_title=doc.title,
        heading_path=doc.title,
        chunk_text=excerpt,
        raw_text=excerpt,
        page_start=1,
        std_code=None,
        doc_year=None,
        tag_facets=[],
        prov_boxes=[],
        token_count=max(1, len(excerpt) // 2),
    )


class _OnnxEncoder:
    """基于 ONNX Runtime 的轻量 CPU 量化向量编码器。"""

    def __init__(self, repo_id: str, cache_dir: Path, *, max_length: int = 512) -> None:
        model_path = hf_hub_download(repo_id=repo_id, filename="onnx/model_quantized.onnx", cache_dir=str(cache_dir))
        tok_path = hf_hub_download(repo_id=repo_id, filename="tokenizer.json", cache_dir=str(cache_dir))
        self.tokenizer = Tokenizer.from_file(tok_path)
        self.tokenizer.enable_truncation(max_length=max_length)
        self.tokenizer.enable_padding()
        opts = ort.SessionOptions()
        opts.intra_op_num_threads = 4
        self.session = ort.InferenceSession(model_path, opts, providers=["CPUExecutionProvider"])
        self.input_names = {inp.name for inp in self.session.get_inputs()}

    def encode(self, texts: Sequence[str], *, batch_size: int = 32) -> np.ndarray:
        if not texts:
            return np.zeros((0, 0), dtype=np.float32)
        order = sorted(range(len(texts)), key=lambda i: len(texts[i]))
        out: np.ndarray | None = None
        for start in range(0, len(order), batch_size):
            batch_idx = order[start : start + batch_size]
            encoded = self.tokenizer.encode_batch([texts[i] for i in batch_idx])
            feed: dict[str, Any] = {
                "input_ids": np.array([e.ids for e in encoded], dtype=np.int64),
                "attention_mask": np.array([e.attention_mask for e in encoded], dtype=np.int64),
            }
            if "token_type_ids" in self.input_names:
                feed["token_type_ids"] = np.array([e.type_ids for e in encoded], dtype=np.int64)
            outputs = self.session.run(None, feed)
            hidden = outputs[0]
            vecs = hidden[:, 0, :] if hidden.ndim == 3 else hidden
            norms = np.linalg.norm(vecs, axis=1, keepdims=True)
            vecs = vecs / np.maximum(norms, 1e-12)
            if out is None:
                out = np.empty((len(texts), vecs.shape[1]), dtype=np.float32)
            out[batch_idx] = vecs.astype(np.float32)
        if out is None:
            return np.zeros((0, 0), dtype=np.float32)
        return out


class _OnnxReranker:
    """基于 ONNX Runtime 的真实 Cross-Encoder raw-logit 精排器（无 sigmoid 扭曲）。"""

    def __init__(self, repo_id: str, cache_dir: Path, *, max_length: int = 256) -> None:
        model_path = hf_hub_download(repo_id=repo_id, filename="onnx/model_quantized.onnx", cache_dir=str(cache_dir))
        tok_path = hf_hub_download(repo_id=repo_id, filename="tokenizer.json", cache_dir=str(cache_dir))
        self.tokenizer = Tokenizer.from_file(tok_path)
        self.tokenizer.enable_truncation(max_length=max_length)
        self.tokenizer.enable_padding()
        opts = ort.SessionOptions()
        opts.intra_op_num_threads = 4
        self.session = ort.InferenceSession(model_path, opts, providers=["CPUExecutionProvider"])
        self.input_names = {inp.name for inp in self.session.get_inputs()}

    def score_pairs(self, query: str, docs: Sequence[str], *, batch_size: int = 32) -> list[float]:
        if not docs:
            return []
        scores: list[float] = []
        pairs = [(query[:300], doc[:800]) for doc in docs]
        for start in range(0, len(pairs), batch_size):
            batch = pairs[start : start + batch_size]
            encoded = self.tokenizer.encode_batch(batch)
            feed: dict[str, Any] = {
                "input_ids": np.array([e.ids for e in encoded], dtype=np.int64),
                "attention_mask": np.array([e.attention_mask for e in encoded], dtype=np.int64),
            }
            if "token_type_ids" in self.input_names:
                feed["token_type_ids"] = np.array([e.type_ids for e in encoded], dtype=np.int64)
            logits = self.session.run(None, feed)[0]
            if logits.ndim == 2:
                scores.extend(float(val) for val in logits[:, 0])
            else:
                scores.extend(float(val) for val in logits)
        return scores


def _compute_metrics(ranked_doc_ids: Sequence[str], qrels: Mapping[str, float], k: int = 10) -> tuple[float, float, float]:
    """计算单题 (nDCG@k, MRR@k, Recall@k)。"""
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


def _aggregate_metrics(per_query: Sequence[tuple[float, float, float, float]]) -> dict[str, float]:
    n = max(1, len(per_query))
    return {
        "nDCG@10": round(sum(x[0] for x in per_query) / n, 4),
        "MRR@10": round(sum(x[1] for x in per_query) / n, 4),
        "Recall@10": round(sum(x[2] for x in per_query) / n, 4),
        "Recall@40": round(sum(x[3] for x in per_query) / n, 4),
    }


def _load_lecardv2(cache_dir: Path) -> tuple[list[BenchDoc], list[BenchQuery]]:
    hf_cache = str(cache_dir / "hf_cache")
    corpus_ds = load_dataset("mteb/LeCaRDv2", "corpus", split="corpus", revision=_LECARD_REV, cache_dir=hf_cache)
    queries_ds = load_dataset("mteb/LeCaRDv2", "queries", split="queries", revision=_LECARD_REV, cache_dir=hf_cache)
    qrels_ds = load_dataset("mteb/LeCaRDv2", "default", split="test", revision=_LECARD_REV, cache_dir=hf_cache)

    docs = [
        BenchDoc(
            doc_id=str(row["_id"]),
            point_id=str(uuid.uuid5(uuid.NAMESPACE_URL, f"lecard:{row['_id']}")),
            title=str(row.get("title") or ""),
            text=str(row.get("text") or ""),
        )
        for row in corpus_ds
    ]
    qrels_by_q: dict[str, dict[str, float]] = {}
    for row in qrels_ds:
        qrels_by_q.setdefault(str(row["query-id"]), {})[str(row["corpus-id"])] = float(row["score"])

    queries = [
        BenchQuery(
            query_id=str(row["_id"]),
            text=str(row["text"]),
            qrels=qrels_by_q.get(str(row["_id"]), {}),
        )
        for row in queries_ds
        if qrels_by_q.get(str(row["_id"]))
    ]
    return docs, queries


def _load_cmrc2018_dev(cache_dir: Path) -> tuple[list[BenchDoc], list[BenchQuery]]:
    hf_cache = str(cache_dir / "hf_cache")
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
            docs.append(
                BenchDoc(
                    doc_id=doc_id,
                    point_id=str(uuid.uuid5(uuid.NAMESPACE_URL, f"cmrc:{doc_id}")),
                    title="",
                    text=ctx,
                ),
            )
        queries.append(
            BenchQuery(
                query_id=str(row["id"]),
                text=str(row["question"]),
                qrels={doc_id: 1.0},
            ),
        )
    return docs, queries


def _load_multihop_rag(cache_dir: Path) -> tuple[list[BenchDoc], list[BenchQuery]]:
    hf_cache = str(cache_dir / "hf_cache")
    corpus_ds = load_dataset("yixuantt/MultiHopRAG", "corpus", split="train", revision=_MULTIHOP_REV, cache_dir=hf_cache)
    qa_ds = load_dataset("yixuantt/MultiHopRAG", "MultiHopRAG", split="train", revision=_MULTIHOP_REV, cache_dir=hf_cache)
    url_to_doc_id: dict[str, str] = {}
    docs: list[BenchDoc] = []
    for idx, row in enumerate(corpus_ds):
        url = str(row.get("url") or f"mh-{idx}")
        doc_id = f"mh-{idx}"
        url_to_doc_id[url] = doc_id
        docs.append(
            BenchDoc(
                doc_id=doc_id,
                point_id=str(uuid.uuid5(uuid.NAMESPACE_URL, f"mh:{doc_id}")),
                title=str(row.get("title") or ""),
                text=str(row.get("body") or ""),
            ),
        )
    queries: list[BenchQuery] = []
    for idx, row in enumerate(qa_ds):
        ev_list = row.get("evidence_list") or []
        qrels: dict[str, float] = {}
        for ev in ev_list:
            ev_url = str(ev.get("url") or "")
            if ev_url in url_to_doc_id:
                qrels[url_to_doc_id[ev_url]] = 1.0
        if qrels:
            queries.append(BenchQuery(query_id=f"q-{idx}", text=str(row["query"]), qrels=qrels))
    return docs, queries


async def _upsert_collection(
    client: AsyncQdrantClient,
    *,
    collection: str,
    docs: Sequence[BenchDoc],
    dense_vecs: np.ndarray,
    sparse_fn: Any,
    tenant_id: str,
    kb_id: str,
) -> None:
    if await client.collection_exists(collection):
        await client.delete_collection(collection)
    dim = int(dense_vecs.shape[1])
    await client.create_collection(
        collection_name=collection,
        vectors_config={
            DENSE_VECTOR_NAME: models.VectorParams(
                size=dim,
                distance=models.Distance.COSINE,
                on_disk=False,
            ),
        },
        sparse_vectors_config={
            SPARSE_VECTOR_NAME: models.SparseVectorParams(
                modifier=models.Modifier.IDF,
            ),
        },
    )
    batch_size = 128
    for start in range(0, len(docs), batch_size):
        points: list[models.PointStruct] = []
        for offset, doc in enumerate(docs[start : start + batch_size]):
            i = start + offset
            sparse_dict = sparse_fn(doc.text, doc_title=doc.title, heading_path=doc.title, enable_title_pinyin=True)
            s_indices = sorted(sparse_dict.keys())
            s_values = [float(sparse_dict[k]) for k in s_indices]
            vec_payload: dict[str, Any] = {
                DENSE_VECTOR_NAME: dense_vecs[i].tolist(),
                SPARSE_VECTOR_NAME: models.SparseVector(indices=s_indices, values=s_values),
            }
            points.append(
                models.PointStruct(
                    id=doc.point_id,
                    vector=vec_payload,
                    payload={
                        "tenant_id": tenant_id,
                        "kb_id": kb_id,
                        "generation": 1,
                        "doc_uid": doc.doc_id,
                        "doc_version": 1,
                        "build_uid": "b1",
                        "chunk_index": i,
                        "tags": [],
                    },
                ),
            )
        await client.upsert(collection_name=collection, points=points, wait=True)


async def _run_dataset_benchmark(
    *,
    name: str,
    docs: Sequence[BenchDoc],
    queries: Sequence[BenchQuery],
    encoder: _OnnxEncoder,
    query_prefix: str,
    qdrant_url: str,
    cache_dir: Path,
    dev_sparse: ModuleType,
    dev_fusion: ModuleType,
    reranker: _OnnxReranker | None = None,
    rerank_limit: int = 40,
) -> dict[str, Any]:
    t0 = time.perf_counter()
    cache_npz = cache_dir / f"{name}_vecs.npz"
    if cache_npz.exists():
        loaded = np.load(cache_npz)
        doc_vecs = loaded["doc_vecs"]
        q_vecs = loaded["q_vecs"]
        sys.stdout.write(f"[{name}] Loaded cached embeddings ({len(docs)} docs + {len(queries)} queries)\n")
    else:
        sys.stdout.write(f"[{name}] Encoding {len(docs)} docs + {len(queries)} queries...\n")
        doc_texts = [f"{d.title}\n{d.text}".strip()[:1200] for d in docs]
        q_texts = [f"{query_prefix}{q.text}" for q in queries]
        doc_vecs = encoder.encode(doc_texts)
        q_vecs = encoder.encode(q_texts)
        if cache_npz.parent.exists():
            np.savez(cache_npz, doc_vecs=doc_vecs, q_vecs=q_vecs)
    sys.stdout.flush()
    dim = int(doc_vecs.shape[1])

    client = AsyncQdrantClient(url=qdrant_url, check_compatibility=False, timeout=60)
    pr25_store = QdrantHybridVectorStore(settings=BaseConfig(ENV="test", QDRANT_URL=qdrant_url, QDRANT_PREFER_GRPC=False))

    dev_target = VectorCollectionTarget(
        tenant_id="bench",
        kb_id=f"{name}_dev",
        generation=1,
        dimensions=dim,
        model="bge-small",
        allow_lexical_fallback=True,
    )
    pr25_target = VectorCollectionTarget(
        tenant_id="bench",
        kb_id=f"{name}_pr25",
        generation=1,
        dimensions=dim,
        model="bge-small",
        allow_lexical_fallback=True,
    )

    try:
        sys.stdout.write(f"[{name}] Indexing into Qdrant v1.21.0 (dev vs PR25 collections)...\n")
        sys.stdout.flush()
        await _upsert_collection(
            client,
            collection=dev_target.collection,
            docs=docs,
            dense_vecs=doc_vecs,
            sparse_fn=dev_sparse.encode_document_sparse_terms,
            tenant_id=dev_target.tenant_id,
            kb_id=dev_target.kb_id,
        )
        await _upsert_collection(
            client,
            collection=pr25_target.collection,
            docs=docs,
            dense_vecs=doc_vecs,
            sparse_fn=pr25_encode_doc_sparse,
            tenant_id=pr25_target.tenant_id,
            kb_id=pr25_target.kb_id,
        )

        chunk_by_pid = {doc.point_id: _make_chunk(doc, idx) for idx, doc in enumerate(docs)}

        def _hits_from_pairs(pairs: Sequence[tuple[str, float]], channel: str) -> list[RecallHit]:
            return [
                RecallHit(
                    chunk=chunk_by_pid[pid],
                    score=float(score),
                    channel=channel,
                    rank=rank_idx,
                    channel_scores={channel: float(score)},
                )
                for rank_idx, (pid, score) in enumerate(pairs, start=1)
                if pid in chunk_by_pid
            ]

        methods = [
            "Dense Only",
            "dev Sparse",
            "PR25 Sparse",
            "RRF (k=60)",
            "dev Default (QuDAR DBSF + Old DPP)",
            "PR25 Default (Clean DBSF, no DPP)",
            "PR25 Clean DBSF + Fixed DPP",
        ]
        if reranker is not None:
            methods.extend(
                [
                    "dev Rerank (32-win + Old DPP)",
                    "PR25 Rerank (40-win, no DPP)",
                    "PR25 Rerank (40-win + Fixed DPP)",
                ],
            )
        scores_by_method: dict[str, list[tuple[float, float, float, float]]] = {m: [] for m in methods}
        dev_lat_ms: list[float] = []
        pr25_lat_ms: list[float] = []

        dev_filter = models.Filter(
            must=[
                models.FieldCondition(key="tenant_id", match=models.MatchValue(value=dev_target.tenant_id)),
                models.FieldCondition(key="kb_id", match=models.MatchValue(value=dev_target.kb_id)),
                models.FieldCondition(key="generation", match=models.MatchValue(value=1)),
            ],
        )

        sys.stdout.write(f"[{name}] Evaluating {len(queries)} queries...\n")
        sys.stdout.flush()
        for q_idx, q in enumerate(queries):
            q_dense = q_vecs[q_idx].tolist()
            dev_q_sparse = dev_sparse.encode_query_sparse_terms(q.text, enable_title_pinyin=True)
            pr25_q_sparse = pr25_encode_query_sparse(q.text, enable_title_pinyin=True)

            # dev style Qdrant call: collection_exists + query_batch_points(consistency=ALL)
            t_dev = time.perf_counter()
            dev_exists = await client.collection_exists(dev_target.collection)
            dev_dense_pairs: list[tuple[str, float]] = []
            dev_sparse_pairs: list[tuple[str, float]] = []
            if dev_exists:
                s_idx = sorted(dev_q_sparse.keys())
                s_val = [float(dev_q_sparse[k]) for k in s_idx]
                reqs = [
                    models.QueryRequest(
                        query=q_dense,
                        using=DENSE_VECTOR_NAME,
                        filter=dev_filter,
                        limit=60,
                        with_payload=False,
                        with_vector=False,
                    ),
                ]
                has_sp = bool(s_idx)
                if has_sp:
                    reqs.append(
                        models.QueryRequest(
                            query=models.SparseVector(indices=s_idx, values=s_val),
                            using=SPARSE_VECTOR_NAME,
                            filter=dev_filter,
                            limit=60,
                            with_payload=False,
                            with_vector=False,
                        ),
                    )
                replies = await client.query_batch_points(
                    collection_name=dev_target.collection,
                    requests=reqs,
                    consistency=models.ReadConsistencyType.ALL,
                )
                dev_dense_pairs = [(str(pt.id), round((float(pt.score) + 1.0) / 2.0, 6)) for pt in replies[0].points]
                if has_sp:
                    dev_sparse_pairs = [(str(pt.id), round(float(pt.score), 6)) for pt in replies[1].points]
            dev_lat_ms.append((time.perf_counter() - t_dev) * 1000.0)

            # PR25 style Qdrant call: direct query_batch_points without collection_exists or ALL
            t_pr25 = time.perf_counter()
            pr25_res = await pr25_store.search_hybrid(
                pr25_target,
                dense_vector=q_dense,
                sparse_vector=pr25_q_sparse or None,
                limit=60,
            )
            pr25_lat_ms.append((time.perf_counter() - t_pr25) * 1000.0)

            dense_hits = _hits_from_pairs(pr25_res.dense_hits, "dense")
            dev_sparse_hits = _hits_from_pairs(dev_sparse_pairs, "bm25")
            dev_dense_hits = _hits_from_pairs(dev_dense_pairs, "dense")
            pr25_sparse_hits = _hits_from_pairs(pr25_res.sparse_hits, "bm25")

            rrf_hits = pr25_fuse_rrf([pr25_sparse_hits, dense_hits], k=60)
            dev_dbsf_hits, _ = dev_fusion.fuse_adaptive_dbsf([dev_sparse_hits, dev_dense_hits], k=60)
            dev_default_hits = dev_fusion.rerank_cholesky_dpp(dev_dbsf_hits[:40], top_k=16, relevance_weight=0.75)

            pr25_dbsf_hits, _ = pr25_fuse_dbsf([pr25_sparse_hits, dense_hits], k=60)
            pr25_dpp_hits = pr25_rerank_dpp(pr25_dbsf_hits[:40], top_k=16, relevance_weight=0.75)

            def _record(method_name: str, hit_list: Sequence[RecallHit], qrels: Mapping[str, float] = q.qrels) -> None:
                ranked_ids = [h.chunk.doc_uid for h in hit_list]
                n10, m10, r10 = _compute_metrics(ranked_ids, qrels, k=10)
                _, _, r40 = _compute_metrics(ranked_ids, qrels, k=40)
                scores_by_method[method_name].append((n10, m10, r10, r40))

            _record("Dense Only", dense_hits)
            _record("dev Sparse", dev_sparse_hits)
            _record("PR25 Sparse", pr25_sparse_hits)
            _record("RRF (k=60)", rrf_hits)
            _record("dev Default (QuDAR DBSF + Old DPP)", dev_default_hits)
            _record("PR25 Default (Clean DBSF, no DPP)", pr25_dbsf_hits)
            _record("PR25 Clean DBSF + Fixed DPP", pr25_dpp_hits)

            if reranker is not None and (rerank_limit <= 0 or q_idx < rerank_limit):
                dev_32 = dev_dbsf_hits[:32]
                pr25_40 = pr25_dbsf_hits[:40]
                # 对 dev_32 与 pr25_40 并集去重只打分一次，保证同 doc-query 绝对同分且省近半 CPU 耗时
                union_chunks: dict[str, ChunkRecord] = {}
                for hit in (*dev_32, *pr25_40):
                    union_chunks.setdefault(hit.chunk.chunk_uid, hit.chunk)
                union_uids = list(union_chunks.keys())
                union_logits = reranker.score_pairs(
                    q.text,
                    [f"{union_chunks[uid].doc_title} {union_chunks[uid].chunk_text}" for uid in union_uids],
                )
                logit_map = dict(zip(union_uids, union_logits, strict=True))

                # dev: 32-window raw logits + Old DPP (max(score, 1e-6) collapses negative logits!)
                dev_reranked = [RecallHit(chunk=h.chunk, score=round(logit_map[h.chunk.chunk_uid], 6), channel="cross_encoder", rank=0) for h in dev_32]
                dev_reranked.sort(key=lambda item: (-item.score, item.chunk.chunk_uid))
                dev_rerank_dpp = dev_fusion.rerank_cholesky_dpp(dev_reranked, top_k=16, relevance_weight=0.75)
                _record("dev Rerank (32-win + Old DPP)", dev_rerank_dpp)

                # PR25: 40-window raw logits (no DPP vs Fixed DPP)
                pr25_pairs = [
                    (idx, RecallHit(chunk=h.chunk, score=round(logit_map[h.chunk.chunk_uid], 6), channel="cross_encoder", rank=0))
                    for idx, h in enumerate(pr25_40)
                ]
                pr25_pairs.sort(key=lambda pair: (-pair[1].score, pair[0], pair[1].chunk.chunk_uid))
                pr25_reranked = [h for _idx, h in pr25_pairs]
                pr25_reranked_dpp = pr25_rerank_dpp(pr25_reranked, top_k=16, relevance_weight=0.75)
                _record("PR25 Rerank (40-win, no DPP)", pr25_reranked)
                _record("PR25 Rerank (40-win + Fixed DPP)", pr25_reranked_dpp)
                target_r = len(queries) if rerank_limit <= 0 else min(len(queries), rerank_limit)
                if (q_idx + 1) % 20 == 0 or (q_idx + 1) == target_r:
                    sys.stdout.write(f"[{name}] Reranked {q_idx + 1}/{target_r} queries ({round(time.perf_counter() - t0, 1)}s)\n")
                    sys.stdout.flush()

        def _pct(vals: Sequence[float], p: float) -> float:
            arr = sorted(vals)
            if not arr:
                return 0.0
            idx = min(len(arr) - 1, max(0, round((len(arr) - 1) * p)))
            return round(arr[idx], 2)

        result = {
            "dataset": name,
            "docs": len(docs),
            "queries": len(queries),
            "rerank_queries": (len(queries) if rerank_limit <= 0 else min(len(queries), rerank_limit)) if reranker is not None else 0,
            "elapsed_sec": round(time.perf_counter() - t0, 1),
            "metrics": {m: _aggregate_metrics(vals) for m, vals in scores_by_method.items()},
            "qdrant_latency_ms": {
                "dev": {"P50": _pct(dev_lat_ms, 0.50), "P95": _pct(dev_lat_ms, 0.95), "P99": _pct(dev_lat_ms, 0.99)},
                "pr25": {"P50": _pct(pr25_lat_ms, 0.50), "P95": _pct(pr25_lat_ms, 0.95), "P99": _pct(pr25_lat_ms, 0.99)},
            },
        }
        return result
    finally:
        await client.delete_collection(dev_target.collection)
        await client.delete_collection(pr25_target.collection)
        await client.close()
        await pr25_store.close()


def _count_cross_column_interleaves(dom: Any) -> tuple[int, int]:
    """统计双栏 PDF 每页左右栏交错切跳次数与跨栏粘连行数（基于归一化 bbox）。"""
    interleaves = 0
    welded = 0
    by_page: dict[int, list[Any]] = {}
    for node in dom.root_nodes:
        if node.kind == "paragraph":
            by_page.setdefault(node.page_no, []).append(node)
    for nodes in by_page.values():
        col_seq: list[str] = []
        for n in nodes:
            x0, _y0, x1, _y1 = n.bbox
            if x1 <= 495:
                col_seq.append("L")
            elif x0 >= 505:
                col_seq.append("R")
            elif x0 <= 250 and x1 >= 750 and (x1 - x0) >= 550 and "  " in n.text:
                welded += 1
        # 正常双栏应为 L...L R...R（最多 1 次 L->R 切换）；每多出 1 次 R->L 跳回即 1 次左右串行交错
        for i in range(1, len(col_seq)):
            if col_seq[i - 1] == "R" and col_seq[i] == "L":
                interleaves += 1
    return interleaves, welded


def _run_pdf_benchmark(pdf_paths: Sequence[Path], dev_decoders: ModuleType) -> list[dict[str, Any]]:
    reports: list[dict[str, Any]] = []
    for path in pdf_paths:
        if not path.exists():
            continue
        raw = path.read_bytes()
        t_dev = time.perf_counter()
        dev_dom = dev_decoders.decode_pdf(raw)
        dev_ms = round((time.perf_counter() - t_dev) * 1000.0, 1)
        dev_inter, dev_weld = _count_cross_column_interleaves(dev_dom)
        dev_tables = sum(1 for n in dev_dom.root_nodes if n.kind == "table")

        t_pr25 = time.perf_counter()
        pr25_dom = pr25_decode_pdf(raw)
        pr25_ms = round((time.perf_counter() - t_pr25) * 1000.0, 1)
        pr25_inter, pr25_weld = _count_cross_column_interleaves(pr25_dom)
        pr25_tables = sum(1 for n in pr25_dom.root_nodes if n.kind == "table")

        reports.append(
            {
                "file": path.name,
                "pages": len(pr25_dom.pages),
                "dev": {
                    "tables": dev_tables,
                    "cross_col_interleaves": dev_inter,
                    "welded_lines": dev_weld,
                    "elapsed_ms": dev_ms,
                },
                "pr25": {
                    "tables": pr25_tables,
                    "cross_col_interleaves": pr25_inter,
                    "welded_lines": pr25_weld,
                    "elapsed_ms": pr25_ms,
                },
            },
        )
    return reports


async def _main() -> None:
    default_cache = Path(tempfile.gettempdir()) / "pr25_bench"
    parser = argparse.ArgumentParser(description="PR25 公开评测集 A/B 对比脚本")
    parser.add_argument("--dev-wt", type=Path, required=True, help="dev@be6592f 隔离 worktree 路径")
    parser.add_argument("--qdrant-url", type=str, default="http://127.0.0.1:16333", help="Qdrant HTTP URL")
    parser.add_argument("--cache-dir", type=Path, default=default_cache, help="模型/数据集缓存目录")
    parser.add_argument("--output-json", type=Path, default=default_cache / "results.json", help="结果输出 JSON 路径")
    parser.add_argument("--rerank-limit", type=int, default=40, help="ONNX Cross-Encoder 精排评测题数上限（0 表示全量）")
    parser.add_argument(
        "--dataset",
        type=str,
        default="all",
        choices=("all", "lecard", "cmrc", "multihop", "pdf"),
        help="选择评测子集",
    )
    args = parser.parse_args()

    dev_sparse = _load_module_from_path("dev_sparse_encoder", args.dev_wt / "app/utils/sparse_encoder.py")
    dev_fusion = _load_module_from_path("dev_fusion_dpp", args.dev_wt / "app/retrieval/fusion_dpp.py")
    dev_decoders = _load_module_from_path("dev_decoders", args.dev_wt / "app/documents/decoders.py")

    results: dict[str, Any] = {"datasets": [], "pdfs": []}

    if args.dataset in ("all", "lecard", "cmrc"):
        zh_encoder = _OnnxEncoder(_ZH_BGE_REPO, args.cache_dir)
    if args.dataset in ("all", "multihop"):
        en_encoder = _OnnxEncoder(_EN_BGE_REPO, args.cache_dir)

    if args.dataset in ("all", "lecard"):
        reranker = _OnnxReranker(_RERANK_REPO, args.cache_dir)
        lecard_docs, lecard_queries = _load_lecardv2(args.cache_dir)
        results["datasets"].append(
            await _run_dataset_benchmark(
                name="LeCaRDv2",
                docs=lecard_docs,
                queries=lecard_queries,
                encoder=zh_encoder,
                query_prefix="为这个句子生成表示以用于检索相关文章：",
                qdrant_url=args.qdrant_url,
                cache_dir=args.cache_dir,
                dev_sparse=dev_sparse,
                dev_fusion=dev_fusion,
                reranker=reranker,
                rerank_limit=args.rerank_limit,
            ),
        )
    if args.dataset in ("all", "cmrc"):
        cmrc_docs, cmrc_queries = _load_cmrc2018_dev(args.cache_dir)
        results["datasets"].append(
            await _run_dataset_benchmark(
                name="CMRC2018_dev",
                docs=cmrc_docs,
                queries=cmrc_queries,
                encoder=zh_encoder,
                query_prefix="为这个句子生成表示以用于检索相关文章：",
                qdrant_url=args.qdrant_url,
                cache_dir=args.cache_dir,
                dev_sparse=dev_sparse,
                dev_fusion=dev_fusion,
                reranker=None,
            ),
        )
    if args.dataset in ("all", "multihop"):
        mh_docs, mh_queries = _load_multihop_rag(args.cache_dir)
        results["datasets"].append(
            await _run_dataset_benchmark(
                name="MultiHopRAG",
                docs=mh_docs,
                queries=mh_queries,
                encoder=en_encoder,
                query_prefix="Represent this sentence for searching relevant passages: ",
                qdrant_url=args.qdrant_url,
                cache_dir=args.cache_dir,
                dev_sparse=dev_sparse,
                dev_fusion=dev_fusion,
                reranker=None,
            ),
        )
    if args.dataset in ("all", "pdf"):
        pdf_files = [args.cache_dir / "rag_2005_11401.pdf", args.cache_dir / "bert_1810_04805.pdf"]
        results["pdfs"] = _run_pdf_benchmark(pdf_files, dev_decoders)

    args.output_json.write_text(json.dumps(results, ensure_ascii=False, indent=2), encoding="utf-8")
    sys.stdout.write("\n=== BENCHMARK COMPLETE ===\n")
    sys.stdout.write(json.dumps(results, ensure_ascii=False, indent=2) + "\n")
    sys.stdout.flush()


if __name__ == "__main__":
    asyncio.run(_main())
