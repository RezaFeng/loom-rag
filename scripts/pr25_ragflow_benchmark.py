# -*- coding: utf-8 -*-
"""PR25 vs 真实 RAGFlow (v0.27.3) 公开评测集同条件 A/B 对比脚本。

运行前需准备：
1. 浅克隆 infiniflow/ragflow v0.27.3 至 /tmp/pr25_ragflow_bench/ragflow
2. 启动真实 Qdrant v1.21.0 (16333) 与真实 Elasticsearch 8.11.3 (19200)
3. 下载两篇公开 arXiv PDF 至 /tmp/pr25_ragflow_bench/

通过 uv run --with 临时依赖运行（严禁修改 pyproject.toml / uv.lock）：
    uv run --with datasets --with huggingface_hub --with onnxruntime --with tokenizers \
      --with infinity-sdk --with elasticsearch==8.12.0 --with nltk --with cn2an \
      --with scikit-learn --with filelock --with ruamel.yaml --with chardet \
      --with roman-numbers --with word2number --with tiktoken --with pillow \
      python scripts/pr25_ragflow_benchmark.py --mode retrieval ...

    uv run --with huggingface_hub --with onnxruntime --with infinity-sdk --with nltk \
      --with cn2an --with scikit-learn --with filelock --with ruamel.yaml --with chardet \
      --with roman-numbers --with word2number --with tiktoken --with pillow \
      --with opencv-python-headless --with xgboost --with pyclipper --with shapely \
      --with pypdf --with pdfplumber --with six \
      python scripts/pr25_ragflow_benchmark.py --mode pdf ...
"""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import os
import re
import resource
import shutil
import subprocess
import sys
import tempfile
import time
import types
import uuid
from collections import OrderedDict
from collections.abc import Mapping, Sequence
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from multiprocessing import get_context
from pathlib import Path
from typing import Any

import numpy as np

_REPO_ROOT = Path(__file__).resolve().parent.parent
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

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


def _pct(vals: Sequence[float], p: float) -> float:
    arr = sorted(vals)
    if not arr:
        return 0.0
    idx = min(len(arr) - 1, max(0, round((len(arr) - 1) * p)))
    return round(arr[idx], 2)


def _docker_mem(container_name: str) -> str:
    """采集指定容器当前内存占用快照（仅用于评测报告）。"""
    docker_bin = shutil.which("docker")
    if not docker_bin:
        return "unknown"
    try:
        out = subprocess.check_output(  # noqa: S603
            [docker_bin, "stats", "--no-stream", "--format", "{{.MemUsage}}", container_name],
            text=True,
            timeout=15,
            stderr=subprocess.DEVNULL,
        ).strip()
        return out or "unknown"
    except (subprocess.SubprocessError, OSError):
        return "unknown"


def _install_ragflow_runtime_shims(ragflow_dir: Path, nltk_data_dir: Path | None = None) -> None:
    """仅提供无 Redis / 无服务端配置文件的轻量运行桩，不改动 RAGFlow 任何算法、权重或分词代码。"""
    if nltk_data_dir is not None:
        os.environ["NLTK_DATA"] = str(nltk_data_dir)
    rf_str = str(ragflow_dir.resolve())
    if rf_str not in sys.path:
        sys.path.insert(0, rf_str)

    if "rag.utils.redis_conn" not in sys.modules:
        fake_rc = types.ModuleType("rag.utils.redis_conn")

        class _DisabledRedisConn:
            REDIS = None

            @staticmethod
            def is_alive() -> bool:
                return False

        fake_rc.REDIS_CONN = _DisabledRedisConn()  # type: ignore[attr-defined]
        sys.modules["rag.utils.redis_conn"] = fake_rc

    if "common.settings" not in sys.modules:
        fake_settings = types.ModuleType("common.settings")
        fake_settings.DOC_ENGINE_INFINITY = False  # type: ignore[attr-defined]
        fake_settings.DOC_ENGINE = "elasticsearch"  # type: ignore[attr-defined]
        fake_settings.PARALLEL_DEVICES = 1  # type: ignore[attr-defined]
        fake_settings.OCR_GPU_MEM_LIMIT = 0  # type: ignore[attr-defined]
        sys.modules["common.settings"] = fake_settings

    # DeepDoc 的 ocr.py 顶部引用了 pip_install_torch（实际 ONNX 推理不调用）
    if "common.misc_utils" not in sys.modules:
        misc_path = ragflow_dir / "common" / "misc_utils.py"
        if misc_path.exists():
            fake_misc = types.ModuleType("common.misc_utils")
            fake_misc.pip_install_torch = lambda: None  # type: ignore[attr-defined]
            fake_misc.thread_pool_exec = lambda fn, *a, **kw: fn(*a, **kw)  # type: ignore[attr-defined]
            sys.modules["common.misc_utils"] = fake_misc

    # 仅按需加载 pdf_parser，避免 deepdoc/parser/__init__.py 触发 docx/epub/excel/ppt 等无关依赖
    if "deepdoc.parser" not in sys.modules and (ragflow_dir / "deepdoc" / "parser" / "pdf_parser.py").exists():
        dp_pkg = types.ModuleType("deepdoc.parser")
        dp_pkg.__path__ = [str((ragflow_dir / "deepdoc" / "parser").resolve())]
        sys.modules["deepdoc.parser"] = dp_pkg

    if "rag.prompts.generator" not in sys.modules:
        fake_prompts = types.ModuleType("rag.prompts.generator")
        fake_prompts.vision_llm_describe_prompt = lambda *a, **kw: ""  # type: ignore[attr-defined]
        sys.modules["rag.prompts.generator"] = fake_prompts


def _normalize_ragflow_rerank_scores(scores: Sequence[float]) -> list[float]:
    """复刻 RAGFlow NormalizeRerankScores / Base._normalize_rank：区间外分数 min-max 映射到 [0, 1]。"""
    vals = [float(s) for s in scores]
    if not vals:
        return vals
    lo = min(vals)
    hi = max(vals)
    if lo >= 0.0 and hi <= 1.0:
        return vals
    span = hi - lo
    if span < 1e-3:
        return [0.0 if s < 0.0 else (1.0 if s > 1.0 else s) for s in vals]
    inv = 1.0 / span
    return [(s - lo) * inv for s in vals]


def _format_msm_percent(fraction: float) -> str:
    """对齐 RAGFlow common.float_utils.format_minimum_should_match_percent。"""
    return f"{math.floor(max(0.0, min(1.0, fraction)) * 100.0 + 0.5)}%"


def _load_onnx_encoder(repo_id: str, cache_dir: str | None, *, max_length: int = 512) -> Any:
    import onnxruntime as ort
    from huggingface_hub import hf_hub_download
    from tokenizers import Tokenizer

    model_path = hf_hub_download(repo_id=repo_id, filename="onnx/model_quantized.onnx", cache_dir=cache_dir)
    tok_path = hf_hub_download(repo_id=repo_id, filename="tokenizer.json", cache_dir=cache_dir)
    tokenizer = Tokenizer.from_file(tok_path)
    tokenizer.enable_truncation(max_length=max_length)
    tokenizer.enable_padding()
    opts = ort.SessionOptions()
    opts.intra_op_num_threads = 4
    session = ort.InferenceSession(model_path, opts, providers=["CPUExecutionProvider"])
    input_names = {inp.name for inp in session.get_inputs()}

    def _encode(texts: Sequence[str], batch_size: int = 32) -> np.ndarray:
        if not texts:
            return np.zeros((0, 0), dtype=np.float32)
        order = sorted(range(len(texts)), key=lambda i: len(texts[i]))
        out: np.ndarray | None = None
        for start in range(0, len(order), batch_size):
            batch_idx = order[start : start + batch_size]
            encoded = tokenizer.encode_batch([texts[i] for i in batch_idx])
            feed: dict[str, Any] = {
                "input_ids": np.array([e.ids for e in encoded], dtype=np.int64),
                "attention_mask": np.array([e.attention_mask for e in encoded], dtype=np.int64),
            }
            if "token_type_ids" in input_names:
                feed["token_type_ids"] = np.array([e.type_ids for e in encoded], dtype=np.int64)
            hidden = session.run(None, feed)[0]
            vecs = hidden[:, 0, :] if hidden.ndim == 3 else hidden
            norms = np.linalg.norm(vecs, axis=1, keepdims=True)
            vecs = vecs / np.maximum(norms, 1e-12)
            if out is None:
                out = np.empty((len(texts), vecs.shape[1]), dtype=np.float32)
            out[batch_idx] = vecs.astype(np.float32)
        return np.zeros((0, 0), dtype=np.float32) if out is None else out

    return _encode


def _load_onnx_reranker(repo_id: str, cache_dir: str | None, *, max_length: int = 256) -> Any:
    import onnxruntime as ort
    from huggingface_hub import hf_hub_download
    from tokenizers import Tokenizer

    model_path = hf_hub_download(repo_id=repo_id, filename="onnx/model_quantized.onnx", cache_dir=cache_dir)
    tok_path = hf_hub_download(repo_id=repo_id, filename="tokenizer.json", cache_dir=cache_dir)
    tokenizer = Tokenizer.from_file(tok_path)
    tokenizer.enable_truncation(max_length=max_length)
    tokenizer.enable_padding()
    opts = ort.SessionOptions()
    opts.intra_op_num_threads = 4
    session = ort.InferenceSession(model_path, opts, providers=["CPUExecutionProvider"])
    input_names = {inp.name for inp in session.get_inputs()}

    def _score_pairs(query_text: str, docs: Sequence[str], batch_size: int = 32) -> list[float]:
        if not docs:
            return []
        scores: list[float] = []
        pairs = [(query_text[:400], doc[:1200]) for doc in docs]
        for start in range(0, len(pairs), batch_size):
            batch = pairs[start : start + batch_size]
            encoded = tokenizer.encode_batch(batch)
            feed: dict[str, Any] = {
                "input_ids": np.array([e.ids for e in encoded], dtype=np.int64),
                "attention_mask": np.array([e.attention_mask for e in encoded], dtype=np.int64),
            }
            if "token_type_ids" in input_names:
                feed["token_type_ids"] = np.array([e.type_ids for e in encoded], dtype=np.int64)
            logits = session.run(None, feed)[0]
            if logits.ndim == 2:
                scores.extend(float(val) for val in logits[:, 0])
            else:
                scores.extend(float(val) for val in logits)
        return scores

    return _score_pairs


def _load_lecardv2(hf_cache: str | None) -> tuple[list[BenchDoc], list[BenchQuery]]:
    from datasets import load_dataset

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
            docs.append(
                BenchDoc(
                    doc_id=doc_id,
                    point_id=str(uuid.uuid5(uuid.NAMESPACE_URL, f"cmrc:{doc_id}")),
                    title="",
                    text=ctx,
                ),
            )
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
        qrels: dict[str, float] = {}
        for ev in row.get("evidence_list") or []:
            ev_url = str(ev.get("url") or "")
            if ev_url in url_to_doc_id:
                qrels[url_to_doc_id[ev_url]] = 1.0
        if qrels:
            queries.append(BenchQuery(query_id=f"q-{idx}", text=str(row["query"]), qrels=qrels))
    return docs, queries


def _make_chunk(doc: BenchDoc, idx: int) -> Any:
    from app.pipelines.contracts import ChunkRecord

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


def _create_ragflow_es_index(es: Any, index_name: str, mapping_path: Path, dim: int) -> None:
    if es.indices.exists(index=index_name):
        es.indices.delete(index=index_name)
    mapping = json.loads(mapping_path.read_text(encoding="utf-8"))
    # 单节点评测统一 1 shard，避免 609–3,795 篇小语料分片导致 scripted_sim IDF 统计失真
    mapping["settings"]["index"]["number_of_shards"] = 1
    mapping["settings"]["index"]["number_of_replicas"] = 0
    mapping["settings"]["index"]["refresh_interval"] = "1000ms"
    dyn_templates = mapping["mappings"]["dynamic_templates"]
    target_match = f"*_{dim}_vec"
    if not any(isinstance(t, dict) and any(v.get("match") == target_match for v in t.values() if isinstance(v, dict)) for t in dyn_templates):
        dyn_templates.append(
            {
                "dense_vector": {
                    "match": target_match,
                    "mapping": {
                        "type": "dense_vector",
                        "index": True,
                        "similarity": "cosine",
                        "dims": dim,
                    },
                },
            },
        )
    es.indices.create(index=index_name, body=mapping)


_ACTIVE_RAG_TOKENIZER: Any = None


def _tokenize_doc_worker(item: tuple[str, str]) -> tuple[str, str, str, str]:
    title, text = item
    tok = _ACTIVE_RAG_TOKENIZER
    title_tks = tok.tokenize(title) if title else ""
    title_sm_tks = tok.fine_grained_tokenize(title_tks) if title_tks else ""
    content_ltks = tok.tokenize(text) if text else ""
    content_sm_ltks = tok.fine_grained_tokenize(content_ltks) if content_ltks else ""
    return title_tks, title_sm_tks, content_ltks, content_sm_ltks


def _index_ragflow_es_docs(
    es: Any,
    index_name: str,
    docs: Sequence[BenchDoc],
    doc_vecs: np.ndarray,
    rag_tokenizer: Any,
) -> float:
    from elasticsearch.helpers import bulk

    global _ACTIVE_RAG_TOKENIZER
    dim = int(doc_vecs.shape[1])
    vec_field = f"q_{dim}_vec"
    t0 = time.perf_counter()
    pairs = [(d.title, d.text) for d in docs]
    if len(docs) >= 200:
        _ACTIVE_RAG_TOKENIZER = rag_tokenizer
        with ProcessPoolExecutor(max_workers=4, mp_context=get_context("fork")) as pool:
            tokenized = list(pool.map(_tokenize_doc_worker, pairs, chunksize=32))
    else:
        _ACTIVE_RAG_TOKENIZER = rag_tokenizer
        tokenized = [_tokenize_doc_worker(p) for p in pairs]
    sys.stdout.write(f"  [ES] Tokenized {len(docs)} docs in {round(time.perf_counter() - t0, 1)}s, bulk indexing...\n")
    sys.stdout.flush()

    actions: list[dict[str, Any]] = []
    for i, (doc, (title_tks, title_sm_tks, content_ltks, content_sm_ltks)) in enumerate(zip(docs, tokenized, strict=True)):
        src = {
            "id": doc.point_id,
            "doc_id": doc.doc_id,
            "kb_id": "bench",
            "available_int": 1,
            "docnm_kwd": doc.title,
            "title_tks": title_tks,
            "title_sm_tks": title_sm_tks,
            "content_ltks": content_ltks,
            "content_sm_ltks": content_sm_ltks,
            "content_with_weight": doc.text[:2000],
            vec_field: doc_vecs[i].tolist(),
        }
        actions.append({"_index": index_name, "_id": doc.point_id, "_source": src})
        if len(actions) >= 128:
            bulk(es, actions, refresh=False)
            actions.clear()
    if actions:
        bulk(es, actions, refresh=False)
    es.indices.refresh(index=index_name)
    return round(time.perf_counter() - t0, 2)


def _ragflow_es_search_once(
    es: Any,
    index_name: str,
    vec_field: str,
    q_dense: list[float],
    match_text: Any | None,
    *,
    size: int = 64,
    knn_top_k: int = 1024,
    knn_num_candidates: int = 2048,
    similarity: float = 0.1,
    lexical_only: bool = False,
) -> tuple[list[dict[str, Any]], int]:
    """按 RAGFlow v0.27.3 rag/utils/es_conn.py 的真实 DSL 发起 ES 检索。"""
    bool_filter: list[dict[str, Any]] = [
        {"term": {"kb_id": "bench"}},
        {"bool": {"must_not": {"range": {"available_int": {"lt": 1}}}}},
    ]
    bool_query: dict[str, Any] = {"filter": bool_filter}
    if match_text is not None:
        msm_raw = (match_text.extra_options or {}).get("minimum_should_match", 0.0)
        msm = _format_msm_percent(msm_raw) if isinstance(msm_raw, float) else msm_raw
        bool_query["must"] = [
            {
                "query_string": {
                    "fields": match_text.fields,
                    "type": "best_fields",
                    "query": match_text.matching_text,
                    "minimum_should_match": msm,
                    "boost": 1,
                },
            },
        ]
        # ES 路径下 Dealer.search 用 weights="0.001,1" => bool_query.boost = 0.0（纯词法模式为 1.0）
        bool_query["boost"] = 1.0 if lexical_only else 0.0

    body: dict[str, Any] = {
        "from": 0,
        "size": size,
        "_source": ["id", "doc_id", "title_tks", "content_ltks", "content_with_weight"],
        "query": {"bool": bool_query},
        "track_total_hits": True,
    }
    if not lexical_only:
        body["knn"] = {
            "field": vec_field,
            "query_vector": q_dense,
            "k": min(knn_top_k, 10000),
            "num_candidates": max(min(knn_top_k, 10000), min(knn_num_candidates, 10000)),
            "filter": {"bool": bool_query},
            "similarity": similarity,
        }
    res = es.search(index=index_name, body=body)
    total_raw = res["hits"]["total"]
    total = int(total_raw["value"]) if isinstance(total_raw, dict) else int(total_raw)
    return list(res["hits"]["hits"]), total


def _ragflow_es_knn_scores(es: Any, index_name: str, vec_field: str, q_dense: list[float], hit_ids: Sequence[str]) -> dict[str, float]:
    """复刻 RAGFlow Dealer._knn_scores：二次 ES 调用取候选集合的干净 cosine 得分。"""
    if not hit_ids:
        return {}
    body = {
        "from": 0,
        "size": len(hit_ids),
        "_source": False,
        "knn": {
            "field": vec_field,
            "query_vector": q_dense,
            "k": len(hit_ids),
            "num_candidates": max(len(hit_ids), 64),
            "filter": {"bool": {"filter": [{"term": {"kb_id": "bench"}}, {"ids": {"values": list(hit_ids)}}]}},
            "similarity": 0.0,
        },
    }
    res = es.search(index=index_name, body=body)
    return {str(h["_id"]): float(h["_score"] or 0.0) for h in res["hits"]["hits"]}


async def _run_dataset_compare(
    *,
    name: str,
    docs: Sequence[BenchDoc],
    queries: Sequence[BenchQuery],
    encode_fn: Any,
    query_prefix: str,
    qdrant_url: str,
    es_url: str,
    mapping_path: Path,
    cache_dir: Path,
    ragflow_q: Any,
    rag_tokenizer: Any,
    rerank_fn: Any | None = None,
    rerank_limit: int = 0,
    qdrant_container: str = "pr25_bench_qdrant",
    es_container: str = "pr25_bench_es",
) -> dict[str, Any]:
    from elasticsearch import ApiError, Elasticsearch, TransportError
    from qdrant_client import AsyncQdrantClient, models

    from app.core.config import BaseConfig
    from app.integrations.qdrant import DENSE_VECTOR_NAME, SPARSE_VECTOR_NAME, QdrantHybridVectorStore
    from app.integrations.vector_store import VectorCollectionTarget
    from app.pipelines.contracts import RecallHit
    from app.retrieval.fusion_dpp import fuse_adaptive_dbsf
    from app.utils.sparse_encoder import encode_document_sparse_terms, encode_query_sparse_terms

    t0 = time.perf_counter()
    cache_npz = cache_dir / f"{name}_vecs.npz"
    if cache_npz.exists():
        loaded = np.load(cache_npz)
        doc_vecs = loaded["doc_vecs"]
        q_vecs = loaded["q_vecs"]
        sys.stdout.write(f"[{name}] Loaded cached embeddings ({len(docs)} docs, {len(queries)} queries)\n")
    else:
        sys.stdout.write(f"[{name}] Encoding {len(docs)} docs + {len(queries)} queries...\n")
        sys.stdout.flush()
        doc_texts = [f"{d.title}\n{d.text}".strip()[:1200] for d in docs]
        q_texts = [f"{query_prefix}{q.text}" for q in queries]
        doc_vecs = encode_fn(doc_texts)
        q_vecs = encode_fn(q_texts)
        np.savez(cache_npz, doc_vecs=doc_vecs, q_vecs=q_vecs)

    dim = int(doc_vecs.shape[1])
    vec_field = f"q_{dim}_vec"
    es = Elasticsearch(es_url, request_timeout=60)
    es_index = f"ragflow_bench_{name.lower()}"
    qdrant_client = AsyncQdrantClient(url=qdrant_url, check_compatibility=False, timeout=60)
    pr25_store = QdrantHybridVectorStore(settings=BaseConfig(ENV="test", QDRANT_URL=qdrant_url, QDRANT_PREFER_GRPC=False))
    pr25_target = VectorCollectionTarget(
        tenant_id="bench",
        kb_id=f"{name}_pr25",
        generation=1,
        dimensions=dim,
        model="bge-small",
        allow_lexical_fallback=True,
    )

    try:
        sys.stdout.write(f"[{name}] Indexing Qdrant v1.21.0 (loom-rag PR25)...\n")
        sys.stdout.flush()
        t_q_idx = time.perf_counter()
        if await qdrant_client.collection_exists(pr25_target.collection):
            await qdrant_client.delete_collection(pr25_target.collection)
        await qdrant_client.create_collection(
            collection_name=pr25_target.collection,
            vectors_config={DENSE_VECTOR_NAME: models.VectorParams(size=dim, distance=models.Distance.COSINE, on_disk=False)},
            sparse_vectors_config={SPARSE_VECTOR_NAME: models.SparseVectorParams(modifier=models.Modifier.IDF)},
        )
        for start in range(0, len(docs), 128):
            pts: list[models.PointStruct] = []
            for offset, doc in enumerate(docs[start : start + 128]):
                i = start + offset
                sp = encode_document_sparse_terms(doc.text, doc_title=doc.title, heading_path=doc.title, enable_title_pinyin=True)
                s_idx = sorted(sp.keys())
                s_val = [float(sp[k]) for k in s_idx]
                pts.append(
                    models.PointStruct(
                        id=doc.point_id,
                        vector={DENSE_VECTOR_NAME: doc_vecs[i].tolist(), SPARSE_VECTOR_NAME: models.SparseVector(indices=s_idx, values=s_val)},
                        payload={
                            "tenant_id": pr25_target.tenant_id,
                            "kb_id": pr25_target.kb_id,
                            "generation": 1,
                            "doc_uid": doc.doc_id,
                            "doc_version": 1,
                            "build_uid": "b1",
                            "chunk_index": i,
                            "tags": [],
                        },
                    ),
                )
            await qdrant_client.upsert(collection_name=pr25_target.collection, points=pts, wait=True)
        qdrant_index_sec = round(time.perf_counter() - t_q_idx, 2)

        sys.stdout.write(f"[{name}] Indexing Elasticsearch 8.11.3 (RAGFlow v0.27.3)...\n")
        sys.stdout.flush()
        _create_ragflow_es_index(es, es_index, mapping_path, dim)
        es_index_sec = _index_ragflow_es_docs(es, es_index, docs, doc_vecs, rag_tokenizer)
        qdrant_mem = _docker_mem(qdrant_container)
        es_mem = _docker_mem(es_container)

        chunk_by_pid = {doc.point_id: _make_chunk(doc, idx) for idx, doc in enumerate(docs)}
        doc_id_by_pid = {doc.point_id: doc.doc_id for doc in docs}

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
            "loom-rag PR25 Sparse Only",
            "loom-rag PR25 Default (Clean DBSF)",
            "RAGFlow ES Lexical Only",
            "RAGFlow Default (v_w=0.3, thr=0.2)",
            "RAGFlow Default-NoThr (v_w=0.3, thr=0.0)",
            "RAGFlow Tuned (v_w=0.7, thr=0.0)",
        ]
        if rerank_fn is not None and rerank_limit > 0:
            methods.extend(
                [
                    "loom-rag PR25 Rerank (40-win, raw logit)",
                    "RAGFlow RerankByModel Default (64-win, 0.7tk+0.3rk)",
                    "RAGFlow RerankByModel Tuned (64-win, 0.3tk+0.7rk)",
                ],
            )
        scores_by_method: dict[str, list[tuple[float, float, float, float]]] = {m: [] for m in methods}
        loom_total_ms: list[float] = []
        loom_qdrant_ms: list[float] = []
        rf_total_ms: list[float] = []
        rf_es_ms: list[float] = []
        rf_empty_fallbacks = 0
        rf_dense_fallbacks = 0
        rf_es_errors = 0

        sys.stdout.write(f"[{name}] Evaluating {len(queries)} queries (rerank_limit={rerank_limit})...\n")
        sys.stdout.flush()

        for q_idx, q in enumerate(queries):
            q_dense = q_vecs[q_idx].tolist()

            # ---- loom-rag PR25 (Qdrant v1.21.0) ----
            t_l0 = time.perf_counter()
            pr25_q_sparse = encode_query_sparse_terms(q.text, enable_title_pinyin=True)
            t_lq = time.perf_counter()
            pr25_res = await pr25_store.search_hybrid(
                pr25_target,
                dense_vector=q_dense,
                sparse_vector=pr25_q_sparse or None,
                limit=60,
            )
            loom_qdrant_ms.append((time.perf_counter() - t_lq) * 1000.0)
            dense_hits = _hits_from_pairs(pr25_res.dense_hits, "dense")
            sparse_hits = _hits_from_pairs(pr25_res.sparse_hits, "bm25")
            dbsf_hits, _ = fuse_adaptive_dbsf([sparse_hits, dense_hits], k=60)
            loom_total_ms.append((time.perf_counter() - t_l0) * 1000.0)

            # ---- RAGFlow v0.27.3 (Elasticsearch 8.11.3) ----
            t_r0 = time.perf_counter()
            match_expr, keywords = ragflow_q.question(q.text, min_match=0.3)

            # 1) 纯词法对照
            t_es_acc = 0.0
            try:
                lex_hits, lex_total = _ragflow_es_search_once(es, es_index, vec_field, q_dense, match_expr, size=64, lexical_only=True)
                if lex_total == 0 and match_expr is not None:
                    m_low, _ = ragflow_q.question(q.text, min_match=0.1)
                    lex_hits, lex_total = _ragflow_es_search_once(es, es_index, vec_field, q_dense, m_low, size=64, lexical_only=True)
                lex_doc_ids = [str(h["_source"]["doc_id"]) for h in lex_hits]

                # 2) 真实混合检索路径（Dealer.search + _knn_scores + rerank_with_knn）
                t_es1 = time.perf_counter()
                rf_hits, rf_total = _ragflow_es_search_once(es, es_index, vec_field, q_dense, match_expr, size=64, similarity=0.1, lexical_only=False)
                if rf_total == 0:
                    rf_empty_fallbacks += 1
                    if match_expr is not None:
                        m_low, _ = ragflow_q.question(q.text, min_match=0.1)
                        rf_hits, rf_total = _ragflow_es_search_once(es, es_index, vec_field, q_dense, m_low, size=64, similarity=0.17, lexical_only=False)
                    if rf_total == 0:
                        rf_dense_fallbacks += 1
                        rf_hits, rf_total = _ragflow_es_search_once(es, es_index, vec_field, q_dense, None, size=64, similarity=0.17, lexical_only=False)

                rf_ids = [str(h["_id"]) for h in rf_hits]
                knn_map = _ragflow_es_knn_scores(es, es_index, vec_field, q_dense, rf_ids)
                t_es_acc += (time.perf_counter() - t_es1) * 1000.0
                rf_es_ms.append(t_es_acc)

                # 对齐 Dealer.rerank_with_knn: content_ltks 去重 + title_tks * 2
                ins_tw_knn: list[list[str]] = []
                for h in rf_hits:
                    src = h["_source"]
                    c_tks = list(OrderedDict.fromkeys(str(src.get("content_ltks") or "").split()))
                    t_tks = [t for t in str(src.get("title_tks") or "").split() if t]
                    ins_tw_knn.append(c_tks + t_tks * 2)
                tsim_arr = np.array(ragflow_q.token_similarity(keywords, ins_tw_knn), dtype=np.float64) if rf_hits else np.zeros(0)
                vtsim_arr = np.array([knn_map.get(cid, 0.0) for cid in rf_ids], dtype=np.float64)

                sim_default = 0.7 * tsim_arr + 0.3 * vtsim_arr
                sim_tuned = 0.3 * tsim_arr + 0.7 * vtsim_arr
                idx_def = np.argsort(sim_default * -1.0, kind="stable")
                idx_tun = np.argsort(sim_tuned * -1.0, kind="stable")

                rf_def_thr = [str(rf_hits[int(i)]["_source"]["doc_id"]) for i in idx_def if sim_default[int(i)] >= 0.2]
                rf_def_nothr = [str(rf_hits[int(i)]["_source"]["doc_id"]) for i in idx_def]
                rf_tuned_nothr = [str(rf_hits[int(i)]["_source"]["doc_id"]) for i in idx_tun]
            except (ApiError, TransportError, KeyError, ValueError, RuntimeError) as exc:
                rf_es_errors += 1
                if rf_es_errors <= 3:
                    sys.stderr.write(f"[{name}] ES error on q={q.query_id}: {exc}\n")
                rf_hits = []
                rf_ids = []
                lex_doc_ids = []
                rf_def_thr = []
                rf_def_nothr = []
                rf_tuned_nothr = []
            rf_total_ms.append((time.perf_counter() - t_r0) * 1000.0)

            def _rec(method_name: str, ranked_doc_ids: Sequence[str], qrels: Mapping[str, float] = q.qrels) -> None:
                n10, m10, r10 = _compute_metrics(ranked_doc_ids, qrels, k=10)
                _, _, r40 = _compute_metrics(ranked_doc_ids, qrels, k=40)
                scores_by_method[method_name].append((n10, m10, r10, r40))

            _rec("loom-rag PR25 Sparse Only", [h.chunk.doc_uid for h in sparse_hits])
            _rec("loom-rag PR25 Default (Clean DBSF)", [h.chunk.doc_uid for h in dbsf_hits])
            _rec("RAGFlow ES Lexical Only", lex_doc_ids)
            _rec("RAGFlow Default (v_w=0.3, thr=0.2)", rf_def_thr)
            _rec("RAGFlow Default-NoThr (v_w=0.3, thr=0.0)", rf_def_nothr)
            _rec("RAGFlow Tuned (v_w=0.7, thr=0.0)", rf_tuned_nothr)

            if rerank_fn is not None and rerank_limit > 0 and q_idx < rerank_limit:
                loom_40 = dbsf_hits[:40]
                union_docs: dict[str, str] = {}
                for h in loom_40:
                    union_docs.setdefault(h.chunk.chunk_uid, f"{h.chunk.doc_title} {h.chunk.chunk_text}".strip())
                for h in rf_hits:
                    pid = str(h["_id"])
                    if pid not in union_docs:
                        title_str = chunk_by_pid[pid].doc_title if pid in chunk_by_pid else ""
                        union_docs[pid] = f"{title_str} {h['_source'].get('content_with_weight') or ''}".strip()
                union_pids = list(union_docs.keys())
                union_logits = rerank_fn(q.text, [union_docs[pid] for pid in union_pids])
                logit_map = dict(zip(union_pids, union_logits, strict=True))

                # loom-rag PR25: 40 候选纯 raw logit 降序（orig_idx 打破并列）
                loom_rr = sorted(
                    [(idx, h.chunk.doc_uid, logit_map[h.chunk.chunk_uid]) for idx, h in enumerate(loom_40)],
                    key=lambda item: (-item[2], item[0], item[1]),
                )
                _rec("loom-rag PR25 Rerank (40-win, raw logit)", [item[1] for item in loom_rr])

                # RAGFlow RerankByModel: 64 候选不重复 token + NormalizeRerankScores (min-max) + 线性混合
                if rf_hits:
                    ins_tw_mdl: list[list[str]] = []
                    for h in rf_hits:
                        src = h["_source"]
                        c_tks = str(src.get("content_ltks") or "").split()
                        t_tks = [t for t in str(src.get("title_tks") or "").split() if t]
                        ins_tw_mdl.append(c_tks + t_tks)
                    tsim_mdl = np.array(ragflow_q.token_similarity(keywords, ins_tw_mdl), dtype=np.float64)
                    raw_rf_logits = [logit_map[str(h["_id"])] for h in rf_hits]
                    vtsim_mdl = np.array(_normalize_ragflow_rerank_scores(raw_rf_logits), dtype=np.float64)
                    sim_rr_def = 0.7 * tsim_mdl + 0.3 * vtsim_mdl
                    sim_rr_tun = 0.3 * tsim_mdl + 0.7 * vtsim_mdl
                    idx_rr_def = np.argsort(sim_rr_def * -1.0, kind="stable")
                    idx_rr_tun = np.argsort(sim_rr_tun * -1.0, kind="stable")
                    _rec("RAGFlow RerankByModel Default (64-win, 0.7tk+0.3rk)", [doc_id_by_pid[str(rf_hits[int(i)]["_id"])] for i in idx_rr_def])
                    _rec("RAGFlow RerankByModel Tuned (64-win, 0.3tk+0.7rk)", [doc_id_by_pid[str(rf_hits[int(i)]["_id"])] for i in idx_rr_tun])
                else:
                    _rec("RAGFlow RerankByModel Default (64-win, 0.7tk+0.3rk)", [])
                    _rec("RAGFlow RerankByModel Tuned (64-win, 0.3tk+0.7rk)", [])

                target_r = min(len(queries), rerank_limit)
                if (q_idx + 1) % 20 == 0 or (q_idx + 1) == target_r:
                    sys.stdout.write(f"[{name}] Reranked {q_idx + 1}/{target_r} queries ({round(time.perf_counter() - t0, 1)}s)\n")
                    sys.stdout.flush()
            elif (q_idx + 1) % 500 == 0 or (q_idx + 1) == len(queries):
                sys.stdout.write(f"[{name}] Progress {q_idx + 1}/{len(queries)} queries ({round(time.perf_counter() - t0, 1)}s)\n")
                sys.stdout.flush()

        return {
            "dataset": name,
            "docs": len(docs),
            "queries": len(queries),
            "rerank_queries": min(len(queries), rerank_limit) if (rerank_fn is not None and rerank_limit > 0) else 0,
            "elapsed_sec": round(time.perf_counter() - t0, 1),
            "index_sec": {"qdrant_pr25": qdrant_index_sec, "es_ragflow": es_index_sec},
            "container_mem": {"qdrant_pr25": qdrant_mem, "es_ragflow": es_mem},
            "ragflow_diagnostics": {
                "empty_first_pass_fallbacks": rf_empty_fallbacks,
                "dense_only_fallbacks": rf_dense_fallbacks,
                "es_errors": rf_es_errors,
            },
            "latency_ms": {
                "loom_pr25_total": {"P50": _pct(loom_total_ms, 0.50), "P95": _pct(loom_total_ms, 0.95), "P99": _pct(loom_total_ms, 0.99)},
                "loom_pr25_qdrant": {"P50": _pct(loom_qdrant_ms, 0.50), "P95": _pct(loom_qdrant_ms, 0.95), "P99": _pct(loom_qdrant_ms, 0.99)},
                "ragflow_total": {"P50": _pct(rf_total_ms, 0.50), "P95": _pct(rf_total_ms, 0.95), "P99": _pct(rf_total_ms, 0.99)},
                "ragflow_es_2rtt": {"P50": _pct(rf_es_ms, 0.50), "P95": _pct(rf_es_ms, 0.95), "P99": _pct(rf_es_ms, 0.99)},
            },
            "metrics": {m: _aggregate_metrics(vals) for m, vals in scores_by_method.items()},
        }
    finally:
        if es.indices.exists(index=es_index):
            es.indices.delete(index=es_index)
        await qdrant_client.delete_collection(pr25_target.collection)
        await qdrant_client.close()
        await pr25_store.close()


def _count_interleaves_from_seq(items: Sequence[tuple[int, float, float, str]]) -> tuple[int, int]:
    """统计每页左右栏交错切跳次数（R->L）与跨栏粘连行数；输入为 (page_no, x0_norm, x1_norm, text)。"""
    by_page: dict[int, list[tuple[float, float, str]]] = {}
    for pn, x0, x1, txt in items:
        by_page.setdefault(pn, []).append((x0, x1, txt))
    interleaves = 0
    welded = 0
    for rows in by_page.values():
        col_seq: list[str] = []
        for x0, x1, txt in rows:
            if x1 <= 495:
                col_seq.append("L")
            elif x0 >= 505:
                col_seq.append("R")
            elif x0 <= 250 and x1 >= 750 and (x1 - x0) >= 550 and "  " in txt:
                welded += 1
        for i in range(1, len(col_seq)):
            if col_seq[i - 1] == "R" and col_seq[i] == "L":
                interleaves += 1
    return interleaves, welded


def _sample_quality_markers(pdf_name: str, full_text: str) -> dict[str, bool]:
    """抽样核验关键表格/数值是否完整保留。"""
    norm = re.sub(r"\s+", " ", full_text)
    if "1810_04805" in pdf_name or "bert" in pdf_name.lower():
        return {
            "has_table1_glue": ("MNLI" in norm and "QQP" in norm and "QNLI" in norm and "84.6" in norm and "86.7" in norm),
            "has_abstract": "bidirectional transformers" in norm.lower(),
            "has_glue_score_80_5": "80.5" in norm or "80.4" in norm,
        }
    return {
        "has_table1_nq": ("Natural Questions" in norm or "NQ" in norm) and ("44.5" in norm or "43.8" in norm),
        "has_rag_token": "RAG-Token" in norm and "RAG-Sequence" in norm,
    }


def _run_pdf_worker(parser_kind: str, pdf_path: Path, ragflow_dir: Path, max_pages: int) -> dict[str, Any]:
    """在独立子进程内运行单个 PDF 解析器，准确测量独立峰值内存 RSS。"""
    raw = pdf_path.read_bytes()
    t0 = time.perf_counter()
    interleaves = 0
    welded = 0
    tables = 0
    pages = 0
    full_text = ""

    extra_full: dict[str, Any] = {}
    if parser_kind == "loom_pr25":
        from app.documents.decoders import decode_pdf

        dom = decode_pdf(raw)
        full_pages = len(dom.pages)
        nodes = [n for n in dom.root_nodes if max_pages <= 0 or n.page_no <= max_pages]
        pages = min(full_pages, max_pages) if max_pages > 0 else full_pages
        seq = [(n.page_no, float(n.bbox[0]), float(n.bbox[2]), n.text) for n in nodes if n.kind == "paragraph"]
        interleaves, welded = _count_interleaves_from_seq(seq)
        tables = sum(1 for n in nodes if n.kind == "table")
        full_text = "\n".join(n.text for n in nodes)
        if max_pages > 0:
            full_seq = [(n.page_no, float(n.bbox[0]), float(n.bbox[2]), n.text) for n in dom.root_nodes if n.kind == "paragraph"]
            f_inter, f_weld = _count_interleaves_from_seq(full_seq)
            extra_full = {
                "full_pages": full_pages,
                "full_tables": sum(1 for n in dom.root_nodes if n.kind == "table"),
                "full_cross_col_interleaves": f_inter,
                "full_welded_lines": f_weld,
            }
    elif parser_kind == "ragflow_plain":
        _install_ragflow_runtime_shims(ragflow_dir)
        from deepdoc.parser.pdf_parser import PlainParser
        from pypdf import PdfReader

        reader = PdfReader(str(pdf_path))
        total = len(reader.pages)
        to_page = min(total, max_pages) if max_pages > 0 else total
        pages = to_page
        parser = PlainParser()
        sections, _tbls = parser(str(pdf_path), from_page=0, to_page=to_page)
        tables = len(_tbls)
        full_text = "\n".join(txt for txt, _pos in sections)
        interleaves = -1  # PlainParser 无 bbox，不适用栏序几何指标
        welded = -1
    elif parser_kind == "ragflow_deepdoc":
        _install_ragflow_runtime_shims(ragflow_dir)
        from deepdoc.parser.pdf_parser import RAGFlowPdfParser
        from pypdf import PdfReader

        reader = PdfReader(str(pdf_path))
        total = len(reader.pages)
        to_page = min(total, max_pages) if max_pages > 0 else total
        pages = to_page
        zoomin = 3
        parser = RAGFlowPdfParser()
        boxes = parser.parse_into_bboxes(str(pdf_path), zoomin=zoomin, from_page=0, to_page=to_page)
        # 计算每页 pt 宽度用于将 x0/x1 归一化至 [0, 1000]
        page_widths: dict[int, float] = {}
        for idx, img in enumerate(parser.page_images or [], start=1):
            page_widths[idx] = max(1.0, img.size[0] / float(zoomin))
        seq = []
        for b in boxes:
            ltype = str(b.get("layout_type") or "")
            if ltype == "table":
                tables += 1
            elif ltype in ("", "text"):
                pn = int(b.get("page_number") or 1)
                pw = page_widths.get(pn - int(parser.page_from), page_widths.get(pn, 612.0))
                x0 = float(b.get("x0") or 0.0) / pw * 1000.0
                x1 = float(b.get("x1") or 0.0) / pw * 1000.0
                seq.append((pn, x0, x1, str(b.get("text") or "")))
        interleaves, welded = _count_interleaves_from_seq(seq)
        full_text = "\n".join(str(b.get("text") or "") for b in boxes)
    else:
        raise ValueError(f"未知 parser_kind: {parser_kind}")

    elapsed_sec = round(time.perf_counter() - t0, 2)
    peak_rss_mb = round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0, 1)
    return {
        "parser": parser_kind,
        "file": pdf_path.name,
        "pages_parsed": pages,
        "elapsed_sec": elapsed_sec,
        "sec_per_page": round(elapsed_sec / max(1, pages), 3),
        "peak_rss_mb": peak_rss_mb,
        "tables": tables,
        "cross_col_interleaves": interleaves,
        "welded_lines": welded,
        "text_chars": len(full_text),
        "quality_markers": _sample_quality_markers(pdf_path.name, full_text),
        **extra_full,
    }


def _run_pdf_suite(pdf_paths: Sequence[Path], ragflow_dir: Path, parsers: Sequence[str], max_pages: int) -> list[dict[str, Any]]:
    reports: list[dict[str, Any]] = []
    for path in pdf_paths:
        if not path.exists():
            continue
        for kind in parsers:
            effective_max = max_pages
            cmd = [
                sys.executable,
                str(Path(__file__).resolve()),
                "--mode",
                "pdf-worker",
                "--parser-kind",
                kind,
                "--pdf-file",
                str(path),
                "--ragflow-dir",
                str(ragflow_dir),
                "--max-pages",
                str(effective_max),
            ]
            sys.stdout.write(f"[PDF] Running {kind} on {path.name} (max_pages={effective_max})...\n")
            sys.stdout.flush()
            proc = subprocess.run(cmd, capture_output=True, text=True, timeout=900, check=False)  # noqa: S603
            if proc.returncode != 0:
                reports.append(
                    {
                        "parser": kind,
                        "file": path.name,
                        "error": (proc.stderr or proc.stdout)[-800:],
                    },
                )
                continue
            last_line = [ln for ln in proc.stdout.splitlines() if ln.strip().startswith("{")][-1]
            row = json.loads(last_line)
            reports.append(row)
            sys.stdout.write(f"  -> {json.dumps(row, ensure_ascii=False)}\n")
            sys.stdout.flush()
    return reports


async def _run_retrieval_suite(args: argparse.Namespace) -> list[dict[str, Any]]:
    from rag.nlp import query, rag_tokenizer

    ragflow_q = query.FulltextQueryer()
    mapping_path = args.ragflow_dir / "conf" / "mapping.json"
    hf_cache = str(args.hf_cache_dir) if args.hf_cache_dir else None

    datasets_out: list[dict[str, Any]] = []
    selected = args.dataset
    zh_encode = _load_onnx_encoder(_ZH_BGE_REPO, hf_cache) if selected in ("all", "lecard", "cmrc") else None
    en_encode = _load_onnx_encoder(_EN_BGE_REPO, hf_cache) if selected in ("all", "multihop") else None

    if selected in ("all", "lecard"):
        lecard_docs, lecard_queries = _load_lecardv2(hf_cache)
        lecard_rerank = _load_onnx_reranker(_RERANK_REPO, hf_cache, max_length=256) if args.lecard_rerank_limit > 0 else None
        datasets_out.append(
            await _run_dataset_compare(
                name="LeCaRDv2",
                docs=lecard_docs,
                queries=lecard_queries,
                encode_fn=zh_encode,
                query_prefix="为这个句子生成表示以用于检索相关文章：",
                qdrant_url=args.qdrant_url,
                es_url=args.es_url,
                mapping_path=mapping_path,
                cache_dir=args.cache_dir,
                ragflow_q=ragflow_q,
                rag_tokenizer=rag_tokenizer,
                rerank_fn=lecard_rerank,
                rerank_limit=args.lecard_rerank_limit,
                qdrant_container=args.qdrant_container,
                es_container=args.es_container,
            ),
        )
    if selected in ("all", "cmrc"):
        cmrc_docs, cmrc_queries = _load_cmrc2018_dev(hf_cache)
        datasets_out.append(
            await _run_dataset_compare(
                name="CMRC2018_dev",
                docs=cmrc_docs,
                queries=cmrc_queries,
                encode_fn=zh_encode,
                query_prefix="为这个句子生成表示以用于检索相关文章：",
                qdrant_url=args.qdrant_url,
                es_url=args.es_url,
                mapping_path=mapping_path,
                cache_dir=args.cache_dir,
                ragflow_q=ragflow_q,
                rag_tokenizer=rag_tokenizer,
                qdrant_container=args.qdrant_container,
                es_container=args.es_container,
            ),
        )
    if selected in ("all", "multihop"):
        mh_docs, mh_queries = _load_multihop_rag(hf_cache)
        mh_rerank = _load_onnx_reranker(_RERANK_REPO, hf_cache, max_length=384) if args.multihop_rerank_limit > 0 else None
        datasets_out.append(
            await _run_dataset_compare(
                name="MultiHopRAG",
                docs=mh_docs,
                queries=mh_queries,
                encode_fn=en_encode,
                query_prefix="Represent this sentence for searching relevant passages: ",
                qdrant_url=args.qdrant_url,
                es_url=args.es_url,
                mapping_path=mapping_path,
                cache_dir=args.cache_dir,
                ragflow_q=ragflow_q,
                rag_tokenizer=rag_tokenizer,
                rerank_fn=mh_rerank,
                rerank_limit=args.multihop_rerank_limit,
                qdrant_container=args.qdrant_container,
                es_container=args.es_container,
            ),
        )
    return datasets_out


def main() -> None:
    """运行 PR25 与真实 RAGFlow v0.27.3 的同条件检索或 PDF 解析对比评测。"""
    default_cache = Path(tempfile.gettempdir()) / "pr25_ragflow_bench"
    parser = argparse.ArgumentParser(description="PR25 vs 真实 RAGFlow v0.27.3 公开评测集 A/B 对比脚本")
    parser.add_argument("--mode", choices=("retrieval", "pdf", "pdf-worker"), required=True)
    parser.add_argument("--ragflow-dir", type=Path, default=default_cache / "ragflow")
    parser.add_argument("--nltk-data-dir", type=Path, default=default_cache / "nltk_data")
    parser.add_argument("--cache-dir", type=Path, default=default_cache)
    parser.add_argument("--hf-cache-dir", type=Path, default=None, help="默认使用 HuggingFace 标准缓存 ~/.cache/huggingface/hub")
    parser.add_argument("--qdrant-url", type=str, default="http://127.0.0.1:16333")
    parser.add_argument("--es-url", type=str, default="http://127.0.0.1:19200")
    parser.add_argument("--qdrant-container", type=str, default="pr25_bench_qdrant")
    parser.add_argument("--es-container", type=str, default="pr25_bench_es")
    parser.add_argument("--dataset", choices=("all", "lecard", "cmrc", "multihop"), default="all")
    parser.add_argument("--lecard-rerank-limit", type=int, default=40)
    parser.add_argument("--multihop-rerank-limit", type=int, default=100)
    parser.add_argument("--parsers", type=str, default="loom_pr25,ragflow_plain,ragflow_deepdoc")
    parser.add_argument("--max-pages", type=int, default=0, help="DeepDoc/PlainParser 页数上限（0 表示全量）")
    parser.add_argument("--parser-kind", type=str, default="")
    parser.add_argument("--pdf-file", type=Path, default=None)
    parser.add_argument("--output-json", type=Path, default=default_cache / "ragflow_compare.json")
    args = parser.parse_args()

    if args.mode == "pdf-worker":
        if args.pdf_file is None or not args.parser_kind:
            raise SystemExit("pdf-worker 模式需要 --pdf-file 与 --parser-kind")
        row = _run_pdf_worker(args.parser_kind, args.pdf_file, args.ragflow_dir, args.max_pages)
        sys.stdout.write(json.dumps(row, ensure_ascii=False) + "\n")
        sys.stdout.flush()
        return

    args.cache_dir.mkdir(parents=True, exist_ok=True)
    if args.mode == "retrieval":
        _install_ragflow_runtime_shims(args.ragflow_dir, args.nltk_data_dir)
        out: dict[str, Any] = {"mode": "retrieval", "datasets": asyncio.run(_run_retrieval_suite(args))}
    else:
        pdfs = [args.cache_dir / "bert_1810_04805.pdf", args.cache_dir / "rag_2005_11401.pdf"]
        parsers = [p.strip() for p in args.parsers.split(",") if p.strip()]
        out = {"mode": "pdf", "max_pages": args.max_pages, "pdfs": _run_pdf_suite(pdfs, args.ragflow_dir, parsers, args.max_pages)}

    args.output_json.write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    sys.stdout.write("\n=== RAGFLOW BENCHMARK COMPLETE ===\n")
    sys.stdout.write(json.dumps(out, ensure_ascii=False, indent=2) + "\n")
    sys.stdout.flush()


if __name__ == "__main__":
    main()
