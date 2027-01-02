"""Run ViDoRe TAT-DQA retrieval metrics through loom-rag venv (Qdrant + BGE-M3 + BGE-Reranker-v2-M3)."""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import os
import sys
import urllib.request
import uuid
from pathlib import Path
from typing import Any

import numpy as np


def _http_json(url: str, payload: dict[str, Any]) -> dict[str, Any]:
    """POST JSON payload and decode JSON response."""
    req = urllib.request.Request(  # noqa: S310
        url,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=120) as resp:  # noqa: S310
        return dict(json.loads(resp.read().decode("utf-8")))


def _gpu_embed(gpu_url: str, texts: list[str], batch_size: int = 32) -> np.ndarray:
    """Compute dense embeddings via the shared GPU model server."""
    out: list[list[float]] = []
    for i in range(0, len(texts), batch_size):
        batch = [t[:8000] if t else " " for t in texts[i : i + batch_size]]
        res = _http_json(f"{gpu_url}/v1/embeddings", {"model": "BAAI/bge-m3", "input": batch})
        out.extend(x["embedding"] for x in sorted(res["data"], key=lambda x: x["index"]))
    return np.asarray(out, dtype=np.float32)


def _gpu_rerank(gpu_url: str, query: str, docs: list[str], *, doc_titles: list[str] | None = None) -> list[float]:
    """Score candidate documents via ``/v1/rerank`` with query-anchored windowing, full ``top_n`` and strict bijection check."""
    if not docs:
        return []
    try:
        from scripts.benchmarks.colab_flagship.run_retrieval_3way import (
            RerankInput,
            build_rerank_window_inputs,
            validate_rerank_response,
        )
    except ModuleNotFoundError:
        from run_retrieval_3way import (  # type: ignore[no-redef]
            RerankInput,
            build_rerank_window_inputs,
            validate_rerank_response,
        )
    titles = doc_titles if doc_titles is not None else [""] * len(docs)
    q_rerank, windows = build_rerank_window_inputs(
        query,
        [RerankInput(body=doc, doc_title=title) for doc, title in zip(docs, titles, strict=True)],
    )
    res = _http_json(
        f"{gpu_url}/v1/rerank",
        {"model": "BAAI/bge-reranker-v2-m3", "query": q_rerank, "documents": [w.text for w in windows], "top_n": len(docs), "max_length": 2048},
    )
    return validate_rerank_response(res, len(docs))


def recall_metrics(ranks_list: list[list[str]], gold_list: list[str]) -> dict[str, float]:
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


async def _run(args: argparse.Namespace, inp: dict[str, Any]) -> dict[str, dict[str, float]]:
    """Index extracted page texts in Qdrant and evaluate hybrid + rerank retrieval."""
    sys.path.insert(0, str(args.loom_root))
    os.environ["ENV"] = "test"
    os.environ["QDRANT_ENABLED"] = "true"
    os.environ["QDRANT_URL"] = args.qdrant_url
    os.environ["QDRANT_PREFER_GRPC"] = "false"

    from qdrant_client import AsyncQdrantClient, models

    from app.core.config import BaseConfig
    from app.integrations.qdrant import DENSE_VECTOR_NAME, SPARSE_VECTOR_NAME, QdrantHybridVectorStore
    from app.integrations.vector_store import VectorCollectionTarget
    from app.utils.sparse_encoder import encode_document_sparse_terms, encode_query_sparse_terms

    page_list: list[str] = inp["page_list"]
    text_by_fn: dict[str, str] = inp["text_by_fn"]
    queries: list[dict[str, str]] = inp["queries"]
    kb_id: str = inp["kb_id"]

    doc_vecs = _gpu_embed(args.gpu_url, [text_by_fn.get(fn) or " " for fn in page_list])
    q_vecs = _gpu_embed(args.gpu_url, [q["q"] for q in queries])

    cfg = BaseConfig(ENV="test", QDRANT_URL=args.qdrant_url, QDRANT_PREFER_GRPC=False)
    store = QdrantHybridVectorStore(settings=cfg)
    raw = AsyncQdrantClient(url=args.qdrant_url, check_compatibility=False, timeout=60)
    target = VectorCollectionTarget(
        tenant_id="bench",
        kb_id=kb_id,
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
            pid = str(uuid.uuid5(uuid.NAMESPACE_URL, f"{kb_id}:{fn}"))
            id_to_fn[pid] = fn
            sp = encode_document_sparse_terms(text_by_fn.get(fn) or "", doc_title=fn, enable_title_pinyin=False)
            si = sorted(sp.keys())
            pts.append(
                models.PointStruct(
                    id=pid,
                    vector={
                        DENSE_VECTOR_NAME: doc_vecs[idx].tolist(),
                        SPARSE_VECTOR_NAME: models.SparseVector(indices=si, values=[float(sp[k]) for k in si]),
                    },
                    payload={"tenant_id": "bench", "kb_id": kb_id, "generation": 1, "doc_uid": fn, "build_uid": f"b_{idx}", "tags": []},
                ),
            )
        await raw.upsert(target.collection, points=pts, wait=True)
        cnt = int((await raw.count(target.collection, exact=True)).count)
        if cnt != len(page_list):
            raise RuntimeError(f"Qdrant count mismatch: {cnt} != {len(page_list)}")

        hyb_ranks: list[list[str]] = []
        rr_ranks: list[list[str]] = []
        for qi, q in enumerate(queries):
            qt = q["q"]
            qsp = encode_query_sparse_terms(qt, enable_title_pinyin=False)
            res = await store.search_hybrid(target, dense_vector=q_vecs[qi].tolist(), sparse_vector=qsp or None, limit=20)
            sc: dict[str, float] = {}
            for lst in (res.dense_hits, res.sparse_hits):
                for rnk, (pid, _) in enumerate(lst, 1):
                    fn = id_to_fn.get(pid)
                    if fn:
                        sc[fn] = sc.get(fn, 0.0) + 1.0 / (60 + rnk)
            ranked = [k for k, _ in sorted(sc.items(), key=lambda x: -x[1])]
            hyb_ranks.append(ranked)
            top = ranked[:20]
            rsc = _gpu_rerank(args.gpu_url, qt, [text_by_fn.get(fn) or "" for fn in top], doc_titles=top)
            rr_ranks.append([top[i] for i in sorted(range(len(top)), key=lambda i: -rsc[i])])
    finally:
        await store.close()
        await raw.close()

    golds = [q["fn"] for q in queries]
    return {"hybrid": recall_metrics(hyb_ranks, golds), "rerank": recall_metrics(rr_ranks, golds)}


def main() -> None:
    """Parse CLI flags and execute ViDoRe evaluation."""
    parser = argparse.ArgumentParser(description="Evaluate ViDoRe TAT-DQA page texts via loom-rag Qdrant + BGE-M3.")
    parser.add_argument("input_json", help="Input JSON with page_list, text_by_fn, queries, kb_id.")
    parser.add_argument("output_json", help="Output metrics JSON path.")
    parser.add_argument("--loom-root", default="/content/loom-rag")
    parser.add_argument("--gpu-url", default="http://127.0.0.1:8090")
    parser.add_argument("--qdrant-url", default="http://127.0.0.1:6333")
    args = parser.parse_args()
    inp = json.loads(Path(args.input_json).read_text(encoding="utf-8"))
    metrics = asyncio.run(_run(args, inp))
    Path(args.output_json).write_text(json.dumps(metrics, ensure_ascii=False), encoding="utf-8")


if __name__ == "__main__":
    main()
