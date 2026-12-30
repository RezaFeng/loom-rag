"""在独立 Colab GPU 实例上复跑 DuRetrieval 和 MultiHop-RAG 的文档检索。"""

import json
import math
import re
import sys
from collections import Counter, defaultdict
from pathlib import Path

import numpy as np
from qdrant_client import QdrantClient, grpc, models


def _dataset(lang: str) -> tuple[list[str], list[str], dict[int, set[int]]]:
    import pandas as pd  # type: ignore[import-untyped]
    from huggingface_hub import hf_hub_download  # type: ignore[import-not-found]

    def fetch(repo: str, revision: str, name: str) -> str:
        return hf_hub_download(repo_id=repo, revision=revision, filename=name, repo_type="dataset")

    labels: dict[int, set[int]] = defaultdict(set)
    if lang == "en":
        repo = "yixuantt/MultiHopRAG"
        rev = "71ac0d0bd1f951d2d6b70311f7d2ae404e1ffa82"
        articles = json.loads(Path(fetch(repo, rev, "corpus.json")).read_text(encoding="utf-8"))
        questions = json.loads(Path(fetch(repo, rev, "MultiHopRAG.json")).read_text(encoding="utf-8"))
        ids = {d["url"]: i for i, d in enumerate(articles)}
        for i, q in enumerate(questions):
            for e in q["evidence_list"]:
                labels[i].add(ids[e["url"]])
        return [d["title"] + " " + d["body"] for d in articles], [q["query"] for q in questions], labels
    repo = "C-MTEB/DuRetrieval"
    rev = "a1a333e290fe30b10f3f56498e3a0d911a693ced"
    docs = pd.read_parquet(fetch(repo, rev, "data/corpus-00000-of-00001-19b9e924cb33e4d5.parquet"))
    queries = pd.read_parquet(fetch(repo, rev, "data/queries-00000-of-00001-7c7edb40be6b560c.parquet"))
    ids = {key: i for i, key in enumerate(docs.id)}
    qids = {key: i for i, key in enumerate(queries.id)}
    qrels = fetch(repo + "-qrels", "497b7bd1bbb25cb3757ff34d95a8be50a3de2279", "data/dev-00000-of-00001-d3c385852a7c0c9d.parquet")
    for qid, pid, score in pd.read_parquet(qrels).itertuples(index=False, name=None):
        if score > 0:
            labels[qids[qid]].add(ids[pid])
    return docs.text.tolist(), queries.text.tolist(), labels


def _encode(lang: str, docs: list[str], queries: list[str]) -> np.ndarray:
    import torch  # type: ignore[import-not-found]
    from transformers import AutoModel, AutoTokenizer  # type: ignore[import-not-found]

    if lang == "en":
        revision = "5c38ec7c405ec4b44b94cc5a9bb96e735b38267a"
        prefix = "Represent this sentence for searching relevant passages: "
    else:
        revision = "7999e1d3359715c523056ef9478215996d62a620"
        prefix = "为这个句子生成表示以用于检索相关文章："
    texts = docs + [prefix + q for q in queries]
    name = f"BAAI/bge-small-{lang}-v1.5"
    tok = AutoTokenizer.from_pretrained(name, revision=revision)
    model = AutoModel.from_pretrained(name, revision=revision).eval().half().cuda()
    out = np.empty((len(texts), model.config.hidden_size), dtype="float32")
    order = sorted(range(len(texts)), key=lambda i: len(texts[i]))
    with torch.inference_mode():
        for start in range(0, len(texts), 64):
            ids = order[start : start + 64]
            x = tok([texts[i] for i in ids], padding=True, max_length=512, truncation=True, return_tensors="pt").to("cuda")
            y = model(**x).last_hidden_state[:, 0].float()
            out[ids] = torch.nn.functional.normalize(y, dim=1).cpu().numpy()

    if not np.isfinite(out).all():
        raise ValueError("nonfinite")

    return out


_TOKEN_RE = re.compile(r"[a-z0-9]+|[\u3400-\u9fff]+")
_QUERY_BATCH_SIZE = 32


def _tokens(text: str) -> Counter[str]:
    terms: list[str] = []
    for part in _TOKEN_RE.findall(text.lower()):
        if part.isascii():
            terms.append(part)
        else:
            terms.extend(part)
            terms.extend(part[i : i + 2] for i in range(len(part) - 1))
    return Counter(terms)


def _evaluate(lang: str) -> None:
    docs, queries, labels = _dataset(lang)
    _log(lang, len(docs), len(set(docs)), len(queries), len(labels), sum(map(len, labels.values())))
    vectors = _encode(lang, docs, queries)
    client = QdrantClient(host="127.0.0.1", prefer_grpc=True, check_compatibility=False, timeout=120)
    try:
        client.create_collection(
            lang,
            vectors_config={"dense": models.VectorParams(size=vectors.shape[1], distance=models.Distance.COSINE)},
            sparse_vectors_config={"sparse": models.SparseVectorParams(modifier=models.Modifier.IDF)},
            hnsw_config=models.HnswConfigDiff(m=0),
            optimizers_config=models.OptimizersConfigDiff(indexing_threshold=0),
        )
        vocab: dict[str, int] = {}
        doc_tokens = [_tokens(d) for d in docs]
        doc_lengths = [sum(counts.values()) for counts in doc_tokens]
        avg = sum(doc_lengths) / len(docs)
        for pos in range(0, len(docs), 256):
            req = grpc.UpsertPoints(collection_name=lang, wait=True)
            for i in range(pos, min(pos + 256, len(docs))):
                p = req.points.add()
                p.id.num = i
                v = p.vectors.vectors.vectors
                v["dense"].data.extend(vectors[i].tolist())
                counts = doc_tokens[i]
                length = doc_lengths[i]
                if counts:
                    v["sparse"].indices.data.extend([vocab.setdefault(t, len(vocab)) for t in counts])
                    v["sparse"].data.extend([2.2 * f / (f + 1.2 * (0.25 + 0.75 * length / avg)) for f in counts.values()])
            if client.grpc_points.Upsert(req, timeout=120).result.status != grpc.UpdateStatus.Completed:
                raise RuntimeError(pos)
            if pos % 12800 == 0:
                _log("loaded", pos)
        doc_tokens.clear()
        if client.count(lang, exact=True).count != len(docs):
            raise RuntimeError(lang)
        rows = []
        for batch_start in range(0, len(queries), _QUERY_BATCH_SIZE):
            batch_end = min(batch_start + _QUERY_BATCH_SIZE, len(queries))
            batch_requests: list[models.QueryRequest] = []
            query_slices: list[tuple[int, int, bool]] = []
            for i in range(batch_start, batch_end):
                req_offset = len(batch_requests)
                batch_requests.append(
                    models.QueryRequest(query=vectors[len(docs) + i].tolist(), using="dense", limit=30, with_payload=False),
                )
                indices = [vocab[t] for t in _tokens(queries[i]) if t in vocab]
                has_sparse = bool(indices)
                if has_sparse:
                    batch_requests.append(
                        models.QueryRequest(
                            query=models.SparseVector(indices=indices, values=[1.0] * len(indices)),
                            using="sparse",
                            limit=30,
                            with_payload=False,
                        ),
                    )
                query_slices.append((i, req_offset, has_sparse))

            batch_results = client.query_batch_points(lang, requests=batch_requests)
            for i, req_offset, has_sparse in query_slices:
                dense_hits = [int(p.id) for p in batch_results[req_offset].points]
                sparse_hits = [int(p.id) for p in batch_results[req_offset + 1].points] if has_sparse else []
                ranks = [dense_hits, sparse_hits]
                scores: dict[int, float] = defaultdict(float)
                for hits in ranks:
                    for rank, key in enumerate(hits, 1):
                        scores[key] += 1 / (60 + rank)
                ranks.append(sorted(scores, key=scores.__getitem__, reverse=True)[:30])
                rows.append([i, sorted(labels.get(i, [])), ranks])
                if i % 500 == 0:
                    _log("queries", i)
        Path(lang + "-ranks.json").write_text(json.dumps(rows), encoding="utf-8")
    finally:
        client.close()


def _log(*values: object) -> None:
    sys.stdout.write(" ".join(map(str, values)) + "\n")
    sys.stdout.flush()


def _score(path: Path) -> None:
    rows = json.loads(path.read_text(encoding="utf-8"))
    for method, name in enumerate(("dense", "sparse", "rrf")):
        metrics = []
        for _, gold, ranks in rows:
            if not gold:
                continue
            hits = ranks[method]
            ideal = sum(1 / math.log2(i + 2) for i in range(min(10, len(gold))))
            gain = sum(1 / math.log2(i + 2) for i, k in enumerate(hits[:10]) if k in gold)
            metrics.append([len(set(hits[:10]) & set(gold)) / len(gold), gain / ideal, set(gold) <= set(hits[:10]), set(gold) <= set(hits[:30])])
        _log(path, name, len(metrics), "recall10 ndcg10 all10 all30", np.mean(metrics, axis=0))


if __name__ == "__main__":
    if sys.argv[1:]:
        for filename in sys.argv[1:]:
            _score(Path(filename))
    else:
        for language in ("en", "zh"):
            _evaluate(language)
            _score(Path(language + "-ranks.json"))
