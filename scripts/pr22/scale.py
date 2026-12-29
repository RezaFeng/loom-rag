"""按相同来源和独立访问范围扩展段落，输出可重放的 Qdrant 稠密加稀疏候选。"""

import json
import sys
import time
from collections import defaultdict
from pathlib import Path

import numpy as np
from compare import _sparse
from qdrant_client import QdrantClient, grpc, models

NAME = "pr22_scale"


def _run(folder: Path, out: Path, port: int, grpc_port: int, scopes: int) -> None:
    docs, cases = json.loads((folder / "dataset.json").read_text())
    vectors = np.load(folder / "vectors.npy")
    n = len(docs)
    client = QdrantClient(host="127.0.0.1", port=port, grpc_port=grpc_port, prefer_grpc=True, check_compatibility=False, timeout=90)
    start = time.perf_counter()
    if not client.collection_exists(NAME):
        client.create_collection(
            NAME,
            vectors_config={"dense": models.VectorParams(size=512, distance=models.Distance.COSINE, on_disk=True)},
            sparse_vectors_config={"sparse": models.SparseVectorParams(modifier=models.Modifier.IDF, index=models.SparseIndexParams(on_disk=True))},
            hnsw_config=models.HnswConfigDiff(on_disk=True, m=16, ef_construct=128),
            optimizers_config=models.OptimizersConfigDiff(indexing_threshold=0, default_segment_number=2, max_optimization_threads=1),
        )
        client.create_payload_index(NAME, field_name="scope", field_schema=models.PayloadSchemaType.INTEGER, wait=True)
    prepared = []
    for i, (title, text, *_) in enumerate(docs):
        sparse = _sparse(title + " " + text)
        named = grpc.NamedVectors(
            vectors={"dense": grpc.Vector(data=vectors[i].tolist()), "sparse": grpc.Vector(data=sparse.values, indices=grpc.SparseIndices(data=sparse.indices))}
        )
        prepared.append(grpc.Vectors(vectors=named))
    for scope in range(scopes):
        condition = models.Filter(must=[models.FieldCondition(key="scope", match=models.MatchValue(value=scope))])
        if client.count(NAME, count_filter=condition, exact=True).count == n:
            continue
        for j in range(0, n, 128):
            batch = [
                grpc.PointStruct(id=grpc.PointId(num=scope * n + i), vectors=prepared[i], payload={"scope": grpc.Value(integer_value=scope)})
                for i in range(j, min(j + 128, n))
            ]
            receipt = client.grpc_points.Upsert(grpc.UpsertPoints(collection_name=NAME, points=batch, wait=True), timeout=90)
            if receipt.result.status != grpc.UpdateStatus.Completed:
                raise RuntimeError(receipt)
        sys.stderr.write(f"{scope + 1} / {scopes} {time.perf_counter() - start:.1f}s\n")
    count = client.count(NAME, exact=True).count
    if count != n * scopes:
        raise RuntimeError(count)
    end = time.perf_counter()
    threshold = min(10000, count // 4)
    client.update_collection(NAME, optimizers_config=models.OptimizersConfigDiff(indexing_threshold=threshold))
    while True:
        info = client.get_collection(NAME)
        # Qdrant 1.15 同时统计 sparse 和 dense，写完时仅 sparse 就已有 count 个。
        if info.status == models.CollectionStatus.GREEN and info.indexed_vectors_count == 2 * count:
            break
        if time.perf_counter() - end > 360:
            raise TimeoutError(info.status, info.indexed_vectors_count)
        time.sleep(2)
    (out / "index.json").write_text(
        json.dumps({"scopes": scopes, "count": count, "write_s": end - start, "ready_s": time.perf_counter() - end, "indexed": info.indexed_vectors_count})
    )
    for phase in ("first", "warm"):
        rows = []
        for i, (q, expected, kind) in enumerate(cases):
            scope = i % scopes
            cond = models.Filter(must=[models.FieldCondition(key="scope", match=models.MatchValue(value=scope))])
            requests = [
                models.QueryRequest(query=vec, using=name, filter=cond, limit=30, with_payload=False, with_vector=False)
                for name, vec in (("dense", vectors[n + i].tolist()), ("sparse", _sparse(q, True)))
            ]
            before = time.perf_counter()
            replies = client.query_batch_points(NAME, requests=requests, consistency=models.ReadConsistencyType.ALL)
            elapsed = (time.perf_counter() - before) * 1000
            scores: dict[int, float] = defaultdict(float)
            for reply in replies:
                for rank, hit in enumerate(reply.points, 1):
                    key = int(hit.id)
                    if key // n != scope:
                        raise ValueError("跨范围命中")
                    scores[key] += 1 / (60 + rank)
            ids = sorted(scores, key=scores.__getitem__, reverse=True)[:30]
            if len(ids) != 30:
                raise ValueError("候选不足")
            rows.append({"case": i, "kind": kind, "scope": scope, "ids": ids, "expected": scope * n + expected, "ms": elapsed})
        (out / f"{phase}.json").write_text(json.dumps(rows))
    client.close()


if __name__ == "__main__":
    _run(Path(sys.argv[1]), Path(sys.argv[2]), int(sys.argv[3]), int(sys.argv[4]), int(sys.argv[5]))
