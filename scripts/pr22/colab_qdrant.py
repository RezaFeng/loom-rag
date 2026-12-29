"""Colab 单机合成负载，测量有范围过滤的 Qdrant 磁盘双路召回。"""

import json
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from pathlib import Path

import numpy as np
from qdrant_client import QdrantClient, grpc, models

NAME = "pr22_colab"
BATCH = 1000
SCOPES = 1000


def _data(batch: int) -> tuple[np.ndarray, np.ndarray]:
    rng = np.random.default_rng(813026 + batch)
    dense = rng.integers(0, 256, (BATCH, 512), dtype=np.uint8).astype(np.float32)
    terms = rng.integers(0, 4096, (BATCH, 8)) + np.arange(8) * 4096
    return dense, terms


def _write(client: QdrantClient, batch: int) -> None:
    dense, terms = _data(batch)
    request = grpc.UpsertPoints(collection_name=NAME, wait=True)
    for offset in range(BATCH):
        point = request.points.add()
        point.id.num = batch * BATCH + offset
        point.payload["scope"].integer_value = offset % SCOPES
        vectors = point.vectors.vectors.vectors
        vectors["dense"].data.extend(dense[offset].tolist())
        vectors["sparse"].indices.data.extend(terms[offset].tolist())
        vectors["sparse"].data.extend([1.0] * 8)
    reply = client.grpc_points.Upsert(request, timeout=180)
    if reply.result.status != grpc.UpdateStatus.Completed:
        raise RuntimeError(reply.result.status)


def _measure(client: QdrantClient, count: int) -> None:
    import psutil  # type: ignore[import-untyped]

    actual = client.count(NAME, exact=True).count
    if actual != count:
        raise RuntimeError(actual, count)
    rng = np.random.default_rng(9001)
    rows = []
    for key in rng.integers(0, count, 64).tolist():
        batch, offset = divmod(key, BATCH)
        scope = offset % SCOPES
        dense, terms = _data(batch)
        query = dense[offset].copy()
        query[:64] = 128
        sparse = models.SparseVector(indices=terms[offset, :6].tolist(), values=[1.0] * 6)
        cond = models.Filter(must=[models.FieldCondition(key="scope", match=models.MatchValue(value=scope))])
        requests = [
            models.QueryRequest(query=vector, using=name, filter=cond, limit=30, with_payload=False, with_vector=False)
            for name, vector in [("dense", query.tolist()), ("sparse", sparse)]
        ]
        start = time.perf_counter()
        result = client.query_batch_points(NAME, requests=requests)
        ms = (time.perf_counter() - start) * 1000
        ids = [[int(hit.id) for hit in reply.points] for reply in result]
        if len(ids[0]) != 30 or any(i % SCOPES != scope for group in ids for i in group):
            raise RuntimeError(ids)
        rows.append([key, ms, ids[0][0] == key, ids[1][0] == key])
    disk = int(subprocess.check_output(["/usr/bin/du", "-sk", "storage"]).split()[0])
    report = {
        "count": actual,
        "disk_kib": disk,
        "available": psutil.virtual_memory().available,
        "latency": np.percentile([r[1] for r in rows], [50, 95, 99]).tolist(),
        "hits": np.sum(np.array(rows)[:, 2:], axis=0).tolist(),
    }
    sys.stdout.write(json.dumps(report) + "\n")
    sys.stdout.flush()
    Path(f"qd-{count}.json").write_text(json.dumps({"report": report, "rows": rows}), encoding="utf-8")


def _main() -> None:
    import psutil

    client = QdrantClient(host="127.0.0.1", prefer_grpc=True, check_compatibility=False, timeout=180)
    try:
        client.create_collection(
            NAME,
            shard_number=4,
            vectors_config={"dense": models.VectorParams(size=512, distance=models.Distance.DOT, datatype=models.Datatype.UINT8, on_disk=True)},
            sparse_vectors_config={"sparse": models.SparseVectorParams(index=models.SparseIndexParams(on_disk=True))},
            hnsw_config=models.HnswConfigDiff(m=0),
            optimizers_config=models.OptimizersConfigDiff(indexing_threshold=0, default_segment_number=2),
        )
        client.create_payload_index(NAME, field_name="scope", field_schema=models.PayloadSchemaType.INTEGER, wait=True)
        start = time.perf_counter()
        with ThreadPoolExecutor(max_workers=6) as pool:
            for offset in range(0, 100000, 100):
                list(pool.map(partial(_write, client), range(offset, offset + 100)))
                count = (offset + 100) * BATCH
                sys.stdout.write(f"{count} {time.perf_counter() - start:.2f} {psutil.virtual_memory().available // 2**20}\n")
                sys.stdout.flush()
                if count in (1000000, 10000000, 100000000):
                    _measure(client, count)
                if psutil.virtual_memory().available < 4 * 1024**3 or psutil.disk_usage(".").free < 12 * 1024**3:
                    raise MemoryError("resource limit")
    finally:
        client.close()


if __name__ == "__main__":
    _main()
