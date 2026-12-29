# -*- coding: utf-8 -*-
"""在独立 Qdrant 测试容器上执行 20,000 条多租户过滤双路混合检索基准。

注：历史 OpenSearch + Qdrant 分离方案 C 基线固定于提交 `bda954d`/`c813e5b`；PR23 退役 OpenSearch 后，本脚本收口为 Qdrant 单引擎。
"""

import asyncio
import json
import sys
import time
from pathlib import Path
from typing import Any
from uuid import uuid4

import numpy as np
from vectors import DIM, QUERIES, generate_vectors

from app.core.config import BaseConfig
from app.integrations.qdrant import QdrantHybridVectorStore
from app.integrations.vector_store import HybridVectorPoint, VectorCollectionTarget
from app.services.publication.indexer import build_chunk_doc_id
from app.utils.sparse_encoder import encode_document_sparse_terms, encode_query_sparse_terms

COUNT = 20000
BATCH = 128


async def _run() -> None:
    qd_port, directory = sys.argv[1:]
    output = Path(directory)
    await asyncio.to_thread(output.mkdir, exist_ok=True, parents=True)
    settings = BaseConfig(
        ENV="test",
        QDRANT_ENABLED=True,
        QDRANT_URL=f"http://127.0.0.1:{int(qd_port)}",
        VECTOR_DEFAULT_PROVIDER="qdrant",
    )
    store = QdrantHybridVectorStore.from_settings(settings)
    target = VectorCollectionTarget("pr22", str(uuid4()), 1, DIM, "synthetic", True)
    vectors, tenants, libraries, anchors, queries, _ = generate_vectors(COUNT)
    groups = tenants * 4 + libraries
    truth = []
    for vector, anchor in zip(queries, anchors, strict=True):
        candidates = np.flatnonzero(groups == groups[anchor])
        scores = vectors[candidates].astype(np.float64) @ vector.astype(np.float64)
        truth.append(candidates[np.argsort(-scores)[:10]].tolist())
    builds = [str(uuid4()) for _ in range(COUNT // 20)]
    summary: dict[str, Any] = {"collection": target.collection}

    try:
        await store.recreate_target(target)
        t0 = time.perf_counter()
        for start in range(0, COUNT, BATCH):
            end = min(start + BATCH, COUNT)
            points = []
            for idx in range(start, end):
                text = f"STD-{idx:05d} 测试切块内容 {idx}"
                points.append(
                    HybridVectorPoint(
                        point_id=build_chunk_doc_id(builds[idx // 20], idx % 20),
                        dense_vector=vectors[idx].tolist(),
                        sparse_vector=encode_document_sparse_terms(text),
                        tenant_id=target.tenant_id,
                        kb_id=target.kb_id,
                        generation=1,
                        doc_uid=f"doc-{idx // 20}",
                        doc_version=1,
                        build_uid=builds[idx // 20],
                        chunk_index=idx % 20,
                        tags=[f"tenant:{int(tenants[idx])}", f"kb:{int(libraries[idx])}"],
                    ),
                )
            await store.upsert_points(target, points)
        summary["write_seconds"] = round(time.perf_counter() - t0, 3)

        latencies: list[float] = []
        for i in range(QUERIES):
            anchor = int(anchors[i])
            tags = [f"tenant:{int(tenants[anchor])}", f"kb:{int(libraries[anchor])}"]
            q_sparse = encode_query_sparse_terms(f"STD-{anchor:05d}")
            qt0 = time.perf_counter()
            await store.search_hybrid(
                target,
                dense_vector=queries[i].tolist(),
                sparse_vector=q_sparse,
                limit=20,
                tag_filters=tags,
            )
            latencies.append((time.perf_counter() - qt0) * 1000.0)
        summary["p50_ms"] = round(float(np.percentile(latencies, 50)), 2)
        summary["p99_ms"] = round(float(np.percentile(latencies, 99)), 2)
        (output / "summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n")
    finally:
        await store.close()


if __name__ == "__main__":
    asyncio.run(_run())
