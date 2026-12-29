"""在独立的 OpenSearch 和 Qdrant 测试容器上执行 PR22 方案 C。"""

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
from app.integrations.opensearch import OpenSearchGateway, ensure_chunk_index
from app.integrations.qdrant import QdrantTarget, qdrant_session
from app.pipelines.contracts import QueryPlan
from app.retrieval.fusion_dpp import fuse_rrf
from app.retrieval.opensearch_recall import search_opensearch_bm25, search_opensearch_dense
from app.services.publication.indexer import build_chunk_doc_id

COUNT = 20000
BATCH = 128


async def _run() -> None:
    os_port, qd_port, directory = sys.argv[1:]
    output = Path(directory)
    await asyncio.to_thread(output.mkdir, exist_ok=True, parents=True)
    settings = BaseConfig(
        ENV="test", OPENSEARCH_HOSTS=[f"http://127.0.0.1:{int(os_port)}"], QDRANT_URL=f"http://127.0.0.1:{int(qd_port)}", VECTOR_DEFAULT_PROVIDER="qdrant"
    )
    gateway = OpenSearchGateway.from_settings(settings)
    target = QdrantTarget("pr22", str(uuid4()), 1, DIM, "synthetic", False, settings)
    vectors, tenants, libraries, anchors, queries, _ = generate_vectors(COUNT)
    groups = tenants * 4 + libraries
    truth = []
    for vector, anchor in zip(queries, anchors, strict=True):
        candidates = np.flatnonzero(groups == groups[anchor])
        scores = vectors[candidates].astype(np.float64) @ vector.astype(np.float64)
        truth.append(candidates[np.argsort(-scores)[:10]].tolist())
    builds = [str(uuid4()) for _ in range(COUNT // 20)]
    summary: dict[str, Any] = {"index": target.index, "collection": target.collection}

    async def write(start: int, end: int) -> None:
        entries = {}
        for i in range(start, end):
            build = builds[i // 20]
            key = build_chunk_doc_id(build, i % 20)
            text = f"继电保护安全规程 条款编号 RP{i:06d} 第{i % 20 + 1}条 断路器的动作时限为{i % 50 + 1}毫秒。"
            entries[key] = {
                "chunk_uid": str(i),
                "tenant_id": target.tenant_id,
                "kb_id": target.kb_id,
                "generation": 1,
                "build_uid": build,
                "chunk_index": i % 20,
                "doc_version": 1,
                "doc_uid": str(i // 20),
                "page_start": i % 20 + 1,
                "chunk_text": text,
                "raw_text": text,
                "tag_facets": [f"scope:{groups[i]}"],
                "dense_vec": vectors[i].tolist(),
            }
        await target.write(entries)
        body = []
        for key, entry in entries.items():
            body.extend([{"index": {"_index": target.index, "_id": key}}, entry])
        result = await gateway.bulk_write(body)
        if result.has_errors or len(result.succeeded_ids) != end - start:
            raise RuntimeError(result)

    async def query(i: int) -> dict:
        anchor = int(anchors[i])
        plan = QueryPlan(raw_query=f"RP{anchor:06d}", expanded_terms=[])
        params: dict[str, Any] = {
            "tenant_id": target.tenant_id,
            "kb_id": target.kb_id,
            "generation": 1,
            "qdrant": target,
            "query_plan": plan,
            "limit": 10,
            "tag_filters": [f"scope:{groups[anchor]}"],
        }
        begin = time.perf_counter()
        lexical, dense = await asyncio.gather(
            search_opensearch_bm25(gateway, **params), search_opensearch_dense(gateway, query_vector=queries[i].tolist(), **params)
        )
        fused = fuse_rrf([lexical, dense])
        elapsed = (time.perf_counter() - begin) * 1000
        if not lexical or int(lexical[0].chunk.chunk_uid) != anchor or not fused:
            raise RuntimeError(f"编号召回失败 {i}")
        for hit in lexical + dense:
            chunk = hit.chunk
            idx = int(chunk.chunk_uid)
            if (
                groups[idx] != groups[anchor]
                or chunk.build_uid != builds[idx // 20]
                or chunk.page_start != idx % 20 + 1
                or f"RP{idx:06d}" not in chunk.raw_text
            ):
                raise RuntimeError(f"证据错位或越界 {i}")
        ids = [int(hit.chunk.chunk_uid) for hit in dense]
        return {
            "ms": elapsed,
            "anchor": anchor,
            "dense": ids,
            "order": [hit.chunk.chunk_uid for hit in fused],
            "truth": truth[i],
            "first": fused[0].chunk.chunk_uid,
        }

    async with qdrant_session(settings):
        try:
            if not await gateway.ping():
                raise RuntimeError("OpenSearch 未就绪")
            await ensure_chunk_index(gateway, tenant_id=target.tenant_id, kb_id=target.kb_id, qdrant=target)
            begin = time.perf_counter()
            for start in range(0, COUNT, BATCH):
                await write(start, min(start + BATCH, COUNT))
            await gateway.refresh_index(index=target.index)
            summary["load_seconds"] = time.perf_counter() - begin
            if not await gateway.ping() or await gateway.count_documents(index=target.index) != COUNT:
                raise RuntimeError("词法索引核验失败")
            for phase in ("first", "warm", "warm2", "warm3"):
                rows = []
                begin = time.perf_counter()
                for start in range(0, QUERIES, 4):
                    rows.extend(await asyncio.gather(*(query(i) for i in range(start, start + 4))))
                elapsed = time.perf_counter() - begin
                (output / f"{phase}.json").write_text(json.dumps(rows))
                summary[phase] = {
                    "qps": len(rows) / elapsed,
                    "p50_p95_p99_ms": np.percentile([r["ms"] for r in rows], [50, 95, 99]).tolist(),
                    "dense_recall": sum(len(set(r["dense"]) & set(r["truth"])) for r in rows) / (10 * len(rows)),
                    "dense_valid": sum(len(set(r["dense"])) for r in rows),
                    "first_correct": sum(int(r["first"]) == r["anchor"] for r in rows),
                }
                (output / "summary.json").write_text(json.dumps(summary, indent=2))
        finally:
            await gateway.close()


if __name__ == "__main__":
    asyncio.run(_run())
