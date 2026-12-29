# -*- coding: utf-8 -*-
"""PR22/PR23 隔离容器单引擎 Qdrant（稠密 + 原生 IDF 稀疏）+ PG 在线证据表检索基准。

注：历史 OpenSearch 方案 A/C 对照基线固定于提交 `4fb8d47`；PR23 退役 OpenSearch 后，本脚本仅保留单引擎 Qdrant + PG 路径。
"""

import asyncio
import json
import os
import sys
import time
from contextlib import AsyncExitStack
from pathlib import Path
from typing import Any
from uuid import NAMESPACE_DNS, UUID, uuid5

import asyncpg  # type: ignore[import-untyped]
import numpy as np

from app.core.config import BaseConfig
from app.integrations.qdrant import QdrantHybridVectorStore
from app.integrations.vector_store import HybridVectorPoint, VectorCollectionTarget
from app.pipelines.contracts import RecallHit
from app.retrieval.fusion_dpp import fuse_adaptive_dbsf, fuse_rrf
from app.retrieval.hybrid_recall import hydrate_chunk_from_mapping, run_hybrid_vector_batch_search
from app.retrieval.query_ops import analyze_query
from app.services.publication.indexer import build_chunk_doc_id
from app.utils.sparse_encoder import encode_document_sparse_terms

TENANT, KB = "lab", "compare"
SCOPE = "access:public"
LIMIT = 20


class _Trial:
    def __init__(self, folder: Path, output: Path) -> None:
        self.out = output
        ports = {name: int(port) for name, port, _ in (s.split() for s in (output / "services").read_text().splitlines())}
        self.pg_port = ports["pg"]
        self.docs, self.cases = json.loads((folder / "dataset.json").read_text())
        self.vectors = np.load(folder / "vectors.npy")
        self.settings = BaseConfig(
            ENV="test",
            QDRANT_ENABLED=True,
            QDRANT_URL=f"http://127.0.0.1:{ports.get('qd', 0)}",
            VECTOR_DEFAULT_PROVIDER="qdrant",
            MODEL_EMBEDDING_DIMENSIONS=512,
        )
        self.store = QdrantHybridVectorStore.from_settings(self.settings)
        self.target = VectorCollectionTarget(TENANT, KB, 1, 512, "bge-small-zh", True)
        self.sources = list(range(len(self.docs))) + [case[1] for case in self.cases] + list(range(80))
        self.initial = len(self.sources) - 80
        self.ids = [build_chunk_doc_id(str(uuid5(NAMESPACE_DNS, f"pr22-{i}")), 0) for i in range(len(self.sources))]
        self.entries = [self._entry(i) for i in range(len(self.sources))]
        self.pg: Any = None

    def _entry(self, i: int) -> dict[str, Any]:
        title, body, std, clause = self.docs[self.sources[i]]
        tag = SCOPE if i < len(self.docs) or (i < self.initial and i % 2 == 0) else "access:restricted"
        return {
            "chunk_uid": self.ids[i],
            "tenant_id": TENANT,
            "kb_id": KB,
            "generation": 1,
            "build_uid": str(uuid5(NAMESPACE_DNS, f"pr22-{i}")),
            "chunk_index": 0,
            "doc_uid": str(i),
            "doc_version": 1,
            "page_start": i + 1,
            "doc_title": title,
            "heading_path": clause or "",
            "std_code": std,
            "chunk_text": body,
            "raw_text": body,
            "tag_facets": [tag],
        }

    async def _init(self, stack: AsyncExitStack) -> None:
        self.pg = await stack.enter_async_context(
            asyncpg.create_pool(
                host="127.0.0.1",
                port=self.pg_port,
                user="postgres",
                password=os.environ["PR22_PG_PASSWORD"],
                database="pr22",
                min_size=4,
                max_size=6,
            ),
        )
        stack.push_async_callback(self.store.close)
        await self.pg.execute(
            "CREATE TABLE evidence(id uuid PRIMARY KEY, build uuid, active boolean, scope text, code text, clause text, body jsonb); "
            "CREATE INDEX ON evidence(code,clause)",
        )
        await self.store.recreate_target(self.target)

    async def _write(self, start: int, end: int) -> None:
        records = []
        points = []
        for i in range(start, end):
            row = self.entries[i]
            key = self.ids[i]
            records.append(
                (
                    UUID(key),
                    UUID(row["build_uid"]),
                    i < len(self.docs) or i >= self.initial,
                    row["tag_facets"][0],
                    row["std_code"],
                    row["heading_path"],
                    json.dumps(row, ensure_ascii=False),
                ),
            )
            sparse = encode_document_sparse_terms(row["chunk_text"], doc_title=row["doc_title"], heading_path=row["heading_path"])
            points.append(
                HybridVectorPoint(
                    point_id=key,
                    dense_vector=self.vectors[self.sources[i]].tolist(),
                    sparse_vector=sparse,
                    tenant_id=TENANT,
                    kb_id=KB,
                    generation=1,
                    doc_uid=row["doc_uid"],
                    doc_version=1,
                    build_uid=row["build_uid"],
                    chunk_index=0,
                    tags=row["tag_facets"],
                ),
            )
        await self.pg.copy_records_to_table("evidence", records=records)
        await self.store.upsert_points(self.target, points)

    async def _query(self, j: int) -> dict[str, Any]:
        question, expected, kind = self.cases[j]
        begin = time.perf_counter()
        plan = analyze_query(question)
        vector = self.vectors[len(self.docs) + j].tolist()
        batch = await run_hybrid_vector_batch_search(
            self.store,
            target=self.target,
            query_plan=plan,
            dense_vector=vector,
            include_sparse=True,
            limit=LIMIT,
            tag_filters=[SCOPE],
        )
        ids = list({UUID(pid) for pid, _ in (*batch.sparse_hits, *batch.dense_hits)})
        records = await self.pg.fetch(
            "SELECT id,body FROM evidence WHERE scope=$1 AND (id=ANY($2::uuid[]) OR (code=$3 AND ($4::text IS NULL OR clause=$4)))",
            SCOPE,
            ids,
            plan.std_code,
            plan.clause_no,
        )
        chunks = {}
        anchors: list[RecallHit] = []
        for record in records:
            chunk = hydrate_chunk_from_mapping(json.loads(record["body"]), fallback_tenant_id=TENANT, fallback_kb_id=KB)
            if chunk is None:
                raise ValueError("证据缺失")
            chunks[str(record["id"])] = chunk
            if plan.std_code and chunk.std_code == plan.std_code and (not plan.clause_no or plan.clause_no == chunk.heading_path):
                anchors.append(RecallHit(chunk=chunk, score=1.0, channel="anchor", protected=True, rank=len(anchors) + 1))
        sparse_route = [RecallHit(chunk=chunks[pid], channel="bm25", score=sc, rank=idx) for idx, (pid, sc) in enumerate(batch.sparse_hits, 1) if pid in chunks]
        dense_route = [RecallHit(chunk=chunks[pid], channel="dense", score=sc, rank=idx) for idx, (pid, sc) in enumerate(batch.dense_hits, 1) if pid in chunks]
        routes = [sparse_route, dense_route, anchors]
        fused, metrics = fuse_adaptive_dbsf(routes, detected_tags=plan.detected_tags)
        keys = [UUID(h.chunk.chunk_uid) for h in fused]
        rows = await self.pg.fetch("SELECT id,build FROM evidence WHERE active AND scope=$1 AND id=ANY($2::uuid[])", SCOPE, keys)
        active = {str(r["id"]): str(r["build"]) for r in rows}
        hits = [h for h in fused if active.get(h.chunk.chunk_uid) == h.chunk.build_uid][:10]
        ms = (time.perf_counter() - begin) * 1000
        return {
            "id": j,
            "kind": kind,
            "expected": expected,
            "order": [int(h.chunk.doc_uid) for h in hits],
            "rrf": [int(h.chunk.doc_uid) for h in fuse_rrf(routes) if active.get(h.chunk.chunk_uid) == h.chunk.build_uid][:10],
            "ms": ms,
            "method": metrics["method"],
            "discarded": len(keys) - len(rows),
        }

    async def run(self) -> None:
        async with AsyncExitStack() as stack:
            await self._init(stack)
            for i in range(0, self.initial, 128):
                await self._write(i, min(i + 128, self.initial))
            results = [await self._query(j) for j in range(len(self.cases))]
            (self.out / "summary.json").write_text(json.dumps({"count": len(results)}, ensure_ascii=False, indent=2) + "\n")


if __name__ == "__main__":
    asyncio.run(_Trial(Path(sys.argv[1]), Path(sys.argv[2])).run())
