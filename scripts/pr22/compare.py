"""PR22 在隔离容器中对比真实双路召回、同一融合器、PG 过滤及正文来源。"""

import asyncio
import json
import math
import os
import sys
import time
from collections import Counter
from contextlib import AsyncExitStack
from pathlib import Path
from typing import Any
from uuid import NAMESPACE_DNS, UUID, uuid5

import asyncpg  # type: ignore[import-untyped]
import numpy as np
from qdrant_client import models

from app.core.config import BaseConfig
from app.integrations.opensearch import OpenSearchGateway, build_chunk_index_name, ensure_chunk_index
from app.integrations.qdrant import QdrantTarget, qdrant_session
from app.pipelines.contracts import RecallHit
from app.retrieval.fusion_dpp import fuse_adaptive_dbsf, fuse_rrf
from app.retrieval.opensearch_recall import hydrate_chunk_from_source, search_opensearch_anchor, search_opensearch_bm25, search_opensearch_dense
from app.retrieval.query_ops import analyze_query
from app.retrieval.text_tokens import tokenize_text
from app.services.publication.indexer import build_chunk_doc_id

TENANT, KB = "lab", "compare"
SCOPE = "access:public"
LIMIT = 20


def _sparse(text: str, query: bool = False) -> models.SparseVector:
    counts = Counter(tokenize_text(text))
    length = sum(counts.values())
    indices = [int.from_bytes(uuid5(NAMESPACE_DNS, t).bytes[:4], "little") for t in counts]
    values = [1.0 if query else 2.2 * f / (f + 1.2 * (0.25 + 0.75 * length / 900)) for f in counts.values()]
    return models.SparseVector(indices=indices, values=values)


class _Trial:
    def __init__(self, mode: str, folder: Path, output: Path) -> None:
        self.mode = mode
        self.out = output
        ports = {name: int(port) for name, port, _ in (s.split() for s in (output / "services").read_text().splitlines())}
        self.pg_port = ports["pg"]
        self.docs, self.cases = json.loads((folder / "dataset.json").read_text())
        self.vectors = np.load(folder / "vectors.npy")
        self.settings = BaseConfig(
            ENV="test",
            OPENSEARCH_HOSTS=[f"http://127.0.0.1:{ports.get('os', 0)}"],
            QDRANT_URL=f"http://127.0.0.1:{ports.get('qd', 0)}",
            VECTOR_DEFAULT_PROVIDER="opensearch" if mode == "A" else "qdrant",
            MODEL_EMBEDDING_DIMENSIONS=512,
        )
        self.os = OpenSearchGateway.from_settings(self.settings)
        self.target = QdrantTarget(TENANT, KB, 1, 512, "bge-small-zh", False, self.settings)
        self.split = self.target if mode == "C" else None
        self.index = self.target.index if self.split else build_chunk_index_name(TENANT, KB)
        self.sources = list(range(len(self.docs))) + [case[1] for case in self.cases] + list(range(80))
        self.initial = len(self.sources) - 80
        self.ids = [build_chunk_doc_id(str(uuid5(NAMESPACE_DNS, f"pr22-{i}")), 0) for i in range(len(self.sources))]
        self.entries = [self._entry(i) for i in range(len(self.sources))]
        self.pg: Any = None
        self.qd: Any = None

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
                host="127.0.0.1", port=self.pg_port, user="postgres", password=os.environ["PR22_PG_PASSWORD"], database="pr22", min_size=4, max_size=6
            )
        )
        await self.pg.execute(
            "CREATE TABLE evidence(id uuid PRIMARY KEY, build uuid, active boolean, scope text, code text, clause text, body jsonb); "
            "CREATE INDEX ON evidence(code,clause)"
        )
        if self.mode != "A":
            self.qd = await stack.enter_async_context(qdrant_session(self.settings))
        if self.mode == "D":
            await self.qd.create_collection(
                self.target.collection,
                vectors_config={"dense": models.VectorParams(size=512, distance=models.Distance.COSINE)},
                sparse_vectors_config={"sparse": models.SparseVectorParams(modifier=models.Modifier.IDF)},
            )
            for key in ("tags", "tenant_id", "kb_id", "generation"):
                await self.qd.create_payload_index(
                    self.target.collection, field_name=key, field_schema="integer" if key == "generation" else "keyword", wait=True
                )
        else:
            stack.push_async_callback(self.os.close)
            await ensure_chunk_index(self.os, tenant_id=TENANT, kb_id=KB, dimension=512, qdrant=self.split)

    async def _write(self, start: int, end: int) -> None:
        entries = {}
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
                    json.dumps(row, ensure_ascii=False) if self.mode == "D" else None,
                )
            )
            vector = self.vectors[self.sources[i]].tolist()
            if self.mode == "D":
                payload = {k: row[k] for k in ("tenant_id", "kb_id", "generation", "build_uid")}
                payload["tags"] = row["tag_facets"]
                sparse = _sparse(row["doc_title"] + " " + row["chunk_text"])
                points.append(models.PointStruct(id=key, vector={"dense": vector, "sparse": sparse}, payload=payload))
            else:
                entries[key] = {**row, "dense_vec": vector}
        await self.pg.copy_records_to_table("evidence", records=records)
        if self.mode == "D":
            result = await self.qd.upsert(self.target.collection, points=points, wait=True)
            if result.status != models.UpdateStatus.COMPLETED:
                raise RuntimeError(result.status)
            return
        if self.split:
            await self.split.write(entries)
        bulk = []
        for key, entry in entries.items():
            bulk.extend([{"index": {"_index": self.index, "_id": key}}, entry])
        res = await self.os.bulk_write(bulk)
        if res.has_errors or len(res.succeeded_ids) != end - start:
            raise RuntimeError(res)

    async def _visible(self, count: int) -> None:
        if self.mode != "D":
            await self.os.refresh_index(index=self.index)
            if await self.os.count_documents(index=self.index) != count:
                raise RuntimeError("OpenSearch 缺块")
        if self.qd and (await self.qd.count(self.target.collection, exact=True)).count != count:
            raise RuntimeError("Qdrant 缺点")
        if await self.pg.fetchval("SELECT count(*) FROM evidence") != count:
            raise RuntimeError("PG 记录不完整")

    async def _dual(self, plan: Any, vector: list[float]) -> list[list[RecallHit]]:
        filters = models.Filter(
            must=[
                models.FieldCondition(key=k, match=models.MatchValue(value=v))
                for k, v in (("tags", SCOPE), ("tenant_id", TENANT), ("kb_id", KB), ("generation", 1))
            ]
        )
        requests = [
            models.QueryRequest(query=q, using=name, filter=filters, limit=LIMIT, with_payload=False, with_vector=False)
            for name, q in (("sparse", _sparse(plan.raw_query, True)), ("dense", vector))
        ]
        replies = await self.qd.query_batch_points(self.target.collection, requests=requests, consistency=models.ReadConsistencyType.ALL)
        ids = list({UUID(str(point.id)) for reply in replies for point in reply.points})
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
            source = json.loads(record["body"])
            chunk = hydrate_chunk_from_source(source, fallback_tenant_id=TENANT, fallback_kb_id=KB)
            if chunk is None:
                raise ValueError("证据缺失")
            chunks[str(record["id"])] = chunk
            if plan.std_code and chunk.std_code == plan.std_code and (not plan.clause_no or plan.clause_no == chunk.heading_path):
                anchors.append(RecallHit(chunk=chunk, score=1.0, channel="anchor", protected=True, rank=len(anchors) + 1))
        routes = []
        for reply, channel in zip(replies, ("bm25", "dense"), strict=True):
            routes.append(
                [
                    RecallHit(chunk=chunks[str(p.id)], channel=channel, score=round((1 + p.score) / 2 if channel == "dense" else p.score, 6), rank=j)
                    for j, p in enumerate(reply.points, 1)
                ]
            )
        return [*routes, anchors]

    async def _query(self, j: int) -> dict[str, Any]:
        question, expected, kind = self.cases[j]
        begin = time.perf_counter()
        plan = analyze_query(question)
        vector = self.vectors[len(self.docs) + j].tolist()
        if self.mode == "D":
            routes = await self._dual(plan, vector)
        else:
            args: dict[str, Any] = {
                "query_plan": plan,
                "tenant_id": TENANT,
                "kb_id": KB,
                "generation": 1,
                "tag_filters": [SCOPE],
                "qdrant": self.split,
                "limit": LIMIT,
            }
            routes = list(
                await asyncio.gather(
                    search_opensearch_bm25(self.os, **args),
                    search_opensearch_dense(self.os, query_vector=vector, **args),
                    search_opensearch_anchor(self.os, **args),
                )
            )
        fused, metrics = fuse_adaptive_dbsf(routes, detected_tags=plan.detected_tags)
        keys = [UUID(h.chunk.chunk_uid) for h in fused]
        rows = await self.pg.fetch("SELECT id,build FROM evidence WHERE active AND scope=$1 AND id=ANY($2::uuid[])", SCOPE, keys)
        active = {str(r["id"]): str(r["build"]) for r in rows}
        hits = [h for h in fused if active.get(h.chunk.chunk_uid) == h.chunk.build_uid][:10]
        ms = (time.perf_counter() - begin) * 1000
        for h in hits:
            c = h.chunk
            i = int(c.doc_uid)
            if i >= len(self.docs) or self.ids[i] != c.chunk_uid or c.raw_text != self.docs[i][1] or c.page_start != i + 1 or SCOPE not in c.tag_facets:
                raise RuntimeError(f"越界或证据错位 {j}")
        order = [int(h.chunk.doc_uid) for h in hits]
        rrf = [int(h.chunk.doc_uid) for h in fuse_rrf(routes) if active.get(h.chunk.chunk_uid) == h.chunk.build_uid][:10]
        return {
            "id": j,
            "kind": kind,
            "expected": expected,
            "order": order,
            "rrf": rrf,
            "ms": ms,
            "method": metrics["method"],
            "discarded": len(keys) - len(rows),
        }

    async def run(self) -> None:
        async with AsyncExitStack() as stack:
            await self._init(stack)
            start = time.perf_counter()
            for i in range(0, self.initial, 128):
                await self._write(i, min(i + 128, self.initial))
            await self._visible(self.initial)
            summary: dict[str, Any] = {"load_s": time.perf_counter() - start, "count": self.initial}
            for phase in ("first", "warm1", "warm2", "writing"):
                records = []
                start = time.perf_counter()
                for j in range(0, len(self.cases), 4):
                    tasks = [self._query(k) for k in range(j, j + 4)]
                    if phase == "writing" and j % 32 == 0:
                        offset = self.initial + j // 4
                        batch, _ = await asyncio.gather(asyncio.gather(*tasks), self._write(offset, offset + 8))
                        records.extend(batch)
                    else:
                        records.extend(await asyncio.gather(*tasks))
                if phase == "writing":
                    await self._visible(self.initial + 80)
                summary[phase] = _summary(records, time.perf_counter() - start)
                (self.out / f"{phase}.json").write_text(json.dumps(records))
                (self.out / "summary.json").write_text(json.dumps(summary, indent=2))


def _summary(rows: list[dict], elapsed: float) -> dict:
    result = {
        "qps": len(rows) / elapsed,
        "latency": np.percentile([r["ms"] for r in rows], [50, 95, 99]).tolist(),
        "discarded": sum(r["discarded"] for r in rows),
    }
    for kind in ("cmrc", "clause", "pr09"):
        group = [r for r in rows if r["kind"] == kind]
        for field in ("order", "rrf"):
            ranks = [r[field].index(r["expected"]) + 1 for r in group if r["expected"] in r[field]]
            result[f"{kind}_{field}"] = {"top1": ranks.count(1), "top10": len(ranks), "ndcg": sum(1 / math.log2(rank + 1) for rank in ranks) / len(group)}
    return result


if __name__ == "__main__":
    asyncio.run(_Trial(sys.argv[1], Path(sys.argv[2]), Path(sys.argv[3])).run())
