"""同一候选逐字比对 PG JSONB 与 RustFS ZIP64 DocPack 回读。"""

import asyncio
import json
import os
import sys
import time
from collections import OrderedDict, defaultdict
from pathlib import Path
from typing import Any

import asyncpg  # type: ignore[import-untyped]
import boto3
import numpy as np
from botocore.config import Config

from app.core.executor import init_sync_executor, shutdown_sync_executor
from app.documents.docpack import DocPackIndex, DocPackRangeReader, build_indexed_zip64_docpack
from app.integrations.storage import RustFSClient

PACK = 100
BUCKET = "pr22-docpack"
CACHE = 32 * 1024**2


class _MeasuredStorage(RustFSClient):
    heads = 0
    ranges = 0
    transfer = 0

    async def head_object(self, bucket: str, key: str) -> dict[str, Any]:
        self.heads += 1
        return await super().head_object(bucket, key)

    async def get_object_range(self, bucket: str, key: str, start: int | None = None, end: int | None = None) -> bytes:
        self.ranges += 1
        data = await super().get_object_range(bucket, key, start, end)
        self.transfer += len(data)
        return data


class _Replay:
    def __init__(self, folder: Path, out: Path, scopes: int, storage: _MeasuredStorage, pg: Any) -> None:
        self.docs = json.loads((folder / "dataset.json").read_text())[0]
        self.n = len(self.docs)
        self.out = out
        self.scopes = scopes
        self.storage = storage
        self.pg = pg
        self.limit = asyncio.Semaphore(12)
        self.indices: dict[str, DocPackIndex] = {}
        self.cache: OrderedDict[str, bytes] = OrderedDict()
        self.cached = 0

    def _source(self, i: int) -> dict[str, Any]:
        scope, local = divmod(i, self.n)
        title, body, code, clause = self.docs[local]
        return {
            "chunk_uid": str(i),
            "chunk_index": local % PACK,
            "doc_uid": f"{scope}-{local // PACK}",
            "build_uid": f"b-{scope}-{local // PACK}",
            "page_start": local % PACK + 1,
            "doc_title": title,
            "chunk_text": body,
            "raw_text": body,
            "std_code": code,
            "heading_path": clause or "",
            "tag_facets": [f"scope:{scope}"],
        }

    async def load(self) -> None:
        await self.pg.execute("CREATE TABLE IF NOT EXISTS chunks(id int PRIMARY KEY, scope int, body jsonb)")
        count = await self.pg.fetchval("SELECT count(*) FROM chunks")
        if count == self.n * self.scopes and (self.out / "storage.json").exists():
            return
        if count:
            raise RuntimeError("使用空白实验库复跑")
        pg_s = pack_s = 0.0
        raw_size = stored = 0
        start_lsn = await self.pg.fetchval("SELECT pg_current_wal_insert_lsn()")
        for scope in range(self.scopes):
            rows = [self._source(i + scope * self.n) for i in range(self.n)]
            records = [(int(r["chunk_uid"]), scope, json.dumps(r, ensure_ascii=False)) for r in rows]
            raw_size += sum(len(r[2].encode()) for r in records)
            t = time.perf_counter()
            await self.pg.copy_records_to_table("chunks", records=records)
            pg_s += time.perf_counter() - t
            t = time.perf_counter()
            uploads = []
            for start in range(0, self.n, PACK):
                group = rows[start : start + PACK]
                build = group[0]["build_uid"]
                data = build_indexed_zip64_docpack(manifest={"build_uid": build}, dom_payload={}, chunks_payload=group)
                uploads.append(self.storage.put_object(BUCKET, build, data))
                stored += len(data)
            await asyncio.gather(*uploads)
            pack_s += time.perf_counter() - t
        pg_bytes = await self.pg.fetchval("SELECT pg_total_relation_size('chunks')")
        wal = await self.pg.fetchval("SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),$1)", start_lsn)
        stats = {
            "count": self.n * self.scopes,
            "raw": raw_size,
            "pg_bytes": pg_bytes,
            "pg_wal": int(wal),
            "packs_bytes": stored,
            "pg_copy_s": pg_s,
            "pack_put_s": pack_s,
        }
        (self.out / "storage.json").write_text(json.dumps(stats, indent=2))

    async def _pack(self, key: str, wanted: list[int], mode: str) -> dict[int, dict]:
        async with self.limit:
            data = self.cache.get(key)
            if data is not None:
                self.cache.move_to_end(key)
            else:
                index = None
                if mode != "plain":
                    if key not in self.indices:
                        self.indices[key] = await DocPackRangeReader.read_index(self.storage, BUCKET, key)
                    index = self.indices[key]
                data = await DocPackRangeReader.read_entry(self.storage, BUCKET, key, "chunks.json", index=index)
                if mode == "lru" and len(data) <= CACHE and key not in self.cache:
                    while self.cached + len(data) > CACHE:
                        self.cached -= len(self.cache.popitem(last=False)[1])
                    self.cache[key] = data
                    self.cached += len(data)
        chunks = json.loads(data)
        return {i: chunks[(i % self.n) % PACK] for i in wanted}

    async def _get(self, row: dict, mode: str, k: int) -> dict:
        ids = row["ids"][:k]
        groups = defaultdict(list)
        begin = time.perf_counter()
        if mode == "pg":
            result = await self.pg.fetch("SELECT id,body FROM chunks WHERE id=ANY($1::int[]) AND scope=$2", ids, row["scope"])
            found = {r["id"]: json.loads(r["body"]) for r in result}
        else:
            for i in ids:
                scope, offset = divmod(i, self.n)
                if scope != row["scope"]:
                    raise ValueError("越界")
                groups[f"b-{scope}-{offset // PACK}"].append(i)
            batches = await asyncio.gather(*(self._pack(key, keys, mode) for key, keys in groups.items()))
            found = {i: r for batch in batches for i, r in batch.items()}
        elapsed = (time.perf_counter() - begin) * 1000
        if [found[i] for i in ids] != [self._source(i) for i in ids]:
            raise ValueError("证据错位")
        return {"case": row["case"], "ms": elapsed, "packs": len(groups), "bytes": sum(len(json.dumps(r, ensure_ascii=False).encode()) for r in found.values())}

    async def replay(self, mode: str, k: int, cases: list[dict], name: str) -> None:
        self.storage.transfer = self.storage.ranges = self.storage.heads = 0
        results = []
        begin = time.perf_counter()
        for pos in range(0, len(cases), 4):
            results.extend(await asyncio.gather(*(self._get(row, mode, k) for row in cases[pos : pos + 4])))
        elapsed = time.perf_counter() - begin
        n = len(cases)
        report = {
            "mode": mode,
            "k": k,
            "phase": name,
            "queries": n,
            "qps": n / elapsed,
            "latency": np.percentile([r["ms"] for r in results], [50, 95, 99]).tolist(),
            "heads": self.storage.heads / n,
            "ranges": self.storage.ranges / n,
            "bytes": self.storage.transfer / n,
            "requested": sum(r["bytes"] for r in results) / n,
            "cache_bytes": self.cached,
        }
        (self.out / f"{mode}-{name}-{k}.json").write_text(json.dumps({"report": report, "rows": results}))
        sys.stderr.write(json.dumps(report) + "\n")


async def _main() -> None:
    folder, out, scopes, pg_port, fs_port, phase = sys.argv[1:]
    init_sync_executor(12)
    s3 = boto3.client(
        "s3",
        endpoint_url=f"http://127.0.0.1:{int(fs_port)}",
        aws_access_key_id=os.environ["RUSTFS_ACCESS_KEY"],
        aws_secret_access_key=os.environ["RUSTFS_SECRET_KEY"],
        region_name="us-east-1",
        config=Config(max_pool_connections=12, proxies={}),
    )
    if BUCKET not in [b["Name"] for b in s3.list_buckets()["Buckets"]]:
        s3.create_bucket(Bucket=BUCKET)
    storage = _MeasuredStorage(enabled=True, client=s3)
    try:
        async with asyncpg.create_pool(
            host="127.0.0.1", port=int(pg_port), user="postgres", password=os.environ["POSTGRES_PASSWORD"], database="pr22", min_size=4, max_size=4
        ) as pg:
            replay = _Replay(Path(folder), Path(out), int(scopes), storage, pg)
            if phase == "load":
                await replay.load()
                return
            cases = json.loads((Path(out) / "warm.json").read_text())[:128]
            for k in (10, 30):
                replay.indices.clear()
                replay.cache.clear()
                replay.cached = 0
                await replay.replay("pg", k, cases, "all")
                await replay.replay("plain", k, cases, "all")
                await replay.replay("index", k, cases, "fill")
                await replay.replay("index", k, cases, "all")
                await replay.replay("lru", k, cases, "fill")
                await replay.replay("lru", k, cases, "all")
                await replay.replay("lru", k, cases[:4] * 32, "hot")
    finally:
        await storage.close()
        shutdown_sync_executor()


if __name__ == "__main__":
    asyncio.run(_main())
