"""PR22 单节点、单引擎过滤召回实验，由 run.sh 创建隔离容器。"""

import concurrent.futures
import hashlib
import http.client
import json
import logging
import os
import sys
import threading
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import numpy as np
from vectors import DIM, QUERIES, SEED, generate_vectors

engine, address, size, directory = sys.argv[1:]
host, port = address.rsplit(":", 1)
if host != "127.0.0.1":
    raise ValueError(address)
n = int(size)
out = Path(directory)
K, M, EF_BUILD, EF_SEARCH = 10, 16, 128, 80
BATCH, WORKERS = 200, 4
NAME = "vector_lab"
QDRANT_SCAN_KB = int(os.getenv("LAB_QDRANT_SCAN_KB", "10000"))
local = threading.local()
FIELDS = ("tenant", "kb", "cohort")
logging.basicConfig(level=logging.INFO, format="%(message)s")
logger = logging.getLogger(__name__)
if n < 10000:
    raise ValueError("至少需要 10000 个向量才能区分 0.1% 与少于 K")


def _dumps(value: Any) -> bytes:
    return json.dumps(value, separators=(",", ":"), allow_nan=False).encode()


def _save(key: str, value: Any) -> None:
    (out / f"{engine}.{key}.json").write_text(json.dumps(value, indent=2) + "\n")


def _request(method: str, path: str, value: Any = None) -> dict:
    raw = value if isinstance(value, bytes) or value is None else _dumps(value)
    if not hasattr(local, "conn"):
        local.conn = http.client.HTTPConnection(host, int(port), timeout=65)
    try:
        local.conn.request(method, path, raw, {"Content-Type": "application/x-ndjson" if "_bulk" in path else "application/json"})
        response = local.conn.getresponse()
        body = response.read()
        if response.status >= 300:
            raise RuntimeError((path, response.status, body[:600]))
        result = json.loads(body)
        if engine == "milvus" and path.startswith("/v2/") and result.get("code") != 0:
            raise RuntimeError((path, result))
        return result
    except Exception:
        local.conn.close()
        raise


def _mv(path: str, **kwargs: Any) -> dict:
    return _request("POST", f"/v2/vectordb/{path}", {"collectionName": NAME, **kwargs})


def _qd(method: str, path: str = "", body: Any = None) -> dict:
    return _request(method, f"/collections/{NAME}{path}", body)


def _os_request(method: str, path: str = "", body: Any = None) -> dict:
    return _request(method, f"/{NAME}{path}", body)


def _wait(label: str, probe: Callable, seconds: int = 120, ignore_errors: bool = False) -> Any:
    start = time.perf_counter()
    last = None
    while time.perf_counter() - start < seconds:
        try:
            if result := probe():
                logger.info("%s %.3fs", label, time.perf_counter() - start)
                return result
        except (OSError, http.client.HTTPException, RuntimeError) as error:
            if not ignore_errors:
                raise
            last = str(error)
        time.sleep(0.25)
    raise TimeoutError((label, last))


def _generate() -> tuple:
    ids = np.arange(n, dtype=np.int64)
    vec, tenant, kb, anchors, queries, cohort = generate_vectors(n)
    # Anchors choose a cluster and filter scope only. Their vector coordinates are unused.
    scores = queries.astype(np.float64) @ vec.astype(np.float64).T
    filters: dict[str, list[dict[str, int]]] = {"all": [{} for _ in anchors], "5pct": [{"tenant": int(tenant[i]), "kb": int(kb[i])} for i in anchors]}
    for mode, size in (("10pct", n // 10), ("1pct", n // 100), ("0.1pct", n // 1000), ("empty", 0), ("few", 4)):
        filters[mode] = [{"cohort": size} for _ in anchors]
    top: dict[str, list[list[int]]] = {}
    for mode, scopes in filters.items():
        top[mode] = []
        for i, scope in enumerate(scopes):
            eligible = ids
            if "tenant" in scope:
                eligible = ids[(tenant == scope["tenant"]) & (kb == scope["kb"])]
            elif "cohort" in scope:
                eligible = ids[cohort < scope["cohort"]]
            row_scores = scores[i, eligible]
            if len(eligible) > K:
                part_idx = np.argpartition(-row_scores, K - 1)[:K]
                ordered_part = part_idx[np.lexsort((part_idx, -row_scores[part_idx]))]
                top[mode].append(eligible[ordered_part].tolist())
            else:
                ordered = np.argsort(-row_scores, kind="stable")
                top[mode].append(eligible[ordered[:K]].tolist())
    if vec.dtype != np.float32 or queries.dtype != np.float32 or np.any(np.all(queries == vec[anchors], axis=1)):
        raise ValueError("invalid independent float32 queries")
    hashes = {
        key: hashlib.sha256(value.tobytes()).hexdigest()
        for key, value in (("vectors_f32", vec), ("queries_f32", queries), ("tenant_i64", tenant), ("kb_i64", kb), ("cohort_i64", cohort))
    }
    _save(
        "dataset",
        {
            "n": n,
            "dimension": DIM,
            "seed": SEED,
            "queries": QUERIES,
            "hashes": hashes,
            "filters": filters,
            "anchors": anchors.tolist(),
            "top10": top,
            "numpy": np.__version__,
            "python": sys.version.split()[0],
        },
    )
    return vec, tenant, kb, cohort, filters, queries, top


def _create() -> None:
    if engine == "milvus":
        fields = [
            {"fieldName": "id", "dataType": "Int64", "isPrimary": True},
            {"fieldName": "vector", "dataType": "FloatVector", "elementTypeParams": {"dim": str(DIM)}},
        ]
        fields.extend({"fieldName": field, "dataType": "Int64"} for field in FIELDS)
        _mv(
            "collections/create",
            schema={"fields": fields, "autoId": False, "enableDynamicField": False},
            params={"shardsNum": "1", "consistencyLevel": "Strong"},
            indexParams=[
                {"fieldName": "vector", "indexName": "ann", "indexType": "HNSW", "metricType": "IP", "params": {"M": M, "efConstruction": EF_BUILD}},
                *({"fieldName": field, "indexName": field, "indexType": "INVERTED"} for field in FIELDS),
            ],
        )
        _wait("empty collection loaded", lambda: _mv("collections/get_load_state")["data"]["loadState"] == "LoadStateLoaded")
        _save("schema", _mv("collections/describe"))
    elif engine == "qdrant":
        _qd(
            "PUT",
            body={
                "vectors": {"size": DIM, "distance": "Dot"},
                "shard_number": 1,
                "hnsw_config": {"m": M, "ef_construct": EF_BUILD, "full_scan_threshold": QDRANT_SCAN_KB, "max_indexing_threads": 2},
                "optimizers_config": {"default_segment_number": 1, "indexing_threshold": 0, "max_optimization_threads": 1},
            },
        )
        for field in FIELDS:
            _qd("PUT", "/index?wait=true", {"field_name": field, "field_schema": "integer"})
    else:
        _os_request(
            "PUT",
            body={
                "settings": {
                    "index.knn": True,
                    "index.number_of_shards": 1,
                    "index.number_of_replicas": 0,
                    "index.refresh_interval": "-1",
                    "index.knn.advanced.filtered_exact_search_threshold": 1,
                },
                "mappings": {
                    "properties": {
                        **{field: {"type": "integer"} for field in FIELDS},
                        "vector": {
                            "type": "knn_vector",
                            "dimension": DIM,
                            "method": {"engine": "faiss", "name": "hnsw", "space_type": "innerproduct", "parameters": {"m": M, "ef_construction": EF_BUILD}},
                        },
                    }
                },
            },
        )
        _save("schema", _os_request("GET"))


def _insert(batch: list[dict]) -> None:
    if engine == "milvus":
        response = _mv("entities/insert", data=batch)
        if response["data"]["insertCount"] != len(batch):
            raise RuntimeError(response)
    elif engine == "qdrant":
        points = [{"id": row["id"], "vector": row["vector"], "payload": {key: row[key] for key in FIELDS}} for row in batch]
        response = _qd("PUT", "/points?wait=true", {"points": points})
        if response["result"]["status"] != "completed":
            raise RuntimeError(response)
    else:
        body = (
            b"\n".join(line for row in batch for line in (_dumps({"index": {"_id": row["id"]}}), _dumps({key: row[key] for key in ("vector", *FIELDS)})))
            + b"\n"
        )
        response = _os_request("POST", "/_bulk?filter_path=errors,items.*.error", body)
        if response["errors"]:
            raise RuntimeError(response)


def _publish() -> None:
    if engine == "milvus":
        _save("flush", _mv("collections/flush"))

        def _indexed() -> bool:
            response = _mv("indexes/describe", indexName="ann")
            _save("index", response)
            index = response["data"][0]
            return index.get("indexState") == "Finished" and int(index.get("indexedRows", 0)) >= n

        _wait("HNSW indexed rows", _indexed)
    elif engine == "qdrant":
        _qd("PATCH", body={"optimizers_config": {"indexing_threshold": 10}})

        def _indexed() -> bool:
            result = _qd("GET")["result"]
            _save("index", result)
            return result["status"] == "green" and result["indexed_vectors_count"] >= n

        _wait("HNSW indexed rows", _indexed)
    else:
        _save("segments_before_merge", _os_request("GET", "/_segments"))
        _save("merge", _os_request("POST", "/_forcemerge?max_num_segments=1"))
        _save("segments", _os_request("GET", "/_segments"))
        _save("knn_stats", _request("GET", "/_plugins/_knn/stats"))


def _visible_count() -> int:
    if engine == "milvus":
        return int(_mv("entities/query", outputFields=["count(*)"], consistencyLevel="Strong")["data"][0]["count(*)"])
    if engine == "qdrant":
        return _qd("POST", "/points/count", {"exact": True})["result"]["count"]
    return _os_request("GET", "/_count")["count"]


def _search_body(vector: list, scope: dict) -> tuple[str, bytes]:
    if engine == "milvus":
        body = {
            "collectionName": NAME,
            "data": [vector],
            "annsField": "vector",
            "limit": K,
            "searchParams": {"metricType": "IP", "params": {"ef": EF_SEARCH}},
            "outputFields": ["tenant", "kb"],
            "consistencyLevel": "Strong",
        }
        if scope:
            body["filter"] = f"cohort < {scope['cohort']}" if "cohort" in scope else f"tenant == {scope['tenant']} and kb == {scope['kb']}"
        return "/v2/vectordb/entities/search", _dumps(body)
    if engine == "qdrant":
        body = {"query": vector, "limit": K, "params": {"hnsw_ef": EF_SEARCH, "exact": False}, "with_payload": ["tenant", "kb"]}
        if scope:
            body["filter"] = {
                "must": [{"key": key, "range": {"lt": value}} if key == "cohort" else {"key": key, "match": {"value": value}} for key, value in scope.items()]
            }
        return f"/collections/{NAME}/points/query", _dumps(body)
    knn = {"vector": vector, "k": K, "method_parameters": {"ef_search": EF_SEARCH}}
    if scope:
        knn["filter"] = {"bool": {"filter": [{"range": {key: {"lt": value}}} if key == "cohort" else {"term": {key: value}} for key, value in scope.items()]}}
    return f"/{NAME}/_search", _dumps({"size": K, "_source": False, "fields": ["tenant", "kb"], "query": {"knn": {"vector": knn}}})


def _query(payload: tuple[str, bytes]) -> tuple[float, list]:
    path, body = payload
    start = time.perf_counter()
    response = _request("POST", path, body)
    elapsed = (time.perf_counter() - start) * 1000
    if engine == "milvus":
        hits = [(int(r["id"]), int(r["tenant"]), int(r["kb"])) for r in response["data"]]
    elif engine == "qdrant":
        hits = [(int(r["id"]), int(r["payload"]["tenant"]), int(r["payload"]["kb"])) for r in response["result"]["points"]]
    else:
        if response["timed_out"] or response["_shards"]["failed"]:
            raise RuntimeError(response)
        hits = [(int(r["_id"]), int(r["fields"]["tenant"][0]), int(r["fields"]["kb"][0])) for r in response["hits"]["hits"]]
    return elapsed, hits


def _measure(mode: str, payloads: list, scopes: list, truth: list, tenant: np.ndarray, kb: np.ndarray, cohort: np.ndarray) -> dict[str, Any]:
    with concurrent.futures.ThreadPoolExecutor(max_workers=WORKERS) as pool:
        start = time.perf_counter()
        responses = list(pool.map(_query, payloads))
        wall = time.perf_counter() - start
    rows: list[dict[str, Any]] = []
    for i, (elapsed, hits) in enumerate(responses):
        scope = scopes[i]
        valid = set()
        leaks = 0
        for idx, stored_tenant, stored_kb in hits:
            if (
                not 0 <= idx < n
                or (tenant[idx], kb[idx]) != (stored_tenant, stored_kb)
                or ("tenant" in scope and (stored_tenant, stored_kb) != (scope["tenant"], scope["kb"]))
                or ("cohort" in scope and cohort[idx] >= scope["cohort"])
            ):
                leaks += 1
            else:
                valid.add(idx)
        expected = set(truth[i])
        rows.append(
            {
                "query": i,
                "ms": elapsed,
                "hits": hits,
                "valid": len(valid),
                "expected": len(expected),
                "leaks": leaks,
                "correct": len(valid & expected),
                "duplicates": len(hits) - leaks - len(valid),
            }
        )
    _save(f"{mode}.queries", rows)
    total = sum(row["expected"] for row in rows)
    p50, p95, p99 = np.percentile([row["ms"] for row in rows], [50, 95, 99]).tolist()
    return {
        "recall_at_10": sum(row["correct"] for row in rows) / total if total else None,
        "p50_ms": p50,
        "p95_ms": p95,
        "p99_ms": p99,
        "qps": len(rows) / wall,
        "wall_s": wall,
        "valid": sum(row["valid"] for row in rows),
        "expected": total,
        "leaks": sum(row["leaks"] for row in rows),
        "duplicates": sum(row["duplicates"] for row in rows),
    }


def _write_background(vectors: np.ndarray, stop: threading.Event, started: threading.Event) -> int:
    # 独立租户持续写入，保持所有过滤查询的精确真值不变。
    count = 0
    while not stop.is_set():
        rows = [{"id": n + count + i, "tenant": 5, "kb": 4, "cohort": n, "vector": v} for i, v in enumerate(vectors[:16].tolist())]
        _insert(rows)
        if engine == "opensearch":
            _os_request("POST", "/_refresh")
        count += len(rows)
        started.set()
        stop.wait(0.05)
    return count


def _main() -> None:
    vec, tenant, kb, cohort, filters, queries, truth = _generate()
    if engine == "milvus":
        version = _wait("REST ready", lambda: _mv("collections/list"), ignore_errors=True)
        version["image_tag"] = "v2.5.6"
    else:
        version = _wait("REST ready", lambda: _request("GET", "/"), ignore_errors=True)
    _save("version", version)
    _create()

    def _insert_slice(start: int) -> float:
        end = min(start + BATCH, n)
        batch = [
            {"id": i, "vector": v, "tenant": int(tenant[i]), "kb": int(kb[i]), "cohort": int(cohort[i])}
            for i, v in zip(range(start, end), vec[start:end].tolist(), strict=True)
        ]
        begin = time.perf_counter()
        _insert(batch)
        return time.perf_counter() - begin

    write_start = time.perf_counter()
    with concurrent.futures.ThreadPoolExecutor(max_workers=WORKERS) as pool:
        batch_times = list(pool.map(_insert_slice, range(0, n, BATCH)))
    done = time.perf_counter()
    _save("batches", batch_times)
    logger.info("write complete %.3fs", done - write_start)
    # Baseline visibility precedes index-only publication when the engine permits it.
    before = _visible_count()
    if engine == "opensearch":
        _save("refresh", _os_request("POST", "/_refresh"))
    _wait("all written rows visible by count", lambda: _visible_count() == n)
    count_visible = time.perf_counter()
    publish_begin = time.perf_counter()
    _publish()
    ready = time.perf_counter()
    _wait("all rows visible", lambda: _visible_count() == n)
    visible = time.perf_counter()
    if engine == "opensearch":
        for mode, scopes in filters.items():
            if "cohort" in scopes[0]:
                size = scopes[0]["cohort"]
                count = _os_request("POST", "/_count", {"query": {"range": {"cohort": {"lt": size}}}})
                if count["count"] != size:
                    raise RuntimeError(f"invalid filtered population for {mode}")
    summary = {
        "engine": engine,
        "version": version,
        "n": n,
        "dimension": DIM,
        "k": K,
        "m": M,
        "ef_construction": EF_BUILD,
        "ef_search": EF_SEARCH,
        "queries": QUERIES,
        "batch": BATCH,
        "cpu_limit": 2,
        "ram_gib_limit": 2,
        "write_wall_s": done - write_start,
        "write_api_s": sum(batch_times),
        "write_rows_per_s": n / (done - write_start),
        "visible_before_publish": before,
        "post_write_count_visible_s": count_visible - done,
        "publish_s": ready - publish_begin,
        "post_write_indexed_and_visible_s": visible - done,
    }
    if engine == "qdrant":
        summary["full_scan_threshold_kb"] = QDRANT_SCAN_KB
    if engine == "milvus":
        summary["query_consistency"] = "Strong"
        summary["visibility_consistency"] = "Strong"
    _save("summary", summary)
    payloads = {mode: [_search_body(v, scope) for v, scope in zip(queries.tolist(), scopes, strict=True)] for mode, scopes in filters.items()}
    for phase in ("first", "warm", "writing"):
        stop = threading.Event()
        started = threading.Event()
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as writer:
            if phase == "writing":
                job = writer.submit(_write_background, vec, stop, started)
            try:
                if phase == "writing" and not started.wait(30):
                    raise TimeoutError("background writer")
                for mode, requests in payloads.items():
                    if phase == "writing" and mode == "all":
                        continue
                    key = f"{phase}.{mode}"
                    result = _measure(key, requests, filters[mode], truth[mode], tenant, kb, cohort)
                    summary[key] = result
                    _save("summary", summary)
                    logger.info("%s %s", key, result)
                    if result["leaks"] or result["duplicates"]:
                        raise RuntimeError(f"invalid result {key}")
            finally:
                stop.set()
                if phase == "writing":
                    summary["extra_rows"] = job.result()
        _save("summary", summary)
    _wait("final row count", lambda: _visible_count() == n + summary["extra_rows"])


if __name__ == "__main__":
    _main()
