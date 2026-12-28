# -*- coding: utf-8 -*-
"""PR14 内存 OpenSearch 网关测试替身（严格仅限 tests/ 显式注入，支持 BM25、k-NN、filter、must_not、update_by_query）。"""

from __future__ import annotations

import copy
import json
import math
from typing import Any

from app.integrations.opensearch import BulkClassification, OpenSearchGateway
from app.retrieval.text_tokens import compute_lexical_tf, tokenize_text


def _field_values(doc: dict[str, Any], field: str) -> list[Any]:
    """提取文档字段值列表（统一标量与数组，兼容 .keyword 后缀）。"""
    clean_field = field[:-8] if field.endswith(".keyword") else field
    val = doc.get(clean_field)
    if val is None:
        return []
    if isinstance(val, list):
        return val
    return [val]


def _matches_clause(doc: dict[str, Any], clause: dict[str, Any]) -> bool:
    """递归评估 OpenSearch 查询/过滤子句是否命中文档。"""
    if not clause or "match_all" in clause:
        return True

    if "term" in clause:
        for field, raw in clause["term"].items():
            target = raw.get("value") if isinstance(raw, dict) else raw
            vals = _field_values(doc, field)
            return target in vals or str(target) in {str(v) for v in vals}

    if "terms" in clause:
        for field, raw_targets in clause["terms"].items():
            targets = raw_targets if isinstance(raw_targets, list) else [raw_targets]
            target_strs = {str(t) for t in targets}
            vals = _field_values(doc, field)
            return any(v in targets or str(v) in target_strs for v in vals)

    if "range" in clause:
        for field, bounds in clause["range"].items():
            vals = _field_values(doc, field)
            if not vals:
                return False
            num = vals[0]
            if not isinstance(num, (int, float)):
                return False
            if "gte" in bounds and num < bounds["gte"]:
                return False
            if "gt" in bounds and num <= bounds["gt"]:
                return False
            if "lte" in bounds and num > bounds["lte"]:
                return False
            if "lt" in bounds and num >= bounds["lt"]:
                return False
        return True

    if "bool" in clause:
        bool_q = clause["bool"]
        for item in bool_q.get("must", []) or []:
            if not _matches_clause(doc, item):
                return False
        for item in bool_q.get("filter", []) or []:
            if not _matches_clause(doc, item):
                return False
        for item in bool_q.get("must_not", []) or []:
            if _matches_clause(doc, item):
                return False
        shoulds = bool_q.get("should", []) or []
        min_should = int(bool_q.get("minimum_should_match", 0) or 0)
        if shoulds and min_should > 0:
            matched = sum(1 for item in shoulds if _matches_clause(doc, item))
            if matched < min_should:
                return False
        return True

    if "knn" in clause:
        for spec in clause["knn"].values():
            flt = spec.get("filter")
            if isinstance(flt, dict):
                return _matches_clause(doc, flt)
        return True

    if "match_phrase" in clause:
        for field, raw in clause["match_phrase"].items():
            query = str(raw.get("query") if isinstance(raw, dict) else raw).strip().lower()
            if not query:
                continue
            text = " ".join(str(v) for v in _field_values(doc, field)).lower()
            if query in text:
                return True
        return False

    if "match" in clause:
        for field, raw in clause["match"].items():
            query = str(raw.get("query") if isinstance(raw, dict) else raw).strip()
            q_tokens = set(tokenize_text(query))
            if not q_tokens:
                continue
            text = " ".join(str(v) for v in _field_values(doc, field))
            doc_tokens = set(tokenize_text(text))
            if q_tokens & doc_tokens:
                return True
        return False

    if "multi_match" in clause:
        mm = clause["multi_match"]
        query = str(mm.get("query") or "").strip()
        q_tokens = set(tokenize_text(query))
        if not q_tokens:
            return False
        fields = mm.get("fields") or ["chunk_text", "doc_title", "heading_path"]
        for raw_field in fields:
            fname = str(raw_field).split("^", 1)[0]
            text = " ".join(str(v) for v in _field_values(doc, fname))
            if q_tokens & set(tokenize_text(text)):
                return True
        return False

    return True


def _score_clause(doc: dict[str, Any], clause: dict[str, Any]) -> float:
    """为 BM25 / 短语 / 词项 / k-NN 子句计算确定性相关性得分。"""
    if not clause:
        return 0.0
    if "match_all" in clause:
        return 1.0

    if "knn" in clause:
        for field, spec in clause["knn"].items():
            qvec = spec.get("vector") or []
            dvec = doc.get(field) or []
            if not isinstance(qvec, list) or not isinstance(dvec, list) or len(qvec) != len(dvec) or not qvec:
                return 0.0
            dot = sum(float(a) * float(b) for a, b in zip(qvec, dvec, strict=False))
            nq = math.sqrt(sum(float(a) * float(a) for a in qvec))
            nd = math.sqrt(sum(float(b) * float(b) for b in dvec))
            if nq <= 1e-12 or nd <= 1e-12:
                return 0.0
            cos = dot / (nq * nd)
            return round(cos, 6) if cos > 0.12 else 0.0

    if "term" in clause:
        for raw in clause["term"].values():
            boost = float(raw.get("boost", 1.0)) if isinstance(raw, dict) else 1.0
            if _matches_clause(doc, clause):
                return boost
        return 0.0

    if "match_phrase" in clause:
        for field, raw in clause["match_phrase"].items():
            query = str(raw.get("query") if isinstance(raw, dict) else raw).strip().lower()
            boost = float(raw.get("boost", 1.0)) if isinstance(raw, dict) else 1.0
            if not query:
                return 0.0
            text = " ".join(str(v) for v in _field_values(doc, field)).lower()
            if query in text:
                return 2.5 * boost
        return 0.0

    if "match" in clause:
        for field, raw in clause["match"].items():
            query = str(raw.get("query") if isinstance(raw, dict) else raw).strip()
            boost = float(raw.get("boost", 1.0)) if isinstance(raw, dict) else 1.0
            q_tokens = tokenize_text(query)
            if not q_tokens:
                return 0.0
            text = " ".join(str(v) for v in _field_values(doc, field))
            tf = compute_lexical_tf(text)
            overlap = sum(tf.get(tok, 0.0) for tok in set(q_tokens))
            if overlap <= 0.0:
                return 0.0
            return round(overlap * boost * 2.0, 6)

    if "multi_match" in clause:
        mm = clause["multi_match"]
        query = str(mm.get("query") or "").strip()
        mm_type = str(mm.get("type") or "best_fields")
        q_tokens = tokenize_text(query)
        if not q_tokens:
            return 0.0
        fields = mm.get("fields") or ["chunk_text", "doc_title", "heading_path"]
        field_scores: list[float] = []
        lowered_q = query.lower()
        for raw_field in fields:
            parts = str(raw_field).split("^", 1)
            fname = parts[0]
            weight = float(parts[1]) if len(parts) > 1 else 1.0
            text = " ".join(str(v) for v in _field_values(doc, fname))
            if mm_type == "phrase":
                if lowered_q and lowered_q in text.lower():
                    field_scores.append(2.5 * weight)
            else:
                tf = compute_lexical_tf(text)
                overlap = sum(tf.get(tok, 0.0) for tok in set(q_tokens))
                if overlap > 0.0:
                    field_scores.append(overlap * weight * 2.0)
        if not field_scores:
            return 0.0
        return round(max(field_scores) if mm_type == "best_fields" else sum(field_scores), 6)

    if "bool" in clause:
        bool_q = clause["bool"]
        total = 0.0
        for item in bool_q.get("must", []) or []:
            total += _score_clause(doc, item)
        for item in bool_q.get("should", []) or []:
            total += _score_clause(doc, item)
        if total <= 0.0 and not bool_q.get("should") and not bool_q.get("must"):
            return 1.0
        return round(total, 6)

    return 0.0


class InMemoryOpenSearchGateway(OpenSearchGateway):
    """仅供 tests/ 显式注入的内存 OpenSearch 网关替身，完全遵循 OpenSearchGateway 接口契约。"""

    def __init__(self, *, healthy: bool = True, server_major_version: int = 3) -> None:
        """初始化内存 OpenSearch 网关测试替身。"""
        super().__init__(hosts=["http://fake-opensearch.local:9200"])
        self.healthy = healthy
        self._server_major_version = server_major_version
        self._indices: dict[str, dict[str, Any]] = {}
        self._docs: dict[str, dict[str, dict[str, Any]]] = {}
        self.search_history: list[dict[str, Any]] = []
        self.update_history: list[dict[str, Any]] = []
        self.delete_history: list[dict[str, Any]] = []

    def reset(self) -> None:
        """清空全部内存索引、文档与调用历史。"""
        self._indices.clear()
        self._docs.clear()
        self.search_history.clear()
        self.update_history.clear()
        self.delete_history.clear()
        self.healthy = True

    def list_index_docs(self, index: str) -> list[dict[str, Any]]:
        """测试断言辅助：返回指定索引当前全部文档副本。"""
        return [copy.deepcopy(doc) for doc in self._docs.get(index, {}).values()]

    async def detect_server_major_version(self) -> int:
        """返回模拟的 OpenSearch 服务端主版本号。"""
        return int(self._server_major_version or 3)

    async def ping(self) -> bool:
        """返回模拟的集群健康探测结果。"""
        return bool(self.healthy)

    async def close(self) -> None:
        """关闭测试替身连接（空操作）。"""
        return None

    async def ensure_index(self, *, index: str, body: dict[str, Any]) -> bool:
        """按需创建内存索引并返回是否新建。"""
        if index in self._indices:
            return False
        self._indices[index] = copy.deepcopy(body)
        self._docs.setdefault(index, {})
        return True

    async def refresh_index(self, *, index: str) -> dict[str, Any]:
        """刷新指定内存索引并返回模拟分片状态。"""
        self._docs.setdefault(index, {})
        return {"_shards": {"total": 1, "successful": 1, "failed": 0}}

    async def delete_index(self, *, index: str) -> bool:
        """删除指定内存索引并返回是否存在。"""
        existed = index in self._indices or index in self._docs
        self._indices.pop(index, None)
        self._docs.pop(index, None)
        return existed

    async def bulk_write(self, body: list[dict[str, Any]] | str, refresh: bool | str = False) -> BulkClassification:
        """批量写入或删除内存索引文档。"""
        del refresh
        lines = [json.loads(line) for line in body.splitlines() if line.strip()] if isinstance(body, str) else list(body)

        succeeded_ids: list[str] = []
        idx = 0
        while idx < len(lines):
            meta = lines[idx]
            idx += 1
            if "index" in meta or "create" in meta:
                op = "index" if "index" in meta else "create"
                spec = meta[op]
                index_name = str(spec["_index"])
                doc_id = str(spec["_id"])
                source = copy.deepcopy(lines[idx]) if idx < len(lines) else {}
                idx += 1
                self._indices.setdefault(index_name, {})
                self._docs.setdefault(index_name, {})[doc_id] = source
                succeeded_ids.append(doc_id)
            elif "delete" in meta:
                spec = meta["delete"]
                index_name = str(spec["_index"])
                doc_id = str(spec["_id"])
                self._docs.setdefault(index_name, {}).pop(doc_id, None)
                succeeded_ids.append(doc_id)
        return BulkClassification(succeeded_ids=succeeded_ids, retryable_failures=[], permanent_failures=[])

    async def delete_by_query(
        self,
        *,
        index: str,
        body: dict[str, Any],
        refresh: bool = True,
    ) -> dict[str, Any]:
        """按查询条件删除内存索引文档并记录删除历史。"""
        del refresh
        self.delete_history.append({"index": index, "body": copy.deepcopy(body)})
        bucket = self._docs.get(index)
        if bucket is None:
            return {"deleted": 0, "not_found": True}
        query = body.get("query") or {"match_all": {}}
        to_delete = [doc_id for doc_id, doc in bucket.items() if _matches_clause(doc, query)]
        for doc_id in to_delete:
            bucket.pop(doc_id, None)
        return {"deleted": len(to_delete)}

    async def update_by_query(
        self,
        *,
        index: str,
        body: dict[str, Any],
        refresh: bool = True,
    ) -> dict[str, Any]:
        """按查询条件更新内存索引文档的标签字段并记录更新历史。"""
        del refresh
        self.update_history.append({"index": index, "body": copy.deepcopy(body)})
        bucket = self._docs.get(index)
        if bucket is None:
            return {"updated": 0, "not_found": True}
        query = body.get("query") or {"match_all": {}}
        script = body.get("script") or {}
        params = script.get("params") or {}
        updated = 0
        for doc in bucket.values():
            if not _matches_clause(doc, query):
                continue
            if "tags" in params:
                doc["tag_facets"] = list(params["tags"])
            elif "tag_facets" in params:
                doc["tag_facets"] = list(params["tag_facets"])
            updated += 1
        return {"updated": updated}

    async def count_documents(
        self,
        *,
        index: str,
        body: dict[str, Any] | None = None,
    ) -> int:
        """统计内存索引中匹配条件的文档数量。"""
        bucket = self._docs.get(index)
        if bucket is None:
            return 0
        query = (body or {}).get("query") or {"match_all": {}}
        return sum(1 for doc in bucket.values() if _matches_clause(doc, query))

    async def search_documents(
        self,
        *,
        index: str,
        body: dict[str, Any],
    ) -> dict[str, Any]:
        """在内存索引中执行 BM25/k-NN 过滤检索并记录查询历史。"""
        self.search_history.append({"index": index, "body": copy.deepcopy(body)})
        bucket = self._docs.get(index)
        if not bucket:
            return {"hits": {"total": {"value": 0}, "hits": []}}

        query = body.get("query") or {"match_all": {}}
        size = int(body.get("size", 10))
        sort_spec = body.get("sort")
        search_after = body.get("search_after")

        matched: list[tuple[float, str, dict[str, Any]]] = []
        for doc_id, doc in bucket.items():
            if not _matches_clause(doc, query):
                continue
            score = _score_clause(doc, query)
            if score <= 0.0 and "match_all" not in query and not ("bool" in query and not (query["bool"].get("should") or query["bool"].get("must"))):
                continue
            matched.append((score, doc_id, doc))

        if sort_spec:
            sort_keys = [next(iter(item.keys())) if isinstance(item, dict) else str(item) for item in sort_spec]

            def _sort_tuple(entry: tuple[float, str, dict[str, Any]]) -> tuple[Any, ...]:
                _, did, d = entry
                return tuple(did if k == "_id" else d.get(k, "") for k in sort_keys)

            matched.sort(key=_sort_tuple)
            if search_after:
                after_tuple = tuple(search_after)
                matched = [entry for entry in matched if _sort_tuple(entry) > after_tuple]
            hits_out = [
                {
                    "_index": index,
                    "_id": did,
                    "_score": score,
                    "_source": copy.deepcopy(d),
                    "sort": list(_sort_tuple((score, did, d))),
                }
                for score, did, d in matched[:size]
            ]
        else:
            matched.sort(key=lambda item: (-item[0], item[1]))
            hits_out = [
                {
                    "_index": index,
                    "_id": did,
                    "_score": score,
                    "_source": copy.deepcopy(d),
                }
                for score, did, d in matched[:size]
            ]

        return {
            "hits": {
                "total": {"value": len(matched)},
                "hits": hits_out,
            },
        }
