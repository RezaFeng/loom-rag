# -*- coding: utf-8 -*-
"""PR23 内存混合向量存储测试替身（严格遵循 HybridVectorStore 契约，支持稠密余弦、集合级 IDF 稀疏、零正文载荷校验与故障注入）。"""

from __future__ import annotations

import copy
import math
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from app.integrations.vector_store import (
    ALLOWED_PAYLOAD_SCALAR_KEYS,
    HybridSearchBatchResult,
    HybridVectorPoint,
    VectorCollectionTarget,
    normalize_tag_tokens,
)
from app.utils.tag_filter_ops import matches_boolean_tag_filters

_FORBIDDEN_PAYLOAD_TEXT_KEYS = frozenset(
    {
        "chunk_text",
        "raw_text",
        "doc_title",
        "heading_path",
        "prov_boxes",
        "text",
        "content",
    }
)


@dataclass(slots=True)
class _StoredPoint:
    """内存集合中的单点存储结构。"""

    point_id: str
    dense_vector: list[float]
    sparse_vector: dict[int, float]
    payload: dict[str, Any]


class InMemoryHybridVectorStore:
    """仅供 tests/ 显式注入的内存 Qdrant 混合向量存储替身。"""

    def __init__(self, *, healthy: bool = True) -> None:
        """初始化内存混合向量存储与调用历史。"""
        self.healthy = healthy
        self._collections: dict[str, dict[str, Any]] = {}
        self._points: dict[str, dict[str, _StoredPoint]] = {}
        self.search_history: list[dict[str, Any]] = []
        self.upsert_history: list[dict[str, Any]] = []
        self.update_history: list[dict[str, Any]] = []
        self.delete_history: list[dict[str, Any]] = []
        self.fail_upsert_times: int = 0
        self.fail_upsert_error: Exception | None = None
        self.fail_search_error: Exception | None = None
        self.fail_update_tags_error: Exception | None = None
        self.force_verify_false: bool = False

    def reset(self) -> None:
        """清空全部集合、点集、历史记录与故障注入状态。"""
        self._collections.clear()
        self._points.clear()
        self.search_history.clear()
        self.upsert_history.clear()
        self.update_history.clear()
        self.delete_history.clear()
        self.healthy = True
        self.fail_upsert_times = 0
        self.fail_upsert_error = None
        self.fail_search_error = None
        self.fail_update_tags_error = None
        self.force_verify_false = False

    def get_collection_config(self, collection: str) -> dict[str, Any] | None:
        """测试断言辅助：返回集合配置副本。"""
        cfg = self._collections.get(collection)
        return copy.deepcopy(cfg) if cfg is not None else None

    def list_collection_points(self, collection: str) -> list[dict[str, Any]]:
        """测试断言辅助：返回指定集合当前全部点副本（含向量与标量载荷）。"""
        bucket = self._points.get(collection, {})
        return [
            {
                "point_id": pt.point_id,
                "dense_vector": list(pt.dense_vector),
                "sparse_vector": dict(pt.sparse_vector),
                "payload": copy.deepcopy(pt.payload),
            }
            for pt in bucket.values()
        ]

    def all_points(self) -> list[dict[str, Any]]:
        """测试断言辅助：返回全部集合中所有点副本。"""
        out: list[dict[str, Any]] = []
        for col in sorted(self._points):
            for item in self.list_collection_points(col):
                item["collection"] = col
                out.append(item)
        return out

    def delete_single_point_for_test(self, collection: str, point_id: str) -> bool:
        """测试故障注入辅助：精确删除单个向量点以验证 verify_build 缺失检测。"""
        bucket = self._points.get(collection)
        if bucket is None or point_id not in bucket:
            return False
        bucket.pop(point_id, None)
        return True

    async def ping(self) -> dict[str, Any]:
        """探测模拟向量存储健康状态。"""
        if not self.healthy:
            raise RuntimeError("fake_qdrant_unhealthy")
        return {
            "status": "ok",
            "provider": "qdrant",
            "collections": len(self._collections),
        }

    async def close(self) -> None:
        """关闭测试替身（空操作）。"""
        return None

    async def ensure_target(self, target: VectorCollectionTarget) -> None:
        """幂等创建并校验集合维度、多租户 HNSW 与稀疏 IDF 契约。"""
        if not self.healthy:
            raise RuntimeError("fake_qdrant_unhealthy")
        existing = self._collections.get(target.collection)
        if existing is not None:
            if int(existing["dimensions"]) != int(target.dimensions):
                raise RuntimeError(f"集合维度不匹配: collection={target.collection}, expected={target.dimensions}, actual={existing['dimensions']}")
            return
        self._collections[target.collection] = {
            "provider": target.provider,
            "dimensions": int(target.dimensions),
            "distance": "Cosine",
            "hnsw_m": 0,
            "hnsw_payload_m": 16,
            "on_disk": True,
            "sparse_modifier": "idf",
            "tenant_payload_indexes": ("tenant_id", "kb_id"),
            "filter_payload_indexes": ("doc_uid", "build_uid", "tags", "generation"),
        }
        self._points.setdefault(target.collection, {})

    async def recreate_target(self, target: VectorCollectionTarget) -> None:
        """删除并按契约重建目标集合。"""
        self._collections.pop(target.collection, None)
        self._points.pop(target.collection, None)
        await self.ensure_target(target)

    async def upsert_points(
        self,
        target: VectorCollectionTarget,
        points: Sequence[HybridVectorPoint],
    ) -> None:
        """批量写入稠密 + 稀疏向量点，并强制校验零正文 Payload 纯洁性。"""
        if not self.healthy:
            raise RuntimeError("fake_qdrant_unhealthy")
        if self.fail_upsert_times > 0:
            self.fail_upsert_times -= 1
            raise (self.fail_upsert_error or RuntimeError("simulated_qdrant_upsert_failure"))
        if not points:
            return
        await self.ensure_target(target)
        bucket = self._points.setdefault(target.collection, {})
        for point in points:
            if len(point.dense_vector) != target.dimensions or not all(math.isfinite(val) for val in point.dense_vector) or not any(point.dense_vector):
                raise ValueError(f"Qdrant 稠密向量维度或数值无效: point_id={point.point_id}")
            payload = point.to_scalar_payload()
            extra_keys = set(payload.keys()) - ALLOWED_PAYLOAD_SCALAR_KEYS
            if extra_keys or (set(payload.keys()) & _FORBIDDEN_PAYLOAD_TEXT_KEYS):
                raise ValueError(f"Qdrant Payload 违反零正文白名单约束: {sorted(extra_keys)}")
            clean_sparse = {
                int(dim_id): float(weight) for dim_id, weight in point.sparse_vector.items() if math.isfinite(float(weight)) and float(weight) > 0.0
            }
            bucket[point.point_id] = _StoredPoint(
                point_id=point.point_id,
                dense_vector=[float(v) for v in point.dense_vector],
                sparse_vector=clean_sparse,
                payload=copy.deepcopy(payload),
            )
        self.upsert_history.append(
            {
                "collection": target.collection,
                "count": len(points),
                "point_ids": [pt.point_id for pt in points],
            }
        )

    async def verify_build(
        self,
        target: VectorCollectionTarget,
        *,
        build_uid: str,
        doc_uid: str,
        doc_version: int,
        expected_chunks: Mapping[str, int],
        non_empty_sparse_ids: Collection[str],
    ) -> bool:
        """按点 ID 核验数量、作用域、稠密维度、稀疏非空与精确检索可见性。"""
        if not self.healthy or self.force_verify_false or not expected_chunks:
            return False
        bucket = self._points.get(target.collection)
        if bucket is None:
            return False
        build_points = [
            pt
            for pt in bucket.values()
            if pt.payload.get("tenant_id") == target.tenant_id
            and pt.payload.get("kb_id") == target.kb_id
            and int(pt.payload.get("generation", -1)) == int(target.generation)
            and pt.payload.get("build_uid") == build_uid
        ]
        if len(build_points) != len(expected_chunks):
            return False
        non_empty_set = set(non_empty_sparse_ids)
        for point_id, expected_idx in expected_chunks.items():
            pt = bucket.get(point_id)
            if pt is None:
                return False
            expected_scope = (
                target.tenant_id,
                target.kb_id,
                int(target.generation),
                doc_uid,
                int(doc_version),
                build_uid,
                int(expected_idx),
            )
            actual_scope = (
                pt.payload.get("tenant_id"),
                pt.payload.get("kb_id"),
                int(pt.payload.get("generation", -1)),
                pt.payload.get("doc_uid"),
                int(pt.payload.get("doc_version", -1)),
                pt.payload.get("build_uid"),
                int(pt.payload.get("chunk_index", -1)),
            )
            if actual_scope != expected_scope:
                return False
            if len(pt.dense_vector) != target.dimensions:
                return False
            if point_id in non_empty_set and not pt.sparse_vector:
                return False
        return True

    async def search_hybrid(
        self,
        target: VectorCollectionTarget,
        *,
        dense_vector: Sequence[float] | None,
        sparse_vector: Mapping[int, float] | None,
        limit: int,
        tag_filters: Sequence[str] = (),
        exclude_build_uids: Sequence[str] = (),
    ) -> HybridSearchBatchResult:
        """在单次调用内并发模拟稠密余弦检索与集合级 IDF 稀疏检索。"""
        if not self.healthy:
            raise RuntimeError("fake_qdrant_unhealthy")
        if self.fail_search_error is not None:
            raise self.fail_search_error

        clean_tags = [str(tag or "").strip() for tag in tag_filters if str(tag or "").strip()]
        excluded = {str(uid).strip() for uid in exclude_build_uids if str(uid).strip()}
        capped_limit = max(1, int(limit))
        self.search_history.append(
            {
                "collection": target.collection,
                "has_dense": bool(dense_vector),
                "has_sparse": bool(sparse_vector),
                "limit": capped_limit,
                "tag_filters": list(clean_tags),
                "exclude_build_uids": sorted(excluded),
            }
        )

        bucket = self._points.get(target.collection)
        if not bucket:
            return HybridSearchBatchResult()

        candidates: list[_StoredPoint] = []
        for pt in bucket.values():
            p = pt.payload
            if p.get("tenant_id") != target.tenant_id or p.get("kb_id") != target.kb_id:
                continue
            if int(p.get("generation", -1)) != int(target.generation):
                continue
            if str(p.get("build_uid") or "") in excluded:
                continue
            if clean_tags and not matches_boolean_tag_filters(p.get("tags") or [], clean_tags):
                continue
            candidates.append(pt)

        dense_hits: list[tuple[str, float]] = []
        if dense_vector is not None and len(dense_vector) > 0:
            qvec = [float(x) for x in dense_vector]
            qnorm = math.sqrt(sum(v * v for v in qvec))
            if qnorm > 1e-12:
                scored_dense: list[tuple[float, str]] = []
                for pt in candidates:
                    if len(pt.dense_vector) != len(qvec):
                        continue
                    dnorm = math.sqrt(sum(v * v for v in pt.dense_vector))
                    if dnorm <= 1e-12:
                        continue
                    cos = sum(a * b for a, b in zip(qvec, pt.dense_vector, strict=True)) / (qnorm * dnorm)
                    scored_dense.append((round((cos + 1.0) / 2.0, 6), pt.point_id))
                scored_dense.sort(key=lambda item: (-item[0], item[1]))
                dense_hits = [(pid, score) for score, pid in scored_dense[:capped_limit]]

        sparse_hits: list[tuple[str, float]] = []
        if sparse_vector:
            clean_q_sparse = {int(dim_id): float(weight) for dim_id, weight in sparse_vector.items() if math.isfinite(float(weight)) and float(weight) > 0.0}
            if clean_q_sparse:
                total_docs = max(len(bucket), 1)
                df_counts: dict[int, int] = {}
                for pt in bucket.values():
                    for dim_id in clean_q_sparse:
                        if dim_id in pt.sparse_vector:
                            df_counts[dim_id] = df_counts.get(dim_id, 0) + 1
                idf_map = {
                    dim_id: math.log((total_docs - df_counts.get(dim_id, 0) + 0.5) / (df_counts.get(dim_id, 0) + 0.5) + 1.0) for dim_id in clean_q_sparse
                }
                scored_sparse: list[tuple[float, str]] = []
                for pt in candidates:
                    score = 0.0
                    for dim_id, q_weight in clean_q_sparse.items():
                        d_weight = pt.sparse_vector.get(dim_id)
                        if d_weight:
                            score += q_weight * d_weight * idf_map[dim_id]
                    if score > 0.0:
                        scored_sparse.append((round(score, 6), pt.point_id))
                scored_sparse.sort(key=lambda item: (-item[0], item[1]))
                sparse_hits = [(pid, score) for score, pid in scored_sparse[:capped_limit]]

        return HybridSearchBatchResult(dense_hits=dense_hits, sparse_hits=sparse_hits)

    async def update_tags(
        self,
        target: VectorCollectionTarget,
        *,
        build_uid: str,
        tag_facets: Sequence[str],
    ) -> None:
        """原地刷新活跃构建的标签载荷。"""
        if not self.healthy:
            raise RuntimeError("fake_qdrant_unhealthy")
        if self.fail_update_tags_error is not None:
            raise self.fail_update_tags_error
        normalized = normalize_tag_tokens(tag_facets)
        self.update_history.append(
            {
                "collection": target.collection,
                "build_uid": build_uid,
                "tags": list(normalized),
            }
        )
        bucket = self._points.get(target.collection)
        if not bucket:
            return
        for pt in bucket.values():
            p = pt.payload
            if (
                p.get("tenant_id") == target.tenant_id
                and p.get("kb_id") == target.kb_id
                and int(p.get("generation", -1)) == int(target.generation)
                and p.get("build_uid") == build_uid
            ):
                p["tags"] = list(normalized)

    async def delete_build(
        self,
        target: VectorCollectionTarget,
        *,
        build_uid: str,
    ) -> int:
        """按构建唯一标识幂等删除点集并返回删除数量。"""
        if not self.healthy:
            raise RuntimeError("fake_qdrant_unhealthy")
        self.delete_history.append(
            {
                "collection": target.collection,
                "build_uid": build_uid,
                "generation": int(target.generation),
            }
        )
        bucket = self._points.get(target.collection)
        if not bucket:
            return 0
        to_delete = [
            pid
            for pid, pt in bucket.items()
            if pt.payload.get("tenant_id") == target.tenant_id
            and pt.payload.get("kb_id") == target.kb_id
            and int(pt.payload.get("generation", -1)) == int(target.generation)
            and pt.payload.get("build_uid") == build_uid
        ]
        for pid in to_delete:
            bucket.pop(pid, None)
        return len(to_delete)

    async def prune_page(
        self,
        target: VectorCollectionTarget,
        *,
        doc_uids: Sequence[str],
        retained_build_uids: Sequence[str],
    ) -> None:
        """清理当前文档页中非保留构建的残留点。"""
        if not self.healthy:
            raise RuntimeError("fake_qdrant_unhealthy")
        doc_set = {str(uid).strip() for uid in doc_uids if str(uid).strip()}
        retained_set = {str(uid).strip() for uid in retained_build_uids if str(uid).strip()}
        if not doc_set:
            return
        bucket = self._points.get(target.collection)
        if not bucket:
            return
        to_delete = [
            pid
            for pid, pt in bucket.items()
            if pt.payload.get("tenant_id") == target.tenant_id
            and pt.payload.get("kb_id") == target.kb_id
            and int(pt.payload.get("generation", -1)) == int(target.generation)
            and str(pt.payload.get("doc_uid") or "") in doc_set
            and str(pt.payload.get("build_uid") or "") not in retained_set
        ]
        for pid in to_delete:
            bucket.pop(pid, None)

    async def count_points(
        self,
        target: VectorCollectionTarget,
        *,
        build_uid: str | None = None,
    ) -> int:
        """统计集合（或指定构建）当前可见点数。"""
        if not self.healthy:
            raise RuntimeError("fake_qdrant_unhealthy")
        bucket = self._points.get(target.collection)
        if not bucket:
            return 0
        return sum(
            1
            for pt in bucket.values()
            if pt.payload.get("tenant_id") == target.tenant_id
            and pt.payload.get("kb_id") == target.kb_id
            and int(pt.payload.get("generation", -1)) == int(target.generation)
            and (build_uid is None or pt.payload.get("build_uid") == build_uid)
        )


__all__ = ["InMemoryHybridVectorStore"]
