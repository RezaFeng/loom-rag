# -*- coding: utf-8 -*-
"""Qdrant v1.21.0 单引擎混合向量存储实现（稠密多租户 HNSW + 原生 IDF 中文稀疏 + 零正文 Payload）。"""

from __future__ import annotations

import asyncio
import math
import os
from collections.abc import AsyncIterator, Collection, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any

from qdrant_client import AsyncQdrantClient, models
from qdrant_client.http.exceptions import UnexpectedResponse

from app.core.config import BaseConfig, get_config
from app.integrations.vector_store import (
    HybridSearchBatchResult,
    HybridVectorPoint,
    VectorCollectionTarget,
    normalize_tag_tokens,
)
from app.utils.tag_filter_ops import group_boolean_tag_filters

DENSE_VECTOR_NAME = "dense"
SPARSE_VECTOR_NAME = "sparse"
_UPSERT_BATCH_SIZE = 512

# 进程内已验证集合目标缓存：(pid, url, collection, dimensions) -> 已核验，跳过重复 get_collection RPC。
_verified_targets: set[tuple[int, str, str, int]] = set()


def _is_collection_not_found(exc: BaseException) -> bool:
    """判断异常是否表示 Qdrant 目标集合不存在（HTTP 404 / gRPC NOT_FOUND / 本地 ValueError）。"""
    if isinstance(exc, UnexpectedResponse):
        return exc.status_code == 404
    if isinstance(exc, ValueError) and "not found" in str(exc).lower():
        return True
    code_fn = getattr(exc, "code", None)
    if callable(code_fn):
        code = code_fn()
        if getattr(code, "name", None) == "NOT_FOUND" or code == "NOT_FOUND":
            return True
    return False


def _invalidate_verified_target(url: str, collection: str) -> None:
    """按进程、端点和集合名清除进程内 ensure_target 核验缓存。"""
    pid = os.getpid()
    stale = [key for key in _verified_targets if key[0] == pid and key[1] == url and key[2] == collection]
    for key in stale:
        _verified_targets.discard(key)


@dataclass(slots=True)
class _ClientLease:
    """按进程与事件循环隔离的异步 Qdrant 客户端借用计数。"""

    client: AsyncQdrantClient
    users: int = 0


# 同一事件循环内借还计数均在首次 await 之前完成，连接不得跨进程或事件循环复用。
_clients: dict[tuple[int, asyncio.AbstractEventLoop, str, str, int, int, bool], _ClientLease] = {}


@asynccontextmanager
async def qdrant_session(settings: BaseConfig) -> AsyncIterator[AsyncQdrantClient]:
    """在相同端点、凭据和超时配置下复用长连接，最后一个使用者退出时关闭。"""
    url = settings.QDRANT_URL.strip()
    if not url:
        raise RuntimeError("未配置 QDRANT_URL")
    key = (
        os.getpid(),
        asyncio.get_running_loop(),
        url,
        settings.QDRANT_API_KEY,
        int(settings.QDRANT_TIMEOUT_SECONDS),
        int(settings.QDRANT_GRPC_PORT),
        bool(settings.QDRANT_PREFER_GRPC),
    )
    lease = _clients.get(key)
    if lease is None:
        client = AsyncQdrantClient(
            url=url,
            api_key=settings.QDRANT_API_KEY or None,
            timeout=int(settings.QDRANT_TIMEOUT_SECONDS),
            grpc_port=int(settings.QDRANT_GRPC_PORT),
            prefer_grpc=bool(settings.QDRANT_PREFER_GRPC),
            check_compatibility=False,
        )
        lease = _clients[key] = _ClientLease(client)
    lease.users += 1
    try:
        yield lease.client
    finally:
        lease.users -= 1
        if not lease.users:
            del _clients[key]
            await lease.client.close()


def _term(key: str, value: str | int) -> models.FieldCondition:
    """构造单字段精确等值过滤条件。"""
    return models.FieldCondition(key=key, match=models.MatchValue(value=value))


def _scope_filter(target: VectorCollectionTarget, **extra_terms: str | int) -> models.Filter:
    """构造租户、知识库、代际及附加字段的强制标量过滤条件。"""
    return models.Filter(
        must=[
            _term("tenant_id", target.tenant_id),
            _term("kb_id", target.kb_id),
            _term("generation", target.generation),
            *[_term(key, value) for key, value in extra_terms.items()],
        ],
    )


def _to_qdrant_sparse(sparse_vector: Mapping[int, float]) -> models.SparseVector:
    """将引擎中立的 {uint32_id: weight} 稀疏字典转换为 Qdrant SparseVector。"""
    indices: list[int] = []
    values: list[float] = []
    for dim_id, weight in sparse_vector.items():
        val = float(weight)
        if not math.isfinite(val) or val <= 0.0:
            continue
        indices.append(int(dim_id))
        values.append(val)
    return models.SparseVector(indices=indices, values=values)


def _sparse_is_non_empty(raw_sparse: Any) -> bool:
    """判断 Qdrant 回读的稀疏向量对象是否至少包含一个有效非零维度。"""
    if isinstance(raw_sparse, models.SparseVector):
        return bool(raw_sparse.indices) and len(raw_sparse.indices) == len(raw_sparse.values)
    if isinstance(raw_sparse, Mapping):
        indices = raw_sparse.get("indices")
        values = raw_sparse.get("values")
        return isinstance(indices, Sequence) and isinstance(values, Sequence) and bool(indices) and len(indices) == len(values)
    return False


class QdrantHybridVectorStore:
    """基于 Qdrant v1.21.0 的单集合稠密+稀疏混合检索网关实现。"""

    def __init__(self, settings: BaseConfig | None = None) -> None:
        """初始化配置与长连接客户端持有槽位。"""
        self._settings = settings or get_config()
        self._client: AsyncQdrantClient | None = None
        self._client_loop: asyncio.AbstractEventLoop | None = None
        self._client_pid: int | None = None

    @classmethod
    def from_settings(cls, settings: BaseConfig | None = None) -> QdrantHybridVectorStore:
        """从应用配置构建 Qdrant 混合存储实例。"""
        return cls(settings=settings or get_config())

    def _get_client(self) -> AsyncQdrantClient:
        """返回当前进程与事件循环绑定的复用 AsyncQdrantClient。"""
        url = self._settings.QDRANT_URL.strip()
        if not url:
            raise RuntimeError("未配置 QDRANT_URL")
        loop = asyncio.get_running_loop()
        pid = os.getpid()
        if self._client is not None and self._client_loop is loop and self._client_pid == pid:
            return self._client
        self._client = AsyncQdrantClient(
            url=url,
            api_key=self._settings.QDRANT_API_KEY or None,
            timeout=int(self._settings.QDRANT_TIMEOUT_SECONDS),
            grpc_port=int(self._settings.QDRANT_GRPC_PORT),
            prefer_grpc=bool(self._settings.QDRANT_PREFER_GRPC),
            check_compatibility=False,
        )
        self._client_loop = loop
        self._client_pid = pid
        return self._client

    async def ping(self) -> dict[str, Any]:
        """探测 Qdrant 节点连通性与认证有效性。"""
        client = self._get_client()
        collections = await client.get_collections()
        return {
            "status": "ok",
            "provider": "qdrant",
            "collections": len(collections.collections),
        }

    async def close(self) -> None:
        """关闭当前持有的 Qdrant 客户端连接池。"""
        client = self._client
        self._client = None
        self._client_loop = None
        self._client_pid = None
        if client is not None:
            await client.close()

    async def ensure_target(self, target: VectorCollectionTarget) -> None:
        """幂等创建每库集合 HNSW（常驻内存）+ 原生 IDF 稀疏配置并核验过滤索引（带进程内缓存）。"""
        url = self._settings.QDRANT_URL.strip()
        if not url:
            raise RuntimeError("未配置 QDRANT_URL")
        cache_key = (os.getpid(), url, target.collection, int(target.dimensions))
        if cache_key in _verified_targets:
            return

        client = self._get_client()
        if not await client.collection_exists(target.collection):
            try:
                await client.create_collection(
                    collection_name=target.collection,
                    vectors_config={
                        DENSE_VECTOR_NAME: models.VectorParams(
                            size=target.dimensions,
                            distance=models.Distance.COSINE,
                            on_disk=True,
                        ),
                    },
                    sparse_vectors_config={
                        SPARSE_VECTOR_NAME: models.SparseVectorParams(
                            modifier=models.Modifier.IDF,
                            index=models.SparseIndexParams(on_disk=True),
                        ),
                    },
                    hnsw_config=models.HnswConfigDiff(
                        m=16,
                        payload_m=16,
                        ef_construct=128,
                        full_scan_threshold=256,
                        on_disk=False,
                    ),
                )
            except UnexpectedResponse as exc:
                if exc.status_code != 409:
                    raise

        info = await client.get_collection(target.collection)
        vectors = info.config.params.vectors
        dense_params = vectors.get(DENSE_VECTOR_NAME) if isinstance(vectors, Mapping) else None
        if not isinstance(dense_params, models.VectorParams) or dense_params.size != target.dimensions or dense_params.distance != models.Distance.COSINE:
            raise RuntimeError(f"Qdrant 集合 {target.collection} 的 dense 维度或距离契约不匹配")

        sparse_map = info.config.params.sparse_vectors
        if not isinstance(sparse_map, Mapping) or SPARSE_VECTOR_NAME not in sparse_map:
            raise RuntimeError(f"Qdrant 集合 {target.collection} 缺少 sparse 命名稀疏向量配置")

        schema_specs: tuple[tuple[str, Any, models.PayloadSchemaType], ...] = (
            (
                "tenant_id",
                models.KeywordIndexParams(type=models.KeywordIndexType.KEYWORD, is_tenant=True),
                models.PayloadSchemaType.KEYWORD,
            ),
            (
                "kb_id",
                models.KeywordIndexParams(type=models.KeywordIndexType.KEYWORD, is_tenant=True),
                models.PayloadSchemaType.KEYWORD,
            ),
            ("tags", models.PayloadSchemaType.KEYWORD, models.PayloadSchemaType.KEYWORD),
            ("doc_uid", models.PayloadSchemaType.KEYWORD, models.PayloadSchemaType.KEYWORD),
            ("build_uid", models.PayloadSchemaType.KEYWORD, models.PayloadSchemaType.KEYWORD),
            ("generation", models.PayloadSchemaType.INTEGER, models.PayloadSchemaType.INTEGER),
        )
        for field_name, field_schema, expected_type in schema_specs:
            if field_name not in info.payload_schema:
                await client.create_payload_index(
                    collection_name=target.collection,
                    field_name=field_name,
                    field_schema=field_schema,
                    wait=True,
                )
            elif info.payload_schema[field_name].data_type != expected_type:
                raise RuntimeError(f"Qdrant 过滤字段类型不匹配: {field_name}")

        _verified_targets.add(cache_key)

    async def recreate_target(self, target: VectorCollectionTarget) -> None:
        """删除目标集合后使进程内缓存失效并按契约重建。"""
        url = self._settings.QDRANT_URL.strip()
        _invalidate_verified_target(url, target.collection)
        client = self._get_client()
        if await client.collection_exists(target.collection):
            await client.delete_collection(collection_name=target.collection)
        await self.ensure_target(target)

    async def upsert_points(
        self,
        target: VectorCollectionTarget,
        points: Sequence[HybridVectorPoint],
    ) -> None:
        """按 512 点批次写入稠密 + 稀疏向量点（中间批 wait=False，末批 wait=True 确保落盘）。"""
        if not points:
            return
        client = self._get_client()
        total_points = len(points)
        for offset in range(0, total_points, _UPSERT_BATCH_SIZE):
            batch = points[offset : offset + _UPSERT_BATCH_SIZE]
            is_last_batch = (offset + _UPSERT_BATCH_SIZE) >= total_points
            structs: list[models.PointStruct] = []
            for point in batch:
                if len(point.dense_vector) != target.dimensions or not all(math.isfinite(val) for val in point.dense_vector) or not any(point.dense_vector):
                    raise ValueError(f"Qdrant 稠密向量维度或数值无效: point_id={point.point_id}")
                structs.append(
                    models.PointStruct(
                        id=point.point_id,
                        vector={
                            DENSE_VECTOR_NAME: list(point.dense_vector),
                            SPARSE_VECTOR_NAME: _to_qdrant_sparse(point.sparse_vector),
                        },
                        payload=point.to_scalar_payload(),
                    ),
                )
            receipt = await client.upsert(
                collection_name=target.collection,
                points=structs,
                wait=is_last_batch,
            )
            if is_last_batch:
                if receipt.status != models.UpdateStatus.COMPLETED:
                    raise RuntimeError(f"Qdrant 持久化写入未完成: status={receipt.status}")
            elif receipt.status not in (models.UpdateStatus.ACKNOWLEDGED, models.UpdateStatus.COMPLETED):
                raise RuntimeError(f"Qdrant 中间批写入未确认: status={receipt.status}")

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
        """全量精确计数 + 批量回读标量作用域 + 单点抽检稠密维度 + 稀疏非空校验 + 全量精确可见性核验。"""
        if not expected_chunks:
            return False
        client = self._get_client()
        try:
            count_resp = await client.count(
                collection_name=target.collection,
                count_filter=_scope_filter(target, build_uid=build_uid),
                exact=True,
            )
            if int(count_resp.count) != len(expected_chunks):
                return False

            point_ids = list(expected_chunks.keys())
            for offset in range(0, len(point_ids), _UPSERT_BATCH_SIZE):
                batch_ids = point_ids[offset : offset + _UPSERT_BATCH_SIZE]
                rows = await client.retrieve(
                    collection_name=target.collection,
                    ids=batch_ids,
                    with_vectors=False,
                    with_payload=True,
                    consistency=models.ReadConsistencyType.ALL,
                )
                if len(rows) != len(batch_ids):
                    return False
                for row in rows:
                    point_key = str(row.id)
                    if point_key not in expected_chunks:
                        return False
                    data = row.payload or {}
                    expected_scope = (
                        target.tenant_id,
                        target.kb_id,
                        target.generation,
                        doc_uid,
                        int(doc_version),
                        build_uid,
                        int(expected_chunks[point_key]),
                    )
                    actual_scope = tuple(data.get(key) for key in ("tenant_id", "kb_id", "generation", "doc_uid", "doc_version", "build_uid", "chunk_index"))
                    if actual_scope != expected_scope:
                        return False

            non_empty_list = [pid for pid in point_ids if pid in set(non_empty_sparse_ids)]
            sample_id = non_empty_list[0] if non_empty_list else point_ids[0]
            sample_rows = await client.retrieve(
                collection_name=target.collection,
                ids=[sample_id],
                with_vectors=True,
                with_payload=False,
                consistency=models.ReadConsistencyType.ALL,
            )
            if len(sample_rows) != 1 or not isinstance(sample_rows[0].vector, Mapping):
                return False
            sample_vector = sample_rows[0].vector
            dense_vec = sample_vector.get(DENSE_VECTOR_NAME)
            if not isinstance(dense_vec, list) or len(dense_vec) != target.dimensions:
                return False
            if not all(isinstance(item, (int, float)) for item in dense_vec):
                return False
            probe_dense = [float(x) for x in dense_vec if isinstance(x, (int, float))]
            if sample_id in non_empty_list and not _sparse_is_non_empty(sample_vector.get(SPARSE_VECTOR_NAME)):
                return False

            remaining_sparse_ids = [pid for pid in non_empty_list if pid != sample_id]
            for offset in range(0, len(remaining_sparse_ids), _UPSERT_BATCH_SIZE):
                sparse_batch = remaining_sparse_ids[offset : offset + _UPSERT_BATCH_SIZE]
                sparse_rows = await client.retrieve(
                    collection_name=target.collection,
                    ids=sparse_batch,
                    with_vectors=[SPARSE_VECTOR_NAME],
                    with_payload=False,
                    consistency=models.ReadConsistencyType.ALL,
                )
                if len(sparse_rows) != len(sparse_batch):
                    return False
                for row in sparse_rows:
                    if not isinstance(row.vector, Mapping) or not _sparse_is_non_empty(row.vector.get(SPARSE_VECTOR_NAME)):
                        return False

            condition = models.Filter(
                must=[
                    _scope_filter(target, build_uid=build_uid, doc_uid=doc_uid, doc_version=int(doc_version)),
                    models.HasIdCondition(has_id=list(point_ids)),
                ],
            )
            visible = await client.query_points(
                collection_name=target.collection,
                query=probe_dense,
                using=DENSE_VECTOR_NAME,
                query_filter=condition,
                limit=len(point_ids),
                consistency=models.ReadConsistencyType.ALL,
                search_params=models.SearchParams(exact=True),
                with_payload=False,
                with_vectors=False,
            )
            return {str(pt.id) for pt in visible.points} == set(point_ids)
        except Exception as exc:
            if _is_collection_not_found(exc):
                return False
            raise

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
        """单次 query_batch_points 并发执行稠密与稀疏召回，严禁回传正文负载。"""
        requests: list[models.QueryRequest] = []
        channels: list[str] = []

        condition = _scope_filter(target)
        must_clauses: list[Any] = list(condition.must or [])
        dim_groups, bare_tokens = group_boolean_tag_filters(tag_filters)
        if not dim_groups and not bare_tokens and any(str(item or "").strip() for item in tag_filters):
            return HybridSearchBatchResult()
        for group_tokens in dim_groups.values():
            if len(group_tokens) == 1:
                must_clauses.append(models.FieldCondition(key="tags", match=models.MatchValue(value=group_tokens[0])))
            elif len(group_tokens) >= 2:
                must_clauses.append(models.FieldCondition(key="tags", match=models.MatchAny(any=list(group_tokens))))
        must_clauses.extend(models.FieldCondition(key="tags", match=models.MatchValue(value=bare)) for bare in bare_tokens)
        condition.must = must_clauses
        if exclude_build_uids:
            condition.must_not = [
                models.FieldCondition(
                    key="build_uid",
                    match=models.MatchAny(any=[str(uid) for uid in exclude_build_uids if str(uid).strip()]),
                ),
            ]

        capped_limit = max(1, int(limit))
        if dense_vector is not None and len(dense_vector) > 0:
            requests.append(
                models.QueryRequest(
                    query=[float(x) for x in dense_vector],
                    using=DENSE_VECTOR_NAME,
                    filter=condition,
                    limit=capped_limit,
                    with_payload=False,
                    with_vector=False,
                ),
            )
            channels.append("dense")

        q_sparse = _to_qdrant_sparse(sparse_vector) if sparse_vector else None
        if q_sparse is not None and q_sparse.indices:
            requests.append(
                models.QueryRequest(
                    query=q_sparse,
                    using=SPARSE_VECTOR_NAME,
                    filter=condition,
                    limit=capped_limit,
                    with_payload=False,
                    with_vector=False,
                ),
            )
            channels.append("sparse")

        if not requests:
            return HybridSearchBatchResult()

        client = self._get_client()
        try:
            replies = await client.query_batch_points(
                collection_name=target.collection,
                requests=requests,
                consistency=models.ReadConsistencyType.ALL,
            )
        except Exception as exc:
            if _is_collection_not_found(exc):
                return HybridSearchBatchResult()
            raise
        dense_hits: list[tuple[str, float]] = []
        sparse_hits: list[tuple[str, float]] = []
        for channel, reply in zip(channels, replies, strict=True):
            if channel == "dense":
                dense_hits = [(str(pt.id), round((float(pt.score) + 1.0) / 2.0, 6)) for pt in reply.points]
            else:
                sparse_hits = [(str(pt.id), round(float(pt.score), 6)) for pt in reply.points]
        return HybridSearchBatchResult(dense_hits=dense_hits, sparse_hits=sparse_hits)

    async def update_tags(
        self,
        target: VectorCollectionTarget,
        *,
        build_uid: str,
        tag_facets: Sequence[str],
    ) -> None:
        """原地更新活跃构建的过滤标量标签，不写入正文或重算向量。"""
        client = self._get_client()
        if not await client.collection_exists(target.collection):
            return
        await client.set_payload(
            collection_name=target.collection,
            payload={"tags": normalize_tag_tokens(tag_facets)},
            points=_scope_filter(target, build_uid=build_uid),
            wait=True,
        )

    async def delete_build(
        self,
        target: VectorCollectionTarget,
        *,
        build_uid: str,
    ) -> int:
        """按冻结代际与构建标识幂等删除点集并返回删除前精确点数。"""
        client = self._get_client()
        if not await client.collection_exists(target.collection):
            return 0
        selector = _scope_filter(target, build_uid=build_uid)
        before = int((await client.count(collection_name=target.collection, count_filter=selector, exact=True)).count)
        if before > 0:
            await client.delete(
                collection_name=target.collection,
                points_selector=models.FilterSelector(filter=selector),
                wait=True,
            )
        return before

    async def prune_page(
        self,
        target: VectorCollectionTarget,
        *,
        doc_uids: Sequence[str],
        retained_build_uids: Sequence[str],
    ) -> None:
        """清除本页中已失效或非保留构建的残留向量点。"""
        clean_docs = [str(uid) for uid in doc_uids if str(uid).strip()]
        if not clean_docs:
            return
        client = self._get_client()
        if not await client.collection_exists(target.collection):
            return
        condition = _scope_filter(target)
        condition.must = [
            *(condition.must or []),
            models.FieldCondition(key="doc_uid", match=models.MatchAny(any=clean_docs)),
        ]
        clean_retained = [str(uid) for uid in retained_build_uids if str(uid).strip()]
        if clean_retained:
            condition.must_not = [
                models.FieldCondition(key="build_uid", match=models.MatchAny(any=clean_retained)),
            ]
        await client.delete(
            collection_name=target.collection,
            points_selector=models.FilterSelector(filter=condition),
            wait=True,
        )

    async def count_points(
        self,
        target: VectorCollectionTarget,
        *,
        build_uid: str | None = None,
    ) -> int:
        """精确统计集合或指定构建的当前可见点数。"""
        client = self._get_client()
        if not await client.collection_exists(target.collection):
            return 0
        query_filter = _scope_filter(target, build_uid=build_uid) if build_uid else _scope_filter(target)
        result = await client.count(
            collection_name=target.collection,
            count_filter=query_filter,
            exact=True,
        )
        return int(result.count)


__all__ = [
    "DENSE_VECTOR_NAME",
    "SPARSE_VECTOR_NAME",
    "QdrantHybridVectorStore",
    "qdrant_session",
]
