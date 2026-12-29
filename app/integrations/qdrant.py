# -*- coding: utf-8 -*-
"""Qdrant 分离部署。原文、引用和有效版本仍由 OpenSearch 与 PG 提供。"""

import asyncio
import hashlib
import math
import os
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any

from qdrant_client import AsyncQdrantClient, models
from qdrant_client.http.exceptions import UnexpectedResponse

from app.core.config import BaseConfig, get_config
from app.core.custom_exception import CustomException


@dataclass(slots=True)
class _ClientLease:
    client: AsyncQdrantClient
    users: int = 0


# 同一事件循环内借还计数均在首次 await 之前完成，连接不得跨进程或循环复用。
_clients: dict[tuple[int, asyncio.AbstractEventLoop, str, str, int], _ClientLease] = {}


@asynccontextmanager
async def qdrant_session(settings: BaseConfig) -> AsyncIterator[AsyncQdrantClient]:
    """在相同端点、凭据和超时配置下共享连接，最后一个使用者退出时关闭。"""
    url = settings.QDRANT_URL
    if not url:
        raise RuntimeError("未配置 QDRANT_URL")
    key = (os.getpid(), asyncio.get_running_loop(), url, settings.QDRANT_API_KEY, settings.QDRANT_TIMEOUT_SECONDS)
    lease = _clients.get(key)
    if lease is None:
        client = AsyncQdrantClient(url=url, api_key=settings.QDRANT_API_KEY or None, timeout=settings.QDRANT_TIMEOUT_SECONDS, check_compatibility=False)
        lease = _clients[key] = _ClientLease(client)
    lease.users += 1
    try:
        yield lease.client
    finally:
        lease.users -= 1
        if not lease.users:
            del _clients[key]
            await lease.client.close()


def freeze_vector_contract(contract: dict[str, Any], settings: BaseConfig | None = None) -> dict[str, Any]:
    """创建方案时解析部署默认值，拒绝未启用的组合。"""
    cfg = settings or get_config()
    provider = contract.get("vector_provider", cfg.VECTOR_DEFAULT_PROVIDER)
    if provider == "opensearch":
        return {**contract, "vector_provider": provider}
    if provider != "qdrant" or not cfg.QDRANT_URL:
        raise CustomException(status_code=422, detail="向量提供方未启用", custom_code=42214)
    embedding = contract.get("embedding")
    if not isinstance(embedding, dict) or embedding.get("metric") != "cosine":
        raise CustomException(status_code=422, detail="Qdrant 需要 cosine 向量契约", custom_code=42214)
    dim = embedding.get("dimensions")
    if type(dim) is not int or not 1 <= dim <= 8192 or not embedding.get("model"):
        raise CustomException(status_code=422, detail="Qdrant 需要模型与有效维度", custom_code=42214)
    return {**contract, "vector_provider": provider, "allow_lexical_fallback": contract.get("allow_lexical_fallback") is True}


def _term(key: str, value: str | int) -> models.FieldCondition:
    return models.FieldCondition(key=key, match=models.MatchValue(value=value))


def _tags(facets: Sequence[str]) -> list[str]:
    return sorted(set(facets) | {tag.split(":", 1)[-1] for tag in facets})


@dataclass(frozen=True, slots=True)
class QdrantTarget:
    """单一租户、知识库与代际的物理向量目标。"""

    tenant_id: str
    kb_id: str
    generation: int
    dimensions: int
    model: str
    allow_lexical_fallback: bool
    settings: BaseConfig = field(repr=False, compare=False)

    @classmethod
    def resolve(cls, contract: dict[str, Any], tenant_id: str, kb_id: str, generation: int, settings: BaseConfig | None = None) -> "QdrantTarget | None":
        """读取已冻结的方案，部署默认值仅在创建时使用。"""
        if contract["vector_provider"] == "opensearch":
            return None
        if contract["vector_provider"] != "qdrant":
            raise CustomException(status_code=503, detail="未知的向量目标", custom_code=50310)
        cfg = settings or get_config()
        emb = contract["embedding"]
        return cls(tenant_id, kb_id, generation, emb["dimensions"], emb["model"], contract.get("allow_lexical_fallback") is True, cfg)

    @property
    def collection(self) -> str:
        """以原始租户和库标识派生名称，隔离规范化后同名的知识库。"""
        scope = hashlib.sha256(f"{self.tenant_id}\0{self.kb_id}".encode()).hexdigest()
        return f"ragpro_{scope}_g{self.generation}"

    @property
    def index(self) -> str:
        """对应的纯词法与证据索引。"""
        return f"kb_lex_{self.collection}"

    @property
    def targets(self) -> tuple[str, str]:
        """需要同时取得可见性证明的目标。"""
        return (f"opensearch:{self.index}", f"qdrant:{self.collection}")

    def _filter(self, **terms: str | int) -> models.Filter:
        return models.Filter(
            must=[
                _term("tenant_id", self.tenant_id),
                _term("kb_id", self.kb_id),
                _term("generation", self.generation),
                *[_term(key, value) for key, value in terms.items()],
            ]
        )

    async def ensure(self) -> None:
        """幂等建集合，并校验并发建成的目标。"""
        async with qdrant_session(self.settings) as client:
            if not await client.collection_exists(self.collection):
                try:
                    await client.create_collection(self.collection, vectors_config=models.VectorParams(size=self.dimensions, distance=models.Distance.COSINE))
                except UnexpectedResponse as exc:
                    if exc.status_code != 409:
                        raise
            info = await client.get_collection(self.collection)
            vectors = info.config.params.vectors
            if not isinstance(vectors, models.VectorParams) or vectors.size != self.dimensions or vectors.distance != models.Distance.COSINE:
                raise RuntimeError("Qdrant 集合维度或距离与方案不一致")
            for key in ("tenant_id", "kb_id", "tags", "doc_uid", "build_uid", "generation"):
                kind = models.PayloadSchemaType.INTEGER if key == "generation" else models.PayloadSchemaType.KEYWORD
                if key not in info.payload_schema:
                    await client.create_payload_index(self.collection, field_name=key, field_schema=kind, wait=True)
                elif info.payload_schema[key].data_type != kind:
                    raise RuntimeError(f"Qdrant 过滤字段类型不匹配: {key}")

    async def write(self, entries: dict[str, dict[str, Any]]) -> None:
        """从待写批次移出向量，只向 Qdrant 写向量和过滤元数据。"""
        async with qdrant_session(self.settings) as client:
            items = list(entries.items())
            for offset in range(0, len(items), 128):
                points = []
                for doc_id, doc in items[offset : offset + 128]:
                    vector = doc.pop("dense_vec")
                    if len(vector) != self.dimensions or not all(math.isfinite(x) for x in vector) or not any(vector):
                        raise ValueError("Qdrant 向量无效")
                    payload = {key: doc[key] for key in ("tenant_id", "kb_id", "generation", "doc_uid", "doc_version", "build_uid", "chunk_index")}
                    payload.update(tags=_tags(doc["tag_facets"]))
                    points.append(models.PointStruct(id=doc_id, vector=vector, payload=payload))
                receipt = await client.upsert(self.collection, points=points, wait=True)
                if receipt.status != models.UpdateStatus.COMPLETED:
                    raise RuntimeError("Qdrant 尚未完成持久化")

    async def verify(self, build_uid: str, doc_uid: str, version: int, expected: dict[str, int]) -> bool:
        """按确定性 ID 从所有副本回读，核查归属、维度、数量与可检索性。"""
        if not expected:
            return False
        async with qdrant_session(self.settings) as client:
            if not await client.collection_exists(self.collection):
                return False
            count = await client.count(self.collection, count_filter=self._filter(build_uid=build_uid), exact=True)
            if count.count != len(expected):
                return False
            ids = list(expected)
            for offset in range(0, len(ids), 128):
                batch = ids[offset : offset + 128]
                rows = await client.retrieve(self.collection, ids=batch, with_vectors=True, consistency=models.ReadConsistencyType.ALL)
                if len(rows) != len(batch):
                    return False
                for row in rows:
                    data = row.payload or {}
                    key = str(row.id)
                    if key not in expected or not isinstance(row.vector, list) or len(row.vector) != self.dimensions:
                        return False
                    scope = (self.tenant_id, self.kb_id, self.generation, doc_uid, version, build_uid, expected[key])
                    if tuple(data.get(k) for k in ("tenant_id", "kb_id", "generation", "doc_uid", "doc_version", "build_uid", "chunk_index")) != scope:
                        return False
                condition = models.Filter(
                    must=[self._filter(build_uid=build_uid, doc_uid=doc_uid, doc_version=version), models.HasIdCondition(has_id=[*batch])]
                )
                visible = await client.query_points(
                    self.collection,
                    query=rows[0].vector,
                    query_filter=condition,
                    limit=len(batch),
                    consistency=models.ReadConsistencyType.ALL,
                    search_params=models.SearchParams(exact=True),
                )
                if {str(point.id) for point in visible.points} != set(batch):
                    return False
            return True

    async def search(self, vector: list[float], limit: int, tags: Sequence[str], excluded: Sequence[str]) -> dict[str, float]:
        """在候选截断之前限定授权范围、代际、标签和失效构建。"""
        condition = self._filter()
        condition.must = [*(condition.must or []), *[_term("tags", tag.strip()) for tag in tags if tag.strip()]]
        if excluded:
            condition.must_not = [models.FieldCondition(key="build_uid", match=models.MatchAny(any=list(excluded)))]
        async with qdrant_session(self.settings) as client:
            result = await client.query_points(
                self.collection, query=vector, query_filter=condition, limit=limit, consistency=models.ReadConsistencyType.ALL, with_payload=False
            )
            return {str(point.id): (point.score + 1) / 2 for point in result.points}

    async def delete_build(self, build_uid: str) -> None:
        """按冻结代际和构建删除，允许重复投递。"""
        async with qdrant_session(self.settings) as client:
            if await client.collection_exists(self.collection):
                await client.delete(self.collection, points_selector=models.FilterSelector(filter=self._filter(build_uid=build_uid)), wait=True)

    async def prune_page(self, doc_uids: list[str], retained: list[str]) -> None:
        """清除本页中已失效或未登记的写入，重试时无需依赖已删除的指针。"""
        if not doc_uids:
            return
        condition = self._filter()
        condition.must = [*(condition.must or []), models.FieldCondition(key="doc_uid", match=models.MatchAny(any=doc_uids))]
        if retained:
            condition.must_not = [models.FieldCondition(key="build_uid", match=models.MatchAny(any=retained))]
        async with qdrant_session(self.settings) as client:
            await client.delete(self.collection, points_selector=models.FilterSelector(filter=condition), wait=True)

    async def update_tags(self, build_uid: str, facets: list[str]) -> None:
        """更新过滤标签，不写入正文。"""
        async with qdrant_session(self.settings) as client:
            await client.set_payload(self.collection, payload={"tags": _tags(facets)}, points=self._filter(build_uid=build_uid), wait=True)
