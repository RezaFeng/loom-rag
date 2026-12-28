# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:39:00
# @Author  : yangyuexiong
# @File    : opensearch.py
"""OpenSearch 异步网关与批量写入逐项响应分类器。"""

import re
from dataclasses import dataclass, field
from typing import Any

from loguru import logger

_INDEX_SEGMENT_SANITIZE_PATTERN = re.compile(r"[^a-z0-9_-]+")
DENSE_VECTOR_FIELD = "dense_vec"
DEFAULT_DENSE_VECTOR_DIM = 1024


def build_chunk_index_name(tenant_id: str, kb_id: str) -> str:
    """按租户与知识库生成规范化的 OpenSearch 切块索引名。

    Args:
        tenant_id: 租户标识。
        kb_id: 知识库标识。

    Returns:
        规范化的小写 OpenSearch 索引名称。
    """
    tenant_part = _INDEX_SEGMENT_SANITIZE_PATTERN.sub("_", tenant_id.strip().lower()).strip("_") or "default"
    kb_part = _INDEX_SEGMENT_SANITIZE_PATTERN.sub("_", kb_id.strip().lower()).strip("_") or "default"
    return f"kb_chunks_{tenant_part}_{kb_part}"


def build_chunk_index_mapping(
    *,
    dimension: int = DEFAULT_DENSE_VECTOR_DIM,
    number_of_shards: int = 1,
    number_of_replicas: int = 0,
    server_major_version: int = 2,
) -> dict[str, Any]:
    """按 OpenSearch 主版本构造切块索引设置与 dense_vec kNN 映射（兼容 2.x 与 3.x）。

    Args:
        dimension: ``dense_vec`` kNN 向量维度，默认 1024。
        number_of_shards: 主分片数量。
        number_of_replicas: 副本分片数量。
        server_major_version: OpenSearch 集群主版本号，默认 2（兼容 2.18.0）。

    Returns:
        可直接传入 ``indices.create(body=...)`` 的 OpenSearch 索引配置字典。
    """
    resolved_dim = max(1, int(dimension))
    index_settings: dict[str, Any] = {
        "number_of_shards": max(1, int(number_of_shards)),
        "number_of_replicas": max(0, int(number_of_replicas)),
        "knn": True,
    }
    if server_major_version >= 3:
        index_settings["codec"] = "zstd_no_dict"
        index_settings["knn.derived_source.enabled"] = True
        dense_vec_mapping: dict[str, Any] = {
            "type": "knn_vector",
            "dimension": resolved_dim,
            "data_type": "float",
            "mode": "on_disk",
            "compression_level": "32x",
            "space_type": "cosinesimil",
            "method": {
                "name": "hnsw",
                "engine": "faiss",
                "parameters": {
                    "ef_construction": 128,
                    "m": 16,
                },
            },
        }
    else:
        dense_vec_mapping = {
            "type": "knn_vector",
            "dimension": resolved_dim,
            "method": {
                "name": "hnsw",
                "space_type": "innerproduct",
                "engine": "faiss",
                "parameters": {
                    "ef_construction": 128,
                    "m": 16,
                },
            },
        }

    return {
        "settings": {
            "index": index_settings,
        },
        "mappings": {
            "properties": {
                "chunk_uid": {"type": "keyword"},
                "tenant_id": {"type": "keyword"},
                "kb_id": {"type": "keyword"},
                "doc_uid": {"type": "keyword"},
                "doc_version": {"type": "integer"},
                "generation": {"type": "integer"},
                "build_uid": {"type": "keyword"},
                "chunk_index": {"type": "integer"},
                "node_id": {"type": "keyword"},
                "parent_node_id": {"type": "keyword"},
                "doc_title": {"type": "text"},
                "heading_path": {"type": "text"},
                "chunk_text": {"type": "text", "index_options": "positions"},
                "raw_text": {"type": "text", "index": False},
                "page_start": {"type": "integer"},
                "std_code": {"type": "keyword"},
                "doc_year": {"type": "short"},
                "tag_facets": {"type": "keyword"},
                "prov_boxes": {"type": "object", "enabled": False},
                "token_count": {"type": "integer"},
                DENSE_VECTOR_FIELD: dense_vec_mapping,
            },
        },
    }


RETRYABLE_HTTP_STATUSES = frozenset(
    {
        429,
        502,
        503,
        504,
    },
)
RETRYABLE_ERROR_TYPES = frozenset(
    {
        "circuit_breaking_exception",
        "es_rejected_execution_exception",
        "rejected_execution_exception",
        "timeout_exception",
        "unavailable_shards_exception",
    },
)


@dataclass(frozen=True, slots=True)
class BulkItemFailure:
    """单条 OpenSearch 批量写入失败明细。"""

    item_id: str | None
    action: str
    status: int
    error_type: str | None
    reason: str | None
    raw_item: dict[str, Any] = field(default_factory=dict)


@dataclass(slots=True)
class BulkClassification:
    """OpenSearch 批量写入响应分类结果。"""

    succeeded_ids: list[str] = field(default_factory=list)
    retryable_failures: list[BulkItemFailure] = field(default_factory=list)
    permanent_failures: list[BulkItemFailure] = field(default_factory=list)

    @property
    def has_errors(self) -> bool:
        """判断批量响应中是否存在任意失败项。"""
        return bool(self.retryable_failures or self.permanent_failures)

    @property
    def retryable_ids(self) -> list[str]:
        """返回所有需要重试的临时失败文档 ID 列表。"""
        return [item.item_id for item in self.retryable_failures if item.item_id is not None]

    @property
    def permanent_ids(self) -> list[str]:
        """返回所有不可重试的永久失败文档 ID 列表。"""
        return [item.item_id for item in self.permanent_failures if item.item_id is not None]


def _extract_error_details(error_payload: Any) -> tuple[str | None, str | None, set[str]]:
    """从 OpenSearch 项级错误对象中提取错误类型、原因及根因类型集合。"""
    if isinstance(error_payload, str):
        return error_payload, error_payload, {error_payload}
    if not isinstance(error_payload, dict):
        return None, None, set()

    error_type = error_payload.get("type")
    reason = error_payload.get("reason")
    error_types: set[str] = set()
    if isinstance(error_type, str) and error_type:
        error_types.add(error_type)

    caused_by = error_payload.get("caused_by")
    while isinstance(caused_by, dict):
        cause_type = caused_by.get("type")
        if isinstance(cause_type, str) and cause_type:
            error_types.add(cause_type)
        caused_by = caused_by.get("caused_by")

    return (
        error_type if isinstance(error_type, str) else None,
        reason if isinstance(reason, str) else None,
        error_types,
    )


def classify_bulk_items(response: dict[str, Any]) -> BulkClassification:
    """逐项检查 OpenSearch bulk 响应，拆分成功、临时可重试与永久失败项。"""
    classification = BulkClassification()
    items = response.get("items")
    if not isinstance(items, list):
        return classification

    for entry in items:
        if not isinstance(entry, dict) or not entry:
            continue
        action, detail = next(iter(entry.items()))
        if not isinstance(detail, dict):
            continue

        raw_id = detail.get("_id")
        item_id = str(raw_id) if raw_id is not None else None
        status = int(detail.get("status", 0) or 0)
        error_payload = detail.get("error")

        if 200 <= status < 300 and not error_payload:
            if item_id is not None:
                classification.succeeded_ids.append(item_id)
            continue

        error_type, reason, all_error_types = _extract_error_details(error_payload)
        failure = BulkItemFailure(
            item_id=item_id,
            action=str(action),
            status=status,
            error_type=error_type,
            reason=reason,
            raw_item=detail,
        )

        if status in RETRYABLE_HTTP_STATUSES or bool(all_error_types & RETRYABLE_ERROR_TYPES):
            classification.retryable_failures.append(failure)
        else:
            classification.permanent_failures.append(failure)

    return classification


class OpenSearchGateway:
    """封装 opensearch-py AsyncOpenSearch 的异步检索引擎网关。"""

    def __init__(
        self,
        hosts: list[str] | None = None,
        username: str = "",
        password: str = "",
        verify_certs: bool = False,
        timeout_seconds: float = 10.0,
        client: Any | None = None,
    ) -> None:
        """初始化 OpenSearch 连接参数与可选的外部异步客户端。"""
        self.hosts = list(hosts) if hosts else ["http://127.0.0.1:9200"]
        self.username = username
        self.password = password
        self.verify_certs = bool(verify_certs)
        self.timeout_seconds = float(timeout_seconds)
        self._client = client
        self._server_major_version: int | None = None

    @classmethod
    def from_settings(cls, settings: Any) -> "OpenSearchGateway":
        """根据应用配置构造 OpenSearchGateway 实例。"""
        return cls(
            hosts=getattr(settings, "OPENSEARCH_HOSTS", ["http://127.0.0.1:9200"]),
            username=getattr(settings, "OPENSEARCH_USERNAME", ""),
            password=getattr(settings, "OPENSEARCH_PASSWORD", ""),
            verify_certs=getattr(settings, "OPENSEARCH_VERIFY_CERTS", False),
            timeout_seconds=getattr(settings, "OPENSEARCH_TIMEOUT_SECONDS", 10.0),
        )

    def _get_client(self) -> Any:
        """延迟创建 AsyncOpenSearch 客户端，避免导入阶段强依赖外部包。"""
        if self._client is None:
            from opensearchpy import AsyncOpenSearch

            kwargs: dict[str, Any] = {
                "hosts": self.hosts,
                "verify_certs": self.verify_certs,
                "timeout": self.timeout_seconds,
            }
            if self.username or self.password:
                kwargs["http_auth"] = (self.username, self.password)
            self._client = AsyncOpenSearch(**kwargs)
        return self._client

    @staticmethod
    def classify_bulk_items(response: dict[str, Any]) -> BulkClassification:
        """逐项分类 OpenSearch bulk 写入响应。"""
        return classify_bulk_items(response)

    async def bulk_write(self, body: list[dict[str, Any]] | str, refresh: bool | str = False) -> BulkClassification:
        """执行批量写入并返回逐项分类后的结果。"""
        client = self._get_client()
        response = await client.bulk(body=body, refresh=refresh)
        return self.classify_bulk_items(response)

    async def search_documents(
        self,
        *,
        index: str,
        body: dict[str, Any],
    ) -> dict[str, Any]:
        """执行 OpenSearch 异步检索查询并返回原始响应字典。

        Args:
            index: 目标索引名称。
            body: OpenSearch 3.x 查询 DSL 字典。

        Returns:
            OpenSearch 返回的检索响应字典。
        """
        client = self._get_client()
        response = await client.search(index=index, body=body)
        return dict(response) if isinstance(response, dict) else {}

    async def ensure_index(
        self,
        *,
        index: str,
        body: dict[str, Any],
    ) -> bool:
        """幂等创建目标 OpenSearch 索引。

        Args:
            index: 目标索引名称。
            body: 包含 ``settings`` 与 ``mappings`` 的索引定义字典。

        Returns:
            若本次实际触发了索引创建返回 ``True``，已存在时返回 ``False``。
        """
        client = self._get_client()
        indices_api = client.indices
        exists = await indices_api.exists(index=index)
        if exists:
            return False
        try:
            await indices_api.create(index=index, body=body)
            return True
        except Exception as exc:
            if "resource_already_exists_exception" in str(exc).lower():
                return False
            raise

    async def refresh_index(self, *, index: str) -> dict[str, Any]:
        """显式触发目标索引刷新以保证新写入切块在后续核验查询中立即可见。"""
        client = self._get_client()
        response = await client.indices.refresh(index=index)
        return dict(response) if isinstance(response, dict) else {}

    async def delete_index(self, *, index: str) -> bool:
        """幂等删除目标 OpenSearch 索引，不存在时返回 False。"""
        client = self._get_client()
        indices_api = client.indices
        exists = await indices_api.exists(index=index)
        if not exists:
            return False
        try:
            await indices_api.delete(index=index)
            return True
        except Exception as exc:
            if "index_not_found_exception" in str(exc).lower() or "404" in str(exc):
                return False
            raise

    async def delete_by_query(
        self,
        *,
        index: str,
        body: dict[str, Any],
        refresh: bool = True,
    ) -> dict[str, Any]:
        """按查询条件清理目标索引中的过期构建切块（索引不存在时静默返回 0 删除）。"""
        client = self._get_client()
        try:
            response = await client.delete_by_query(
                index=index,
                body=body,
                refresh=refresh,
                conflicts="proceed",
            )
            return dict(response) if isinstance(response, dict) else {}
        except Exception as exc:
            if "index_not_found_exception" in str(exc).lower() or "404" in str(exc):
                return {"deleted": 0, "not_found": True}
            raise

    async def update_by_query(
        self,
        *,
        index: str,
        body: dict[str, Any],
        refresh: bool = True,
    ) -> dict[str, Any]:
        """按查询条件原子更新目标索引中的切块字段（例如按 build_uid 刷新 tag_facets）。"""
        client = self._get_client()
        try:
            response = await client.update_by_query(
                index=index,
                body=body,
                refresh=refresh,
                conflicts="proceed",
            )
            return dict(response) if isinstance(response, dict) else {}
        except Exception as exc:
            if "index_not_found_exception" in str(exc).lower() or "404" in str(exc):
                return {"updated": 0, "not_found": True}
            raise

    async def count_documents(
        self,
        *,
        index: str,
        body: dict[str, Any] | None = None,
    ) -> int:
        """统计目标索引中匹配查询条件的文档总数（索引不存在时返回 0）。"""
        client = self._get_client()
        try:
            response = await client.count(index=index, body=body)
            return int(response.get("count", 0)) if isinstance(response, dict) else 0
        except Exception as exc:
            if "index_not_found_exception" in str(exc).lower() or "404" in str(exc):
                return 0
            raise

    async def detect_server_major_version(self) -> int:
        """探测并缓存 OpenSearch 集群主版本号。"""
        if self._server_major_version is not None:
            return self._server_major_version

        client = self._get_client()
        payload = await client.info()
        major = int(payload["version"]["number"].split(".", 1)[0])
        if major not in {2, 3}:
            raise ValueError(f"不支持的 OpenSearch 主版本 {major}")
        self._server_major_version = major
        return major

    async def ping(self) -> bool:
        """探测 OpenSearch 集群连通性。"""
        try:
            client = self._get_client()
            return bool(await client.ping())
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"OpenSearch 连通性探测失败: {exc}")
            return False

    async def close(self) -> None:
        """关闭底层 AsyncOpenSearch 客户端连接池。"""
        if self._client is None:
            return
        client = self._client
        self._client = None
        await client.close()


async def ensure_chunk_index(
    gateway: OpenSearchGateway,
    *,
    tenant_id: str,
    kb_id: str,
    dimension: int = DEFAULT_DENSE_VECTOR_DIM,
    number_of_shards: int = 1,
    number_of_replicas: int = 0,
) -> bool:
    """按租户与知识库幂等确保 OpenSearch 切块索引及 dense_vec 映射已就绪。

    Args:
        gateway: OpenSearch 异步网关实例。
        tenant_id: 租户标识。
        kb_id: 知识库标识。
        dimension: ``dense_vec`` kNN 向量维度。
        number_of_shards: 主分片数。
        number_of_replicas: 副本分片数。

    Returns:
        本次新建索引返回 ``True``，已存在返回 ``False``。
    """
    server_major_version = await gateway.detect_server_major_version()
    index_name = build_chunk_index_name(tenant_id, kb_id)
    mapping_body = build_chunk_index_mapping(
        dimension=dimension,
        number_of_shards=number_of_shards,
        number_of_replicas=number_of_replicas,
        server_major_version=server_major_version,
    )
    return await gateway.ensure_index(index=index_name, body=mapping_body)
