# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 21:55:00
# @Author  : yangyuexiong
# @File    : indexer.py
"""真实 OpenSearch 构建索引写入器、逐项 Bulk 局部重试与刷新后可见性核验器（PR07）。"""

from __future__ import annotations

import asyncio
import json
import math
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from typing import Any

import httpx
from loguru import logger

from app.core.custom_exception import QoSDeferred, QoSWeightError
from app.core.enums import QoSPriority
from app.core.transitions import IndexVerificationProof
from app.integrations.model_gateway import (
    ModelGatewayClient,
    ModelGatewayError,
    ModelGatewayHTTPError,
    ModelGatewayQoSRejectedError,
    ModelGatewayTimeoutError,
)
from app.integrations.opensearch import (
    DEFAULT_DENSE_VECTOR_DIM,
    DENSE_VECTOR_FIELD,
    BulkClassification,
    BulkItemFailure,
    OpenSearchGateway,
    build_chunk_index_name,
    classify_bulk_items,
    ensure_chunk_index,
)
from app.integrations.qdrant import QdrantTarget
from app.pipelines.contracts import ChunkRecord
from app.utils.uuid_tools import deterministic_uuid5

_EMBEDDING_BATCH_SIZE = 32
_EMBEDDING_MAX_CONCURRENCY = 4
_EMBEDDING_MAX_TEXT_CHARS = 4000
_VERIFY_SCROLL_PAGE_SIZE = 500
_BULK_MAX_DOCS_PER_BATCH = 200
_BULK_MAX_BYTES_PER_BATCH = 4 * 1024 * 1024


def _l2_normalize_vector(vector: Sequence[float]) -> list[float]:
    """对入库向量做 L2 单位归一化。"""
    values = [float(val) for val in vector]
    norm = math.sqrt(sum(v * v for v in values))
    if norm <= 1e-12:
        return values
    return [v / norm for v in values]


def _estimate_bulk_item_bytes(index_name: str, doc_id: str, doc_body: dict[str, Any]) -> int:
    """估算单条 OpenSearch _bulk NDJSON 项的序列化字节长度（用于 4MiB 分批上限控制）。"""
    action_bytes = len(json.dumps({"index": {"_index": index_name, "_id": doc_id}}, separators=(",", ":")).encode("utf-8"))
    body_bytes = len(json.dumps(doc_body, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
    return action_bytes + body_bytes + 2


def _partition_bulk_doc_ids(
    doc_ids: Sequence[str],
    doc_entries_by_id: dict[str, dict[str, Any]],
    *,
    index_name: str,
    max_docs: int = _BULK_MAX_DOCS_PER_BATCH,
    max_bytes: int = _BULK_MAX_BYTES_PER_BATCH,
) -> list[tuple[str, ...]]:
    """按文档条数与估算字节预算双上限将待写入列表切分为有界 Bulk 子批。"""
    batches: list[tuple[str, ...]] = []
    current: list[str] = []
    current_bytes = 0
    for doc_id in doc_ids:
        item_bytes = _estimate_bulk_item_bytes(index_name, doc_id, doc_entries_by_id[doc_id])
        if current and (len(current) >= max_docs or (current_bytes + item_bytes) > max_bytes):
            batches.append(tuple(current))
            current = []
            current_bytes = 0
        current.append(doc_id)
        current_bytes += item_bytes
    if current:
        batches.append(tuple(current))
    return batches


def _is_payload_too_large_error(exc: Exception) -> bool:
    """判定底层 OpenSearch Bulk 异常是否属于 HTTP 413 Request Entity Too Large。"""
    status_code = getattr(exc, "status_code", None)
    if status_code == 413:
        return True
    response = getattr(exc, "response", None)
    if response is not None and getattr(response, "status_code", None) == 413:
        return True
    err_name = type(exc).__name__.lower()
    err_msg = str(exc).lower()
    return "413" in err_msg or "requestentitytoolarge" in err_name or "too large" in err_msg


LeaseRenewCallback = Callable[[str, int], Awaitable[bool]]


class IndexLeaseFencedError(RuntimeError):
    """索引写入或核验等待期续租失败时抛出的围栏中止异常。"""


class EmbeddingIndexError(RuntimeError):
    """Embedding 向量化阶段领域异常（携带结构化错误码与可重试语义，与 OpenSearch 故障严格隔离）。"""

    def __init__(self, *, error_code: str, detail: str, retryable: bool) -> None:
        """初始化 Embedding 错误码、详情与重试语义。"""
        super().__init__(detail)
        self.error_code = error_code
        self.detail = detail
        self.retryable = retryable


def _classify_embedding_gateway_exception(exc: Exception) -> EmbeddingIndexError:
    """将模型网关异常归类为独立的 Embedding 领域错误码与重试语义。"""
    if isinstance(exc, EmbeddingIndexError):
        return exc
    if isinstance(exc, (ModelGatewayTimeoutError, httpx.TimeoutException, TimeoutError)):
        return EmbeddingIndexError(
            error_code="EMBEDDING_TIMEOUT",
            detail=f"Embedding 模型网关请求超时: {exc}",
            retryable=True,
        )
    if isinstance(exc, ModelGatewayQoSRejectedError):
        return EmbeddingIndexError(
            error_code="EMBEDDING_RATE_LIMITED",
            detail=f"Embedding 请求受 QoS 限流或熔断保护: {exc}",
            retryable=True,
        )
    if isinstance(exc, ModelGatewayHTTPError):
        if exc.status_code in (401, 403):
            return EmbeddingIndexError(
                error_code="EMBEDDING_AUTH_FAILED",
                detail=f"Embedding 模型网关鉴权失败 (HTTP {exc.status_code}): {exc}",
                retryable=False,
            )
        if exc.status_code == 429:
            return EmbeddingIndexError(
                error_code="EMBEDDING_RATE_LIMITED",
                detail=f"Embedding 模型网关触发限流 (HTTP 429): {exc}",
                retryable=True,
            )
        if 400 <= exc.status_code < 500:
            return EmbeddingIndexError(
                error_code="EMBEDDING_MODEL_ERROR",
                detail=f"Embedding 请求参数或模型名无效 (HTTP {exc.status_code}): {exc}",
                retryable=False,
            )
        return EmbeddingIndexError(
            error_code="EMBEDDING_UNAVAILABLE",
            detail=f"Embedding 模型网关服务异常 (HTTP {exc.status_code}): {exc}",
            retryable=True,
        )
    if isinstance(exc, (ModelGatewayError, httpx.HTTPError, OSError)):
        return EmbeddingIndexError(
            error_code="EMBEDDING_UNAVAILABLE",
            detail=f"Embedding 模型网关不可达或调用失败: {exc}",
            retryable=True,
        )
    return EmbeddingIndexError(
        error_code="EMBEDDING_UNAVAILABLE",
        detail=f"Embedding 向量化调用异常: {exc}",
        retryable=True,
    )


def build_chunk_doc_id(build_uid: str, chunk_index: int) -> str:
    """按 build_uid 与块序号生成确定性 OpenSearch 文档 _id，保证局部重试绝对幂等。"""
    return deterministic_uuid5("chunk", build_uid, int(chunk_index))


@dataclass(frozen=True, slots=True)
class VisibilityVerificationResult:
    """单次 OpenSearch 可见性核验查询结果快照。"""

    index_name: str
    build_uid: str
    generation: int
    visible: bool
    verified_chunk_count: int
    expected_chunk_count: int
    missing_doc_ids: tuple[str, ...] = ()
    mismatched_doc_ids: tuple[str, ...] = ()
    reason: str = "ok"


@dataclass(frozen=True, slots=True)
class IndexBatchResult:
    """单次构建 OpenSearch 批量写入、局部重试与可见性核验完整结果。"""

    index_name: str
    build_uid: str
    generation: int
    total_chunks: int
    succeeded_doc_ids: tuple[str, ...]
    retryable_failures: tuple[BulkItemFailure, ...]
    permanent_failures: tuple[BulkItemFailure, ...]
    attempts: int
    sent_batches: tuple[tuple[str, ...], ...]
    visibility: VisibilityVerificationResult | None
    proof: IndexVerificationProof | None
    verified: bool
    error_code: str | None = None
    error_detail: str | None = None

    @property
    def failed_doc_ids(self) -> tuple[str, ...]:
        """返回仍需补发的临时失败文档 ID 列表。"""
        return tuple(item.item_id for item in self.retryable_failures if item.item_id is not None)

    @property
    def permanent_doc_ids(self) -> tuple[str, ...]:
        """返回不可重试的永久失败文档 ID 列表。"""
        return tuple(item.item_id for item in self.permanent_failures if item.item_id is not None)


def _coerce_bulk_classification(raw_result: Any) -> BulkClassification:
    """将 OpenSearch bulk 原始响应或分类对象统一规整为 BulkClassification。"""
    if isinstance(raw_result, BulkClassification):
        return raw_result
    if isinstance(raw_result, dict):
        return classify_bulk_items(raw_result)
    return BulkClassification()


def _parse_embeddings_response(response: dict[str, Any], expected_count: int) -> list[list[float]] | None:
    """解析模型网关 /v1/embeddings 响应为等长浮点稠密向量列表。"""
    if expected_count <= 0:
        return []

    raw_data = response.get("data")
    if isinstance(raw_data, list):
        indexed: list[tuple[int, list[float]]] = []
        for pos, item in enumerate(raw_data):
            if not isinstance(item, dict):
                continue
            vec = item.get("embedding")
            if isinstance(vec, list) and vec and all(isinstance(val, int | float) and not isinstance(val, bool) for val in vec):
                indexed.append((int(item.get("index", pos)), [float(val) for val in vec]))
        indices = [index for index, _ in indexed]
        expected_indices = set(range(expected_count))
        if len(indexed) == expected_count and len(set(indices)) == expected_count and set(indices) == expected_indices:
            indexed.sort(key=lambda pair: pair[0])
            return [vec for _, vec in indexed]

    return None


def _build_chunk_embedding_text(chunk: ChunkRecord) -> str:
    """构造单次不重复标题前缀的切块向量化输入文本（chunker 已前置紧凑标题路径）。"""
    doc_title = (chunk.doc_title or "").strip()
    body = (chunk.chunk_text or "").strip()
    if doc_title and not body.startswith(doc_title):
        return f"{doc_title}\n{body}"[:_EMBEDDING_MAX_TEXT_CHARS]
    return body[:_EMBEDDING_MAX_TEXT_CHARS]


async def resolve_chunk_dense_vectors(
    chunks: Sequence[ChunkRecord],
    *,
    model_gateway: ModelGatewayClient | None,
    embedding_model: str,
    priority: QoSPriority,
    dimensions: int = DEFAULT_DENSE_VECTOR_DIM,
) -> list[list[float]]:
    """为待索引切块调用真实 Embedding 模型生成稠密向量；严禁伪哈希兜底，支持有界并发批处理与独立错误码。"""
    texts = [_build_chunk_embedding_text(chunk) for chunk in chunks]
    if not texts:
        return []

    if model_gateway is None or not model_gateway.base_url.strip():
        raise EmbeddingIndexError(
            error_code="EMBEDDING_UNCONFIGURED",
            detail="Embedding 模型网关未配置，拒绝以伪向量继续索引构建",
            retryable=False,
        )

    expected_dim = int(dimensions)
    batches = [texts[start : start + _EMBEDDING_BATCH_SIZE] for start in range(0, len(texts), _EMBEDDING_BATCH_SIZE)]
    model_name = embedding_model or "embedding-default"

    async def _embed_batch(batch_texts: list[str]) -> list[list[float]]:
        try:
            response = await model_gateway.embeddings(
                payload={
                    "model": model_name,
                    "input": batch_texts,
                },
                priority=priority,
            )
        except (QoSDeferred, QoSWeightError):
            raise
        except Exception as exc:
            raise _classify_embedding_gateway_exception(exc) from exc
        parsed = _parse_embeddings_response(response, len(batch_texts))
        if parsed is None:
            raise EmbeddingIndexError(
                error_code="EMBEDDING_INVALID_RESPONSE",
                detail="Embedding 响应格式非法或向量条数不匹配",
                retryable=True,
            )
        for vec in parsed:
            if expected_dim > 0 and len(vec) != expected_dim:
                raise EmbeddingIndexError(
                    error_code="EMBEDDING_DIMENSION_MISMATCH",
                    detail=f"Embedding 向量维度不匹配: expected={expected_dim}, actual={len(vec)}",
                    retryable=False,
                )
        return parsed

    all_vectors: list[list[float]] = []
    for start in range(0, len(batches), _EMBEDDING_MAX_CONCURRENCY):
        batch_group = batches[start : start + _EMBEDDING_MAX_CONCURRENCY]
        batch_results = await asyncio.gather(*(_embed_batch(batch) for batch in batch_group))
        for batch_vecs in batch_results:
            all_vectors.extend(batch_vecs)
    return all_vectors


def build_chunk_index_document(
    chunk: ChunkRecord,
    *,
    generation: int,
    dense_vector: Sequence[float],
) -> dict[str, Any]:
    """将 ChunkRecord 映射为与在线检索契约完全一致的 OpenSearch 索引文档结构。"""
    return {
        "chunk_uid": chunk.chunk_uid,
        "tenant_id": chunk.tenant_id,
        "kb_id": chunk.kb_id,
        "doc_uid": chunk.doc_uid,
        "doc_version": int(chunk.doc_version),
        "generation": int(generation),
        "build_uid": chunk.build_uid,
        "chunk_index": int(chunk.chunk_index),
        "node_id": chunk.node_id,
        "parent_node_id": chunk.parent_node_id,
        "doc_title": chunk.doc_title,
        "heading_path": chunk.heading_path,
        "chunk_text": chunk.chunk_text,
        "raw_text": chunk.raw_text,
        "page_start": int(chunk.page_start),
        "std_code": chunk.std_code,
        "doc_year": chunk.doc_year,
        "tag_facets": list(chunk.tag_facets),
        "prov_boxes": list(chunk.prov_boxes),
        "token_count": int(chunk.token_count),
        DENSE_VECTOR_FIELD: _l2_normalize_vector(dense_vector),
    }


async def verify_build_visibility_in_opensearch(
    opensearch_gateway: OpenSearchGateway,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    doc_version: int,
    generation: int,
    build_uid: str,
    expected_chunks: Sequence[ChunkRecord],
    index_name: str | None = None,
) -> VisibilityVerificationResult:
    """执行真实 OpenSearch 检索查询，逐块核验构建数量、确定性 ID、文本内容与出处页码。"""
    target_index = index_name or build_chunk_index_name(tenant_id, kb_id)
    expected_by_id: dict[str, ChunkRecord] = {build_chunk_doc_id(build_uid, chunk.chunk_index): chunk for chunk in expected_chunks}
    expected_count = len(expected_by_id)
    if expected_count == 0:
        return VisibilityVerificationResult(
            index_name=target_index,
            build_uid=build_uid,
            generation=int(generation),
            visible=False,
            verified_chunk_count=0,
            expected_chunk_count=0,
            reason="empty_expected_chunks",
        )

    base_filter: list[dict[str, Any]] = [
        {"term": {"tenant_id": tenant_id}},
        {"term": {"kb_id": kb_id}},
        {"term": {"doc_uid": doc_uid}},
        {"term": {"doc_version": int(doc_version)}},
        {"term": {"build_uid": build_uid}},
        {"term": {"generation": int(generation)}},
    ]
    found_by_id: dict[str, dict[str, Any]] = {}
    search_after: list[Any] | None = None
    total_hits = 0
    page_size = _VERIFY_SCROLL_PAGE_SIZE

    while True:
        search_body: dict[str, Any] = {
            "size": page_size,
            "track_total_hits": True,
            "_source": [
                "chunk_uid",
                "chunk_index",
                "chunk_text",
                "doc_uid",
                "doc_version",
                "generation",
                "build_uid",
                "page_start",
            ],
            "query": {
                "bool": {
                    "filter": base_filter,
                },
            },
            "sort": [
                {"chunk_index": {"order": "asc"}},
                {"chunk_uid": {"order": "asc"}},
            ],
        }
        if search_after is not None:
            search_body["search_after"] = search_after

        response = await opensearch_gateway.search_documents(index=target_index, body=search_body)
        hits_block = response.get("hits") if isinstance(response, dict) else {}
        raw_hits = hits_block.get("hits") if isinstance(hits_block, dict) else []
        hits = [item for item in raw_hits if isinstance(item, dict)] if isinstance(raw_hits, list) else []
        if search_after is None:
            total_meta = hits_block.get("total") if isinstance(hits_block, dict) else None
            if isinstance(total_meta, dict):
                total_hits = int(total_meta.get("value", len(hits)))
            elif isinstance(total_meta, int):
                total_hits = total_meta
            else:
                total_hits = len(hits)

        if not hits:
            break

        for hit in hits:
            doc_id = str(hit.get("_id") or "").strip()
            source = hit.get("_source")
            if doc_id and isinstance(source, dict):
                found_by_id[doc_id] = source

        last_sort = hits[-1].get("sort")
        if len(hits) < page_size or not isinstance(last_sort, list) or not last_sort:
            break
        search_after = last_sort

    missing_ids: list[str] = []
    mismatched_ids: list[str] = []
    matched_count = 0
    for doc_id, expected_chunk in expected_by_id.items():
        source = found_by_id.get(doc_id)
        if source is None:
            missing_ids.append(doc_id)
            continue
        source_text = str(source.get("chunk_text") or "")
        source_version = int(source.get("doc_version") or 0)
        source_page = int(source.get("page_start") or 0)
        raw_idx = source.get("chunk_index")
        source_chunk_index = int(raw_idx) if raw_idx is not None else -1
        source_build_uid = str(source.get("build_uid") or "")
        if (
            source_text != expected_chunk.chunk_text
            or source_version != int(expected_chunk.doc_version)
            or source_page != int(expected_chunk.page_start)
            or source_chunk_index != int(expected_chunk.chunk_index)
            or source_build_uid != build_uid
        ):
            mismatched_ids.append(doc_id)
            continue
        matched_count += 1

    extra_count_mismatch = total_hits != expected_count
    is_visible = not missing_ids and not mismatched_ids and not extra_count_mismatch and matched_count == expected_count
    if is_visible:
        reason = "verified_visible"
    elif missing_ids:
        reason = f"missing_chunks:{len(missing_ids)}"
    elif mismatched_ids:
        reason = f"content_or_provenance_mismatch:{len(mismatched_ids)}"
    else:
        reason = f"total_hits_mismatch:expected={expected_count},actual={total_hits}"

    return VisibilityVerificationResult(
        index_name=target_index,
        build_uid=build_uid,
        generation=int(generation),
        visible=is_visible,
        verified_chunk_count=matched_count,
        expected_chunk_count=expected_count,
        missing_doc_ids=tuple(missing_ids),
        mismatched_doc_ids=tuple(mismatched_ids),
        reason=reason,
    )


async def index_and_verify_build(
    opensearch_gateway: OpenSearchGateway,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    doc_version: int,
    generation: int,
    build_uid: str,
    chunks: Sequence[ChunkRecord],
    qdrant: QdrantTarget | None = None,
    model_gateway: ModelGatewayClient | None = None,
    embedding_model: str = "",
    priority: QoSPriority = QoSPriority.P2_BULK,
    embedding_dim: int = DEFAULT_DENSE_VECTOR_DIM,
    manifest_digest: str | None = None,
    max_bulk_retries: int = 3,
    retry_delay_seconds: float = 0.05,
    auto_retry_retryable: bool = True,
    only_doc_ids: Sequence[str] | None = None,
    lease_renew_callback: LeaseRenewCallback | None = None,
) -> IndexBatchResult:
    """将构建切块写入真实 OpenSearch、逐项校验 Bulk 响应、仅重发失败项并在刷新后核验可见性。"""
    index_name = qdrant.index if qdrant else build_chunk_index_name(tenant_id, kb_id)
    if qdrant:
        if (tenant_id, kb_id, generation) != (qdrant.tenant_id, qdrant.kb_id, qdrant.generation):
            raise ValueError("向量目标与构建范围不一致")
        embedding_dim, embedding_model = qdrant.dimensions, qdrant.model
    chunk_list = list(chunks)
    if not chunk_list:
        return IndexBatchResult(
            index_name=index_name,
            build_uid=build_uid,
            generation=int(generation),
            total_chunks=0,
            succeeded_doc_ids=(),
            retryable_failures=(),
            permanent_failures=(),
            attempts=0,
            sent_batches=(),
            visibility=None,
            proof=IndexVerificationProof(
                build_uid=build_uid,
                generation=int(generation),
                chunk_count=0,
                expected_chunk_count=0,
                vector_dim=embedding_dim,
                expected_vector_dim=embedding_dim,
                targets_verified=False,
                refresh_visible=False,
                verified_targets=(),
                manifest_digest=manifest_digest,
            ),
            verified=False,
            error_code="EMPTY_BUILD_CHUNKS",
            error_detail="构建切块为空，拒绝推进 VERIFIED",
        )

    async def _renew(stage: str, pct: int) -> None:
        if lease_renew_callback is None:
            return
        ok = await lease_renew_callback(stage, pct)
        if not ok:
            raise IndexLeaseFencedError(f"lease_renew_fenced_during_{stage}")

    await _renew("indexing", 86)

    selected_set = {str(item).strip() for item in only_doc_ids or () if str(item).strip()}
    selected_chunks = (
        [chunk for chunk in chunk_list if build_chunk_doc_id(build_uid, chunk.chunk_index) in selected_set] if only_doc_ids is not None else chunk_list
    )
    dense_vectors = await resolve_chunk_dense_vectors(
        selected_chunks,
        model_gateway=model_gateway,
        embedding_model=embedding_model,
        priority=priority,
        dimensions=embedding_dim,
    )
    resolved_dim = len(dense_vectors[0]) if dense_vectors else int(embedding_dim)
    await ensure_chunk_index(
        opensearch_gateway,
        tenant_id=tenant_id,
        kb_id=kb_id,
        dimension=resolved_dim,
        qdrant=qdrant,
    )

    doc_entries_by_id: dict[str, dict[str, Any]] = {}
    ordered_doc_ids: list[str] = []
    for chunk, dense_vec in zip(selected_chunks, dense_vectors, strict=True):
        doc_id = build_chunk_doc_id(build_uid, chunk.chunk_index)
        doc_entries_by_id[doc_id] = build_chunk_index_document(
            chunk,
            generation=int(generation),
            dense_vector=dense_vec,
        )
        ordered_doc_ids.append(doc_id)

    expected = {build_chunk_doc_id(build_uid, chunk.chunk_index): chunk.chunk_index for chunk in chunk_list}
    if len(expected) != len(chunk_list):
        raise ValueError("构建包含重复块序号")
    if qdrant:
        await qdrant.write(doc_entries_by_id)
    pending_ids = list(ordered_doc_ids)
    all_expected_ids = [build_chunk_doc_id(build_uid, chunk.chunk_index) for chunk in chunk_list]
    succeeded_ids: list[str] = [doc_id for doc_id in all_expected_ids if doc_id not in set(pending_ids)]
    sent_batches: list[tuple[str, ...]] = []
    remaining_retryable: list[BulkItemFailure] = []
    accumulated_permanent: list[BulkItemFailure] = []
    attempts = 0
    max_attempts = max(1, int(max_bulk_retries)) if auto_retry_retryable else 1

    while pending_ids and attempts < max_attempts:
        attempts += 1
        await _renew("indexing", min(92, 86 + attempts * 2))

        sub_batches: list[tuple[str, ...]] = _partition_bulk_doc_ids(
            pending_ids,
            doc_entries_by_id,
            index_name=index_name,
        )
        attempt_retryable: list[BulkItemFailure] = []
        sub_idx = 0
        while sub_idx < len(sub_batches):
            batch_ids = sub_batches[sub_idx]
            if sub_idx > 0:
                await _renew("indexing", min(92, 86 + attempts * 2))
            bulk_body: list[dict[str, Any]] = []
            for doc_id in batch_ids:
                bulk_body.append({"index": {"_index": index_name, "_id": doc_id}})
                bulk_body.append(doc_entries_by_id[doc_id])

            try:
                raw_bulk = await opensearch_gateway.bulk_write(bulk_body, refresh=False)
            except Exception as exc:
                if _is_payload_too_large_error(exc) and len(batch_ids) > 1:
                    mid = len(batch_ids) // 2
                    logger.warning(
                        f"OpenSearch Bulk 触发 413 体积超限，自动二分拆批重试: batch_size={len(batch_ids)} -> ({mid}, {len(batch_ids) - mid})",
                    )
                    sub_batches[sub_idx : sub_idx + 1] = [batch_ids[:mid], batch_ids[mid:]]
                    continue
                raise

            sent_batches.append(batch_ids)
            classification = _coerce_bulk_classification(raw_bulk)

            for ok_id in classification.succeeded_ids:
                if ok_id not in succeeded_ids:
                    succeeded_ids.append(ok_id)
            accumulated_permanent.extend(classification.permanent_failures)
            attempt_retryable.extend(classification.retryable_failures)

            # 若 Bulk 响应未覆盖全部发送项（例如截断响应），把缺失项视为可重试失败以阻止虚假 VERIFIED。
            accounted_ids = set(classification.succeeded_ids) | set(classification.retryable_ids) | set(classification.permanent_ids)
            attempt_retryable.extend(
                BulkItemFailure(
                    item_id=sent_id,
                    action="index",
                    status=503,
                    error_type="missing_bulk_item_response",
                    reason="bulk response omitted item result",
                )
                for sent_id in batch_ids
                if sent_id not in accounted_ids
            )

            if accumulated_permanent:
                break
            sub_idx += 1

        remaining_retryable = attempt_retryable
        if accumulated_permanent:
            break
        if not remaining_retryable:
            pending_ids = []
            break

        pending_ids = [item.item_id for item in remaining_retryable if item.item_id is not None]
        if not auto_retry_retryable or attempts >= max_attempts:
            break
        if retry_delay_seconds > 0:
            await asyncio.sleep(retry_delay_seconds)

    if accumulated_permanent or remaining_retryable:
        err_code = "OPENSEARCH_BULK_PERMANENT_FAILURE" if accumulated_permanent else "OPENSEARCH_BULK_PARTIAL_FAILURE"
        err_detail = f"Bulk 写入存在失败项: retryable={len(remaining_retryable)}, permanent={len(accumulated_permanent)}"
        failed_proof = IndexVerificationProof(
            build_uid=build_uid,
            generation=int(generation),
            chunk_count=len(succeeded_ids),
            expected_chunk_count=len(chunk_list),
            vector_dim=resolved_dim,
            expected_vector_dim=resolved_dim,
            targets_verified=False,
            refresh_visible=False,
            verified_targets=(),
            manifest_digest=manifest_digest,
        )
        return IndexBatchResult(
            index_name=index_name,
            build_uid=build_uid,
            generation=int(generation),
            total_chunks=len(chunk_list),
            succeeded_doc_ids=tuple(succeeded_ids),
            retryable_failures=tuple(remaining_retryable),
            permanent_failures=tuple(accumulated_permanent),
            attempts=attempts,
            sent_batches=tuple(sent_batches),
            visibility=None,
            proof=failed_proof,
            verified=False,
            error_code=err_code,
            error_detail=err_detail,
        )

    # 所有项写入成功后显式刷新索引并在核验前续租。
    await _renew("indexing", 93)
    await opensearch_gateway.refresh_index(index=index_name)
    await _renew("indexing", 94)

    visibility = await verify_build_visibility_in_opensearch(
        opensearch_gateway,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=doc_uid,
        doc_version=int(doc_version),
        generation=int(generation),
        build_uid=build_uid,
        expected_chunks=chunk_list,
        index_name=index_name,
    )

    if qdrant and visibility.visible and not await qdrant.verify(build_uid, doc_uid, doc_version, expected):
        raise RuntimeError("Qdrant 构建缺块、归属错误或不可检索")
    targets = qdrant.targets if qdrant else (f"opensearch:{index_name}",)
    proof = IndexVerificationProof(
        build_uid=build_uid,
        generation=int(generation),
        chunk_count=visibility.verified_chunk_count,
        expected_chunk_count=visibility.expected_chunk_count,
        vector_dim=resolved_dim,
        expected_vector_dim=resolved_dim,
        targets_verified=visibility.visible,
        refresh_visible=visibility.visible,
        verified_targets=targets if visibility.visible else (),
        manifest_digest=manifest_digest,
    )
    return IndexBatchResult(
        index_name=index_name,
        build_uid=build_uid,
        generation=int(generation),
        total_chunks=len(chunk_list),
        succeeded_doc_ids=tuple(succeeded_ids),
        retryable_failures=(),
        permanent_failures=(),
        attempts=attempts,
        sent_batches=tuple(sent_batches),
        visibility=visibility,
        proof=proof,
        verified=visibility.visible,
        error_code=None if visibility.visible else "OPENSEARCH_VISIBILITY_MISMATCH",
        error_detail=None if visibility.visible else visibility.reason,
    )


__all__ = [
    "IndexBatchResult",
    "IndexLeaseFencedError",
    "LeaseRenewCallback",
    "VisibilityVerificationResult",
    "build_chunk_doc_id",
    "build_chunk_index_document",
    "index_and_verify_build",
    "resolve_chunk_dense_vectors",
    "verify_build_visibility_in_opensearch",
]
