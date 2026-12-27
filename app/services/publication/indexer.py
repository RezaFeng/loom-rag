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
from dataclasses import dataclass, replace
from typing import Any

from loguru import logger

from app.core.enums import QoSPriority
from app.core.transitions import IndexVerificationProof
from app.integrations.model_gateway import ModelGatewayClient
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
from app.integrations.storage import RustFSClient
from app.pipelines.contracts import ChunkRecord
from app.retrieval.index_backend import (
    build_dense_vector_sidecar_key,
    compute_local_dense_vector,
    pack_dense_vectors_payload,
)
from app.utils.uuid_tools import deterministic_uuid5

_EMBEDDING_BATCH_SIZE = 32
_EMBEDDING_MAX_TEXT_CHARS = 4000
_VERIFY_SCROLL_PAGE_SIZE = 500
_BULK_MAX_DOCS_PER_BATCH = 200
_BULK_MAX_BYTES_PER_BATCH = 4 * 1024 * 1024


def _l2_normalize_vector(vector: Sequence[float]) -> list[float]:
    """对稠密向量做 L2 单位归一化，使 OpenSearch 2.x innerproduct 与余弦相似度严格等价。"""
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
        if len(indexed) == expected_count:
            indexed.sort(key=lambda pair: pair[0])
            return [vec for _, vec in indexed]

    raw_embeddings = response.get("embeddings")
    if isinstance(raw_embeddings, list) and len(raw_embeddings) == expected_count:
        parsed: list[list[float]] = [
            [float(val) for val in vec]
            for vec in raw_embeddings
            if isinstance(vec, list) and vec and all(isinstance(val, int | float) and not isinstance(val, bool) for val in vec)
        ]
        if len(parsed) == expected_count:
            return parsed

    single_vec = response.get("embedding")
    if (
        expected_count == 1
        and isinstance(single_vec, list)
        and single_vec
        and all(isinstance(val, int | float) and not isinstance(val, bool) for val in single_vec)
    ):
        return [[float(val) for val in single_vec]]

    return None


async def resolve_chunk_dense_vectors(
    chunks: Sequence[ChunkRecord],
    *,
    model_gateway: ModelGatewayClient | None,
    embedding_model: str,
    dimensions: int = DEFAULT_DENSE_VECTOR_DIM,
    allow_local_fallback: bool = True,
) -> list[list[float]]:
    """为待索引切块生成稠密向量；配置模型网关时按批调用 /v1/embeddings，离线或异常时回退本地确定性投影。"""
    texts = [f"{chunk.doc_title} {chunk.heading_path} {chunk.chunk_text}".strip()[:_EMBEDDING_MAX_TEXT_CHARS] for chunk in chunks]
    if not texts:
        return []

    if model_gateway is not None and model_gateway.base_url.strip():
        try:
            all_vectors: list[list[float]] = []
            for start in range(0, len(texts), _EMBEDDING_BATCH_SIZE):
                batch_texts = texts[start : start + _EMBEDDING_BATCH_SIZE]
                response = await model_gateway.embeddings(
                    payload={
                        "model": embedding_model or "embedding-default",
                        "input": batch_texts,
                    },
                    priority=QoSPriority.P2_BULK,
                )
                parsed = _parse_embeddings_response(response, len(batch_texts))
                if parsed is None:
                    raise ValueError("embeddings 响应格式非法或数量不匹配")
                all_vectors.extend(parsed)
            return all_vectors
        except Exception as exc:
            if not allow_local_fallback:
                raise
            logger.warning(f"构建索引批量向量化失败，回退确定性本地稠密投影: {type(exc).__name__}: {exc}")

    if not allow_local_fallback:
        return []
    return [compute_local_dense_vector(text, dimensions=dimensions) for text in texts]


async def persist_build_dense_vectors(
    chunks: list[ChunkRecord],
    *,
    build_uid: str,
    model_gateway: ModelGatewayClient | None,
    storage: RustFSClient,
    embedding_model: str,
    dimensions: int = DEFAULT_DENSE_VECTOR_DIM,
    precomputed_vectors: list[list[float]] | None = None,
) -> list[ChunkRecord]:
    """为单次文档构建生成（或复用）稠密向量并写入对象存储旁路。"""
    clean_model = embedding_model.strip()
    if not chunks or not build_uid or not clean_model:
        return chunks

    vectors: list[list[float]] = []
    if precomputed_vectors is not None and len(precomputed_vectors) == len(chunks):
        vectors = precomputed_vectors
    elif model_gateway is not None and model_gateway.base_url.strip():
        try:
            vectors = await resolve_chunk_dense_vectors(
                chunks,
                model_gateway=model_gateway,
                embedding_model=clean_model,
                dimensions=dimensions,
                allow_local_fallback=False,
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"本地稠密向量旁路生成失败: build={build_uid}, err={type(exc).__name__}: {exc}")
            return chunks
    else:
        return chunks

    if len(vectors) != len(chunks):
        return chunks

    try:
        sidecar_key = build_dense_vector_sidecar_key(build_uid, clean_model)
        packed = pack_dense_vectors_payload(
            [str(chunk.chunk_uid) for chunk in chunks],
            vectors,
            model_name=clean_model,
        )
        await storage.put_object(storage.bucket_docpack, sidecar_key, packed, content_type="application/octet-stream")
    except Exception as exc:  # noqa: BLE001
        logger.warning(f"稠密向量旁路落盘失败: build={build_uid}, err={type(exc).__name__}: {exc}")

    return [replace(chunk, dense_vector=tuple(float(v) for v in vec)) for chunk, vec in zip(chunks, vectors, strict=True)]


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
    model_gateway: ModelGatewayClient | None = None,
    embedding_model: str = "",
    embedding_dim: int = DEFAULT_DENSE_VECTOR_DIM,
    manifest_digest: str | None = None,
    max_bulk_retries: int = 3,
    retry_delay_seconds: float = 0.05,
    auto_retry_retryable: bool = True,
    only_doc_ids: Sequence[str] | None = None,
    lease_renew_callback: LeaseRenewCallback | None = None,
) -> IndexBatchResult:
    """将构建切块写入真实 OpenSearch、逐项校验 Bulk 响应、仅重发失败项并在刷新后核验可见性。"""
    index_name = build_chunk_index_name(tenant_id, kb_id)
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

    dense_vectors = await resolve_chunk_dense_vectors(
        chunk_list,
        model_gateway=model_gateway,
        embedding_model=embedding_model,
        dimensions=embedding_dim,
        allow_local_fallback=True,
    )
    resolved_dim = len(dense_vectors[0]) if dense_vectors else int(embedding_dim)
    await ensure_chunk_index(
        opensearch_gateway,
        tenant_id=tenant_id,
        kb_id=kb_id,
        dimension=resolved_dim,
    )

    doc_entries_by_id: dict[str, dict[str, Any]] = {}
    ordered_doc_ids: list[str] = []
    for chunk, dense_vec in zip(chunk_list, dense_vectors, strict=True):
        doc_id = build_chunk_doc_id(build_uid, chunk.chunk_index)
        doc_entries_by_id[doc_id] = build_chunk_index_document(
            chunk,
            generation=int(generation),
            dense_vector=dense_vec,
        )
        ordered_doc_ids.append(doc_id)

    if only_doc_ids is not None:
        selected_set = {str(item).strip() for item in only_doc_ids if str(item).strip()}
        pending_ids = [doc_id for doc_id in ordered_doc_ids if doc_id in selected_set]
    else:
        pending_ids = list(ordered_doc_ids)

    succeeded_ids: list[str] = [doc_id for doc_id in ordered_doc_ids if doc_id not in set(pending_ids)]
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

    proof = IndexVerificationProof(
        build_uid=build_uid,
        generation=int(generation),
        chunk_count=visibility.verified_chunk_count,
        expected_chunk_count=visibility.expected_chunk_count,
        vector_dim=resolved_dim,
        expected_vector_dim=resolved_dim,
        targets_verified=visibility.visible,
        refresh_visible=visibility.visible,
        verified_targets=(f"opensearch:{index_name}",) if visibility.visible else (),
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
    "persist_build_dense_vectors",
    "resolve_chunk_dense_vectors",
    "verify_build_visibility_in_opensearch",
]
