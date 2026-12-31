# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 21:55:00
# @Author  : yangyuexiong
# @File    : indexer.py
"""Qdrant 稠密+稀疏单引擎与 PG 在线证据双目标写入器、局部重试与一致性可见核验器（PR23）。"""

from __future__ import annotations

import asyncio
import math
import time
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from typing import Any

import httpx
from loguru import logger
from redis.exceptions import RedisError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.custom_exception import QoSDeferred, QoSWeightError
from app.core.enums import CircuitCompartment, QoSPriority
from app.core.transitions import IndexVerificationProof
from app.db import session as db_session
from app.integrations.model_gateway import (
    ModelGatewayClient,
    ModelGatewayError,
    ModelGatewayHTTPError,
    ModelGatewayQoSRejectedError,
    ModelGatewayTimeoutError,
)
from app.integrations.qos import WEIGHT_TEXT_UNIT
from app.integrations.vector_store import (
    DEFAULT_DENSE_VECTOR_DIM,
    HybridVectorPoint,
    HybridVectorStore,
    VectorCollectionTarget,
)
from app.pipelines.contracts import ChunkRecord
from app.services.publication.mutations import (
    count_build_chunk_evidences,
    upsert_build_chunk_evidences_in_tx,
)
from app.utils.sparse_encoder import encode_document_sparse_terms
from app.utils.uuid_tools import deterministic_uuid5

_EMBEDDING_BATCH_SIZE = 128
_EMBEDDING_MAX_CONCURRENCY = 8
_EMBEDDING_BATCH_CHAR_BUDGET = 65536
_EMBEDDING_MAX_TEXT_CHARS = 4000
_UPSERT_CHUNK_BATCH_SIZE = 128
_SPARSE_ENCODE_OFFLOAD_THRESHOLD = 64
_LEASE_RENEW_MIN_INTERVAL_SECONDS = 5.0


def _l2_normalize_vector(vector: Sequence[float]) -> list[float]:
    """对入库稠密向量执行 L2 单位归一化。"""
    values = [float(val) for val in vector]
    norm = math.sqrt(sum(v * v for v in values))
    if norm <= 1e-12:
        return values
    return [v / norm for v in values]


LeaseRenewCallback = Callable[[str, int], Awaitable[bool]]


class IndexLeaseFencedError(RuntimeError):
    """索引写入或核验等待期续租失败时抛出的围栏中止异常。"""


class EmbeddingIndexError(RuntimeError):
    """Embedding 向量化阶段领域异常（携带结构化错误码与可重试语义，与向量库故障严格隔离）。"""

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
    """按 build_uid 与块序号生成确定性 UUIDv5 点标识，保证局部重试绝对幂等。"""
    return deterministic_uuid5("chunk", build_uid, int(chunk_index))


@dataclass(frozen=True, slots=True)
class VisibilityVerificationResult:
    """单次双目标可见性核验结果快照。"""

    collection_name: str
    build_uid: str
    generation: int
    visible: bool
    verified_chunk_count: int
    expected_chunk_count: int
    vector_verified: bool
    pg_evidence_count: int
    reason: str = "ok"


@dataclass(frozen=True, slots=True)
class IndexBatchResult:
    """构建写入与双目标一致性可见性核验结果。"""

    collection_name: str
    build_uid: str
    generation: int
    total_chunks: int
    succeeded_doc_ids: tuple[str, ...]
    attempts: int
    sent_batches: tuple[tuple[str, ...], ...]
    visibility: VisibilityVerificationResult | None
    proof: IndexVerificationProof | None
    verified: bool
    error_code: str | None = None
    error_detail: str | None = None
    permanent_failure: bool = False


def _parse_embeddings_response(response: Any, expected_count: int) -> list[list[float]] | None:
    """兼容 OpenAI 标准格式解析 Embedding 响应并校验顺序与条数。"""
    if not isinstance(response, dict):
        return None
    raw_data = response.get("data")
    if isinstance(raw_data, list) and len(raw_data) == expected_count:
        indexed: list[tuple[int, list[float]]] = []
        for pos, item in enumerate(raw_data):
            if not isinstance(item, dict):
                return None
            vec = item.get("embedding")
            if not isinstance(vec, list) or not vec:
                return None
            try:
                floats = [float(v) for v in vec]
            except (TypeError, ValueError):
                return None
            raw_idx = item.get("index", pos)
            idx = int(raw_idx) if isinstance(raw_idx, int) and not isinstance(raw_idx, bool) else pos
            indexed.append((idx, floats))
        indices = [idx for idx, _ in indexed]
        if len(set(indices)) == expected_count and set(indices) == set(range(expected_count)):
            indexed.sort(key=lambda pair: pair[0])
            return [vec for _, vec in indexed]
    return None


def _build_chunk_embedding_text(chunk: ChunkRecord) -> str:
    """构造单次不重复标题前缀的切块向量化输入文本。"""
    doc_title = (chunk.doc_title or "").strip()
    body = (chunk.chunk_text or "").strip()
    if doc_title and not body.startswith(doc_title):
        return f"{doc_title}\n{body}"[:_EMBEDDING_MAX_TEXT_CHARS]
    return body[:_EMBEDDING_MAX_TEXT_CHARS]


def _partition_embedding_batches(
    texts: Sequence[str],
    *,
    max_batch_size: int = _EMBEDDING_BATCH_SIZE,
    max_batch_chars: int = _EMBEDDING_BATCH_CHAR_BUDGET,
) -> list[list[str]]:
    """按最大条数与总字符预算切分嵌入批次，保持原始顺序。"""
    batches: list[list[str]] = []
    current: list[str] = []
    current_chars = 0
    for text in texts:
        text_len = len(text)
        if current and (len(current) >= max_batch_size or current_chars + text_len > max_batch_chars):
            batches.append(current)
            current = []
            current_chars = 0
        current.append(text)
        current_chars += text_len
    if current:
        batches.append(current)
    return batches


async def resolve_chunk_dense_vectors(
    chunks: Sequence[ChunkRecord],
    *,
    model_gateway: ModelGatewayClient | None,
    embedding_model: str,
    priority: QoSPriority,
    dimensions: int = DEFAULT_DENSE_VECTOR_DIM,
) -> list[list[float]]:
    """为待索引切块调用真实 Embedding 模型生成稠密向量；严禁伪哈希兜底。"""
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
    batches = _partition_embedding_batches(texts)
    model_name = embedding_model or "embedding-default"
    max_conc = _EMBEDDING_MAX_CONCURRENCY
    if isinstance(model_gateway, ModelGatewayClient) and model_gateway.qos_governor is not None and priority != QoSPriority.P0_ONLINE:
        emb_gov = model_gateway.qos_governor.for_compartment(CircuitCompartment.EMBEDDING)
        try:
            shared_win = await emb_gov.aimd.shared_window()
        except (RedisError, OSError):
            shared_win = emb_gov.aimd.current_window
        max_conc = max(1, min(_EMBEDDING_MAX_CONCURRENCY, emb_gov.dynamic_concurrency_limit(priority, WEIGHT_TEXT_UNIT), shared_win))
    semaphore = asyncio.Semaphore(max_conc)
    abort_event = asyncio.Event()

    async def _embed_batch(batch_texts: list[str]) -> list[list[float]]:
        if abort_event.is_set():
            raise asyncio.CancelledError
        try:
            async with semaphore:
                if abort_event.is_set():
                    raise asyncio.CancelledError
                try:
                    if isinstance(model_gateway, ModelGatewayClient):
                        response = await model_gateway.embeddings(
                            payload={
                                "model": model_name,
                                "input": batch_texts,
                            },
                            priority=priority,
                            batch_backpressure=(priority != QoSPriority.P0_ONLINE),
                        )
                    else:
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
        except BaseException:
            abort_event.set()
            raise

    tasks: list[asyncio.Task[list[list[float]]]] = [asyncio.create_task(_embed_batch(batch)) for batch in batches]
    pending: set[asyncio.Task[list[list[float]]]] = set(tasks)
    first_error: BaseException | None = None
    try:
        while pending:
            done, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_EXCEPTION)
            domain_error: BaseException | None = None
            cancelled_error: asyncio.CancelledError | None = None
            for task in done:
                if task.cancelled():
                    if cancelled_error is None:
                        cancelled_error = asyncio.CancelledError()
                    continue
                task_exc = task.exception()
                if task_exc is not None:
                    if isinstance(task_exc, asyncio.CancelledError):
                        if cancelled_error is None:
                            cancelled_error = task_exc
                    elif domain_error is None:
                        domain_error = task_exc
            first_error = domain_error if domain_error is not None else cancelled_error
            if first_error is not None:
                abort_event.set()
                for rem in pending:
                    rem.cancel()
                if pending:
                    await asyncio.gather(*pending, return_exceptions=True)
                raise first_error
    except BaseException:
        abort_event.set()
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise

    all_vectors: list[list[float]] = []
    for task in tasks:
        all_vectors.extend(task.result())
    return all_vectors


def _prepare_chunk_sparse_entries(
    build_uid: str,
    chunks: Sequence[ChunkRecord],
    *,
    enable_title_pinyin: bool = True,
) -> list[tuple[str, dict[int, float]]]:
    """批量单次计算每个切块的 (point_id, sparse_vec)。"""
    return [
        (
            build_chunk_doc_id(build_uid, chunk.chunk_index),
            encode_document_sparse_terms(
                chunk.chunk_text,
                doc_title=chunk.doc_title,
                heading_path=chunk.heading_path,
                enable_title_pinyin=enable_title_pinyin,
            ),
        )
        for chunk in chunks
    ]


def build_hybrid_vector_point(
    chunk: ChunkRecord,
    *,
    generation: int,
    dense_vector: Sequence[float],
    enable_title_pinyin: bool = True,
    point_id: str | None = None,
    sparse_vector: dict[int, float] | None = None,
) -> HybridVectorPoint:
    """将 ChunkRecord 转换为严格零正文的 HybridVectorPoint（稠密 + 中文稀疏 + 标量过滤）。"""
    resolved_point_id = point_id if point_id is not None else build_chunk_doc_id(chunk.build_uid, chunk.chunk_index)
    sparse_vec = (
        sparse_vector
        if sparse_vector is not None
        else encode_document_sparse_terms(
            chunk.chunk_text,
            doc_title=chunk.doc_title,
            heading_path=chunk.heading_path,
            enable_title_pinyin=enable_title_pinyin,
        )
    )
    return HybridVectorPoint(
        point_id=resolved_point_id,
        dense_vector=_l2_normalize_vector(dense_vector),
        sparse_vector=sparse_vec,
        tenant_id=chunk.tenant_id,
        kb_id=chunk.kb_id,
        generation=int(generation),
        doc_uid=chunk.doc_uid,
        doc_version=int(chunk.doc_version),
        build_uid=chunk.build_uid,
        chunk_index=int(chunk.chunk_index),
        tags=list(chunk.tag_facets),
    )


async def index_and_verify_build(
    vector_store: HybridVectorStore,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    doc_version: int,
    generation: int,
    build_uid: str,
    chunks: Sequence[ChunkRecord],
    target: VectorCollectionTarget | None = None,
    db: AsyncSession | None = None,
    session_factory: Callable[[], Any] | None = None,
    model_gateway: ModelGatewayClient | None = None,
    embedding_model: str = "",
    priority: QoSPriority = QoSPriority.P2_BULK,
    embedding_dim: int = DEFAULT_DENSE_VECTOR_DIM,
    manifest_digest: str | None = None,
    max_retries: int = 3,
    retry_delay_seconds: float = 0.05,
    auto_retry_retryable: bool = True,
    only_doc_ids: Sequence[str] | None = None,
    lease_renew_callback: LeaseRenewCallback | None = None,
) -> IndexBatchResult:
    """双目标持久化写入 Qdrant（稠密+稀疏）与 PG kb_chunk_evidences，并逐项核验两端一致性。"""
    resolved_target = target or VectorCollectionTarget(
        tenant_id=tenant_id,
        kb_id=kb_id,
        generation=int(generation),
        dimensions=int(embedding_dim),
        model=embedding_model or "embedding-default",
        allow_lexical_fallback=True,
    )
    if (tenant_id, kb_id, int(generation)) != (resolved_target.tenant_id, resolved_target.kb_id, resolved_target.generation):
        raise ValueError("向量目标与构建范围不一致")

    effective_dim = resolved_target.dimensions
    effective_model = embedding_model or resolved_target.model
    chunk_list = list(chunks)
    if not chunk_list:
        return IndexBatchResult(
            collection_name=resolved_target.collection,
            build_uid=build_uid,
            generation=int(generation),
            total_chunks=0,
            succeeded_doc_ids=(),
            attempts=0,
            sent_batches=(),
            visibility=None,
            proof=IndexVerificationProof(
                build_uid=build_uid,
                generation=int(generation),
                chunk_count=0,
                expected_chunk_count=0,
                vector_dim=effective_dim,
                expected_vector_dim=effective_dim,
                targets_verified=False,
                refresh_visible=False,
                verified_targets=(),
                manifest_digest=manifest_digest,
            ),
            verified=False,
            error_code="EMPTY_BUILD_CHUNKS",
            error_detail="构建切块为空，拒绝推进 VERIFIED",
        )

    last_renew_at: float | None = None

    async def _renew(stage: str, pct: int, *, force: bool = False) -> None:
        nonlocal last_renew_at
        if lease_renew_callback is None:
            return
        now = time.monotonic()
        if not force and last_renew_at is not None and (now - last_renew_at) < _LEASE_RENEW_MIN_INTERVAL_SECONDS:
            return
        ok = await lease_renew_callback(stage, pct)
        if not ok:
            raise IndexLeaseFencedError(f"lease_renew_fenced_during_{stage}")
        last_renew_at = now

    await _renew("indexing", 86, force=True)

    if len(chunk_list) >= _SPARSE_ENCODE_OFFLOAD_THRESHOLD:
        prepared_entries = await asyncio.to_thread(_prepare_chunk_sparse_entries, build_uid, chunk_list)
    else:
        prepared_entries = _prepare_chunk_sparse_entries(build_uid, chunk_list)

    expected: dict[str, int] = {}
    non_empty_sparse_ids: set[str] = set()
    prepared_by_index: dict[int, tuple[str, dict[int, float]]] = {}
    for chunk, (pid, sparse_vec) in zip(chunk_list, prepared_entries, strict=True):
        expected[pid] = int(chunk.chunk_index)
        prepared_by_index[int(chunk.chunk_index)] = (pid, sparse_vec)
        if sparse_vec:
            non_empty_sparse_ids.add(pid)
    if len(expected) != len(chunk_list):
        raise ValueError("构建包含重复块序号")

    selected_set = {str(item).strip() for item in only_doc_ids or () if str(item).strip()}
    selected_pairs = (
        [(chunk, prepared_by_index[int(chunk.chunk_index)]) for chunk in chunk_list if prepared_by_index[int(chunk.chunk_index)][0] in selected_set]
        if only_doc_ids is not None
        else [(chunk, prepared_by_index[int(chunk.chunk_index)]) for chunk in chunk_list]
    )
    selected_chunks = [chunk for chunk, _ in selected_pairs]

    dense_vectors = await resolve_chunk_dense_vectors(
        selected_chunks,
        model_gateway=model_gateway,
        embedding_model=effective_model,
        priority=priority,
        dimensions=effective_dim,
    )
    resolved_dim = len(dense_vectors[0]) if dense_vectors else int(effective_dim)
    if resolved_dim != resolved_target.dimensions:
        resolved_target = VectorCollectionTarget(
            tenant_id=resolved_target.tenant_id,
            kb_id=resolved_target.kb_id,
            generation=resolved_target.generation,
            dimensions=resolved_dim,
            model=resolved_target.model,
            allow_lexical_fallback=resolved_target.allow_lexical_fallback,
            provider=resolved_target.provider,
        )

    points = [
        build_hybrid_vector_point(
            chunk,
            generation=int(generation),
            dense_vector=vec,
            point_id=pid,
            sparse_vector=sparse_vec,
        )
        for (chunk, (pid, sparse_vec)), vec in zip(selected_pairs, dense_vectors, strict=True)
    ]

    await vector_store.ensure_target(resolved_target)

    sent_batches: list[tuple[str, ...]] = []
    attempts = 0
    max_attempts = max(1, int(max_retries)) if auto_retry_retryable else 1
    last_exc: Exception | None = None

    while attempts < max_attempts:
        attempts += 1
        await _renew("indexing", min(92, 86 + attempts * 2))
        try:
            sent_batches.clear()
            for offset in range(0, len(points), _UPSERT_CHUNK_BATCH_SIZE):
                batch = points[offset : offset + _UPSERT_CHUNK_BATCH_SIZE]
                if offset > 0:
                    await _renew("indexing", min(92, 86 + attempts * 2))
                await vector_store.upsert_points(resolved_target, batch)
                sent_batches.append(tuple(pt.point_id for pt in batch))
            last_exc = None
            break
        except ValueError as exc:
            return IndexBatchResult(
                collection_name=resolved_target.collection,
                build_uid=build_uid,
                generation=int(generation),
                total_chunks=len(chunk_list),
                succeeded_doc_ids=(),
                attempts=attempts,
                sent_batches=tuple(sent_batches),
                visibility=None,
                proof=IndexVerificationProof(
                    build_uid=build_uid,
                    generation=int(generation),
                    chunk_count=0,
                    expected_chunk_count=len(chunk_list),
                    vector_dim=resolved_dim,
                    expected_vector_dim=resolved_dim,
                    targets_verified=False,
                    refresh_visible=False,
                    verified_targets=(),
                    manifest_digest=manifest_digest,
                ),
                verified=False,
                error_code="VECTOR_POINT_INVALID",
                error_detail=str(exc),
                permanent_failure=True,
            )
        except IndexLeaseFencedError:
            raise
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
            logger.warning(f"Qdrant 写入失败（attempt={attempts}/{max_attempts}）: build_uid={build_uid}, err={exc}")
            if attempts >= max_attempts:
                break
            if retry_delay_seconds > 0:
                await asyncio.sleep(retry_delay_seconds)

    if last_exc is not None:
        return IndexBatchResult(
            collection_name=resolved_target.collection,
            build_uid=build_uid,
            generation=int(generation),
            total_chunks=len(chunk_list),
            succeeded_doc_ids=(),
            attempts=attempts,
            sent_batches=tuple(sent_batches),
            visibility=None,
            proof=IndexVerificationProof(
                build_uid=build_uid,
                generation=int(generation),
                chunk_count=0,
                expected_chunk_count=len(chunk_list),
                vector_dim=resolved_dim,
                expected_vector_dim=resolved_dim,
                targets_verified=False,
                refresh_visible=False,
                verified_targets=(),
                manifest_digest=manifest_digest,
            ),
            verified=False,
            error_code="VECTOR_STORE_UPSERT_FAILED",
            error_detail=str(last_exc),
            permanent_failure=False,
        )

    # 短事务持久化 PG kb_chunk_evidences（仅在外部向量 I/O 完成后提交）
    await _renew("indexing", 93)
    resolved_session_factory = session_factory or db_session.AsyncSessionLocal
    if db is not None:
        await upsert_build_chunk_evidences_in_tx(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=doc_uid,
            doc_version=int(doc_version),
            generation=int(generation),
            build_uid=build_uid,
            chunks=selected_chunks,
            only_point_ids=selected_set if only_doc_ids is not None else None,
        )
        await db.commit()
    else:
        async with resolved_session_factory() as write_db:
            await upsert_build_chunk_evidences_in_tx(
                write_db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_uid,
                doc_version=int(doc_version),
                generation=int(generation),
                build_uid=build_uid,
                chunks=selected_chunks,
                only_point_ids=selected_set if only_doc_ids is not None else None,
            )
            await write_db.commit()

    await _renew("indexing", 94)

    # 双目标核验：Qdrant 向量点可见性 + PG kb_chunk_evidences 行数完全一致
    vector_ok = await vector_store.verify_build(
        resolved_target,
        build_uid=build_uid,
        doc_uid=doc_uid,
        doc_version=int(doc_version),
        expected_chunks=expected,
        non_empty_sparse_ids=non_empty_sparse_ids,
    )
    if db is not None:
        pg_count = await count_build_chunk_evidences(db, tenant_id=tenant_id, kb_id=kb_id, build_uid=build_uid)
    else:
        async with resolved_session_factory() as verify_db:
            pg_count = await count_build_chunk_evidences(verify_db, tenant_id=tenant_id, kb_id=kb_id, build_uid=build_uid)

    pg_ok = pg_count == len(chunk_list)
    both_visible = bool(vector_ok and pg_ok)
    reason = "ok"
    if not vector_ok and not pg_ok:
        reason = f"qdrant_and_pg_evidence_mismatch(pg={pg_count},expected={len(chunk_list)})"
    elif not vector_ok:
        reason = "qdrant_build_visibility_failed"
    elif not pg_ok:
        reason = f"pg_chunk_evidence_count_mismatch(pg={pg_count},expected={len(chunk_list)})"

    visibility = VisibilityVerificationResult(
        collection_name=resolved_target.collection,
        build_uid=build_uid,
        generation=int(generation),
        visible=both_visible,
        verified_chunk_count=pg_count if both_visible else min(pg_count, len(chunk_list)),
        expected_chunk_count=len(chunk_list),
        vector_verified=vector_ok,
        pg_evidence_count=pg_count,
        reason=reason,
    )
    proof = IndexVerificationProof(
        build_uid=build_uid,
        generation=int(generation),
        chunk_count=visibility.verified_chunk_count,
        expected_chunk_count=len(chunk_list),
        vector_dim=resolved_dim,
        expected_vector_dim=resolved_dim,
        targets_verified=both_visible,
        refresh_visible=both_visible,
        verified_targets=resolved_target.verified_targets if both_visible else (),
        manifest_digest=manifest_digest,
    )
    all_expected_ids = tuple(expected.keys())
    return IndexBatchResult(
        collection_name=resolved_target.collection,
        build_uid=build_uid,
        generation=int(generation),
        total_chunks=len(chunk_list),
        succeeded_doc_ids=all_expected_ids if both_visible else tuple(pt.point_id for pt in points),
        attempts=attempts,
        sent_batches=tuple(sent_batches),
        visibility=visibility,
        proof=proof,
        verified=both_visible,
        error_code=None if both_visible else "INDEX_VISIBILITY_MISMATCH",
        error_detail=None if both_visible else reason,
    )


__all__ = [
    "EmbeddingIndexError",
    "IndexBatchResult",
    "IndexLeaseFencedError",
    "LeaseRenewCallback",
    "VisibilityVerificationResult",
    "build_chunk_doc_id",
    "build_hybrid_vector_point",
    "index_and_verify_build",
    "resolve_chunk_dense_vectors",
]
