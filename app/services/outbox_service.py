# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:08:00
# @Author  : yangyuexiong
# @File    : outbox_service.py
"""多实例事务发件箱（Outbox）幂等入队、租约认领、局部重试死信保护与蓝绿提升服务。"""

import re
from datetime import timedelta
from typing import Any

from loguru import logger
from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import BaseConfig, get_config
from app.core.custom_exception import CustomException
from app.core.enums import DocumentLifecycleStatus, OutboxEventType, QoSPriority
from app.integrations.model_gateway import ModelGatewayClient
from app.integrations.opensearch import (
    DEFAULT_DENSE_VECTOR_DIM,
    DENSE_VECTOR_FIELD,
    BulkClassification,
    OpenSearchGateway,
    classify_bulk_items,
    ensure_chunk_index,
)
from app.models.base import shanghai_now
from app.models.document import KbDocChunk, KbDocument
from app.models.outbox import KbOutboxEvent
from app.retrieval.index_backend import (
    HybridChunkIndexStore,
    chunk_index_store,
    chunk_record_from_orm,
    compute_local_dense_vector,
)
from app.utils.uuid_tools import deterministic_uuid5

_INDEX_SEGMENT_SANITIZE_PATTERN = re.compile(r"[^a-z0-9_-]+")

MAX_OUTBOX_RETRIES = 5
OUTBOX_STATUS_FAILED = "FAILED"
OUTBOX_STATUS_RETRYING = "RETRYING"
OUTBOX_STATUS_COMPLETED = "COMPLETED"


def _build_opensearch_index_name(tenant_id: str, kb_id: str) -> str:
    """按租户与知识库生成规范化的 OpenSearch 索引名。"""
    tenant_part = _INDEX_SEGMENT_SANITIZE_PATTERN.sub("_", tenant_id.strip().lower()).strip("_") or "default"
    kb_part = _INDEX_SEGMENT_SANITIZE_PATTERN.sub("_", kb_id.strip().lower()).strip("_") or "default"
    return f"kb_chunks_{tenant_part}_{kb_part}"


def is_outbox_target_completed(done_mask: int, target_mask: int) -> bool:
    """按位判定发件箱事件的所有目标位是否均已确认完成。"""
    return (done_mask & target_mask) == target_mask


def has_outbox_target_bit(target_mask: int, target_bit: int) -> bool:
    """按位判定指定目标位掩码是否命中事件的目标位集合。"""
    return target_bit > 0 and (target_mask & target_bit) != 0


def _merge_unique_ids(existing: Any, incoming: list[str]) -> list[str]:
    """按原序去重合并切块 ID 列表。"""
    merged: list[str] = []
    if isinstance(existing, list):
        for item in existing:
            text = str(item).strip()
            if text and text not in merged:
                merged.append(text)
    for item in incoming:
        text = str(item).strip()
        if text and text not in merged:
            merged.append(text)
    return merged


async def enqueue_outbox_event(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    doc_version: int,
    build_uid: str | None,
    dedup_key: str,
    event_type: OutboxEventType,
    payload: dict[str, Any],
    target_mask: int = 1,
    auto_commit: bool = True,
) -> KbOutboxEvent:
    """按 dedup_key 幂等写入事务发件箱事件。

    Args:
        db: 异步数据库会话。
        tenant_id: 租户标识。
        kb_id: 知识库标识。
        doc_uid: 文档唯一标识。
        doc_version: 文档源版本号。
        build_uid: 关联构建标识，可为空。
        dedup_key: 全局幂等去重键。
        event_type: 发件箱事件类型枚举。
        payload: 事件载荷字典。
        target_mask: 目标消费位掩码，所有目标位确认后事件完成。
        auto_commit: 是否在写入后自动提交事务；为 ``False`` 时由外层事务统一原子提交。

    Returns:
        已存在或新创建的 KbOutboxEvent 记录。

    Raises:
        ValueError: 当 target_mask 小于 1 时抛出。
    """
    if target_mask < 1:
        raise ValueError("target_mask 必须大于等于 1")

    existing = (
        await db.execute(
            select(KbOutboxEvent).where(KbOutboxEvent.dedup_key == dedup_key),
        )
    ).scalar_one_or_none()
    if existing is not None:
        return existing

    event = KbOutboxEvent(
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=doc_uid,
        doc_version=doc_version,
        build_uid=build_uid,
        dedup_key=dedup_key,
        event_type=event_type.value,
        payload_json=dict(payload),
        target_mask=target_mask,
        done_mask=0,
        locked_until=None,
        retry_count=0,
    )
    db.add(event)
    await db.flush()
    if auto_commit:
        await db.commit()
        await db.refresh(event)
    return event


async def claim_pending_outbox_batch(
    db: AsyncSession,
    *,
    batch_size: int = 50,
    lease_seconds: int = 30,
    max_retries: int = MAX_OUTBOX_RETRIES,
) -> list[KbOutboxEvent]:
    """按租约机制批量认领待消费或租约过期的发件箱事件，自动跳过终态死信事件。

    Args:
        db: 异步数据库会话。
        batch_size: 单批次最大认领条数。
        lease_seconds: 租约锁定时长（秒）。
        max_retries: 允许的最大失败重试次数上限，达到后视为死信不再认领。

    Returns:
        本次成功认领并写入租约截止时间的 KbOutboxEvent 列表。

    Raises:
        ValueError: 当 batch_size、lease_seconds 或 max_retries 小于 1 时抛出。
    """
    if batch_size < 1:
        raise ValueError("batch_size 必须大于等于 1")
    if lease_seconds < 1:
        raise ValueError("lease_seconds 必须大于等于 1")
    if max_retries < 1:
        raise ValueError("max_retries 必须大于等于 1")

    now = shanghai_now(naive=True)
    lease_deadline = now + timedelta(seconds=lease_seconds)
    status_expr = KbOutboxEvent.payload_json["status"].as_string()
    stmt = (
        select(KbOutboxEvent)
        .where(
            KbOutboxEvent.done_mask.bitwise_and(KbOutboxEvent.target_mask) != KbOutboxEvent.target_mask,
            KbOutboxEvent.retry_count < max_retries,
            or_(
                status_expr.is_(None),
                status_expr != OUTBOX_STATUS_FAILED,
            ),
            or_(
                KbOutboxEvent.locked_until.is_(None),
                KbOutboxEvent.locked_until <= now,
            ),
        )
        .order_by(KbOutboxEvent.id.asc())
        .limit(batch_size)
    )
    connection = await db.connection()
    if connection.dialect.name == "postgresql":
        stmt = stmt.with_for_update(skip_locked=True)

    events = list((await db.execute(stmt)).scalars().all())
    for event in events:
        event.locked_until = lease_deadline

    await db.commit()
    return events


async def _finalize_upsert_index_promotion(
    db: AsyncSession,
    event: KbOutboxEvent,
) -> KbOutboxEvent | None:
    """在 UPSERT_INDEX 全部目标位确认后提升文档蓝绿生效版本并为旧构建入队 DELETE_VERSION。"""
    payload = dict(event.payload_json or {})
    raw_target_version = payload.get("target_version")
    raw_target_build_uid = payload.get("target_build_uid")
    raw_previous_build_uid = payload.get("previous_build_uid")

    target_version = int(raw_target_version) if raw_target_version is not None else None
    target_build_uid = str(raw_target_build_uid).strip() if raw_target_build_uid else None
    previous_build_uid = str(raw_previous_build_uid).strip() if raw_previous_build_uid else None

    if target_version is not None or target_build_uid is not None:
        doc = (
            await db.execute(
                select(KbDocument).where(
                    KbDocument.tenant_id == event.tenant_id,
                    KbDocument.kb_id == event.kb_id,
                    KbDocument.doc_uid == event.doc_uid,
                ),
            )
        ).scalar_one_or_none()
        if doc is not None and doc.lifecycle_status != DocumentLifecycleStatus.DELETED.value:
            current_active_version = int(doc.active_version or 0)
            if target_version is None or target_version >= current_active_version:
                if target_version is not None:
                    doc.active_version = target_version
                if target_build_uid is not None:
                    doc.active_build_uid = target_build_uid
                staged_docpack_key = payload.get("docpack_object_key")
                if isinstance(staged_docpack_key, str) and staged_docpack_key:
                    doc.docpack_object_key = staged_docpack_key
                staged_lifecycle = payload.get("lifecycle_status")
                if (
                    isinstance(staged_lifecycle, str)
                    and staged_lifecycle
                    and (doc.lifecycle_status == DocumentLifecycleStatus.INGESTING.value or staged_lifecycle == DocumentLifecycleStatus.ABOLISHED.value)
                ):
                    doc.lifecycle_status = staged_lifecycle
                staged_superseded_by = payload.get("superseded_by_doc_uid")
                if isinstance(staged_superseded_by, str) and staged_superseded_by:
                    doc.superseded_by_doc_uid = staged_superseded_by

    effective_new_build_uid = target_build_uid or event.build_uid
    if previous_build_uid and previous_build_uid != effective_new_build_uid:
        prev_version = int(payload.get("previous_version") or max(1, int(event.doc_version) - 1))
        delete_dedup_key = deterministic_uuid5(
            "outbox",
            event.tenant_id,
            event.kb_id,
            event.doc_uid,
            prev_version,
            previous_build_uid,
            OutboxEventType.DELETE_VERSION.value,
        )
        return await enqueue_outbox_event(
            db,
            tenant_id=event.tenant_id,
            kb_id=event.kb_id,
            doc_uid=event.doc_uid,
            doc_version=prev_version,
            build_uid=previous_build_uid,
            dedup_key=delete_dedup_key,
            event_type=OutboxEventType.DELETE_VERSION,
            payload={
                "doc_uid": event.doc_uid,
                "previous_build_uid": previous_build_uid,
                "superseded_by_build_uid": effective_new_build_uid,
                "keep_build_uid": effective_new_build_uid,
                "reason": "blue_green_superseded",
            },
            target_mask=int(event.target_mask),
            auto_commit=False,
        )
    return None


async def ack_outbox_target(
    db: AsyncSession,
    *,
    event_id: int,
    completed_bit: int,
) -> int:
    """确认发件箱事件的指定目标位；全部目标完成后释放租约锁并执行蓝绿版本提升。

    Args:
        db: 异步数据库会话。
        event_id: 发件箱事件主键 ID。
        completed_bit: 已完成的目标位掩码值。

    Returns:
        按位或更新后的 done_mask 值。

    Raises:
        ValueError: 当 completed_bit 小于等于 0 或未命中 target_mask 时抛出。
        CustomException: 当指定 event_id 不存在时抛出 404 异常。
    """
    if completed_bit <= 0:
        raise ValueError("completed_bit 必须为正整数位掩码")

    event = (
        await db.execute(
            select(KbOutboxEvent).where(KbOutboxEvent.id == event_id),
        )
    ).scalar_one_or_none()
    if event is None:
        raise CustomException(
            status_code=404,
            detail=f"Outbox 事件不存在: event_id={event_id}",
            custom_code=40410,
        )

    target_mask = int(event.target_mask)
    if not has_outbox_target_bit(target_mask, completed_bit):
        raise ValueError(f"completed_bit={completed_bit} 未命中事件目标位掩码 target_mask={target_mask}")

    updated_mask = int(event.done_mask) | (completed_bit & target_mask)
    event.done_mask = updated_mask
    if is_outbox_target_completed(updated_mask, target_mask):
        event.locked_until = None
        updated_payload = dict(event.payload_json or {})
        updated_payload.pop("retryable_chunk_ids", None)
        if updated_payload.get("status") in {OUTBOX_STATUS_RETRYING, OUTBOX_STATUS_FAILED}:
            updated_payload["status"] = OUTBOX_STATUS_COMPLETED
        event.payload_json = updated_payload
        if event.event_type == OutboxEventType.UPSERT_INDEX.value:
            await _finalize_upsert_index_promotion(db, event)
    await db.commit()
    return updated_mask


async def fail_outbox_attempt(
    db: AsyncSession,
    *,
    event_id: int,
    backoff_seconds: int = 15,
    max_retries: int = MAX_OUTBOX_RETRIES,
    dead_letter: bool = False,
    dead_letter_reason: str | None = None,
    payload_patch: dict[str, Any] | None = None,
) -> int:
    """记录发件箱事件消费失败并设置退避重试时间；超限或永久失败时标记终态 ``FAILED`` 死信。

    Args:
        db: 异步数据库会话。
        event_id: 发件箱事件主键 ID。
        backoff_seconds: 失败后的退避等待秒数。
        max_retries: 最大失败重试次数上限（默认 ``MAX_OUTBOX_RETRIES``）。
        dead_letter: 是否立即标记为终态死信（如仅余永久失败项时）。
        dead_letter_reason: 死信原因说明。
        payload_patch: 需要合并写入 ``payload_json`` 的额外状态字段（如 ``retryable_chunk_ids``）。

    Returns:
        递增后的 retry_count 值。

    Raises:
        ValueError: 当 backoff_seconds 小于 0 或 max_retries 小于 1 时抛出。
        CustomException: 当指定 event_id 不存在时抛出 404 异常。
    """
    if backoff_seconds < 0:
        raise ValueError("backoff_seconds 不能为负数")
    if max_retries < 1:
        raise ValueError("max_retries 必须大于等于 1")

    event = (
        await db.execute(
            select(KbOutboxEvent).where(KbOutboxEvent.id == event_id),
        )
    ).scalar_one_or_none()
    if event is None:
        raise CustomException(
            status_code=404,
            detail=f"Outbox 事件不存在: event_id={event_id}",
            custom_code=40410,
        )

    updated_retry = int(event.retry_count) + 1
    event.retry_count = updated_retry
    is_terminal_dead_letter = dead_letter or updated_retry >= max_retries

    updated_payload = dict(event.payload_json or {})
    if payload_patch:
        updated_payload.update(payload_patch)

    if is_terminal_dead_letter:
        updated_payload["status"] = OUTBOX_STATUS_FAILED
        updated_payload["dead_lettered"] = True
        updated_payload["dead_letter_reason"] = dead_letter_reason or ("max_retries_exceeded" if updated_retry >= max_retries else "permanent_failures")
        event.locked_until = None
    else:
        updated_payload["status"] = OUTBOX_STATUS_RETRYING
        event.locked_until = shanghai_now(naive=True) + timedelta(seconds=backoff_seconds)

    event.payload_json = updated_payload
    await db.commit()
    return updated_retry


def _coerce_bulk_classification(raw_result: Any) -> BulkClassification:
    """将 OpenSearch bulk 原始响应或分类对象统一规整为 BulkClassification。"""
    if isinstance(raw_result, BulkClassification):
        return raw_result
    if isinstance(raw_result, dict):
        return classify_bulk_items(raw_result)
    return BulkClassification()


def _parse_embeddings_response(response: dict[str, Any], expected_count: int) -> list[list[float]] | None:
    """解析模型网关 ``/v1/embeddings`` 响应为等长浮点稠密向量列表。"""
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


async def _resolve_chunk_dense_vectors(
    chunks: list[Any],
    *,
    model_gateway: ModelGatewayClient | None,
    embedding_model: str,
    dimensions: int,
) -> list[list[float]]:
    """为待索引切块生成稠密向量：配置模型网关时调用 ``/v1/embeddings``，离线或异常时回退确定性本地投影。"""
    texts = [f"{chunk.doc_title} {chunk.heading_path} {chunk.chunk_text}".strip() for chunk in chunks]
    if not texts:
        return []

    if model_gateway is not None and model_gateway.base_url.strip():
        try:
            response = await model_gateway.embeddings(
                payload={
                    "model": embedding_model,
                    "input": texts,
                },
                priority=QoSPriority.P2_BULK,
            )
            parsed = _parse_embeddings_response(response, len(texts))
            if parsed is not None:
                return parsed
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"Outbox 批量向量化调用失败，回退确定性本地稠密投影: {type(exc).__name__}: {exc}")

    return [compute_local_dense_vector(text, dimensions=dimensions) for text in texts]


async def dispatch_single_outbox_event(
    session: AsyncSession,
    event: KbOutboxEvent,
    *,
    opensearch_gateway: OpenSearchGateway | None = None,
    model_gateway: ModelGatewayClient | None = None,
    index_store: HybridChunkIndexStore | None = None,
    settings: BaseConfig | None = None,
    backoff_seconds: int = 15,
    max_retries: int = MAX_OUTBOX_RETRIES,
) -> dict[str, Any]:
    """派发单条事务发件箱事件到 OpenSearch 与内存索引，支持局部重试、死信熔断与蓝绿提升。

    Args:
        session: 异步数据库会话。
        event: 已认领或刚入队的 KbOutboxEvent 实例。
        opensearch_gateway: 可选注入的 OpenSearch 异步网关；为空且配置启用时自动按配置构造。
        model_gateway: 可选注入的模型网关客户端，用于生成 OpenSearch ``dense_vec`` 向量。
        index_store: 可选混合切块索引存储实例；为空时使用全局单例。
        settings: 可选应用配置实例。
        backoff_seconds: 派发失败时的退避重试秒数。
        max_retries: 最大失败重试次数上限（默认 ``MAX_OUTBOX_RETRIES``）。

    Returns:
        包含事件 ID、类型、确认状态、死信标记及批量错误明细的派发结果字典。
    """
    cfg = settings or get_config()
    store = index_store or chunk_index_store
    owns_gateway = False
    gateway: OpenSearchGateway | None = opensearch_gateway
    if gateway is None and cfg.OPENSEARCH_ENABLED:
        gateway = OpenSearchGateway.from_settings(cfg)
        owns_gateway = True

    owns_model_gateway = False
    active_model_gateway: ModelGatewayClient | None = model_gateway
    if active_model_gateway is None and cfg.MODEL_GATEWAY_BASE_URL:
        active_model_gateway = ModelGatewayClient.from_settings(cfg)
        owns_model_gateway = True

    index_name = _build_opensearch_index_name(event.tenant_id, event.kb_id)
    event_id = int(event.id)
    target_mask = int(event.target_mask)
    payload = dict(event.payload_json or {})

    if payload.get("status") == OUTBOX_STATUS_FAILED or int(event.retry_count) >= max_retries:
        return {
            "event_id": event_id,
            "event_type": event.event_type,
            "acked": False,
            "dead_lettered": True,
            "status": OUTBOX_STATUS_FAILED,
            "retry_count": int(event.retry_count),
        }

    try:
        if event.event_type == OutboxEventType.UPSERT_INDEX.value:
            stmt = select(KbDocChunk).where(
                KbDocChunk.tenant_id == event.tenant_id,
                KbDocChunk.kb_id == event.kb_id,
                KbDocChunk.doc_uid == event.doc_uid,
            )
            if event.build_uid is not None:
                stmt = stmt.where(KbDocChunk.build_uid == event.build_uid)
            stmt = stmt.order_by(KbDocChunk.chunk_index.asc())
            chunk_rows = list((await session.execute(stmt)).scalars().all())
            all_chunks = [chunk_record_from_orm(row) for row in chunk_rows]

            raw_retryable_ids = payload.get("retryable_chunk_ids")
            if isinstance(raw_retryable_ids, list) and raw_retryable_ids:
                retry_id_set = {str(cid) for cid in raw_retryable_ids}
                chunks_to_send = [chunk for chunk in all_chunks if chunk.chunk_uid in retry_id_set]
            else:
                chunks_to_send = all_chunks

            accumulated_permanent = _merge_unique_ids(payload.get("permanent_failure_ids"), [])

            if gateway is not None and chunks_to_send:
                embedding_model = str(getattr(cfg, "MODEL_EMBEDDING_NAME", "") or "").strip() or "embedding-default"
                embedding_dim = max(
                    1,
                    int(getattr(cfg, "MODEL_EMBEDDING_DIMENSIONS", DEFAULT_DENSE_VECTOR_DIM) or DEFAULT_DENSE_VECTOR_DIM),
                )
                dense_vectors = await _resolve_chunk_dense_vectors(
                    chunks_to_send,
                    model_gateway=active_model_gateway,
                    embedding_model=embedding_model,
                    dimensions=embedding_dim,
                )
                resolved_dim = len(dense_vectors[0]) if dense_vectors else embedding_dim
                bulk_body: list[dict[str, Any]] = []
                for chunk, dense_vec in zip(chunks_to_send, dense_vectors, strict=True):
                    bulk_body.append(
                        {
                            "index": {
                                "_index": index_name,
                                "_id": chunk.chunk_uid,
                            },
                        },
                    )
                    bulk_body.append(
                        {
                            "chunk_uid": chunk.chunk_uid,
                            "tenant_id": chunk.tenant_id,
                            "kb_id": chunk.kb_id,
                            "doc_uid": chunk.doc_uid,
                            "doc_version": chunk.doc_version,
                            "build_uid": chunk.build_uid,
                            "chunk_index": chunk.chunk_index,
                            "node_id": chunk.node_id,
                            "parent_node_id": chunk.parent_node_id,
                            "doc_title": chunk.doc_title,
                            "heading_path": chunk.heading_path,
                            "chunk_text": chunk.chunk_text,
                            "raw_text": chunk.raw_text,
                            "page_start": chunk.page_start,
                            "std_code": chunk.std_code,
                            "doc_year": chunk.doc_year,
                            "tag_facets": list(chunk.tag_facets),
                            "prov_boxes": list(chunk.prov_boxes),
                            "token_count": chunk.token_count,
                            DENSE_VECTOR_FIELD: dense_vec,
                        },
                    )
                try:
                    await ensure_chunk_index(
                        gateway,
                        tenant_id=event.tenant_id,
                        kb_id=event.kb_id,
                        dimension=resolved_dim,
                    )
                    raw_bulk = await gateway.bulk_write(bulk_body)
                except Exception as exc:  # noqa: BLE001
                    logger.warning(f"Outbox UPSERT_INDEX OpenSearch 派发异常: event_id={event_id}, err={exc}")
                    retry_count = await fail_outbox_attempt(
                        session,
                        event_id=event_id,
                        backoff_seconds=backoff_seconds,
                        max_retries=max_retries,
                        dead_letter_reason=str(exc),
                    )
                    is_dead = retry_count >= max_retries
                    return {
                        "event_id": event_id,
                        "event_type": event.event_type,
                        "acked": False,
                        "dead_lettered": is_dead,
                        "status": OUTBOX_STATUS_FAILED if is_dead else OUTBOX_STATUS_RETRYING,
                        "retry_count": retry_count,
                        "error": str(exc),
                    }

                classification = _coerce_bulk_classification(raw_bulk)
                if classification.has_errors:
                    merged_permanent = _merge_unique_ids(accumulated_permanent, classification.permanent_ids)
                    only_permanent = bool(classification.permanent_failures) and not classification.retryable_failures
                    logger.warning(
                        f"Outbox UPSERT_INDEX OpenSearch 存在批量项失败: event_id={event_id}, "
                        f"retryable={classification.retryable_ids}, permanent={merged_permanent}",
                    )
                    patch: dict[str, Any] = {
                        "retryable_chunk_ids": list(classification.retryable_ids),
                    }
                    if merged_permanent:
                        patch["permanent_failure_ids"] = merged_permanent
                    retry_count = await fail_outbox_attempt(
                        session,
                        event_id=event_id,
                        backoff_seconds=backoff_seconds,
                        max_retries=max_retries,
                        dead_letter=only_permanent,
                        dead_letter_reason="permanent_failures" if only_permanent else None,
                        payload_patch=patch,
                    )
                    is_dead = only_permanent or retry_count >= max_retries
                    return {
                        "event_id": event_id,
                        "event_type": event.event_type,
                        "acked": False,
                        "dead_lettered": is_dead,
                        "status": OUTBOX_STATUS_FAILED if is_dead else OUTBOX_STATUS_RETRYING,
                        "retry_count": retry_count,
                        "retryable_ids": classification.retryable_ids,
                        "permanent_ids": merged_permanent,
                    }

            if accumulated_permanent:
                retry_count = await fail_outbox_attempt(
                    session,
                    event_id=event_id,
                    backoff_seconds=backoff_seconds,
                    max_retries=max_retries,
                    dead_letter=True,
                    dead_letter_reason="permanent_failures",
                    payload_patch={
                        "retryable_chunk_ids": [],
                        "permanent_failure_ids": accumulated_permanent,
                    },
                )
                return {
                    "event_id": event_id,
                    "event_type": event.event_type,
                    "acked": False,
                    "dead_lettered": True,
                    "status": OUTBOX_STATUS_FAILED,
                    "retry_count": retry_count,
                    "retryable_ids": [],
                    "permanent_ids": accumulated_permanent,
                }

            # 仅在外部检索引擎全部写入成功后切换内存索引并提升文档生效版本。
            store.delete_document_builds(event.tenant_id, event.kb_id, event.doc_uid)
            if all_chunks and event.build_uid is not None:
                store.upsert_build(event.tenant_id, event.kb_id, event.doc_uid, event.build_uid, all_chunks)

            done_mask = await ack_outbox_target(
                session,
                event_id=event_id,
                completed_bit=target_mask,
            )
            return {
                "event_id": event_id,
                "event_type": event.event_type,
                "acked": True,
                "done_mask": done_mask,
                "chunk_count": len(all_chunks),
            }

        if event.event_type == OutboxEventType.DELETE_VERSION.value:
            raw_retryable_del_ids = payload.get("retryable_chunk_ids")
            if gateway is not None:
                if isinstance(raw_retryable_del_ids, list) and raw_retryable_del_ids:
                    chunk_uids = [str(uid) for uid in raw_retryable_del_ids]
                else:
                    del_stmt = select(KbDocChunk.chunk_uid).where(
                        KbDocChunk.tenant_id == event.tenant_id,
                        KbDocChunk.kb_id == event.kb_id,
                        KbDocChunk.doc_uid == event.doc_uid,
                    )
                    if event.build_uid is not None:
                        del_stmt = del_stmt.where(KbDocChunk.build_uid == event.build_uid)
                    chunk_uids = [str(uid) for uid in (await session.execute(del_stmt)).scalars().all()]

                if chunk_uids:
                    delete_body: list[dict[str, Any]] = [
                        {
                            "delete": {
                                "_index": index_name,
                                "_id": chunk_uid,
                            },
                        }
                        for chunk_uid in chunk_uids
                    ]
                    try:
                        raw_del = await gateway.bulk_write(delete_body)
                    except Exception as exc:  # noqa: BLE001
                        logger.warning(f"Outbox DELETE_VERSION OpenSearch 派发异常: event_id={event_id}, err={exc}")
                        retry_count = await fail_outbox_attempt(
                            session,
                            event_id=event_id,
                            backoff_seconds=backoff_seconds,
                            max_retries=max_retries,
                            dead_letter_reason=str(exc),
                        )
                        is_dead = retry_count >= max_retries
                        return {
                            "event_id": event_id,
                            "event_type": event.event_type,
                            "acked": False,
                            "dead_lettered": is_dead,
                            "status": OUTBOX_STATUS_FAILED if is_dead else OUTBOX_STATUS_RETRYING,
                            "retry_count": retry_count,
                            "error": str(exc),
                        }

                    classification = _coerce_bulk_classification(raw_del)
                    real_retryable = [
                        item for item in classification.retryable_failures if not (item.action == "delete" and item.status == 404 and not item.error_type)
                    ]
                    real_permanent = [
                        item for item in classification.permanent_failures if not (item.action == "delete" and item.status == 404 and not item.error_type)
                    ]
                    if real_retryable or real_permanent:
                        retryable_ids = [item.item_id for item in real_retryable if item.item_id is not None]
                        permanent_ids = [item.item_id for item in real_permanent if item.item_id is not None]
                        only_permanent = bool(real_permanent) and not real_retryable
                        logger.warning(
                            f"Outbox DELETE_VERSION OpenSearch 存在删除失败项: event_id={event_id}, retryable={retryable_ids}, permanent={permanent_ids}",
                        )
                        retry_count = await fail_outbox_attempt(
                            session,
                            event_id=event_id,
                            backoff_seconds=backoff_seconds,
                            max_retries=max_retries,
                            dead_letter=only_permanent,
                            dead_letter_reason="permanent_failures" if only_permanent else None,
                            payload_patch={
                                "retryable_chunk_ids": retryable_ids,
                                **({"permanent_failure_ids": permanent_ids} if permanent_ids else {}),
                            },
                        )
                        is_dead = only_permanent or retry_count >= max_retries
                        return {
                            "event_id": event_id,
                            "event_type": event.event_type,
                            "acked": False,
                            "dead_lettered": is_dead,
                            "status": OUTBOX_STATUS_FAILED if is_dead else OUTBOX_STATUS_RETRYING,
                            "retry_count": retry_count,
                            "retryable_ids": retryable_ids,
                            "permanent_ids": permanent_ids,
                        }

            keep_build_uid = payload.get("keep_build_uid") or payload.get("superseded_by_build_uid")
            if not keep_build_uid:
                active_build = (
                    await session.execute(
                        select(KbDocument.active_build_uid).where(
                            KbDocument.tenant_id == event.tenant_id,
                            KbDocument.kb_id == event.kb_id,
                            KbDocument.doc_uid == event.doc_uid,
                        ),
                    )
                ).scalar_one_or_none()
                if active_build and active_build != event.build_uid:
                    keep_build_uid = str(active_build)
            store.delete_document_builds(
                event.tenant_id,
                event.kb_id,
                event.doc_uid,
                keep_build_uid=str(keep_build_uid) if keep_build_uid else None,
            )

            done_mask = await ack_outbox_target(
                session,
                event_id=event_id,
                completed_bit=target_mask,
            )
            return {
                "event_id": event_id,
                "event_type": event.event_type,
                "acked": True,
                "done_mask": done_mask,
            }

        if event.event_type in {
            OutboxEventType.STATUS_SWITCH.value,
            OutboxEventType.WEBHOOK_NOTIFY.value,
        }:
            logger.info(
                f"Outbox 事件已处理: event_id={event_id}, event_type={event.event_type}, doc_uid={event.doc_uid}",
            )
            done_mask = await ack_outbox_target(
                session,
                event_id=event_id,
                completed_bit=target_mask,
            )
            return {
                "event_id": event_id,
                "event_type": event.event_type,
                "acked": True,
                "done_mask": done_mask,
            }

        logger.warning(f"未知 Outbox 事件类型: event_id={event_id}, event_type={event.event_type}")
        retry_count = await fail_outbox_attempt(
            session,
            event_id=event_id,
            backoff_seconds=backoff_seconds,
            max_retries=max_retries,
            dead_letter=True,
            dead_letter_reason=f"unsupported_event_type:{event.event_type}",
        )
        return {
            "event_id": event_id,
            "event_type": event.event_type,
            "acked": False,
            "dead_lettered": True,
            "status": OUTBOX_STATUS_FAILED,
            "retry_count": retry_count,
            "error": f"unsupported_event_type:{event.event_type}",
        }
    finally:
        if owns_gateway and gateway is not None:
            await gateway.close()
        if owns_model_gateway and active_model_gateway is not None:
            await active_model_gateway.close()
