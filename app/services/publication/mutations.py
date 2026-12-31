# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 19:22:00
# @Author  : yangyuexiong
# @File    : mutations.py
"""构建与发布域原子单域写原语（publication 域独占写 kb_doc_builds、kb_active_pointers 与 kb_outbox_events）。"""

import json
import re
from collections.abc import Collection, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, cast

from sqlalchemy import (
    Boolean,
    DateTime,
    Integer,
    String,
    Text,
    case,
    column,
    delete,
    func,
    insert,
    or_,
    select,
    text,
    update,
    values,
)
from sqlalchemy import cast as sa_cast
from sqlalchemy.engine import CursorResult
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased

from app.core.domain_contracts import STATE_MACHINES, UNRELEASED_BUILD_STATES
from app.core.enums import (
    BuildStatus,
    IngestRunStatus,
    OutboxEventType,
    OutboxTargetStatus,
    QoSPriority,
    TransitionConflictKind,
)
from app.core.transitions import (
    Clock,
    TransitionResult,
    default_clock,
    normalize_clock_time,
)
from app.models.base import ShanghaiDateTime
from app.models.document import (
    KbActivePointer,
    KbChunkEvidence,
    KbDocBuild,
    KbDocTree,
    KbIngestRun,
)
from app.models.operations import KbQosPolicy
from app.models.outbox import KbOutboxEvent
from app.models.release import KbBinding
from app.models.taxonomy import KbTableMeta
from app.pipelines.contracts import ChunkRecord
from app.services.ingestion.admission import (
    acquire_heavy_capacity_lock_and_clock,
    compute_heavy_slot_budgets,
    get_earliest_claimable_backfill_update_time,
    get_heavy_slot_occupancy,
    is_postgresql_session,
    read_pg_clock_after_lock,
    shanghai_naive_to_epoch,
)
from app.utils.evidence_text import encode_evidence_raw_text
from app.utils.uuid_tools import deterministic_uuid5, generate_uuid7

_CLAUSE_ARTICLE_RE = re.compile(r"第\s*(\d+(?:\.\d+)*)\s*条")
_CLAUSE_SECTION_RE = re.compile(r"(?:^|>\s*|第\s*)(\d+\.\d+(?:\.\d+)*)")
_EVIDENCE_INSERT_BATCH_SIZE = 1000
_MAX_BIND_PARAMS_PER_STATEMENT = 32000


def _session_dialect_name(db: AsyncSession) -> str:
    """读取当前会话底层方言名称（postgresql / sqlite），严禁依赖测试环境变量。"""
    try:
        bind = db.get_bind()
    except Exception:  # noqa: BLE001
        bind = None
    return str(getattr(getattr(bind, "dialect", None), "name", "") or "").lower()


def _resolve_evidence_insert_batch_size(db: AsyncSession, num_columns: int) -> int:
    """根据列数与方言绑定参数上限计算单条批量插入的安全行数（最高 1000 行）。"""
    if num_columns <= 0:
        return _EVIDENCE_INSERT_BATCH_SIZE
    _ = _session_dialect_name(db)
    safe_rows = max(1, _MAX_BIND_PARAMS_PER_STATEMENT // num_columns)
    return min(_EVIDENCE_INSERT_BATCH_SIZE, safe_rows)


def _extract_chunk_clause_no(chunk: ChunkRecord) -> str | None:
    """从切块标题路径或首段文本提取规范化条款号（用于 PG 精确文号+条款锚点索引）。"""
    for source in (chunk.heading_path or "", (chunk.chunk_text or "")[:160]):
        article_match = _CLAUSE_ARTICLE_RE.search(source)
        if article_match:
            return article_match.group(1)
        sec_match = _CLAUSE_SECTION_RE.search(source)
        if sec_match:
            return sec_match.group(1)
    return None


async def upsert_build_chunk_evidences_in_tx(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    doc_version: int,
    generation: int,
    build_uid: str,
    chunks: Sequence[ChunkRecord],
    only_point_ids: Collection[str] | None = None,
) -> int:
    """在 publication 域短事务内幂等写入按 build_uid 隔离的在线切块证据行。"""
    if only_point_ids is not None:
        selected_ids = [str(pid).strip() for pid in only_point_ids if str(pid).strip()]
        if selected_ids:
            await db.execute(
                delete(KbChunkEvidence).where(
                    KbChunkEvidence.tenant_id == tenant_id,
                    KbChunkEvidence.kb_id == kb_id,
                    KbChunkEvidence.build_uid == build_uid,
                    KbChunkEvidence.point_id.in_(selected_ids),
                ),
            )
    else:
        await db.execute(
            delete(KbChunkEvidence).where(
                KbChunkEvidence.tenant_id == tenant_id,
                KbChunkEvidence.kb_id == kb_id,
                KbChunkEvidence.build_uid == build_uid,
            ),
        )

    rows: list[dict[str, Any]] = []
    for chunk in chunks:
        point_id = deterministic_uuid5("chunk", build_uid, int(chunk.chunk_index))
        if only_point_ids is not None and point_id not in only_point_ids:
            continue
        c_text = str(chunk.chunk_text or "")
        dedup_raw, raw_offset = encode_evidence_raw_text(c_text, str(chunk.raw_text or ""))
        rows.append(
            {
                "tenant_id": tenant_id,
                "kb_id": kb_id,
                "doc_uid": doc_uid,
                "doc_version": int(doc_version),
                "generation": int(generation),
                "build_uid": build_uid,
                "point_id": point_id,
                "chunk_uid": str(chunk.chunk_uid),
                "chunk_index": int(chunk.chunk_index),
                "node_id": str(chunk.node_id or ""),
                "parent_node_id": str(chunk.parent_node_id) if chunk.parent_node_id is not None else None,
                "doc_title": str(chunk.doc_title or ""),
                "heading_path": str(chunk.heading_path or ""),
                "chunk_text": c_text,
                "raw_text": dedup_raw,
                "raw_text_offset": raw_offset,
                "page_start": max(1, int(chunk.page_start or 1)),
                "std_code": str(chunk.std_code).strip().upper() if chunk.std_code and str(chunk.std_code).strip() else None,
                "clause_no": _extract_chunk_clause_no(chunk),
                "doc_year": int(chunk.doc_year) if chunk.doc_year is not None else None,
                "tag_facets_json": [str(tag).strip() for tag in chunk.tag_facets if str(tag).strip()],
                "prov_boxes_json": [dict(box) for box in chunk.prov_boxes if isinstance(box, dict)],
                "token_count": max(0, int(chunk.token_count or 0)),
            },
        )

    batch_size = _resolve_evidence_insert_batch_size(db, len(rows[0]) if rows else 0)
    for offset in range(0, len(rows), batch_size):
        batch = rows[offset : offset + batch_size]
        await db.execute(insert(KbChunkEvidence), batch)

    await db.flush()
    return len(rows)


async def count_build_chunk_evidences(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    build_uid: str,
) -> int:
    """统计指定构建当前在 PG kb_chunk_evidences 中的精确行数。"""
    total = await db.scalar(
        select(func.count(KbChunkEvidence.id)).where(
            KbChunkEvidence.tenant_id == tenant_id,
            KbChunkEvidence.kb_id == kb_id,
            KbChunkEvidence.build_uid == build_uid,
        ),
    )
    return int(total or 0)


async def count_generation_chunk_evidences(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    generation: int,
    build_uids: Sequence[str] | None = None,
) -> int:
    """统计指定代际（或限定构建集合）在 PG kb_chunk_evidences 中的精确行数。"""
    stmt = select(func.count(KbChunkEvidence.id)).where(
        KbChunkEvidence.tenant_id == tenant_id,
        KbChunkEvidence.kb_id == kb_id,
        KbChunkEvidence.generation == int(generation),
    )
    if build_uids is not None:
        clean_uids = [str(uid).strip() for uid in build_uids if str(uid).strip()]
        if not clean_uids:
            return 0
        stmt = stmt.where(KbChunkEvidence.build_uid.in_(clean_uids))
    total = await db.scalar(stmt)
    return int(total or 0)


async def update_build_chunk_evidence_tags_in_tx(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    build_uid: str,
    normalized_facets: Sequence[str],
) -> int:
    """在同事务内同步刷新 kb_chunk_evidences 指定构建的受控标签分面。"""
    cleaned = [str(tag).strip() for tag in normalized_facets if str(tag).strip()]
    result = cast(
        CursorResult[Any],
        await db.execute(
            update(KbChunkEvidence)
            .where(
                KbChunkEvidence.tenant_id == tenant_id,
                KbChunkEvidence.kb_id == kb_id,
                KbChunkEvidence.build_uid == build_uid,
            )
            .values(tag_facets_json=cleaned),
        ),
    )
    return int(result.rowcount or 0)


async def delete_build_chunk_evidences_in_tx(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    build_uid: str,
) -> int:
    """按 build_uid 删除已退役或废弃构建的在线切块证据行。"""
    result = cast(
        CursorResult[Any],
        await db.execute(
            delete(KbChunkEvidence).where(
                KbChunkEvidence.tenant_id == tenant_id,
                KbChunkEvidence.kb_id == kb_id,
                KbChunkEvidence.build_uid == build_uid,
            ),
        ),
    )
    return int(result.rowcount or 0)


async def delete_generation_chunk_evidences_in_tx(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    generation: int,
) -> int:
    """按代际清空目标代际在线切块证据行（仅用于受控灾备重建）。"""
    result = cast(
        CursorResult[Any],
        await db.execute(
            delete(KbChunkEvidence).where(
                KbChunkEvidence.tenant_id == tenant_id,
                KbChunkEvidence.kb_id == kb_id,
                KbChunkEvidence.generation == int(generation),
            ),
        ),
    )
    return int(result.rowcount or 0)


async def prune_page_chunk_evidences_in_tx(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    generation: int,
    doc_uids: Sequence[str],
    retained_build_uids: Sequence[str],
) -> int:
    """在分页回填过程中清除目标代际下本页非保留构建的残留证据行。"""
    clean_docs = [str(uid).strip() for uid in doc_uids if str(uid).strip()]
    if not clean_docs:
        return 0
    stmt = delete(KbChunkEvidence).where(
        KbChunkEvidence.tenant_id == tenant_id,
        KbChunkEvidence.kb_id == kb_id,
        KbChunkEvidence.generation == int(generation),
        KbChunkEvidence.doc_uid.in_(clean_docs),
    )
    clean_retained = [str(uid).strip() for uid in retained_build_uids if str(uid).strip()]
    if clean_retained:
        stmt = stmt.where(KbChunkEvidence.build_uid.not_in(clean_retained))
    result = cast(CursorResult[Any], await db.execute(stmt))
    return int(result.rowcount or 0)


async def _is_postgresql(db: AsyncSession) -> bool:
    """判断当前会话底层方言是否为 PostgreSQL。"""
    connection = await db.connection()
    return connection.dialect.name == "postgresql"


async def allocate_staging_build(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    doc_version: int,
    generation: int,
    run_uid: str,
    run_epoch: int,
    release_code: str,
    raw_object_key: str,
    build_uid: str | None = None,
    clock: Clock = default_clock,
    auto_commit: bool = False,
) -> KbDocBuild:
    """在 Worker 认领任务时分配全新的 STAGING 隔离构建记录。"""
    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())
    build = KbDocBuild(
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=doc_uid,
        doc_version=doc_version,
        generation=generation,
        build_uid=build_uid or generate_uuid7(),
        run_uid=run_uid,
        run_epoch=run_epoch,
        release_code=release_code,
        build_status=BuildStatus.STAGING.value,
        raw_object_key=raw_object_key,
        docpack_object_key=None,
        chunk_count=0,
        manifest_json={},
        create_time=now,
        update_time=now,
        create_timestamp=now_ts,
        update_timestamp=now_ts,
        is_deleted=0,
        status=1,
    )
    db.add(build)
    await db.flush()
    if auto_commit:
        await db.commit()
    return build


async def mark_build_indexing(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    build_uid: str,
    run_uid: str,
    run_epoch: int,
    chunk_count: int = 0,
    manifest_json: dict[str, Any] | None = None,
    docpack_object_key: str | None = None,
    trace_id: str | None = None,
    clock: Clock = default_clock,
    auto_commit: bool = False,
) -> TransitionResult[KbDocBuild]:
    """将 STAGING 状态的隔离构建通过 CAS 推进为 INDEXING 状态。"""
    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())
    cas_stmt = (
        update(KbDocBuild)
        .where(
            KbDocBuild.tenant_id == tenant_id,
            KbDocBuild.kb_id == kb_id,
            KbDocBuild.build_uid == build_uid,
            KbDocBuild.run_uid == run_uid,
            KbDocBuild.run_epoch == run_epoch,
            KbDocBuild.build_status == BuildStatus.STAGING.value,
        )
        .values(
            build_status=BuildStatus.INDEXING.value,
            chunk_count=chunk_count,
            manifest_json=dict(manifest_json or {}),
            docpack_object_key=docpack_object_key,
            update_time=now,
            update_timestamp=now_ts,
        )
        .execution_options(synchronize_session="fetch")
    )
    result = cast(CursorResult[Any], await db.execute(cas_stmt))
    if (result.rowcount or 0) != 1:
        existing = (
            await db.execute(
                select(KbDocBuild).where(
                    KbDocBuild.tenant_id == tenant_id,
                    KbDocBuild.kb_id == kb_id,
                    KbDocBuild.build_uid == build_uid,
                ),
            )
        ).scalar_one_or_none()
        if (
            existing is not None
            and existing.build_status == BuildStatus.INDEXING.value
            and existing.run_uid == run_uid
            and int(existing.run_epoch) == run_epoch
        ):
            return TransitionResult(
                applied=False,
                conflict_kind=TransitionConflictKind.REPLAY_IDEMPOTENT,
                reason="already_indexing",
                trace_id=trace_id,
                data=existing,
            )
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason="build_not_staging",
            error_code="BUILD_NOT_STAGING",
            stage="indexing",
            retryable=False,
            trace_id=trace_id,
            data=existing,
        )

    await db.flush()
    if auto_commit:
        await db.commit()
    updated = (
        await db.execute(
            select(KbDocBuild).where(
                KbDocBuild.tenant_id == tenant_id,
                KbDocBuild.kb_id == kb_id,
                KbDocBuild.build_uid == build_uid,
            ),
        )
    ).scalar_one()
    return TransitionResult(
        applied=True,
        reason="build_indexing",
        trace_id=trace_id,
        data=updated,
    )


async def discard_unreleased_build(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    build_uid: str,
    clock: Clock = default_clock,
    auto_commit: bool = False,
) -> bool:
    """将尚未发布的隔离构建（STAGING/INDEXING/VERIFIED）置为 DISCARDED；绝不影响 PUBLISHED 或 RETIRED 构建。"""
    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())
    cas_stmt = (
        update(KbDocBuild)
        .where(
            KbDocBuild.tenant_id == tenant_id,
            KbDocBuild.kb_id == kb_id,
            KbDocBuild.build_uid == build_uid,
            KbDocBuild.build_status.in_(tuple(UNRELEASED_BUILD_STATES)),
        )
        .values(
            build_status=BuildStatus.DISCARDED.value,
            update_time=now,
            update_timestamp=now_ts,
        )
        .execution_options(synchronize_session="fetch")
    )
    result = cast(CursorResult[Any], await db.execute(cas_stmt))
    await db.flush()
    if auto_commit:
        await db.commit()
    return (result.rowcount or 0) == 1


async def enqueue_outbox_event_in_tx(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    doc_version: int,
    event_type: OutboxEventType | str,
    dedup_key: str,
    payload_json: dict[str, Any],
    build_uid: str | None = None,
    target_mask: int = 1,
    clock: Clock = default_clock,
    auto_commit: bool = False,
) -> tuple[KbOutboxEvent, bool]:
    """在当前业务事务内按 dedup_key 幂等登记发件箱事件，返回 (事件记录, 是否新建)。"""
    existing = (
        await db.execute(
            select(KbOutboxEvent).where(KbOutboxEvent.dedup_key == dedup_key),
        )
    ).scalar_one_or_none()
    if existing is not None:
        return existing, False

    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())
    event_type_value = event_type.value if isinstance(event_type, OutboxEventType) else str(event_type)
    event = KbOutboxEvent(
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=doc_uid,
        doc_version=doc_version,
        build_uid=build_uid,
        dedup_key=dedup_key,
        event_type=event_type_value,
        payload_json=dict(payload_json),
        target_mask=target_mask,
        done_mask=0,
        target_status=OutboxTargetStatus.PENDING.value,
        dispatch_run_uid=payload_json.get("run_uid") if event_type_value == OutboxEventType.DISPATCH_INGEST.value else None,
        locked_until=None,
        next_retry_at=None,
        retry_count=0,
        last_error=None,
        create_time=now,
        update_time=now,
        create_timestamp=now_ts,
        update_timestamp=now_ts,
        is_deleted=0,
        status=1,
    )
    try:
        async with db.begin_nested():
            db.add(event)
            await db.flush()
    except IntegrityError:
        existing_after = (
            await db.execute(
                select(KbOutboxEvent).where(KbOutboxEvent.dedup_key == dedup_key),
            )
        ).scalar_one()
        return existing_after, False

    if event_type_value == OutboxEventType.DISPATCH_INGEST.value and _session_dialect_name(db) == "postgresql":
        notify_payload = str(event.dispatch_run_uid or event.id or dedup_key)
        await db.execute(
            text("SELECT pg_notify('loom_ingest_outbox', :payload)"),
            {"payload": notify_payload},
        )

    if auto_commit:
        await db.commit()
    return event, True


async def notify_ingest_slot_freed_in_tx(db: AsyncSession, run_uid: str) -> None:
    """在 PostgreSQL 事务内发出槽位释放 NOTIFY，唤醒 pg-dispatcher 在毫秒级补投下一条待执行任务。"""
    if _session_dialect_name(db) != "postgresql":
        return
    await db.execute(
        text("SELECT pg_notify('loom_ingest_outbox', :payload)"),
        {"payload": f"slot_freed:{run_uid}"},
    )


async def revoke_active_pointers_for_document(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    clock: Clock = default_clock,
    auto_commit: bool = False,
) -> list[str]:
    """撤销指定文档在全部代际上的生效指针，并将对应 PUBLISHED 构建退场为 RETIRED。"""
    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())
    is_pg = await _is_postgresql(db)

    pointer_stmt = select(KbActivePointer).where(
        KbActivePointer.tenant_id == tenant_id,
        KbActivePointer.kb_id == kb_id,
        KbActivePointer.doc_uid == doc_uid,
    )
    if is_pg:
        pointer_stmt = pointer_stmt.with_for_update()
    pointers = list((await db.execute(pointer_stmt)).scalars().all())
    revoked_builds = [str(ptr.active_build_uid) for ptr in pointers if ptr.active_build_uid]

    if revoked_builds:
        await db.execute(
            update(KbDocBuild)
            .where(
                KbDocBuild.tenant_id == tenant_id,
                KbDocBuild.kb_id == kb_id,
                KbDocBuild.build_uid.in_(revoked_builds),
                KbDocBuild.build_status == BuildStatus.PUBLISHED.value,
            )
            .values(
                build_status=BuildStatus.RETIRED.value,
                update_time=now,
                update_timestamp=now_ts,
            )
            .execution_options(synchronize_session="fetch"),
        )

    await db.execute(
        delete(KbActivePointer).where(
            KbActivePointer.tenant_id == tenant_id,
            KbActivePointer.kb_id == kb_id,
            KbActivePointer.doc_uid == doc_uid,
        ),
    )
    await db.flush()
    if auto_commit:
        await db.commit()
    return revoked_builds


_INTERNAL_CONTROL_OUTBOX_TYPES: tuple[str, ...] = (OutboxEventType.DISPATCH_INGEST.value,)


async def advance_outbox_target_delivery(
    db: AsyncSession,
    *,
    event_id: int,
    target_status: OutboxTargetStatus,
    done_mask: int | None = None,
    next_retry_at: datetime | None = None,
    last_error: str | None = None,
    trace_id: str | None = None,
    clock: Clock = default_clock,
    auto_commit: bool = True,
) -> TransitionResult[KbOutboxEvent]:
    """按 outbox_target 状态机推进单目标投递状态（仅写发件箱表，严禁触碰生效指针）。"""
    now = normalize_clock_time(clock())
    now_ts = int(shanghai_naive_to_epoch(now))
    is_pg = await _is_postgresql(db)

    stmt = select(KbOutboxEvent).where(
        KbOutboxEvent.id == event_id,
        KbOutboxEvent.event_type.notin_(_INTERNAL_CONTROL_OUTBOX_TYPES),
    )
    if is_pg:
        stmt = stmt.with_for_update()
    event = (await db.execute(stmt)).scalar_one_or_none()
    if event is None:
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason="outbox_event_not_found",
            error_code="OUTBOX_NOT_FOUND",
            stage="outbox_delivery",
            retryable=False,
            trace_id=trace_id,
        )

    current_status = str(event.target_status)
    target_value = target_status.value
    if current_status == target_value:
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.REPLAY_IDEMPOTENT,
            reason="already_in_target_status",
            trace_id=trace_id,
            data=event,
        )

    machine = STATE_MACHINES["outbox_target"]
    if not machine.is_valid_transition(current_status, target_value, allow_audited=False):
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason=f"forbidden_outbox_transition:{current_status}->{target_value}",
            error_code="OUTBOX_TRANSITION_FORBIDDEN",
            stage="outbox_delivery",
            retryable=False,
            trace_id=trace_id,
            data=event,
        )

    next_done_mask = int(event.done_mask) if done_mask is None else int(done_mask)
    if target_status == OutboxTargetStatus.DELIVERED and done_mask is None:
        next_done_mask = int(event.target_mask)
    next_retry_count = int(event.retry_count) + (1 if target_status in {OutboxTargetStatus.RETRY_WAIT, OutboxTargetStatus.DEAD} else 0)
    cas_stmt = (
        update(KbOutboxEvent)
        .where(
            KbOutboxEvent.id == event_id,
            KbOutboxEvent.target_status == current_status,
        )
        .values(
            target_status=target_value,
            done_mask=next_done_mask,
            retry_count=next_retry_count,
            next_retry_at=normalize_clock_time(next_retry_at) if next_retry_at is not None else None,
            locked_until=None,
            last_error=last_error if last_error is not None else event.last_error,
            update_time=now,
            update_timestamp=now_ts,
        )
        .execution_options(synchronize_session="fetch")
    )
    res = cast(CursorResult[Any], await db.execute(cas_stmt))
    if (res.rowcount or 0) != 1:
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason="outbox_cas_zero_rows",
            error_code="OUTBOX_CAS_CONFLICT",
            stage="outbox_delivery",
            retryable=True,
            trace_id=trace_id,
        )

    await db.flush()
    if auto_commit:
        await db.commit()
    updated = (
        await db.execute(select(KbOutboxEvent).where(KbOutboxEvent.id == event_id, KbOutboxEvent.event_type != OutboxEventType.DISPATCH_INGEST.value))
    ).scalar_one()
    return TransitionResult(
        applied=True,
        reason="outbox_advanced",
        trace_id=trace_id,
        data=updated,
    )


async def reopen_dead_outbox_target_in_tx(
    db: AsyncSession,
    *,
    tenant_id: str,
    event_id: int | None = None,
    dedup_key: str | None = None,
    actor: str,
    reason: str,
    idempotency_key: str,
    trace_id: str | None = None,
    clock: Clock = default_clock,
    auto_commit: bool = False,
) -> TransitionResult[KbOutboxEvent]:
    """在 publication 域内执行受审计的 DEAD -> PENDING 发件箱重开 CAS（由 operations 命令编排）。"""
    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())
    is_pg = await _is_postgresql(db)

    stmt = select(KbOutboxEvent).where(KbOutboxEvent.tenant_id == tenant_id)
    if event_id is not None:
        stmt = stmt.where(KbOutboxEvent.id == event_id)
    elif dedup_key is not None:
        stmt = stmt.where(KbOutboxEvent.dedup_key == dedup_key)
    else:
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason="missing_outbox_selector",
            error_code="OUTBOX_SELECTOR_REQUIRED",
            stage="replay_dead_outbox_target",
            retryable=False,
            trace_id=trace_id,
        )

    if is_pg:
        stmt = stmt.with_for_update()
    event = (await db.execute(stmt)).scalar_one_or_none()
    if event is None:
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason="outbox_event_not_found",
            error_code="OUTBOX_NOT_FOUND",
            stage="replay_dead_outbox_target",
            retryable=False,
            trace_id=trace_id,
        )

    payload = dict(event.payload_json or {})
    if payload.get("last_replay_idempotency_key") == idempotency_key:
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.REPLAY_IDEMPOTENT,
            reason="replay_idempotent_hit",
            trace_id=trace_id,
            data=event,
        )

    current_status = str(event.target_status)
    if current_status == OutboxTargetStatus.DELIVERED.value:
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason="delivered_cannot_reopen",
            error_code="OUTBOX_DELIVERED_TERMINAL",
            stage="replay_dead_outbox_target",
            retryable=False,
            trace_id=trace_id,
            data=event,
        )

    machine = STATE_MACHINES["outbox_target"]
    if not machine.is_valid_transition(current_status, OutboxTargetStatus.PENDING.value, allow_audited=True):
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason=f"target_not_dead:{current_status}",
            error_code="OUTBOX_NOT_DEAD",
            stage="replay_dead_outbox_target",
            retryable=False,
            trace_id=trace_id,
            data=event,
        )

    payload["last_replay_idempotency_key"] = idempotency_key
    payload["last_replay_actor"] = actor
    payload["last_replay_reason"] = reason
    payload["last_replay_at"] = now.isoformat()

    cas_stmt = (
        update(KbOutboxEvent)
        .where(
            KbOutboxEvent.id == event.id,
            KbOutboxEvent.tenant_id == tenant_id,
            KbOutboxEvent.target_status == OutboxTargetStatus.DEAD.value,
        )
        .values(
            target_status=OutboxTargetStatus.PENDING.value,
            retry_count=0,
            next_retry_at=None,
            locked_until=None,
            payload_json=payload,
            update_time=now,
            update_timestamp=now_ts,
        )
        .execution_options(synchronize_session="fetch")
    )
    res = cast(CursorResult[Any], await db.execute(cas_stmt))
    if (res.rowcount or 0) != 1:
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason="outbox_reopen_cas_zero_rows",
            error_code="OUTBOX_REOPEN_CAS_CONFLICT",
            stage="replay_dead_outbox_target",
            retryable=True,
            trace_id=trace_id,
        )

    await db.flush()
    if auto_commit:
        await db.commit()
    updated = (await db.execute(select(KbOutboxEvent).where(KbOutboxEvent.id == event.id))).scalar_one()
    return TransitionResult(
        applied=True,
        reason="dead_outbox_reopened",
        trace_id=trace_id,
        data=updated,
    )


@dataclass(frozen=True, slots=True)
class ClaimedDispatchEvent:
    """已认领短租约的 DISPATCH_INGEST 发件箱轻量 DTO（严禁跨事务传递 ORM 对象）。"""

    event_id: int
    dispatch_token: str
    tenant_id: str
    kb_id: str
    doc_uid: str
    doc_version: int
    dedup_key: str
    run_uid: str
    generation: int
    priority: QoSPriority
    retry_count: int


async def claim_pending_ingest_outbox_unified(
    db: AsyncSession,
    *,
    total_slots: int = 4,
    reserved_p1_slots: int = 1,
    batch_size: int = 50,
    lease_seconds: int = 15,
    max_retries: int = 5,
    allow_bulk: bool = True,
    p2_starvation_age_seconds: int = 60,
    clock: Clock = default_clock,
) -> tuple[list[ClaimedDispatchEvent], int, int, bool]:
    """在全局单锁 `(1802, 1)` + 锁后 PG 时钟下按 Guard-Channel、老化两级让行与 `R == 0` 尽力公平统一认领待派发入库事件。"""
    if min(batch_size, total_slots, lease_seconds, max_retries) < 1:
        raise ValueError("总槽位、批次、租约和重试上限必须大于等于 1")
    if reserved_p1_slots < 0 or p2_starvation_age_seconds < 0:
        raise ValueError("P1 预留槽位与防饥饿阈值不得为负数")

    now, now_epoch, is_pg = await acquire_heavy_capacity_lock_and_clock(db, clock=clock)
    now_ts = int(now_epoch)

    active_p1, active_p2 = await get_heavy_slot_occupancy(db, now_sh=now, now_epoch=now_epoch, clock=clock)
    _, effective_reserved_p1, free_total, free_p2 = compute_heavy_slot_budgets(
        total_slots=total_slots,
        reserved_p1_slots=reserved_p1_slots,
        active_p1=active_p1,
        active_p2=active_p2,
        allow_bulk=allow_bulk,
    )
    if free_total <= 0:
        await db.commit()
        return [], active_p1, active_p2, False

    newer = aliased(KbOutboxEvent)
    latest = (
        ~select(newer.id)
        .where(
            newer.dispatch_run_uid == KbOutboxEvent.dispatch_run_uid,
            newer.event_type == OutboxEventType.DISPATCH_INGEST.value,
            newer.id > KbOutboxEvent.id,
        )
        .exists()
    )
    unpaused_bulk = (
        ~select(KbQosPolicy.id)
        .where(
            KbQosPolicy.tenant_id == KbIngestRun.tenant_id,
            KbQosPolicy.policy_scope == "default",
            KbQosPolicy.pause_bulk.is_(True),
        )
        .exists()
    )

    claimed: list[ClaimedDispatchEvent] = []
    claimed_ids: set[int] = set()

    def _build_ready_where(
        priority: QoSPriority,
        *,
        aged_before: datetime | None = None,
    ) -> list[Any]:
        clauses: list[Any] = [
            KbIngestRun.is_deleted == 0,
            KbIngestRun.priority == priority.value,
            KbIngestRun.run_status == IngestRunStatus.QUEUED.value,
            KbOutboxEvent.event_type == OutboxEventType.DISPATCH_INGEST.value,
            latest,
            KbOutboxEvent.target_status.in_(
                (
                    OutboxTargetStatus.PENDING.value,
                    OutboxTargetStatus.RETRY_WAIT.value,
                    OutboxTargetStatus.IN_FLIGHT.value,
                ),
            ),
            KbOutboxEvent.retry_count < max_retries,
            or_(KbOutboxEvent.locked_until.is_(None), KbOutboxEvent.locked_until <= now),
            or_(KbOutboxEvent.next_retry_at.is_(None), KbOutboxEvent.next_retry_at <= now),
        ]
        if claimed_ids:
            clauses.append(KbOutboxEvent.id.notin_(sorted(claimed_ids)))
        if aged_before is not None:
            clauses.append(KbOutboxEvent.create_time <= aged_before)
        if priority == QoSPriority.P2_BULK:
            clauses.append(unpaused_bulk)
        return clauses

    async def _claim_for_priority(
        priority: QoSPriority,
        limit: int,
        *,
        aged_before: datetime | None = None,
    ) -> list[ClaimedDispatchEvent]:
        if limit <= 0:
            return []
        recent = (
            select(KbOutboxEvent.tenant_id, func.max(KbOutboxEvent.update_time).label("last_dispatch"))
            .join(KbIngestRun, KbIngestRun.run_uid == KbOutboxEvent.dispatch_run_uid)
            .where(
                KbIngestRun.priority == priority.value,
                KbOutboxEvent.event_type == OutboxEventType.DISPATCH_INGEST.value,
                KbOutboxEvent.target_status.in_((OutboxTargetStatus.IN_FLIGHT.value, OutboxTargetStatus.DELIVERED.value)),
            )
            .group_by(KbOutboxEvent.tenant_id)
            .subquery()
        )
        candidates = (
            select(
                KbOutboxEvent.id,
                KbIngestRun.generation,
                func.row_number().over(partition_by=KbOutboxEvent.tenant_id, order_by=KbOutboxEvent.id).label("tenant_rank"),
                recent.c.last_dispatch,
            )
            .join(KbIngestRun, KbIngestRun.run_uid == KbOutboxEvent.dispatch_run_uid)
            .outerjoin(recent, KbOutboxEvent.tenant_id == recent.c.tenant_id)
            .where(*_build_ready_where(priority, aged_before=aged_before))
        )
        ranked = candidates.subquery()
        stmt = (
            select(KbOutboxEvent, ranked.c.generation)
            .join(ranked, ranked.c.id == KbOutboxEvent.id)
            .order_by(ranked.c.tenant_rank, ranked.c.last_dispatch.asc().nulls_first(), KbOutboxEvent.id)
            .limit(limit)
        )
        if is_pg:
            stmt = stmt.with_for_update(of=KbOutboxEvent, skip_locked=True)

        batch_claimed: list[ClaimedDispatchEvent] = []
        for row, generation in (await db.execute(stmt)).all():
            row.target_status = OutboxTargetStatus.IN_FLIGHT.value
            row.locked_until = now + timedelta(seconds=lease_seconds)
            token = generate_uuid7()
            row.dispatch_token = token
            row.update_time = now
            row.update_timestamp = now_ts
            claimed_ids.add(int(row.id))
            batch_claimed.append(
                ClaimedDispatchEvent(
                    event_id=row.id,
                    dispatch_token=token,
                    tenant_id=row.tenant_id,
                    kb_id=row.kb_id,
                    doc_uid=row.doc_uid,
                    doc_version=row.doc_version,
                    dedup_key=row.dedup_key,
                    run_uid=str(row.dispatch_run_uid or ""),
                    generation=generation,
                    priority=priority,
                    retry_count=row.retry_count,
                ),
            )
        if batch_claimed:
            await db.flush()
        return batch_claimed

    yield_backfill = 0
    ingest_budget = free_total
    p2_ingest_budget = free_p2

    # 1. P2 重任务（入库与回填）防饥饿老化让行：存在空闲共享槽（F2 > 0）时比较最早老化等待者；
    #    R == 0 且存在就绪 P1 时，仅当现有时间戳满足 last_p1_ts >= last_p2_ts（尽力公平）才先让出 1 槽，防单槽模式 P2 反饿 P1。
    if allow_bulk and free_total > 0 and free_p2 > 0:
        aged_cutoff = now - timedelta(seconds=int(p2_starvation_age_seconds))
        aged_p2_ingest_ts = await db.scalar(
            select(func.min(KbOutboxEvent.create_time))
            .join(KbIngestRun, KbIngestRun.run_uid == KbOutboxEvent.dispatch_run_uid)
            .where(*_build_ready_where(QoSPriority.P2_BULK, aged_before=aged_cutoff)),
        )
        earliest_bf_ts = await get_earliest_claimable_backfill_update_time(
            db,
            now_epoch=now_epoch,
            allow_bulk=allow_bulk,
        )
        aged_bf_ts = earliest_bf_ts if (earliest_bf_ts is not None and normalize_clock_time(earliest_bf_ts) <= aged_cutoff) else None

        if aged_p2_ingest_ts is not None or aged_bf_ts is not None:
            allow_aged_preempt = True
            if effective_reserved_p1 == 0:
                has_ready_p1 = (
                    await db.scalar(
                        select(KbOutboxEvent.id)
                        .join(KbIngestRun, KbIngestRun.run_uid == KbOutboxEvent.dispatch_run_uid)
                        .where(*_build_ready_where(QoSPriority.P1_FASTTRACK))
                        .limit(1),
                    )
                    is not None
                )
                if has_ready_p1:
                    last_p1_ts = await db.scalar(
                        select(func.max(KbOutboxEvent.update_time))
                        .join(KbIngestRun, KbIngestRun.run_uid == KbOutboxEvent.dispatch_run_uid)
                        .where(
                            KbIngestRun.priority == QoSPriority.P1_FASTTRACK.value,
                            KbOutboxEvent.event_type == OutboxEventType.DISPATCH_INGEST.value,
                            KbOutboxEvent.target_status.in_((OutboxTargetStatus.IN_FLIGHT.value, OutboxTargetStatus.DELIVERED.value)),
                        ),
                    )
                    last_p2_ingest_ts = await db.scalar(
                        select(func.max(KbOutboxEvent.update_time))
                        .join(KbIngestRun, KbIngestRun.run_uid == KbOutboxEvent.dispatch_run_uid)
                        .where(
                            KbIngestRun.priority == QoSPriority.P2_BULK.value,
                            KbOutboxEvent.event_type == OutboxEventType.DISPATCH_INGEST.value,
                            KbOutboxEvent.target_status.in_((OutboxTargetStatus.IN_FLIGHT.value, OutboxTargetStatus.DELIVERED.value)),
                        ),
                    )
                    bf_state = KbBinding.backfill_watermark_json
                    last_p2_bf_ts = await db.scalar(
                        select(func.max(KbBinding.update_time)).where(
                            KbBinding.is_deleted == 0,
                            KbBinding.backfill_generation.is_not(None),
                            or_(
                                bf_state["status"].as_string() == "running",
                                func.coalesce(bf_state["scanned"].as_integer(), 0) > 0,
                            ),
                        ),
                    )
                    p2_candidates = [normalize_clock_time(ts) for ts in (last_p2_ingest_ts, last_p2_bf_ts) if isinstance(ts, datetime)]
                    last_p2_ts = max(p2_candidates) if p2_candidates else None
                    allow_aged_preempt = isinstance(last_p1_ts, datetime) and (last_p2_ts is None or normalize_clock_time(last_p1_ts) >= last_p2_ts)

            if allow_aged_preempt:
                bf_wins = aged_bf_ts is not None and (aged_p2_ingest_ts is None or normalize_clock_time(aged_bf_ts) < normalize_clock_time(aged_p2_ingest_ts))
                if bf_wins:
                    # 两级预算同步扣减：在 10s 回填提示冷却期内亦维持让行，杜绝 P1/P2 入库抢走让行槽位。
                    yield_backfill = 1
                    ingest_budget = max(0, ingest_budget - 1)
                    p2_ingest_budget = max(0, p2_ingest_budget - 1)
                elif aged_p2_ingest_ts is not None:
                    aged_p2 = await _claim_for_priority(QoSPriority.P2_BULK, 1, aged_before=aged_cutoff)
                    if aged_p2:
                        claimed.extend(aged_p2)
                        active_p2 += len(aged_p2)
                        ingest_budget = max(0, ingest_budget - len(aged_p2))
                        p2_ingest_budget = max(0, p2_ingest_budget - len(aged_p2))

    # 2. P1 优先认领：可突破共享池突发至剩余总入库预算（100% 利用率，且严守已让行回填槽位）。
    p1_limit = min(batch_size - len(claimed), ingest_budget)
    if p1_limit > 0:
        p1_rows = await _claim_for_priority(QoSPriority.P1_FASTTRACK, p1_limit)
        if p1_rows:
            claimed.extend(p1_rows)
            active_p1 += len(p1_rows)
            ingest_budget = max(0, ingest_budget - len(p1_rows))

    # 3. P2 填充剩余共享槽位：严格遵守 N2 <= C - R，永不侵占 P1 保留槽。
    p2_limit = min(batch_size - len(claimed), ingest_budget, p2_ingest_budget)
    if p2_limit > 0:
        p2_rows = await _claim_for_priority(QoSPriority.P2_BULK, p2_limit)
        if p2_rows:
            claimed.extend(p2_rows)
            active_p2 += len(p2_rows)

    await db.commit()
    return claimed, active_p1, active_p2, bool(yield_backfill == 1)


async def verify_ingest_dispatch_admission_in_tx(
    db: AsyncSession,
    *,
    run_uid: str,
    expected_dispatch_token: str,
    is_pg: bool,
    clock: Clock = default_clock,
) -> tuple[bool, bool, datetime]:
    """在 publication 域行锁后按锁后 PG 时钟校验最新 DISPATCH_INGEST 派发凭证；过期 IN_FLIGHT 回退 PENDING 并通知重排。"""
    outbox_stmt = (
        select(KbOutboxEvent)
        .where(
            KbOutboxEvent.dispatch_run_uid == run_uid,
            KbOutboxEvent.event_type == OutboxEventType.DISPATCH_INGEST.value,
        )
        .order_by(KbOutboxEvent.id.desc())
        .limit(1)
    )
    if is_pg:
        outbox_stmt = outbox_stmt.with_for_update()
    latest = (await db.execute(outbox_stmt)).scalar_one_or_none()
    now, now_epoch, _ = await read_pg_clock_after_lock(db, clock=clock)
    now_ts = int(now_epoch)
    token_matches = latest is not None and latest.dispatch_token == expected_dispatch_token
    if not token_matches or latest is None:
        return False, False, now

    if latest.target_status == OutboxTargetStatus.DELIVERED.value:
        return True, False, now

    if latest.target_status == OutboxTargetStatus.IN_FLIGHT.value and latest.locked_until is not None and normalize_clock_time(latest.locked_until) > now:
        return True, True, now

    if latest.target_status == OutboxTargetStatus.IN_FLIGHT.value:
        # 派发器发送后崩溃导致 IN_FLIGHT 过期且迟到消息到达：回退为 PENDING 等待 Guard-Channel 重新准入，严禁绕过容量上限。
        latest.target_status = OutboxTargetStatus.PENDING.value
        latest.locked_until = None
        latest.update_time = now
        latest.update_timestamp = now_ts
        await notify_ingest_slot_freed_in_tx(db, run_uid)
        return False, True, now
    return False, False, now


async def promote_inflight_ingest_dispatch_in_tx(
    db: AsyncSession,
    *,
    run_uid: str,
    expected_dispatch_token: str,
    now: datetime,
) -> None:
    """在 publication 域将已被 Worker 抢先认领的有效 IN_FLIGHT 派发事件原子提升为 DELIVERED。"""
    now_ts = int(shanghai_naive_to_epoch(now))
    await db.execute(
        update(KbOutboxEvent)
        .where(
            KbOutboxEvent.dispatch_run_uid == run_uid,
            KbOutboxEvent.event_type == OutboxEventType.DISPATCH_INGEST.value,
            KbOutboxEvent.dispatch_token == expected_dispatch_token,
            KbOutboxEvent.target_status == OutboxTargetStatus.IN_FLIGHT.value,
        )
        .values(
            target_status=OutboxTargetStatus.DELIVERED.value,
            done_mask=KbOutboxEvent.target_mask,
            locked_until=None,
            update_time=now,
            update_timestamp=now_ts,
        )
        .execution_options(synchronize_session=False),
    )


async def settle_ingest_dispatch_claims_batch(
    db: AsyncSession,
    *,
    settlements: Sequence[tuple[ClaimedDispatchEvent, str | None]],
    retry_delay_seconds: int = 5,
    max_retries: int = 5,
    clock: Clock = default_clock,
) -> set[int]:
    """在全局单锁 `(1802, 1)` + 目标行排序 `FOR UPDATE` + 锁后 PG 时钟下批量提交派发回执（按 event_id + dispatch_token + locked_until 围栏保护）。"""
    if not settlements:
        return set()

    is_pg = is_postgresql_session(db)
    if is_pg:
        target_event_ids = sorted({int(event.event_id) for event, _ in settlements})
        await db.execute(text("SELECT pg_advisory_xact_lock(1802, 1)"))
        await db.execute(
            select(KbOutboxEvent.id).where(KbOutboxEvent.id.in_(target_event_ids)).order_by(KbOutboxEvent.id.asc()).with_for_update(),
        )
    now, now_epoch, _ = await read_pg_clock_after_lock(db, clock=clock)
    now_ts = int(now_epoch)

    if is_pg:
        rows: list[tuple[int, str, str, int, datetime | None, str | None, bool]] = []
        for event, error_message in settlements:
            failures = event.retry_count + int(error_message is not None)
            if error_message is None:
                target = OutboxTargetStatus.DELIVERED
            elif failures >= max_retries:
                target = OutboxTargetStatus.DEAD
            else:
                target = OutboxTargetStatus.RETRY_WAIT
            next_retry = now + timedelta(seconds=max(1, retry_delay_seconds)) if target is OutboxTargetStatus.RETRY_WAIT else None
            rows.append(
                (
                    int(event.event_id),
                    str(event.dispatch_token),
                    target.value,
                    int(failures),
                    next_retry,
                    error_message[:1000] if error_message is not None else None,
                    target is OutboxTargetStatus.DELIVERED,
                ),
            )
        val_table = values(
            column("event_id", Integer),
            column("dispatch_token", String),
            column("target_status", String),
            column("retry_count", Integer),
            column("next_retry_at", ShanghaiDateTime()),
            column("last_error", Text),
            column("is_delivered", Boolean),
            name="v",
        ).data(rows)
        stmt = (
            update(KbOutboxEvent)
            .where(
                KbOutboxEvent.id == val_table.c.event_id,
                KbOutboxEvent.event_type == OutboxEventType.DISPATCH_INGEST.value,
                KbOutboxEvent.target_status == OutboxTargetStatus.IN_FLIGHT.value,
                KbOutboxEvent.dispatch_token == val_table.c.dispatch_token,
                KbOutboxEvent.locked_until.is_not(None),
                KbOutboxEvent.locked_until > now,
            )
            .values(
                target_status=val_table.c.target_status,
                done_mask=case((val_table.c.is_delivered, KbOutboxEvent.target_mask), else_=KbOutboxEvent.done_mask),
                retry_count=val_table.c.retry_count,
                next_retry_at=sa_cast(val_table.c.next_retry_at, DateTime(timezone=True)),
                locked_until=None,
                last_error=case(
                    (sa_cast(val_table.c.last_error, Text).is_not(None), sa_cast(val_table.c.last_error, Text)),
                    else_=KbOutboxEvent.last_error,
                ),
                update_time=now,
                update_timestamp=now_ts,
            )
            .returning(KbOutboxEvent.id)
            .execution_options(synchronize_session=False)
        )
        updated_ids = (await db.execute(stmt)).scalars().all()
        updated_set = {int(eid) for eid in updated_ids}
        for event, error_message in settlements:
            if error_message is not None and int(event.event_id) in updated_set:
                await notify_ingest_slot_freed_in_tx(db, event.run_uid)
        await db.commit()
        return updated_set

    applied_ids: set[int] = set()
    for event, error_message in settlements:
        failures = event.retry_count + int(error_message is not None)
        if error_message is None:
            target = OutboxTargetStatus.DELIVERED
        elif failures >= max_retries:
            target = OutboxTargetStatus.DEAD
        else:
            target = OutboxTargetStatus.RETRY_WAIT
        result = cast(
            CursorResult[Any],
            await db.execute(
                update(KbOutboxEvent)
                .where(
                    KbOutboxEvent.id == event.event_id,
                    KbOutboxEvent.event_type == OutboxEventType.DISPATCH_INGEST.value,
                    KbOutboxEvent.target_status == OutboxTargetStatus.IN_FLIGHT.value,
                    KbOutboxEvent.dispatch_token == event.dispatch_token,
                    KbOutboxEvent.locked_until.is_not(None),
                    KbOutboxEvent.locked_until > now,
                )
                .values(
                    target_status=target.value,
                    done_mask=KbOutboxEvent.target_mask if target is OutboxTargetStatus.DELIVERED else KbOutboxEvent.done_mask,
                    retry_count=failures,
                    next_retry_at=now + timedelta(seconds=max(1, retry_delay_seconds)) if target is OutboxTargetStatus.RETRY_WAIT else None,
                    locked_until=None,
                    last_error=error_message[:1000] if error_message is not None else KbOutboxEvent.last_error,
                    update_time=now,
                    update_timestamp=now_ts,
                )
                .execution_options(synchronize_session=False),
            ),
        )
        if (result.rowcount or 0) == 1:
            applied_ids.add(int(event.event_id))
            if error_message is not None:
                await notify_ingest_slot_freed_in_tx(db, event.run_uid)
    await db.commit()
    return applied_ids


async def stage_build_artifacts_in_tx(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    doc_version: int,
    generation: int,
    build_uid: str,
    run_uid: str,
    run_epoch: int,
    docpack_object_key: str,
    manifest_json: dict[str, Any],
    tree_json: dict[str, Any],
    total_tokens: int,
    warnings_json: list[dict[str, Any]],
    chunk_count: int,
    table_payloads: list[dict[str, Any]] | None = None,
    enqueue_upsert_outbox: bool = True,
    outbox_payload: dict[str, Any] | None = None,
    trace_id: str | None = None,
    clock: Clock = default_clock,
    auto_commit: bool = False,
) -> TransitionResult[KbDocBuild]:
    """在 publication 域原子落盘隔离构建的瘦身目录树、表元数据与 INDEXING 清单（冷切块已落盘 RustFS DocPack）。"""
    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())

    build_res = await mark_build_indexing(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        build_uid=build_uid,
        run_uid=run_uid,
        run_epoch=run_epoch,
        chunk_count=int(chunk_count),
        manifest_json=manifest_json,
        docpack_object_key=docpack_object_key,
        trace_id=trace_id,
        clock=clock,
        auto_commit=False,
    )
    if not build_res.applied and build_res.conflict_kind != TransitionConflictKind.REPLAY_IDEMPOTENT:
        return build_res

    existing_tree = (
        await db.execute(
            select(KbDocTree).where(
                KbDocTree.doc_uid == doc_uid,
                KbDocTree.doc_version == doc_version,
                KbDocTree.build_uid == build_uid,
            ),
        )
    ).scalar_one_or_none()
    if existing_tree is not None:
        existing_tree.tree_json = dict(tree_json)
        existing_tree.total_tokens = int(total_tokens)
        existing_tree.warnings_json = list(warnings_json)
        existing_tree.update_time = now
        existing_tree.update_timestamp = now_ts
    else:
        db.add(
            KbDocTree(
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_uid,
                doc_version=doc_version,
                build_uid=build_uid,
                tree_json=dict(tree_json),
                total_tokens=int(total_tokens),
                warnings_json=list(warnings_json),
                create_time=now,
                update_time=now,
                create_timestamp=now_ts,
                update_timestamp=now_ts,
                is_deleted=0,
                status=1,
            ),
        )

    if table_payloads:
        await db.execute(
            delete(KbTableMeta).where(
                KbTableMeta.tenant_id == tenant_id,
                KbTableMeta.kb_id == kb_id,
                KbTableMeta.doc_uid == doc_uid,
                KbTableMeta.build_uid == build_uid,
            ),
        )
        for tbl in table_payloads:
            db.add(
                KbTableMeta(
                    table_uid=str(tbl["table_uid"]),
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=doc_uid,
                    doc_version=doc_version,
                    build_uid=build_uid,
                    table_title=str(tbl["table_title"]),
                    kv_context_json=dict(tbl.get("kv_context_json") or {}),
                    schema_json=dict(tbl.get("schema_json") or {}),
                    row_count=int(tbl.get("row_count") or 0),
                    parquet_object_key=str(tbl["parquet_object_key"]),
                ),
            )

    if enqueue_upsert_outbox:
        dedup_key = deterministic_uuid5(
            "outbox",
            tenant_id,
            kb_id,
            doc_uid,
            doc_version,
            build_uid,
            OutboxEventType.UPSERT_INDEX.value,
        )
        payload = dict(outbox_payload or {})
        payload.setdefault("doc_uid", doc_uid)
        payload.setdefault("doc_version", doc_version)
        payload.setdefault("generation", generation)
        payload.setdefault("build_uid", build_uid)
        payload.setdefault("target_version", doc_version)
        payload.setdefault("target_build_uid", build_uid)
        payload.setdefault("chunk_count", int(chunk_count))
        payload.setdefault("docpack_object_key", docpack_object_key)
        await enqueue_outbox_event_in_tx(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=doc_uid,
            doc_version=doc_version,
            build_uid=build_uid,
            event_type=OutboxEventType.UPSERT_INDEX,
            dedup_key=dedup_key,
            payload_json=payload,
            clock=clock,
            auto_commit=False,
        )

    await db.flush()
    if auto_commit:
        await db.commit()
    return build_res


async def update_build_metadata_in_tx(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    build_uid: str,
    tags: list[str] | None = None,
    directory_id: str | None = None,
    normalized_facets: list[str] | None = None,
    clock: Clock = default_clock,
) -> KbOutboxEvent | None:
    """在 publication 域内原子更新构建清单元数据，并在标签分面变更时同事务登记 UPDATE_TAGS 发件箱事件。"""
    build = (
        await db.execute(
            select(KbDocBuild).where(
                KbDocBuild.tenant_id == tenant_id,
                KbDocBuild.kb_id == kb_id,
                KbDocBuild.build_uid == build_uid,
            ),
        )
    ).scalar_one_or_none()
    if build is None:
        return None

    manifest = dict(build.manifest_json or {})
    if tags is not None:
        manifest["caller_tags"] = [t.strip() for t in tags if t.strip()]
    if directory_id is not None:
        manifest["directory_id"] = directory_id
    if normalized_facets is not None:
        manifest["normalized_facets"] = [str(f).strip() for f in normalized_facets if str(f).strip()]
        await update_build_chunk_evidence_tags_in_tx(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            build_uid=build_uid,
            normalized_facets=manifest["normalized_facets"],
        )
    build.manifest_json = manifest

    outbox_event: KbOutboxEvent | None = None
    if normalized_facets is not None:
        now_ts = normalize_clock_time((clock if clock is not None else default_clock)())
        dedup_key = deterministic_uuid5(
            "outbox",
            tenant_id,
            kb_id,
            build.doc_uid,
            int(build.doc_version),
            build_uid,
            OutboxEventType.UPDATE_TAGS.value,
            ",".join(sorted(manifest["normalized_facets"])),
            now_ts.isoformat(),
        )
        outbox_event, _ = await enqueue_outbox_event_in_tx(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=build.doc_uid,
            doc_version=int(build.doc_version),
            build_uid=build_uid,
            event_type=OutboxEventType.UPDATE_TAGS,
            dedup_key=dedup_key,
            payload_json={
                "doc_uid": build.doc_uid,
                "doc_version": int(build.doc_version),
                "generation": int(build.generation),
                "build_uid": build_uid,
                "normalized_facets": list(manifest["normalized_facets"]),
            },
            clock=clock,
        )

    await db.flush()
    return outbox_event


def _normalize_facet_match_key(raw_facet: str) -> str:
    """将标签分面标准化为小写维度前缀以便稳定比对。"""
    cleaned = str(raw_facet or "").strip()
    if ":" in cleaned:
        dim, val = cleaned.split(":", 1)
        return f"{dim.strip().lower()}:{val.strip()}"
    return cleaned


async def replace_tag_facets_across_active_builds_in_tx(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    replacements: Sequence[tuple[str, str]],
    clock: Clock = default_clock,
    auto_commit: bool = False,
) -> list[KbOutboxEvent]:
    """在单次短事务内批量将目标知识库全部活跃构建中的多个旧标签分面替换为新分面并登记 UPDATE_TAGS Outbox（零重解析、零重向量化）。"""
    replacement_map: dict[str, str] = {}
    normalized_pairs: list[tuple[str, str]] = []
    for raw_old, raw_new in replacements:
        old_clean = str(raw_old or "").strip()
        new_clean = str(raw_new or "").strip()
        if not old_clean or not new_clean:
            continue
        old_key = _normalize_facet_match_key(old_clean)
        new_key = _normalize_facet_match_key(new_clean)
        if old_key == new_key:
            continue
        replacement_map[old_key] = new_clean
        normalized_pairs.append((old_clean, new_clean))
    if not replacement_map:
        return []

    pointer_rows = list(
        (
            await db.execute(
                select(KbActivePointer).where(
                    KbActivePointer.tenant_id == tenant_id,
                    KbActivePointer.kb_id == kb_id,
                ),
            )
        )
        .scalars()
        .all(),
    )
    active_build_uids = list(dict.fromkeys(str(ptr.active_build_uid).strip() for ptr in pointer_rows if str(ptr.active_build_uid or "").strip()))
    if not active_build_uids:
        return []

    def _replace_list(items: Sequence[Any]) -> tuple[list[str], bool]:
        replaced: list[str] = []
        seen: set[str] = set()
        changed = False
        for raw_item in items:
            token = str(raw_item or "").strip()
            if not token:
                continue
            mapped = replacement_map.get(_normalize_facet_match_key(token))
            if mapped is not None:
                target_token = mapped
                changed = True
            else:
                target_token = token
            if target_token not in seen:
                seen.add(target_token)
                replaced.append(target_token)
        return (replaced, changed)

    dialect_name = _session_dialect_name(db)
    chunk_changed_build_uids: set[str] = set()
    merged_facets_by_build: dict[str, list[str]] = {}

    if dialect_name == "postgresql":
        # PostgreSQL 集合式 JSONB 批量更新：单条 SQLAlchemy Core UPDATE 原地替换并去重保序，仅返回实际变更的 build_uid。
        replacement_json = json.dumps(replacement_map, ensure_ascii=False)
        pg_exists_filter = text(
            """
            EXISTS (
                SELECT 1
                FROM jsonb_array_elements_text(COALESCE(kb_chunk_evidences.tag_facets_json::jsonb, '[]'::jsonb)) AS t(elem)
                WHERE CAST(:replacement_map AS jsonb) ? (
                    CASE
                        WHEN strpos(btrim(elem), ':') > 0 THEN
                            lower(btrim(split_part(btrim(elem), ':', 1))) || ':' || btrim(substr(btrim(elem), strpos(btrim(elem), ':') + 1))
                        ELSE btrim(elem)
                    END
                )
            )
            """,
        ).bindparams(replacement_map=replacement_json)
        pg_replaced_jsonb = text(
            """
            (
                SELECT COALESCE(jsonb_agg(val ORDER BY first_ord), '[]'::jsonb)
                FROM (
                    SELECT mapped_val AS val, MIN(ord) AS first_ord
                    FROM (
                        SELECT
                            ord,
                            COALESCE(
                                CAST(:replacement_map AS jsonb) ->> (
                                    CASE
                                        WHEN strpos(btrim(elem), ':') > 0 THEN
                                            lower(btrim(split_part(btrim(elem), ':', 1))) || ':' || btrim(substr(btrim(elem), strpos(btrim(elem), ':') + 1))
                                        ELSE btrim(elem)
                                    END
                                ),
                                btrim(elem)
                            ) AS mapped_val
                        FROM jsonb_array_elements_text(COALESCE(kb_chunk_evidences.tag_facets_json::jsonb, '[]'::jsonb)) WITH ORDINALITY AS t(elem, ord)
                        WHERE btrim(elem) <> ''
                    ) AS mapped
                    GROUP BY mapped_val
                ) AS deduped
            )
            """,
        ).bindparams(replacement_map=replacement_json)
        pg_update_stmt = (
            update(KbChunkEvidence)
            .where(
                KbChunkEvidence.tenant_id == tenant_id,
                KbChunkEvidence.kb_id == kb_id,
                KbChunkEvidence.build_uid.in_(active_build_uids),
                pg_exists_filter,
            )
            .values(tag_facets_json=pg_replaced_jsonb)
            .returning(KbChunkEvidence.build_uid)
            .execution_options(synchronize_session=False)
        )
        updated_uids = list((await db.execute(pg_update_stmt)).scalars().all())
        chunk_changed_build_uids = {str(uid) for uid in updated_uids if uid}
    else:
        evidence_rows = list(
            (
                await db.execute(
                    select(KbChunkEvidence).where(
                        KbChunkEvidence.tenant_id == tenant_id,
                        KbChunkEvidence.kb_id == kb_id,
                        KbChunkEvidence.build_uid.in_(active_build_uids),
                    ),
                )
            )
            .scalars()
            .all(),
        )
        evidences_by_build: dict[str, list[KbChunkEvidence]] = {}
        for row in evidence_rows:
            evidences_by_build.setdefault(str(row.build_uid), []).append(row)

        for build_uid in active_build_uids:
            merged_facets: list[str] = []
            seen_merged: set[str] = set()
            for row in evidences_by_build.get(build_uid, ()):
                updated_facets, row_changed = _replace_list(list(row.tag_facets_json or []))
                if row_changed:
                    row.tag_facets_json = updated_facets
                    chunk_changed_build_uids.add(build_uid)
                for facet in updated_facets:
                    if facet not in seen_merged:
                        seen_merged.add(facet)
                        merged_facets.append(facet)
            merged_facets_by_build[build_uid] = merged_facets

    build_rows = list(
        (
            await db.execute(
                select(KbDocBuild).where(
                    KbDocBuild.tenant_id == tenant_id,
                    KbDocBuild.kb_id == kb_id,
                    KbDocBuild.build_uid.in_(active_build_uids),
                ),
            )
        )
        .scalars()
        .all(),
    )
    builds_by_uid = {str(b.build_uid): b for b in build_rows}

    if dialect_name == "postgresql" and chunk_changed_build_uids:
        pg_facets_sql = text(
            """
            SELECT build_uid, elem
            FROM (
                SELECT
                    e.build_uid,
                    btrim(t.elem) AS elem,
                    MIN(e.chunk_index) AS first_chunk,
                    MIN(t.ord) AS first_ord
                FROM kb_chunk_evidences AS e
                CROSS JOIN LATERAL jsonb_array_elements_text(COALESCE(e.tag_facets_json::jsonb, '[]'::jsonb)) WITH ORDINALITY AS t(elem, ord)
                WHERE e.tenant_id = :tenant_id
                  AND e.kb_id = :kb_id
                  AND e.build_uid = ANY(:changed_uids)
                  AND btrim(t.elem) <> ''
                GROUP BY e.build_uid, btrim(t.elem)
            ) AS aggregated
            ORDER BY build_uid, first_chunk, first_ord
            """,
        )
        facet_rows = (
            await db.execute(
                pg_facets_sql,
                {
                    "tenant_id": tenant_id,
                    "kb_id": kb_id,
                    "changed_uids": list(chunk_changed_build_uids),
                },
            )
        ).all()
        for b_uid, facet_val in facet_rows:
            merged_facets_by_build.setdefault(str(b_uid), []).append(str(facet_val))

    now_ts = normalize_clock_time((clock if clock is not None else default_clock)())
    outbox_events: list[KbOutboxEvent] = []
    pair_fingerprint = ";".join(f"{old_f}->{new_f}" for old_f, new_f in normalized_pairs)

    for build_uid in active_build_uids:
        build = builds_by_uid.get(build_uid)
        if build is None:
            continue
        build_changed = build_uid in chunk_changed_build_uids

        manifest = dict(build.manifest_json or {})
        raw_manifest_facets = manifest.get("normalized_facets")
        if isinstance(raw_manifest_facets, list):
            next_manifest_facets, manifest_facets_changed = _replace_list(raw_manifest_facets)
            if manifest_facets_changed:
                manifest["normalized_facets"] = next_manifest_facets
                build_changed = True
        raw_caller_tags = manifest.get("caller_tags")
        if isinstance(raw_caller_tags, list):
            next_caller_tags, caller_tags_changed = _replace_list(raw_caller_tags)
            if caller_tags_changed:
                manifest["caller_tags"] = next_caller_tags
                build_changed = True

        if not build_changed:
            continue

        merged_facets = merged_facets_by_build.get(build_uid, [])
        effective_facets = merged_facets if merged_facets else list(manifest.get("normalized_facets") or [])
        manifest["normalized_facets"] = effective_facets
        build.manifest_json = manifest

        dedup_key = deterministic_uuid5(
            "outbox",
            tenant_id,
            kb_id,
            build.doc_uid,
            int(build.doc_version),
            build_uid,
            OutboxEventType.UPDATE_TAGS.value,
            pair_fingerprint,
            ",".join(sorted(effective_facets)),
            now_ts.isoformat(),
        )
        outbox_event, _ = await enqueue_outbox_event_in_tx(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=build.doc_uid,
            doc_version=int(build.doc_version),
            build_uid=build_uid,
            event_type=OutboxEventType.UPDATE_TAGS,
            dedup_key=dedup_key,
            payload_json={
                "doc_uid": build.doc_uid,
                "doc_version": int(build.doc_version),
                "generation": int(build.generation),
                "build_uid": build_uid,
                "normalized_facets": effective_facets,
                "replaced_facet": {"old": normalized_pairs[0][0], "new": normalized_pairs[0][1]},
                "replaced_facets": [{"old": old_f, "new": new_f} for old_f, new_f in normalized_pairs],
            },
            clock=clock,
        )
        outbox_events.append(outbox_event)

    await db.flush()
    if auto_commit and outbox_events:
        await db.commit()
    return outbox_events


async def replace_tag_facet_across_active_builds_in_tx(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    old_facet: str,
    new_facet: str,
    clock: Clock = default_clock,
    auto_commit: bool = False,
) -> list[KbOutboxEvent]:
    """在单次短事务内将目标知识库全部活跃构建中的单个旧标签分面替换为新分面并登记 UPDATE_TAGS Outbox。"""
    return await replace_tag_facets_across_active_builds_in_tx(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        replacements=((old_facet, new_facet),),
        clock=clock,
        auto_commit=auto_commit,
    )


async def register_backfill_published_build_in_tx(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    doc_version: int,
    generation: int,
    release_code: str,
    raw_object_key: str,
    docpack_object_key: str | None,
    chunk_count: int,
    manifest_json: dict[str, Any] | None = None,
    build_uid: str | None = None,
    clock: Clock = default_clock,
) -> KbDocBuild:
    """在 publication 域内登记跨代际回填已核验的 PUBLISHED 构建记录（run_uid 置空避免占旧运行记录）。"""
    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())
    build = KbDocBuild(
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=doc_uid,
        doc_version=int(doc_version),
        generation=int(generation),
        build_uid=build_uid or generate_uuid7(),
        run_uid=None,
        run_epoch=1,
        release_code=release_code,
        build_status=BuildStatus.PUBLISHED.value,
        raw_object_key=raw_object_key,
        docpack_object_key=docpack_object_key,
        chunk_count=int(chunk_count),
        manifest_json=dict(manifest_json or {}),
        create_time=now,
        update_time=now,
        create_timestamp=now_ts,
        update_timestamp=now_ts,
        is_deleted=0,
        status=1,
    )
    db.add(build)
    await db.flush()
    return build


async def upsert_active_pointer_for_generation_in_tx(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    generation: int,
    active_build_uid: str,
    active_doc_version: int,
    release_code: str,
    clock: Clock = default_clock,
) -> tuple[KbActivePointer, str | None]:
    """在 publication 域内原子写入或更新指定代际的文档生效指针，返回 (指针, 被替换的旧 build_uid)。"""
    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())
    existing = (
        await db.execute(
            select(KbActivePointer).where(
                KbActivePointer.tenant_id == tenant_id,
                KbActivePointer.kb_id == kb_id,
                KbActivePointer.doc_uid == doc_uid,
                KbActivePointer.generation == int(generation),
            ),
        )
    ).scalar_one_or_none()
    if existing is None:
        pointer = KbActivePointer(
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=doc_uid,
            generation=int(generation),
            active_build_uid=active_build_uid,
            active_doc_version=int(active_doc_version),
            expected_doc_version=int(active_doc_version),
            release_code=release_code,
            published_at=now,
            revision=1,
            create_time=now,
            update_time=now,
            create_timestamp=now_ts,
            update_timestamp=now_ts,
            is_deleted=0,
            status=1,
        )
        db.add(pointer)
        await db.flush()
        return pointer, None

    previous_build_uid = str(existing.active_build_uid) if existing.active_build_uid != active_build_uid else None
    existing.active_build_uid = active_build_uid
    existing.active_doc_version = int(active_doc_version)
    existing.expected_doc_version = int(active_doc_version)
    existing.release_code = release_code
    existing.published_at = now
    existing.revision = int(existing.revision) + 1
    existing.update_time = now
    existing.update_timestamp = now_ts
    if previous_build_uid is not None:
        await db.execute(
            update(KbDocBuild)
            .where(
                KbDocBuild.tenant_id == tenant_id,
                KbDocBuild.kb_id == kb_id,
                KbDocBuild.build_uid == previous_build_uid,
                KbDocBuild.build_status == BuildStatus.PUBLISHED.value,
            )
            .values(
                build_status=BuildStatus.RETIRED.value,
                update_time=now,
                update_timestamp=now_ts,
            ),
        )
    await db.flush()
    return existing, previous_build_uid


async def delete_active_pointer_for_generation_in_tx(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    generation: int,
    clock: Clock = default_clock,
) -> str | None:
    """在 publication 域内删除指定代际的已删除/废止文档生效指针，返回被回收的旧 build_uid。"""
    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())
    existing = (
        await db.execute(
            select(KbActivePointer).where(
                KbActivePointer.tenant_id == tenant_id,
                KbActivePointer.kb_id == kb_id,
                KbActivePointer.doc_uid == doc_uid,
                KbActivePointer.generation == int(generation),
            ),
        )
    ).scalar_one_or_none()
    if existing is None:
        return None
    old_build_uid = str(existing.active_build_uid)
    await db.execute(
        delete(KbActivePointer).where(
            KbActivePointer.tenant_id == tenant_id,
            KbActivePointer.kb_id == kb_id,
            KbActivePointer.doc_uid == doc_uid,
            KbActivePointer.generation == int(generation),
        ),
    )
    await db.execute(
        update(KbDocBuild)
        .where(
            KbDocBuild.tenant_id == tenant_id,
            KbDocBuild.kb_id == kb_id,
            KbDocBuild.build_uid == old_build_uid,
            KbDocBuild.build_status == BuildStatus.PUBLISHED.value,
        )
        .values(
            build_status=BuildStatus.RETIRED.value,
            update_time=now,
            update_timestamp=now_ts,
        ),
    )
    await db.flush()
    return old_build_uid


async def persist_backfill_artifacts_in_tx(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    doc_version: int,
    source_build_uid: str,
    target_build_uid: str,
    chunk_count: int = 0,
    clock: Clock = default_clock,
) -> dict[str, int]:
    """在双代际回填短事务内克隆 KbDocTree 与 KbTableMeta（冷切块直接复用不可变 RustFS DocPack）。"""
    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())

    # 1. 克隆来源构建的 KbDocTree 至目标构建
    tree_copied = 0
    src_tree = (
        await db.execute(
            select(KbDocTree).where(
                KbDocTree.tenant_id == tenant_id,
                KbDocTree.kb_id == kb_id,
                KbDocTree.doc_uid == doc_uid,
                KbDocTree.build_uid == source_build_uid,
            ),
        )
    ).scalar_one_or_none()
    if src_tree is not None:
        await db.execute(
            delete(KbDocTree).where(
                KbDocTree.doc_uid == doc_uid,
                KbDocTree.doc_version == int(doc_version),
                KbDocTree.build_uid == target_build_uid,
            ),
        )
        db.add(
            KbDocTree(
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_uid,
                doc_version=int(doc_version),
                build_uid=target_build_uid,
                tree_json=dict(src_tree.tree_json or {}),
                total_tokens=int(src_tree.total_tokens or 0),
                warnings_json=list(src_tree.warnings_json or []),
                create_time=now,
                update_time=now,
                create_timestamp=now_ts,
                update_timestamp=now_ts,
                is_deleted=0,
                status=1,
            ),
        )
        tree_copied = 1

    # 3. 克隆来源构建的 KbTableMeta（复用不可变 parquet_object_key，生成目标构建独立 table_uid）
    src_tables = list(
        (
            await db.execute(
                select(KbTableMeta)
                .where(
                    KbTableMeta.tenant_id == tenant_id,
                    KbTableMeta.kb_id == kb_id,
                    KbTableMeta.doc_uid == doc_uid,
                    KbTableMeta.build_uid == source_build_uid,
                )
                .order_by(KbTableMeta.id.asc()),
            )
        )
        .scalars()
        .all(),
    )
    tables_copied = 0
    if src_tables:
        await db.execute(
            delete(KbTableMeta).where(
                KbTableMeta.tenant_id == tenant_id,
                KbTableMeta.kb_id == kb_id,
                KbTableMeta.doc_uid == doc_uid,
                KbTableMeta.build_uid == target_build_uid,
            ),
        )
        for src_tbl in src_tables:
            new_table_uid = deterministic_uuid5(
                "table_backfill",
                tenant_id,
                kb_id,
                doc_uid,
                target_build_uid,
                str(src_tbl.table_uid),
            )
            db.add(
                KbTableMeta(
                    table_uid=new_table_uid,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=doc_uid,
                    doc_version=int(doc_version),
                    build_uid=target_build_uid,
                    table_title=str(src_tbl.table_title),
                    kv_context_json=dict(src_tbl.kv_context_json or {}),
                    schema_json=dict(src_tbl.schema_json or {}),
                    row_count=int(src_tbl.row_count or 0),
                    parquet_object_key=str(src_tbl.parquet_object_key),
                    create_time=now,
                    update_time=now,
                    create_timestamp=now_ts,
                    update_timestamp=now_ts,
                    is_deleted=0,
                    status=1,
                ),
            )
            tables_copied += 1

    await db.flush()
    return {
        "chunks_persisted": int(chunk_count),
        "tree_copied": tree_copied,
        "tables_copied": tables_copied,
    }


__all__ = [
    "ClaimedDispatchEvent",
    "advance_outbox_target_delivery",
    "allocate_staging_build",
    "claim_pending_ingest_outbox_unified",
    "count_build_chunk_evidences",
    "count_generation_chunk_evidences",
    "delete_active_pointer_for_generation_in_tx",
    "delete_build_chunk_evidences_in_tx",
    "delete_generation_chunk_evidences_in_tx",
    "discard_unreleased_build",
    "enqueue_outbox_event_in_tx",
    "mark_build_indexing",
    "notify_ingest_slot_freed_in_tx",
    "persist_backfill_artifacts_in_tx",
    "promote_inflight_ingest_dispatch_in_tx",
    "prune_page_chunk_evidences_in_tx",
    "register_backfill_published_build_in_tx",
    "reopen_dead_outbox_target_in_tx",
    "replace_tag_facet_across_active_builds_in_tx",
    "replace_tag_facets_across_active_builds_in_tx",
    "revoke_active_pointers_for_document",
    "settle_ingest_dispatch_claims_batch",
    "stage_build_artifacts_in_tx",
    "update_build_chunk_evidence_tags_in_tx",
    "update_build_metadata_in_tx",
    "upsert_active_pointer_for_generation_in_tx",
    "upsert_build_chunk_evidences_in_tx",
    "verify_ingest_dispatch_admission_in_tx",
]
