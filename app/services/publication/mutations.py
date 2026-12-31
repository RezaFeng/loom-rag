# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 19:22:00
# @Author  : yangyuexiong
# @File    : mutations.py
"""构建与发布域原子单域写原语（publication 域独占写 kb_doc_builds、kb_active_pointers 与 kb_outbox_events）。"""

import json
import re
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, cast
from zoneinfo import ZoneInfo

from sqlalchemy import (
    Boolean,
    DateTime,
    Integer,
    String,
    Text,
    and_,
    case,
    column,
    delete,
    func,
    insert,
    literal,
    or_,
    select,
    text,
    union_all,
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
from app.utils.evidence_text import encode_evidence_raw_text
from app.utils.uuid_tools import deterministic_uuid5, generate_uuid7

_CLAUSE_ARTICLE_RE = re.compile(r"第\s*(\d+(?:\.\d+)*)\s*条")
_CLAUSE_SECTION_RE = re.compile(r"(?:^|>\s*|第\s*)(\d+\.\d+(?:\.\d+)*)")
_EVIDENCE_INSERT_BATCH_SIZE = 1000
_MAX_BIND_PARAMS_PER_STATEMENT = 32000
_SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")
_EXEC_LEASE_PREFIX = "ex:"


def _new_side_task_exec_token() -> str:
    """生成严格符合 VARCHAR(36) 宽度（35 字符）且保留完整 128-bit UUID7 熵的一次性执行凭证。"""
    return f"{_EXEC_LEASE_PREFIX}{generate_uuid7().replace('-', '')}"


def _shanghai_naive_to_epoch(dt: datetime) -> float:
    """将无时区上海本地时间转为真实 Unix UTC 秒，避免 TZ=UTC 容器中偏移 +8 小时。"""
    if dt.tzinfo is None:
        return dt.replace(tzinfo=_SHANGHAI_TZ).timestamp()
    return dt.timestamp()


def _epoch_to_shanghai_naive(epoch_seconds: float) -> datetime:
    """将真实 Unix UTC 秒转为无时区上海本地时间。"""
    return datetime.fromtimestamp(float(epoch_seconds), tz=_SHANGHAI_TZ).replace(tzinfo=None)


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


_INTERNAL_CONTROL_OUTBOX_TYPES: tuple[str, ...] = (
    OutboxEventType.DISPATCH_INGEST.value,
    OutboxEventType.SIDE_TASK_LEASE.value,
)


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
    now_ts = int(_shanghai_naive_to_epoch(now))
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


async def get_ingest_slot_occupancy(
    db: AsyncSession,
    *,
    clock: Clock = default_clock,
) -> tuple[int, int]:
    """以单条 SQL 语句快照统计当前活跃槽位 `(active_p1, active_p2)`（入库 RUNNING/已派发 QUEUED + 活跃回填 + 旁路任务租约）。"""
    now = normalize_clock_time(clock())
    now_epoch = _shanghai_naive_to_epoch(now)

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
    dispatched_queued = (
        select(KbOutboxEvent.id)
        .where(
            KbOutboxEvent.dispatch_run_uid == KbIngestRun.run_uid,
            KbOutboxEvent.event_type == OutboxEventType.DISPATCH_INGEST.value,
            latest,
            or_(
                KbOutboxEvent.target_status == OutboxTargetStatus.DELIVERED.value,
                and_(
                    KbOutboxEvent.target_status == OutboxTargetStatus.IN_FLIGHT.value,
                    KbOutboxEvent.locked_until.is_not(None),
                    KbOutboxEvent.locked_until > now,
                ),
            ),
        )
        .exists()
    )
    run_slots = select(
        KbIngestRun.priority.label("priority"),
        literal(1).label("slot_unit"),
    ).where(
        KbIngestRun.is_deleted == 0,
        or_(
            and_(
                KbIngestRun.run_status == IngestRunStatus.RUNNING.value,
                KbIngestRun.lease_expires_at.is_not(None),
                KbIngestRun.lease_expires_at > now,
            ),
            and_(
                KbIngestRun.run_status == IngestRunStatus.QUEUED.value,
                dispatched_queued,
            ),
        ),
    )

    bf_state = KbBinding.backfill_watermark_json
    backfill_slots = select(
        literal(QoSPriority.P2_BULK.value).label("priority"),
        literal(1).label("slot_unit"),
    ).where(
        KbBinding.is_deleted == 0,
        KbBinding.backfill_generation.is_not(None),
        or_(
            and_(
                bf_state["status"].as_string() == "running",
                func.coalesce(bf_state["lease_until"].as_float(), 0.0) > now_epoch,
            ),
            func.coalesce(bf_state["dispatch_until"].as_float(), 0.0) > now_epoch,
        ),
    )

    side_lease_slots = select(
        literal(QoSPriority.P2_BULK.value).label("priority"),
        literal(1).label("slot_unit"),
    ).where(
        KbOutboxEvent.event_type == OutboxEventType.SIDE_TASK_LEASE.value,
        KbOutboxEvent.dedup_key.like("side_lease:%"),
        KbOutboxEvent.target_status == OutboxTargetStatus.IN_FLIGHT.value,
        KbOutboxEvent.locked_until.is_not(None),
        KbOutboxEvent.locked_until > now,
    )

    combined = union_all(run_slots, backfill_slots, side_lease_slots).subquery("active_ingest_slots")
    rows = (
        await db.execute(
            select(combined.c.priority, func.count()).group_by(combined.c.priority),
        )
    ).all()

    counts: dict[str, int] = {
        QoSPriority.P1_FASTTRACK.value: 0,
        QoSPriority.P2_BULK.value: 0,
    }
    for priority_val, cnt in rows:
        key = str(priority_val or "")
        if key in counts:
            counts[key] += int(cnt or 0)
    return counts[QoSPriority.P1_FASTTRACK.value], counts[QoSPriority.P2_BULK.value]


async def is_urgent_orphan_gc_pending(db: AsyncSession) -> bool:
    """检查是否存在退让满上限、获准借槽的待补发孤儿清理任务（仅此时要求入库/回填让渡 1 槽）。"""
    payload = await db.scalar(
        select(KbOutboxEvent.payload_json)
        .where(
            KbOutboxEvent.event_type == OutboxEventType.SIDE_TASK_LEASE.value,
            KbOutboxEvent.dedup_key == "side_lease:orphan_gc",
            KbOutboxEvent.target_status == OutboxTargetStatus.PENDING.value,
        )
        .limit(1),
    )
    return isinstance(payload, Mapping) and bool(payload.get("allow_p1_borrow"))


async def try_acquire_side_task_lease(
    db: AsyncSession,
    *,
    lease_key: str,
    task_name: str,
    payload: dict[str, Any],
    total_slots: int = 4,
    reserved_p1_slots: int = 1,
    lease_seconds: int = 120,
    allow_p1_slot_when_deferred: bool = False,
    enqueue_if_busy: bool = False,
    tenant_id: str = "_system",
    kb_id: str = "_scheduler",
    doc_uid: str = "00000000-0000-0000-0000-000000000000",
    build_uid: str | None = None,
    clock: Clock = default_clock,
) -> tuple[str | None, int, int]:
    """在全局单锁 `(1802, 1)` 下为旁路后台任务预留槽位，始终严守 N1+N2<=C 硬容量不变量。"""
    if str(lease_key or "").strip() == "side_lease:orphan_gc":
        raise ValueError("孤儿清理必须走单事务周期认领 claim_orphan_gc_periodic_dispatch_in_pg")
    is_pg = await _is_postgresql(db)
    if is_pg:
        await db.execute(text("SELECT pg_advisory_xact_lock(1802, 1)"))

    now = normalize_clock_time(clock())
    now_ts = int(_shanghai_naive_to_epoch(now))
    effective_total = max(1, int(total_slots))
    effective_reserved_p1 = min(max(0, int(reserved_p1_slots)), max(0, effective_total - 1))
    max_p2_slots = effective_total - effective_reserved_p1

    active_p1, active_p2 = await get_ingest_slot_occupancy(db, clock=clock)
    under_total_cap = (active_p1 + active_p2) < effective_total
    has_slot = under_total_cap and (allow_p1_slot_when_deferred or (active_p2 < max_p2_slots))

    row_stmt = select(KbOutboxEvent).where(KbOutboxEvent.dedup_key == lease_key)
    if is_pg:
        row_stmt = row_stmt.with_for_update()
    existing = (await db.execute(row_stmt)).scalar_one_or_none()

    if (
        existing is not None
        and existing.target_status == OutboxTargetStatus.IN_FLIGHT.value
        and existing.locked_until is not None
        and normalize_clock_time(existing.locked_until) > now
    ):
        await db.commit()
        return None, active_p1, active_p2

    stored_payload = {"task": task_name, **payload}
    if not has_slot:
        if enqueue_if_busy:
            if existing is None:
                db.add(
                    KbOutboxEvent(
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        doc_uid=doc_uid,
                        doc_version=1,
                        build_uid=build_uid,
                        dispatch_run_uid=None,
                        dispatch_token=None,
                        dedup_key=lease_key,
                        event_type=OutboxEventType.SIDE_TASK_LEASE.value,
                        payload_json=stored_payload,
                        target_mask=0,
                        done_mask=0,
                        target_status=OutboxTargetStatus.PENDING.value,
                        locked_until=None,
                        next_retry_at=None,
                        retry_count=0,
                        create_time=now,
                        update_time=now,
                        create_timestamp=now_ts,
                        update_timestamp=now_ts,
                        is_deleted=0,
                        status=1,
                    ),
                )
            elif existing.target_status != OutboxTargetStatus.DELIVERED.value or allow_p1_slot_when_deferred:
                existing.target_status = OutboxTargetStatus.PENDING.value
                existing.locked_until = None
                existing.payload_json = stored_payload
                existing.update_time = now
                existing.update_timestamp = now_ts
        await db.commit()
        return None, active_p1, active_p2

    token = generate_uuid7()
    lease_until = now + timedelta(seconds=max(5, int(lease_seconds)))
    if existing is None:
        db.add(
            KbOutboxEvent(
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_uid,
                doc_version=1,
                build_uid=build_uid,
                dispatch_run_uid=None,
                dispatch_token=token,
                dedup_key=lease_key,
                event_type=OutboxEventType.SIDE_TASK_LEASE.value,
                payload_json=stored_payload,
                target_mask=0,
                done_mask=0,
                target_status=OutboxTargetStatus.IN_FLIGHT.value,
                locked_until=lease_until,
                next_retry_at=None,
                retry_count=0,
                create_time=now,
                update_time=now,
                create_timestamp=now_ts,
                update_timestamp=now_ts,
                is_deleted=0,
                status=1,
            ),
        )
    else:
        existing.target_status = OutboxTargetStatus.IN_FLIGHT.value
        existing.dispatch_token = token
        existing.locked_until = lease_until
        existing.retry_count = 0
        existing.payload_json = stored_payload
        existing.update_time = now
        existing.update_timestamp = now_ts
    await db.commit()
    return token, active_p1, active_p2 + 1


async def claim_side_task_execution_lease(
    db: AsyncSession,
    *,
    lease_key: str,
    dispatch_token: str,
    expected_task_name: str,
    expected_identity: Mapping[str, str] | None = None,
    lease_seconds: float = 120.0,
    clock: Clock = default_clock,
) -> str | None:
    """在全局单锁 `(1802, 1)` 内校验任务/对象归属并将派发凭证一次性兑换为 35 字符独占执行凭证 `ex:<32hex>`。"""
    cleaned_key = str(lease_key or "").strip()
    cleaned_token = str(dispatch_token or "").strip()
    cleaned_task = str(expected_task_name or "").strip()
    if not cleaned_key or not cleaned_token or not cleaned_task:
        raise ValueError("claim_side_task_execution_lease 必须提供非空 lease_key、dispatch_token 与 expected_task_name")
    if cleaned_token.startswith(_EXEC_LEASE_PREFIX):
        return None
    if cleaned_key == "side_lease:orphan_gc" and cleaned_task != "loom_rag.reconcile_orphan_objects":
        return None
    if cleaned_key.startswith("side_lease:lexicon:"):
        if cleaned_task != "loom_rag.lexicon.extract_document_candidates":
            return None
        if expected_identity and "build_uid" in expected_identity and cleaned_key != f"side_lease:lexicon:{expected_identity['build_uid']}":
            return None

    is_pg = await _is_postgresql(db)
    if is_pg:
        await db.execute(text("SELECT pg_advisory_xact_lock(1802, 1)"))

    row_stmt = (
        select(KbOutboxEvent)
        .where(
            KbOutboxEvent.event_type == OutboxEventType.SIDE_TASK_LEASE.value,
            KbOutboxEvent.dedup_key == cleaned_key,
            KbOutboxEvent.target_status == OutboxTargetStatus.IN_FLIGHT.value,
            KbOutboxEvent.dispatch_token == cleaned_token,
        )
        .limit(1)
    )
    if is_pg:
        row_stmt = row_stmt.with_for_update()
    row = (await db.execute(row_stmt)).scalar_one_or_none()

    now = normalize_clock_time(clock())
    now_ts = int(_shanghai_naive_to_epoch(now))
    if row is None or row.locked_until is None or normalize_clock_time(row.locked_until) <= now:
        await db.commit()
        return None

    stored_payload = dict(row.payload_json or {})
    if str(stored_payload.get("task") or "").strip() != cleaned_task:
        await db.commit()
        return None
    if expected_identity:
        for field_name, expected_val in expected_identity.items():
            if str(stored_payload.get(field_name) or "") != str(expected_val):
                await db.commit()
                return None

    exec_token = _new_side_task_exec_token()
    row.dispatch_token = exec_token
    row.locked_until = now + timedelta(seconds=max(0.2, float(lease_seconds)))
    row.update_time = now
    row.update_timestamp = now_ts
    await db.commit()
    return exec_token


async def renew_side_task_execution_lease(
    db: AsyncSession,
    *,
    lease_key: str,
    exec_token: str,
    lease_seconds: float = 120.0,
    clock: Clock = default_clock,
) -> bool:
    """在全局单锁 `(1802, 1)` 内按锁后实时时间续租独占执行凭证 `ex:<32hex>`。"""
    cleaned_key = str(lease_key or "").strip()
    cleaned_token = str(exec_token or "").strip()
    if not cleaned_key or not cleaned_token.startswith(_EXEC_LEASE_PREFIX):
        return False

    is_pg = await _is_postgresql(db)
    if is_pg:
        await db.execute(text("SELECT pg_advisory_xact_lock(1802, 1)"))

    now = normalize_clock_time(clock())
    now_ts = int(_shanghai_naive_to_epoch(now))
    next_until = now + timedelta(seconds=max(0.2, float(lease_seconds)))
    result = cast(
        CursorResult[Any],
        await db.execute(
            update(KbOutboxEvent)
            .where(
                KbOutboxEvent.event_type == OutboxEventType.SIDE_TASK_LEASE.value,
                KbOutboxEvent.dedup_key == cleaned_key,
                KbOutboxEvent.target_status == OutboxTargetStatus.IN_FLIGHT.value,
                KbOutboxEvent.dispatch_token == cleaned_token,
                KbOutboxEvent.locked_until.is_not(None),
                KbOutboxEvent.locked_until > now,
            )
            .values(
                locked_until=next_until,
                update_time=now,
                update_timestamp=now_ts,
            )
            .execution_options(synchronize_session=False),
        ),
    )
    await db.commit()
    return (result.rowcount or 0) == 1


async def claim_pending_side_task_leases(
    db: AsyncSession,
    *,
    total_slots: int = 4,
    reserved_p1_slots: int = 1,
    lease_seconds: int = 120,
    batch_size: int = 16,
    max_retries: int = 5,
    max_orphan_defer_seconds: float = 300.0,
    clock: Clock = default_clock,
) -> list[dict[str, Any]]:
    """在全局单锁 `(1802, 1)` 下按空闲共享 P2 槽位认领延迟排队或崩溃过期的词库旁路任务（孤儿清理仅在退让满上限后可借空闲 P1 槽）。"""
    is_pg = await _is_postgresql(db)
    if is_pg:
        await db.execute(text("SELECT pg_advisory_xact_lock(1802, 1)"))

    now = normalize_clock_time(clock())
    now_epoch_val = float(_shanghai_naive_to_epoch(now))
    now_ts = int(now_epoch_val)
    effective_total = max(1, int(total_slots))
    effective_reserved_p1 = min(max(0, int(reserved_p1_slots)), max(0, effective_total - 1))
    max_p2_slots = effective_total - effective_reserved_p1

    active_p1, active_p2 = await get_ingest_slot_occupancy(db, clock=clock)
    free_total = max(0, effective_total - (active_p1 + active_p2))
    free_p2 = max(0, max_p2_slots - active_p2)
    max_items = max(1, int(batch_size))
    if free_total <= 0:
        await db.commit()
        return []

    claimed_items: list[dict[str, Any]] = []

    # 1. 优先恢复/补发已退让排队或崩溃过期的 side_lease:orphan_gc（未满退让上限时严守共享 P2 预算，绝不提前借 P1 保留槽）
    orphan_stmt = (
        select(KbOutboxEvent)
        .where(
            KbOutboxEvent.event_type == OutboxEventType.SIDE_TASK_LEASE.value,
            KbOutboxEvent.dedup_key == "side_lease:orphan_gc",
            KbOutboxEvent.retry_count < max_retries,
            or_(
                and_(
                    KbOutboxEvent.target_status.in_((OutboxTargetStatus.PENDING.value, OutboxTargetStatus.RETRY_WAIT.value)),
                    or_(KbOutboxEvent.next_retry_at.is_(None), KbOutboxEvent.next_retry_at <= now),
                ),
                and_(
                    KbOutboxEvent.target_status == OutboxTargetStatus.IN_FLIGHT.value,
                    or_(KbOutboxEvent.locked_until.is_(None), KbOutboxEvent.locked_until <= now),
                ),
            ),
        )
        .limit(1)
    )
    if is_pg:
        orphan_stmt = orphan_stmt.with_for_update(skip_locked=True)
    orphan_row = (await db.execute(orphan_stmt)).scalar_one_or_none()
    if orphan_row is not None and free_total > 0:
        orphan_payload = dict(orphan_row.payload_json or {})
        raw_cycle_started = orphan_payload.get("cycle_started_epoch")
        waited_s = (now_epoch_val - float(raw_cycle_started)) if isinstance(raw_cycle_started, (int, float)) else 0.0
        can_borrow_p1 = bool(orphan_payload.get("allow_p1_borrow")) or (waited_s >= max(0.0, float(max_orphan_defer_seconds)))
        if can_borrow_p1 or free_p2 > 0:
            if orphan_row.target_status == OutboxTargetStatus.IN_FLIGHT.value:
                next_retry = int(orphan_row.retry_count or 0) + 1
                orphan_row.retry_count = next_retry
                if next_retry >= max_retries:
                    orphan_row.target_status = OutboxTargetStatus.DEAD.value
                    orphan_row.locked_until = None
                    orphan_row.update_time = now
                    orphan_row.update_timestamp = now_ts
                    orphan_row = None
            if orphan_row is not None:
                token = generate_uuid7()
                orphan_row.target_status = OutboxTargetStatus.IN_FLIGHT.value
                orphan_row.dispatch_token = token
                orphan_row.locked_until = now + timedelta(seconds=300)
                orphan_row.next_retry_at = None
                orphan_row.update_time = now
                orphan_row.update_timestamp = now_ts
                claimed_items.append(
                    {
                        "lease_key": str(orphan_row.dedup_key),
                        "dispatch_token": token,
                        "payload": dict(orphan_row.payload_json or {}),
                    },
                )
                free_total -= 1
                free_p2 = max(0, free_p2 - 1)

    # 2. 按剩余共享 P2 预算认领延迟排队或崩溃过期的词库旁路任务
    claim_limit = min(max_items - len(claimed_items), free_total, free_p2)
    if claim_limit <= 0:
        await db.commit()
        return claimed_items

    stmt = (
        select(KbOutboxEvent)
        .where(
            KbOutboxEvent.event_type == OutboxEventType.SIDE_TASK_LEASE.value,
            KbOutboxEvent.dedup_key.like("side_lease:lexicon:%"),
            KbOutboxEvent.retry_count < max_retries,
            or_(
                and_(
                    KbOutboxEvent.target_status.in_((OutboxTargetStatus.PENDING.value, OutboxTargetStatus.RETRY_WAIT.value)),
                    or_(KbOutboxEvent.next_retry_at.is_(None), KbOutboxEvent.next_retry_at <= now),
                ),
                and_(
                    KbOutboxEvent.target_status == OutboxTargetStatus.IN_FLIGHT.value,
                    or_(KbOutboxEvent.locked_until.is_(None), KbOutboxEvent.locked_until <= now),
                ),
            ),
        )
        .order_by(KbOutboxEvent.id.asc())
        .limit(claim_limit)
    )
    if is_pg:
        stmt = stmt.with_for_update(skip_locked=True)

    lease_until = now + timedelta(seconds=max(5, int(lease_seconds)))
    for row in (await db.execute(stmt)).scalars().all():
        if row.target_status == OutboxTargetStatus.IN_FLIGHT.value:
            next_retry = int(row.retry_count or 0) + 1
            row.retry_count = next_retry
            if next_retry >= max_retries:
                row.target_status = OutboxTargetStatus.DEAD.value
                row.locked_until = None
                row.update_time = now
                row.update_timestamp = now_ts
                continue
        token = generate_uuid7()
        row.target_status = OutboxTargetStatus.IN_FLIGHT.value
        row.dispatch_token = token
        row.locked_until = lease_until
        row.next_retry_at = None
        row.update_time = now
        row.update_timestamp = now_ts
        claimed_items.append(
            {
                "lease_key": str(row.dedup_key),
                "dispatch_token": token,
                "payload": dict(row.payload_json or {}),
            },
        )
    await db.commit()
    return claimed_items


async def _complete_periodic_cycle_in_tx(
    db: AsyncSession,
    *,
    cadence_key: str,
    cycle_id: str,
    interval_seconds: float,
    now: datetime,
    now_ts: int,
    is_pg: bool,
) -> None:
    """在已持 `(1802, 2)` 锁的事务内按 cycle_id 幂等封闭对应周期冷却期，防止恢复补投后重复触发。"""
    dedup_key = f"periodic_cadence:{cadence_key}"
    row_stmt = select(KbOutboxEvent).where(KbOutboxEvent.dedup_key == dedup_key)
    if is_pg:
        row_stmt = row_stmt.with_for_update()
    row = (await db.execute(row_stmt)).scalar_one_or_none()
    next_due = now + timedelta(seconds=max(1.0, float(interval_seconds)))

    if row is None:
        db.add(
            KbOutboxEvent(
                tenant_id="_system",
                kb_id="_scheduler",
                doc_uid="00000000-0000-0000-0000-000000000000",
                doc_version=1,
                build_uid=None,
                dispatch_run_uid=None,
                dispatch_token=cycle_id,
                dedup_key=dedup_key,
                event_type=OutboxEventType.SIDE_TASK_LEASE.value,
                payload_json={"cadence_key": cadence_key, "phase": "committed", "committed_cycle_id": cycle_id},
                target_mask=0,
                done_mask=0,
                target_status=OutboxTargetStatus.DELIVERED.value,
                locked_until=None,
                next_retry_at=next_due,
                retry_count=0,
                create_time=now,
                update_time=now,
                create_timestamp=now_ts,
                update_timestamp=now_ts,
                is_deleted=0,
                status=1,
            ),
        )
        return

    existing_payload = dict(row.payload_json or {})
    if existing_payload.get("committed_cycle_id") == cycle_id:
        return
    if row.next_retry_at is not None and normalize_clock_time(row.next_retry_at) > now:
        return
    row.dispatch_token = cycle_id
    row.target_status = OutboxTargetStatus.DELIVERED.value
    row.locked_until = None
    row.next_retry_at = next_due
    row.payload_json = {"cadence_key": cadence_key, "phase": "committed", "committed_cycle_id": cycle_id}
    row.update_time = now
    row.update_timestamp = now_ts


async def complete_recovered_periodic_cycle_in_pg(
    db: AsyncSession,
    *,
    cadence_key: str,
    cycle_id: str,
    interval_seconds: float,
    clock: Clock = default_clock,
) -> None:
    """旁路恢复补投成功后在 `(1802, 2)` 下幂等封闭对应周期冷却期。"""
    is_pg = await _is_postgresql(db)
    if is_pg:
        await db.execute(text("SELECT pg_advisory_xact_lock(1802, 2)"))
    now = normalize_clock_time(clock())
    now_ts = int(_shanghai_naive_to_epoch(now))
    await _complete_periodic_cycle_in_tx(
        db,
        cadence_key=cadence_key,
        cycle_id=cycle_id,
        interval_seconds=interval_seconds,
        now=now,
        now_ts=now_ts,
        is_pg=is_pg,
    )
    await db.commit()


async def release_side_task_lease(
    db: AsyncSession,
    *,
    lease_key: str,
    dispatch_token: str,
    completed: bool = True,
    requeue: bool = False,
    max_retries: int = 5,
    clock: Clock = default_clock,
) -> bool:
    """在全局单锁内按锁后实时时间、持有者凭证、IN_FLIGHT 与有效租约严格结算旁路任务。"""
    cleaned_token = str(dispatch_token or "").strip()
    if not cleaned_token:
        raise ValueError("release_side_task_lease 必须提供非空 dispatch_token")
    if completed and not cleaned_token.startswith(_EXEC_LEASE_PREFIX):
        return False

    is_pg = await _is_postgresql(db)
    if is_pg:
        await db.execute(text("SELECT pg_advisory_xact_lock(1802, 1)"))
        if completed and lease_key == "side_lease:orphan_gc":
            await db.execute(text("SELECT pg_advisory_xact_lock(1802, 2)"))

    now = normalize_clock_time(clock())
    now_ts = int(_shanghai_naive_to_epoch(now))

    orphan_payload: dict[str, Any] | None = None
    if completed and lease_key == "side_lease:orphan_gc":
        row_payload = (
            await db.execute(
                select(KbOutboxEvent.payload_json).where(
                    KbOutboxEvent.event_type == OutboxEventType.SIDE_TASK_LEASE.value,
                    KbOutboxEvent.dedup_key == lease_key,
                    KbOutboxEvent.dispatch_token == cleaned_token,
                    KbOutboxEvent.target_status == OutboxTargetStatus.IN_FLIGHT.value,
                    KbOutboxEvent.locked_until.is_not(None),
                    KbOutboxEvent.locked_until > now,
                ),
            )
        ).scalar_one_or_none()
        if isinstance(row_payload, dict):
            orphan_payload = dict(row_payload)

    if completed:
        update_stmt = (
            update(KbOutboxEvent)
            .where(
                KbOutboxEvent.event_type == OutboxEventType.SIDE_TASK_LEASE.value,
                KbOutboxEvent.dedup_key == lease_key,
                KbOutboxEvent.dispatch_token == cleaned_token,
                KbOutboxEvent.target_status == OutboxTargetStatus.IN_FLIGHT.value,
                KbOutboxEvent.locked_until.is_not(None),
                KbOutboxEvent.locked_until > now,
            )
            .values(
                target_status=OutboxTargetStatus.DELIVERED.value,
                locked_until=None,
                update_time=now,
                update_timestamp=now_ts,
            )
            .execution_options(synchronize_session=False)
        )
    else:
        next_retries = KbOutboxEvent.retry_count + 1
        fallback_status = OutboxTargetStatus.PENDING.value if requeue else OutboxTargetStatus.RETRY_WAIT.value
        update_stmt = (
            update(KbOutboxEvent)
            .where(
                KbOutboxEvent.event_type == OutboxEventType.SIDE_TASK_LEASE.value,
                KbOutboxEvent.dedup_key == lease_key,
                KbOutboxEvent.dispatch_token == cleaned_token,
                KbOutboxEvent.target_status == OutboxTargetStatus.IN_FLIGHT.value,
                KbOutboxEvent.locked_until.is_not(None),
                KbOutboxEvent.locked_until > now,
            )
            .values(
                retry_count=next_retries,
                target_status=case(
                    (next_retries >= max_retries, OutboxTargetStatus.DEAD.value),
                    else_=fallback_status,
                ),
                locked_until=None,
                next_retry_at=None if requeue else now + timedelta(seconds=5),
                update_time=now,
                update_timestamp=now_ts,
            )
            .execution_options(synchronize_session=False)
        )

    result = cast(CursorResult[Any], await db.execute(update_stmt))
    updated = (result.rowcount or 0) == 1
    if updated:
        if completed and orphan_payload is not None:
            cadence_key = str(orphan_payload.get("cadence_key") or "").strip()
            cycle_id = str(orphan_payload.get("cycle_id") or "").strip()
            raw_interval = orphan_payload.get("interval_seconds")
            if cadence_key and cycle_id and isinstance(raw_interval, (int, float)) and float(raw_interval) > 0:
                await _complete_periodic_cycle_in_tx(
                    db,
                    cadence_key=cadence_key,
                    cycle_id=cycle_id,
                    interval_seconds=float(raw_interval),
                    now=now,
                    now_ts=now_ts,
                    is_pg=is_pg,
                )
        await notify_ingest_slot_freed_in_tx(db, lease_key)
    await db.commit()
    return updated


async def rollback_unsent_side_task_leases_batch(
    db: AsyncSession,
    *,
    items: Sequence[tuple[str, str]],
    clock: Clock = default_clock,
) -> int:
    """在单事务内原子回退未发送的旁路认领项至 PENDING，绝不消耗 retry_count，且不触碰已兑换 ex: 的活跃任务。"""
    clean_items = [
        (str(k).strip(), str(t).strip()) for k, t in items if str(k).strip() and str(t).strip() and not str(t).strip().startswith(_EXEC_LEASE_PREFIX)
    ]
    if not clean_items:
        return 0

    is_pg = await _is_postgresql(db)
    if is_pg:
        await db.execute(text("SELECT pg_advisory_xact_lock(1802, 1)"))

    now = normalize_clock_time(clock())
    now_ts = int(_shanghai_naive_to_epoch(now))
    restored = 0
    for lease_key, dispatch_token in clean_items:
        result = cast(
            CursorResult[Any],
            await db.execute(
                update(KbOutboxEvent)
                .where(
                    KbOutboxEvent.event_type == OutboxEventType.SIDE_TASK_LEASE.value,
                    KbOutboxEvent.dedup_key == lease_key,
                    KbOutboxEvent.dispatch_token == dispatch_token,
                    KbOutboxEvent.target_status == OutboxTargetStatus.IN_FLIGHT.value,
                )
                .values(
                    target_status=OutboxTargetStatus.PENDING.value,
                    dispatch_token=None,
                    locked_until=None,
                    next_retry_at=None,
                    update_time=now,
                    update_timestamp=now_ts,
                )
                .execution_options(synchronize_session=False),
            ),
        )
        restored += int(result.rowcount or 0)

    if restored > 0:
        await notify_ingest_slot_freed_in_tx(db, "side_lease:batch_rollback")
    await db.commit()
    return restored


async def rollback_orphan_gc_periodic_dispatch_in_pg(
    db: AsyncSession,
    *,
    slot_token: str,
    cadence_token: str,
    is_cancel: bool = False,
    max_retries: int = 5,
    clock: Clock = default_clock,
) -> None:
    """在单事务（按固定锁序 1802,1 -> 1802,2）原子回滚孤儿清理槽位租约与周期发送租约。"""
    is_pg = await _is_postgresql(db)
    if is_pg:
        await db.execute(text("SELECT pg_advisory_xact_lock(1802, 1)"))
        await db.execute(text("SELECT pg_advisory_xact_lock(1802, 2)"))

    now = normalize_clock_time(clock())
    now_ts = int(_shanghai_naive_to_epoch(now))
    cleaned_slot = str(slot_token or "").strip()
    cleaned_cadence = str(cadence_token or "").strip()

    if cleaned_slot and not cleaned_slot.startswith(_EXEC_LEASE_PREFIX):
        if is_cancel:
            slot_stmt = (
                update(KbOutboxEvent)
                .where(
                    KbOutboxEvent.event_type == OutboxEventType.SIDE_TASK_LEASE.value,
                    KbOutboxEvent.dedup_key == "side_lease:orphan_gc",
                    KbOutboxEvent.dispatch_token == cleaned_slot,
                    KbOutboxEvent.target_status == OutboxTargetStatus.IN_FLIGHT.value,
                )
                .values(
                    target_status=OutboxTargetStatus.PENDING.value,
                    dispatch_token=None,
                    locked_until=None,
                    next_retry_at=None,
                    update_time=now,
                    update_timestamp=now_ts,
                )
                .execution_options(synchronize_session=False)
            )
        else:
            next_retries = KbOutboxEvent.retry_count + 1
            slot_stmt = (
                update(KbOutboxEvent)
                .where(
                    KbOutboxEvent.event_type == OutboxEventType.SIDE_TASK_LEASE.value,
                    KbOutboxEvent.dedup_key == "side_lease:orphan_gc",
                    KbOutboxEvent.dispatch_token == cleaned_slot,
                    KbOutboxEvent.target_status == OutboxTargetStatus.IN_FLIGHT.value,
                )
                .values(
                    retry_count=next_retries,
                    target_status=case(
                        (next_retries >= max_retries, OutboxTargetStatus.DEAD.value),
                        else_=OutboxTargetStatus.RETRY_WAIT.value,
                    ),
                    dispatch_token=None,
                    locked_until=None,
                    next_retry_at=now + timedelta(seconds=5),
                    update_time=now,
                    update_timestamp=now_ts,
                )
                .execution_options(synchronize_session=False)
            )
        slot_res = cast(CursorResult[Any], await db.execute(slot_stmt))
        if (slot_res.rowcount or 0) == 1:
            await notify_ingest_slot_freed_in_tx(db, "side_lease:orphan_gc")

    if cleaned_cadence:
        cadence_stmt = select(KbOutboxEvent).where(
            KbOutboxEvent.dedup_key == "periodic_cadence:reconcile-orphan-objects-3600s",
            KbOutboxEvent.dispatch_token == cleaned_cadence,
            KbOutboxEvent.target_status == OutboxTargetStatus.IN_FLIGHT.value,
        )
        if is_pg:
            cadence_stmt = cadence_stmt.with_for_update()
        cadence_row = (await db.execute(cadence_stmt)).scalar_one_or_none()
        if cadence_row is not None:
            existing_payload = dict(cadence_row.payload_json or {})
            next_payload: dict[str, Any] = {"cadence_key": "reconcile-orphan-objects-3600s", "phase": "released"}
            if "due_since_epoch" in existing_payload:
                next_payload["due_since_epoch"] = existing_payload["due_since_epoch"]
            cadence_row.target_status = OutboxTargetStatus.PENDING.value
            cadence_row.locked_until = None
            cadence_row.payload_json = next_payload
            cadence_row.update_time = now
            cadence_row.update_timestamp = now_ts

    await db.commit()


async def record_periodic_defer_since_in_pg(
    db: AsyncSession,
    *,
    cadence_key: str,
    now_epoch: float | None = None,
    clock: Clock = default_clock,
) -> float:
    """在 PG 持久记录周期任务因池满首次退让时间戳（跨重启与多副本共享），返回最早退让纪元秒。"""
    is_pg = await _is_postgresql(db)
    if is_pg:
        await db.execute(text("SELECT pg_advisory_xact_lock(1802, 2)"))

    now = normalize_clock_time(clock()) if now_epoch is None else _epoch_to_shanghai_naive(now_epoch)
    current_epoch = _shanghai_naive_to_epoch(now)
    now_ts = int(current_epoch)
    dedup_key = f"periodic_cadence:{cadence_key}"

    row_stmt = select(KbOutboxEvent).where(KbOutboxEvent.dedup_key == dedup_key)
    if is_pg:
        row_stmt = row_stmt.with_for_update()
    row = (await db.execute(row_stmt)).scalar_one_or_none()
    if row is None:
        db.add(
            KbOutboxEvent(
                tenant_id="_system",
                kb_id="_scheduler",
                doc_uid="00000000-0000-0000-0000-000000000000",
                doc_version=1,
                build_uid=None,
                dispatch_run_uid=None,
                dispatch_token=None,
                dedup_key=dedup_key,
                event_type=OutboxEventType.SIDE_TASK_LEASE.value,
                payload_json={"cadence_key": cadence_key, "phase": "deferred", "due_since_epoch": current_epoch},
                target_mask=0,
                done_mask=0,
                target_status=OutboxTargetStatus.PENDING.value,
                locked_until=None,
                next_retry_at=None,
                retry_count=0,
                create_time=now,
                update_time=now,
                create_timestamp=now_ts,
                update_timestamp=now_ts,
                is_deleted=0,
                status=1,
            ),
        )
        await db.commit()
        return current_epoch

    payload = dict(row.payload_json or {})
    raw_since = payload.get("due_since_epoch")
    if isinstance(raw_since, (int, float)) and float(raw_since) > 0:
        await db.commit()
        return float(raw_since)

    payload["due_since_epoch"] = current_epoch
    row.payload_json = payload
    row.update_time = now
    row.update_timestamp = now_ts
    await db.commit()
    return current_epoch


async def _has_inflight_or_retrying_orphan_gc_lease(db: AsyncSession) -> bool:
    """检查是否存在仍在执行或待恢复重投的 side_lease:orphan_gc，防止周期调度器重复开启同一周期。"""
    return (
        await db.scalar(
            select(KbOutboxEvent.id)
            .where(
                KbOutboxEvent.event_type == OutboxEventType.SIDE_TASK_LEASE.value,
                KbOutboxEvent.dedup_key == "side_lease:orphan_gc",
                KbOutboxEvent.target_status.in_(
                    (
                        OutboxTargetStatus.IN_FLIGHT.value,
                        OutboxTargetStatus.RETRY_WAIT.value,
                    ),
                ),
            )
            .limit(1),
        )
        is not None
    )


async def claim_periodic_cadence_in_tx(
    db: AsyncSession,
    *,
    cadence_key: str,
    send_lease_seconds: float,
    now_epoch: float | None = None,
    clock: Clock = default_clock,
) -> str | None:
    """在调用方事务内（获取 `(1802, 2)` 锁后）认领 PG 周期短租约（不提交，供单事务融合槽位预留使用）。"""
    is_pg = await _is_postgresql(db)
    if is_pg:
        await db.execute(text("SELECT pg_advisory_xact_lock(1802, 2)"))

    dedup_key = f"periodic_cadence:{cadence_key}"
    row_stmt = select(KbOutboxEvent).where(KbOutboxEvent.dedup_key == dedup_key)
    if is_pg:
        row_stmt = row_stmt.with_for_update()
    row = (await db.execute(row_stmt)).scalar_one_or_none()

    now = normalize_clock_time(clock()) if now_epoch is None else _epoch_to_shanghai_naive(now_epoch)
    now_ts = int(_shanghai_naive_to_epoch(now))

    if cadence_key == "reconcile-orphan-objects-3600s" and await _has_inflight_or_retrying_orphan_gc_lease(db):
        return None

    if row is not None:
        if row.locked_until is not None and normalize_clock_time(row.locked_until) > now:
            return None
        if row.next_retry_at is not None and normalize_clock_time(row.next_retry_at) > now:
            return None

    token = generate_uuid7()
    lease_until = now + timedelta(seconds=max(1.0, float(send_lease_seconds)))
    if row is None:
        db.add(
            KbOutboxEvent(
                tenant_id="_system",
                kb_id="_scheduler",
                doc_uid="00000000-0000-0000-0000-000000000000",
                doc_version=1,
                build_uid=None,
                dispatch_run_uid=None,
                dispatch_token=token,
                dedup_key=dedup_key,
                event_type=OutboxEventType.SIDE_TASK_LEASE.value,
                payload_json={"cadence_key": cadence_key, "phase": "inflight", "cycle_id": token},
                target_mask=0,
                done_mask=0,
                target_status=OutboxTargetStatus.IN_FLIGHT.value,
                locked_until=lease_until,
                next_retry_at=None,
                retry_count=0,
                create_time=now,
                update_time=now,
                create_timestamp=now_ts,
                update_timestamp=now_ts,
                is_deleted=0,
                status=1,
            ),
        )
    else:
        existing_payload = dict(row.payload_json or {})
        next_payload: dict[str, Any] = {"cadence_key": cadence_key, "phase": "inflight", "cycle_id": token}
        if "due_since_epoch" in existing_payload:
            next_payload["due_since_epoch"] = existing_payload["due_since_epoch"]
        row.dispatch_token = token
        row.target_status = OutboxTargetStatus.IN_FLIGHT.value
        row.locked_until = lease_until
        row.payload_json = next_payload
        row.update_time = now
        row.update_timestamp = now_ts
    return token


async def claim_orphan_gc_periodic_dispatch_in_pg(
    db: AsyncSession,
    *,
    task_name: str,
    queue_name: str,
    interval_seconds: float,
    send_lease_seconds: float,
    total_slots: int = 4,
    reserved_p1_slots: int = 1,
    lease_seconds: int = 300,
    allow_p1_slot_when_deferred: bool = False,
    now_epoch: float | None = None,
    clock: Clock = default_clock,
) -> tuple[str | None, str | None, int, int, str]:
    """在单事务（固定锁序 1802,1 -> 1802,2）内原子完成孤儿清理周期短租约与槽位预留，彻底消除两步跨事务窗口。"""
    is_pg = await _is_postgresql(db)
    if is_pg:
        await db.execute(text("SELECT pg_advisory_xact_lock(1802, 1)"))
        await db.execute(text("SELECT pg_advisory_xact_lock(1802, 2)"))

    now = normalize_clock_time(clock()) if now_epoch is None else _epoch_to_shanghai_naive(now_epoch)
    current_epoch = float(_shanghai_naive_to_epoch(now))
    now_ts = int(current_epoch)

    effective_total = max(1, int(total_slots))
    effective_reserved_p1 = min(max(0, int(reserved_p1_slots)), max(0, effective_total - 1))
    max_p2_slots = effective_total - effective_reserved_p1

    active_p1, active_p2 = await get_ingest_slot_occupancy(db, clock=lambda: now)

    cadence_key = "reconcile-orphan-objects-3600s"
    if not await is_periodic_cadence_due_in_pg(db, cadence_key=cadence_key, now_epoch=current_epoch, clock=lambda: now):
        await db.commit()
        return None, None, active_p1, active_p2, "cooldown"

    row_stmt = select(KbOutboxEvent).where(KbOutboxEvent.dedup_key == "side_lease:orphan_gc")
    if is_pg:
        row_stmt = row_stmt.with_for_update()
    existing = (await db.execute(row_stmt)).scalar_one_or_none()
    if (
        existing is not None
        and existing.target_status == OutboxTargetStatus.IN_FLIGHT.value
        and existing.locked_until is not None
        and normalize_clock_time(existing.locked_until) > now
    ):
        await db.commit()
        return None, None, active_p1, active_p2, "cooldown"

    under_total_cap = (active_p1 + active_p2) < effective_total
    has_slot = under_total_cap and (allow_p1_slot_when_deferred or (active_p2 < max_p2_slots))

    if not has_slot:
        if allow_p1_slot_when_deferred:
            existing_payload = dict(existing.payload_json or {}) if existing is not None else {}
            urgent_cycle_id = (
                str(existing_payload.get("cycle_id") or "").strip()
                if existing is not None and existing.target_status == OutboxTargetStatus.PENDING.value and existing_payload.get("allow_p1_borrow")
                else generate_uuid7()
            )
            pending_payload: dict[str, Any] = {
                "task": task_name,
                "queue": queue_name,
                "cadence_key": cadence_key,
                "cycle_id": urgent_cycle_id,
                "interval_seconds": float(interval_seconds),
                "allow_p1_borrow": True,
                "cycle_started_epoch": current_epoch,
            }
            if existing is None:
                db.add(
                    KbOutboxEvent(
                        tenant_id="_system",
                        kb_id="_scheduler",
                        doc_uid="00000000-0000-0000-0000-000000000000",
                        doc_version=1,
                        build_uid=None,
                        dispatch_run_uid=None,
                        dispatch_token=None,
                        dedup_key="side_lease:orphan_gc",
                        event_type=OutboxEventType.SIDE_TASK_LEASE.value,
                        payload_json=pending_payload,
                        target_mask=0,
                        done_mask=0,
                        target_status=OutboxTargetStatus.PENDING.value,
                        locked_until=None,
                        next_retry_at=None,
                        retry_count=0,
                        create_time=now,
                        update_time=now,
                        create_timestamp=now_ts,
                        update_timestamp=now_ts,
                        is_deleted=0,
                        status=1,
                    ),
                )
            else:
                existing.target_status = OutboxTargetStatus.PENDING.value
                existing.dispatch_token = None
                existing.locked_until = None
                existing.next_retry_at = None
                existing.payload_json = pending_payload
                existing.update_time = now
                existing.update_timestamp = now_ts
        await db.commit()
        return None, None, active_p1, active_p2, "deferred_pool_busy"

    cadence_token = await claim_periodic_cadence_in_tx(
        db,
        cadence_key=cadence_key,
        send_lease_seconds=send_lease_seconds,
        now_epoch=current_epoch,
        clock=lambda: now,
    )
    if cadence_token is None:
        await db.commit()
        return None, None, active_p1, active_p2, "cooldown"

    slot_token = generate_uuid7()
    lease_until = now + timedelta(seconds=max(5, int(lease_seconds)))
    stored_payload: dict[str, Any] = {
        "task": task_name,
        "queue": queue_name,
        "cadence_key": cadence_key,
        "cycle_id": cadence_token,
        "interval_seconds": float(interval_seconds),
        "allow_p1_borrow": bool(allow_p1_slot_when_deferred),
        "cycle_started_epoch": current_epoch,
    }
    if existing is None:
        db.add(
            KbOutboxEvent(
                tenant_id="_system",
                kb_id="_scheduler",
                doc_uid="00000000-0000-0000-0000-000000000000",
                doc_version=1,
                build_uid=None,
                dispatch_run_uid=None,
                dispatch_token=slot_token,
                dedup_key="side_lease:orphan_gc",
                event_type=OutboxEventType.SIDE_TASK_LEASE.value,
                payload_json=stored_payload,
                target_mask=0,
                done_mask=0,
                target_status=OutboxTargetStatus.IN_FLIGHT.value,
                locked_until=lease_until,
                next_retry_at=None,
                retry_count=0,
                create_time=now,
                update_time=now,
                create_timestamp=now_ts,
                update_timestamp=now_ts,
                is_deleted=0,
                status=1,
            ),
        )
    else:
        existing.target_status = OutboxTargetStatus.IN_FLIGHT.value
        existing.dispatch_token = slot_token
        existing.locked_until = lease_until
        existing.next_retry_at = None
        existing.retry_count = 0
        existing.payload_json = stored_payload
        existing.update_time = now
        existing.update_timestamp = now_ts
    await db.commit()
    return cadence_token, slot_token, active_p1, active_p2 + 1, "claimed"


async def commit_periodic_cadence_in_pg(
    db: AsyncSession,
    *,
    cadence_key: str,
    token: str,
    interval_seconds: float,
    now_epoch: float | None = None,
    clock: Clock = default_clock,
) -> bool:
    """周期任务发送成功后在 PG 提交完整周期冷却时间（锁后取时 + 阶段/持有者/未过期三重围栏）。"""
    is_pg = await _is_postgresql(db)
    if is_pg:
        await db.execute(text("SELECT pg_advisory_xact_lock(1802, 2)"))

    now = normalize_clock_time(clock()) if now_epoch is None else _epoch_to_shanghai_naive(now_epoch)
    now_ts = int(_shanghai_naive_to_epoch(now))
    dedup_key = f"periodic_cadence:{cadence_key}"
    next_due = now + timedelta(seconds=max(1.0, float(interval_seconds)))

    result = cast(
        CursorResult[Any],
        await db.execute(
            update(KbOutboxEvent)
            .where(
                KbOutboxEvent.dedup_key == dedup_key,
                KbOutboxEvent.dispatch_token == token,
                KbOutboxEvent.target_status == OutboxTargetStatus.IN_FLIGHT.value,
                KbOutboxEvent.locked_until.is_not(None),
                KbOutboxEvent.locked_until > now,
            )
            .values(
                target_status=OutboxTargetStatus.DELIVERED.value,
                locked_until=None,
                next_retry_at=next_due,
                payload_json={"cadence_key": cadence_key, "phase": "committed", "committed_cycle_id": token},
                update_time=now,
                update_timestamp=now_ts,
            )
            .execution_options(synchronize_session=False),
        ),
    )
    await db.commit()
    return (result.rowcount or 0) == 1


async def release_periodic_cadence_in_tx(
    db: AsyncSession,
    *,
    cadence_key: str,
    token: str,
    now_epoch: float | None = None,
    clock: Clock = default_clock,
) -> bool:
    """在调用方事务内（获取 `(1802, 2)` 锁后）按 token 与 IN_FLIGHT 阶段撤销 PG 发送短租约（不提交，供单事务跨表回滚复用）。"""
    is_pg = await _is_postgresql(db)
    if is_pg:
        await db.execute(text("SELECT pg_advisory_xact_lock(1802, 2)"))

    dedup_key = f"periodic_cadence:{cadence_key}"
    row_stmt = select(KbOutboxEvent).where(
        KbOutboxEvent.dedup_key == dedup_key,
        KbOutboxEvent.dispatch_token == token,
        KbOutboxEvent.target_status == OutboxTargetStatus.IN_FLIGHT.value,
    )
    if is_pg:
        row_stmt = row_stmt.with_for_update()
    row = (await db.execute(row_stmt)).scalar_one_or_none()
    now = normalize_clock_time(clock()) if now_epoch is None else _epoch_to_shanghai_naive(now_epoch)
    now_ts = int(_shanghai_naive_to_epoch(now))
    if row is None:
        return False

    existing_payload = dict(row.payload_json or {})
    next_payload: dict[str, Any] = {"cadence_key": cadence_key, "phase": "released"}
    if "due_since_epoch" in existing_payload:
        next_payload["due_since_epoch"] = existing_payload["due_since_epoch"]
    row.target_status = OutboxTargetStatus.PENDING.value
    row.locked_until = None
    row.payload_json = next_payload
    row.update_time = now
    row.update_timestamp = now_ts
    return True


async def is_periodic_cadence_due_in_pg(
    db: AsyncSession,
    *,
    cadence_key: str,
    now_epoch: float | None = None,
    clock: Clock = default_clock,
) -> bool:
    """只读检查 PG 周期调度记录是否已过冷却期且无未完成的同周期恢复任务。"""
    if cadence_key == "reconcile-orphan-objects-3600s" and await _has_inflight_or_retrying_orphan_gc_lease(db):
        return False
    now = normalize_clock_time(clock()) if now_epoch is None else _epoch_to_shanghai_naive(now_epoch)
    row = (
        await db.execute(
            select(KbOutboxEvent.locked_until, KbOutboxEvent.next_retry_at).where(
                KbOutboxEvent.dedup_key == f"periodic_cadence:{cadence_key}",
            ),
        )
    ).first()
    if row is None:
        return True
    locked_until, next_retry_at = row
    if locked_until is not None and normalize_clock_time(locked_until) > now:
        return False
    return not (next_retry_at is not None and normalize_clock_time(next_retry_at) > now)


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
) -> tuple[list[ClaimedDispatchEvent], int, int]:
    """在全局单锁下按 Guard-Channel 预留（N1+N2<=C, N2<=C-R）与 P2 老化防饥饿统一认领待派发入库事件。"""
    if min(batch_size, total_slots, lease_seconds, max_retries) < 1:
        raise ValueError("总槽位、批次、租约和重试上限必须大于等于 1")
    if reserved_p1_slots < 0 or p2_starvation_age_seconds < 0:
        raise ValueError("P1 预留槽位与防饥饿阈值不得为负数")

    is_pg = await _is_postgresql(db)
    if is_pg:
        # PR33: 全局统一执行池单锁，杜绝 P1/P2 并发派发各自看到同一空闲槽位导致超发。
        await db.execute(text("SELECT pg_advisory_xact_lock(1802, 1)"))

    now = normalize_clock_time(clock())
    effective_total = max(1, int(total_slots))
    effective_reserved_p1 = min(max(0, int(reserved_p1_slots)), max(0, effective_total - 1))
    max_p2_slots = effective_total - effective_reserved_p1

    active_p1, active_p2 = await get_ingest_slot_occupancy(db, clock=clock)
    free_total = max(0, effective_total - (active_p1 + active_p2))
    free_p2 = max(0, max_p2_slots - active_p2) if allow_bulk else 0
    if free_total > 0 and await is_urgent_orphan_gc_pending(db):
        # 孤儿清理已超最大退让上限，让渡下一个刚释放的空闲槽给孤儿清理，绝不超发突破 N1+N2<=C。
        free_total = max(0, free_total - 1)
        free_p2 = max(0, free_p2 - 1)
    if free_total <= 0:
        await db.commit()
        return [], active_p1, active_p2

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

    claimed: list[ClaimedDispatchEvent] = []
    claimed_ids: set[int] = set()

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
        where_clauses: list[Any] = [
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
            where_clauses.append(KbOutboxEvent.id.notin_(sorted(claimed_ids)))
        if aged_before is not None:
            where_clauses.append(KbOutboxEvent.create_time <= aged_before)

        candidates = (
            select(
                KbOutboxEvent.id,
                KbIngestRun.generation,
                func.row_number().over(partition_by=KbOutboxEvent.tenant_id, order_by=KbOutboxEvent.id).label("tenant_rank"),
                recent.c.last_dispatch,
            )
            .join(KbIngestRun, KbIngestRun.run_uid == KbOutboxEvent.dispatch_run_uid)
            .outerjoin(recent, KbOutboxEvent.tenant_id == recent.c.tenant_id)
            .where(*where_clauses)
        )
        if priority == QoSPriority.P2_BULK:
            candidates = candidates.where(
                ~select(KbQosPolicy.id)
                .where(
                    KbQosPolicy.tenant_id == KbIngestRun.tenant_id,
                    KbQosPolicy.policy_scope == "default",
                    KbQosPolicy.pause_bulk.is_(True),
                )
                .exists()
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
            row.update_timestamp = int(now.timestamp())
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
                )
            )
        if batch_claimed:
            await db.flush()
        return batch_claimed

    # 1. P2 防饥饿老化保底：存在空闲共享槽（free_p2 > 0）且有等待超阈值的 P2 事件时，先放行 1 条共享槽位（绝不侵占 R 保留槽；阈值=0 表示立即公平轮转 1 槽）。
    if allow_bulk and free_total > 0 and free_p2 > 0:
        aged_cutoff = now - timedelta(seconds=int(p2_starvation_age_seconds))
        aged_p2 = await _claim_for_priority(QoSPriority.P2_BULK, 1, aged_before=aged_cutoff)
        if aged_p2:
            claimed.extend(aged_p2)
            active_p2 += len(aged_p2)
            free_total -= len(aged_p2)
            free_p2 -= len(aged_p2)

    # 2. P1 优先认领：可突破共享池突发至总容量 C（100% 利用率）。
    p1_limit = min(batch_size - len(claimed), free_total)
    if p1_limit > 0:
        p1_rows = await _claim_for_priority(QoSPriority.P1_FASTTRACK, p1_limit)
        if p1_rows:
            claimed.extend(p1_rows)
            active_p1 += len(p1_rows)
            free_total -= len(p1_rows)

    # 3. P2 填充剩余共享槽位：严格遵守 N2 <= C - R，永不侵占 P1 保留槽。
    p2_limit = min(batch_size - len(claimed), free_total, free_p2)
    if p2_limit > 0:
        p2_rows = await _claim_for_priority(QoSPriority.P2_BULK, p2_limit)
        if p2_rows:
            claimed.extend(p2_rows)
            active_p2 += len(p2_rows)

    await db.commit()
    return claimed, active_p1, active_p2


async def verify_ingest_dispatch_admission_in_tx(
    db: AsyncSession,
    *,
    run_uid: str,
    expected_dispatch_token: str,
    is_pg: bool,
    clock: Clock = default_clock,
) -> tuple[bool, bool, datetime]:
    """在 publication 域行锁后按实时时钟校验最新 DISPATCH_INGEST 派发凭证；过期 IN_FLIGHT 回退 PENDING 并通知重排。"""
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
    now = normalize_clock_time(clock())
    now_ts = int(_shanghai_naive_to_epoch(now))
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
    now_ts = int(now.timestamp())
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


async def settle_ingest_dispatch_claim(
    db: AsyncSession,
    *,
    event: ClaimedDispatchEvent,
    error_message: str | None = None,
    retry_delay_seconds: int = 5,
    max_retries: int = 5,
    clock: Clock = default_clock,
) -> bool:
    """仅当前、未过期的派发凭证能提交成功或失败回执。"""
    now = normalize_clock_time(clock())
    valid_at = func.clock_timestamp() if clock is default_clock and await _is_postgresql(db) else now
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
                KbOutboxEvent.locked_until > valid_at,
            )
            .values(
                target_status=target.value,
                done_mask=KbOutboxEvent.target_mask if target is OutboxTargetStatus.DELIVERED else KbOutboxEvent.done_mask,
                retry_count=failures,
                next_retry_at=now + timedelta(seconds=max(1, retry_delay_seconds)) if target is OutboxTargetStatus.RETRY_WAIT else None,
                locked_until=None,
                last_error=error_message[:1000] if error_message is not None else KbOutboxEvent.last_error,
                update_time=now,
                update_timestamp=int(now.timestamp()),
            )
            .execution_options(synchronize_session=False),
        ),
    )
    updated = result.rowcount == 1
    if updated and error_message is not None:
        await notify_ingest_slot_freed_in_tx(db, event.run_uid)
    await db.commit()
    return updated


async def settle_ingest_dispatch_claims_batch(
    db: AsyncSession,
    *,
    settlements: Sequence[tuple[ClaimedDispatchEvent, str | None]],
    retry_delay_seconds: int = 5,
    max_retries: int = 5,
    clock: Clock = default_clock,
) -> set[int]:
    """单事务批量提交派发回执（按 event_id + dispatch_token + locked_until 围栏保护，PG 走单条 VALUES UPDATE）。"""
    if not settlements:
        return set()

    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())
    is_pg = _session_dialect_name(db) == "postgresql"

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
            column("next_retry_at", DateTime(timezone=True)),
            column("last_error", Text),
            column("is_delivered", Boolean),
            name="v",
        ).data(rows)
        valid_at = func.clock_timestamp() if clock is default_clock else now
        stmt = (
            update(KbOutboxEvent)
            .where(
                KbOutboxEvent.id == val_table.c.event_id,
                KbOutboxEvent.event_type == OutboxEventType.DISPATCH_INGEST.value,
                KbOutboxEvent.target_status == OutboxTargetStatus.IN_FLIGHT.value,
                KbOutboxEvent.dispatch_token == val_table.c.dispatch_token,
                KbOutboxEvent.locked_until > valid_at,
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
    "claim_orphan_gc_periodic_dispatch_in_pg",
    "claim_pending_ingest_outbox_unified",
    "claim_pending_side_task_leases",
    "claim_periodic_cadence_in_tx",
    "claim_side_task_execution_lease",
    "commit_periodic_cadence_in_pg",
    "complete_recovered_periodic_cycle_in_pg",
    "count_build_chunk_evidences",
    "count_generation_chunk_evidences",
    "delete_active_pointer_for_generation_in_tx",
    "delete_build_chunk_evidences_in_tx",
    "delete_generation_chunk_evidences_in_tx",
    "discard_unreleased_build",
    "enqueue_outbox_event_in_tx",
    "get_ingest_slot_occupancy",
    "is_periodic_cadence_due_in_pg",
    "is_urgent_orphan_gc_pending",
    "mark_build_indexing",
    "notify_ingest_slot_freed_in_tx",
    "persist_backfill_artifacts_in_tx",
    "promote_inflight_ingest_dispatch_in_tx",
    "prune_page_chunk_evidences_in_tx",
    "record_periodic_defer_since_in_pg",
    "register_backfill_published_build_in_tx",
    "release_periodic_cadence_in_tx",
    "release_side_task_lease",
    "renew_side_task_execution_lease",
    "reopen_dead_outbox_target_in_tx",
    "replace_tag_facet_across_active_builds_in_tx",
    "replace_tag_facets_across_active_builds_in_tx",
    "revoke_active_pointers_for_document",
    "rollback_orphan_gc_periodic_dispatch_in_pg",
    "rollback_unsent_side_task_leases_batch",
    "settle_ingest_dispatch_claim",
    "settle_ingest_dispatch_claims_batch",
    "stage_build_artifacts_in_tx",
    "try_acquire_side_task_lease",
    "update_build_chunk_evidence_tags_in_tx",
    "update_build_metadata_in_tx",
    "upsert_active_pointer_for_generation_in_tx",
    "upsert_build_chunk_evidences_in_tx",
    "verify_ingest_dispatch_admission_in_tx",
]
