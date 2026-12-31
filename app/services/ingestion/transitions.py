# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 19:35:00
# @Author  : yangyuexiong
# @File    : transitions.py
"""入库任务域核心状态转换命令、受控时钟租约围栏、失联回收与只读视图派生。"""

import asyncio
import contextlib
from dataclasses import dataclass
from datetime import date, timedelta
from typing import Any, cast

from loguru import logger
from sqlalchemy import and_, case, func, literal, literal_column, or_, select, text, update
from sqlalchemy import cast as sa_cast
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.engine import CursorResult
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_config
from app.core.domain_contracts import (
    derive_legacy_document_ingest_status,
    evaluate_due_retry_enqueue_contract,
    evaluate_reclaim_attempt_contract,
)
from app.core.enums import (
    DocumentLifecycleStatus,
    IngestRunStatus,
    OutboxEventType,
    QoSPriority,
    TransitionConflictKind,
)
from app.core.transitions import (
    Clock,
    TransitionConflictError,
    TransitionResult,
    default_clock,
    normalize_clock_time,
)
from app.db import redis_client as db_redis
from app.models.document import (
    KbActivePointer,
    KbDocBuild,
    KbDocument,
    KbIngestRun,
    KbIngestSubmission,
)
from app.models.release import KbBinding
from app.services.access.service import record_audit_log
from app.services.documents.mutations import (
    evaluate_supersession_and_lineage,
    register_source_version,
)
from app.services.ingestion.admission import (
    is_postgresql_session,
    read_pg_clock_after_lock,
    shanghai_naive_to_epoch,
)
from app.services.publication.mutations import (
    allocate_staging_build,
    discard_unreleased_build,
    enqueue_outbox_event_in_tx,
    notify_ingest_slot_freed_in_tx,
    promote_inflight_ingest_dispatch_in_tx,
    verify_ingest_dispatch_admission_in_tx,
)
from app.utils.uuid_tools import generate_uuid7

_NON_TERMINAL_RUN_STATUSES: tuple[str, ...] = (
    IngestRunStatus.QUEUED.value,
    IngestRunStatus.RUNNING.value,
    IngestRunStatus.RETRY_WAIT.value,
)
_MANUAL_RETRYABLE_STATUSES: frozenset[str] = frozenset(
    {
        IngestRunStatus.FAILED.value,
        IngestRunStatus.POISONED.value,
        IngestRunStatus.CANCELLED.value,
    },
)
INGEST_DONE_CHANNEL_PREFIX = "ingest:done:"


async def publish_ingest_run_terminal_notification(
    run_uid: str,
    run_status: str,
    *,
    redis_client: Any | None = None,
) -> bool:
    """在终态事务提交后尽力发布 Redis `ingest:done:{run_uid}` 通知，唤醒同步等待中的提交请求。"""
    client = redis_client
    if client is None:
        cfg = get_config()
        if not getattr(cfg, "REDIS_ENABLED", False):
            return False
        client = db_redis.redis_pool
        if client is None:
            try:
                client = await db_redis.get_redis_pool()
            except Exception as exc:  # noqa: BLE001
                logger.debug(f"跳过入库终态 Redis 通知（连接池不可用）: run_uid={run_uid}, err={exc}")
                return False
    channel = f"{INGEST_DONE_CHANNEL_PREFIX}{run_uid}"
    try:
        await client.publish(channel, str(run_status))
        return True
    except Exception as exc:  # noqa: BLE001
        logger.debug(f"发布入库终态 Redis 通知失败（已忽略）: channel={channel}, err={exc}")
        return False


_SQLITE_ACCEPT_LOCK = asyncio.Lock()


async def _is_postgresql(db: AsyncSession) -> bool:
    """判断当前会话底层方言是否为 PostgreSQL。"""
    connection = await db.connection()
    return connection.dialect.name == "postgresql"


@dataclass(frozen=True, slots=True)
class AcceptSubmissionResult:
    """受理入库提交命令返回结果。"""

    doc_uid: str
    doc_version: int
    run_uid: str
    submission_key: str
    run_status: str
    build_uid: str | None
    idempotent_replay: bool


@dataclass(frozen=True, slots=True)
class ClaimRunResult:
    """Worker 认领任务命令返回结果。"""

    run_uid: str
    doc_uid: str
    doc_version: int
    generation: int
    run_epoch: int
    build_uid: str
    worker_owner: str
    priority: QoSPriority
    lease_expires_at: str


@dataclass(frozen=True, slots=True)
class ReclaimAttemptResult:
    """失联过期租约回收命令返回结果。"""

    run_uid: str
    previous_status: str
    next_status: str
    crash_count: int
    discarded_build_uid: str
    next_retry_at: str | None


@dataclass(frozen=True, slots=True)
class EnqueueRetryResult:
    """退避到期重入队命令返回结果。"""

    run_uid: str
    run_status: str
    outbox_dedup_key: str
    outbox_created: bool


def derive_document_ingest_status(run: KbIngestRun | None, *, active_version: int = 0) -> str:
    """由最新任务运行态、独立质量结果与生效版本号委托契约派生兼容读模型 ingest_status（严禁反写状态）。"""
    return derive_legacy_document_ingest_status(
        latest_run_status=str(run.run_status) if run is not None else None,
        latest_run_outcome=str(run.outcome) if run is not None and run.outcome is not None else None,
        active_version=active_version,
    ).value


def _is_run_retryable(run: KbIngestRun) -> bool:
    """根据当前任务状态与退避策略判断是否允许重试。"""
    return str(run.run_status) in {
        IngestRunStatus.FAILED.value,
        IngestRunStatus.POISONED.value,
        IngestRunStatus.CANCELLED.value,
        IngestRunStatus.RETRY_WAIT.value,
    }


async def accept_submission(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    submission_key: str,
    request_digest: str,
    title: str,
    mime_type: str,
    raw_sha256: str,
    raw_object_key: str,
    release_code: str,
    generation: int = 1,
    plan_digest: str = "",
    byte_size: int = 0,
    batch_uid: str | None = None,
    intent: str = "upload",
    client_doc_id: str | None = None,
    doc_uid: str | None = None,
    expected_version: int | None = None,
    forbid_existing: bool = False,
    require_existing: bool = False,
    directory_uid: str | None = None,
    std_series_key: str | None = None,
    std_year: int | None = None,
    effective_date: date | None = None,
    caller_tags: list[str] | None = None,
    directory_snapshot: dict[str, Any] | None = None,
    source_meta: dict[str, Any] | None = None,
    checkpoint_json: dict[str, Any] | None = None,
    actor: str = "system",
    trace_id: str | None = None,
    clock: Clock = default_clock,
    auto_commit: bool = True,
) -> TransitionResult[AcceptSubmissionResult]:
    """受理入库提交：校验幂等键与摘要，同事务登记源版本、QUEUED 任务（空 build_uid）、派发事件与审计。"""
    cleaned_key = submission_key.strip()
    cleaned_digest = request_digest.strip()
    if not cleaned_key or not cleaned_digest:
        raise TransitionConflictError(
            detail="受理入库提交必须提供非空 submission_key 与 request_digest",
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            status_code=400,
            custom_code=40030,
            error_code="SUBMISSION_KEY_REQUIRED",
            stage="accept_submission",
            retryable=False,
            trace_id=trace_id,
        )

    bind = db.get_bind()
    is_pg = bind.dialect.name == "postgresql"
    sqlite_guard: Any = contextlib.nullcontext() if is_pg else _SQLITE_ACCEPT_LOCK
    async with sqlite_guard:
        return await _accept_submission_inner(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            cleaned_key=cleaned_key,
            cleaned_digest=cleaned_digest,
            title=title,
            mime_type=mime_type,
            raw_sha256=raw_sha256,
            raw_object_key=raw_object_key,
            release_code=release_code,
            generation=generation,
            plan_digest=plan_digest,
            byte_size=byte_size,
            batch_uid=batch_uid,
            intent=intent,
            client_doc_id=client_doc_id,
            doc_uid=doc_uid,
            expected_version=expected_version,
            forbid_existing=forbid_existing,
            require_existing=require_existing,
            directory_uid=directory_uid,
            std_series_key=std_series_key,
            std_year=std_year,
            effective_date=effective_date,
            caller_tags=caller_tags,
            directory_snapshot=directory_snapshot,
            source_meta=source_meta,
            checkpoint_json=checkpoint_json,
            actor=actor,
            trace_id=trace_id,
            clock=clock,
            auto_commit=auto_commit,
        )


async def _accept_submission_inner(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    cleaned_key: str,
    cleaned_digest: str,
    title: str,
    mime_type: str,
    raw_sha256: str,
    raw_object_key: str,
    release_code: str,
    generation: int,
    plan_digest: str,
    byte_size: int,
    batch_uid: str | None,
    intent: str,
    client_doc_id: str | None,
    doc_uid: str | None,
    expected_version: int | None,
    forbid_existing: bool,
    require_existing: bool,
    directory_uid: str | None,
    std_series_key: str | None,
    std_year: int | None,
    effective_date: date | None,
    caller_tags: list[str] | None,
    directory_snapshot: dict[str, Any] | None,
    source_meta: dict[str, Any] | None,
    checkpoint_json: dict[str, Any] | None,
    actor: str,
    trace_id: str | None,
    clock: Clock,
    auto_commit: bool,
) -> TransitionResult[AcceptSubmissionResult]:
    """执行 accept_submission 核心幂等检查与原子事务写入。"""
    existing_sub = (
        await db.execute(
            select(KbIngestSubmission).where(
                KbIngestSubmission.tenant_id == tenant_id,
                KbIngestSubmission.kb_id == kb_id,
                KbIngestSubmission.submission_key == cleaned_key,
            ),
        )
    ).scalar_one_or_none()
    if existing_sub is None:
        cross_kb_sub = (
            await db.execute(
                select(KbIngestSubmission.kb_id)
                .where(
                    KbIngestSubmission.tenant_id == tenant_id,
                    KbIngestSubmission.submission_key == cleaned_key,
                )
                .limit(1),
            )
        ).scalar_one_or_none()
        if cross_kb_sub is not None and str(cross_kb_sub) != kb_id:
            raise TransitionConflictError(
                detail=f"提交幂等键跨知识库复用冲突: submission_key={cleaned_key}",
                conflict_kind=TransitionConflictKind.STATE_CONFLICT,
                status_code=409,
                custom_code=40930,
                error_code="SUBMISSION_SCOPE_CONFLICT",
                stage="accept_submission",
                retryable=False,
                trace_id=trace_id,
            )

    if existing_sub is not None:
        if existing_sub.request_digest != cleaned_digest:
            raise TransitionConflictError(
                detail=f"提交幂等键冲突（同键异摘要）: submission_key={cleaned_key}",
                conflict_kind=TransitionConflictKind.STATE_CONFLICT,
                status_code=409,
                custom_code=40930,
                error_code="SUBMISSION_DIGEST_CONFLICT",
                stage="accept_submission",
                retryable=False,
                trace_id=trace_id,
            )
        existing_run = (
            await db.execute(
                select(KbIngestRun).where(
                    KbIngestRun.tenant_id == tenant_id,
                    KbIngestRun.kb_id == kb_id,
                    KbIngestRun.run_uid == existing_sub.run_uid,
                ),
            )
        ).scalar_one_or_none()
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.REPLAY_IDEMPOTENT,
            reason="submission_idempotent_replay",
            trace_id=trace_id,
            data=AcceptSubmissionResult(
                doc_uid=existing_sub.doc_uid,
                doc_version=int(existing_sub.doc_version),
                run_uid=existing_sub.run_uid,
                submission_key=existing_sub.submission_key,
                run_status=str(existing_run.run_status) if existing_run is not None else IngestRunStatus.QUEUED.value,
                build_uid=existing_run.build_uid if existing_run is not None else None,
                idempotent_replay=True,
            ),
        )

    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())
    run_uid = generate_uuid7()

    try:
        async with db.begin_nested():
            reg = await register_source_version(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                title=title,
                mime_type=mime_type,
                raw_sha256=raw_sha256,
                raw_object_key=raw_object_key,
                byte_size=byte_size,
                client_doc_id=client_doc_id,
                doc_uid=doc_uid,
                expected_version=expected_version,
                forbid_existing=forbid_existing,
                require_existing=require_existing,
                directory_uid=directory_uid,
                std_series_key=std_series_key,
                std_year=std_year,
                effective_date=effective_date,
                caller_tags=caller_tags,
                directory_snapshot=directory_snapshot,
                source_meta=source_meta,
                trace_id=trace_id,
                clock=clock,
                auto_commit=False,
            )

            run = KbIngestRun(
                run_uid=run_uid,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=reg.doc_uid,
                doc_version=reg.doc_version,
                generation=generation,
                release_code=release_code,
                build_uid=None,
                plan_digest=plan_digest,
                batch_uid=batch_uid,
                priority=QoSPriority.P2_BULK.value if batch_uid is not None else QoSPriority.P1_FASTTRACK.value,
                run_epoch=0,
                run_status=IngestRunStatus.QUEUED.value,
                current_stage="queued",
                worker_owner=None,
                heartbeat_time=None,
                lease_expires_at=None,
                next_retry_at=None,
                crash_count=0,
                outcome=None,
                warnings_json=None,
                superseded_by_run_uid=None,
                parent_run_uid=None,
                checkpoint_json=dict(checkpoint_json) if checkpoint_json is not None else None,
                error_code=None,
                error_detail=None,
                revision=1,
                create_time=now,
                update_time=now,
                create_timestamp=now_ts,
                update_timestamp=now_ts,
                is_deleted=0,
                status=1,
            )
            submission = KbIngestSubmission(
                tenant_id=tenant_id,
                kb_id=kb_id,
                submission_key=cleaned_key,
                request_digest=cleaned_digest,
                intent=intent,
                doc_uid=reg.doc_uid,
                doc_version=reg.doc_version,
                run_uid=run_uid,
                create_time=now,
                update_time=now,
                create_timestamp=now_ts,
                update_timestamp=now_ts,
                is_deleted=0,
                status=1,
            )
            db.add(run)
            db.add(submission)
            await db.flush()

            await enqueue_outbox_event_in_tx(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=reg.doc_uid,
                doc_version=reg.doc_version,
                build_uid=None,
                event_type=OutboxEventType.DISPATCH_INGEST,
                dedup_key=f"dispatch:{tenant_id}:{kb_id}:{run_uid}:attempt:0",
                payload_json={
                    "action": "dispatch_ingest_run",
                    "run_uid": run_uid,
                    "doc_uid": reg.doc_uid,
                    "doc_version": reg.doc_version,
                    "generation": generation,
                    "release_code": release_code,
                    "priority": run.priority,
                    "batch_uid": run.batch_uid,
                    "trace_id": trace_id,
                },
                clock=clock,
                auto_commit=False,
            )

            await record_audit_log(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                domain="ingestion",
                command="accept_submission",
                actor=actor,
                resource_type="ingest_run",
                resource_uid=run_uid,
                idempotency_key=cleaned_key,
                before_state=None,
                after_state={
                    "doc_uid": reg.doc_uid,
                    "doc_version": reg.doc_version,
                    "run_uid": run_uid,
                    "run_status": IngestRunStatus.QUEUED.value,
                    "build_uid": None,
                },
                reason="受理文档入库提交",
                trace_id=trace_id,
                auto_commit=False,
            )

        if auto_commit:
            await db.commit()
    except IntegrityError as exc:
        if auto_commit:
            await db.rollback()
        winner = (
            await db.execute(
                select(KbIngestSubmission).where(
                    KbIngestSubmission.tenant_id == tenant_id,
                    KbIngestSubmission.kb_id == kb_id,
                    KbIngestSubmission.submission_key == cleaned_key,
                ),
            )
        ).scalar_one_or_none()
        if winner is not None:
            if winner.request_digest != cleaned_digest:
                raise TransitionConflictError(
                    detail=f"提交幂等键并发冲突（同键异摘要）: submission_key={cleaned_key}",
                    conflict_kind=TransitionConflictKind.STATE_CONFLICT,
                    status_code=409,
                    custom_code=40930,
                    error_code="SUBMISSION_DIGEST_CONFLICT",
                    stage="accept_submission",
                    retryable=False,
                    trace_id=trace_id,
                ) from exc
            winner_run = (
                await db.execute(
                    select(KbIngestRun).where(
                        KbIngestRun.tenant_id == tenant_id,
                        KbIngestRun.kb_id == kb_id,
                        KbIngestRun.run_uid == winner.run_uid,
                    ),
                )
            ).scalar_one_or_none()
            return TransitionResult(
                applied=False,
                conflict_kind=TransitionConflictKind.REPLAY_IDEMPOTENT,
                reason="submission_concurrent_idempotent_replay",
                trace_id=trace_id,
                data=AcceptSubmissionResult(
                    doc_uid=winner.doc_uid,
                    doc_version=int(winner.doc_version),
                    run_uid=winner.run_uid,
                    submission_key=winner.submission_key,
                    run_status=str(winner_run.run_status) if winner_run is not None else IngestRunStatus.QUEUED.value,
                    build_uid=winner_run.build_uid if winner_run is not None else None,
                    idempotent_replay=True,
                ),
            )
        raise TransitionConflictError(
            detail=f"受理入库提交触发唯一性冲突: submission_key={cleaned_key}",
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            status_code=409,
            custom_code=40931,
            error_code="ACTIVE_TARGET_RUN_CONFLICT",
            stage="accept_submission",
            retryable=False,
            trace_id=trace_id,
        ) from exc

    return TransitionResult(
        applied=True,
        reason="submission_accepted",
        trace_id=trace_id,
        data=AcceptSubmissionResult(
            doc_uid=reg.doc_uid,
            doc_version=reg.doc_version,
            run_uid=run_uid,
            submission_key=cleaned_key,
            run_status=IngestRunStatus.QUEUED.value,
            build_uid=None,
            idempotent_replay=False,
        ),
    )


async def claim_run(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    run_uid: str,
    worker_owner: str,
    expected_doc_uid: str | None = None,
    expected_doc_version: int | None = None,
    expected_generation: int | None = None,
    expected_dispatch_token: str | None = None,
    lease_ttl_seconds: int = 60,
    actor: str | None = None,
    trace_id: str | None = None,
    clock: Clock = default_clock,
    auto_commit: bool = True,
) -> TransitionResult[ClaimRunResult]:
    """Worker 按 run_uid 原子认领 QUEUED 任务：递增 run_epoch、绑定租约并分配新 STAGING build_uid。"""
    if lease_ttl_seconds < 1:
        raise ValueError("lease_ttl_seconds 必须大于等于 1")

    is_pg = await _is_postgresql(db)
    if is_pg:
        # PR33: 与 Guard-Channel 派发器保持一致的先全局锁 `(1802, 1)` 后行锁顺序，消除并发转换窗口并避免死锁。
        await db.execute(text("SELECT pg_advisory_xact_lock(1802, 1)"))

    run_stmt = select(KbIngestRun).where(
        KbIngestRun.tenant_id == tenant_id,
        KbIngestRun.kb_id == kb_id,
        KbIngestRun.run_uid == run_uid,
    )
    if is_pg:
        run_stmt = run_stmt.with_for_update()
    run = (await db.execute(run_stmt)).scalar_one_or_none()
    if run is None:
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason="run_not_found",
            error_code="RUN_NOT_FOUND",
            stage="claim_run",
            retryable=False,
            trace_id=trace_id,
        )

    # 在获取全局锁 `(1802, 1)` 与行锁之后读取权威 PG 时钟，杜绝等锁跨 TTL 后仍用过期快照放行旧派发凭证。
    now, now_epoch, _ = await read_pg_clock_after_lock(db, clock=clock)
    now_ts = int(now_epoch)
    lease_expires_at = now + timedelta(seconds=lease_ttl_seconds)

    if (
        (expected_doc_uid is not None and run.doc_uid != expected_doc_uid)
        or (expected_doc_version is not None and run.doc_version != expected_doc_version)
        or (expected_generation is not None and run.generation != expected_generation)
    ):
        return TransitionResult(applied=False, reason="run_target_mismatch", trace_id=trace_id)

    if run.run_status == IngestRunStatus.RUNNING.value:
        if run.worker_owner == worker_owner and run.lease_expires_at is not None and normalize_clock_time(run.lease_expires_at) > now and run.build_uid:
            return TransitionResult(
                applied=False,
                conflict_kind=TransitionConflictKind.REPLAY_IDEMPOTENT,
                reason="already_claimed_by_same_owner",
                trace_id=trace_id,
                data=ClaimRunResult(
                    run_uid=run.run_uid,
                    doc_uid=run.doc_uid,
                    doc_version=int(run.doc_version),
                    generation=int(run.generation),
                    run_epoch=int(run.run_epoch),
                    build_uid=run.build_uid,
                    worker_owner=worker_owner,
                    priority=QoSPriority(run.priority),
                    lease_expires_at=normalize_clock_time(run.lease_expires_at).isoformat(),
                ),
            )
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STALE_EPOCH_FENCED,
            reason="already_claimed_by_other_worker",
            error_code="RUN_ALREADY_CLAIMED",
            stage="claim_run",
            retryable=False,
            trace_id=trace_id,
        )

    if run.run_status != IngestRunStatus.QUEUED.value:
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason=f"run_not_queued:{run.run_status}",
            error_code="RUN_NOT_QUEUED",
            stage="claim_run",
            retryable=False,
            trace_id=trace_id,
        )

    promote_inflight_outbox = False
    if expected_dispatch_token is not None:
        admitted_active, flag, verified_now = await verify_ingest_dispatch_admission_in_tx(
            db,
            run_uid=run_uid,
            expected_dispatch_token=expected_dispatch_token,
            is_pg=is_pg,
            clock=clock,
        )
        now = verified_now
        now_ts = int(shanghai_naive_to_epoch(now))
        lease_expires_at = now + timedelta(seconds=lease_ttl_seconds)
        if not admitted_active:
            if flag and auto_commit:
                await db.commit()
            return TransitionResult(
                applied=False,
                conflict_kind=TransitionConflictKind.STALE_EPOCH_FENCED,
                reason="expired_or_revoked_dispatch_admission",
                error_code="DISPATCH_ADMISSION_EXPIRED",
                stage="claim_run",
                retryable=False,
                trace_id=trace_id,
            )
        promote_inflight_outbox = flag

    lineage = await evaluate_supersession_and_lineage(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=run.doc_uid,
        clock=clock,
    )
    if lineage is None or lineage.is_deleted or lineage.is_abolished_or_superseded:
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason="target_doc_deleted_or_superseded",
            error_code="DOC_DELETED_OR_SUPERSEDED",
            stage="claim_run",
            retryable=False,
            trace_id=trace_id,
        )

    doc_raw_key = (
        await db.execute(
            select(KbDocument.raw_object_key).where(
                KbDocument.tenant_id == tenant_id,
                KbDocument.kb_id == kb_id,
                KbDocument.doc_uid == run.doc_uid,
            ),
        )
    ).scalar_one()

    observed_epoch = int(run.run_epoch or 0)
    next_epoch = observed_epoch + 1
    new_build_uid = generate_uuid7()

    cas_stmt = (
        update(KbIngestRun)
        .where(
            KbIngestRun.tenant_id == tenant_id,
            KbIngestRun.kb_id == kb_id,
            KbIngestRun.run_uid == run_uid,
            KbIngestRun.run_status == IngestRunStatus.QUEUED.value,
            KbIngestRun.run_epoch == observed_epoch,
        )
        .values(
            run_status=IngestRunStatus.RUNNING.value,
            run_epoch=next_epoch,
            worker_owner=worker_owner,
            heartbeat_time=now,
            lease_expires_at=lease_expires_at,
            build_uid=new_build_uid,
            current_stage="loading_source",
            revision=KbIngestRun.revision + 1,
            update_time=now,
            update_timestamp=now_ts,
        )
        .execution_options(synchronize_session="fetch")
    )
    cas_result = cast(CursorResult[Any], await db.execute(cas_stmt))
    if (cas_result.rowcount or 0) != 1:
        if auto_commit:
            await db.rollback()
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STALE_EPOCH_FENCED,
            reason="claim_cas_zero_rows",
            error_code="CLAIM_CAS_CONFLICT",
            stage="claim_run",
            retryable=False,
            trace_id=trace_id,
        )

    if promote_inflight_outbox and expected_dispatch_token is not None:
        # Worker 先于派发器回执提交到达时，委派 publication 域将有效 IN_FLIGHT 提升为 DELIVERED。
        await promote_inflight_ingest_dispatch_in_tx(
            db,
            run_uid=run_uid,
            expected_dispatch_token=expected_dispatch_token,
            now=now,
        )

    build = await allocate_staging_build(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=run.doc_uid,
        doc_version=int(run.doc_version),
        generation=int(run.generation),
        run_uid=run.run_uid,
        run_epoch=next_epoch,
        release_code=run.release_code,
        raw_object_key=str(doc_raw_key),
        build_uid=new_build_uid,
        clock=clock,
        auto_commit=False,
    )

    await record_audit_log(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        domain="ingestion",
        command="claim_run",
        actor=actor or worker_owner,
        resource_type="ingest_run",
        resource_uid=run_uid,
        before_state={
            "run_status": IngestRunStatus.QUEUED.value,
            "run_epoch": observed_epoch,
        },
        after_state={
            "run_status": IngestRunStatus.RUNNING.value,
            "run_epoch": next_epoch,
            "worker_owner": worker_owner,
            "build_uid": build.build_uid,
            "lease_expires_at": lease_expires_at.isoformat(),
        },
        reason="Worker 认领入库任务并分配隔离构建",
        trace_id=trace_id,
        auto_commit=False,
    )

    if auto_commit:
        await db.commit()

    return TransitionResult(
        applied=True,
        reason="run_claimed",
        trace_id=trace_id,
        data=ClaimRunResult(
            run_uid=run_uid,
            doc_uid=run.doc_uid,
            doc_version=int(run.doc_version),
            generation=int(run.generation),
            run_epoch=next_epoch,
            build_uid=build.build_uid,
            worker_owner=worker_owner,
            priority=QoSPriority(run.priority),
            lease_expires_at=lease_expires_at.isoformat(),
        ),
    )


async def renew_lease_and_progress(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    run_uid: str,
    worker_owner: str,
    expected_epoch: int,
    lease_ttl_seconds: int = 60,
    current_stage: str | None = None,
    progress_pct: int | None = None,
    checkpoint_json: dict[str, Any] | None = None,
    trace_id: str | None = None,
    clock: Clock = default_clock,
    auto_commit: bool = True,
) -> TransitionResult[KbIngestRun]:
    """在全局单锁 `(1802, 1)` + 目标行锁 + 锁后 PG 时钟下执行严格四重 CAS（RUNNING + owner + epoch + 未过期租约）续租并推进执行阶段与检查点。"""
    if lease_ttl_seconds < 1:
        raise ValueError("lease_ttl_seconds 必须大于等于 1")

    is_pg = is_postgresql_session(db)
    if is_pg:
        await db.execute(text("SELECT pg_advisory_xact_lock(1802, 1)"))
        await db.execute(
            select(KbIngestRun.id)
            .where(
                KbIngestRun.tenant_id == tenant_id,
                KbIngestRun.kb_id == kb_id,
                KbIngestRun.run_uid == run_uid,
            )
            .with_for_update(),
        )
    now, now_epoch, _ = await read_pg_clock_after_lock(db, clock=clock)
    now_ts = int(now_epoch)
    next_expiry = now + timedelta(seconds=lease_ttl_seconds)

    checkpoint_expr: Any = KbIngestRun.checkpoint_json
    if checkpoint_json is not None:
        merged_checkpoint: dict[str, Any] = dict(checkpoint_json)
        if progress_pct is not None:
            merged_checkpoint["progress_pct"] = max(0, min(100, int(progress_pct)))
        checkpoint_expr = merged_checkpoint
    elif progress_pct is not None:
        clamped_pct = max(0, min(100, int(progress_pct)))
        if is_pg:
            safe_checkpoint_base = case(
                (
                    and_(
                        KbIngestRun.checkpoint_json.is_not(None),
                        func.jsonb_typeof(KbIngestRun.checkpoint_json) == "object",
                    ),
                    KbIngestRun.checkpoint_json,
                ),
                else_=sa_cast(literal("{}"), JSONB),
            )
            checkpoint_expr = func.jsonb_set(
                safe_checkpoint_base,
                literal_column("'{progress_pct}'::text[]"),
                func.to_jsonb(clamped_pct),
                True,
            )
        else:
            checkpoint_expr = func.json_set(
                func.coalesce(KbIngestRun.checkpoint_json, literal("{}")),
                literal("$.progress_pct"),
                clamped_pct,
            )

    cas_stmt = (
        update(KbIngestRun)
        .where(
            KbIngestRun.tenant_id == tenant_id,
            KbIngestRun.kb_id == kb_id,
            KbIngestRun.run_uid == run_uid,
            KbIngestRun.run_status == IngestRunStatus.RUNNING.value,
            KbIngestRun.worker_owner == worker_owner,
            KbIngestRun.run_epoch == expected_epoch,
            KbIngestRun.lease_expires_at.is_not(None),
            KbIngestRun.lease_expires_at > now,
        )
        .values(
            heartbeat_time=now,
            lease_expires_at=next_expiry,
            current_stage=current_stage if current_stage is not None else KbIngestRun.current_stage,
            checkpoint_json=checkpoint_expr,
            update_time=now,
            update_timestamp=now_ts,
        )
        .execution_options(synchronize_session=False)
    )
    cas_result = cast(CursorResult[Any], await db.execute(cas_stmt))
    if (cas_result.rowcount or 0) != 1:
        if auto_commit:
            await db.rollback()
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STALE_EPOCH_FENCED,
            reason="stale_owner_epoch_or_expired_lease",
            error_code="STALE_EPOCH_FENCED",
            stage=current_stage or "renew_lease",
            retryable=False,
            trace_id=trace_id,
        )

    if auto_commit:
        await db.commit()
    return TransitionResult(
        applied=True,
        reason="lease_renewed",
        trace_id=trace_id,
        data=None,
    )


async def fail_run_permanently(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    run_uid: str,
    worker_owner: str,
    expected_epoch: int,
    expected_build_uid: str,
    stage: str,
    error_code: str,
    error_detail: str,
    actor: str | None = None,
    trace_id: str | None = None,
    clock: Clock = default_clock,
    auto_commit: bool = True,
) -> TransitionResult[KbIngestRun]:
    """在途持有者确定失败终结任务：CAS 置 FAILED，废弃未发布构建，保留既有生效指针。"""
    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())

    cas_stmt = (
        update(KbIngestRun)
        .where(
            KbIngestRun.tenant_id == tenant_id,
            KbIngestRun.kb_id == kb_id,
            KbIngestRun.run_uid == run_uid,
            KbIngestRun.run_status == IngestRunStatus.RUNNING.value,
            KbIngestRun.worker_owner == worker_owner,
            KbIngestRun.run_epoch == expected_epoch,
            KbIngestRun.build_uid == expected_build_uid,
            KbIngestRun.lease_expires_at.is_not(None),
            KbIngestRun.lease_expires_at > now,
        )
        .values(
            run_status=IngestRunStatus.FAILED.value,
            current_stage=stage,
            error_code=error_code,
            error_detail=error_detail,
            worker_owner=None,
            lease_expires_at=None,
            next_retry_at=None,
            revision=KbIngestRun.revision + 1,
            update_time=now,
            update_timestamp=now_ts,
        )
        .execution_options(synchronize_session="fetch")
    )
    cas_result = cast(CursorResult[Any], await db.execute(cas_stmt))
    if (cas_result.rowcount or 0) != 1:
        if auto_commit:
            await db.rollback()
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STALE_EPOCH_FENCED,
            reason="stale_owner_epoch_or_expired_lease",
            error_code="STALE_EPOCH_FENCED",
            stage=stage,
            retryable=False,
            trace_id=trace_id,
        )

    await discard_unreleased_build(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        build_uid=expected_build_uid,
        clock=clock,
        auto_commit=False,
    )

    await record_audit_log(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        domain="ingestion",
        command="fail_run_permanently",
        actor=actor or worker_owner,
        resource_type="ingest_run",
        resource_uid=run_uid,
        before_state={
            "run_status": IngestRunStatus.RUNNING.value,
            "run_epoch": expected_epoch,
            "build_uid": expected_build_uid,
        },
        after_state={
            "run_status": IngestRunStatus.FAILED.value,
            "stage": stage,
            "error_code": error_code,
            "discarded_build_uid": expected_build_uid,
        },
        reason=error_detail,
        trace_id=trace_id,
        auto_commit=False,
    )
    await notify_ingest_slot_freed_in_tx(db, run_uid)

    if auto_commit:
        await db.commit()
        await publish_ingest_run_terminal_notification(run_uid, IngestRunStatus.FAILED.value)
    updated = (
        await db.execute(
            select(KbIngestRun).where(
                KbIngestRun.tenant_id == tenant_id,
                KbIngestRun.kb_id == kb_id,
                KbIngestRun.run_uid == run_uid,
            ),
        )
    ).scalar_one()
    return TransitionResult(
        applied=True,
        reason="run_failed_permanently",
        stage=stage,
        error_code=error_code,
        retryable=True,
        trace_id=trace_id,
        data=updated,
    )


async def report_transient_failure(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    run_uid: str,
    worker_owner: str,
    expected_epoch: int,
    expected_build_uid: str,
    retry_delay_seconds: int = 30,
    stage: str | None = None,
    error_code: str | None = None,
    error_detail: str | None = None,
    actor: str | None = None,
    trace_id: str | None = None,
    clock: Clock = default_clock,
    auto_commit: bool = True,
) -> TransitionResult[KbIngestRun]:
    """在途持有者主动上报临时故障：必须持有有效未过期租约，转入 RETRY_WAIT 且不递增 crash_count。"""
    if retry_delay_seconds < 0:
        raise ValueError("retry_delay_seconds 不能为负数")

    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())
    next_retry_at = now + timedelta(seconds=retry_delay_seconds)

    cas_stmt = (
        update(KbIngestRun)
        .where(
            KbIngestRun.tenant_id == tenant_id,
            KbIngestRun.kb_id == kb_id,
            KbIngestRun.run_uid == run_uid,
            KbIngestRun.run_status == IngestRunStatus.RUNNING.value,
            KbIngestRun.worker_owner == worker_owner,
            KbIngestRun.run_epoch == expected_epoch,
            KbIngestRun.build_uid == expected_build_uid,
            KbIngestRun.lease_expires_at.is_not(None),
            KbIngestRun.lease_expires_at > now,
        )
        .values(
            run_status=IngestRunStatus.RETRY_WAIT.value,
            current_stage=stage if stage is not None else KbIngestRun.current_stage,
            error_code=error_code,
            error_detail=error_detail,
            worker_owner=None,
            lease_expires_at=None,
            next_retry_at=next_retry_at,
            revision=KbIngestRun.revision + 1,
            update_time=now,
            update_timestamp=now_ts,
        )
        .execution_options(synchronize_session="fetch")
    )
    cas_result = cast(CursorResult[Any], await db.execute(cas_stmt))
    if (cas_result.rowcount or 0) != 1:
        if auto_commit:
            await db.rollback()
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STALE_EPOCH_FENCED,
            reason="stale_owner_epoch_or_expired_lease",
            error_code="STALE_EPOCH_FENCED",
            stage=stage or "report_transient_failure",
            retryable=False,
            trace_id=trace_id,
        )

    await discard_unreleased_build(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        build_uid=expected_build_uid,
        clock=clock,
        auto_commit=False,
    )

    await record_audit_log(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        domain="ingestion",
        command="report_transient_failure",
        actor=actor or worker_owner,
        resource_type="ingest_run",
        resource_uid=run_uid,
        before_state={
            "run_status": IngestRunStatus.RUNNING.value,
            "run_epoch": expected_epoch,
            "build_uid": expected_build_uid,
        },
        after_state={
            "run_status": IngestRunStatus.RETRY_WAIT.value,
            "next_retry_at": next_retry_at.isoformat(),
            "discarded_build_uid": expected_build_uid,
        },
        reason=error_detail or "临时故障进入退避重试",
        trace_id=trace_id,
        auto_commit=False,
    )
    await notify_ingest_slot_freed_in_tx(db, run_uid)

    if auto_commit:
        await db.commit()
    updated = (
        await db.execute(
            select(KbIngestRun).where(
                KbIngestRun.tenant_id == tenant_id,
                KbIngestRun.kb_id == kb_id,
                KbIngestRun.run_uid == run_uid,
            ),
        )
    ).scalar_one()
    return TransitionResult(
        applied=True,
        reason="transient_failure_recorded",
        stage=stage,
        error_code=error_code,
        retryable=True,
        trace_id=trace_id,
        data=updated,
    )


async def reclaim_expired_attempt(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    run_uid: str,
    expected_epoch: int,
    expected_build_uid: str,
    retry_delay_seconds: int = 30,
    actor: str = "reconciler",
    trace_id: str | None = None,
    clock: Clock = default_clock,
    auto_commit: bool = True,
) -> TransitionResult[ReclaimAttemptResult]:
    """对账器按严格四条件 AND 守卫回收已过期尝试；连续第 4 次失联崩溃直接转入 POISONED。"""
    if retry_delay_seconds < 0:
        raise ValueError("retry_delay_seconds 不能为负数")

    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())
    is_pg = await _is_postgresql(db)

    run_stmt = select(KbIngestRun).where(
        KbIngestRun.tenant_id == tenant_id,
        KbIngestRun.kb_id == kb_id,
        KbIngestRun.run_uid == run_uid,
    )
    if is_pg:
        run_stmt = run_stmt.with_for_update()
    run = (await db.execute(run_stmt)).scalar_one_or_none()
    if run is None:
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason="run_not_found",
            error_code="RUN_NOT_FOUND",
            stage="reclaim_expired_attempt",
            retryable=False,
            trace_id=trace_id,
        )

    build_status: str | None = None
    if run.build_uid:
        build_status = (
            await db.execute(
                select(KbDocBuild.build_status).where(
                    KbDocBuild.tenant_id == tenant_id,
                    KbDocBuild.kb_id == kb_id,
                    KbDocBuild.build_uid == run.build_uid,
                ),
            )
        ).scalar_one_or_none()

    lease_expired = run.lease_expires_at is None or normalize_clock_time(run.lease_expires_at) <= now
    observed_crash_count = int(run.crash_count or 0)

    decision = evaluate_reclaim_attempt_contract(
        run_status=str(run.run_status),
        current_epoch=int(run.run_epoch or 0),
        expected_epoch=expected_epoch,
        current_build_uid=run.build_uid,
        expected_build_uid=expected_build_uid,
        current_build_status=str(build_status) if build_status is not None else None,
        lease_verified_expired=lease_expired,
        prior_crash_count=observed_crash_count,
    )
    if not decision.accepted:
        return TransitionResult(
            applied=False,
            conflict_kind=decision.conflict_kind or TransitionConflictKind.STATE_CONFLICT,
            reason=decision.reason,
            error_code=f"RECLAIM_{decision.reason.upper()}",
            stage="reclaim_expired_attempt",
            retryable=False,
            trace_id=trace_id,
        )

    is_poisoned = decision.next_run_status == IngestRunStatus.POISONED.value
    next_retry_at = None if is_poisoned else now + timedelta(seconds=retry_delay_seconds)
    reclaim_error_code = "POISONED_CRASH_THRESHOLD" if is_poisoned else "LEASE_EXPIRED_RECLAIMED"

    cas_stmt = (
        update(KbIngestRun)
        .where(
            KbIngestRun.tenant_id == tenant_id,
            KbIngestRun.kb_id == kb_id,
            KbIngestRun.run_uid == run_uid,
            KbIngestRun.run_status == IngestRunStatus.RUNNING.value,
            KbIngestRun.run_epoch == expected_epoch,
            KbIngestRun.build_uid == expected_build_uid,
            KbIngestRun.crash_count == observed_crash_count,
            or_(
                KbIngestRun.lease_expires_at.is_(None),
                KbIngestRun.lease_expires_at <= now,
            ),
        )
        .values(
            run_status=decision.next_run_status,
            crash_count=decision.next_crash_count,
            worker_owner=None,
            heartbeat_time=None,
            lease_expires_at=None,
            next_retry_at=next_retry_at,
            error_code=reclaim_error_code,
            error_detail="Worker 租约超时失联被对账器回收",
            revision=KbIngestRun.revision + 1,
            update_time=now,
            update_timestamp=now_ts,
        )
        .execution_options(synchronize_session="fetch")
    )
    cas_result = cast(CursorResult[Any], await db.execute(cas_stmt))
    if (cas_result.rowcount or 0) != 1:
        if auto_commit:
            await db.rollback()
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STALE_EPOCH_FENCED,
            reason="reclaim_cas_zero_rows",
            error_code="RECLAIM_CAS_CONFLICT",
            stage="reclaim_expired_attempt",
            retryable=False,
            trace_id=trace_id,
        )

    await discard_unreleased_build(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        build_uid=expected_build_uid,
        clock=clock,
        auto_commit=False,
    )

    after_audit: dict[str, Any] = {
        "run_status": decision.next_run_status,
        "crash_count": decision.next_crash_count,
        "discarded_build_uid": expected_build_uid,
        "next_retry_at": next_retry_at.isoformat() if next_retry_at is not None else None,
    }
    if is_poisoned:
        after_audit.update(
            {
                "alert": True,
                "alert_code": "INGEST_RUN_POISONED",
                "alert_severity": "critical",
            },
        )
        logger.error(
            f"[ALERT][INGEST_RUN_POISONED] 连续 {decision.next_crash_count} 次失联崩溃触发毒丸隔离: "
            f"tenant_id={tenant_id}, kb_id={kb_id}, run_uid={run_uid}, discarded_build_uid={expected_build_uid}",
        )

    await record_audit_log(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        domain="ingestion",
        command="reclaim_expired_attempt",
        actor=actor,
        resource_type="ingest_run",
        resource_uid=run_uid,
        before_state={
            "run_status": IngestRunStatus.RUNNING.value,
            "run_epoch": expected_epoch,
            "build_uid": expected_build_uid,
            "crash_count": observed_crash_count,
        },
        after_state=after_audit,
        reason="连续 4 次失联崩溃触发 POISONED 隔离并告警" if is_poisoned else "对账器回收失联过期租约",
        trace_id=trace_id,
        auto_commit=False,
    )
    await notify_ingest_slot_freed_in_tx(db, run_uid)

    if auto_commit:
        await db.commit()
        if is_poisoned:
            await publish_ingest_run_terminal_notification(run_uid, IngestRunStatus.POISONED.value)

    return TransitionResult(
        applied=True,
        reason="reclaimed",
        error_code=reclaim_error_code,
        stage="reclaim_expired_attempt",
        retryable=not is_poisoned,
        trace_id=trace_id,
        data=ReclaimAttemptResult(
            run_uid=run_uid,
            previous_status=IngestRunStatus.RUNNING.value,
            next_status=decision.next_run_status,
            crash_count=decision.next_crash_count,
            discarded_build_uid=expected_build_uid,
            next_retry_at=next_retry_at.isoformat() if next_retry_at is not None else None,
        ),
    )


async def reclaim_corrupted_unbuilt_run(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    run_uid: str,
    retry_delay_seconds: int = 10,
    actor: str = "reconciler",
    trace_id: str | None = None,
    clock: Clock = default_clock,
    auto_commit: bool = True,
) -> bool:
    """回收异常缺少 build_uid 且租约已过期或为空的 RUNNING 任务，释放 Guard-Channel 槽位。"""
    if retry_delay_seconds < 0:
        raise ValueError("retry_delay_seconds 不能为负数")

    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())
    next_retry_at = now + timedelta(seconds=retry_delay_seconds)
    cas_stmt = (
        update(KbIngestRun)
        .where(
            KbIngestRun.tenant_id == tenant_id,
            KbIngestRun.kb_id == kb_id,
            KbIngestRun.run_uid == run_uid,
            KbIngestRun.run_status == IngestRunStatus.RUNNING.value,
            KbIngestRun.build_uid.is_(None),
            or_(
                KbIngestRun.lease_expires_at.is_(None),
                KbIngestRun.lease_expires_at <= now,
            ),
        )
        .values(
            run_status=IngestRunStatus.RETRY_WAIT.value,
            worker_owner=None,
            heartbeat_time=None,
            lease_expires_at=None,
            next_retry_at=next_retry_at,
            error_code="CORRUPTED_RUNNING_LEASE_RECLAIMED",
            error_detail="运行态任务缺少有效 build_uid 且租约已过期被对账器回收",
            revision=KbIngestRun.revision + 1,
            update_time=now,
            update_timestamp=now_ts,
        )
        .execution_options(synchronize_session="fetch")
    )
    cas_result = cast(CursorResult[Any], await db.execute(cas_stmt))
    if (cas_result.rowcount or 0) != 1:
        if auto_commit:
            await db.rollback()
        return False

    await record_audit_log(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        domain="ingestion",
        command="reclaim_corrupted_unbuilt_run",
        actor=actor,
        resource_type="ingest_run",
        resource_uid=run_uid,
        before_state={"run_status": IngestRunStatus.RUNNING.value, "build_uid": None},
        after_state={
            "run_status": IngestRunStatus.RETRY_WAIT.value,
            "next_retry_at": next_retry_at.isoformat(),
        },
        reason="对账器回收缺少 build_uid 的过期运行态任务",
        trace_id=trace_id,
        auto_commit=False,
    )
    await notify_ingest_slot_freed_in_tx(db, run_uid)
    if auto_commit:
        await db.commit()
    return True


async def record_worker_crash_attempt(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    run_uid: str,
    expected_epoch: int,
    expected_build_uid: str,
    error_detail: str = "Worker 进程发生未捕获异常崩溃",
    retry_delay_seconds: int = 30,
    actor: str = "worker_crash_handler",
    trace_id: str | None = None,
    clock: Clock = default_clock,
    auto_commit: bool = True,
) -> TransitionResult[ReclaimAttemptResult]:
    """在途 Worker 发生未捕获异常崩溃时，按真实时钟递增 crash_count、废弃未发布构建并在第 4 次转 POISONED。"""
    if retry_delay_seconds < 0:
        raise ValueError("retry_delay_seconds 不能为负数")

    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())
    is_pg = await _is_postgresql(db)

    run_stmt = select(KbIngestRun).where(
        KbIngestRun.tenant_id == tenant_id,
        KbIngestRun.kb_id == kb_id,
        KbIngestRun.run_uid == run_uid,
    )
    if is_pg:
        run_stmt = run_stmt.with_for_update()
    run = (await db.execute(run_stmt)).scalar_one_or_none()
    if run is None:
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason="run_not_found",
            error_code="RUN_NOT_FOUND",
            stage="record_worker_crash_attempt",
            retryable=False,
            trace_id=trace_id,
        )

    if str(run.run_status) != IngestRunStatus.RUNNING.value or int(run.run_epoch or 0) != expected_epoch or run.build_uid != expected_build_uid:
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STALE_EPOCH_FENCED,
            reason="stale_epoch_or_not_running",
            error_code="STALE_EPOCH_FENCED",
            stage="record_worker_crash_attempt",
            retryable=False,
            trace_id=trace_id,
        )

    observed_crash_count = int(run.crash_count or 0)
    next_crash_count = observed_crash_count + 1
    is_poisoned = next_crash_count >= 4
    next_run_status = IngestRunStatus.POISONED.value if is_poisoned else IngestRunStatus.RETRY_WAIT.value
    next_retry_at = None if is_poisoned else now + timedelta(seconds=retry_delay_seconds)
    crash_error_code = "POISONED_CRASH_THRESHOLD" if is_poisoned else "WORKER_UNHANDLED_CRASH"

    cas_stmt = (
        update(KbIngestRun)
        .where(
            KbIngestRun.tenant_id == tenant_id,
            KbIngestRun.kb_id == kb_id,
            KbIngestRun.run_uid == run_uid,
            KbIngestRun.run_status == IngestRunStatus.RUNNING.value,
            KbIngestRun.run_epoch == expected_epoch,
            KbIngestRun.build_uid == expected_build_uid,
            KbIngestRun.crash_count == observed_crash_count,
        )
        .values(
            run_status=next_run_status,
            crash_count=next_crash_count,
            worker_owner=None,
            heartbeat_time=None,
            lease_expires_at=None,
            next_retry_at=next_retry_at,
            error_code=crash_error_code,
            error_detail=str(error_detail)[:2000],
            revision=KbIngestRun.revision + 1,
            update_time=now,
            update_timestamp=now_ts,
        )
        .execution_options(synchronize_session="fetch")
    )
    cas_result = cast(CursorResult[Any], await db.execute(cas_stmt))
    if (cas_result.rowcount or 0) != 1:
        if auto_commit:
            await db.rollback()
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STALE_EPOCH_FENCED,
            reason="crash_cas_zero_rows",
            error_code="CRASH_CAS_CONFLICT",
            stage="record_worker_crash_attempt",
            retryable=False,
            trace_id=trace_id,
        )

    await discard_unreleased_build(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        build_uid=expected_build_uid,
        clock=clock,
        auto_commit=False,
    )

    after_audit: dict[str, Any] = {
        "run_status": next_run_status,
        "crash_count": next_crash_count,
        "discarded_build_uid": expected_build_uid,
        "next_retry_at": next_retry_at.isoformat() if next_retry_at is not None else None,
    }
    if is_poisoned:
        after_audit.update(
            {
                "alert": True,
                "alert_code": "INGEST_RUN_POISONED",
                "alert_severity": "critical",
            },
        )
        logger.error(
            f"[ALERT][INGEST_RUN_POISONED] 连续 {next_crash_count} 次崩溃触发毒丸隔离: "
            f"tenant_id={tenant_id}, kb_id={kb_id}, run_uid={run_uid}, discarded_build_uid={expected_build_uid}",
        )

    await record_audit_log(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        domain="ingestion",
        command="record_worker_crash_attempt",
        actor=actor,
        resource_type="ingest_run",
        resource_uid=run_uid,
        before_state={
            "run_status": IngestRunStatus.RUNNING.value,
            "run_epoch": expected_epoch,
            "build_uid": expected_build_uid,
            "crash_count": observed_crash_count,
        },
        after_state=after_audit,
        reason="连续 4 次崩溃触发 POISONED 隔离并告警" if is_poisoned else "Worker 未捕获异常崩溃并进入退避重试",
        trace_id=trace_id,
        auto_commit=False,
    )
    await notify_ingest_slot_freed_in_tx(db, run_uid)

    if auto_commit:
        await db.commit()
        if is_poisoned:
            await publish_ingest_run_terminal_notification(run_uid, IngestRunStatus.POISONED.value)

    return TransitionResult(
        applied=True,
        reason="worker_crash_recorded",
        error_code=crash_error_code,
        stage="record_worker_crash_attempt",
        retryable=not is_poisoned,
        trace_id=trace_id,
        data=ReclaimAttemptResult(
            run_uid=run_uid,
            previous_status=IngestRunStatus.RUNNING.value,
            next_status=next_run_status,
            crash_count=next_crash_count,
            discarded_build_uid=expected_build_uid,
            next_retry_at=next_retry_at.isoformat() if next_retry_at is not None else None,
        ),
    )


async def enqueue_due_retry(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    run_uid: str,
    actor: str = "reconciler",
    trace_id: str | None = None,
    clock: Clock = default_clock,
    auto_commit: bool = True,
) -> TransitionResult[EnqueueRetryResult]:
    """退避到期任务重新入队：严格校验 RETRY_WAIT、已到期且目标文档有效，幂等补投一条派发事件。"""
    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())
    is_pg = await _is_postgresql(db)

    run_stmt = select(KbIngestRun).where(
        KbIngestRun.tenant_id == tenant_id,
        KbIngestRun.kb_id == kb_id,
        KbIngestRun.run_uid == run_uid,
    )
    if is_pg:
        run_stmt = run_stmt.with_for_update()
    run = (await db.execute(run_stmt)).scalar_one_or_none()
    if run is None:
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason="run_not_found",
            error_code="RUN_NOT_FOUND",
            stage="enqueue_due_retry",
            retryable=False,
            trace_id=trace_id,
        )

    dedup_key = f"dispatch:{tenant_id}:{kb_id}:{run_uid}:retry:{int(run.run_epoch)}"
    if run.run_status == IngestRunStatus.QUEUED.value:
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.REPLAY_IDEMPOTENT,
            reason="already_queued",
            trace_id=trace_id,
            data=EnqueueRetryResult(
                run_uid=run_uid,
                run_status=IngestRunStatus.QUEUED.value,
                outbox_dedup_key=dedup_key,
                outbox_created=False,
            ),
        )

    lineage = await evaluate_supersession_and_lineage(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=run.doc_uid,
        clock=clock,
    )
    target_invalid = lineage is None or lineage.is_deleted or lineage.is_abolished_or_superseded
    backoff_due = run.next_retry_at is not None and normalize_clock_time(run.next_retry_at) <= now

    if not evaluate_due_retry_enqueue_contract(
        run_status=str(run.run_status),
        retry_backoff_due=backoff_due,
        target_doc_deleted_or_superseded=target_invalid,
    ):
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason="retry_not_due_or_target_invalid",
            error_code="RETRY_NOT_ELIGIBLE",
            stage="enqueue_due_retry",
            retryable=False,
            trace_id=trace_id,
        )

    cas_stmt = (
        update(KbIngestRun)
        .where(
            KbIngestRun.tenant_id == tenant_id,
            KbIngestRun.kb_id == kb_id,
            KbIngestRun.run_uid == run_uid,
            KbIngestRun.run_status == IngestRunStatus.RETRY_WAIT.value,
            KbIngestRun.next_retry_at.is_not(None),
            KbIngestRun.next_retry_at <= now,
        )
        .values(
            run_status=IngestRunStatus.QUEUED.value,
            current_stage="queued",
            next_retry_at=None,
            revision=KbIngestRun.revision + 1,
            update_time=now,
            update_timestamp=now_ts,
        )
        .execution_options(synchronize_session="fetch")
    )
    cas_result = cast(CursorResult[Any], await db.execute(cas_stmt))
    if (cas_result.rowcount or 0) != 1:
        if auto_commit:
            await db.rollback()
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.REPLAY_IDEMPOTENT,
            reason="enqueue_retry_cas_zero_rows",
            trace_id=trace_id,
        )

    _, created = await enqueue_outbox_event_in_tx(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=run.doc_uid,
        doc_version=int(run.doc_version),
        build_uid=None,
        event_type=OutboxEventType.DISPATCH_INGEST,
        dedup_key=dedup_key,
        payload_json={
            "action": "dispatch_ingest_run_retry",
            "run_uid": run_uid,
            "doc_uid": run.doc_uid,
            "doc_version": int(run.doc_version),
            "generation": int(run.generation),
            "release_code": run.release_code,
            "retry_after_epoch": int(run.run_epoch),
            "priority": run.priority,
            "batch_uid": run.batch_uid,
            "trace_id": trace_id,
        },
        clock=clock,
        auto_commit=False,
    )

    await record_audit_log(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        domain="ingestion",
        command="enqueue_due_retry",
        actor=actor,
        resource_type="ingest_run",
        resource_uid=run_uid,
        before_state={
            "run_status": IngestRunStatus.RETRY_WAIT.value,
            "run_epoch": int(run.run_epoch),
        },
        after_state={
            "run_status": IngestRunStatus.QUEUED.value,
            "outbox_dedup_key": dedup_key,
            "outbox_created": created,
        },
        reason="退避到期重新入队并补投派发事件",
        trace_id=trace_id,
        auto_commit=False,
    )

    if auto_commit:
        await db.commit()

    return TransitionResult(
        applied=True,
        reason="retry_enqueued",
        trace_id=trace_id,
        data=EnqueueRetryResult(
            run_uid=run_uid,
            run_status=IngestRunStatus.QUEUED.value,
            outbox_dedup_key=dedup_key,
            outbox_created=created,
        ),
    )


async def cancel_or_supersede_run(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    run_uid: str,
    target_status: IngestRunStatus = IngestRunStatus.CANCELLED,
    superseded_by_run_uid: str | None = None,
    actor: str = "operator",
    reason: str | None = None,
    trace_id: str | None = None,
    clock: Clock = default_clock,
    auto_commit: bool = True,
) -> TransitionResult[KbIngestRun]:
    """取消或取代非终态入库任务；已成功任务返回 409/40921 冲突，并与发布遵循一致锁序避免死锁。"""
    if target_status not in {IngestRunStatus.CANCELLED, IngestRunStatus.SUPERSEDED}:
        raise TransitionConflictError(
            detail=f"cancel_or_supersede_run 仅支持目标态 CANCELLED 或 SUPERSEDED，当前: {target_status.value}",
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            status_code=400,
            custom_code=40020,
            error_code="INVALID_CANCEL_TARGET",
            stage="cancel_or_supersede_run",
            retryable=False,
            trace_id=trace_id,
        )

    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())
    is_pg = await _is_postgresql(db)

    run_peek = (
        await db.execute(
            select(KbIngestRun.doc_uid).where(
                KbIngestRun.tenant_id == tenant_id,
                KbIngestRun.kb_id == kb_id,
                KbIngestRun.run_uid == run_uid,
            ),
        )
    ).scalar_one_or_none()
    if run_peek is None:
        raise TransitionConflictError(
            detail=f"入库任务不存在: run_uid={run_uid}",
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            status_code=404,
            custom_code=40420,
            error_code="RUN_NOT_FOUND",
            stage="cancel_or_supersede_run",
            retryable=False,
            trace_id=trace_id,
        )

    # 遵循全局锁序 KbDocument -> KbIngestRun，避免与 publish_verified_build 交叉锁死锁。
    if is_pg:
        await db.execute(
            select(KbDocument.id)
            .where(
                KbDocument.tenant_id == tenant_id,
                KbDocument.kb_id == kb_id,
                KbDocument.doc_uid == str(run_peek),
            )
            .with_for_update(),
        )

    run_stmt = select(KbIngestRun).where(
        KbIngestRun.tenant_id == tenant_id,
        KbIngestRun.kb_id == kb_id,
        KbIngestRun.run_uid == run_uid,
    )
    if is_pg:
        run_stmt = run_stmt.with_for_update()
    run = (await db.execute(run_stmt)).scalar_one_or_none()
    if run is None:
        raise TransitionConflictError(
            detail=f"入库任务不存在: run_uid={run_uid}",
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            status_code=404,
            custom_code=40420,
            error_code="RUN_NOT_FOUND",
            stage="cancel_or_supersede_run",
            retryable=False,
            trace_id=trace_id,
        )

    current_status = str(run.run_status)
    target_value = target_status.value
    if current_status == target_value:
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.REPLAY_IDEMPOTENT,
            reason="already_cancelled_or_superseded",
            trace_id=trace_id,
            data=run,
        )

    if current_status == IngestRunStatus.SUCCEEDED.value:
        if auto_commit:
            await db.rollback()
        raise TransitionConflictError(
            detail=f"任务已发布成功，禁止取消或取代: run_uid={run_uid}",
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            status_code=409,
            custom_code=40921,
            error_code="RUN_ALREADY_SUCCEEDED",
            stage="cancel_or_supersede_run",
            retryable=False,
            trace_id=trace_id,
        )

    if current_status not in _NON_TERMINAL_RUN_STATUSES:
        if auto_commit:
            await db.rollback()
        raise TransitionConflictError(
            detail=f"终态任务不允许取消或取代: run_uid={run_uid}, status={current_status}",
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            status_code=409,
            custom_code=40922,
            error_code="RUN_TERMINAL_CONFLICT",
            stage="cancel_or_supersede_run",
            retryable=False,
            trace_id=trace_id,
        )

    next_stage = "cancelled" if target_status == IngestRunStatus.CANCELLED else "superseded"
    cas_stmt = (
        update(KbIngestRun)
        .where(
            KbIngestRun.tenant_id == tenant_id,
            KbIngestRun.kb_id == kb_id,
            KbIngestRun.run_uid == run_uid,
            KbIngestRun.run_status.in_(_NON_TERMINAL_RUN_STATUSES),
        )
        .values(
            run_status=target_value,
            current_stage=next_stage,
            superseded_by_run_uid=superseded_by_run_uid,
            worker_owner=None,
            lease_expires_at=None,
            next_retry_at=None,
            revision=KbIngestRun.revision + 1,
            update_time=now,
            update_timestamp=now_ts,
        )
        .execution_options(synchronize_session="fetch")
    )
    cas_result = cast(CursorResult[Any], await db.execute(cas_stmt))
    if (cas_result.rowcount or 0) != 1:
        if auto_commit:
            await db.rollback()
        raise TransitionConflictError(
            detail=f"取消或取代任务 CAS 竞争失败: run_uid={run_uid}",
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            status_code=409,
            custom_code=40921,
            error_code="RUN_CANCEL_CAS_CONFLICT",
            stage="cancel_or_supersede_run",
            retryable=False,
            trace_id=trace_id,
        )

    discarded_build_uid: str | None = None
    if run.build_uid:
        discarded = await discard_unreleased_build(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            build_uid=run.build_uid,
            clock=clock,
            auto_commit=False,
        )
        if discarded:
            discarded_build_uid = run.build_uid

    await record_audit_log(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        domain="ingestion",
        command="cancel_or_supersede_run",
        actor=actor,
        resource_type="ingest_run",
        resource_uid=run_uid,
        before_state={
            "run_status": current_status,
            "build_uid": run.build_uid,
        },
        after_state={
            "run_status": target_value,
            "superseded_by_run_uid": superseded_by_run_uid,
            "discarded_build_uid": discarded_build_uid,
        },
        reason=reason or ("主动取消入库任务" if target_status == IngestRunStatus.CANCELLED else "新目标取代旧入库任务"),
        trace_id=trace_id,
        auto_commit=False,
    )
    if current_status in (IngestRunStatus.RUNNING.value, IngestRunStatus.QUEUED.value):
        await notify_ingest_slot_freed_in_tx(db, run_uid)

    if auto_commit:
        await db.commit()
        await publish_ingest_run_terminal_notification(run_uid, target_value)
    updated = (
        await db.execute(
            select(KbIngestRun).where(
                KbIngestRun.tenant_id == tenant_id,
                KbIngestRun.kb_id == kb_id,
                KbIngestRun.run_uid == run_uid,
            ),
        )
    ).scalar_one()
    return TransitionResult(
        applied=True,
        reason=f"run_{next_stage}",
        trace_id=trace_id,
        data=updated,
    )


async def create_manual_retry_run(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    parent_run_uid: str,
    actor: str = "operator",
    reason: str | None = None,
    idempotency_key: str | None = None,
    trace_id: str | None = None,
    clock: Clock = default_clock,
    auto_commit: bool = True,
) -> TransitionResult[KbIngestRun]:
    """针对终态失败/隔离/取消任务创建关联新 QUEUED 任务（parent_run_uid），严禁原地改写旧终态任务。"""
    parent_run = (
        await db.execute(
            select(KbIngestRun).where(
                KbIngestRun.tenant_id == tenant_id,
                KbIngestRun.kb_id == kb_id,
                KbIngestRun.run_uid == parent_run_uid,
            ),
        )
    ).scalar_one_or_none()
    if parent_run is None:
        raise TransitionConflictError(
            detail=f"原入库任务不存在: parent_run_uid={parent_run_uid}",
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            status_code=404,
            custom_code=40420,
            error_code="RUN_NOT_FOUND",
            stage="create_manual_retry_run",
            retryable=False,
            trace_id=trace_id,
        )

    cleaned_key = idempotency_key.strip() if isinstance(idempotency_key, str) and idempotency_key.strip() else None
    if cleaned_key is not None:
        existing_children = list(
            (
                await db.execute(
                    select(KbIngestRun)
                    .where(
                        KbIngestRun.tenant_id == tenant_id,
                        KbIngestRun.kb_id == kb_id,
                        KbIngestRun.parent_run_uid == parent_run.run_uid,
                    )
                    .order_by(KbIngestRun.id.desc()),
                )
            )
            .scalars()
            .all(),
        )
        for child in existing_children:
            cp = child.checkpoint_json if isinstance(child.checkpoint_json, dict) else {}
            if cp.get("retry_idempotency_key") == cleaned_key:
                return TransitionResult(
                    applied=False,
                    conflict_kind=TransitionConflictKind.REPLAY_IDEMPOTENT,
                    reason="manual_retry_idempotent_hit",
                    stage="create_manual_retry_run",
                    retryable=False,
                    trace_id=trace_id,
                    data=child,
                )

    if str(parent_run.run_status) not in _MANUAL_RETRYABLE_STATUSES:
        raise TransitionConflictError(
            detail=f"仅 FAILED/POISONED/CANCELLED 终态任务允许人工重试，当前: {parent_run.run_status}",
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            status_code=409,
            custom_code=40923,
            error_code="RUN_NOT_RETRYABLE",
            stage="create_manual_retry_run",
            retryable=False,
            trace_id=trace_id,
        )

    lineage = await evaluate_supersession_and_lineage(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=parent_run.doc_uid,
        clock=clock,
    )
    if lineage is None or lineage.is_deleted or lineage.is_abolished_or_superseded:
        raise TransitionConflictError(
            detail=f"目标文档已删除或废止，禁止人工重试: doc_uid={parent_run.doc_uid}",
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            status_code=409,
            custom_code=40924,
            error_code="DOC_DELETED_OR_SUPERSEDED",
            stage="create_manual_retry_run",
            retryable=False,
            trace_id=trace_id,
        )

    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())
    new_run_uid = generate_uuid7()
    retry_checkpoint: dict[str, Any] | None = None
    if cleaned_key is not None or reason:
        retry_checkpoint = {
            "retry_of_run_uid": parent_run.run_uid,
            "operator": actor,
            "reason": reason or "人工发起关联重试任务",
        }
        if cleaned_key is not None:
            retry_checkpoint["retry_idempotency_key"] = cleaned_key

    new_run = KbIngestRun(
        run_uid=new_run_uid,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=parent_run.doc_uid,
        doc_version=int(parent_run.doc_version),
        generation=int(parent_run.generation),
        release_code=parent_run.release_code,
        build_uid=None,
        plan_digest=parent_run.plan_digest,
        run_epoch=0,
        run_status=IngestRunStatus.QUEUED.value,
        current_stage="queued",
        worker_owner=None,
        heartbeat_time=None,
        lease_expires_at=None,
        next_retry_at=None,
        crash_count=0,
        outcome=None,
        warnings_json=None,
        superseded_by_run_uid=None,
        parent_run_uid=parent_run.run_uid,
        priority=parent_run.priority,
        batch_uid=parent_run.batch_uid,
        checkpoint_json=retry_checkpoint,
        error_code=None,
        error_detail=None,
        revision=1,
        create_time=now,
        update_time=now,
        create_timestamp=now_ts,
        update_timestamp=now_ts,
        is_deleted=0,
        status=1,
    )
    db.add(new_run)
    try:
        await db.flush()
    except IntegrityError as exc:
        if auto_commit:
            await db.rollback()
        raise TransitionConflictError(
            detail=f"该文档版本与代际已存在进行中的入库任务: doc_uid={parent_run.doc_uid}",
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            status_code=409,
            custom_code=40931,
            error_code="ACTIVE_TARGET_RUN_CONFLICT",
            stage="create_manual_retry_run",
            retryable=False,
            trace_id=trace_id,
        ) from exc

    await enqueue_outbox_event_in_tx(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=parent_run.doc_uid,
        doc_version=int(parent_run.doc_version),
        build_uid=None,
        event_type=OutboxEventType.DISPATCH_INGEST,
        dedup_key=f"dispatch:{tenant_id}:{kb_id}:{new_run_uid}:attempt:0",
        payload_json={
            "action": "dispatch_manual_retry_run",
            "run_uid": new_run_uid,
            "parent_run_uid": parent_run.run_uid,
            "priority": new_run.priority,
            "batch_uid": new_run.batch_uid,
            "doc_uid": parent_run.doc_uid,
            "doc_version": int(parent_run.doc_version),
            "generation": int(parent_run.generation),
            "release_code": parent_run.release_code,
            "trace_id": trace_id,
        },
        clock=clock,
        auto_commit=False,
    )

    await record_audit_log(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        domain="ingestion",
        command="create_manual_retry_run",
        actor=actor,
        resource_type="ingest_run",
        resource_uid=new_run_uid,
        idempotency_key=cleaned_key,
        before_state={
            "parent_run_uid": parent_run.run_uid,
            "parent_run_status": str(parent_run.run_status),
        },
        after_state={
            "run_uid": new_run_uid,
            "parent_run_uid": parent_run.run_uid,
            "run_status": IngestRunStatus.QUEUED.value,
            "build_uid": None,
        },
        reason=reason or "人工发起关联重试任务",
        trace_id=trace_id,
        auto_commit=False,
    )

    if auto_commit:
        await db.commit()
    return TransitionResult(
        applied=True,
        reason="manual_retry_created",
        trace_id=trace_id,
        data=new_run,
    )


async def get_run_and_document_view(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    generation: int | None = None,
    run_uid: str | None = None,
    trace_id: str | None = None,
) -> dict[str, Any] | None:
    """只读派生文档生命周期、生效指针、可见性与最新任务结构化视图（绝不执行写操作）。"""
    doc = (
        await db.execute(
            select(KbDocument).where(
                KbDocument.tenant_id == tenant_id,
                KbDocument.kb_id == kb_id,
                KbDocument.doc_uid == doc_uid,
            ),
        )
    ).scalar_one_or_none()
    if doc is None:
        return None

    target_gen = generation
    if target_gen is None:
        binding_gen = (
            await db.execute(
                select(KbBinding.active_generation).where(
                    KbBinding.tenant_id == tenant_id,
                    KbBinding.kb_id == kb_id,
                ),
            )
        ).scalar_one_or_none()
        target_gen = int(binding_gen) if binding_gen is not None else 1

    pointer = (
        await db.execute(
            select(KbActivePointer).where(
                KbActivePointer.tenant_id == tenant_id,
                KbActivePointer.kb_id == kb_id,
                KbActivePointer.doc_uid == doc_uid,
                KbActivePointer.generation == target_gen,
            ),
        )
    ).scalar_one_or_none()

    if run_uid is not None:
        latest_run = (
            await db.execute(
                select(KbIngestRun).where(
                    KbIngestRun.tenant_id == tenant_id,
                    KbIngestRun.kb_id == kb_id,
                    KbIngestRun.run_uid == run_uid,
                ),
            )
        ).scalar_one_or_none()
    else:
        latest_run = (
            await db.execute(
                select(KbIngestRun)
                .where(
                    KbIngestRun.tenant_id == tenant_id,
                    KbIngestRun.kb_id == kb_id,
                    KbIngestRun.doc_uid == doc_uid,
                )
                .order_by(KbIngestRun.id.desc())
                .limit(1),
            )
        ).scalar_one_or_none()

    active_build_uid = pointer.active_build_uid if pointer is not None else None
    active_version = int(pointer.active_doc_version) if pointer is not None else int(doc.active_version)
    lifecycle_status = str(doc.lifecycle_status)
    visible = lifecycle_status == DocumentLifecycleStatus.ACTIVE.value and active_build_uid is not None and active_version > 0

    latest_run_view: dict[str, Any] | None = None
    if latest_run is not None:
        latest_run_view = {
            "run_uid": latest_run.run_uid,
            "tenant_id": latest_run.tenant_id,
            "kb_id": latest_run.kb_id,
            "doc_uid": latest_run.doc_uid,
            "doc_version": int(latest_run.doc_version),
            "generation": int(latest_run.generation),
            "release_code": latest_run.release_code,
            "build_uid": latest_run.build_uid,
            "run_epoch": int(latest_run.run_epoch),
            "run_status": str(latest_run.run_status),
            "outcome": latest_run.outcome,
            "current_stage": str(latest_run.current_stage),
            "stage": str(latest_run.current_stage),
            "checkpoint": latest_run.checkpoint_json,
            "error_code": latest_run.error_code,
            "error_detail": latest_run.error_detail,
            "progress_pct": 100 if latest_run.run_status == IngestRunStatus.SUCCEEDED.value else 0,
            "warnings": list(latest_run.warnings_json or []),
            "retryable": _is_run_retryable(latest_run),
            "trace_id": trace_id,
            "parent_run_uid": latest_run.parent_run_uid,
            "superseded_by_run_uid": latest_run.superseded_by_run_uid,
            "crash_count": int(latest_run.crash_count),
            "ingest_status": derive_document_ingest_status(latest_run, active_version=active_version),
        }

    return {
        "doc_uid": doc.doc_uid,
        "tenant_id": doc.tenant_id,
        "kb_id": doc.kb_id,
        "generation": target_gen,
        "lifecycle_status": lifecycle_status,
        "latest_version": int(doc.latest_version),
        "active_version": active_version,
        "active_build_uid": active_build_uid,
        "visible": visible,
        "ingest_status": derive_document_ingest_status(latest_run, active_version=active_version),
        "latest_run": latest_run_view,
    }


__all__ = [
    "INGEST_DONE_CHANNEL_PREFIX",
    "AcceptSubmissionResult",
    "ClaimRunResult",
    "EnqueueRetryResult",
    "ReclaimAttemptResult",
    "accept_submission",
    "cancel_or_supersede_run",
    "claim_run",
    "create_manual_retry_run",
    "derive_document_ingest_status",
    "enqueue_due_retry",
    "fail_run_permanently",
    "get_run_and_document_view",
    "publish_ingest_run_terminal_notification",
    "reclaim_corrupted_unbuilt_run",
    "reclaim_expired_attempt",
    "renew_lease_and_progress",
    "report_transient_failure",
]
