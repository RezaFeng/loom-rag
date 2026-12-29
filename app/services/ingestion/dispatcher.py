# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 21:05:00
# @Author  : yangyuexiong
# @File    : dispatcher.py
"""入库任务统一 PG 派发器、ID-only 消息契约与过期租约/丢失消息对账器（PR06）。"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

from loguru import logger
from sqlalchemy import or_, select

from app.core.enums import (
    DocumentLifecycleStatus,
    IngestRunStatus,
    OutboxEventType,
    OutboxTargetStatus,
)
from app.core.transitions import Clock, default_clock, normalize_clock_time
from app.models.document import KbDocument, KbIngestRun
from app.models.outbox import KbOutboxEvent
from app.services.access.service import record_audit_log
from app.services.ingestion.transitions import (
    enqueue_due_retry,
    reclaim_expired_attempt,
)
from app.services.publication.mutations import (
    ClaimedDispatchEvent,
    claim_pending_dispatch_ingest_outbox_batch,
    enqueue_outbox_event_in_tx,
    settle_ingest_dispatch_claim,
)

INGEST_DISPATCH_SCHEMA_VERSION = "ingest_dispatch/v1"
QUEUE_P1_FASTTRACK = "p1_fasttrack"
QUEUE_P2_BULK = "p2_bulk"
ALLOWED_INGEST_QUEUES: frozenset[str] = frozenset({QUEUE_P1_FASTTRACK, QUEUE_P2_BULK})
ALLOWED_DISPATCH_PAYLOAD_KEYS: frozenset[str] = frozenset(
    {
        "schema_version",
        "run_uid",
        "tenant_id",
        "kb_id",
        "doc_uid",
        "doc_version",
        "generation",
        "queue",
    },
)


@dataclass(frozen=True, slots=True)
class IngestDispatchMessage:
    """严格 ID-only 的入库 Celery 派发消息契约（严禁携带原件字节、正文或 ORM 对象）。"""

    run_uid: str
    tenant_id: str
    kb_id: str
    doc_uid: str
    doc_version: int
    generation: int
    queue: str = QUEUE_P1_FASTTRACK
    schema_version: str = INGEST_DISPATCH_SCHEMA_VERSION

    def __post_init__(self) -> None:
        """校验受控标识字段、版本号与目标队列合法性。"""
        if self.schema_version != INGEST_DISPATCH_SCHEMA_VERSION:
            raise ValueError(f"不支持的派发消息 schema_version: {self.schema_version!r}")
        for field_name, value in (
            ("run_uid", self.run_uid),
            ("tenant_id", self.tenant_id),
            ("kb_id", self.kb_id),
            ("doc_uid", self.doc_uid),
        ):
            if not isinstance(value, str) or not value.strip() or len(value) > 128:
                raise ValueError(f"派发消息字段 {field_name} 非法: {value!r}")
        if not isinstance(self.doc_version, int) or isinstance(self.doc_version, bool) or self.doc_version < 1:
            raise ValueError(f"派发消息 doc_version 非法: {self.doc_version!r}")
        if not isinstance(self.generation, int) or isinstance(self.generation, bool) or self.generation < 1:
            raise ValueError(f"派发消息 generation 非法: {self.generation!r}")
        if self.queue not in ALLOWED_INGEST_QUEUES:
            raise ValueError(f"派发消息目标队列不在受控范围内: {self.queue!r}")

    def to_payload(self) -> dict[str, Any]:
        """序列化为严格受控 8 字段 JSON 字典。"""
        return {
            "schema_version": self.schema_version,
            "run_uid": self.run_uid,
            "tenant_id": self.tenant_id,
            "kb_id": self.kb_id,
            "doc_uid": self.doc_uid,
            "doc_version": self.doc_version,
            "generation": self.generation,
            "queue": self.queue,
        }

    @classmethod
    def from_payload(cls, payload: Mapping[str, Any]) -> IngestDispatchMessage:
        """从反序列化字典构造并严格校验 ID-only 派发消息，拒绝未知或大载荷字段。"""
        if not isinstance(payload, Mapping):
            raise ValueError("派发消息载荷必须为映射对象")
        keys = set(payload.keys())
        extra = keys - ALLOWED_DISPATCH_PAYLOAD_KEYS
        if extra:
            raise ValueError(f"派发消息包含禁止的扩展字段: {sorted(extra)}")
        missing = ALLOWED_DISPATCH_PAYLOAD_KEYS - keys
        if missing:
            raise ValueError(f"派发消息缺少必需字段: {sorted(missing)}")
        return cls(
            schema_version=str(payload["schema_version"]),
            run_uid=str(payload["run_uid"]),
            tenant_id=str(payload["tenant_id"]),
            kb_id=str(payload["kb_id"]),
            doc_uid=str(payload["doc_uid"]),
            doc_version=int(payload["doc_version"]),
            generation=int(payload["generation"]),
            queue=str(payload["queue"]),
        )


DispatchCallable = Callable[[IngestDispatchMessage], Awaitable[str]]
SessionFactory = Callable[[], Any]


def build_dispatch_message_from_outbox(event: ClaimedDispatchEvent) -> IngestDispatchMessage:
    """将已认领的 DISPATCH_INGEST 发件箱事件转换为严格 ID-only 派发消息。"""
    payload = event.payload_json
    run_uid = str(payload.get("run_uid") or "").strip()
    if not run_uid:
        raise ValueError(f"DISPATCH_INGEST 发件箱事件缺少 run_uid: event_id={event.event_id}")
    generation = int(payload.get("generation") or 1)
    raw_queue = str(payload.get("queue") or "").strip()
    if raw_queue in ALLOWED_INGEST_QUEUES:
        queue = raw_queue
    elif payload.get("is_bulk") or payload.get("action") == "dispatch_ingest_run_retry":
        queue = QUEUE_P2_BULK
    else:
        queue = QUEUE_P1_FASTTRACK
    return IngestDispatchMessage(
        schema_version=INGEST_DISPATCH_SCHEMA_VERSION,
        run_uid=run_uid,
        tenant_id=event.tenant_id,
        kb_id=event.kb_id,
        doc_uid=event.doc_uid,
        doc_version=event.doc_version,
        generation=generation,
        queue=queue,
    )


async def dispatch_pending_ingest_outbox(
    session_factory: SessionFactory,
    *,
    dispatch_fn: DispatchCallable,
    batch_size: int = 50,
    lease_seconds: int = 15,
    retry_delay_seconds: int = 5,
    max_retries: int = 5,
    clock: Clock = default_clock,
) -> dict[str, Any]:
    """短租约认领 DISPATCH_INGEST 发件箱并在 PG 事务外投递 ID-only Celery 消息。"""
    async with session_factory() as claim_db:
        claimed_events = await claim_pending_dispatch_ingest_outbox_batch(
            claim_db,
            batch_size=batch_size,
            lease_seconds=lease_seconds,
            max_retries=max_retries,
            clock=clock,
        )

    dispatched_tasks: list[dict[str, Any]] = []
    failed_dispatches: list[dict[str, Any]] = []

    stale_receipts = 0
    for event in claimed_events:
        failure: str | None = None
        task_id = ""
        try:
            message = build_dispatch_message_from_outbox(event)
            task_id = await dispatch_fn(message)
        except Exception as exc:  # noqa: BLE001
            failure = str(exc) or type(exc).__name__

        async with session_factory() as receipt_db:
            applied = await settle_ingest_dispatch_claim(
                receipt_db,
                event=event,
                error_message=failure,
                retry_delay_seconds=retry_delay_seconds,
                max_retries=max_retries,
                clock=clock,
            )
        if not applied:
            stale_receipts += 1
            logger.warning("忽略迟到派发回执: event_id={}, token={}, failure={}", event.event_id, event.dispatch_token, failure is not None)
            continue
        details = {"event_id": event.event_id, "doc_uid": event.doc_uid, "run_uid": str(event.payload_json.get("run_uid") or "")}
        if failure is not None:
            failed_dispatches.append({**details, "error": failure})
        else:
            dispatched_tasks.append({**details, "queue": message.queue, "task_id": task_id})

    return {
        "claimed": len(claimed_events),
        "dispatched": len(dispatched_tasks),
        "failed": len(failed_dispatches),
        "stale_receipts": stale_receipts,
        "dispatched_tasks": dispatched_tasks,
        "failed_dispatches": failed_dispatches,
    }


async def reconcile_ingest_runs(
    session_factory: SessionFactory,
    *,
    batch_size: int = 50,
    stale_queued_seconds: int = 60,
    retry_delay_seconds: int = 0,
    broker_idle: bool,
    clock: Clock = default_clock,
) -> dict[str, Any]:
    """每类最多处理一批，锁定候选后仅在数据库内登记待派发事件。"""
    if batch_size < 1:
        raise ValueError("batch_size 必须大于等于 1")
    now = normalize_clock_time(clock())
    stale_after = timedelta(seconds=max(1, stale_queued_seconds))
    queued_cutoff = now - stale_after
    active_dispatch = (
        select(KbOutboxEvent.id)
        .where(
            KbOutboxEvent.dispatch_run_uid == KbIngestRun.run_uid,
            KbOutboxEvent.target_status.in_((OutboxTargetStatus.PENDING.value, OutboxTargetStatus.IN_FLIGHT.value, OutboxTargetStatus.RETRY_WAIT.value)),
        )
        .exists()
    )
    delivery = select(KbOutboxEvent.id).where(
        KbOutboxEvent.dispatch_run_uid == KbIngestRun.run_uid,
        KbOutboxEvent.target_status == OutboxTargetStatus.DELIVERED.value,
    )
    if broker_idle:
        delivery = delivery.where(KbOutboxEvent.update_time > queued_cutoff)
    protected_delivery = delivery.exists()
    valid_document = (
        select(KbDocument.id)
        .where(
            KbDocument.doc_uid == KbIngestRun.doc_uid,
            KbDocument.tenant_id == KbIngestRun.tenant_id,
            KbDocument.kb_id == KbIngestRun.kb_id,
            KbDocument.lifecycle_status.notin_(
                (DocumentLifecycleStatus.DELETED.value, DocumentLifecycleStatus.ABOLISHED.value, DocumentLifecycleStatus.SUPERSEDED_CASCADE.value)
            ),
        )
        .exists()
    )
    reclaimed_run_uids: list[str] = []
    reconciled_doc_uids: set[str] = set()
    requeued_doc_uids: set[str] = set()
    poisoned_doc_uids: set[str] = set()
    redriven_run_uids: list[str] = []

    async with session_factory() as db, db.begin():
        expired = await db.scalars(
            select(KbIngestRun)
            .where(KbIngestRun.run_status == IngestRunStatus.RUNNING.value, KbIngestRun.lease_expires_at <= now, KbIngestRun.build_uid.is_not(None))
            .order_by(KbIngestRun.lease_expires_at, KbIngestRun.id)
            .limit(batch_size)
            .with_for_update(skip_locked=True),
        )
        for run in expired:
            if run.build_uid is None:
                continue
            reclaimed = await reclaim_expired_attempt(
                db,
                tenant_id=run.tenant_id,
                kb_id=run.kb_id,
                run_uid=run.run_uid,
                expected_epoch=run.run_epoch,
                expected_build_uid=run.build_uid,
                retry_delay_seconds=retry_delay_seconds,
                clock=lambda: now,
                auto_commit=False,
            )
            if reclaimed.applied and reclaimed.data is not None:
                reclaimed_run_uids.append(run.run_uid)
                reconciled_doc_uids.add(run.doc_uid)
                if reclaimed.data.next_status == IngestRunStatus.POISONED.value:
                    poisoned_doc_uids.add(run.doc_uid)

    async with session_factory() as db, db.begin():
        due = await db.scalars(
            select(KbIngestRun)
            .where(KbIngestRun.run_status == IngestRunStatus.RETRY_WAIT.value, KbIngestRun.next_retry_at <= now, valid_document)
            .order_by(KbIngestRun.next_retry_at, KbIngestRun.id)
            .limit(batch_size)
            .with_for_update(skip_locked=True),
        )
        for run in due:
            enqueued = await enqueue_due_retry(db, tenant_id=run.tenant_id, kb_id=run.kb_id, run_uid=run.run_uid, clock=lambda: now, auto_commit=False)
            if enqueued.applied:
                reconciled_doc_uids.add(run.doc_uid)
                requeued_doc_uids.add(run.doc_uid)

    async with session_factory() as db, db.begin():
        stale = await db.scalars(
            select(KbIngestRun)
            .where(
                KbIngestRun.run_status == IngestRunStatus.QUEUED.value,
                KbIngestRun.update_time <= queued_cutoff,
                or_(KbIngestRun.next_redrive_at.is_(None), KbIngestRun.next_redrive_at <= now),
                valid_document,
                ~active_dispatch,
                ~protected_delivery,
            )
            .order_by(KbIngestRun.update_time, KbIngestRun.id)
            .limit(batch_size)
            .with_for_update(skip_locked=True),
        )
        for run in stale:
            generation = run.redrive_generation + 1
            run.redrive_generation = generation
            run.next_redrive_at = now + stale_after * (2 ** min(generation, 6))
            run.update_time = now
            dedup_key = f"redrive:{run.run_uid}:{generation}"
            await enqueue_outbox_event_in_tx(
                db,
                tenant_id=run.tenant_id,
                kb_id=run.kb_id,
                doc_uid=run.doc_uid,
                doc_version=run.doc_version,
                event_type=OutboxEventType.DISPATCH_INGEST,
                dedup_key=dedup_key,
                payload_json={"action": "redrive_ingest_run", "run_uid": run.run_uid, "generation": run.generation, "queue": QUEUE_P2_BULK},
                clock=lambda: now,
            )
            await record_audit_log(
                db,
                tenant_id=run.tenant_id,
                kb_id=run.kb_id,
                domain="ingestion",
                command="redrive_ingest_run",
                actor="reconciler",
                resource_type="ingest_run",
                resource_uid=run.run_uid,
                idempotency_key=dedup_key,
                after_state={"redrive_generation": generation, "next_redrive_at": run.next_redrive_at.isoformat()},
                reason="滞留且没有在途或近期投递事件",
            )
            redriven_run_uids.append(run.run_uid)
            reconciled_doc_uids.add(run.doc_uid)
            requeued_doc_uids.add(run.doc_uid)

    return {
        "reconciled_count": len(reconciled_doc_uids),
        "doc_uids": sorted(reconciled_doc_uids),
        "reclaimed_run_uids": reclaimed_run_uids,
        "requeued_count": len(requeued_doc_uids),
        "requeued_doc_uids": sorted(requeued_doc_uids),
        "poisoned_count": len(poisoned_doc_uids),
        "poisoned_doc_uids": sorted(poisoned_doc_uids),
        "redriven_run_uids": redriven_run_uids,
    }


__all__ = [
    "ALLOWED_DISPATCH_PAYLOAD_KEYS",
    "ALLOWED_INGEST_QUEUES",
    "INGEST_DISPATCH_SCHEMA_VERSION",
    "QUEUE_P1_FASTTRACK",
    "QUEUE_P2_BULK",
    "DispatchCallable",
    "IngestDispatchMessage",
    "build_dispatch_message_from_outbox",
    "dispatch_pending_ingest_outbox",
    "reconcile_ingest_runs",
]
