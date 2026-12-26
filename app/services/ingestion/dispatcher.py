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
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums import (
    DocumentLifecycleStatus,
    IngestRunStatus,
    OutboxEventType,
    OutboxTargetStatus,
)
from app.core.transitions import Clock, default_clock, normalize_clock_time
from app.models.document import KbDocument, KbIngestRun
from app.models.outbox import KbOutboxEvent
from app.services.ingestion.transitions import (
    enqueue_due_retry,
    reclaim_expired_attempt,
)
from app.services.publication.mutations import (
    ClaimedDispatchEvent,
    claim_pending_dispatch_ingest_outbox_batch,
    mark_dispatch_ingest_outbox_delivered,
    mark_dispatch_ingest_outbox_failed,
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

    for event in claimed_events:
        try:
            message = build_dispatch_message_from_outbox(event)
            # 严格在 PG 事务外执行 Broker 投递，避免长事务或 Broker 抖动阻塞数据库锁。
            task_id = await dispatch_fn(message)
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                f"DISPATCH_INGEST 事务外投递失败，回写退避待恢复后补投: event_id={event.event_id}, doc_uid={event.doc_uid}, err={exc}",
            )
            async with session_factory() as fail_db:
                await mark_dispatch_ingest_outbox_failed(
                    fail_db,
                    event_id=event.event_id,
                    error_message=str(exc) or type(exc).__name__,
                    retry_delay_seconds=retry_delay_seconds,
                    max_retries=max_retries,
                    clock=clock,
                    auto_commit=True,
                )
            failed_dispatches.append(
                {
                    "event_id": event.event_id,
                    "doc_uid": event.doc_uid,
                    "run_uid": str(event.payload_json.get("run_uid") or ""),
                    "error": str(exc),
                },
            )
            continue

        async with session_factory() as ack_db:
            await mark_dispatch_ingest_outbox_delivered(
                ack_db,
                event_id=event.event_id,
                clock=clock,
                auto_commit=True,
            )
        dispatched_tasks.append(
            {
                "event_id": event.event_id,
                "doc_uid": message.doc_uid,
                "run_uid": message.run_uid,
                "queue": message.queue,
                "task_id": task_id,
            },
        )

    return {
        "claimed": len(claimed_events),
        "dispatched": len(dispatched_tasks),
        "failed": len(failed_dispatches),
        "dispatched_tasks": dispatched_tasks,
        "failed_dispatches": failed_dispatches,
    }


async def reconcile_ingest_runs(
    session_factory: SessionFactory,
    *,
    dispatch_fn: DispatchCallable,
    stale_queued_seconds: int = 60,
    retry_delay_seconds: int = 0,
    clock: Clock = default_clock,
) -> dict[str, Any]:
    """统一对账循环：回收过期 RUNNING 租约、重入队到期 RETRY_WAIT 与补投长期无人认领 QUEUED 任务。"""
    now = normalize_clock_time(clock())
    queued_cutoff = now - timedelta(seconds=max(0, int(stale_queued_seconds)))

    reconciled_doc_uids: list[str] = []
    requeued_doc_uids: list[str] = []
    poisoned_doc_uids: list[str] = []
    reclaimed_run_uids: list[str] = []
    pending_messages: list[IngestDispatchMessage] = []
    seen_run_uids: set[str] = set()

    async with session_factory() as db:
        session: AsyncSession = db

        # 1. 仅回收租约已过期的 RUNNING 尝试（绝不误抢有效租约；单次失联仅计一次；第 4 次转 POISONED + 告警审计）。
        expired_runs = list(
            (
                await session.execute(
                    select(KbIngestRun).where(
                        KbIngestRun.run_status == IngestRunStatus.RUNNING.value,
                        KbIngestRun.lease_expires_at.is_not(None),
                        KbIngestRun.lease_expires_at <= now,
                    ),
                )
            )
            .scalars()
            .all(),
        )
        for run in expired_runs:
            if not run.build_uid:
                continue
            reclaim_res = await reclaim_expired_attempt(
                session,
                tenant_id=run.tenant_id,
                kb_id=run.kb_id,
                run_uid=run.run_uid,
                expected_epoch=int(run.run_epoch),
                expected_build_uid=run.build_uid,
                retry_delay_seconds=retry_delay_seconds,
                actor="reconciler",
                clock=lambda: now,
                auto_commit=True,
            )
            if reclaim_res.applied and reclaim_res.data is not None:
                reclaimed_run_uids.append(run.run_uid)
                if run.doc_uid not in reconciled_doc_uids:
                    reconciled_doc_uids.append(run.doc_uid)
                if reclaim_res.data.next_status == IngestRunStatus.POISONED.value:
                    poisoned_doc_uids.append(run.doc_uid)

        # 2. 将退避到期的 RETRY_WAIT 任务通过 PR04 enqueue_due_retry 重新入队为 QUEUED（同事务写 DISPATCH_INGEST 发件箱，由派发器单次投递）。
        due_retry_runs = list(
            (
                await session.execute(
                    select(KbIngestRun).where(
                        KbIngestRun.run_status == IngestRunStatus.RETRY_WAIT.value,
                        KbIngestRun.next_retry_at.is_not(None),
                        KbIngestRun.next_retry_at <= now,
                    ),
                )
            )
            .scalars()
            .all(),
        )
        enqueued_retry_run_uids: set[str] = set()
        for run in due_retry_runs:
            enqueue_res = await enqueue_due_retry(
                session,
                tenant_id=run.tenant_id,
                kb_id=run.kb_id,
                run_uid=run.run_uid,
                actor="reconciler",
                clock=lambda: now,
                auto_commit=True,
            )
            if enqueue_res.applied:
                enqueued_retry_run_uids.add(run.run_uid)
                if run.doc_uid not in reconciled_doc_uids:
                    reconciled_doc_uids.append(run.doc_uid)
                if run.doc_uid not in requeued_doc_uids:
                    requeued_doc_uids.append(run.doc_uid)

        # 3. 补投滞留超时的 QUEUED 任务（覆盖派发后 Broker 重启或已确认消息丢失场景）。
        # 排除已删除/废止文档以及已有在途（PENDING/IN_FLIGHT/RETRY_WAIT）DISPATCH_INGEST 发件箱事件的任务。
        stale_queued_runs = list(
            (
                await session.execute(
                    select(KbIngestRun)
                    .join(
                        KbDocument,
                        (KbDocument.tenant_id == KbIngestRun.tenant_id) & (KbDocument.kb_id == KbIngestRun.kb_id) & (KbDocument.doc_uid == KbIngestRun.doc_uid),
                    )
                    .where(
                        KbIngestRun.run_status == IngestRunStatus.QUEUED.value,
                        KbIngestRun.update_time <= queued_cutoff,
                        KbDocument.lifecycle_status.notin_(
                            (
                                DocumentLifecycleStatus.DELETED.value,
                                DocumentLifecycleStatus.ABOLISHED.value,
                                DocumentLifecycleStatus.SUPERSEDED_CASCADE.value,
                            ),
                        ),
                    ),
                )
            )
            .scalars()
            .all(),
        )
        active_dispatch_run_uids: set[str] = set()
        if stale_queued_runs:
            active_outbox_rows = list(
                (
                    await session.execute(
                        select(KbOutboxEvent.payload_json).where(
                            KbOutboxEvent.event_type == OutboxEventType.DISPATCH_INGEST.value,
                            KbOutboxEvent.target_status.in_(
                                (
                                    OutboxTargetStatus.PENDING.value,
                                    OutboxTargetStatus.IN_FLIGHT.value,
                                    OutboxTargetStatus.RETRY_WAIT.value,
                                ),
                            ),
                        ),
                    )
                )
                .scalars()
                .all(),
            )
            for payload_obj in active_outbox_rows:
                if isinstance(payload_obj, Mapping):
                    rid = str(payload_obj.get("run_uid") or "").strip()
                    if rid:
                        active_dispatch_run_uids.add(rid)

        for run in stale_queued_runs:
            if run.run_uid in seen_run_uids or run.run_uid in enqueued_retry_run_uids or run.run_uid in active_dispatch_run_uids:
                continue
            seen_run_uids.add(run.run_uid)
            pending_messages.append(
                IngestDispatchMessage(
                    run_uid=run.run_uid,
                    tenant_id=run.tenant_id,
                    kb_id=run.kb_id,
                    doc_uid=run.doc_uid,
                    doc_version=int(run.doc_version),
                    generation=int(run.generation),
                    queue=QUEUE_P2_BULK,
                ),
            )
            if run.doc_uid not in requeued_doc_uids:
                requeued_doc_uids.append(run.doc_uid)
            if run.doc_uid not in reconciled_doc_uids:
                reconciled_doc_uids.append(run.doc_uid)

    # 4. 严格在 PG 事务与会话外补投 ID-only Celery 消息。
    dispatched_tasks: list[dict[str, str]] = []
    failed_dispatches: list[dict[str, str]] = []
    for msg in pending_messages:
        try:
            task_id = await dispatch_fn(msg)
            dispatched_tasks.append(
                {
                    "doc_uid": msg.doc_uid,
                    "run_uid": msg.run_uid,
                    "task_id": task_id,
                },
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                f"对账补投任务派发失败，留待下一轮巡检重试: tenant_id={msg.tenant_id}, kb_id={msg.kb_id}, "
                f"doc_uid={msg.doc_uid}, run_uid={msg.run_uid}, err={exc}",
            )
            failed_dispatches.append(
                {
                    "doc_uid": msg.doc_uid,
                    "run_uid": msg.run_uid,
                    "error": str(exc),
                },
            )

    return {
        "reconciled_count": len(reconciled_doc_uids),
        "doc_uids": reconciled_doc_uids,
        "reclaimed_run_uids": reclaimed_run_uids,
        "requeued_count": len(requeued_doc_uids),
        "requeued_doc_uids": requeued_doc_uids,
        "poisoned_count": len(poisoned_doc_uids),
        "poisoned_doc_uids": poisoned_doc_uids,
        "dispatched_tasks": dispatched_tasks,
        "failed_dispatches": failed_dispatches,
        "skipped_missing_run_uids": [],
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
