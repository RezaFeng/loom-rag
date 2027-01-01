# -*- coding: utf-8 -*-
# @File    : test_worker_and_outbox_runtime.py
"""Worker 持久化事件循环、Beat 调度、原子 CAS 失联回收、Outbox 位掩码/局部重试死信与发布事务回滚单元测试。"""

from __future__ import annotations

import asyncio
from copy import deepcopy
from datetime import timedelta
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
from sqlalchemy import select, update

from app.core.custom_exception import CustomException
from app.core.enums import (
    DocumentIngestStatus,
    IngestRunStatus,
    OutboxEventType,
    TransitionConflictKind,
)
from app.db import redis_client
from app.db import session as db_session
from app.integrations.storage import RustFSClient
from app.models.base import shanghai_now
from app.models.document import KbDocBuild, KbDocument, KbIngestRun
from app.models.outbox import KbOutboxEvent
from app.models.release import KbBinding, KbRelease
from app.pipelines.contracts import ChunkRecord
from app.pipelines.templates import DEFAULT_RELEASE_DEFINITION
from app.services.ingestion.transitions import (
    accept_submission,
    claim_run,
    enqueue_due_retry,
    reclaim_expired_attempt,
    renew_lease_and_progress,
)
from app.services.publication.delivery import (
    MAX_OUTBOX_RETRIES,
    OUTBOX_STATUS_FAILED,
    ack_outbox_target,
    claim_pending_outbox_batch,
    dispatch_single_outbox_event,
    enqueue_outbox_event,
    has_outbox_target_bit,
    is_outbox_target_completed,
)
from app.services.releases import ensure_default_binding, publish_kb_release
from app.tasks import celery_app as celery_module
from app.tasks import ingest_tasks
from app.utils.uuid_tools import deterministic_uuid5, generate_uuid7
from tests.fakes import DeterministicEmbeddingGateway, InMemoryHybridVectorStore
from tests.fakes.docpack_helper import write_test_docpack


def test_run_in_worker_loop_reuses_loop_and_resets_on_shutdown(monkeypatch: pytest.MonkeyPatch) -> None:
    """验证 run_in_worker_loop 在同进程多次调用复用同一事件循环，并在 shutdown 后干净关闭重置。"""
    celery_module.close_worker_loop()
    try:

        async def _current_loop_id() -> int:
            """返回当前运行事件循环的对象标识。"""
            return id(asyncio.get_running_loop())

        first_loop_id = celery_module.run_in_worker_loop(_current_loop_id())
        second_loop_id = celery_module.run_in_worker_loop(_current_loop_id())
        assert first_loop_id == second_loop_id

        active_loop = celery_module.get_worker_loop()
        assert id(active_loop) == first_loop_id
        assert not active_loop.is_closed()

        close_redis_mock = AsyncMock()
        close_db_mock = AsyncMock()
        monkeypatch.setattr(redis_client, "close_redis_connection_pool", close_redis_mock)
        monkeypatch.setattr(db_session, "close_db", close_db_mock)

        celery_module.on_worker_process_shutdown()

        close_redis_mock.assert_awaited_once()
        close_db_mock.assert_awaited_once()
        assert active_loop.is_closed()
        assert celery_module._WORKER_LOOP is None

        # shutdown 后再次调用应懒创建新的可用事件循环
        recreated_loop_id = celery_module.run_in_worker_loop(_current_loop_id())
        assert recreated_loop_id != first_loop_id
    finally:
        celery_module.close_worker_loop()


async def _accept_test_run(
    *,
    tenant_id: str = "tenant-s2",
    kb_id: str = "kb-s2",
    client_doc_id: str | None = None,
) -> tuple[str, str]:
    """在测试隔离数据库中通过正式 accept_submission 命令创建待入库文档与 QUEUED 任务。"""
    key = client_doc_id or f"sub-{generate_uuid7()}"
    async with db_session.AsyncSessionLocal() as db:
        res = await accept_submission(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            submission_key=key,
            request_digest=f"digest-{key}",
            title="通用技术文档样本",
            mime_type="application/pdf",
            raw_sha256="c" * 64,
            raw_object_key=f"raw/{key}.pdf",
            release_code="default@1",
            client_doc_id=key,
        )
        assert res.applied is True
        assert res.data is not None
        return res.data.doc_uid, res.data.run_uid


def test_reconcile_stale_documents_skips_when_concurrent_heartbeat_renews(isolated_db: Path) -> None:
    """验证并发 Worker 续约延长租约后，reclaim_expired_attempt 原子守卫拒绝回收并保持 RUNNING 状态。"""
    del isolated_db

    async def _run() -> None:
        """认领任务后由 Worker 续约，验证在租约未过期前 reclaim_expired_attempt 被安全拒绝且不递增崩溃计数。"""
        base_now = shanghai_now(naive=True)
        _, run_uid = await _accept_test_run(client_doc_id="race-hb-doc")

        async with db_session.AsyncSessionLocal() as db:
            claimed = await claim_run(
                db,
                tenant_id="tenant-s2",
                kb_id="kb-s2",
                run_uid=run_uid,
                worker_owner="worker-a",
                lease_ttl_seconds=60,
                clock=lambda: base_now,
            )
            assert claimed.applied is True
            assert claimed.data is not None
            build_uid = claimed.data.build_uid

        renew_time = base_now + timedelta(seconds=50)
        async with db_session.AsyncSessionLocal() as worker_db:
            renewed = await renew_lease_and_progress(
                worker_db,
                tenant_id="tenant-s2",
                kb_id="kb-s2",
                run_uid=run_uid,
                worker_owner="worker-a",
                expected_epoch=1,
                lease_ttl_seconds=60,
                clock=lambda: renew_time,
            )
            assert renewed.applied is True

        # 原定 60s 到期点（base_now + 65s）已被续约延长至 base_now + 110s，因此回收必须被拒绝。
        reconcile_time = base_now + timedelta(seconds=65)
        async with db_session.AsyncSessionLocal() as reconcile_db:
            reclaimed = await reclaim_expired_attempt(
                reconcile_db,
                tenant_id="tenant-s2",
                kb_id="kb-s2",
                run_uid=run_uid,
                expected_epoch=1,
                expected_build_uid=build_uid,
                clock=lambda: reconcile_time,
            )
            assert reclaimed.applied is False
            assert reclaimed.conflict_kind == TransitionConflictKind.STATE_CONFLICT

        async with db_session.AsyncSessionLocal() as verify_db:
            after = (await verify_db.execute(select(KbIngestRun).where(KbIngestRun.run_uid == run_uid))).scalar_one()
            assert after.run_status == IngestRunStatus.RUNNING.value
            assert after.run_epoch == 1
            assert after.crash_count == 0
            assert after.heartbeat_time is not None

    asyncio.run(_run())


def test_reconcile_recovers_stuck_queued_and_separates_poisoned_and_fresh(isolated_db: Path) -> None:
    """验证退避到期任务可重入队、第 4 次失联直接转 POISONED，且重复入队幂等不重复写状态。"""
    del isolated_db

    async def _run() -> None:
        """分别验证 RETRY_WAIT 到期重入队幂等性与连续 4 次失联隔离为 POISONED。"""
        t0 = shanghai_now(naive=True)
        _, retry_run_uid = await _accept_test_run(client_doc_id="retry-run")
        _, poison_run_uid = await _accept_test_run(client_doc_id="poison-run")

        # 1. retry_run 过期回收进入 RETRY_WAIT，到期后通过 enqueue_due_retry 回到 QUEUED，二次调用幂等
        async with db_session.AsyncSessionLocal() as db:
            c1 = await claim_run(
                db,
                tenant_id="tenant-s2",
                kb_id="kb-s2",
                run_uid=retry_run_uid,
                worker_owner="worker-1",
                lease_ttl_seconds=30,
                clock=lambda: t0,
            )
            assert c1.applied is True
            assert c1.data is not None
            r1 = await reclaim_expired_attempt(
                db,
                tenant_id="tenant-s2",
                kb_id="kb-s2",
                run_uid=retry_run_uid,
                expected_epoch=1,
                expected_build_uid=c1.data.build_uid,
                retry_delay_seconds=20,
                clock=lambda: t0 + timedelta(seconds=35),
            )
            assert r1.applied is True
            assert r1.data is not None
            assert r1.data.next_status == IngestRunStatus.RETRY_WAIT.value
            assert r1.data.crash_count == 1

            enq1 = await enqueue_due_retry(
                db,
                tenant_id="tenant-s2",
                kb_id="kb-s2",
                run_uid=retry_run_uid,
                clock=lambda: t0 + timedelta(seconds=60),
            )
            assert enq1.applied is True
            assert enq1.data is not None
            assert enq1.data.outbox_created is True

            enq2 = await enqueue_due_retry(
                db,
                tenant_id="tenant-s2",
                kb_id="kb-s2",
                run_uid=retry_run_uid,
                clock=lambda: t0 + timedelta(seconds=61),
            )
            assert enq2.applied is False
            assert enq2.conflict_kind == TransitionConflictKind.REPLAY_IDEMPOTENT

        # 2. poison_run 连续 4 次失联回收直接进入 POISONED
        cur_t = t0
        for crash_no in range(1, 5):
            async with db_session.AsyncSessionLocal() as db:
                claimed = await claim_run(
                    db,
                    tenant_id="tenant-s2",
                    kb_id="kb-s2",
                    run_uid=poison_run_uid,
                    worker_owner=f"worker-p-{crash_no}",
                    lease_ttl_seconds=30,
                    clock=lambda t=cur_t: t,
                )
                assert claimed.applied is True
                assert claimed.data is not None
                cur_t = cur_t + timedelta(seconds=35)
                rec = await reclaim_expired_attempt(
                    db,
                    tenant_id="tenant-s2",
                    kb_id="kb-s2",
                    run_uid=poison_run_uid,
                    expected_epoch=crash_no,
                    expected_build_uid=claimed.data.build_uid,
                    retry_delay_seconds=10,
                    clock=lambda t=cur_t: t,
                )
                assert rec.applied is True
                assert rec.data is not None
                assert rec.data.crash_count == crash_no
                if crash_no < 4:
                    assert rec.data.next_status == IngestRunStatus.RETRY_WAIT.value
                    cur_t = cur_t + timedelta(seconds=15)
                    enq = await enqueue_due_retry(
                        db,
                        tenant_id="tenant-s2",
                        kb_id="kb-s2",
                        run_uid=poison_run_uid,
                        clock=lambda t=cur_t: t,
                    )
                    assert enq.applied is True
                else:
                    assert rec.data.next_status == IngestRunStatus.POISONED.value

        async with db_session.AsyncSessionLocal() as db:
            poison_after = (await db.execute(select(KbIngestRun).where(KbIngestRun.run_uid == poison_run_uid))).scalar_one()
            assert poison_after.run_status == IngestRunStatus.POISONED.value
            assert poison_after.crash_count == 4

    asyncio.run(_run())


def test_reconcile_skips_stuck_queued_claimed_concurrently(isolated_db: Path) -> None:
    """验证 QUEUED 任务被 Worker 认领后，二次认领与过期前回收均被原子 CAS 拒绝且不覆盖 RUNNING。"""
    del isolated_db

    async def _run() -> None:
        """Worker A 认领成功后，Worker B 认领与提前回收均无法覆写 RUNNING 状态。"""
        t0 = shanghai_now(naive=True)
        _, run_uid = await _accept_test_run(client_doc_id="race-queued-claim")

        async with db_session.AsyncSessionLocal() as db:
            c1 = await claim_run(
                db,
                tenant_id="tenant-s2",
                kb_id="kb-s2",
                run_uid=run_uid,
                worker_owner="worker-a",
                lease_ttl_seconds=60,
                clock=lambda: t0,
            )
            assert c1.applied is True
            assert c1.data is not None
            build_uid = c1.data.build_uid

        async with db_session.AsyncSessionLocal() as db:
            c2 = await claim_run(
                db,
                tenant_id="tenant-s2",
                kb_id="kb-s2",
                run_uid=run_uid,
                worker_owner="worker-b",
                lease_ttl_seconds=60,
                clock=lambda: t0,
            )
            assert c2.applied is False
            assert c2.conflict_kind == TransitionConflictKind.STALE_EPOCH_FENCED

            early = await reclaim_expired_attempt(
                db,
                tenant_id="tenant-s2",
                kb_id="kb-s2",
                run_uid=run_uid,
                expected_epoch=1,
                expected_build_uid=build_uid,
                clock=lambda: t0 + timedelta(seconds=10),
            )
            assert early.applied is False

        async with db_session.AsyncSessionLocal() as verify_db:
            after = (await verify_db.execute(select(KbIngestRun).where(KbIngestRun.run_uid == run_uid))).scalar_one()
            assert after.run_status == IngestRunStatus.RUNNING.value
            assert after.run_epoch == 1
            assert after.worker_owner == "worker-a"

    asyncio.run(_run())


def test_outbox_bitwise_mask_checks_and_non_contiguous_targets(isolated_db: Path) -> None:
    """验证 Outbox 按位掩码判定正确处理非连续目标位与高位杂位，不依赖数值大小比较。"""
    del isolated_db

    assert is_outbox_target_completed(done_mask=0b100, target_mask=0b011) is False
    assert is_outbox_target_completed(done_mask=0b111, target_mask=0b011) is True
    assert has_outbox_target_bit(target_mask=0b101, target_bit=0b010) is False
    assert has_outbox_target_bit(target_mask=0b101, target_bit=0b100) is True

    async def _run() -> None:
        """验证高位杂位不会被误判完成，且非目标位确认会被拒绝。"""
        doc_uid = generate_uuid7()

        # 场景 1：target_mask=3 (0b011)，但 done_mask 已有无关高位 4 (0b100)，数值上 4 > 3 但目标位均未完成。
        async with db_session.AsyncSessionLocal() as db:
            event_extra_bit = await enqueue_outbox_event(
                db,
                tenant_id="tenant-mask",
                kb_id="kb-mask",
                doc_uid=doc_uid,
                doc_version=1,
                build_uid=generate_uuid7(),
                dedup_key=deterministic_uuid5("outbox-mask", "extra-bit", doc_uid),
                event_type=OutboxEventType.UPSERT_INDEX,
                payload={"doc_uid": doc_uid},
                target_mask=0b011,
            )
            await db.execute(
                update(KbOutboxEvent).where(KbOutboxEvent.id == event_extra_bit.id).values(done_mask=0b100),
            )
            await db.commit()
            extra_event_id = event_extra_bit.id

        async with db_session.AsyncSessionLocal() as db:
            claimed = await claim_pending_outbox_batch(db, batch_size=10, lease_seconds=60)
            assert [item.id for item in claimed] == [extra_event_id]

            # 仅确认 Bit0 (0b001) 后 done_mask=0b101 (> 0b011)，仍未完成 Bit1，不能释放租约锁。
            mask_after_bit0 = await ack_outbox_target(db, event_id=extra_event_id, completed_bit=0b001)
            assert mask_after_bit0 == 0b101
            mid_row = (await db.execute(select(KbOutboxEvent).where(KbOutboxEvent.id == extra_event_id))).scalar_one()
            assert mid_row.locked_until is not None

            # 确认 Bit1 (0b010) 后 (0b111 & 0b011) == 0b011，所有目标位完成并释放租约锁。
            mask_after_bit1 = await ack_outbox_target(db, event_id=extra_event_id, completed_bit=0b010)
            assert mask_after_bit1 == 0b111
            done_row = (await db.execute(select(KbOutboxEvent).where(KbOutboxEvent.id == extra_event_id))).scalar_one()
            assert done_row.locked_until is None

        async with db_session.AsyncSessionLocal() as db:
            assert await claim_pending_outbox_batch(db, batch_size=10, lease_seconds=60) == []

        # 场景 2：非连续目标位 target_mask=5 (0b101: Bit0 + Bit2)，拒绝无关位 Bit1 (0b010)。
        async with db_session.AsyncSessionLocal() as db:
            event_sparse = await enqueue_outbox_event(
                db,
                tenant_id="tenant-mask",
                kb_id="kb-mask",
                doc_uid=doc_uid,
                doc_version=2,
                build_uid=generate_uuid7(),
                dedup_key=deterministic_uuid5("outbox-mask", "sparse", doc_uid),
                event_type=OutboxEventType.WEBHOOK_NOTIFY,
                payload={"doc_uid": doc_uid},
                target_mask=0b101,
            )
            sparse_event_id = event_sparse.id

        async with db_session.AsyncSessionLocal() as db:
            with pytest.raises(ValueError, match="未命中事件目标位掩码"):
                await ack_outbox_target(db, event_id=sparse_event_id, completed_bit=0b010)

            assert await ack_outbox_target(db, event_id=sparse_event_id, completed_bit=0b100) == 0b100
            claimed_again = await claim_pending_outbox_batch(db, batch_size=10, lease_seconds=60)
            assert [item.id for item in claimed_again] == [sparse_event_id]

            assert await ack_outbox_target(db, event_id=sparse_event_id, completed_bit=0b001) == 0b101
            assert await claim_pending_outbox_batch(db, batch_size=10, lease_seconds=60) == []

    asyncio.run(_run())


def test_ingest_tasks_worker_loop_beat_names_reconcile_redispatch_crash_and_p2_cooldown(
    isolated_db: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证 run_in_worker_loop、beat_schedule 任务名一致与周期约束、自愈重派发、崩溃计数记录与 p2_bulk 冷却退避。"""
    del isolated_db

    # 1. DOMAIN-006：Beat 仅调度周期维护任务，不重复 pg-dispatcher；任务名仍与注册表完全一致
    beat_entries = {entry["task"]: entry for entry in celery_module.celery_app.conf.beat_schedule.values()}
    assert celery_module.BEAT_TASK_RECONCILE_ORPHAN_OBJECTS in beat_entries
    assert beat_entries[celery_module.BEAT_TASK_RECONCILE_ORPHAN_OBJECTS]["schedule"] == pytest.approx(3600.0)
    assert "loom_rag.reconcile_stale_documents" not in beat_entries
    assert "loom_rag.dispatch_outbox_batch" not in beat_entries
    assert "loom_rag.dispatch_outbox_batch" not in celery_module.celery_app.tasks

    # 2. _run_async 必须经由 run_in_worker_loop 执行，而非每次 asyncio.run
    worker_loop_calls: list[str] = []

    def _spy_run_in_worker_loop(coro: Any) -> Any:
        worker_loop_calls.append("called")
        return celery_module.run_in_worker_loop(coro)

    monkeypatch.setattr(ingest_tasks, "run_in_worker_loop", _spy_run_in_worker_loop)

    async def _sample_coro() -> str:
        return "loop-ok"

    assert ingest_tasks._run_async(_sample_coro()) == "loop-ok"
    assert worker_loop_calls == ["called"]

    # 3. reconcile_stale_documents_async 必须重派发到期重入队任务，并跳过已转入 POISONED 的文档
    async def _verify_reconcile_and_crash_and_cooldown() -> None:
        now = shanghai_now(naive=True)
        stale_ts = now - timedelta(seconds=180)
        doc_requeue_uid = generate_uuid7()
        run_requeue_uid = generate_uuid7()
        build_requeue_uid = generate_uuid7()
        doc_poison_uid = generate_uuid7()
        run_poison_uid = generate_uuid7()
        build_poison_uid = generate_uuid7()

        async with db_session.AsyncSessionLocal() as db:
            db.add(
                KbDocument(
                    doc_uid=doc_requeue_uid,
                    tenant_id="tenant-t3",
                    kb_id="kb-t3",
                    client_doc_id="stale-requeue",
                    title="stale-requeue.md",
                    mime_type="text/markdown",
                    doc_sha256="a" * 64,
                    raw_object_key="raw/a.md",
                    ingest_status=DocumentIngestStatus.PROCESSING.value,
                    processing_epoch=2,
                    crash_count=1,
                    heartbeat_time=stale_ts,
                ),
            )
            db.add(
                KbDocBuild(
                    tenant_id="tenant-t3",
                    kb_id="kb-t3",
                    doc_uid=doc_requeue_uid,
                    doc_version=1,
                    generation=1,
                    build_uid=build_requeue_uid,
                    run_uid=run_requeue_uid,
                    run_epoch=2,
                    release_code="default@1",
                    build_status="STAGING",
                    raw_object_key="raw/a.md",
                ),
            )
            db.add(
                KbIngestRun(
                    run_uid=run_requeue_uid,
                    tenant_id="tenant-t3",
                    kb_id="kb-t3",
                    doc_uid=doc_requeue_uid,
                    doc_version=1,
                    generation=1,
                    release_code="default@1",
                    build_uid=build_requeue_uid,
                    run_epoch=2,
                    run_status=IngestRunStatus.RUNNING.value,
                    current_stage="executing_pipeline",
                    worker_owner="worker-dead-1",
                    heartbeat_time=stale_ts,
                    lease_expires_at=stale_ts,
                    crash_count=1,
                ),
            )
            db.add(
                KbDocument(
                    doc_uid=doc_poison_uid,
                    tenant_id="tenant-t3",
                    kb_id="kb-t3",
                    client_doc_id="stale-poison",
                    title="stale-poison.md",
                    mime_type="text/markdown",
                    doc_sha256="b" * 64,
                    raw_object_key="raw/b.md",
                    ingest_status=DocumentIngestStatus.PROCESSING.value,
                    processing_epoch=4,
                    crash_count=3,
                    heartbeat_time=stale_ts,
                ),
            )
            db.add(
                KbDocBuild(
                    tenant_id="tenant-t3",
                    kb_id="kb-t3",
                    doc_uid=doc_poison_uid,
                    doc_version=1,
                    generation=1,
                    build_uid=build_poison_uid,
                    run_uid=run_poison_uid,
                    run_epoch=4,
                    release_code="default@1",
                    build_status="STAGING",
                    raw_object_key="raw/b.md",
                ),
            )
            db.add(
                KbIngestRun(
                    run_uid=run_poison_uid,
                    tenant_id="tenant-t3",
                    kb_id="kb-t3",
                    doc_uid=doc_poison_uid,
                    doc_version=1,
                    generation=1,
                    release_code="default@1",
                    build_uid=build_poison_uid,
                    run_epoch=4,
                    run_status=IngestRunStatus.RUNNING.value,
                    current_stage="executing_pipeline",
                    worker_owner="worker-dead-2",
                    heartbeat_time=stale_ts,
                    lease_expires_at=stale_ts,
                    crash_count=3,
                ),
            )
            await db.commit()

        dispatched_calls: list[dict[str, Any]] = []

        async def _spy_dispatch_msg(msg: Any) -> str:
            async with db_session.AsyncSessionLocal() as consumer:
                status = await consumer.scalar(select(KbIngestRun.run_status).where(KbIngestRun.run_uid == msg.run_uid))
                assert status == IngestRunStatus.QUEUED.value
            dispatched_calls.append(msg.to_payload())
            return f"task-{msg.run_uid}"

        monkeypatch.setattr(ingest_tasks, "dispatch_ingest_message", _spy_dispatch_msg)
        reconcile_summary = await ingest_tasks.reconcile_stale_documents_async(
            stale_timeout_seconds=60,
        )
        assert reconcile_summary["requeued_doc_uids"] == [doc_requeue_uid]
        assert reconcile_summary["poisoned_doc_uids"] == [doc_poison_uid]
        # PR06-DOM-004: enqueue_due_retry 已写入 DISPATCH_INGEST 发件箱，对账器不重复直投；由 dispatch_ingest_outbox_async 单次投递
        assert dispatched_calls == []

        dispatch_summary = await ingest_tasks.dispatch_ingest_outbox_async()
        assert dispatch_summary["dispatched"] == 1
        assert len(dispatched_calls) == 1
        assert dispatched_calls[0]["doc_uid"] == doc_requeue_uid
        assert dispatched_calls[0]["run_uid"] == run_requeue_uid
        assert dispatched_calls[0]["queue"] == celery_module.QUEUE_P1_FASTTRACK

        # 5. 未捕获异常崩溃必须通过 reclaim_expired_attempt 递增 crash_count 并转入 RETRY_WAIT
        crash_doc_uid = generate_uuid7()
        crash_run_uid = generate_uuid7()
        crash_build_uid = generate_uuid7()
        async with db_session.AsyncSessionLocal() as db:
            binding, _ = await ensure_default_binding(db, "tenant-t3", "kb-t3")
            crash_release_code = str(binding.active_release_code)
            db.add(
                KbDocument(
                    doc_uid=crash_doc_uid,
                    tenant_id="tenant-t3",
                    kb_id="kb-t3",
                    client_doc_id="crash-doc",
                    title="crash-doc.md",
                    mime_type="text/markdown",
                    doc_sha256="d" * 64,
                    raw_object_key="raw/d.md",
                    ingest_status=DocumentIngestStatus.PROCESSING.value,
                    processing_epoch=5,
                    crash_count=1,
                ),
            )
            db.add(
                KbDocBuild(
                    tenant_id="tenant-t3",
                    kb_id="kb-t3",
                    doc_uid=crash_doc_uid,
                    doc_version=1,
                    generation=1,
                    build_uid=crash_build_uid,
                    run_uid=crash_run_uid,
                    run_epoch=5,
                    release_code=crash_release_code,
                    build_status="STAGING",
                    raw_object_key="raw/d.md",
                ),
            )
            db.add(
                KbIngestRun(
                    run_uid=crash_run_uid,
                    tenant_id="tenant-t3",
                    kb_id="kb-t3",
                    doc_uid=crash_doc_uid,
                    doc_version=1,
                    generation=1,
                    release_code=crash_release_code,
                    build_uid=crash_build_uid,
                    run_epoch=5,
                    run_status=IngestRunStatus.RUNNING.value,
                    current_stage="executing_pipeline",
                    worker_owner="worker-crash",
                    heartbeat_time=now,
                    lease_expires_at=now + timedelta(seconds=60),
                    crash_count=1,
                ),
            )
            await db.commit()

        from app.services.ingestion import worker_runner

        async def _boom_hook(*args: Any, **kwargs: Any) -> Any:
            del args, kwargs
            raise RuntimeError("simulated worker segfault")

        with pytest.raises(RuntimeError, match="simulated worker segfault"):
            await worker_runner.run_ingest_worker_job(
                db_session.AsyncSessionLocal,
                tenant_id="tenant-t3",
                kb_id="kb-t3",
                doc_uid=crash_doc_uid,
                run_uid=crash_run_uid,
                worker_id="worker-crash",
                before_stage_hook=_boom_hook,
            )

        async with db_session.AsyncSessionLocal() as db:
            after_crash = (await db.execute(select(KbIngestRun).where(KbIngestRun.run_uid == crash_run_uid))).scalar_one()
            assert after_crash.crash_count == 2
            assert after_crash.run_status == IngestRunStatus.RETRY_WAIT.value

    asyncio.run(_verify_reconcile_and_crash_and_cooldown())


def test_outbox_partial_retry_only_resends_retryable_chunks_and_dead_letters(
    isolated_db: Path,
    isolated_rustfs_local_dir: Path,
) -> None:
    """验证 Outbox 局部失败仅重发 retryable_chunk_ids，以及永久失败与超过 MAX_OUTBOX_RETRIES 时死信终态。"""
    del isolated_db

    async def _run() -> None:
        tenant_id = "tenant-ob"
        kb_id = "kb-ob"
        doc_uid = generate_uuid7()
        build_uid = generate_uuid7()
        c1_uid = generate_uuid7()
        c2_uid = generate_uuid7()
        c3_uid = generate_uuid7()
        storage = RustFSClient(enabled=False, local_dir=isolated_rustfs_local_dir)
        fake_emb = DeterministicEmbeddingGateway()

        chunks = [
            ChunkRecord(
                chunk_uid=cid,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_uid,
                doc_version=1,
                build_uid=build_uid,
                chunk_index=idx,
                node_id=f"n{idx + 1}",
                parent_node_id=None,
                doc_title="partial-retry.md",
                heading_path="Section 1",
                chunk_text=f"chunk body {idx}",
                raw_text=f"chunk body {idx}",
                page_start=1,
                std_code=None,
                doc_year=None,
                tag_facets=[],
                prov_boxes=[],
                token_count=4,
            )
            for idx, cid in enumerate((c1_uid, c2_uid, c3_uid))
        ]
        docpack_key = await write_test_docpack(
            storage,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=doc_uid,
            doc_version=1,
            build_uid=build_uid,
            chunks=chunks,
        )

        async with db_session.AsyncSessionLocal() as db:
            db.add(
                KbDocBuild(
                    build_uid=build_uid,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=doc_uid,
                    doc_version=1,
                    generation=1,
                    release_code="rel-default-v1",
                    raw_object_key=f"raw/{doc_uid}.md",
                    docpack_object_key=docpack_key,
                    chunk_count=3,
                ),
            )
            ev_partial = await enqueue_outbox_event(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_uid,
                doc_version=1,
                build_uid=build_uid,
                dedup_key=deterministic_uuid5("ob-partial", doc_uid),
                event_type=OutboxEventType.UPSERT_INDEX,
                payload={"doc_uid": doc_uid, "build_uid": build_uid},
                auto_commit=False,
            )
            await db.commit()
            partial_event_id = int(ev_partial.id)

        from app.services.publication.indexer import build_chunk_doc_id

        d1_id = build_chunk_doc_id(build_uid, 0)
        d2_id = build_chunk_doc_id(build_uid, 1)
        d3_id = build_chunk_doc_id(build_uid, 2)
        sent_batches: list[list[str]] = []

        class _PartialRetryVectorStore(InMemoryHybridVectorStore):
            """首次模拟临时写入故障，重试时按 retryable_chunk_ids 仅接收指定点并成功落盘。"""

            async def upsert_points(self, target: Any, points: Any) -> None:
                ids = [str(pt.point_id) for pt in points]
                sent_batches.append(ids)
                if len(sent_batches) == 1:
                    raise RuntimeError("qdrant temporary 503 queue full")
                await super().upsert_points(target, points)

        partial_store = _PartialRetryVectorStore()
        async with db_session.AsyncSessionLocal() as db:
            ev = (await db.execute(select(KbOutboxEvent).where(KbOutboxEvent.id == partial_event_id))).scalar_one()
            r1 = await dispatch_single_outbox_event(
                db,
                ev,
                vector_store=partial_store,
                storage_client=storage,
                model_gateway=fake_emb,  # type: ignore[arg-type]
            )
            assert r1["acked"] is False
            assert r1["dead_lettered"] is False
            await db.refresh(ev)

            # 写入局部重试点 ID 列表并释放退避锁：必须只发送 d2_id，不得重发已成功的 d1_id / d3_id
            ev.payload_json = {**dict(ev.payload_json or {}), "retryable_chunk_ids": [d2_id]}
            ev.locked_until = None
            ev.next_retry_at = None
            await db.commit()
            r2 = await dispatch_single_outbox_event(
                db,
                ev,
                vector_store=partial_store,
                storage_client=storage,
                model_gateway=fake_emb,  # type: ignore[arg-type]
            )
            assert r2["acked"] is True
            assert sent_batches == [[d1_id, d2_id, d3_id], [d2_id]]

        # 场景 2：永久无效载荷（ValueError）-> 立即标记终态 FAILED 死信，不再被认领
        async with db_session.AsyncSessionLocal() as db:
            ev_perm = await enqueue_outbox_event(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_uid,
                doc_version=1,
                build_uid=build_uid,
                dedup_key=deterministic_uuid5("ob-perm", doc_uid),
                event_type=OutboxEventType.UPSERT_INDEX,
                payload={"doc_uid": doc_uid, "build_uid": build_uid},
            )
            perm_event_id = int(ev_perm.id)

        class _PermanentFailureVectorStore(InMemoryHybridVectorStore):
            """返回 ValueError 模拟永久数据契约失败。"""

            async def upsert_points(self, target: Any, points: Any) -> None:
                del target, points
                raise ValueError("invalid vector dimension or forbidden payload field")

        async with db_session.AsyncSessionLocal() as db:
            ev = (await db.execute(select(KbOutboxEvent).where(KbOutboxEvent.id == perm_event_id))).scalar_one()
            r_perm = await dispatch_single_outbox_event(
                db,
                ev,
                vector_store=_PermanentFailureVectorStore(),
                storage_client=storage,
                model_gateway=fake_emb,  # type: ignore[arg-type]
            )
            assert r_perm["acked"] is False
            assert r_perm["dead_lettered"] is True
            assert r_perm["status"] == OUTBOX_STATUS_FAILED
            await db.refresh(ev)
            assert ev.payload_json["status"] == OUTBOX_STATUS_FAILED
            assert ev.payload_json["dead_lettered"] is True
            assert ev.locked_until is None

        async with db_session.AsyncSessionLocal() as db:
            assert await claim_pending_outbox_batch(db, batch_size=20) == []

        # 场景 3：连续临时失败达到 MAX_OUTBOX_RETRIES=5 后死信终态，不再无限重试
        assert MAX_OUTBOX_RETRIES == 5
        async with db_session.AsyncSessionLocal() as db:
            ev_max = await enqueue_outbox_event(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_uid,
                doc_version=1,
                build_uid=build_uid,
                dedup_key=deterministic_uuid5("ob-max-retry", doc_uid),
                event_type=OutboxEventType.UPSERT_INDEX,
                payload={"doc_uid": doc_uid, "build_uid": build_uid},
            )
            max_event_id = int(ev_max.id)

        class _Always503VectorStore(InMemoryHybridVectorStore):
            """持续返回 503 临时故障。"""

            async def upsert_points(self, target: Any, points: Any) -> None:
                del target, points
                raise RuntimeError("qdrant 503 unavailable")

        always_503 = _Always503VectorStore()
        for attempt in range(1, MAX_OUTBOX_RETRIES + 1):
            async with db_session.AsyncSessionLocal() as db:
                claimed = await claim_pending_outbox_batch(db, batch_size=20)
                assert [int(item.id) for item in claimed] == [max_event_id]
                res = await dispatch_single_outbox_event(
                    db,
                    claimed[0],
                    vector_store=always_503,
                    storage_client=storage,
                    model_gateway=fake_emb,  # type: ignore[arg-type]
                    backoff_seconds=0,
                )
                assert res["acked"] is False
                assert res["retry_count"] == attempt
                assert res["dead_lettered"] is (attempt >= MAX_OUTBOX_RETRIES)
                if attempt < MAX_OUTBOX_RETRIES:
                    await db.execute(
                        update(KbOutboxEvent).where(KbOutboxEvent.id == max_event_id).values(locked_until=None),
                    )
                    await db.commit()

        async with db_session.AsyncSessionLocal() as db:
            dead_row = (await db.execute(select(KbOutboxEvent).where(KbOutboxEvent.id == max_event_id))).scalar_one()
            assert dead_row.retry_count == MAX_OUTBOX_RETRIES
            assert dead_row.payload_json["status"] == OUTBOX_STATUS_FAILED
            assert dead_row.payload_json["dead_lettered"] is True
            assert await claim_pending_outbox_batch(db, batch_size=20) == []

    asyncio.run(_run())


def test_publish_kb_release_atomic_rollback_on_40911_does_not_burn_release_code(
    isolated_db: Path,
) -> None:
    """验证 publish_kb_release 在 40911 CAS 冲突时同事务回滚，绝不烧毁 release_code 且重试可成功。"""
    del isolated_db

    async def _run() -> None:
        tenant_id = "tenant-rel"
        kb_id = "kb-rel"
        custom_def = deepcopy(DEFAULT_RELEASE_DEFINITION)
        custom_def["policies"] = ["current-version@1", "source-required@1"]

        async with db_session.AsyncSessionLocal() as db:
            binding, _ = await ensure_default_binding(db, tenant_id, kb_id)
            assert int(binding.revision) == 1

        # 故意传入过期 expected_revision=99 触发 40911 CAS 冲突
        async with db_session.AsyncSessionLocal() as db:
            with pytest.raises(CustomException) as exc_info:
                await publish_kb_release(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    release_code="rel-atomic-v2",
                    definition=custom_def,
                    expected_revision=99,
                    creator="auditor",
                )
            assert exc_info.value.status_code == 409
            assert exc_info.value.custom_code == 40911

        # 冲突回滚后 rel-atomic-v2 绝对不能残留在 kb_releases 表中
        async with db_session.AsyncSessionLocal() as db:
            leaked = (
                await db.execute(
                    select(KbRelease).where(
                        KbRelease.tenant_id == tenant_id,
                        KbRelease.kb_id == kb_id,
                        KbRelease.release_code == "rel-atomic-v2",
                    ),
                )
            ).scalar_one_or_none()
            assert leaked is None

            binding_now = (
                await db.execute(
                    select(KbBinding).where(
                        KbBinding.tenant_id == tenant_id,
                        KbBinding.kb_id == kb_id,
                    ),
                )
            ).scalar_one()
            assert int(binding_now.revision) == 1

        # 使用相同 release_code 与正确 expected_revision=1 重试发布应一次成功
        async with db_session.AsyncSessionLocal() as db:
            published = await publish_kb_release(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                release_code="rel-atomic-v2",
                definition=custom_def,
                expected_revision=1,
                creator="auditor",
            )
            assert published["release_code"] == "rel-atomic-v2"
            assert published["active_release_code"] == "rel-atomic-v2"
            assert published["revision"] == 2

    asyncio.run(_run())
