# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 18:30:00
# @Author  : yangyuexiong
# @File    : test_stage2_audit_fixes.py
"""Stage 2 审计修复专项单元测试：原子 CAS 自愈、发布事务回滚、Outbox 位掩码与本体枚举默认值。"""

import asyncio
from datetime import timedelta
from pathlib import Path

import pytest
from sqlalchemy import select, update

from app.core.custom_exception import CustomException
from app.core.enums import ConceptRelationType, IngestRunStatus, OutboxEventType, TransitionConflictKind
from app.db import session as db_session
from app.models.base import shanghai_now
from app.models.document import KbIngestRun
from app.models.ontology import KbConcept
from app.models.outbox import KbOutboxEvent
from app.models.release import KbBinding, KbRelease
from app.services.ingestion.transitions import (
    accept_submission,
    claim_run,
    enqueue_due_retry,
    reclaim_expired_attempt,
    renew_lease_and_progress,
)
from app.services.publication.delivery import (
    ack_outbox_target,
    claim_pending_outbox_batch,
    enqueue_outbox_event,
    has_outbox_target_bit,
    is_outbox_target_completed,
)
from app.services.releases import register_immutable_release, switch_binding_cas
from app.utils.uuid_tools import deterministic_uuid5, generate_uuid7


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


def test_atomic_release_and_binding_switch_rollback_on_40911_conflict(isolated_db: Path) -> None:
    """验证 auto_commit=False 支持同事务登记发布并切换绑定，冲突回滚后不残留 release_code。"""
    del isolated_db

    async def _run() -> None:
        """先提交 v1，再在单事务内登记 v2 并故意触发 40911 回滚，确认 v2 未落库且可重试成功。"""
        async with db_session.AsyncSessionLocal() as db:
            await register_immutable_release(
                db,
                tenant_id="tenant-tx",
                kb_id="kb-tx",
                release_code="rel-v1",
                release_version=1,
                compiled_digest="digest-v1",
                definition_json={"stage": "v1"},
                index_contract_json={
                    "vector_provider": "qdrant",
                    "embedding": {"model": "bge-m3", "dimensions": 1024, "metric": "cosine"},
                },
                auto_commit=False,
            )
            binding_v1 = await switch_binding_cas(
                db,
                tenant_id="tenant-tx",
                kb_id="kb-tx",
                target_release_code="rel-v1",
                target_generation=1,
                expected_revision=0,
                auto_commit=False,
            )
            await db.commit()
            assert binding_v1.revision == 1

        # 同一事务内先 flush 新发布 rel-v2，再因 expected_revision 错误触发 40911 并回滚整个事务。
        async with db_session.AsyncSessionLocal() as db:
            await register_immutable_release(
                db,
                tenant_id="tenant-tx",
                kb_id="kb-tx",
                release_code="rel-v2",
                release_version=2,
                compiled_digest="digest-v2",
                definition_json={"stage": "v2"},
                index_contract_json={
                    "vector_provider": "qdrant",
                    "embedding": {"model": "bge-m3", "dimensions": 1024, "metric": "cosine"},
                },
                auto_commit=False,
            )
            with pytest.raises(CustomException) as exc_info:
                await switch_binding_cas(
                    db,
                    tenant_id="tenant-tx",
                    kb_id="kb-tx",
                    target_release_code="rel-v2",
                    target_generation=2,
                    expected_revision=999,
                    auto_commit=False,
                )
            assert exc_info.value.status_code == 409
            assert exc_info.value.custom_code == 40911
            await db.rollback()

        # 校验 rel-v2 未被持久化，且绑定仍停留在 rel-v1 (revision=1)。
        async with db_session.AsyncSessionLocal() as db:
            leaked_release = (
                await db.execute(
                    select(KbRelease).where(
                        KbRelease.tenant_id == "tenant-tx",
                        KbRelease.kb_id == "kb-tx",
                        KbRelease.release_code == "rel-v2",
                    ),
                )
            ).scalar_one_or_none()
            assert leaked_release is None

            current_binding = (
                await db.execute(
                    select(KbBinding).where(
                        KbBinding.tenant_id == "tenant-tx",
                        KbBinding.kb_id == "kb-tx",
                    ),
                )
            ).scalar_one()
            assert current_binding.active_release_code == "rel-v1"
            assert current_binding.revision == 1

        # 相同 release_code=rel-v2 未被烧毁，使用正确 expected_revision=1 可一次提交成功。
        async with db_session.AsyncSessionLocal() as db:
            await register_immutable_release(
                db,
                tenant_id="tenant-tx",
                kb_id="kb-tx",
                release_code="rel-v2",
                release_version=2,
                compiled_digest="digest-v2",
                definition_json={"stage": "v2"},
                index_contract_json={
                    "vector_provider": "qdrant",
                    "embedding": {"model": "bge-m3", "dimensions": 1024, "metric": "cosine"},
                },
                auto_commit=False,
            )
            binding_v2 = await switch_binding_cas(
                db,
                tenant_id="tenant-tx",
                kb_id="kb-tx",
                target_release_code="rel-v2",
                target_generation=2,
                expected_revision=1,
                auto_commit=False,
            )
            await db.commit()
            assert binding_v2.active_release_code == "rel-v2"
            assert binding_v2.previous_release_code == "rel-v1"
            assert binding_v2.revision == 2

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


def test_kb_concept_relation_kind_uses_concept_relation_type_enum_default(isolated_db: Path) -> None:
    """验证 KbConcept.relation_kind 列默认值为 ConceptRelationType.IS_A.value 并可持久化。"""
    del isolated_db

    relation_col = KbConcept.__table__.columns["relation_kind"]
    assert relation_col.default is not None
    assert relation_col.default.arg == ConceptRelationType.IS_A.value

    async def _run() -> None:
        """插入未显式指定 relation_kind 的概念记录，验证落库值为 is_a。"""
        concept_uid = generate_uuid7()
        async with db_session.AsyncSessionLocal() as db:
            concept = KbConcept(
                concept_uid=concept_uid,
                tenant_id="tenant-ont",
                kb_id="kb-ont",
                concept_code="concept_root",
                canonical_label="通用根概念",
            )
            db.add(concept)
            await db.commit()

        async with db_session.AsyncSessionLocal() as db:
            loaded = (await db.execute(select(KbConcept).where(KbConcept.concept_uid == concept_uid))).scalar_one()
            assert loaded.relation_kind == ConceptRelationType.IS_A.value

    asyncio.run(_run())
