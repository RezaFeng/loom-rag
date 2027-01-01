# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:15:00
# @Author  : yangyuexiong
# @File    : test_multi_instance_ha.py
"""验证多实例高可用原语：防脑裂围栏、Poison Pill 与自愈 Reconciler、Outbox 租约位掩码及发布 CAS 切换。"""

import asyncio
from datetime import timedelta
from pathlib import Path

import pytest
from sqlalchemy import select

from app.core.custom_exception import CustomException
from app.core.enums import IngestRunStatus, OutboxEventType, TransitionConflictKind
from app.db import session as db_session
from app.models.base import shanghai_now
from app.models.document import KbIngestRun
from app.models.outbox import KbOutboxEvent
from app.services.ingestion.transitions import (
    accept_submission,
    claim_run,
    enqueue_due_retry,
    fail_run_permanently,
    reclaim_expired_attempt,
    renew_lease_and_progress,
)
from app.services.publication.delivery import (
    ack_outbox_target,
    claim_pending_outbox_batch,
    enqueue_outbox_event,
)
from app.services.releases import register_immutable_release, switch_binding_cas
from app.utils.uuid_tools import deterministic_uuid5, generate_uuid7


async def _accept_ha_run(
    *,
    tenant_id: str = "tenant-ha",
    kb_id: str = "kb-ha",
    client_doc_id: str | None = None,
) -> tuple[str, str]:
    """在隔离数据库中通过正式 accept_submission 命令创建待入库文档与 QUEUED 任务。"""
    key = client_doc_id or f"ha-{generate_uuid7()}"
    async with db_session.AsyncSessionLocal() as db:
        res = await accept_submission(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            submission_key=key,
            request_digest=f"digest-{key}",
            title="企业知识库通用测试文档",
            mime_type="application/pdf",
            raw_sha256="a" * 64,
            raw_object_key=f"raw/{key}.pdf",
            release_code="default@1",
            client_doc_id=key,
        )
        assert res.applied is True
        assert res.data is not None
        return res.data.doc_uid, res.data.run_uid


def test_split_brain_fencing_epoch_rejection(isolated_db: Path) -> None:
    """验证互斥 CAS 认领拒绝存活节点并发抢占，并在租约过期回收后允许接管与旧围栏写拒绝。"""
    del isolated_db

    async def _run() -> None:
        """验证 Worker A 持有有效租约时 Worker B 被拒绝，过期回收重入队后 Worker B 接管并拒绝旧围栏续约。"""
        t0 = shanghai_now(naive=True)
        _, run_uid = await _accept_ha_run()

        async with db_session.AsyncSessionLocal() as db_a:
            claim_a = await claim_run(
                db_a,
                tenant_id="tenant-ha",
                kb_id="kb-ha",
                run_uid=run_uid,
                worker_owner="worker-a",
                lease_ttl_seconds=60,
                clock=lambda: t0,
            )
            assert claim_a.applied is True
            assert claim_a.data is not None
            assert claim_a.data.run_epoch == 1
            build_a = claim_a.data.build_uid

        async with db_session.AsyncSessionLocal() as db_b:
            rejected_claim = await claim_run(
                db_b,
                tenant_id="tenant-ha",
                kb_id="kb-ha",
                run_uid=run_uid,
                worker_owner="worker-b",
                lease_ttl_seconds=60,
                clock=lambda: t0 + timedelta(seconds=10),
            )
            assert rejected_claim.applied is False
            assert rejected_claim.conflict_kind == TransitionConflictKind.STALE_EPOCH_FENCED

        # 租约超过 60s 后由对账器回收并到期重入队，随后 Worker B 认领获得 epoch=2
        t_expired = t0 + timedelta(seconds=65)
        async with db_session.AsyncSessionLocal() as db_rec:
            rec = await reclaim_expired_attempt(
                db_rec,
                tenant_id="tenant-ha",
                kb_id="kb-ha",
                run_uid=run_uid,
                expected_epoch=1,
                expected_build_uid=build_a,
                retry_delay_seconds=5,
                clock=lambda: t_expired,
            )
            assert rec.applied is True
            enq = await enqueue_due_retry(
                db_rec,
                tenant_id="tenant-ha",
                kb_id="kb-ha",
                run_uid=run_uid,
                clock=lambda: t_expired + timedelta(seconds=10),
            )
            assert enq.applied is True

        t_takeover = t_expired + timedelta(seconds=12)
        async with db_session.AsyncSessionLocal() as db_b:
            claim_b = await claim_run(
                db_b,
                tenant_id="tenant-ha",
                kb_id="kb-ha",
                run_uid=run_uid,
                worker_owner="worker-b",
                lease_ttl_seconds=60,
                clock=lambda: t_takeover,
            )
            assert claim_b.applied is True
            assert claim_b.data is not None
            assert claim_b.data.run_epoch == 2

        async with db_session.AsyncSessionLocal() as db_a:
            stale_renew = await renew_lease_and_progress(
                db_a,
                tenant_id="tenant-ha",
                kb_id="kb-ha",
                run_uid=run_uid,
                worker_owner="worker-a",
                expected_epoch=1,
                clock=lambda: t_takeover + timedelta(seconds=5),
            )
            assert stale_renew.applied is False
            assert stale_renew.conflict_kind == TransitionConflictKind.STALE_EPOCH_FENCED

        async with db_session.AsyncSessionLocal() as db_b:
            active_renew = await renew_lease_and_progress(
                db_b,
                tenant_id="tenant-ha",
                kb_id="kb-ha",
                run_uid=run_uid,
                worker_owner="worker-b",
                expected_epoch=2,
                clock=lambda: t_takeover + timedelta(seconds=5),
            )
            assert active_renew.applied is True

    asyncio.run(_run())


def test_claim_document_execution_status_eligibility(isolated_db: Path) -> None:
    """验证仅 QUEUED 任务允许认领，FAILED 等终态任务拒绝原地认领且不被修改。"""
    del isolated_db

    async def _run() -> None:
        """分别验证 QUEUED 可认领、终态 FAILED 拒绝认领。"""
        t0 = shanghai_now(naive=True)
        _, queued_run_uid = await _accept_ha_run(client_doc_id="queued-eligible")
        _, failed_run_uid = await _accept_ha_run(client_doc_id="failed-terminal")

        async with db_session.AsyncSessionLocal() as db:
            c1 = await claim_run(
                db,
                tenant_id="tenant-ha",
                kb_id="kb-ha",
                run_uid=failed_run_uid,
                worker_owner="worker-1",
                lease_ttl_seconds=60,
                clock=lambda: t0,
            )
            assert c1.applied is True
            assert c1.data is not None
            f1 = await fail_run_permanently(
                db,
                tenant_id="tenant-ha",
                kb_id="kb-ha",
                run_uid=failed_run_uid,
                worker_owner="worker-1",
                expected_epoch=1,
                expected_build_uid=c1.data.build_uid,
                stage="parsing",
                error_code="PARSE_FATAL",
                error_detail="corrupted file",
                clock=lambda: t0 + timedelta(seconds=5),
            )
            assert f1.applied is True

            # 终态 FAILED 禁止再次认领
            c_failed = await claim_run(
                db,
                tenant_id="tenant-ha",
                kb_id="kb-ha",
                run_uid=failed_run_uid,
                worker_owner="worker-2",
                clock=lambda: t0 + timedelta(seconds=10),
            )
            assert c_failed.applied is False
            assert c_failed.conflict_kind == TransitionConflictKind.STATE_CONFLICT

            # QUEUED 任务可正常认领
            c_queued = await claim_run(
                db,
                tenant_id="tenant-ha",
                kb_id="kb-ha",
                run_uid=queued_run_uid,
                worker_owner="worker-2",
                clock=lambda: t0 + timedelta(seconds=10),
            )
            assert c_queued.applied is True
            assert c_queued.data is not None
            assert c_queued.data.run_epoch == 1

    asyncio.run(_run())


def test_claim_document_execution_concurrent_race_single_winner(isolated_db: Path) -> None:
    """验证并发争抢同一 QUEUED 任务时仅有一个 Worker 通过 CAS 胜出，其余均被拒绝。"""
    del isolated_db

    async def _run() -> None:
        """并发发起多会话认领请求并验证只有一个返回 epoch=1，其余失败。"""
        _, run_uid = await _accept_ha_run(client_doc_id="race-doc")

        async def _attempt(owner: str) -> int | None:
            """在独立数据库会话中尝试认领任务执行权。"""
            async with db_session.AsyncSessionLocal() as db:
                res = await claim_run(
                    db,
                    tenant_id="tenant-ha",
                    kb_id="kb-ha",
                    run_uid=run_uid,
                    worker_owner=owner,
                )
                return res.data.run_epoch if res.applied and res.data is not None else None

        results = await asyncio.gather(_attempt("w-1"), _attempt("w-2"), _attempt("w-3"))
        winners = [epoch for epoch in results if epoch is not None]
        assert winners == [1]
        assert results.count(None) == 2

    asyncio.run(_run())


def test_poison_pill_and_reconcile_stale_documents(isolated_db: Path) -> None:
    """验证连续 4 次失联触发 POISONED 熔断，且仅过期租约尝试允许回收。"""
    del isolated_db

    async def _run() -> None:
        """分别验证第 4 次失联直接转 POISONED 拒绝新认领，以及过期/新鲜租约的回收差异。"""
        t0 = shanghai_now(naive=True)
        _, poison_run_uid = await _accept_ha_run(client_doc_id="poison-doc")

        cur_t = t0
        for expected_crash in range(1, 5):
            async with db_session.AsyncSessionLocal() as db:
                claimed = await claim_run(
                    db,
                    tenant_id="tenant-ha",
                    kb_id="kb-ha",
                    run_uid=poison_run_uid,
                    worker_owner=f"worker-{expected_crash}",
                    lease_ttl_seconds=30,
                    clock=lambda t=cur_t: t,
                )
                assert claimed.applied is True
                assert claimed.data is not None
                assert claimed.data.run_epoch == expected_crash
                cur_t = cur_t + timedelta(seconds=35)
                reclaimed = await reclaim_expired_attempt(
                    db,
                    tenant_id="tenant-ha",
                    kb_id="kb-ha",
                    run_uid=poison_run_uid,
                    expected_epoch=expected_crash,
                    expected_build_uid=claimed.data.build_uid,
                    retry_delay_seconds=5,
                    clock=lambda t=cur_t: t,
                )
                assert reclaimed.applied is True
                assert reclaimed.data is not None
                if expected_crash < 4:
                    assert reclaimed.data.next_status == IngestRunStatus.RETRY_WAIT.value
                    cur_t = cur_t + timedelta(seconds=10)
                    enq = await enqueue_due_retry(
                        db,
                        tenant_id="tenant-ha",
                        kb_id="kb-ha",
                        run_uid=poison_run_uid,
                        clock=lambda t=cur_t: t,
                    )
                    assert enq.applied is True
                else:
                    assert reclaimed.data.next_status == IngestRunStatus.POISONED.value

        async with db_session.AsyncSessionLocal() as db:
            refused = await claim_run(
                db,
                tenant_id="tenant-ha",
                kb_id="kb-ha",
                run_uid=poison_run_uid,
                worker_owner="worker-5",
                clock=lambda: cur_t + timedelta(seconds=10),
            )
            assert refused.applied is False
            assert refused.conflict_kind == TransitionConflictKind.STATE_CONFLICT

        _, stale_run_uid = await _accept_ha_run(client_doc_id="stale-doc")
        _, fresh_run_uid = await _accept_ha_run(client_doc_id="fresh-doc")

        async with db_session.AsyncSessionLocal() as db:
            c_stale = await claim_run(
                db,
                tenant_id="tenant-ha",
                kb_id="kb-ha",
                run_uid=stale_run_uid,
                worker_owner="w-stale",
                lease_ttl_seconds=30,
                clock=lambda: t0,
            )
            c_fresh = await claim_run(
                db,
                tenant_id="tenant-ha",
                kb_id="kb-ha",
                run_uid=fresh_run_uid,
                worker_owner="w-fresh",
                lease_ttl_seconds=120,
                clock=lambda: t0,
            )
            assert c_stale.applied is True
            assert c_stale.data is not None
            assert c_fresh.applied is True
            assert c_fresh.data is not None

            rec_stale = await reclaim_expired_attempt(
                db,
                tenant_id="tenant-ha",
                kb_id="kb-ha",
                run_uid=stale_run_uid,
                expected_epoch=1,
                expected_build_uid=c_stale.data.build_uid,
                clock=lambda: t0 + timedelta(seconds=40),
            )
            rec_fresh = await reclaim_expired_attempt(
                db,
                tenant_id="tenant-ha",
                kb_id="kb-ha",
                run_uid=fresh_run_uid,
                expected_epoch=1,
                expected_build_uid=c_fresh.data.build_uid,
                clock=lambda: t0 + timedelta(seconds=40),
            )
            assert rec_stale.applied is True
            assert rec_fresh.applied is False

        async with db_session.AsyncSessionLocal() as db:
            stale_after = (await db.execute(select(KbIngestRun).where(KbIngestRun.run_uid == stale_run_uid))).scalar_one()
            fresh_after = (await db.execute(select(KbIngestRun).where(KbIngestRun.run_uid == fresh_run_uid))).scalar_one()
            assert stale_after.run_status == IngestRunStatus.RETRY_WAIT.value
            assert stale_after.crash_count == 1
            assert fresh_after.run_status == IngestRunStatus.RUNNING.value
            assert fresh_after.crash_count == 0
            assert fresh_after.heartbeat_time is not None

    asyncio.run(_run())


def test_outbox_multi_consumer_lease_and_bitmask_ack(isolated_db: Path) -> None:
    """验证 Outbox 多消费者租约互斥认领、过期重领及多目标位掩码确认退出队列。"""
    del isolated_db

    async def _run() -> None:
        """入队 target_mask=3 事件并验证双消费者互斥、半完成重领与全完成出队。"""
        doc_uid = generate_uuid7()
        dedup_key = deterministic_uuid5("outbox", "tenant-ha", "kb-ha", doc_uid, 1)

        async with db_session.AsyncSessionLocal() as db:
            event = await enqueue_outbox_event(
                db,
                tenant_id="tenant-ha",
                kb_id="kb-ha",
                doc_uid=doc_uid,
                doc_version=1,
                build_uid=generate_uuid7(),
                dedup_key=dedup_key,
                event_type=OutboxEventType.UPSERT_INDEX,
                payload={
                    "doc_uid": doc_uid,
                    "doc_version": 1,
                },
                target_mask=3,
            )
            event_id = event.id

        async with db_session.AsyncSessionLocal() as db_c1:
            batch_c1 = await claim_pending_outbox_batch(db_c1, batch_size=10, lease_seconds=60)
            assert len(batch_c1) == 1
            assert batch_c1[0].id == event_id
            assert batch_c1[0].locked_until is not None

        async with db_session.AsyncSessionLocal() as db_c2:
            batch_c2 = await claim_pending_outbox_batch(db_c2, batch_size=10, lease_seconds=60)
            assert batch_c2 == []

        async with db_session.AsyncSessionLocal() as db_c1:
            mask_after_bit0 = await ack_outbox_target(db_c1, event_id=event_id, completed_bit=1)
            assert mask_after_bit0 == 1

            row = (
                await db_c1.execute(
                    select(KbOutboxEvent).where(KbOutboxEvent.id == event_id),
                )
            ).scalar_one()
            row.locked_until = shanghai_now(naive=True) - timedelta(seconds=5)
            await db_c1.commit()

        async with db_session.AsyncSessionLocal() as db_c2:
            reclaimed = await claim_pending_outbox_batch(db_c2, batch_size=10, lease_seconds=60)
            assert [item.id for item in reclaimed] == [event_id]

            mask_after_bit1 = await ack_outbox_target(db_c2, event_id=event_id, completed_bit=2)
            assert mask_after_bit1 == 3

        async with db_session.AsyncSessionLocal() as db_check:
            remaining = await claim_pending_outbox_batch(db_check, batch_size=10, lease_seconds=60)
            assert remaining == []

    asyncio.run(_run())


def test_immutable_release_and_binding_cas_conflict(isolated_db: Path) -> None:
    """验证不可变发布版本禁止重复写入，以及绑定切换在 CAS 冲突时抛出 409 并正确推进版本号。"""
    del isolated_db

    async def _run() -> None:
        """登记两版发布快照，校验重复 409、首次绑定、CAS 冲突 409 与合法切换。"""
        async with db_session.AsyncSessionLocal() as db:
            rel_v1 = await register_immutable_release(
                db,
                tenant_id="tenant-rel",
                kb_id="kb-rel",
                release_code="rel-2026-v1",
                release_version=1,
                compiled_digest="digest-v1",
                definition_json={
                    "pipeline": "v1",
                },
                index_contract_json={
                    "vector_provider": "qdrant",
                    "embedding": {"model": "bge-m3", "dimensions": 1024, "metric": "cosine"},
                },
                creator="tester",
            )
            assert rel_v1.release_code == "rel-2026-v1"

            with pytest.raises(CustomException) as dup_exc:
                await register_immutable_release(
                    db,
                    tenant_id="tenant-rel",
                    kb_id="kb-rel",
                    release_code="rel-2026-v1",
                    release_version=1,
                    compiled_digest="digest-v1-dup",
                    definition_json={
                        "pipeline": "v1",
                    },
                    index_contract_json={
                        "vector_provider": "qdrant",
                        "embedding": {"model": "bge-m3", "dimensions": 1024, "metric": "cosine"},
                    },
                )
            assert dup_exc.value.status_code == 409

            await register_immutable_release(
                db,
                tenant_id="tenant-rel",
                kb_id="kb-rel",
                release_code="rel-2026-v2",
                release_version=2,
                compiled_digest="digest-v2",
                definition_json={
                    "pipeline": "v2",
                },
                index_contract_json={
                    "vector_provider": "qdrant",
                    "embedding": {"model": "bge-m3", "dimensions": 1024, "metric": "cosine"},
                },
            )

            binding_v1 = await switch_binding_cas(
                db,
                tenant_id="tenant-rel",
                kb_id="kb-rel",
                target_release_code="rel-2026-v1",
                target_generation=1,
                expected_revision=None,
            )
            assert binding_v1.active_release_code == "rel-2026-v1"
            assert binding_v1.revision == 1
            assert binding_v1.previous_release_code is None

            with pytest.raises(CustomException) as cas_exc:
                await switch_binding_cas(
                    db,
                    tenant_id="tenant-rel",
                    kb_id="kb-rel",
                    target_release_code="rel-2026-v2",
                    target_generation=2,
                    expected_revision=99,
                )
            assert cas_exc.value.status_code == 409

            binding_v2 = await switch_binding_cas(
                db,
                tenant_id="tenant-rel",
                kb_id="kb-rel",
                target_release_code="rel-2026-v2",
                target_generation=2,
                expected_revision=1,
            )
            assert binding_v2.active_release_code == "rel-2026-v2"
            assert binding_v2.active_generation == 2
            assert binding_v2.revision == 2
            assert binding_v2.previous_release_code == "rel-2026-v1"

    asyncio.run(_run())
