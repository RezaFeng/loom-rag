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
from app.core.enums import DocumentIngestStatus, OutboxEventType
from app.db import session as db_session
from app.models.base import shanghai_now
from app.models.document import KbDocument
from app.models.outbox import KbOutboxEvent
from app.services.binding_service import register_immutable_release, switch_binding_cas
from app.services.fencing_service import (
    claim_document_execution,
    reconcile_stale_documents,
    record_worker_crash,
    renew_document_heartbeat,
)
from app.services.outbox_service import (
    ack_outbox_target,
    claim_pending_outbox_batch,
    enqueue_outbox_event,
)
from app.utils.uuid_tools import deterministic_uuid5, generate_uuid7


async def _create_test_document(
    *,
    tenant_id: str = "tenant-ha",
    kb_id: str = "kb-ha",
    client_doc_id: str | None = None,
) -> KbDocument:
    """在隔离数据库中插入一条待入库测试文档记录。"""
    doc_uid = generate_uuid7()
    async with db_session.AsyncSessionLocal() as db:
        doc = KbDocument(
            doc_uid=doc_uid,
            tenant_id=tenant_id,
            kb_id=kb_id,
            client_doc_id=client_doc_id or f"client-{doc_uid}",
            title="企业知识库通用测试文档",
            mime_type="application/pdf",
            doc_sha256="a" * 64,
            raw_object_key=f"raw/{doc_uid}.pdf",
        )
        db.add(doc)
        await db.commit()
        await db.refresh(doc)
        return doc


def test_split_brain_fencing_epoch_rejection(isolated_db: Path) -> None:
    """验证互斥 CAS 认领拒绝存活节点并发抢占，并在心跳超时后允许接管与旧围栏写拒绝。"""
    del isolated_db

    async def _run() -> None:
        """验证 Worker A 持有新鲜心跳时 Worker B 被拒绝，心跳老化后 Worker B 通过 CAS 接管并拒绝旧围栏续约。"""
        doc = await _create_test_document()

        async with db_session.AsyncSessionLocal() as db_a:
            epoch_a = await claim_document_execution(
                db_a,
                tenant_id=doc.tenant_id,
                kb_id=doc.kb_id,
                doc_uid=doc.doc_uid,
                stale_timeout_seconds=60,
            )
            assert epoch_a == 1

        async with db_session.AsyncSessionLocal() as db_b:
            rejected_claim = await claim_document_execution(
                db_b,
                tenant_id=doc.tenant_id,
                kb_id=doc.kb_id,
                doc_uid=doc.doc_uid,
                stale_timeout_seconds=60,
            )
            assert rejected_claim is None

            row_during_live = (
                await db_b.execute(
                    select(KbDocument).where(KbDocument.doc_uid == doc.doc_uid),
                )
            ).scalar_one()
            assert row_during_live.processing_epoch == 1
            assert row_during_live.ingest_status == DocumentIngestStatus.PROCESSING.value
            assert row_during_live.heartbeat_time is not None

            # 将 Worker A 的心跳老化至超过 stale_timeout_seconds，模拟节点僵死失联。
            row_during_live.heartbeat_time = shanghai_now(naive=True) - timedelta(seconds=120)
            await db_b.commit()

        async with db_session.AsyncSessionLocal() as db_b:
            epoch_b = await claim_document_execution(
                db_b,
                tenant_id=doc.tenant_id,
                kb_id=doc.kb_id,
                doc_uid=doc.doc_uid,
                stale_timeout_seconds=60,
            )
            assert epoch_b == 2

            row_after_takeover = (
                await db_b.execute(
                    select(KbDocument).where(KbDocument.doc_uid == doc.doc_uid),
                )
            ).scalar_one()
            assert row_after_takeover.processing_epoch == 2
            assert row_after_takeover.ingest_status == DocumentIngestStatus.PROCESSING.value
            assert row_after_takeover.heartbeat_time is not None

        async with db_session.AsyncSessionLocal() as db_a:
            stale_renew = await renew_document_heartbeat(
                db_a,
                tenant_id=doc.tenant_id,
                kb_id=doc.kb_id,
                doc_uid=doc.doc_uid,
                expected_epoch=1,
            )
            assert stale_renew is False

            stale_crash = await record_worker_crash(
                db_a,
                tenant_id=doc.tenant_id,
                kb_id=doc.kb_id,
                doc_uid=doc.doc_uid,
                expected_epoch=1,
            )
            assert stale_crash is None

        async with db_session.AsyncSessionLocal() as db_b:
            active_renew = await renew_document_heartbeat(
                db_b,
                tenant_id=doc.tenant_id,
                kb_id=doc.kb_id,
                doc_uid=doc.doc_uid,
                expected_epoch=2,
            )
            assert active_renew is True

    asyncio.run(_run())


def test_claim_document_execution_status_eligibility(isolated_db: Path) -> None:
    """验证仅 QUEUED/FAILED 及无心跳或超时 PROCESSING 文档允许认领，终态文档返回 None 且不被修改。"""
    del isolated_db

    async def _run() -> None:
        """分别验证 FAILED 可重领、PROCESSING 空心跳可接管，以及 COMPLETED/COMPLETED_WITH_DEGRADATION 拒绝认领。"""
        failed_doc = await _create_test_document(client_doc_id="failed-doc")
        null_hb_doc = await _create_test_document(client_doc_id="null-hb-doc")
        completed_doc = await _create_test_document(client_doc_id="completed-doc")
        degraded_doc = await _create_test_document(client_doc_id="degraded-doc")

        async with db_session.AsyncSessionLocal() as db:
            rows = {
                doc.client_doc_id: (
                    await db.execute(
                        select(KbDocument).where(KbDocument.doc_uid == doc.doc_uid),
                    )
                ).scalar_one()
                for doc in (failed_doc, null_hb_doc, completed_doc, degraded_doc)
            }
            rows["failed-doc"].ingest_status = DocumentIngestStatus.FAILED.value
            rows["failed-doc"].processing_epoch = 3
            rows["null-hb-doc"].ingest_status = DocumentIngestStatus.PROCESSING.value
            rows["null-hb-doc"].processing_epoch = 2
            rows["null-hb-doc"].heartbeat_time = None
            rows["completed-doc"].ingest_status = DocumentIngestStatus.COMPLETED.value
            rows["completed-doc"].processing_epoch = 5
            rows["degraded-doc"].ingest_status = DocumentIngestStatus.COMPLETED_WITH_DEGRADATION.value
            rows["degraded-doc"].processing_epoch = 6
            await db.commit()

        async with db_session.AsyncSessionLocal() as db:
            assert (
                await claim_document_execution(
                    db,
                    tenant_id=failed_doc.tenant_id,
                    kb_id=failed_doc.kb_id,
                    doc_uid=failed_doc.doc_uid,
                )
                == 4
            )
            assert (
                await claim_document_execution(
                    db,
                    tenant_id=null_hb_doc.tenant_id,
                    kb_id=null_hb_doc.kb_id,
                    doc_uid=null_hb_doc.doc_uid,
                )
                == 3
            )
            assert (
                await claim_document_execution(
                    db,
                    tenant_id=completed_doc.tenant_id,
                    kb_id=completed_doc.kb_id,
                    doc_uid=completed_doc.doc_uid,
                )
                is None
            )
            assert (
                await claim_document_execution(
                    db,
                    tenant_id=degraded_doc.tenant_id,
                    kb_id=degraded_doc.kb_id,
                    doc_uid=degraded_doc.doc_uid,
                )
                is None
            )

        async with db_session.AsyncSessionLocal() as db:
            completed_after = (
                await db.execute(
                    select(KbDocument).where(KbDocument.doc_uid == completed_doc.doc_uid),
                )
            ).scalar_one()
            degraded_after = (
                await db.execute(
                    select(KbDocument).where(KbDocument.doc_uid == degraded_doc.doc_uid),
                )
            ).scalar_one()
            assert completed_after.ingest_status == DocumentIngestStatus.COMPLETED.value
            assert completed_after.processing_epoch == 5
            assert degraded_after.ingest_status == DocumentIngestStatus.COMPLETED_WITH_DEGRADATION.value
            assert degraded_after.processing_epoch == 6

    asyncio.run(_run())


def test_claim_document_execution_concurrent_race_single_winner(isolated_db: Path) -> None:
    """验证并发争抢同一 QUEUED 文档时仅有一个 Worker 通过 CAS 胜出，其余均返回 None。"""
    del isolated_db

    async def _run() -> None:
        """并发发起多会话认领请求并验证只有一个返回 epoch=1，其余返回 None。"""
        doc = await _create_test_document(client_doc_id="race-doc")

        async def _attempt() -> int | None:
            """在独立数据库会话中尝试认领文档执行权。"""
            async with db_session.AsyncSessionLocal() as db:
                return await claim_document_execution(
                    db,
                    tenant_id=doc.tenant_id,
                    kb_id=doc.kb_id,
                    doc_uid=doc.doc_uid,
                )

        results = await asyncio.gather(_attempt(), _attempt(), _attempt())
        winners = [epoch for epoch in results if epoch is not None]
        assert winners == [1]
        assert results.count(None) == 2

    asyncio.run(_run())


def test_poison_pill_and_reconcile_stale_documents(isolated_db: Path) -> None:
    """验证连续 4 次崩溃触发 POISONED 熔断，以及 Reconciler 仅回收超时心跳文档。"""
    del isolated_db

    async def _run() -> None:
        """分别验证毒文档熔断拒绝新认领，以及超时/新鲜两类文档的巡检差异。"""
        poison_doc = await _create_test_document(client_doc_id="poison-doc")
        for expected_crash in range(1, 5):
            async with db_session.AsyncSessionLocal() as db:
                epoch = await claim_document_execution(
                    db,
                    tenant_id=poison_doc.tenant_id,
                    kb_id=poison_doc.kb_id,
                    doc_uid=poison_doc.doc_uid,
                )
                assert epoch == expected_crash
                next_status = await record_worker_crash(
                    db,
                    tenant_id=poison_doc.tenant_id,
                    kb_id=poison_doc.kb_id,
                    doc_uid=poison_doc.doc_uid,
                    expected_epoch=epoch,
                )
                if expected_crash < 4:
                    assert next_status == DocumentIngestStatus.QUEUED
                else:
                    assert next_status == DocumentIngestStatus.POISONED

        async with db_session.AsyncSessionLocal() as db:
            refused = await claim_document_execution(
                db,
                tenant_id=poison_doc.tenant_id,
                kb_id=poison_doc.kb_id,
                doc_uid=poison_doc.doc_uid,
            )
            assert refused is None

        stale_doc = await _create_test_document(client_doc_id="stale-doc")
        fresh_doc = await _create_test_document(client_doc_id="fresh-doc")

        async with db_session.AsyncSessionLocal() as db:
            assert (
                await claim_document_execution(
                    db,
                    tenant_id=stale_doc.tenant_id,
                    kb_id=stale_doc.kb_id,
                    doc_uid=stale_doc.doc_uid,
                )
                == 1
            )
            assert (
                await claim_document_execution(
                    db,
                    tenant_id=fresh_doc.tenant_id,
                    kb_id=fresh_doc.kb_id,
                    doc_uid=fresh_doc.doc_uid,
                )
                == 1
            )

            stale_row = (
                await db.execute(
                    select(KbDocument).where(KbDocument.doc_uid == stale_doc.doc_uid),
                )
            ).scalar_one()
            stale_row.heartbeat_time = shanghai_now(naive=True) - timedelta(seconds=120)
            await db.commit()

        async with db_session.AsyncSessionLocal() as db:
            reconciled = await reconcile_stale_documents(db, stale_timeout_seconds=60)
            assert reconciled == [stale_doc.doc_uid]

        async with db_session.AsyncSessionLocal() as db:
            stale_after = (
                await db.execute(
                    select(KbDocument).where(KbDocument.doc_uid == stale_doc.doc_uid),
                )
            ).scalar_one()
            fresh_after = (
                await db.execute(
                    select(KbDocument).where(KbDocument.doc_uid == fresh_doc.doc_uid),
                )
            ).scalar_one()
            assert stale_after.ingest_status == DocumentIngestStatus.QUEUED.value
            assert stale_after.crash_count == 1
            assert stale_after.heartbeat_time is None
            assert fresh_after.ingest_status == DocumentIngestStatus.PROCESSING.value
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
                    "dims": 1024,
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
                        "dims": 1024,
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
                    "dims": 1024,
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
