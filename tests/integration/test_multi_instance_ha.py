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
            title="电力安全规程测试文档",
            mime_type="application/pdf",
            doc_sha256="a" * 64,
            raw_object_key=f"raw/{doc_uid}.pdf",
        )
        db.add(doc)
        await db.commit()
        await db.refresh(doc)
        return doc


def test_split_brain_fencing_epoch_rejection(isolated_db: Path) -> None:
    """验证脑裂场景下新 Worker 夺权后旧 Worker 心跳续约被围栏代数拒绝。"""
    del isolated_db

    async def _run() -> None:
        """模拟 Worker A 与 Worker B 并发夺权并校验各自心跳续约结果。"""
        doc = await _create_test_document()

        async with db_session.AsyncSessionLocal() as db_a:
            epoch_a = await claim_document_execution(
                db_a,
                tenant_id=doc.tenant_id,
                kb_id=doc.kb_id,
                doc_uid=doc.doc_uid,
            )
            assert epoch_a == 1

        async with db_session.AsyncSessionLocal() as db_b:
            epoch_b = await claim_document_execution(
                db_b,
                tenant_id=doc.tenant_id,
                kb_id=doc.kb_id,
                doc_uid=doc.doc_uid,
            )
            assert epoch_b == 2

        async with db_session.AsyncSessionLocal() as db_a:
            stale_renew = await renew_document_heartbeat(
                db_a,
                tenant_id=doc.tenant_id,
                kb_id=doc.kb_id,
                doc_uid=doc.doc_uid,
                expected_epoch=1,
            )
            assert stale_renew is False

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
