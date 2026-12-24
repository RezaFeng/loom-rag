# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 18:30:00
# @Author  : yangyuexiong
# @File    : test_stage2_audit_fixes.py
"""Stage 2 审计修复专项单元测试：原子 CAS 自愈、发布事务回滚、Outbox 位掩码与本体枚举默认值。"""

import asyncio
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import select, update

from app.core.custom_exception import CustomException
from app.core.enums import ConceptRelationType, DocumentIngestStatus, OutboxEventType
from app.db import session as db_session
from app.models.base import shanghai_now
from app.models.document import KbDocument
from app.models.ontology import KbConcept
from app.models.outbox import KbOutboxEvent
from app.models.release import KbBinding, KbRelease
from app.services.binding_service import register_immutable_release, switch_binding_cas
from app.services.fencing_service import (
    claim_document_execution,
    reconcile_stale_documents,
    renew_document_heartbeat,
)
from app.services.outbox_service import (
    ack_outbox_target,
    claim_pending_outbox_batch,
    enqueue_outbox_event,
    has_outbox_target_bit,
    is_outbox_target_completed,
)
from app.utils.uuid_tools import deterministic_uuid5, generate_uuid7


async def _insert_document(
    *,
    tenant_id: str = "tenant-s2",
    kb_id: str = "kb-s2",
    client_doc_id: str | None = None,
    ingest_status: DocumentIngestStatus = DocumentIngestStatus.QUEUED,
    processing_epoch: int = 0,
    crash_count: int = 0,
    heartbeat_offset_seconds: int | None = None,
    update_offset_seconds: int = 0,
) -> KbDocument:
    """在测试隔离数据库中插入指定状态与时间戳的文档记录。"""
    doc_uid = generate_uuid7()
    now = shanghai_now(naive=True)
    update_time = now - timedelta(seconds=update_offset_seconds)
    heartbeat_time = None if heartbeat_offset_seconds is None else now - timedelta(seconds=heartbeat_offset_seconds)

    async with db_session.AsyncSessionLocal() as db:
        doc = KbDocument(
            doc_uid=doc_uid,
            tenant_id=tenant_id,
            kb_id=kb_id,
            client_doc_id=client_doc_id or f"doc-{doc_uid}",
            title="通用技术文档样本",
            mime_type="application/pdf",
            doc_sha256="c" * 64,
            raw_object_key=f"raw/{doc_uid}.pdf",
            ingest_status=ingest_status.value,
            processing_epoch=processing_epoch,
            crash_count=crash_count,
            heartbeat_time=heartbeat_time,
            update_time=update_time,
        )
        db.add(doc)
        await db.commit()
        if update_offset_seconds > 0:
            await db.execute(
                update(KbDocument).where(KbDocument.doc_uid == doc_uid).values(update_time=update_time),
            )
            await db.commit()
        await db.refresh(doc)
        return doc


def test_reconcile_stale_documents_skips_when_concurrent_heartbeat_renews(isolated_db: Path) -> None:
    """验证 Reconciler 在候选扫描后若并发 Worker 续约心跳，原子 SQL CAS 会安全跳过该文档。"""
    del isolated_db

    async def _run() -> None:
        """在 SELECT 与 CAS UPDATE 之间注入并发心跳续约，验证 CAS 返回 0 行并保持 PROCESSING 状态。"""
        doc = await _insert_document(
            client_doc_id="race-hb-doc",
            ingest_status=DocumentIngestStatus.PROCESSING,
            processing_epoch=3,
            crash_count=0,
            heartbeat_offset_seconds=120,
        )

        async with db_session.AsyncSessionLocal() as reconcile_db:
            real_execute = reconcile_db.execute
            renewed_once = False

            async def _execute_with_concurrent_renew(statement: Any, *args: Any, **kwargs: Any) -> Any:
                """首次候选 SELECT 后立即在独立会话中续约心跳，复现 TOCTOU 竞争窗口。"""
                nonlocal renewed_once
                result = await real_execute(statement, *args, **kwargs)
                if not renewed_once and getattr(statement, "is_select", False):
                    renewed_once = True
                    async with db_session.AsyncSessionLocal() as worker_db:
                        renewed = await renew_document_heartbeat(
                            worker_db,
                            tenant_id=doc.tenant_id,
                            kb_id=doc.kb_id,
                            doc_uid=doc.doc_uid,
                            expected_epoch=3,
                        )
                        assert renewed is True
                return result

            reconcile_db.execute = _execute_with_concurrent_renew  # type: ignore[method-assign]
            reconciled = await reconcile_stale_documents(reconcile_db, stale_timeout_seconds=60)

        assert renewed_once is True
        assert reconciled == []
        assert reconciled.requeued_doc_uids == []
        assert reconciled.requeued_documents == []
        assert reconciled.poisoned_doc_uids == []
        assert reconciled.skipped_cas_count == 1

        async with db_session.AsyncSessionLocal() as verify_db:
            after = (await verify_db.execute(select(KbDocument).where(KbDocument.doc_uid == doc.doc_uid))).scalar_one()
            assert after.ingest_status == DocumentIngestStatus.PROCESSING.value
            assert after.processing_epoch == 3
            assert after.crash_count == 0
            assert after.heartbeat_time is not None

    asyncio.run(_run())


def test_reconcile_recovers_stuck_queued_and_separates_poisoned_and_fresh(isolated_db: Path) -> None:
    """验证滞留 QUEUED（无心跳且更新时间超时）会被自愈重排并输出结构化列表，新鲜 QUEUED 不受影响。"""
    del isolated_db

    async def _run() -> None:
        """同时构造滞留 QUEUED、新鲜 QUEUED 与达到熔断阈值的超时 PROCESSING 文档并验证巡检输出。"""
        stuck_queued = await _insert_document(
            client_doc_id="stuck-queued",
            ingest_status=DocumentIngestStatus.QUEUED,
            heartbeat_offset_seconds=None,
            update_offset_seconds=180,
        )
        fresh_queued = await _insert_document(
            client_doc_id="fresh-queued",
            ingest_status=DocumentIngestStatus.QUEUED,
            heartbeat_offset_seconds=None,
            update_offset_seconds=5,
        )
        about_to_poison = await _insert_document(
            client_doc_id="about-to-poison",
            ingest_status=DocumentIngestStatus.PROCESSING,
            processing_epoch=4,
            crash_count=3,
            heartbeat_offset_seconds=120,
        )

        async with db_session.AsyncSessionLocal() as db:
            result = await reconcile_stale_documents(
                db,
                stale_timeout_seconds=60,
                queued_stale_timeout_seconds=90,
                poison_threshold=4,
            )

        assert set(result) == {stuck_queued.doc_uid, about_to_poison.doc_uid}
        assert result.requeued_doc_uids == [stuck_queued.doc_uid]
        assert len(result.requeued_documents) == 1
        assert result.requeued_documents[0].doc_uid == stuck_queued.doc_uid
        assert result.requeued_documents[0].tenant_id == stuck_queued.tenant_id
        assert result.requeued_documents[0].kb_id == stuck_queued.kb_id
        assert result.requeued_documents[0].previous_status == DocumentIngestStatus.QUEUED.value
        assert result.requeued_documents[0].next_status == DocumentIngestStatus.QUEUED.value
        assert result.poisoned_doc_uids == [about_to_poison.doc_uid]
        assert len(result.poisoned_documents) == 1
        assert result.poisoned_documents[0].crash_count == 4
        assert result.poisoned_documents[0].processing_epoch == 5
        assert result.skipped_cas_count == 0

        async with db_session.AsyncSessionLocal() as db:
            # 滞留 QUEUED 自愈后 update_time 已刷新，紧接着的下一轮巡检不应重复命中。
            second_pass = await reconcile_stale_documents(
                db,
                stale_timeout_seconds=60,
                queued_stale_timeout_seconds=90,
                poison_threshold=4,
            )
            assert second_pass == []

            stuck_after = (await db.execute(select(KbDocument).where(KbDocument.doc_uid == stuck_queued.doc_uid))).scalar_one()
            fresh_after = (await db.execute(select(KbDocument).where(KbDocument.doc_uid == fresh_queued.doc_uid))).scalar_one()
            poison_after = (await db.execute(select(KbDocument).where(KbDocument.doc_uid == about_to_poison.doc_uid))).scalar_one()

            assert stuck_after.ingest_status == DocumentIngestStatus.QUEUED.value
            assert stuck_after.crash_count == 0
            assert stuck_after.heartbeat_time is None
            assert fresh_after.ingest_status == DocumentIngestStatus.QUEUED.value
            assert poison_after.ingest_status == DocumentIngestStatus.POISONED.value
            assert poison_after.crash_count == 4
            assert poison_after.processing_epoch == 5

    asyncio.run(_run())


def test_reconcile_skips_stuck_queued_claimed_concurrently(isolated_db: Path) -> None:
    """验证滞留 QUEUED 文档在 Reconciler 更新前被 Worker 认领时，原子 CAS 跳过而不覆盖 PROCESSING。"""
    del isolated_db

    async def _run() -> None:
        """在候选 SELECT 后注入并发 Worker 认领，验证 Reconciler 不回退文档状态。"""
        doc = await _insert_document(
            client_doc_id="race-queued-claim",
            ingest_status=DocumentIngestStatus.QUEUED,
            heartbeat_offset_seconds=None,
            update_offset_seconds=180,
        )

        async with db_session.AsyncSessionLocal() as reconcile_db:
            real_execute = reconcile_db.execute
            claimed_once = False

            async def _execute_with_concurrent_claim(statement: Any, *args: Any, **kwargs: Any) -> Any:
                """首次 SELECT 后由独立 Worker 抢先认领文档，验证 CAS 安全跳过。"""
                nonlocal claimed_once
                result = await real_execute(statement, *args, **kwargs)
                if not claimed_once and getattr(statement, "is_select", False):
                    claimed_once = True
                    async with db_session.AsyncSessionLocal() as worker_db:
                        epoch = await claim_document_execution(
                            worker_db,
                            tenant_id=doc.tenant_id,
                            kb_id=doc.kb_id,
                            doc_uid=doc.doc_uid,
                        )
                        assert epoch == 1
                return result

            reconcile_db.execute = _execute_with_concurrent_claim  # type: ignore[method-assign]
            reconciled = await reconcile_stale_documents(reconcile_db, stale_timeout_seconds=60)

        assert claimed_once is True
        assert reconciled == []
        assert reconciled.skipped_cas_count == 1

        async with db_session.AsyncSessionLocal() as verify_db:
            after = (await verify_db.execute(select(KbDocument).where(KbDocument.doc_uid == doc.doc_uid))).scalar_one()
            assert after.ingest_status == DocumentIngestStatus.PROCESSING.value
            assert after.processing_epoch == 1
            assert after.heartbeat_time is not None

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
                index_contract_json={"dims": 1024},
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
                index_contract_json={"dims": 1024},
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
                index_contract_json={"dims": 1024},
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
