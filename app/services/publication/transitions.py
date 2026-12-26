# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 19:32:00
# @Author  : yangyuexiong
# @File    : transitions.py
"""构建与发布域核心状态转换命令（verify_build_index 与 publish_verified_build）。"""

from dataclasses import dataclass
from typing import Any, cast

from sqlalchemy import select, update
from sqlalchemy.engine import CursorResult
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums import (
    BuildStatus,
    DocumentLifecycleStatus,
    IngestOutcome,
    IngestRunStatus,
    OutboxEventType,
    TransitionConflictKind,
)
from app.core.transitions import (
    Clock,
    IndexVerificationProof,
    TransitionResult,
    default_clock,
    normalize_clock_time,
)
from app.models.document import KbActivePointer, KbDocBuild, KbDocument, KbIngestRun
from app.models.release import KbBinding
from app.services.access.service import record_audit_log
from app.services.documents.mutations import (
    apply_lifecycle_transition,
    evaluate_supersession_and_lineage,
)
from app.services.ingestion.mutations import complete_run_in_tx
from app.services.publication.mutations import (
    advance_outbox_target_delivery,
    allocate_staging_build,
    discard_unreleased_build,
    enqueue_outbox_event_in_tx,
    mark_build_indexing,
    revoke_active_pointers_for_document,
)


async def _is_postgresql(db: AsyncSession) -> bool:
    """判断当前会话底层方言是否为 PostgreSQL。"""
    connection = await db.connection()
    return connection.dialect.name == "postgresql"


@dataclass(frozen=True, slots=True)
class PublishBuildResult:
    """原子发布生效构建命令执行结果快照。"""

    doc_uid: str
    doc_version: int
    generation: int
    build_uid: str
    retired_build_uid: str | None
    run_uid: str
    lifecycle_status: str
    outcome: str
    pointer_revision: int


async def verify_build_index(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    run_uid: str,
    build_uid: str,
    worker_owner: str,
    expected_epoch: int,
    proof: IndexVerificationProof,
    trace_id: str | None = None,
    clock: Clock = default_clock,
    auto_commit: bool = True,
) -> TransitionResult[KbDocBuild]:
    """校验在途持有者租约与索引核验证明，通过 CAS 将构建从 STAGING/INDEXING 推进为 VERIFIED。"""
    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())

    run = (
        await db.execute(
            select(KbIngestRun).where(
                KbIngestRun.tenant_id == tenant_id,
                KbIngestRun.kb_id == kb_id,
                KbIngestRun.run_uid == run_uid,
            ),
        )
    ).scalar_one_or_none()
    if run is None:
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason="run_not_found",
            error_code="RUN_NOT_FOUND",
            stage="indexing",
            retryable=False,
            trace_id=trace_id,
        )

    if run.run_status != IngestRunStatus.RUNNING.value:
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason=f"run_not_running:{run.run_status}",
            error_code="RUN_NOT_RUNNING",
            stage="indexing",
            retryable=False,
            trace_id=trace_id,
        )

    if (
        run.worker_owner != worker_owner
        or int(run.run_epoch) != expected_epoch
        or run.build_uid != build_uid
        or run.lease_expires_at is None
        or normalize_clock_time(run.lease_expires_at) <= now
    ):
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STALE_EPOCH_FENCED,
            reason="stale_owner_epoch_or_expired_lease",
            error_code="STALE_EPOCH_FENCED",
            stage="indexing",
            retryable=False,
            trace_id=trace_id,
        )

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
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason="build_not_found",
            error_code="BUILD_NOT_FOUND",
            stage="indexing",
            retryable=False,
            trace_id=trace_id,
        )

    if build.run_uid != run_uid or int(build.run_epoch) != expected_epoch:
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STALE_EPOCH_FENCED,
            reason="build_run_epoch_mismatch",
            error_code="BUILD_EPOCH_MISMATCH",
            stage="indexing",
            retryable=False,
            trace_id=trace_id,
            data=build,
        )

    if proof.build_uid != build_uid or int(proof.generation) != int(build.generation) or int(proof.generation) != int(run.generation):
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason="proof_generation_or_build_mismatch",
            error_code="INDEX_PROOF_GENERATION_MISMATCH",
            stage="indexing",
            retryable=False,
            trace_id=trace_id,
            data=build,
        )

    if proof.expected_chunk_count <= 0 or proof.chunk_count != proof.expected_chunk_count:
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason="proof_chunk_count_mismatch",
            error_code="INDEX_PROOF_CHUNK_MISMATCH",
            stage="indexing",
            retryable=True,
            trace_id=trace_id,
            data=build,
        )

    if proof.expected_vector_dim is not None and proof.vector_dim != proof.expected_vector_dim:
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason="proof_vector_dim_mismatch",
            error_code="INDEX_PROOF_VECTOR_DIM_MISMATCH",
            stage="indexing",
            retryable=False,
            trace_id=trace_id,
            data=build,
        )

    if not proof.targets_verified or not proof.refresh_visible or not proof.verified_targets:
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason="proof_targets_or_refresh_unverified",
            error_code="INDEX_PROOF_UNVERIFIED",
            stage="indexing",
            retryable=True,
            trace_id=trace_id,
            data=build,
        )

    if build.build_status == BuildStatus.VERIFIED.value:
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.REPLAY_IDEMPOTENT,
            reason="already_verified",
            trace_id=trace_id,
            data=build,
        )

    if build.build_status == BuildStatus.STAGING.value:
        indexing_res = await mark_build_indexing(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            build_uid=build_uid,
            run_uid=run_uid,
            run_epoch=expected_epoch,
            chunk_count=proof.chunk_count,
            manifest_json=dict(build.manifest_json or {}),
            docpack_object_key=build.docpack_object_key,
            trace_id=trace_id,
            clock=clock,
            auto_commit=False,
        )
        if not indexing_res.applied and indexing_res.conflict_kind != TransitionConflictKind.REPLAY_IDEMPOTENT:
            return indexing_res

    next_manifest = dict(build.manifest_json or {})
    next_manifest["index_verification"] = {
        "generation": int(proof.generation),
        "chunk_count": int(proof.chunk_count),
        "expected_chunk_count": int(proof.expected_chunk_count),
        "vector_dim": proof.vector_dim,
        "verified_targets": list(proof.verified_targets),
        "refresh_visible": True,
        "manifest_digest": proof.manifest_digest,
        "verified_at": now.isoformat(),
    }

    cas_stmt = (
        update(KbDocBuild)
        .where(
            KbDocBuild.tenant_id == tenant_id,
            KbDocBuild.kb_id == kb_id,
            KbDocBuild.build_uid == build_uid,
            KbDocBuild.run_uid == run_uid,
            KbDocBuild.run_epoch == expected_epoch,
            KbDocBuild.build_status == BuildStatus.INDEXING.value,
        )
        .values(
            build_status=BuildStatus.VERIFIED.value,
            chunk_count=int(proof.chunk_count),
            manifest_json=next_manifest,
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
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason="build_verify_cas_zero_rows",
            error_code="BUILD_VERIFY_CAS_CONFLICT",
            stage="indexing",
            retryable=False,
            trace_id=trace_id,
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
        reason="build_verified",
        trace_id=trace_id,
        data=updated,
    )


async def publish_verified_build(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    run_uid: str,
    build_uid: str,
    worker_owner: str,
    expected_epoch: int,
    outcome: IngestOutcome = IngestOutcome.NORMAL,
    warnings: list[dict[str, Any]] | None = None,
    docpack_object_key: str | None = None,
    actor: str = "worker",
    trace_id: str | None = None,
    clock: Clock = default_clock,
    auto_commit: bool = True,
) -> TransitionResult[PublishBuildResult]:
    """原子发布已核验构建：按固定锁序复核绑定、文档、任务、租约、血缘与核验态，切换指针并终结任务。"""
    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())
    is_pg = await _is_postgresql(db)

    # 先按 run_uid 定位目标文档（只读），再按全局固定锁序 KbBinding -> KbDocument -> KbIngestRun -> KbActivePointer -> KbDocBuild 加锁。
    run_peek = (
        await db.execute(
            select(KbIngestRun.doc_uid, KbIngestRun.generation).where(
                KbIngestRun.tenant_id == tenant_id,
                KbIngestRun.kb_id == kb_id,
                KbIngestRun.run_uid == run_uid,
            ),
        )
    ).one_or_none()
    if run_peek is None:
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason="run_not_found",
            error_code="RUN_NOT_FOUND",
            stage="publishing",
            retryable=False,
            trace_id=trace_id,
        )
    target_doc_uid = str(run_peek.doc_uid)
    target_generation = int(run_peek.generation)

    # 1. 锁 KbBinding
    binding_stmt = select(KbBinding).where(
        KbBinding.tenant_id == tenant_id,
        KbBinding.kb_id == kb_id,
    )
    if is_pg:
        binding_stmt = binding_stmt.with_for_update()
    binding = (await db.execute(binding_stmt)).scalar_one_or_none()

    # 2. 锁 KbDocument
    doc_stmt = select(KbDocument).where(
        KbDocument.tenant_id == tenant_id,
        KbDocument.kb_id == kb_id,
        KbDocument.doc_uid == target_doc_uid,
    )
    if is_pg:
        doc_stmt = doc_stmt.with_for_update()
    doc = (await db.execute(doc_stmt)).scalar_one_or_none()
    if doc is None:
        if auto_commit:
            await db.rollback()
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason="document_not_found",
            error_code="DOC_NOT_FOUND",
            stage="publishing",
            retryable=False,
            trace_id=trace_id,
        )

    # 3. 锁 KbIngestRun
    run_stmt = select(KbIngestRun).where(
        KbIngestRun.tenant_id == tenant_id,
        KbIngestRun.kb_id == kb_id,
        KbIngestRun.run_uid == run_uid,
    )
    if is_pg:
        run_stmt = run_stmt.with_for_update()
    run = (await db.execute(run_stmt)).scalar_one_or_none()
    if run is None:
        if auto_commit:
            await db.rollback()
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason="run_not_found",
            error_code="RUN_NOT_FOUND",
            stage="publishing",
            retryable=False,
            trace_id=trace_id,
        )

    # 4. 锁 KbActivePointer（若已存在）
    pointer_stmt = select(KbActivePointer).where(
        KbActivePointer.tenant_id == tenant_id,
        KbActivePointer.kb_id == kb_id,
        KbActivePointer.doc_uid == target_doc_uid,
        KbActivePointer.generation == target_generation,
    )
    if is_pg:
        pointer_stmt = pointer_stmt.with_for_update()
    pointer = (await db.execute(pointer_stmt)).scalar_one_or_none()

    # 5. 锁 KbDocBuild
    build_stmt = select(KbDocBuild).where(
        KbDocBuild.tenant_id == tenant_id,
        KbDocBuild.kb_id == kb_id,
        KbDocBuild.build_uid == build_uid,
    )
    if is_pg:
        build_stmt = build_stmt.with_for_update()
    build = (await db.execute(build_stmt)).scalar_one_or_none()

    # 幂等重放检测：该任务与构建均已发布成功
    if (
        run.run_status == IngestRunStatus.SUCCEEDED.value
        and run.build_uid == build_uid
        and build is not None
        and build.build_status == BuildStatus.PUBLISHED.value
        and pointer is not None
        and pointer.active_build_uid == build_uid
    ):
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.REPLAY_IDEMPOTENT,
            reason="already_published",
            trace_id=trace_id,
            data=PublishBuildResult(
                doc_uid=target_doc_uid,
                doc_version=int(run.doc_version),
                generation=int(run.generation),
                build_uid=build_uid,
                retired_build_uid=None,
                run_uid=run_uid,
                lifecycle_status=str(doc.lifecycle_status),
                outcome=str(run.outcome or IngestOutcome.NORMAL.value),
                pointer_revision=int(pointer.revision),
            ),
        )

    # 复核任务状态、取消/取代与围栏租约
    observed_run_status = str(run.run_status)
    if observed_run_status in {IngestRunStatus.CANCELLED.value, IngestRunStatus.SUPERSEDED.value}:
        if auto_commit:
            await db.rollback()
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason=f"run_terminated:{observed_run_status}",
            error_code="RUN_CANCELLED_OR_SUPERSEDED",
            stage="publishing",
            retryable=False,
            trace_id=trace_id,
        )

    if observed_run_status != IngestRunStatus.RUNNING.value:
        if auto_commit:
            await db.rollback()
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason=f"run_not_running:{observed_run_status}",
            error_code="RUN_NOT_RUNNING",
            stage="publishing",
            retryable=False,
            trace_id=trace_id,
        )

    if (
        run.worker_owner != worker_owner
        or int(run.run_epoch) != expected_epoch
        or run.build_uid != build_uid
        or run.lease_expires_at is None
        or normalize_clock_time(run.lease_expires_at) <= now
    ):
        if auto_commit:
            await db.rollback()
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STALE_EPOCH_FENCED,
            reason="stale_owner_epoch_or_expired_lease",
            error_code="STALE_EPOCH_FENCED",
            stage="publishing",
            retryable=False,
            trace_id=trace_id,
        )

    async def _discard_if_owned_unreleased() -> None:
        """若当前构建属于本尝试且仍处于未发布态，则标记为 DISCARDED 并提交（避免滞留 VERIFIED）。"""
        if (
            build is not None
            and build.build_status in {BuildStatus.STAGING.value, BuildStatus.INDEXING.value, BuildStatus.VERIFIED.value}
            and build.run_uid == run_uid
            and int(build.run_epoch) == expected_epoch
        ):
            await discard_unreleased_build(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                build_uid=build_uid,
                clock=clock,
                auto_commit=False,
            )
            if auto_commit:
                await db.commit()
        elif auto_commit:
            await db.rollback()

    # 复核目标代际与绑定一致性
    observed_run_gen = int(run.generation)
    if binding is not None and int(binding.active_generation) != observed_run_gen:
        observed_binding_gen = int(binding.active_generation)
        await _discard_if_owned_unreleased()
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason=f"generation_mismatch:run={observed_run_gen},binding={observed_binding_gen}",
            error_code="GENERATION_MISMATCH",
            stage="publishing",
            retryable=False,
            trace_id=trace_id,
        )

    # 复核文档删除与替代废止血缘，严禁复活已删除/废止文档
    lineage = await evaluate_supersession_and_lineage(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=target_doc_uid,
        clock=clock,
    )
    if lineage is None or lineage.is_deleted or lineage.is_abolished_or_superseded:
        await _discard_if_owned_unreleased()
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason="document_deleted_or_superseded",
            error_code="DOC_DELETED_OR_SUPERSEDED",
            stage="publishing",
            retryable=False,
            trace_id=trace_id,
        )

    observed_run_ver = int(run.doc_version)
    observed_doc_active_ver = int(doc.active_version)
    if observed_run_ver < observed_doc_active_ver:
        await _discard_if_owned_unreleased()
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason=f"stale_doc_version:run={observed_run_ver},active={observed_doc_active_ver}",
            error_code="STALE_DOC_VERSION",
            stage="publishing",
            retryable=False,
            trace_id=trace_id,
        )

    # 复核构建已通过 VERIFIED 核验
    if build is None:
        if auto_commit:
            await db.rollback()
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason="build_not_found",
            error_code="BUILD_NOT_FOUND",
            stage="publishing",
            retryable=False,
            trace_id=trace_id,
        )
    observed_build_status = str(build.build_status)
    if (
        observed_build_status != BuildStatus.VERIFIED.value
        or build.run_uid != run_uid
        or int(build.run_epoch) != expected_epoch
        or int(build.doc_version) != observed_run_ver
        or int(build.generation) != observed_run_gen
    ):
        if auto_commit:
            await db.rollback()
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason=f"build_not_verified:{observed_build_status}",
            error_code="BUILD_NOT_VERIFIED",
            stage="publishing",
            retryable=False,
            trace_id=trace_id,
        )

    # 开始原子发布写入：切换指针 -> 退场旧构建 -> 标记新构建 PUBLISHED -> 推进文档生命周期 -> 终结任务 -> 登记发件箱与审计
    retired_build_uid: str | None = None
    if pointer is not None:
        if pointer.active_build_uid and pointer.active_build_uid != build_uid:
            retired_build_uid = str(pointer.active_build_uid)
            await db.execute(
                update(KbDocBuild)
                .where(
                    KbDocBuild.tenant_id == tenant_id,
                    KbDocBuild.kb_id == kb_id,
                    KbDocBuild.build_uid == retired_build_uid,
                    KbDocBuild.build_status == BuildStatus.PUBLISHED.value,
                )
                .values(
                    build_status=BuildStatus.RETIRED.value,
                    update_time=now,
                    update_timestamp=now_ts,
                )
                .execution_options(synchronize_session="fetch"),
            )
        next_pointer_revision = int(pointer.revision) + 1
        ptr_cas = (
            update(KbActivePointer)
            .where(
                KbActivePointer.id == pointer.id,
                KbActivePointer.revision == int(pointer.revision),
            )
            .values(
                active_build_uid=build_uid,
                active_doc_version=int(run.doc_version),
                expected_doc_version=int(run.doc_version),
                release_code=run.release_code,
                published_at=now,
                revision=next_pointer_revision,
                update_time=now,
                update_timestamp=now_ts,
            )
            .execution_options(synchronize_session="fetch")
        )
        ptr_res = cast(CursorResult[Any], await db.execute(ptr_cas))
        if (ptr_res.rowcount or 0) != 1:
            if auto_commit:
                await db.rollback()
            return TransitionResult(
                applied=False,
                conflict_kind=TransitionConflictKind.STATE_CONFLICT,
                reason="active_pointer_cas_conflict",
                error_code="POINTER_CAS_CONFLICT",
                stage="publishing",
                retryable=True,
                trace_id=trace_id,
            )
    else:
        next_pointer_revision = 1
        db.add(
            KbActivePointer(
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=target_doc_uid,
                generation=int(run.generation),
                active_build_uid=build_uid,
                active_doc_version=int(run.doc_version),
                expected_doc_version=int(run.doc_version),
                release_code=run.release_code,
                published_at=now,
                revision=1,
                create_time=now,
                update_time=now,
                create_timestamp=now_ts,
                update_timestamp=now_ts,
                is_deleted=0,
                status=1,
            ),
        )

    build_cas = (
        update(KbDocBuild)
        .where(
            KbDocBuild.tenant_id == tenant_id,
            KbDocBuild.kb_id == kb_id,
            KbDocBuild.build_uid == build_uid,
            KbDocBuild.build_status == BuildStatus.VERIFIED.value,
        )
        .values(
            build_status=BuildStatus.PUBLISHED.value,
            docpack_object_key=docpack_object_key if docpack_object_key is not None else build.docpack_object_key,
            update_time=now,
            update_timestamp=now_ts,
        )
        .execution_options(synchronize_session="fetch")
    )
    build_res = cast(CursorResult[Any], await db.execute(build_cas))
    if (build_res.rowcount or 0) != 1:
        if auto_commit:
            await db.rollback()
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason="build_publish_cas_conflict",
            error_code="BUILD_PUBLISH_CAS_CONFLICT",
            stage="publishing",
            retryable=False,
            trace_id=trace_id,
        )

    target_lifecycle_enum = DocumentLifecycleStatus(lineage.target_publish_lifecycle)
    doc_transition = await apply_lifecycle_transition(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=target_doc_uid,
        target_status=target_lifecycle_enum,
        expected_revision=int(doc.revision),
        active_version=int(run.doc_version),
        trace_id=trace_id,
        clock=clock,
        auto_commit=False,
    )
    if not doc_transition.applied and doc_transition.conflict_kind != TransitionConflictKind.REPLAY_IDEMPOTENT:
        if auto_commit:
            await db.rollback()
        return TransitionResult(
            applied=False,
            conflict_kind=doc_transition.conflict_kind or TransitionConflictKind.STATE_CONFLICT,
            reason=doc_transition.reason,
            error_code=doc_transition.error_code,
            stage="publishing",
            retryable=doc_transition.retryable,
            trace_id=trace_id,
        )

    run_completed = await complete_run_in_tx(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        run_uid=run_uid,
        worker_owner=worker_owner,
        expected_epoch=expected_epoch,
        build_uid=build_uid,
        outcome=outcome,
        warnings=warnings,
        clock=clock,
        auto_commit=False,
    )
    if not run_completed:
        if auto_commit:
            await db.rollback()
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STALE_EPOCH_FENCED,
            reason="run_complete_cas_zero_rows",
            error_code="STALE_EPOCH_FENCED",
            stage="publishing",
            retryable=False,
            trace_id=trace_id,
        )

    if retired_build_uid is not None:
        await enqueue_outbox_event_in_tx(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=target_doc_uid,
            doc_version=int(run.doc_version),
            build_uid=retired_build_uid,
            event_type=OutboxEventType.DELETE_VERSION,
            dedup_key=f"retire:{tenant_id}:{kb_id}:{retired_build_uid}",
            payload_json={
                "action": "cleanup_retired_build",
                "doc_uid": target_doc_uid,
                "retired_build_uid": retired_build_uid,
                "active_build_uid": build_uid,
                "generation": int(run.generation),
                "trace_id": trace_id,
            },
            clock=clock,
            auto_commit=False,
        )

    await enqueue_outbox_event_in_tx(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=target_doc_uid,
        doc_version=int(run.doc_version),
        build_uid=build_uid,
        event_type=OutboxEventType.WEBHOOK_NOTIFY,
        dedup_key=f"published:{tenant_id}:{kb_id}:{run_uid}:{build_uid}",
        payload_json={
            "action": "build_published",
            "doc_uid": target_doc_uid,
            "doc_version": int(run.doc_version),
            "generation": int(run.generation),
            "build_uid": build_uid,
            "run_uid": run_uid,
            "outcome": outcome.value,
            "lifecycle_status": target_lifecycle_enum.value,
            "trace_id": trace_id,
        },
        clock=clock,
        auto_commit=False,
    )

    await record_audit_log(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        domain="publication",
        command="publish_verified_build",
        actor=actor,
        resource_type="build",
        resource_uid=build_uid,
        before_state={
            "retired_build_uid": retired_build_uid,
            "doc_lifecycle_status": str(doc.lifecycle_status),
            "doc_active_version": int(doc.active_version),
        },
        after_state={
            "active_build_uid": build_uid,
            "doc_lifecycle_status": target_lifecycle_enum.value,
            "doc_active_version": int(run.doc_version),
            "run_uid": run_uid,
            "outcome": outcome.value,
            "generation": int(run.generation),
        },
        reason="原子发布已核验构建并切换生效指针",
        trace_id=trace_id,
        auto_commit=False,
    )

    if auto_commit:
        await db.commit()

    return TransitionResult(
        applied=True,
        reason="build_published",
        trace_id=trace_id,
        data=PublishBuildResult(
            doc_uid=target_doc_uid,
            doc_version=int(run.doc_version),
            generation=int(run.generation),
            build_uid=build_uid,
            retired_build_uid=retired_build_uid,
            run_uid=run_uid,
            lifecycle_status=target_lifecycle_enum.value,
            outcome=outcome.value,
            pointer_revision=next_pointer_revision,
        ),
    )


__all__ = [
    "PublishBuildResult",
    "advance_outbox_target_delivery",
    "allocate_staging_build",
    "discard_unreleased_build",
    "enqueue_outbox_event_in_tx",
    "mark_build_indexing",
    "publish_verified_build",
    "revoke_active_pointers_for_document",
    "verify_build_index",
]
