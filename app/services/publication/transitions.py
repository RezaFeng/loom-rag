# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 19:32:00
# @Author  : yangyuexiong
# @File    : transitions.py
"""构建与发布域核心状态转换命令（verify_build_index 与 publish_verified_build）。"""

from dataclasses import dataclass
from datetime import date
from typing import Any, cast

from sqlalchemy import select, text, update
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
from app.models.document import KbActivePointer, KbDocBuild, KbDocument, KbDocVersion, KbIngestRun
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
    count_build_chunk_evidences,
    discard_unreleased_build,
    enqueue_outbox_event_in_tx,
    mark_build_indexing,
    revoke_active_pointers_for_document,
)
from app.services.publication.targets import build_vector_target
from app.services.vocabulary.rules import reconcile_rules_on_document_version_publish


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

    if proof.expected_chunk_count < 0 or proof.chunk_count != proof.expected_chunk_count:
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

    target = await build_vector_target(db, build)
    pg_evidence_count = await count_build_chunk_evidences(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        build_uid=build_uid,
    )
    if pg_evidence_count != proof.expected_chunk_count:
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason=f"pg_chunk_evidence_count_mismatch(pg={pg_evidence_count},expected={proof.expected_chunk_count})",
            error_code="INDEX_PROOF_CHUNK_MISMATCH",
            stage="indexing",
            retryable=True,
            trace_id=trace_id,
            data=build,
        )

    target_mismatch = tuple(proof.verified_targets) != target.verified_targets or proof.vector_dim != target.dimensions
    if target_mismatch or not proof.targets_verified or not proof.refresh_visible or not proof.verified_targets:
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
        "build_uid": build_uid,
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

    # 1. 对 KbBinding 加共享锁（FOR SHARE）：允许多文档并发发布，同时与 switch_generation 排他更新互斥
    binding_stmt = select(KbBinding).where(
        KbBinding.tenant_id == tenant_id,
        KbBinding.kb_id == kb_id,
    )
    if is_pg:
        binding_stmt = binding_stmt.with_for_update(read=True)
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

    # 幂等重放检测：该任务与构建均已发布成功，或已暂存为未来生效候选构建
    if (
        run.run_status == IngestRunStatus.SUCCEEDED.value
        and run.build_uid == build_uid
        and build is not None
        and (
            (build.build_status == BuildStatus.PUBLISHED.value and pointer is not None and pointer.active_build_uid == build_uid)
            or (build.build_status == BuildStatus.VERIFIED.value and bool((build.manifest_json or {}).get("pending_effective")))
        )
    ):
        is_pending_replay = build.build_status == BuildStatus.VERIFIED.value and bool((build.manifest_json or {}).get("pending_effective"))
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.REPLAY_IDEMPOTENT,
            reason="already_staged_pending_effective" if is_pending_replay else "already_published",
            trace_id=trace_id,
            data=PublishBuildResult(
                doc_uid=target_doc_uid,
                doc_version=int(run.doc_version),
                generation=int(run.generation),
                build_uid=build_uid,
                retired_build_uid=None,
                run_uid=run_uid,
                lifecycle_status=DocumentLifecycleStatus.PENDING_EFFECTIVE.value if is_pending_replay else str(doc.lifecycle_status),
                outcome=str(run.outcome or IngestOutcome.NORMAL.value),
                pointer_revision=int(pointer.revision) if pointer is not None else 0,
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
    target = await build_vector_target(db, build)
    pg_evidence_count = await count_build_chunk_evidences(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        build_uid=build_uid,
    )
    verification = (build.manifest_json or {}).get("index_verification", {})
    invalid_target = (
        verification.get("verified_targets") != list(target.verified_targets)
        or verification.get("build_uid") != build_uid
        or verification.get("vector_dim") != target.dimensions
        or verification.get("generation") != target_generation
        or verification.get("chunk_count") != build.chunk_count
        or pg_evidence_count != int(build.chunk_count or 0)
        or not verification.get("refresh_visible")
    )
    observed_build_status = str(build.build_status)
    if (
        invalid_target
        or observed_build_status != BuildStatus.VERIFIED.value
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

    # 核查目标源版本的生效日期（PR07-AC05：未来生效替换版本不得提前切换指针，旧版继续服务）
    version_effective_date = (
        await db.execute(
            select(KbDocVersion.effective_date).where(
                KbDocVersion.tenant_id == tenant_id,
                KbDocVersion.kb_id == kb_id,
                KbDocVersion.doc_uid == target_doc_uid,
                KbDocVersion.doc_version == observed_run_ver,
            ),
        )
    ).scalar_one_or_none()
    candidate_effective_date = version_effective_date if version_effective_date is not None else lineage.effective_date
    if candidate_effective_date is not None and candidate_effective_date > now.date():
        staged_manifest = dict(build.manifest_json or {})
        staged_manifest["pending_effective"] = True
        staged_manifest["effective_date"] = candidate_effective_date.isoformat()
        staged_manifest["candidate_run_uid"] = run_uid
        staged_manifest["candidate_release_code"] = run.release_code
        staged_manifest["staged_pending_at"] = now.isoformat()
        await db.execute(
            update(KbDocBuild)
            .where(
                KbDocBuild.tenant_id == tenant_id,
                KbDocBuild.kb_id == kb_id,
                KbDocBuild.build_uid == build_uid,
                KbDocBuild.build_status == BuildStatus.VERIFIED.value,
            )
            .values(
                docpack_object_key=docpack_object_key if docpack_object_key is not None else build.docpack_object_key,
                manifest_json=staged_manifest,
                update_time=now,
                update_timestamp=now_ts,
            )
            .execution_options(synchronize_session="fetch"),
        )
        if pointer is None and str(doc.lifecycle_status) == DocumentLifecycleStatus.DRAFT.value:
            doc_transition = await apply_lifecycle_transition(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=target_doc_uid,
                target_status=DocumentLifecycleStatus.PENDING_EFFECTIVE,
                expected_revision=int(doc.revision),
                active_version=0,
                effective_date=candidate_effective_date,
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

        await record_audit_log(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            domain="publication",
            command="stage_pending_effective_build",
            actor=actor,
            resource_type="build",
            resource_uid=build_uid,
            before_state={
                "active_build_uid": str(pointer.active_build_uid) if pointer is not None else None,
                "doc_lifecycle_status": str(doc.lifecycle_status),
                "doc_active_version": int(doc.active_version),
            },
            after_state={
                "pending_build_uid": build_uid,
                "pending_doc_version": observed_run_ver,
                "effective_date": candidate_effective_date.isoformat(),
                "generation": observed_run_gen,
                "run_uid": run_uid,
            },
            reason="暂存未来生效候选构建，到期前维持原生效指针服务",
            trace_id=trace_id,
            auto_commit=False,
        )
        if auto_commit:
            await db.commit()
        return TransitionResult(
            applied=True,
            reason="build_staged_pending_effective",
            trace_id=trace_id,
            data=PublishBuildResult(
                doc_uid=target_doc_uid,
                doc_version=observed_run_ver,
                generation=observed_run_gen,
                build_uid=build_uid,
                retired_build_uid=None,
                run_uid=run_uid,
                lifecycle_status=DocumentLifecycleStatus.PENDING_EFFECTIVE.value,
                outcome=outcome.value,
                pointer_revision=int(pointer.revision) if pointer is not None else 0,
            ),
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

    if int(run.doc_version) > 1:
        await reconcile_rules_on_document_version_publish(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=target_doc_uid,
            new_doc_version=int(run.doc_version),
            new_build_uid=build_uid,
            now_audit=now,
            now_epoch_ts=now_ts,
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


@dataclass(frozen=True, slots=True)
class PendingActivationItem:
    """单个到期未来生效候选构建的核验与激活明细。"""

    tenant_id: str
    kb_id: str
    doc_uid: str
    doc_version: int
    generation: int
    build_uid: str
    activated: bool
    reason: str
    retired_build_uid: str | None = None


@dataclass(frozen=True, slots=True)
class PendingActivationSummary:
    """未来生效候选构建到期批量激活执行摘要。"""

    evaluated: int
    activated: tuple[PendingActivationItem, ...]
    rejected: tuple[PendingActivationItem, ...]
    not_due_yet: int


def _parse_manifest_effective_date(manifest: dict[str, Any]) -> date | None:
    """从候选构建 manifest_json 中解析生效日期。"""
    raw = manifest.get("effective_date")
    if isinstance(raw, date):
        return raw
    if isinstance(raw, str) and raw.strip():
        try:
            return date.fromisoformat(raw.strip()[:10])
        except ValueError:
            return None
    return None


async def activate_due_pending_effective_documents(
    db: AsyncSession,
    *,
    tenant_id: str | None = None,
    kb_id: str | None = None,
    actor: str = "scheduler",
    trace_id: str | None = None,
    clock: Clock = default_clock,
    auto_commit: bool = True,
) -> PendingActivationSummary:
    """扫描已到期的未来生效候选构建，按全局锁序复核绑定、代际、删除与替代废止血缘后原子切换指针（PR07-AC05）。"""
    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())
    today = now.date()
    is_pg = await _is_postgresql(db)

    candidate_stmt = select(KbDocBuild).where(
        KbDocBuild.build_status == BuildStatus.VERIFIED.value,
    )
    if is_pg:
        candidate_stmt = candidate_stmt.where(
            text("COALESCE((kb_doc_builds.manifest_json::jsonb ->> 'pending_effective')::boolean, false) = true"),
        )
    else:
        candidate_stmt = candidate_stmt.where(
            text("COALESCE(json_extract(kb_doc_builds.manifest_json, '$.pending_effective'), 0) IN (1, 'true', 'True')"),
        )
    if tenant_id is not None:
        candidate_stmt = candidate_stmt.where(KbDocBuild.tenant_id == tenant_id)
    if kb_id is not None:
        candidate_stmt = candidate_stmt.where(KbDocBuild.kb_id == kb_id)
    candidate_stmt = candidate_stmt.order_by(
        KbDocBuild.doc_uid.asc(),
        KbDocBuild.doc_version.asc(),
        KbDocBuild.create_timestamp.asc(),
    )
    all_verified_builds = list((await db.execute(candidate_stmt)).scalars().all())

    due_candidates: list[tuple[str, str, str, str, int, date]] = []
    not_due_yet = 0
    for item in all_verified_builds:
        manifest = dict(item.manifest_json or {})
        if not manifest.get("pending_effective"):
            continue
        eff_date = _parse_manifest_effective_date(manifest)
        if eff_date is None:
            continue
        if eff_date > today:
            not_due_yet += 1
            continue
        due_candidates.append(
            (
                str(item.tenant_id),
                str(item.kb_id),
                str(item.doc_uid),
                str(item.build_uid),
                int(item.generation),
                eff_date,
            ),
        )

    activated_items: list[PendingActivationItem] = []
    rejected_items: list[PendingActivationItem] = []

    for c_tenant, c_kb, c_doc_uid, c_build_uid, c_generation, c_eff_date in due_candidates:
        # 使用 SAVEPOINT 隔离单候选写入，防止后续候选失败回滚已通过的前置候选（PR07-DOM-002）。
        async with db.begin_nested() as savepoint:
            # 严格按全局固定锁序加锁：KbBinding -> KbDocument -> KbActivePointer -> KbDocBuild。
            binding_stmt = select(KbBinding).where(
                KbBinding.tenant_id == c_tenant,
                KbBinding.kb_id == c_kb,
            )
            if is_pg:
                binding_stmt = binding_stmt.with_for_update()
            binding = (await db.execute(binding_stmt)).scalar_one_or_none()

            doc_stmt = select(KbDocument).where(
                KbDocument.tenant_id == c_tenant,
                KbDocument.kb_id == c_kb,
                KbDocument.doc_uid == c_doc_uid,
            )
            if is_pg:
                doc_stmt = doc_stmt.with_for_update()
            doc = (await db.execute(doc_stmt)).scalar_one_or_none()

            pointer_stmt = select(KbActivePointer).where(
                KbActivePointer.tenant_id == c_tenant,
                KbActivePointer.kb_id == c_kb,
                KbActivePointer.doc_uid == c_doc_uid,
                KbActivePointer.generation == c_generation,
            )
            if is_pg:
                pointer_stmt = pointer_stmt.with_for_update()
            pointer = (await db.execute(pointer_stmt)).scalar_one_or_none()

            build_stmt = select(KbDocBuild).where(
                KbDocBuild.tenant_id == c_tenant,
                KbDocBuild.kb_id == c_kb,
                KbDocBuild.build_uid == c_build_uid,
            )
            if is_pg:
                build_stmt = build_stmt.with_for_update()
            build = (await db.execute(build_stmt)).scalar_one_or_none()
            if build is None or str(build.build_status) != BuildStatus.VERIFIED.value:
                continue

            c_doc_version = int(build.doc_version)
            c_release_code = str(build.release_code)

            rejection_reason: str | None = None
            if doc is None:
                rejection_reason = "document_not_found"
            elif binding is not None and int(binding.active_generation) != c_generation:
                rejection_reason = f"binding_generation_changed:build={c_generation},binding={int(binding.active_generation)}"
            elif binding is not None and str(binding.active_release_code) != c_release_code:
                rejection_reason = f"binding_release_changed:build={c_release_code},binding={binding.active_release_code}"
            else:
                lineage = await evaluate_supersession_and_lineage(
                    db,
                    tenant_id=c_tenant,
                    kb_id=c_kb,
                    doc_uid=c_doc_uid,
                    clock=clock,
                )
                if lineage is None or lineage.is_deleted or lineage.is_abolished_or_superseded:
                    rejection_reason = "document_deleted_or_superseded"
                elif c_doc_version < int(doc.active_version):
                    rejection_reason = f"stale_candidate_version:build={c_doc_version},active={int(doc.active_version)}"

            if rejection_reason is not None:
                await discard_unreleased_build(
                    db,
                    tenant_id=c_tenant,
                    kb_id=c_kb,
                    build_uid=c_build_uid,
                    clock=clock,
                    auto_commit=False,
                )
                await record_audit_log(
                    db,
                    tenant_id=c_tenant,
                    kb_id=c_kb,
                    domain="publication",
                    command="activate_pending_effective_rejected",
                    actor=actor,
                    resource_type="build",
                    resource_uid=c_build_uid,
                    before_state={
                        "build_status": BuildStatus.VERIFIED.value,
                        "doc_uid": c_doc_uid,
                        "doc_version": c_doc_version,
                    },
                    after_state={
                        "build_status": BuildStatus.DISCARDED.value,
                        "rejection_reason": rejection_reason,
                    },
                    reason=f"未来生效候选构建到期复核失效，已丢弃且保留当前指针: {rejection_reason}",
                    trace_id=trace_id,
                    auto_commit=False,
                )
                rejected_items.append(
                    PendingActivationItem(
                        tenant_id=c_tenant,
                        kb_id=c_kb,
                        doc_uid=c_doc_uid,
                        doc_version=c_doc_version,
                        generation=c_generation,
                        build_uid=c_build_uid,
                        activated=False,
                        reason=rejection_reason,
                    ),
                )
                continue

            if doc is None:
                continue
            retired_build_uid: str | None = None
            if pointer is not None:
                if pointer.active_build_uid and pointer.active_build_uid != c_build_uid:
                    retired_build_uid = str(pointer.active_build_uid)
                    await db.execute(
                        update(KbDocBuild)
                        .where(
                            KbDocBuild.tenant_id == c_tenant,
                            KbDocBuild.kb_id == c_kb,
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
                next_ptr_rev = int(pointer.revision) + 1
                ptr_res = cast(
                    CursorResult[Any],
                    await db.execute(
                        update(KbActivePointer)
                        .where(
                            KbActivePointer.id == pointer.id,
                            KbActivePointer.revision == int(pointer.revision),
                        )
                        .values(
                            active_build_uid=c_build_uid,
                            active_doc_version=c_doc_version,
                            expected_doc_version=c_doc_version,
                            release_code=c_release_code,
                            published_at=now,
                            revision=next_ptr_rev,
                            update_time=now,
                            update_timestamp=now_ts,
                        )
                        .execution_options(synchronize_session="fetch"),
                    ),
                )
                if (ptr_res.rowcount or 0) != 1:
                    await savepoint.rollback()
                    rejected_items.append(
                        PendingActivationItem(
                            tenant_id=c_tenant,
                            kb_id=c_kb,
                            doc_uid=c_doc_uid,
                            doc_version=c_doc_version,
                            generation=c_generation,
                            build_uid=c_build_uid,
                            activated=False,
                            reason="pointer_cas_conflict",
                        ),
                    )
                    continue
            else:
                db.add(
                    KbActivePointer(
                        tenant_id=c_tenant,
                        kb_id=c_kb,
                        doc_uid=c_doc_uid,
                        generation=c_generation,
                        active_build_uid=c_build_uid,
                        active_doc_version=c_doc_version,
                        expected_doc_version=c_doc_version,
                        release_code=c_release_code,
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

            updated_manifest = dict(build.manifest_json or {})
            updated_manifest["pending_effective"] = False
            updated_manifest["activated_at"] = now.isoformat()
            await db.execute(
                update(KbDocBuild)
                .where(
                    KbDocBuild.tenant_id == c_tenant,
                    KbDocBuild.kb_id == c_kb,
                    KbDocBuild.build_uid == c_build_uid,
                    KbDocBuild.build_status == BuildStatus.VERIFIED.value,
                )
                .values(
                    build_status=BuildStatus.PUBLISHED.value,
                    manifest_json=updated_manifest,
                    update_time=now,
                    update_timestamp=now_ts,
                )
                .execution_options(synchronize_session="fetch"),
            )

            doc_res = await apply_lifecycle_transition(
                db,
                tenant_id=c_tenant,
                kb_id=c_kb,
                doc_uid=c_doc_uid,
                target_status=DocumentLifecycleStatus.ACTIVE,
                expected_revision=int(doc.revision),
                active_version=c_doc_version,
                effective_date=c_eff_date,
                trace_id=trace_id,
                clock=clock,
                auto_commit=False,
            )
            if not doc_res.applied and doc_res.conflict_kind != TransitionConflictKind.REPLAY_IDEMPOTENT:
                await savepoint.rollback()
                rejected_items.append(
                    PendingActivationItem(
                        tenant_id=c_tenant,
                        kb_id=c_kb,
                        doc_uid=c_doc_uid,
                        doc_version=c_doc_version,
                        generation=c_generation,
                        build_uid=c_build_uid,
                        activated=False,
                        reason=f"lifecycle_transition_failed:{doc_res.reason}",
                    ),
                )
                continue

            if retired_build_uid is not None:
                await enqueue_outbox_event_in_tx(
                    db,
                    tenant_id=c_tenant,
                    kb_id=c_kb,
                    doc_uid=c_doc_uid,
                    doc_version=c_doc_version,
                    build_uid=retired_build_uid,
                    event_type=OutboxEventType.DELETE_VERSION,
                    dedup_key=f"retire:{c_tenant}:{c_kb}:{retired_build_uid}",
                    payload_json={
                        "action": "cleanup_retired_build",
                        "doc_uid": c_doc_uid,
                        "retired_build_uid": retired_build_uid,
                        "active_build_uid": c_build_uid,
                        "generation": c_generation,
                        "trace_id": trace_id,
                    },
                    clock=clock,
                    auto_commit=False,
                )

            await record_audit_log(
                db,
                tenant_id=c_tenant,
                kb_id=c_kb,
                domain="publication",
                command="activate_pending_effective_document",
                actor=actor,
                resource_type="build",
                resource_uid=c_build_uid,
                before_state={
                    "retired_build_uid": retired_build_uid,
                    "doc_lifecycle_status": str(doc.lifecycle_status),
                    "doc_active_version": int(doc.active_version),
                },
                after_state={
                    "active_build_uid": c_build_uid,
                    "doc_lifecycle_status": DocumentLifecycleStatus.ACTIVE.value,
                    "doc_active_version": c_doc_version,
                    "effective_date": c_eff_date.isoformat(),
                    "generation": c_generation,
                },
                reason="未来生效候选构建到期复核通过，原子切换生效指针",
                trace_id=trace_id,
                auto_commit=False,
            )

            activated_items.append(
                PendingActivationItem(
                    tenant_id=c_tenant,
                    kb_id=c_kb,
                    doc_uid=c_doc_uid,
                    doc_version=c_doc_version,
                    generation=c_generation,
                    build_uid=c_build_uid,
                    activated=True,
                    reason="activated",
                    retired_build_uid=retired_build_uid,
                ),
            )

    await db.flush()
    if auto_commit:
        await db.commit()

    return PendingActivationSummary(
        evaluated=len(due_candidates),
        activated=tuple(activated_items),
        rejected=tuple(rejected_items),
        not_due_yet=not_due_yet,
    )


__all__ = [
    "PendingActivationItem",
    "PendingActivationSummary",
    "PublishBuildResult",
    "activate_due_pending_effective_documents",
    "advance_outbox_target_delivery",
    "allocate_staging_build",
    "discard_unreleased_build",
    "enqueue_outbox_event_in_tx",
    "mark_build_indexing",
    "publish_verified_build",
    "revoke_active_pointers_for_document",
    "verify_build_index",
]
