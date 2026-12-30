# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 19:18:00
# @Author  : yangyuexiong
# @File    : mutations.py
"""文档与版本域原子单域写原语（documents 域独占写 kb_documents、kb_doc_versions 与 kb_doc_references）。"""

from dataclasses import dataclass
from datetime import date
from typing import Any, cast

from loguru import logger
from sqlalchemy import func, or_, select, update
from sqlalchemy.engine import CursorResult
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import BaseConfig, get_config
from app.core.custom_exception import CustomException
from app.core.domain_contracts import STATE_MACHINES
from app.core.enums import (
    DocReferenceStatus,
    DocRelationType,
    DocumentLifecycleStatus,
    TransitionConflictKind,
)
from app.core.transitions import (
    Clock,
    TransitionConflictError,
    TransitionResult,
    default_clock,
    normalize_clock_time,
)
from app.integrations.vector_store import HybridVectorStore
from app.models.document import KbActivePointer, KbDocument, KbDocVersion
from app.models.lineage import KbDocReference
from app.models.release import KbBinding
from app.services.access import record_audit_log
from app.services.publication.delivery import dispatch_single_outbox_event
from app.services.publication.mutations import update_build_metadata_in_tx
from app.services.vocabulary.rules import deactivate_rules_for_document
from app.services.vocabulary.tags import upsert_canonical_tags
from app.utils.uuid_tools import generate_uuid7


async def _is_postgresql(db: AsyncSession) -> bool:
    """判断当前会话底层方言是否为 PostgreSQL。"""
    connection = await db.connection()
    return connection.dialect.name == "postgresql"


@dataclass(frozen=True, slots=True)
class SourceVersionRegistration:
    """文档源版本登记结果快照。"""

    doc_uid: str
    doc_version: int
    lifecycle_status: str
    active_version: int
    revision: int
    is_new_document: bool


@dataclass(frozen=True, slots=True)
class LineageEvaluation:
    """文档发布前的替代废止血缘与生效日期评估结果。"""

    doc_uid: str
    current_lifecycle_status: str
    is_deleted: bool
    is_abolished_or_superseded: bool
    superseded_by_doc_uid: str | None
    target_publish_lifecycle: str
    effective_date: date | None


async def register_source_version(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    title: str,
    mime_type: str,
    raw_sha256: str,
    raw_object_key: str,
    byte_size: int = 0,
    client_doc_id: str | None = None,
    doc_uid: str | None = None,
    expected_version: int | None = None,
    forbid_existing: bool = False,
    require_existing: bool = False,
    directory_uid: str | None = None,
    std_series_key: str | None = None,
    std_year: int | None = None,
    effective_date: date | None = None,
    caller_tags: list[str] | None = None,
    directory_snapshot: dict[str, Any] | None = None,
    source_meta: dict[str, Any] | None = None,
    trace_id: str | None = None,
    clock: Clock = default_clock,
    auto_commit: bool = False,
) -> SourceVersionRegistration:
    """在 documents 域内登记不可变源版本并单调递增文档版本号（支持新建、显式换版与期望版本 CAS）。"""
    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())
    is_pg = await _is_postgresql(db)

    existing_doc: KbDocument | None = None
    if doc_uid is not None:
        stmt = select(KbDocument).where(
            KbDocument.tenant_id == tenant_id,
            KbDocument.kb_id == kb_id,
            KbDocument.doc_uid == doc_uid,
        )
        if is_pg:
            stmt = stmt.with_for_update()
        existing_doc = (await db.execute(stmt)).scalar_one_or_none()
    elif client_doc_id is not None:
        stmt = select(KbDocument).where(
            KbDocument.tenant_id == tenant_id,
            KbDocument.kb_id == kb_id,
            KbDocument.client_doc_id == client_doc_id,
        )
        if is_pg:
            stmt = stmt.with_for_update()
        existing_doc = (await db.execute(stmt)).scalar_one_or_none()

    if existing_doc is not None and forbid_existing:
        raise TransitionConflictError(
            detail=f"新增模式下业务文档标识已存在: client_doc_id={client_doc_id or existing_doc.client_doc_id}",
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            status_code=409,
            custom_code=40913,
            error_code="CLIENT_DOC_ID_ALREADY_EXISTS",
            stage="accept_submission",
            retryable=False,
            trace_id=trace_id,
        )

    if existing_doc is None and require_existing:
        raise TransitionConflictError(
            detail=f"待替换目标文档不存在: doc_uid={doc_uid or ''}, client_doc_id={client_doc_id or ''}",
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            status_code=404,
            custom_code=40401,
            error_code="DOC_NOT_FOUND",
            stage="accept_submission",
            retryable=False,
            trace_id=trace_id,
        )

    if existing_doc is not None:
        if existing_doc.lifecycle_status == DocumentLifecycleStatus.DELETED.value:
            raise TransitionConflictError(
                detail=f"已删除文档禁止登记新源版本: doc_uid={existing_doc.doc_uid}",
                conflict_kind=TransitionConflictKind.STATE_CONFLICT,
                status_code=409,
                custom_code=40911,
                error_code="DOC_DELETED_IMMUTABLE",
                stage="accept_submission",
                retryable=False,
                trace_id=trace_id,
            )

        current_latest_version = int(existing_doc.latest_version)
        if expected_version is not None and current_latest_version != int(expected_version):
            raise TransitionConflictError(
                detail=(f"文档换版期望版本冲突: doc_uid={existing_doc.doc_uid}, expected_version={expected_version}, actual_version={current_latest_version}"),
                conflict_kind=TransitionConflictKind.STATE_CONFLICT,
                status_code=409,
                custom_code=40914,
                error_code="DOC_VERSION_CONFLICT",
                stage="accept_submission",
                retryable=False,
                trace_id=trace_id,
                extra={
                    "expected_version": int(expected_version),
                    "actual_version": current_latest_version,
                },
            )

        next_version = current_latest_version + 1
        next_revision = int(existing_doc.revision) + 1
        cas_conditions = [
            KbDocument.tenant_id == tenant_id,
            KbDocument.kb_id == kb_id,
            KbDocument.doc_uid == existing_doc.doc_uid,
            KbDocument.revision == int(existing_doc.revision),
            KbDocument.lifecycle_status != DocumentLifecycleStatus.DELETED.value,
        ]
        if expected_version is not None:
            cas_conditions.append(KbDocument.latest_version == int(expected_version))

        preserve_active_effective_date = (
            int(existing_doc.active_version) > 0
            and existing_doc.lifecycle_status == DocumentLifecycleStatus.ACTIVE.value
            and effective_date is not None
            and effective_date > now.date()
        )
        next_doc_effective_date = (
            existing_doc.effective_date if preserve_active_effective_date else (effective_date if effective_date is not None else existing_doc.effective_date)
        )

        cas_stmt = (
            update(KbDocument)
            .where(*cas_conditions)
            .values(
                title=title,
                mime_type=mime_type,
                directory_uid=directory_uid if directory_uid is not None else existing_doc.directory_uid,
                std_series_key=std_series_key if std_series_key is not None else existing_doc.std_series_key,
                std_year=std_year if std_year is not None else existing_doc.std_year,
                doc_sha256=raw_sha256,
                raw_object_key=raw_object_key,
                effective_date=next_doc_effective_date,
                latest_version=next_version,
                revision=next_revision,
                update_time=now,
                update_timestamp=now_ts,
            )
            .execution_options(synchronize_session="fetch")
        )
        cas_result = cast(CursorResult[Any], await db.execute(cas_stmt))
        if (cas_result.rowcount or 0) != 1:
            raise TransitionConflictError(
                detail=f"文档源版本登记发生并发修订冲突: doc_uid={existing_doc.doc_uid}",
                conflict_kind=TransitionConflictKind.STATE_CONFLICT,
                status_code=409,
                custom_code=40912,
                error_code="DOC_REVISION_CONFLICT",
                stage="accept_submission",
                retryable=True,
                trace_id=trace_id,
            )

        version_row = KbDocVersion(
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=existing_doc.doc_uid,
            doc_version=next_version,
            raw_sha256=raw_sha256,
            raw_object_key=raw_object_key,
            byte_size=byte_size,
            mime_type=mime_type,
            title=title,
            effective_date=effective_date,
            caller_tags_json=list(caller_tags or []),
            directory_snapshot_json=directory_snapshot,
            source_meta_json=dict(source_meta or {}),
            create_time=now,
            update_time=now,
            create_timestamp=now_ts,
            update_timestamp=now_ts,
            is_deleted=0,
            status=1,
        )
        db.add(version_row)
        await db.flush()
        if auto_commit:
            await db.commit()
        return SourceVersionRegistration(
            doc_uid=existing_doc.doc_uid,
            doc_version=next_version,
            lifecycle_status=existing_doc.lifecycle_status,
            active_version=int(existing_doc.active_version),
            revision=next_revision,
            is_new_document=False,
        )

    target_doc_uid = doc_uid or generate_uuid7()
    new_doc = KbDocument(
        doc_uid=target_doc_uid,
        tenant_id=tenant_id,
        kb_id=kb_id,
        client_doc_id=client_doc_id,
        directory_uid=directory_uid,
        title=title,
        mime_type=mime_type,
        std_series_key=std_series_key,
        std_year=std_year,
        doc_sha256=raw_sha256,
        latest_version=1,
        active_version=0,
        active_build_uid=None,
        lifecycle_status=DocumentLifecycleStatus.DRAFT.value,
        effective_date=effective_date,
        superseded_by_doc_uid=None,
        raw_object_key=raw_object_key,
        revision=1,
        create_time=now,
        update_time=now,
        create_timestamp=now_ts,
        update_timestamp=now_ts,
        is_deleted=0,
        status=1,
    )
    version_row = KbDocVersion(
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=target_doc_uid,
        doc_version=1,
        raw_sha256=raw_sha256,
        raw_object_key=raw_object_key,
        byte_size=byte_size,
        mime_type=mime_type,
        title=title,
        effective_date=effective_date,
        caller_tags_json=list(caller_tags or []),
        directory_snapshot_json=directory_snapshot,
        source_meta_json=dict(source_meta or {}),
        create_time=now,
        update_time=now,
        create_timestamp=now_ts,
        update_timestamp=now_ts,
        is_deleted=0,
        status=1,
    )
    db.add(new_doc)
    db.add(version_row)
    await db.flush()
    if auto_commit:
        await db.commit()
    return SourceVersionRegistration(
        doc_uid=target_doc_uid,
        doc_version=1,
        lifecycle_status=DocumentLifecycleStatus.DRAFT.value,
        active_version=0,
        revision=1,
        is_new_document=True,
    )


async def apply_lifecycle_transition(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    target_status: DocumentLifecycleStatus,
    expected_revision: int | None = None,
    active_version: int | None = None,
    superseded_by_doc_uid: str | None = None,
    effective_date: date | None = None,
    trace_id: str | None = None,
    clock: Clock = default_clock,
    auto_commit: bool = False,
) -> TransitionResult[KbDocument]:
    """按文档生命周期状态机与修订号 CAS 原子推进文档生命周期与生效版本号。"""
    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())
    is_pg = await _is_postgresql(db)

    stmt = select(KbDocument).where(
        KbDocument.tenant_id == tenant_id,
        KbDocument.kb_id == kb_id,
        KbDocument.doc_uid == doc_uid,
    )
    if is_pg:
        stmt = stmt.with_for_update()
    doc = (await db.execute(stmt)).scalar_one_or_none()
    if doc is None:
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason="document_not_found",
            error_code="DOC_NOT_FOUND",
            stage="document_lifecycle",
            retryable=False,
            trace_id=trace_id,
        )

    current_status = str(doc.lifecycle_status)
    current_revision = int(doc.revision)
    if expected_revision is not None and current_revision != int(expected_revision):
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason="revision_mismatch",
            error_code="DOC_REVISION_CONFLICT",
            stage="document_lifecycle",
            retryable=True,
            trace_id=trace_id,
            data=doc,
        )

    target_value = target_status.value
    is_active_version_upgrade = (
        current_status == DocumentLifecycleStatus.ACTIVE.value
        and target_value == DocumentLifecycleStatus.ACTIVE.value
        and active_version is not None
        and int(active_version) > int(doc.active_version)
    )
    is_idempotent_same = (
        current_status == target_value
        and (active_version is None or int(doc.active_version) == int(active_version))
        and (superseded_by_doc_uid is None or doc.superseded_by_doc_uid == superseded_by_doc_uid)
        and (effective_date is None or doc.effective_date == effective_date)
    )
    if is_idempotent_same:
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.REPLAY_IDEMPOTENT,
            reason="already_in_target_lifecycle",
            trace_id=trace_id,
            data=doc,
        )

    machine = STATE_MACHINES["document_lifecycle"]
    if not is_active_version_upgrade and not machine.is_valid_transition(current_status, target_value):
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason=f"forbidden_lifecycle_transition:{current_status}->{target_value}",
            error_code="DOC_LIFECYCLE_FORBIDDEN",
            stage="document_lifecycle",
            retryable=False,
            trace_id=trace_id,
            data=doc,
        )

    next_active_version = int(doc.active_version) if active_version is None else int(active_version)
    next_superseded_by = doc.superseded_by_doc_uid if superseded_by_doc_uid is None else superseded_by_doc_uid
    next_effective_date = doc.effective_date if effective_date is None else effective_date
    cas_stmt = (
        update(KbDocument)
        .where(
            KbDocument.tenant_id == tenant_id,
            KbDocument.kb_id == kb_id,
            KbDocument.doc_uid == doc_uid,
            KbDocument.lifecycle_status == current_status,
            KbDocument.revision == current_revision,
        )
        .values(
            lifecycle_status=target_value,
            active_version=next_active_version,
            superseded_by_doc_uid=next_superseded_by,
            effective_date=next_effective_date,
            revision=current_revision + 1,
            update_time=now,
            update_timestamp=now_ts,
        )
        .execution_options(synchronize_session="fetch")
    )
    cas_result = cast(CursorResult[Any], await db.execute(cas_stmt))
    if (cas_result.rowcount or 0) != 1:
        return TransitionResult(
            applied=False,
            conflict_kind=TransitionConflictKind.STATE_CONFLICT,
            reason="cas_zero_rows",
            error_code="DOC_LIFECYCLE_CAS_CONFLICT",
            stage="document_lifecycle",
            retryable=True,
            trace_id=trace_id,
        )

    await db.flush()
    if auto_commit:
        await db.commit()
    refreshed = (
        await db.execute(
            select(KbDocument).where(
                KbDocument.tenant_id == tenant_id,
                KbDocument.kb_id == kb_id,
                KbDocument.doc_uid == doc_uid,
            ),
        )
    ).scalar_one()
    return TransitionResult(
        applied=True,
        reason="transitioned",
        trace_id=trace_id,
        data=refreshed,
    )


async def evaluate_supersession_and_lineage(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    clock: Clock = default_clock,
) -> LineageEvaluation | None:
    """在发布前只读评估文档删除状态、替代废止血缘与生效日期，计算目标生命周期。"""
    now = normalize_clock_time(clock())
    doc = (
        await db.execute(
            select(KbDocument).where(
                KbDocument.tenant_id == tenant_id,
                KbDocument.kb_id == kb_id,
                KbDocument.doc_uid == doc_uid,
            ),
        )
    ).scalar_one_or_none()
    if doc is None:
        return None

    current_status = str(doc.lifecycle_status)
    is_deleted = current_status == DocumentLifecycleStatus.DELETED.value

    superseding_ref = (
        await db.execute(
            select(KbDocReference)
            .where(
                KbDocReference.tenant_id == tenant_id,
                KbDocReference.kb_id == kb_id,
                KbDocReference.dst_doc_uid == doc_uid,
                KbDocReference.rel_type == DocRelationType.SUPERSEDES.value,
                KbDocReference.ref_status == DocReferenceStatus.ACTIVE.value,
                or_(KbDocReference.is_deleted.is_(None), KbDocReference.is_deleted == 0),
            )
            .limit(1),
        )
    ).scalar_one_or_none()

    superseded_by = doc.superseded_by_doc_uid or (superseding_ref.src_doc_uid if superseding_ref is not None else None)
    is_abolished_or_superseded = (
        current_status in {DocumentLifecycleStatus.ABOLISHED.value, DocumentLifecycleStatus.SUPERSEDED_CASCADE.value} or superseded_by is not None
    )

    if is_deleted:
        target_lifecycle = DocumentLifecycleStatus.DELETED.value
    elif is_abolished_or_superseded:
        target_lifecycle = DocumentLifecycleStatus.ABOLISHED.value
    elif doc.effective_date is not None and doc.effective_date > now.date():
        target_lifecycle = DocumentLifecycleStatus.PENDING_EFFECTIVE.value
    else:
        target_lifecycle = DocumentLifecycleStatus.ACTIVE.value

    return LineageEvaluation(
        doc_uid=doc.doc_uid,
        current_lifecycle_status=current_status,
        is_deleted=is_deleted,
        is_abolished_or_superseded=is_abolished_or_superseded,
        superseded_by_doc_uid=superseded_by,
        target_publish_lifecycle=target_lifecycle,
        effective_date=doc.effective_date,
    )


async def record_supersession_and_cascade_amends_in_tx(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    superseded_by_doc_uid: str | None = None,
    effective_date: date | None = None,
    clock: Clock = default_clock,
) -> list[str]:
    """在 documents 域内写入 SUPERSEDES 血缘边并将依赖该文档的 ACTIVE 修订单级联置为 SUPERSEDED_CASCADE。"""
    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())

    if superseded_by_doc_uid:
        existing_edge = (
            await db.execute(
                select(KbDocReference).where(
                    KbDocReference.tenant_id == tenant_id,
                    KbDocReference.kb_id == kb_id,
                    KbDocReference.src_doc_uid == superseded_by_doc_uid,
                    KbDocReference.dst_doc_uid == doc_uid,
                    KbDocReference.rel_type == DocRelationType.SUPERSEDES.value,
                    KbDocReference.ref_status == DocReferenceStatus.ACTIVE.value,
                ),
            )
        ).scalar_one_or_none()
        if existing_edge is None:
            db.add(
                KbDocReference(
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    src_doc_uid=superseded_by_doc_uid,
                    dst_doc_uid=doc_uid,
                    rel_type=DocRelationType.SUPERSEDES.value,
                    effective_date=effective_date or now.date(),
                    ref_status=DocReferenceStatus.ACTIVE.value,
                    create_time=now,
                    update_time=now,
                    create_timestamp=now_ts,
                    update_timestamp=now_ts,
                    is_deleted=0,
                    status=1,
                ),
            )

    amending_refs = list(
        (
            await db.execute(
                select(KbDocReference).where(
                    KbDocReference.tenant_id == tenant_id,
                    KbDocReference.kb_id == kb_id,
                    KbDocReference.dst_doc_uid == doc_uid,
                    KbDocReference.rel_type == DocRelationType.AMENDS.value,
                    KbDocReference.ref_status == DocReferenceStatus.ACTIVE.value,
                    or_(KbDocReference.is_deleted.is_(None), KbDocReference.is_deleted == 0),
                ),
            )
        )
        .scalars()
        .all(),
    )

    cascaded_doc_uids: list[str] = []
    for ref in amending_refs:
        cas_ref = (
            update(KbDocReference)
            .where(
                KbDocReference.id == ref.id,
                KbDocReference.ref_status == DocReferenceStatus.ACTIVE.value,
            )
            .values(
                ref_status=DocReferenceStatus.INACTIVE.value,
                update_time=now,
                update_timestamp=now_ts,
            )
            .execution_options(synchronize_session="fetch")
        )
        await db.execute(cas_ref)

        cascade_doc = (
            update(KbDocument)
            .where(
                KbDocument.tenant_id == tenant_id,
                KbDocument.kb_id == kb_id,
                KbDocument.doc_uid == ref.src_doc_uid,
                KbDocument.lifecycle_status == DocumentLifecycleStatus.ACTIVE.value,
            )
            .values(
                lifecycle_status=DocumentLifecycleStatus.SUPERSEDED_CASCADE.value,
                superseded_by_doc_uid=superseded_by_doc_uid or doc_uid,
                revision=KbDocument.revision + 1,
                update_time=now,
                update_timestamp=now_ts,
            )
            .execution_options(synchronize_session="fetch")
        )
        cascade_res = cast(CursorResult[Any], await db.execute(cascade_doc))
        if (cascade_res.rowcount or 0) == 1:
            cascaded_doc_uids.append(str(ref.src_doc_uid))

    # 废止主文档及全部级联失活 AMENDS 修订单的衍生本体规则与流程（防幽灵规则继续拦截）
    for deactivated_uid in [doc_uid, *cascaded_doc_uids]:
        await deactivate_rules_for_document(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=deactivated_uid,
            now_audit=now,
            now_epoch_ts=now_ts,
            auto_commit=False,
        )

    await db.flush()
    return cascaded_doc_uids


async def sync_document_relations_in_tx(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    build_uid: str,
    std_series_key: str | None,
    std_year: int | None,
    is_draft: bool,
    relations: list[Any],
    effective_date: date | None = None,
    clock: Clock = default_clock,
) -> None:
    """在 documents 域内登记跨文档关系边、回填延迟目标并在非草案 SUPERSEDES 时废止旧版及级联修订单。"""
    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())

    if std_series_key or std_year is not None:
        doc_row = (
            await db.execute(
                select(KbDocument).where(
                    KbDocument.tenant_id == tenant_id,
                    KbDocument.kb_id == kb_id,
                    KbDocument.doc_uid == doc_uid,
                ),
            )
        ).scalar_one_or_none()
        if doc_row is not None:
            if std_series_key and not doc_row.std_series_key:
                doc_row.std_series_key = std_series_key
            if std_year is not None and doc_row.std_year is None:
                doc_row.std_year = std_year
            if std_series_key and not is_draft and doc_row.lifecycle_status == DocumentLifecycleStatus.ACTIVE.value:
                incoming_tombstones = list(
                    (
                        await db.execute(
                            select(KbDocReference).where(
                                KbDocReference.tenant_id == tenant_id,
                                KbDocReference.kb_id == kb_id,
                                KbDocReference.rel_type == DocRelationType.SUPERSEDES.value,
                                KbDocReference.dst_std_key == std_series_key,
                                KbDocReference.src_doc_uid != doc_uid,
                                KbDocReference.ref_status == DocReferenceStatus.ACTIVE.value,
                            ),
                        )
                    )
                    .scalars()
                    .all(),
                )
                for tomb in incoming_tombstones:
                    hit_tomb = tomb.target_max_year is None or (std_year is not None and int(std_year) < int(tomb.target_max_year))
                    if hit_tomb:
                        await db.execute(
                            update(KbDocument)
                            .where(
                                KbDocument.tenant_id == tenant_id,
                                KbDocument.kb_id == kb_id,
                                KbDocument.doc_uid == doc_uid,
                            )
                            .values(
                                lifecycle_status=DocumentLifecycleStatus.ABOLISHED.value,
                                superseded_by_doc_uid=tomb.src_doc_uid,
                                revision=KbDocument.revision + 1,
                                update_time=now,
                                update_timestamp=now_ts,
                            )
                            .execution_options(synchronize_session="fetch"),
                        )
                        await deactivate_rules_for_document(
                            db,
                            tenant_id=tenant_id,
                            kb_id=kb_id,
                            doc_uid=doc_uid,
                            now_audit=now,
                            now_epoch_ts=now_ts,
                            auto_commit=False,
                        )
                        break

    await db.execute(
        update(KbDocReference)
        .where(
            KbDocReference.tenant_id == tenant_id,
            KbDocReference.kb_id == kb_id,
            KbDocReference.src_doc_uid == doc_uid,
            KbDocReference.ref_status == DocReferenceStatus.ACTIVE.value,
        )
        .values(
            ref_status=DocReferenceStatus.INACTIVE.value,
            update_time=now,
            update_timestamp=now_ts,
        ),
    )

    if std_series_key:
        await db.execute(
            update(KbDocReference)
            .where(
                KbDocReference.tenant_id == tenant_id,
                KbDocReference.kb_id == kb_id,
                KbDocReference.dst_doc_uid.is_(None),
                KbDocReference.dst_std_key == std_series_key,
                KbDocReference.src_doc_uid != doc_uid,
            )
            .values(
                dst_doc_uid=doc_uid,
                update_time=now,
                update_timestamp=now_ts,
            ),
        )

    all_dst_keys = sorted({str(rel.dst_std_key) for rel in relations if getattr(rel, "dst_std_key", None)})
    targets_by_key: dict[str, list[KbDocument]] = {}
    if all_dst_keys:
        preloaded_targets = list(
            (
                await db.execute(
                    select(KbDocument).where(
                        KbDocument.tenant_id == tenant_id,
                        KbDocument.kb_id == kb_id,
                        KbDocument.std_series_key.in_(all_dst_keys),
                        KbDocument.doc_uid != doc_uid,
                        KbDocument.lifecycle_status != DocumentLifecycleStatus.DELETED.value,
                    ),
                )
            )
            .scalars()
            .all(),
        )
        for target_doc in preloaded_targets:
            if target_doc.std_series_key:
                targets_by_key.setdefault(str(target_doc.std_series_key), []).append(target_doc)

    supersedes_keys = sorted(
        {str(rel.dst_std_key) for rel in relations if rel.rel_type == DocRelationType.SUPERSEDES and not is_draft and getattr(rel, "dst_std_key", None)},
    )
    tombstone_by_key: dict[str, KbDocReference] = {}
    if supersedes_keys:
        preloaded_tombstones = list(
            (
                await db.execute(
                    select(KbDocReference).where(
                        KbDocReference.tenant_id == tenant_id,
                        KbDocReference.kb_id == kb_id,
                        KbDocReference.dst_std_key.in_(supersedes_keys),
                        KbDocReference.src_doc_uid == doc_uid,
                        KbDocReference.rel_type == DocRelationType.SUPERSEDES.value,
                        KbDocReference.ref_status == DocReferenceStatus.ACTIVE.value,
                    ),
                )
            )
            .scalars()
            .all(),
        )
        for tomb_row in preloaded_tombstones:
            if tomb_row.dst_std_key and str(tomb_row.dst_std_key) not in tombstone_by_key:
                tombstone_by_key[str(tomb_row.dst_std_key)] = tomb_row

    abolished_host_uids: set[str] = set()
    for rel in relations:
        key_targets = targets_by_key.get(str(rel.dst_std_key), [])
        matched_targets = [doc for doc in key_targets if rel.dst_year is None or doc.std_year == rel.dst_year]
        dst_doc_uid = matched_targets[0].doc_uid if matched_targets else None

        db.add(
            KbDocReference(
                tenant_id=tenant_id,
                kb_id=kb_id,
                src_doc_uid=doc_uid,
                src_build_uid=build_uid,
                src_node_id=rel.src_node_id,
                rel_type=rel.rel_type.value,
                dst_doc_uid=dst_doc_uid,
                dst_std_key=rel.dst_std_key,
                dst_clause=rel.dst_clause,
                ref_status=DocReferenceStatus.ACTIVE.value,
                create_time=now,
                update_time=now,
                create_timestamp=now_ts,
                update_timestamp=now_ts,
                is_deleted=0,
                status=1,
            ),
        )

        if rel.rel_type == DocRelationType.SUPERSEDES and not is_draft:
            target_max_year: int | None
            if std_year is not None:
                target_max_year = std_year
            elif rel.dst_year is not None:
                target_max_year = rel.dst_year + 1
            else:
                target_max_year = None

            existing_tombstone = tombstone_by_key.get(str(rel.dst_std_key))
            if existing_tombstone is None:
                new_tombstone = KbDocReference(
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    src_doc_uid=doc_uid,
                    rel_type=DocRelationType.SUPERSEDES.value,
                    dst_doc_uid=None,
                    dst_std_key=rel.dst_std_key,
                    target_max_year=target_max_year,
                    effective_date=effective_date,
                    ref_status=DocReferenceStatus.ACTIVE.value,
                    create_time=now,
                    update_time=now,
                    create_timestamp=now_ts,
                    update_timestamp=now_ts,
                    is_deleted=0,
                    status=1,
                )
                db.add(new_tombstone)
                if rel.dst_std_key:
                    tombstone_by_key[str(rel.dst_std_key)] = new_tombstone
            else:
                if target_max_year is not None:
                    existing_tombstone.target_max_year = target_max_year
                if effective_date is not None:
                    existing_tombstone.effective_date = effective_date

            candidate_hosts = [
                host for host in key_targets if host.lifecycle_status == DocumentLifecycleStatus.ACTIVE.value and host.doc_uid not in abolished_host_uids
            ]
            for host in candidate_hosts:
                should_abolish = (
                    (rel.dst_year is not None and host.std_year == rel.dst_year)
                    or (target_max_year is not None and host.std_year is not None and host.std_year < target_max_year)
                    or (rel.dst_year is None and target_max_year is None)
                )
                if should_abolish:
                    abolished_host_uids.add(host.doc_uid)
                    await db.execute(
                        update(KbDocument)
                        .where(
                            KbDocument.tenant_id == tenant_id,
                            KbDocument.kb_id == kb_id,
                            KbDocument.doc_uid == host.doc_uid,
                        )
                        .values(
                            lifecycle_status=DocumentLifecycleStatus.ABOLISHED.value,
                            superseded_by_doc_uid=doc_uid,
                            revision=KbDocument.revision + 1,
                            update_time=now,
                            update_timestamp=now_ts,
                        )
                        .execution_options(synchronize_session="fetch"),
                    )
                    await record_supersession_and_cascade_amends_in_tx(
                        db,
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        doc_uid=host.doc_uid,
                        superseded_by_doc_uid=doc_uid,
                        effective_date=effective_date,
                        clock=clock,
                    )

    await db.flush()


async def create_lineage_tombstone(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    target_std_key: str,
    declared_by_doc_uid: str,
    rel_type: str = "SUPERSEDES",
    effective_date: date | None = None,
    abolish_matching_docs: bool = True,
    clock: Clock = default_clock,
) -> dict[str, Any]:
    """在 documents 域内登记标准替代或修订血缘拦截记录，并在需要时同步废止库内匹配旧版文档。"""
    now = normalize_clock_time(clock())
    now_ts = int(now.timestamp())
    cleaned_key = target_std_key.strip()
    tombstone = KbDocReference(
        tenant_id=tenant_id,
        kb_id=kb_id,
        src_doc_uid=declared_by_doc_uid,
        rel_type=rel_type,
        dst_doc_uid=None,
        dst_std_key=cleaned_key,
        target_max_year=None,
        effective_date=effective_date,
        ref_status=DocReferenceStatus.ACTIVE.value,
        create_time=now,
        update_time=now,
        create_timestamp=now_ts,
        update_timestamp=now_ts,
        is_deleted=0,
        status=1,
    )
    db.add(tombstone)

    abolished_uids: list[str] = []
    if rel_type == DocRelationType.SUPERSEDES.value and abolish_matching_docs:
        lowered = cleaned_key.lower()
        escaped_like = lowered.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
        like_pattern = f"%{escaped_like}%"
        matched_doc_uids = list(
            (
                await db.execute(
                    select(KbDocument.doc_uid).where(
                        KbDocument.tenant_id == tenant_id,
                        KbDocument.kb_id == kb_id,
                        KbDocument.doc_uid != declared_by_doc_uid,
                        KbDocument.lifecycle_status != DocumentLifecycleStatus.DELETED.value,
                        or_(
                            func.lower(KbDocument.std_series_key) == lowered,
                            KbDocument.title.ilike(like_pattern, escape="\\"),
                        ),
                    ),
                )
            )
            .scalars()
            .all(),
        )
        for matched_uid in matched_doc_uids:
            await db.execute(
                update(KbDocument)
                .where(
                    KbDocument.tenant_id == tenant_id,
                    KbDocument.kb_id == kb_id,
                    KbDocument.doc_uid == matched_uid,
                )
                .values(
                    lifecycle_status=DocumentLifecycleStatus.ABOLISHED.value,
                    superseded_by_doc_uid=declared_by_doc_uid,
                    revision=KbDocument.revision + 1,
                    update_time=now,
                    update_timestamp=now_ts,
                )
                .execution_options(synchronize_session="fetch"),
            )
            abolished_uids.append(str(matched_uid))
            await record_supersession_and_cascade_amends_in_tx(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=str(matched_uid),
                superseded_by_doc_uid=declared_by_doc_uid,
                effective_date=effective_date,
                clock=clock,
            )

    await db.commit()
    await db.refresh(tombstone)
    return {
        "id": int(tombstone.id),
        "target_std_key": str(tombstone.dst_std_key or ""),
        "declared_by_doc_uid": tombstone.src_doc_uid,
        "rel_type": tombstone.rel_type,
        "effective_date": tombstone.effective_date.isoformat() if tombstone.effective_date else None,
        "abolished_doc_uids": abolished_uids,
    }


async def delete_lineage_tombstone(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    tombstone_id: int,
) -> dict[str, Any]:
    """在 documents 域内删除指定的替代或修订血缘拦截记录。"""
    row = (
        await db.execute(
            select(KbDocReference).where(
                KbDocReference.id == tombstone_id,
                KbDocReference.tenant_id == tenant_id,
                KbDocReference.kb_id == kb_id,
            ),
        )
    ).scalar_one_or_none()
    if row is None:
        raise CustomException(status_code=404, detail=f"拦截记录不存在: id={tombstone_id}", custom_code=40417)
    await db.delete(row)
    await db.commit()
    return {"id": tombstone_id, "deleted": True}


def _normalize_caller_tag_facets(caller_tags: list[str]) -> set[str]:
    """将调用方传入的标签列表规范化为 ``dimension:value`` 分面集合。"""
    facets: set[str] = set()
    for raw in caller_tags:
        cleaned = str(raw).strip()
        if not cleaned:
            continue
        if ":" in cleaned:
            dim, val = cleaned.split(":", 1)
            dim = dim.strip().lower()
            val = val.strip()
            if dim and val:
                facets.add(f"{dim}:{val}")
        else:
            facets.add(f"tag:{cleaned}")
    return facets


async def update_document_metadata(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    tags: list[str] | None = None,
    directory_id: str | None = None,
    actor: str = "system",
    trace_id: str | None = None,
    vector_store: HybridVectorStore | None = None,
    settings: BaseConfig | None = None,
) -> dict[str, Any]:
    """在 documents 域协调更新文档标签与目录，原子写入构建清单、PG 证据表、审计日志与 UPDATE_TAGS Outbox 并同步 Qdrant。"""
    doc = (
        await db.execute(
            select(KbDocument).where(
                KbDocument.tenant_id == tenant_id,
                KbDocument.kb_id == kb_id,
                KbDocument.doc_uid == doc_uid,
            ),
        )
    ).scalar_one_or_none()
    if doc is None:
        raise CustomException(status_code=404, detail=f"文档不存在: doc_uid={doc_uid}", custom_code=40401)

    binding = await db.scalar(select(KbBinding).where(KbBinding.tenant_id == tenant_id, KbBinding.kb_id == kb_id).with_for_update())
    if binding is None:
        raise CustomException(status_code=409, detail="知识库缺少生效绑定", custom_code=40913)
    effective_build_uid = await db.scalar(
        select(KbActivePointer.active_build_uid).where(
            KbActivePointer.tenant_id == tenant_id,
            KbActivePointer.kb_id == kb_id,
            KbActivePointer.doc_uid == doc_uid,
            KbActivePointer.generation == binding.active_generation,
        )
    )

    before_directory = doc.directory_uid
    if directory_id is not None:
        doc.directory_uid = directory_id

    normalized_facets = sorted(_normalize_caller_tag_facets(tags)) if tags is not None else None
    outbox_event = None
    if effective_build_uid:
        outbox_event = await update_build_metadata_in_tx(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            build_uid=effective_build_uid,
            tags=tags,
            directory_id=directory_id,
            normalized_facets=normalized_facets,
        )
        if normalized_facets:
            dim_map: dict[str, list[str]] = {}
            for facet in normalized_facets:
                dim, val = facet.split(":", 1)
                dim_map.setdefault(dim, []).append(val)
            await upsert_canonical_tags(db, tenant_id=tenant_id, kb_id=kb_id, tags=dim_map)

    await record_audit_log(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        domain="documents",
        command="update_document_metadata",
        actor=actor,
        resource_type="document",
        resource_uid=doc_uid,
        before_state={"directory_id": before_directory},
        after_state={"tags": normalized_facets, "directory_id": directory_id},
        trace_id=trace_id,
        auto_commit=False,
    )

    await db.commit()
    synced = True
    outbox_status = "not_required"
    outbox_event_id: int | None = None
    if outbox_event is not None:
        outbox_event_id = int(outbox_event.id)
        outbox_status = "pending"
        synced = False
        cfg = settings or get_config()
        if vector_store is not None or getattr(cfg, "QDRANT_ENABLED", False) or str(getattr(cfg, "QDRANT_URL", "")).strip():
            try:
                dispatch_result = await dispatch_single_outbox_event(
                    db,
                    outbox_event,
                    vector_store=vector_store,
                    settings=cfg,
                )
                synced = bool(dispatch_result.get("acked", False))
                outbox_status = "delivered" if synced else str(dispatch_result.get("status") or "RETRYING").lower()
            except Exception as exc:  # noqa: BLE001
                logger.warning(f"文档改标 Outbox 立即同步 Qdrant 失败，将由后台重试保障最终一致: doc_uid={doc_uid}, event_id={outbox_event_id}, err={exc}")
                synced = False
                outbox_status = "retrying"

    return {
        "doc_uid": doc.doc_uid,
        "tags": [t.strip() for t in (tags or []) if t.strip()],
        "directory_id": directory_id or "",
        "synced": synced,
        "outbox_status": outbox_status,
        "outbox_event_id": outbox_event_id,
    }


__all__ = [
    "LineageEvaluation",
    "SourceVersionRegistration",
    "apply_lifecycle_transition",
    "create_lineage_tombstone",
    "delete_lineage_tombstone",
    "evaluate_supersession_and_lineage",
    "record_supersession_and_cascade_amends_in_tx",
    "register_source_version",
    "sync_document_relations_in_tx",
    "update_document_metadata",
]
