# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:30:00
# @Author  : yangyuexiong
# @File    : document_service.py
"""文档提交、蓝绿版本切换、血缘废止级联、DOM/切块查询与发件箱事件服务。"""

import hashlib
from dataclasses import asdict
from datetime import date
from typing import Any

from sqlalchemy import or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import BaseConfig, get_config
from app.core.custom_exception import CustomException
from app.core.enums import (
    DocReferenceStatus,
    DocRelationType,
    DocumentIngestStatus,
    DocumentLifecycleStatus,
    IngestRunStatus,
    LineageRelType,
    OutboxEventType,
    TagDimension,
)
from app.documents.chunker import chunk_unified_dom
from app.documents.dom_builder import build_unified_dom
from app.documents.precheck import precheck_upload, spec_diff_veto
from app.models.document import KbDocBuild, KbDocTree, KbDocument, KbIngestRun
from app.models.lineage import KbDocReference, KbPendingLineageTombstone
from app.models.outbox import KbOutboxEvent
from app.models.taxonomy import KbCanonicalTag
from app.pipelines.contracts import ChunkRecord, SourceRef, UnifiedDOM
from app.retrieval.index_backend import HybridChunkIndexStore, chunk_index_store
from app.schemas.pagination import page_size, query_result
from app.services.fencing_service import claim_document_execution
from app.services.outbox_service import enqueue_outbox_event
from app.services.release_service import ensure_default_binding
from app.utils.uuid_tools import deterministic_uuid5, generate_uuid7


def _serialize_chunk(chunk: ChunkRecord) -> dict[str, Any]:
    """将不可变 ChunkRecord 序列化为接口响应字典。"""
    return {
        "chunk_uid": chunk.chunk_uid,
        "doc_uid": chunk.doc_uid,
        "doc_version": chunk.doc_version,
        "build_uid": chunk.build_uid,
        "chunk_index": chunk.chunk_index,
        "node_id": chunk.node_id,
        "parent_node_id": chunk.parent_node_id,
        "doc_title": chunk.doc_title,
        "heading_path": chunk.heading_path,
        "chunk_text": chunk.chunk_text,
        "page_start": chunk.page_start,
        "std_code": chunk.std_code,
        "doc_year": chunk.doc_year,
        "tag_facets": list(chunk.tag_facets),
        "prov_boxes": list(chunk.prov_boxes),
        "token_count": chunk.token_count,
    }


def _merge_caller_tags(dom: UnifiedDOM, caller_tags: list[str] | None) -> None:
    """将调用方透传标签合入 UnifiedDOM 标签映射中。"""
    if not caller_tags:
        return
    valid_dimensions = {dim.value for dim in TagDimension}
    for raw_tag in caller_tags:
        cleaned = raw_tag.strip()
        if not cleaned:
            continue
        if ":" in cleaned:
            raw_dim, raw_val = cleaned.split(":", 1)
            dimension = raw_dim.strip() if raw_dim.strip() in valid_dimensions else TagDimension.ORG_DOMAIN.value
            value = raw_val.strip()
        else:
            dimension = TagDimension.ORG_DOMAIN.value
            value = cleaned
        if not value:
            continue
        bucket = dom.tags.setdefault(dimension, [])
        if value not in bucket:
            bucket.append(value)


async def _check_pending_tombstones(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    dom: UnifiedDOM,
) -> tuple[str, str | None]:
    """校验迟到旧版文档是否命中待决废止墓碑，防止乱序入库复活旧标准。"""
    if not dom.std_series_key:
        return (DocumentLifecycleStatus.ACTIVE.value, None)

    tombstones = list(
        (
            await db.execute(
                select(KbPendingLineageTombstone).where(
                    KbPendingLineageTombstone.tenant_id == tenant_id,
                    KbPendingLineageTombstone.kb_id == kb_id,
                    KbPendingLineageTombstone.target_std_key == dom.std_series_key,
                    KbPendingLineageTombstone.rel_type == LineageRelType.SUPERSEDES.value,
                ),
            )
        )
        .scalars()
        .all(),
    )
    for tombstone in tombstones:
        if tombstone.target_max_year is None or (dom.std_year is not None and dom.std_year < int(tombstone.target_max_year)):
            return (DocumentLifecycleStatus.ABOLISHED.value, tombstone.declared_by_doc_uid)
    return (DocumentLifecycleStatus.ACTIVE.value, None)


async def _cascade_amends_for_abolished_host(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    abolished_host: KbDocument,
    superseding_doc_uid: str,
) -> None:
    """当宿主文档被正式废止时，将其挂载的活跃 AMENDS 修订文档级联标记为 SUPERSEDED_CASCADE。"""
    match_conditions: list[Any] = [KbDocReference.dst_doc_uid == abolished_host.doc_uid]
    if abolished_host.std_series_key:
        match_conditions.append(
            (KbDocReference.dst_doc_uid.is_(None)) & (KbDocReference.dst_std_key == abolished_host.std_series_key),
        )

    amend_refs = list(
        (
            await db.execute(
                select(KbDocReference).where(
                    KbDocReference.tenant_id == tenant_id,
                    KbDocReference.kb_id == kb_id,
                    KbDocReference.rel_type == DocRelationType.AMENDS.value,
                    KbDocReference.ref_status == DocReferenceStatus.ACTIVE.value,
                    or_(*match_conditions),
                ),
            )
        )
        .scalars()
        .all(),
    )
    if not amend_refs:
        return

    amend_doc_uids = {ref.src_doc_uid for ref in amend_refs if ref.src_doc_uid != superseding_doc_uid}
    if not amend_doc_uids:
        return

    amend_docs = list(
        (
            await db.execute(
                select(KbDocument).where(
                    KbDocument.tenant_id == tenant_id,
                    KbDocument.kb_id == kb_id,
                    KbDocument.doc_uid.in_(amend_doc_uids),
                    KbDocument.lifecycle_status == DocumentLifecycleStatus.ACTIVE.value,
                ),
            )
        )
        .scalars()
        .all(),
    )
    for amend_doc in amend_docs:
        amend_doc.lifecycle_status = DocumentLifecycleStatus.SUPERSEDED_CASCADE.value
        amend_doc.superseded_by_doc_uid = superseding_doc_uid


async def _process_relations_and_lineage(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc: KbDocument,
    build_uid: str,
    dom: UnifiedDOM,
    effective_date: date | None,
) -> None:
    """登记跨文档关系边、回填延迟解析目标并处理非草案文档的废止墓碑与级联失效。"""
    await db.execute(
        update(KbDocReference)
        .where(
            KbDocReference.tenant_id == tenant_id,
            KbDocReference.kb_id == kb_id,
            KbDocReference.src_doc_uid == doc.doc_uid,
            KbDocReference.ref_status == DocReferenceStatus.ACTIVE.value,
        )
        .values(ref_status=DocReferenceStatus.INACTIVE.value),
    )

    if dom.std_series_key:
        await db.execute(
            update(KbDocReference)
            .where(
                KbDocReference.tenant_id == tenant_id,
                KbDocReference.kb_id == kb_id,
                KbDocReference.dst_doc_uid.is_(None),
                KbDocReference.dst_std_key == dom.std_series_key,
                KbDocReference.src_doc_uid != doc.doc_uid,
            )
            .values(dst_doc_uid=doc.doc_uid),
        )

    for rel in dom.relations:
        target_stmt = select(KbDocument).where(
            KbDocument.tenant_id == tenant_id,
            KbDocument.kb_id == kb_id,
            KbDocument.std_series_key == rel.dst_std_key,
            KbDocument.doc_uid != doc.doc_uid,
            KbDocument.lifecycle_status != DocumentLifecycleStatus.DELETED.value,
        )
        if rel.dst_year is not None:
            target_stmt = target_stmt.where(KbDocument.std_year == rel.dst_year)
        matched_targets = list((await db.execute(target_stmt)).scalars().all())
        dst_doc_uid = matched_targets[0].doc_uid if matched_targets else None

        db.add(
            KbDocReference(
                tenant_id=tenant_id,
                kb_id=kb_id,
                src_doc_uid=doc.doc_uid,
                src_build_uid=build_uid,
                src_node_id=rel.src_node_id,
                rel_type=rel.rel_type.value,
                dst_doc_uid=dst_doc_uid,
                dst_std_key=rel.dst_std_key,
                dst_clause=rel.dst_clause,
                ref_status=DocReferenceStatus.ACTIVE.value,
            ),
        )

        # 草案 / 征求意见稿严禁触发正式文档废止与墓碑写入。
        if rel.rel_type == DocRelationType.SUPERSEDES and not dom.is_draft:
            target_max_year: int | None
            if dom.std_year is not None:
                target_max_year = dom.std_year
            elif rel.dst_year is not None:
                target_max_year = rel.dst_year + 1
            else:
                target_max_year = None

            existing_tombstone = (
                await db.execute(
                    select(KbPendingLineageTombstone).where(
                        KbPendingLineageTombstone.tenant_id == tenant_id,
                        KbPendingLineageTombstone.kb_id == kb_id,
                        KbPendingLineageTombstone.target_std_key == rel.dst_std_key,
                        KbPendingLineageTombstone.declared_by_doc_uid == doc.doc_uid,
                        KbPendingLineageTombstone.rel_type == LineageRelType.SUPERSEDES.value,
                    ),
                )
            ).scalar_one_or_none()
            if existing_tombstone is None:
                db.add(
                    KbPendingLineageTombstone(
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        target_std_key=rel.dst_std_key,
                        target_max_year=target_max_year,
                        declared_by_doc_uid=doc.doc_uid,
                        rel_type=LineageRelType.SUPERSEDES.value,
                        effective_date=effective_date,
                    ),
                )

            candidate_hosts = list(
                (
                    await db.execute(
                        select(KbDocument).where(
                            KbDocument.tenant_id == tenant_id,
                            KbDocument.kb_id == kb_id,
                            KbDocument.std_series_key == rel.dst_std_key,
                            KbDocument.doc_uid != doc.doc_uid,
                            KbDocument.lifecycle_status == DocumentLifecycleStatus.ACTIVE.value,
                        ),
                    )
                )
                .scalars()
                .all(),
            )
            for host in candidate_hosts:
                should_abolish = (
                    (rel.dst_year is not None and host.std_year == rel.dst_year)
                    or (target_max_year is not None and host.std_year is not None and host.std_year < target_max_year)
                    or (rel.dst_year is None and target_max_year is None)
                )

                if should_abolish:
                    host.lifecycle_status = DocumentLifecycleStatus.ABOLISHED.value
                    host.superseded_by_doc_uid = doc.doc_uid
                    await _cascade_amends_for_abolished_host(
                        db,
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        abolished_host=host,
                        superseding_doc_uid=doc.doc_uid,
                    )


async def _upsert_canonical_tags(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    tags: dict[str, list[str]],
) -> None:
    """将提取标签写入动态标准标签池，别名归并前强制执行 spec_diff_veto。"""
    for dimension, raw_names in tags.items():
        if not raw_names:
            continue
        existing_rows = list(
            (
                await db.execute(
                    select(KbCanonicalTag).where(
                        KbCanonicalTag.tenant_id == tenant_id,
                        KbCanonicalTag.kb_id == kb_id,
                        KbCanonicalTag.dimension == dimension,
                    ),
                )
            )
            .scalars()
            .all(),
        )
        by_canonical = {row.canonical_name: row for row in existing_rows}

        for tag_name in raw_names:
            cleaned = tag_name.strip()
            if not cleaned:
                continue
            direct_hit = by_canonical.get(cleaned)
            if direct_hit is not None:
                direct_hit.doc_freq = int(direct_hit.doc_freq) + 1
                continue

            merged_target: KbCanonicalTag | None = None
            for row in existing_rows:
                aliases = list(row.aliases_json or [])
                if cleaned in aliases and not spec_diff_veto(row.canonical_name, cleaned):
                    merged_target = row
                    break

            if merged_target is not None:
                merged_target.doc_freq = int(merged_target.doc_freq) + 1
                continue

            created = KbCanonicalTag(
                tenant_id=tenant_id,
                kb_id=kb_id,
                dimension=dimension,
                canonical_name=cleaned,
                aliases_json=[],
                doc_freq=1,
            )
            db.add(created)
            existing_rows.append(created)
            by_canonical[cleaned] = created


async def submit_document(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    title: str,
    content: str,
    mime_type: str = "text/markdown",
    client_doc_id: str | None = None,
    effective_date: date | None = None,
    vision_policy: str = "strict",
    caller_tags: list[str] | None = None,
    wait_timeout_ms: int = 8000,
    settings: BaseConfig | None = None,
    store: HybridChunkIndexStore | None = None,
) -> dict[str, Any]:
    """执行文档同步预检、幂等短路、蓝绿隔离构建、血缘级联与事务发件箱入队。

    Args:
        db: 异步数据库会话。
        tenant_id: 租户标识。
        kb_id: 知识库标识。
        title: 文档标题。
        content: 文档正文内容。
        mime_type: 文档 MIME 类型。
        client_doc_id: 可选上游业务系统幂等文档标识。
        effective_date: 可选文档生效日期。
        vision_policy: 无视觉提供方时的混合扫描页处理策略（strict / allow_partial）。
        caller_tags: 可选调用方标签列表。
        wait_timeout_ms: 同步等待超时毫秒数（0 表示直接异步受理返回 202）。
        settings: 可选配置实例。
        store: 可选混合切块索引存储实例。

    Returns:
        包含 http_status、文档与构建元数据、切块数及告警列表的结果字典。

    Raises:
        CustomException: 预检失败（400/413/422）或围栏认领冲突（409）时抛出。
    """
    cfg = settings or get_config()
    index_store = store or chunk_index_store
    raw_bytes = content.encode("utf-8")

    precheck_warnings = precheck_upload(
        raw_bytes=raw_bytes,
        mime_type=mime_type,
        max_upload_bytes=cfg.KB_MAX_UPLOAD_BYTES,
        vision_providers=cfg.KB_VISION_PROVIDERS,
        vision_policy=vision_policy,
    )
    doc_sha256 = hashlib.sha256(raw_bytes).hexdigest()
    binding, _release = await ensure_default_binding(db, tenant_id, kb_id)

    existing_doc: KbDocument | None = None
    if client_doc_id:
        existing_doc = (
            await db.execute(
                select(KbDocument).where(
                    KbDocument.tenant_id == tenant_id,
                    KbDocument.kb_id == kb_id,
                    KbDocument.client_doc_id == client_doc_id,
                ),
            )
        ).scalar_one_or_none()

    if (
        existing_doc is not None
        and existing_doc.doc_sha256 == doc_sha256
        and existing_doc.lifecycle_status != DocumentLifecycleStatus.DELETED.value
        and existing_doc.active_version > 0
        and existing_doc.active_build_uid
    ):
        latest_run = (
            await db.execute(
                select(KbIngestRun)
                .where(
                    KbIngestRun.tenant_id == tenant_id,
                    KbIngestRun.kb_id == kb_id,
                    KbIngestRun.doc_uid == existing_doc.doc_uid,
                )
                .order_by(KbIngestRun.id.desc())
                .limit(1),
            )
        ).scalar_one_or_none()
        latest_build = (
            await db.execute(
                select(KbDocBuild).where(
                    KbDocBuild.build_uid == existing_doc.active_build_uid,
                ),
            )
        ).scalar_one_or_none()
        latest_tree = (
            await db.execute(
                select(KbDocTree).where(
                    KbDocTree.doc_uid == existing_doc.doc_uid,
                    KbDocTree.build_uid == existing_doc.active_build_uid,
                ),
            )
        ).scalar_one_or_none()
        return {
            "http_status": 200,
            "doc_uid": existing_doc.doc_uid,
            "run_uid": latest_run.run_uid if latest_run is not None else generate_uuid7(),
            "build_uid": existing_doc.active_build_uid,
            "release_code": latest_run.release_code if latest_run is not None else binding.active_release_code,
            "doc_version": int(existing_doc.latest_version),
            "active_version": int(existing_doc.active_version),
            "lifecycle_status": existing_doc.lifecycle_status,
            "ingest_status": existing_doc.ingest_status,
            "chunk_count": int(latest_build.chunk_count) if latest_build is not None else 0,
            "warnings": list(latest_tree.warnings_json or []) if latest_tree is not None else [],
            "idempotent_hit": True,
        }

    if existing_doc is not None:
        doc = existing_doc
        next_version = int(doc.latest_version) + 1
        doc.title = title
        doc.mime_type = mime_type
        doc.doc_sha256 = doc_sha256
        doc.latest_version = next_version
        doc.effective_date = effective_date
        doc.ingest_status = DocumentIngestStatus.QUEUED.value
        doc.raw_object_key = f"raw/{tenant_id}/{kb_id}/{doc.doc_uid}/v{next_version}"
        await db.commit()
    else:
        doc_uid = generate_uuid7()
        next_version = 1
        doc = KbDocument(
            doc_uid=doc_uid,
            tenant_id=tenant_id,
            kb_id=kb_id,
            client_doc_id=client_doc_id,
            title=title,
            mime_type=mime_type,
            doc_sha256=doc_sha256,
            latest_version=1,
            active_version=0,
            active_build_uid=None,
            lifecycle_status=DocumentLifecycleStatus.INGESTING.value,
            effective_date=effective_date,
            ingest_status=DocumentIngestStatus.QUEUED.value,
            processing_epoch=0,
            crash_count=0,
            raw_object_key=f"raw/{tenant_id}/{kb_id}/{doc_uid}/v1",
        )
        db.add(doc)
        await db.commit()

    run_uid = generate_uuid7()
    build_uid = generate_uuid7()

    if wait_timeout_ms == 0:
        queued_run = KbIngestRun(
            run_uid=run_uid,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=doc.doc_uid,
            doc_version=next_version,
            generation=int(binding.active_generation),
            release_code=binding.active_release_code,
            build_uid=build_uid,
            run_epoch=int(doc.processing_epoch),
            run_status=IngestRunStatus.PENDING.value,
            current_stage="queued",
            checkpoint_json={
                "wait_timeout_ms": 0,
            },
        )
        db.add(queued_run)
        await db.commit()
        return {
            "http_status": 202,
            "doc_uid": doc.doc_uid,
            "run_uid": run_uid,
            "build_uid": build_uid,
            "release_code": binding.active_release_code,
            "doc_version": next_version,
            "active_version": int(doc.active_version),
            "lifecycle_status": doc.lifecycle_status,
            "ingest_status": doc.ingest_status,
            "chunk_count": 0,
            "warnings": precheck_warnings,
            "idempotent_hit": False,
        }

    epoch = await claim_document_execution(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=doc.doc_uid,
    )
    if epoch is None:
        raise CustomException(
            status_code=409,
            detail=f"文档当前无法认领入库执行权: doc_uid={doc.doc_uid}",
            custom_code=40920,
        )

    ingest_run = KbIngestRun(
        run_uid=run_uid,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=doc.doc_uid,
        doc_version=next_version,
        generation=int(binding.active_generation),
        release_code=binding.active_release_code,
        build_uid=build_uid,
        run_epoch=epoch,
        run_status=IngestRunStatus.RUNNING.value,
        current_stage="dom_build",
    )
    db.add(ingest_run)
    await db.flush()

    source = SourceRef(
        filename=title,
        mime_type=mime_type,
        sha256=doc_sha256,
        size_bytes=len(raw_bytes),
        raw_bytes=raw_bytes,
        object_key=doc.raw_object_key,
    )
    dom = build_unified_dom(
        source,
        doc_title=title,
        allow_partial_vision=vision_policy == "allow_partial",
    )
    _merge_caller_tags(dom, caller_tags)
    all_warnings: list[dict[str, Any]] = [*precheck_warnings, *dom.warnings]

    chunks = chunk_unified_dom(
        dom,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=doc.doc_uid,
        doc_version=next_version,
        build_uid=build_uid,
    )

    doc.std_series_key = dom.std_series_key
    doc.std_year = dom.std_year

    target_lifecycle, superseded_by_uid = await _check_pending_tombstones(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        dom=dom,
    )
    if superseded_by_uid is not None:
        doc.superseded_by_doc_uid = superseded_by_uid

    await _process_relations_and_lineage(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc=doc,
        build_uid=build_uid,
        dom=dom,
        effective_date=effective_date,
    )
    await _upsert_canonical_tags(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        tags=dom.tags,
    )

    db.add(
        KbDocBuild(
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=doc.doc_uid,
            doc_version=next_version,
            generation=int(binding.active_generation),
            build_uid=build_uid,
            raw_object_key=doc.raw_object_key,
            chunk_count=len(chunks),
            manifest_json={
                "doc_sha256": doc_sha256,
                "release_code": binding.active_release_code,
                "chunk_count": len(chunks),
            },
        ),
    )
    db.add(
        KbDocTree(
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=doc.doc_uid,
            doc_version=next_version,
            build_uid=build_uid,
            tree_json={
                "doc_title": dom.doc_title,
                "std_series_key": dom.std_series_key,
                "std_year": dom.std_year,
                "is_draft": dom.is_draft,
                "root_nodes": [node.to_tree_dict() for node in dom.root_nodes],
                "page_probes": [asdict(probe) for probe in dom.page_probes],
            },
            total_tokens=dom.total_tokens,
            warnings_json=all_warnings,
        ),
    )

    has_degradation = bool(all_warnings)
    doc.active_version = next_version
    doc.active_build_uid = build_uid
    doc.lifecycle_status = target_lifecycle
    doc.ingest_status = DocumentIngestStatus.COMPLETED_WITH_DEGRADATION.value if has_degradation else DocumentIngestStatus.COMPLETED.value
    doc.heartbeat_time = None

    ingest_run.run_status = IngestRunStatus.DEGRADED.value if has_degradation else IngestRunStatus.SUCCEEDED.value
    ingest_run.current_stage = "completed"
    ingest_run.checkpoint_json = {
        "chunk_count": len(chunks),
        "warning_count": len(all_warnings),
        "lifecycle_status": target_lifecycle,
    }

    await db.commit()

    # 蓝绿切换：清除旧构建尾块并写入新构建切块。
    index_store.delete_document_builds(tenant_id, kb_id, doc.doc_uid)
    index_store.upsert_build(tenant_id, kb_id, doc.doc_uid, build_uid, chunks)

    await enqueue_outbox_event(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=doc.doc_uid,
        doc_version=next_version,
        build_uid=build_uid,
        dedup_key=deterministic_uuid5(
            "outbox",
            tenant_id,
            kb_id,
            doc.doc_uid,
            next_version,
            build_uid,
            OutboxEventType.UPSERT_INDEX.value,
        ),
        event_type=OutboxEventType.UPSERT_INDEX,
        payload={
            "doc_uid": doc.doc_uid,
            "doc_version": next_version,
            "build_uid": build_uid,
            "chunk_count": len(chunks),
            "lifecycle_status": target_lifecycle,
        },
    )

    return {
        "http_status": 200,
        "doc_uid": doc.doc_uid,
        "run_uid": run_uid,
        "build_uid": build_uid,
        "release_code": binding.active_release_code,
        "doc_version": next_version,
        "active_version": int(doc.active_version),
        "lifecycle_status": doc.lifecycle_status,
        "ingest_status": doc.ingest_status,
        "chunk_count": len(chunks),
        "warnings": all_warnings,
        "idempotent_hit": False,
    }


async def get_document_detail(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
) -> dict[str, Any]:
    """按租户与知识库隔离范围查询单篇文档热状态详情。"""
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
        raise CustomException(
            status_code=404,
            detail=f"文档不存在: doc_uid={doc_uid}",
            custom_code=40401,
        )
    return {
        "doc_uid": doc.doc_uid,
        "tenant_id": doc.tenant_id,
        "kb_id": doc.kb_id,
        "client_doc_id": doc.client_doc_id,
        "title": doc.title,
        "mime_type": doc.mime_type,
        "std_series_key": doc.std_series_key,
        "std_year": doc.std_year,
        "doc_sha256": doc.doc_sha256,
        "latest_version": int(doc.latest_version),
        "active_version": int(doc.active_version),
        "active_build_uid": doc.active_build_uid,
        "lifecycle_status": doc.lifecycle_status,
        "effective_date": doc.effective_date.isoformat() if doc.effective_date is not None else None,
        "superseded_by_doc_uid": doc.superseded_by_doc_uid,
        "ingest_status": doc.ingest_status,
        "processing_epoch": int(doc.processing_epoch),
        "crash_count": int(doc.crash_count),
    }


async def get_document_dom(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
) -> dict[str, Any]:
    """查询文档当前生效构建的统一 DOM 导航目录树与解析告警。"""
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
        raise CustomException(
            status_code=404,
            detail=f"文档不存在: doc_uid={doc_uid}",
            custom_code=40401,
        )

    tree_stmt = select(KbDocTree).where(
        KbDocTree.tenant_id == tenant_id,
        KbDocTree.kb_id == kb_id,
        KbDocTree.doc_uid == doc_uid,
    )
    tree_stmt = tree_stmt.where(KbDocTree.build_uid == doc.active_build_uid) if doc.active_build_uid else tree_stmt.order_by(KbDocTree.id.desc()).limit(1)

    tree = (await db.execute(tree_stmt)).scalar_one_or_none()
    if tree is None:
        raise CustomException(
            status_code=404,
            detail=f"文档 DOM 目录树尚未生成: doc_uid={doc_uid}",
            custom_code=40402,
        )
    return {
        "doc_uid": tree.doc_uid,
        "doc_version": int(tree.doc_version),
        "build_uid": tree.build_uid,
        "total_tokens": int(tree.total_tokens),
        "tree": dict(tree.tree_json or {}),
        "warnings": list(tree.warnings_json or []),
    }


async def list_document_chunks(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    page: int = 1,
    size: int = 20,
    store: HybridChunkIndexStore | None = None,
) -> dict[str, Any]:
    """分页查询文档当前生效构建的全部检索切块。"""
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
        raise CustomException(
            status_code=404,
            detail=f"文档不存在: doc_uid={doc_uid}",
            custom_code=40401,
        )

    index_store = store or chunk_index_store
    if doc.lifecycle_status == DocumentLifecycleStatus.DELETED.value or not doc.active_build_uid:
        return query_result(records=[], now_page=page, total=0)

    all_chunks = index_store.list_doc_chunks(
        tenant_id,
        kb_id,
        doc_uid,
        build_uid=doc.active_build_uid,
    )
    offset, limit = page_size(page, size)
    sliced = [_serialize_chunk(chunk) for chunk in all_chunks[offset : offset + limit]]
    return query_result(records=sliced, now_page=page, total=len(all_chunks))


async def delete_document(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    store: HybridChunkIndexStore | None = None,
) -> dict[str, Any]:
    """逻辑删除文档、清理内存倒排索引并写入 DELETE_VERSION 事务发件箱。"""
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
        raise CustomException(
            status_code=404,
            detail=f"文档不存在: doc_uid={doc_uid}",
            custom_code=40401,
        )

    previous_build_uid = doc.active_build_uid
    doc.lifecycle_status = DocumentLifecycleStatus.DELETED.value
    doc.active_version = 0
    doc.active_build_uid = None
    await db.commit()

    index_store = store or chunk_index_store
    index_store.delete_document_builds(tenant_id, kb_id, doc_uid)

    await enqueue_outbox_event(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=doc.doc_uid,
        doc_version=int(doc.latest_version),
        build_uid=previous_build_uid,
        dedup_key=deterministic_uuid5(
            "outbox",
            tenant_id,
            kb_id,
            doc.doc_uid,
            int(doc.latest_version),
            previous_build_uid or "none",
            OutboxEventType.DELETE_VERSION.value,
        ),
        event_type=OutboxEventType.DELETE_VERSION,
        payload={
            "doc_uid": doc.doc_uid,
            "previous_build_uid": previous_build_uid,
            "lifecycle_status": DocumentLifecycleStatus.DELETED.value,
        },
    )

    return {
        "doc_uid": doc.doc_uid,
        "lifecycle_status": doc.lifecycle_status,
        "deleted": True,
    }


async def get_ingest_run(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    run_uid: str,
) -> dict[str, Any]:
    """按租户与知识库隔离范围查询单次入库执行详情。"""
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
        raise CustomException(
            status_code=404,
            detail=f"入库执行记录不存在: run_uid={run_uid}",
            custom_code=40403,
        )
    return {
        "run_uid": run.run_uid,
        "tenant_id": run.tenant_id,
        "kb_id": run.kb_id,
        "doc_uid": run.doc_uid,
        "doc_version": int(run.doc_version),
        "generation": int(run.generation),
        "release_code": run.release_code,
        "build_uid": run.build_uid,
        "run_epoch": int(run.run_epoch),
        "run_status": run.run_status,
        "current_stage": run.current_stage,
        "checkpoint": run.checkpoint_json,
        "error_code": run.error_code,
        "error_detail": run.error_detail,
    }


async def list_outbox_events(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    after_seq: int = 0,
    limit: int = 50,
) -> dict[str, Any]:
    """按自增序号游标增量拉取知识库发件箱事件（支持单向隔离网拉取模式）。"""
    rows = list(
        (
            await db.execute(
                select(KbOutboxEvent)
                .where(
                    KbOutboxEvent.tenant_id == tenant_id,
                    KbOutboxEvent.kb_id == kb_id,
                    KbOutboxEvent.id > after_seq,
                )
                .order_by(KbOutboxEvent.id.asc())
                .limit(limit + 1),
            )
        )
        .scalars()
        .all(),
    )
    has_more = len(rows) > limit
    page_rows = rows[:limit]
    events = [
        {
            "seq": int(row.id),
            "doc_uid": row.doc_uid,
            "doc_version": int(row.doc_version),
            "build_uid": row.build_uid,
            "event_type": row.event_type,
            "payload": dict(row.payload_json or {}),
            "target_mask": int(row.target_mask),
            "done_mask": int(row.done_mask),
            "retry_count": int(row.retry_count),
        }
        for row in page_rows
    ]
    next_seq = events[-1]["seq"] if events else after_seq
    return {
        "events": events,
        "next_seq": next_seq,
        "has_more": has_more,
    }


async def list_canonical_tags(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
) -> dict[str, Any]:
    """查询当前知识库动态标准标签池与待决废止墓碑列表。"""
    tag_rows = list(
        (
            await db.execute(
                select(KbCanonicalTag)
                .where(
                    KbCanonicalTag.tenant_id == tenant_id,
                    KbCanonicalTag.kb_id == kb_id,
                )
                .order_by(KbCanonicalTag.doc_freq.desc(), KbCanonicalTag.id.asc()),
            )
        )
        .scalars()
        .all(),
    )
    tombstone_rows = list(
        (
            await db.execute(
                select(KbPendingLineageTombstone)
                .where(
                    KbPendingLineageTombstone.tenant_id == tenant_id,
                    KbPendingLineageTombstone.kb_id == kb_id,
                )
                .order_by(KbPendingLineageTombstone.id.desc()),
            )
        )
        .scalars()
        .all(),
    )
    return {
        "tenant_id": tenant_id,
        "kb_id": kb_id,
        "tags": [
            {
                "id": int(row.id),
                "dimension": row.dimension,
                "canonical_name": row.canonical_name,
                "aliases": list(row.aliases_json or []),
                "doc_freq": int(row.doc_freq),
                "merged_into_id": int(row.merged_into_id) if row.merged_into_id is not None else None,
            }
            for row in tag_rows
        ],
        "tombstones": [
            {
                "id": int(row.id),
                "target_std_key": row.target_std_key,
                "target_max_year": int(row.target_max_year) if row.target_max_year is not None else None,
                "declared_by_doc_uid": row.declared_by_doc_uid,
                "rel_type": row.rel_type,
                "effective_date": row.effective_date.isoformat() if row.effective_date is not None else None,
            }
            for row in tombstone_rows
        ],
    }
