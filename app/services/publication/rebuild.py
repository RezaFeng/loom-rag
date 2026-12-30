# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 22:00:00
# @Author  : yangyuexiong
# @File    : rebuild.py
"""基于已发布构建清单（RustFS DocPack）的 Qdrant 单引擎与 PG 在线证据全量重建服务。"""

from __future__ import annotations

import asyncio
import contextlib
from dataclasses import dataclass
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums import BuildStatus, DocumentLifecycleStatus
from app.integrations.model_gateway import ModelGatewayClient
from app.integrations.storage import RustFSClient
from app.integrations.vector_store import DEFAULT_DENSE_VECTOR_DIM, HybridVectorStore
from app.models.document import KbActivePointer, KbDocBuild, KbDocument
from app.pipelines.contracts import ChunkRecord
from app.services.publication.chunk_loader import (
    extract_manifest_tag_facets,
    load_chunks_from_docpack_key,
)
from app.services.publication.indexer import index_and_verify_build
from app.services.publication.mutations import (
    count_generation_chunk_evidences,
    delete_generation_chunk_evidences_in_tx,
)
from app.services.publication.targets import generation_vector_target


@dataclass(frozen=True, slots=True)
class _PublishedBuildSnapshot:
    """脱离 PG 会话的已发布构建轻量重建快照。"""

    tenant_id: str
    kb_id: str
    doc_uid: str
    doc_version: int
    generation: int
    build_uid: str
    docpack_object_key: str
    expected_chunk_count: int
    doc_title: str
    source_build_uid: str | None = None
    override_tag_facets: tuple[str, ...] | None = None


@dataclass(frozen=True, slots=True)
class RebuildIndexSummary:
    """单引擎集合与 PG 证据表全量重建执行摘要。"""

    collection_name: str
    generation: int
    documents_rebuilt: int
    chunks_rebuilt: int
    verified_build_uids: tuple[str, ...]
    skipped_doc_uids: tuple[str, ...]
    recreated_index: bool
    indexed_document_count: int
    pg_evidence_count: int


async def _load_chunks_from_docpack(
    storage: RustFSClient,
    snapshot: _PublishedBuildSnapshot,
) -> tuple[dict[str, Any], list[ChunkRecord]]:
    """通过统一 DocPack 读取器加载构建清单与全量切块列表。"""
    allowed = {snapshot.build_uid}
    if snapshot.source_build_uid:
        allowed.add(snapshot.source_build_uid)
    manifest, chunks = await load_chunks_from_docpack_key(
        storage,
        docpack_object_key=snapshot.docpack_object_key,
        tenant_id=snapshot.tenant_id,
        kb_id=snapshot.kb_id,
        doc_uid=snapshot.doc_uid,
        doc_version=snapshot.doc_version,
        build_uid=snapshot.build_uid,
        fallback_doc_title=snapshot.doc_title,
        override_tag_facets=list(snapshot.override_tag_facets) if snapshot.override_tag_facets is not None else None,
        verify_manifest=True,
        allowed_manifest_build_uids=allowed,
    )
    return (manifest or {}, chunks)


async def rebuild_index_from_published_manifests(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    generation: int,
    storage: RustFSClient,
    vector_store: HybridVectorStore,
    model_gateway: ModelGatewayClient | None = None,
    embedding_model: str = "",
    embedding_dim: int = DEFAULT_DENSE_VECTOR_DIM,
    recreate_index: bool = True,
    preserve_other_generations: bool = True,
) -> RebuildIndexSummary:
    """从 PG PUBLISHED 生效指针与 RustFS DocPack 全量重建 Qdrant 目标代际集合与 PG 证据表。"""
    del preserve_other_generations
    stmt = (
        select(KbActivePointer, KbDocBuild, KbDocument)
        .join(
            KbDocBuild,
            (KbDocBuild.tenant_id == KbActivePointer.tenant_id)
            & (KbDocBuild.kb_id == KbActivePointer.kb_id)
            & (KbDocBuild.build_uid == KbActivePointer.active_build_uid),
        )
        .join(
            KbDocument,
            (KbDocument.tenant_id == KbActivePointer.tenant_id) & (KbDocument.kb_id == KbActivePointer.kb_id) & (KbDocument.doc_uid == KbActivePointer.doc_uid),
        )
        .where(
            KbActivePointer.tenant_id == tenant_id,
            KbActivePointer.kb_id == kb_id,
            KbActivePointer.generation == int(generation),
            KbDocBuild.build_status == BuildStatus.PUBLISHED.value,
        )
        .order_by(KbActivePointer.doc_uid.asc())
    )
    target = await generation_vector_target(db, tenant_id, kb_id, generation)
    rows = list((await db.execute(stmt)).all())

    snapshots: list[_PublishedBuildSnapshot] = []
    skipped_doc_uids: list[str] = []
    for pointer, build, doc in rows:
        if str(doc.lifecycle_status) != DocumentLifecycleStatus.ACTIVE.value:
            skipped_doc_uids.append(str(doc.doc_uid))
            continue
        docpack_key = str(build.docpack_object_key or "").strip()
        if not docpack_key:
            skipped_doc_uids.append(str(doc.doc_uid))
            continue
        manifest_meta = dict(build.manifest_json or {})
        raw_source_build = manifest_meta.get("backfilled_from_build_uid")
        source_build_uid = str(raw_source_build).strip() if isinstance(raw_source_build, str) and raw_source_build.strip() else None
        override_facets = extract_manifest_tag_facets(manifest_meta)
        snapshots.append(
            _PublishedBuildSnapshot(
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=str(pointer.doc_uid),
                doc_version=int(pointer.active_doc_version),
                generation=int(pointer.generation),
                build_uid=str(pointer.active_build_uid),
                docpack_object_key=docpack_key,
                expected_chunk_count=int(build.chunk_count or 0),
                doc_title=str(doc.title or ""),
                source_build_uid=source_build_uid,
                override_tag_facets=tuple(override_facets) if override_facets is not None else None,
            ),
        )

    if recreate_index:
        await delete_generation_chunk_evidences_in_tx(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            generation=int(generation),
        )
    if db.in_transaction():
        await db.commit()

    if recreate_index:
        await vector_store.recreate_target(target)
    else:
        await vector_store.ensure_target(target)

    verified_builds: list[str] = []
    total_chunks = 0

    prefetch_task: asyncio.Task[tuple[dict[str, Any], list[ChunkRecord]]] | None = None
    try:
        if snapshots:
            prefetch_task = asyncio.create_task(_load_chunks_from_docpack(storage, snapshots[0]))

        for idx, snapshot in enumerate(snapshots):
            if prefetch_task is None:
                manifest, chunks = await _load_chunks_from_docpack(storage, snapshot)
            else:
                manifest, chunks = await prefetch_task
            prefetch_task = asyncio.create_task(_load_chunks_from_docpack(storage, snapshots[idx + 1])) if idx + 1 < len(snapshots) else None
            if snapshot.expected_chunk_count > 0 and len(chunks) != snapshot.expected_chunk_count:
                raise ValueError(
                    f"重建清单块数不匹配: build_uid={snapshot.build_uid}, expected={snapshot.expected_chunk_count}, actual={len(chunks)}",
                )

            batch_res = await index_and_verify_build(
                vector_store,
                tenant_id=snapshot.tenant_id,
                kb_id=snapshot.kb_id,
                doc_uid=snapshot.doc_uid,
                doc_version=snapshot.doc_version,
                generation=snapshot.generation,
                build_uid=snapshot.build_uid,
                chunks=chunks,
                target=target,
                db=db,
                model_gateway=model_gateway,
                embedding_model=embedding_model or target.model,
                embedding_dim=target.dimensions or embedding_dim,
                manifest_digest=str(manifest.get("doc_sha256") or "") or None,
            )
            if not batch_res.verified:
                raise RuntimeError(
                    f"重建构建核验失败: build_uid={snapshot.build_uid}, code={batch_res.error_code}, detail={batch_res.error_detail}",
                )
            verified_builds.append(snapshot.build_uid)
            total_chunks += len(chunks)
    finally:
        if prefetch_task is not None and not prefetch_task.done():
            prefetch_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await prefetch_task

    indexed_count = await vector_store.count_points(target)
    pg_evidence_count = await count_generation_chunk_evidences(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        generation=int(generation),
        build_uids=verified_builds if verified_builds else None,
    )
    if indexed_count != total_chunks or pg_evidence_count != total_chunks:
        raise RuntimeError(
            f"重建后双目标总数核验不一致: collection={target.collection}, expected={total_chunks}, "
            f"vector_points={indexed_count}, pg_evidences={pg_evidence_count}",
        )

    return RebuildIndexSummary(
        collection_name=target.collection,
        generation=int(generation),
        documents_rebuilt=len(verified_builds),
        chunks_rebuilt=total_chunks,
        verified_build_uids=tuple(verified_builds),
        skipped_doc_uids=tuple(skipped_doc_uids),
        recreated_index=recreate_index,
        indexed_document_count=indexed_count,
        pg_evidence_count=pg_evidence_count,
    )


__all__ = [
    "RebuildIndexSummary",
    "rebuild_index_from_published_manifests",
]
