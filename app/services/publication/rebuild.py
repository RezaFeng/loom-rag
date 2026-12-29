# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 22:00:00
# @Author  : yangyuexiong
# @File    : rebuild.py
"""基于已发布构建清单（RustFS DocPack）的 OpenSearch 索引全量重建服务（PR07-AC06）。"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums import BuildStatus, DocumentLifecycleStatus
from app.integrations.model_gateway import ModelGatewayClient
from app.integrations.opensearch import (
    DEFAULT_DENSE_VECTOR_DIM,
    OpenSearchGateway,
    build_chunk_index_name,
    ensure_chunk_index,
)
from app.integrations.storage import RustFSClient
from app.models.document import KbActivePointer, KbDocBuild, KbDocument
from app.pipelines.contracts import ChunkRecord
from app.services.publication.chunk_loader import (
    extract_manifest_tag_facets,
    load_chunks_from_docpack_key,
)
from app.services.publication.indexer import index_and_verify_build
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
    """索引全量重建执行摘要。"""

    index_name: str
    generation: int
    documents_rebuilt: int
    chunks_rebuilt: int
    verified_build_uids: tuple[str, ...]
    skipped_doc_uids: tuple[str, ...]
    recreated_index: bool
    indexed_document_count: int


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
    opensearch_gateway: OpenSearchGateway,
    model_gateway: ModelGatewayClient | None = None,
    embedding_model: str = "",
    embedding_dim: int = DEFAULT_DENSE_VECTOR_DIM,
    recreate_index: bool = True,
    preserve_other_generations: bool = True,
) -> RebuildIndexSummary:
    """清空并重建目标代际索引，仅从 PG PUBLISHED 生效指针对应的 RustFS 构建清单恢复数据。"""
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
    qdrant = await generation_vector_target(db, tenant_id, kb_id, generation)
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

    # 释放只读事务，严禁在 RustFS/OpenSearch 外部 I/O 期间持有 idle in transaction 连接。
    if db.in_transaction():
        await db.commit()

    index_name = qdrant.index if qdrant else build_chunk_index_name(tenant_id, kb_id)
    recreated = False
    if recreate_index and not preserve_other_generations:
        await opensearch_gateway.delete_index(index=index_name)
        recreated = await ensure_chunk_index(
            opensearch_gateway,
            tenant_id=tenant_id,
            kb_id=kb_id,
            dimension=embedding_dim,
            qdrant=qdrant,
        )
    else:
        recreated = await ensure_chunk_index(
            opensearch_gateway,
            tenant_id=tenant_id,
            kb_id=kb_id,
            dimension=embedding_dim,
            qdrant=qdrant,
        )
        if not recreated:
            # 严格按 generation 维度清理目标代际旧块，绝不误删其他在服代际（关闭 PR07-DOM-004）。
            await opensearch_gateway.delete_by_query(
                index=index_name,
                body={
                    "query": {
                        "bool": {
                            "filter": [
                                {"term": {"tenant_id": tenant_id}},
                                {"term": {"kb_id": kb_id}},
                                {"term": {"generation": int(generation)}},
                            ],
                        },
                    },
                },
                refresh=True,
            )

    verified_builds: list[str] = []
    total_chunks = 0

    for snapshot in snapshots:
        manifest, chunks = await _load_chunks_from_docpack(storage, snapshot)
        if snapshot.expected_chunk_count > 0 and len(chunks) != snapshot.expected_chunk_count:
            raise ValueError(
                f"重建清单块数不匹配: build_uid={snapshot.build_uid}, expected={snapshot.expected_chunk_count}, actual={len(chunks)}",
            )

        batch_res = await index_and_verify_build(
            opensearch_gateway,
            tenant_id=snapshot.tenant_id,
            kb_id=snapshot.kb_id,
            doc_uid=snapshot.doc_uid,
            doc_version=snapshot.doc_version,
            generation=snapshot.generation,
            build_uid=snapshot.build_uid,
            chunks=chunks,
            qdrant=qdrant,
            model_gateway=model_gateway,
            embedding_model=embedding_model,
            embedding_dim=embedding_dim,
            manifest_digest=str(manifest.get("doc_sha256") or "") or None,
        )
        if not batch_res.verified:
            raise RuntimeError(
                f"重建构建核验失败: build_uid={snapshot.build_uid}, code={batch_res.error_code}, detail={batch_res.error_detail}",
            )
        verified_builds.append(snapshot.build_uid)
        total_chunks += len(chunks)

    await opensearch_gateway.refresh_index(index=index_name)
    indexed_count = await opensearch_gateway.count_documents(
        index=index_name,
        body={
            "query": {
                "bool": {
                    "filter": [
                        {"term": {"tenant_id": tenant_id}},
                        {"term": {"kb_id": kb_id}},
                        {"term": {"generation": int(generation)}},
                    ],
                },
            },
        },
    )
    if indexed_count != total_chunks:
        raise RuntimeError(
            f"重建后索引总数核验不一致: index={index_name}, expected={total_chunks}, actual={indexed_count}",
        )

    return RebuildIndexSummary(
        index_name=index_name,
        generation=int(generation),
        documents_rebuilt=len(verified_builds),
        chunks_rebuilt=total_chunks,
        verified_build_uids=tuple(verified_builds),
        skipped_doc_uids=tuple(skipped_doc_uids),
        recreated_index=recreated,
        indexed_document_count=indexed_count,
    )


__all__ = [
    "RebuildIndexSummary",
    "rebuild_index_from_published_manifests",
]
