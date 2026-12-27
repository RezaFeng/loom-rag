# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 22:00:00
# @Author  : yangyuexiong
# @File    : rebuild.py
"""基于已发布构建清单（RustFS DocPack）的 OpenSearch 索引全量重建服务（PR07-AC06）。"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.enums import BuildStatus, DocumentLifecycleStatus
from app.documents.docpack import DocPackRangeReader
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
from app.retrieval.index_backend import HybridChunkIndexStore, compute_sparse_vector
from app.services.publication.indexer import index_and_verify_build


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


def _chunk_record_from_docpack_entry(
    entry: dict[str, Any],
    *,
    snapshot: _PublishedBuildSnapshot,
) -> ChunkRecord:
    """从 DocPack chunks.json 条目反序列化标准 ChunkRecord。"""
    chunk_text = str(entry.get("chunk_text") or "")
    raw_text = str(entry.get("raw_text") or chunk_text)
    doc_title = str(entry.get("doc_title") or snapshot.doc_title)
    heading_path = str(entry.get("heading_path") or "")
    raw_tags = entry.get("tag_facets")
    tag_facets = [str(t) for t in raw_tags] if isinstance(raw_tags, list) else []
    raw_boxes = entry.get("prov_boxes")
    prov_boxes = [dict(b) for b in raw_boxes if isinstance(b, dict)] if isinstance(raw_boxes, list) else []
    doc_year_raw = entry.get("doc_year")
    doc_year = int(doc_year_raw) if isinstance(doc_year_raw, int) and not isinstance(doc_year_raw, bool) else None
    sparse_vec = compute_sparse_vector(f"{doc_title} {heading_path} {chunk_text}")

    return ChunkRecord(
        chunk_uid=str(entry["chunk_uid"]),
        tenant_id=snapshot.tenant_id,
        kb_id=snapshot.kb_id,
        doc_uid=snapshot.doc_uid,
        doc_version=snapshot.doc_version,
        build_uid=snapshot.build_uid,
        chunk_index=int(entry["chunk_index"]),
        node_id=str(entry.get("node_id") or ""),
        parent_node_id=str(entry["parent_node_id"]) if entry.get("parent_node_id") is not None else None,
        doc_title=doc_title,
        heading_path=heading_path,
        chunk_text=chunk_text,
        raw_text=raw_text,
        page_start=int(entry.get("page_start") or 1),
        std_code=str(entry["std_code"]) if entry.get("std_code") is not None else None,
        doc_year=doc_year,
        tag_facets=tag_facets,
        prov_boxes=prov_boxes,
        token_count=int(entry.get("token_count") or 0),
        token_vector=sparse_vec,
    )


async def _load_chunks_from_docpack(
    storage: RustFSClient,
    snapshot: _PublishedBuildSnapshot,
) -> tuple[dict[str, Any], list[ChunkRecord]]:
    """通过 HTTP Range 读取器从 RustFS DocPack 加载构建清单与全量切块列表。"""
    manifest_bytes = await DocPackRangeReader.read_entry(storage, storage.bucket_docpack, snapshot.docpack_object_key, "manifest.json")
    manifest = json.loads(manifest_bytes.decode("utf-8"))
    if not isinstance(manifest, dict):
        raise ValueError(f"DocPack manifest.json 格式非法: build_uid={snapshot.build_uid}")
    manifest_build_uid = str(manifest.get("build_uid") or "")
    allowed_build_uids = {snapshot.build_uid}
    if snapshot.source_build_uid:
        allowed_build_uids.add(snapshot.source_build_uid)
    if manifest_build_uid and manifest_build_uid not in allowed_build_uids:
        raise ValueError(f"DocPack manifest build_uid 不匹配: expected={snapshot.build_uid}, actual={manifest_build_uid}")

    chunks_bytes = await DocPackRangeReader.read_entry(storage, storage.bucket_docpack, snapshot.docpack_object_key, "chunks.json")
    raw_chunks = json.loads(chunks_bytes.decode("utf-8"))
    if not isinstance(raw_chunks, list):
        raise ValueError(f"DocPack chunks.json 格式非法: build_uid={snapshot.build_uid}")

    chunks = [_chunk_record_from_docpack_entry(item, snapshot=snapshot) for item in raw_chunks if isinstance(item, dict)]
    chunks.sort(key=lambda item: item.chunk_index)
    return manifest, chunks


async def rebuild_index_from_published_manifests(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    generation: int,
    storage: RustFSClient,
    opensearch_gateway: OpenSearchGateway,
    model_gateway: ModelGatewayClient | None = None,
    index_store: HybridChunkIndexStore | None = None,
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
            ),
        )

    # 释放只读事务，严禁在 RustFS/OpenSearch 外部 I/O 期间持有 idle in transaction 连接。
    if db.in_transaction():
        await db.commit()

    index_name = build_chunk_index_name(tenant_id, kb_id)
    recreated = False
    if recreate_index and not preserve_other_generations:
        await opensearch_gateway.delete_index(index=index_name)
        recreated = await ensure_chunk_index(
            opensearch_gateway,
            tenant_id=tenant_id,
            kb_id=kb_id,
            dimension=embedding_dim,
        )
    else:
        recreated = await ensure_chunk_index(
            opensearch_gateway,
            tenant_id=tenant_id,
            kb_id=kb_id,
            dimension=embedding_dim,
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
            model_gateway=model_gateway,
            embedding_model=embedding_model,
            embedding_dim=embedding_dim,
            manifest_digest=str(manifest.get("doc_sha256") or "") or None,
        )
        if not batch_res.verified:
            raise RuntimeError(
                f"重建构建核验失败: build_uid={snapshot.build_uid}, code={batch_res.error_code}, detail={batch_res.error_detail}",
            )
        if index_store is not None:
            index_store.delete_document_builds(snapshot.tenant_id, snapshot.kb_id, snapshot.doc_uid)
            index_store.upsert_build(snapshot.tenant_id, snapshot.kb_id, snapshot.doc_uid, snapshot.build_uid, chunks)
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
