# -*- coding: utf-8 -*-
"""PR23 测试辅助：在隔离 RustFS 目录写入标准 ZIP64 Indexed DocPack，并同步写入混合向量存储与可选 PG 在线证据表。"""

from __future__ import annotations

import hashlib
from collections import defaultdict
from collections.abc import Sequence
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession

from app.documents.docpack import build_indexed_zip64_docpack
from app.integrations.storage import RustFSClient
from app.integrations.vector_store import HybridVectorStore, VectorCollectionTarget
from app.pipelines.contracts import ChunkRecord
from app.services.publication.indexer import build_hybrid_vector_point
from app.services.publication.mutations import upsert_build_chunk_evidences_in_tx
from tests.fakes.embedding_fake import deterministic_unit_vector


async def write_test_docpack(
    storage: RustFSClient,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    doc_version: int,
    build_uid: str,
    chunks: Sequence[ChunkRecord],
    dom_payload: dict[str, Any] | None = None,
    extra_entries: dict[str, bytes] | None = None,
) -> str:
    """将标准 ChunkRecord 列表打包为标准 ZIP64 Indexed DocPack 并写入 storage，返回 docpack_object_key。"""
    manifest = {
        "tenant_id": tenant_id,
        "kb_id": kb_id,
        "doc_uid": doc_uid,
        "doc_version": doc_version,
        "build_uid": build_uid,
        "chunk_count": len(chunks),
    }
    chunk_dicts = [
        {
            "chunk_uid": c.chunk_uid,
            "chunk_index": c.chunk_index,
            "node_id": c.node_id,
            "parent_node_id": c.parent_node_id,
            "doc_title": c.doc_title,
            "heading_path": c.heading_path,
            "chunk_text": c.chunk_text,
            "raw_text": c.raw_text,
            "page_start": c.page_start,
            "std_code": c.std_code,
            "doc_year": c.doc_year,
            "tag_facets": list(c.tag_facets),
            "prov_boxes": list(c.prov_boxes),
            "token_count": c.token_count,
            "concept_uids": list(c.concept_uids),
            "entity_uids": list(c.entity_uids),
            "assertions": list(c.assertions),
        }
        for c in chunks
    ]
    payload = build_indexed_zip64_docpack(
        manifest=manifest,
        dom_payload=dom_payload if dom_payload is not None else {"doc_title": chunks[0].doc_title if chunks else "", "root_nodes": []},
        chunks_payload=chunk_dicts,
        extra_entries=extra_entries,
    )
    sha256 = hashlib.sha256(payload).hexdigest()
    key = storage.build_docpack_key(sha256, doc_uid, doc_version, build_uid)
    await storage.put_object(storage.bucket_docpack, key, payload, content_type="application/zip")
    return key


async def index_test_chunks(
    vector_store: HybridVectorStore,
    *,
    tenant_id: str,
    kb_id: str,
    chunks: Sequence[ChunkRecord],
    generation: int = 1,
    dim: int = 1024,
    db: AsyncSession | None = None,
) -> VectorCollectionTarget:
    """将测试切块写入混合向量存储（稠密 + 稀疏 + 标量载荷），传入 db 时同步写入 PG kb_chunk_evidences。"""
    target = VectorCollectionTarget(
        tenant_id=tenant_id,
        kb_id=kb_id,
        generation=int(generation),
        dimensions=int(dim),
        model="embedding-default",
        allow_lexical_fallback=True,
    )
    await vector_store.ensure_target(target)
    points = [
        build_hybrid_vector_point(
            chunk,
            generation=int(generation),
            dense_vector=deterministic_unit_vector(chunk.chunk_text, dim=dim),
        )
        for chunk in chunks
    ]
    if points:
        await vector_store.upsert_points(target, points)
    if db is not None and chunks:
        grouped: dict[tuple[str, int, str], list[ChunkRecord]] = defaultdict(list)
        for chunk in chunks:
            grouped[(chunk.doc_uid, int(chunk.doc_version), chunk.build_uid)].append(chunk)
        for (doc_uid, doc_version, build_uid), group_chunks in grouped.items():
            await upsert_build_chunk_evidences_in_tx(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_uid,
                doc_version=doc_version,
                generation=int(generation),
                build_uid=build_uid,
                chunks=group_chunks,
            )
        await db.flush()
    return target
