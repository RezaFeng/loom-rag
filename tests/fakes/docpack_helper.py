# -*- coding: utf-8 -*-
"""PR14 测试辅助：在隔离 RustFS 目录写入标准 ZIP64 Indexed DocPack 并可选索引至内存 OpenSearch。"""

from __future__ import annotations

import hashlib
from collections.abc import Sequence
from typing import Any

from app.documents.docpack import build_indexed_zip64_docpack
from app.integrations.opensearch import OpenSearchGateway, build_chunk_index_name
from app.integrations.storage import RustFSClient
from app.pipelines.contracts import ChunkRecord
from app.services.publication.indexer import build_chunk_doc_id, build_chunk_index_document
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
    gateway: OpenSearchGateway,
    *,
    tenant_id: str,
    kb_id: str,
    chunks: Sequence[ChunkRecord],
    generation: int = 1,
    dim: int = 1024,
) -> str:
    """将测试切块连同确定性 1024 维向量写入测试 OpenSearch 网关，返回索引名。"""
    index_name = build_chunk_index_name(tenant_id, kb_id)
    actions: list[dict[str, Any]] = []
    for chunk in chunks:
        doc_id = build_chunk_doc_id(chunk.build_uid, chunk.chunk_index)
        dense_vec = deterministic_unit_vector(chunk.chunk_text, dim=dim)
        doc_body = build_chunk_index_document(chunk, generation=generation, dense_vector=dense_vec)
        actions.append({"index": {"_index": index_name, "_id": doc_id}})
        actions.append(doc_body)
    if actions:
        await gateway.bulk_write(actions, refresh=True)
    return index_name
