# -*- coding: utf-8 -*-
"""PR19 有界索引写入与严格 Embedding 响应契约回归。"""

from __future__ import annotations

import asyncio
from pathlib import Path

from app.core.enums import QoSPriority
from app.pipelines.contracts import ChunkRecord
from app.services.publication.indexer import (
    _parse_embeddings_response,
    build_chunk_doc_id,
    index_and_verify_build,
)
from tests.fakes.embedding_fake import DeterministicEmbeddingGateway
from tests.fakes.vector_store_fake import InMemoryHybridVectorStore


def _chunks() -> list[ChunkRecord]:
    return [
        ChunkRecord(
            chunk_uid=f"chunk-{index}",
            tenant_id="tenant-pr19",
            kb_id="kb-pr19",
            doc_uid="doc-pr19",
            doc_version=1,
            build_uid="build-pr19",
            chunk_index=index,
            node_id=f"node-{index}",
            parent_node_id=None,
            doc_title="PR19",
            heading_path="章节",
            chunk_text=f"第 {index} 页内容",
            raw_text=f"第 {index} 页内容",
            page_start=index + 1,
            std_code=None,
            doc_year=None,
            tag_facets=[],
            prov_boxes=[],
            token_count=3,
        )
        for index in range(3)
    ]


def test_embedding_response_rejects_duplicate_or_missing_indices() -> None:
    """重复或缺失的官方索引序号必须阻止向量错配。"""
    duplicate = {"data": [{"index": 0, "embedding": [1.0]}, {"index": 0, "embedding": [2.0]}]}
    missing = {"data": [{"index": 0, "embedding": [1.0]}, {"index": 2, "embedding": [2.0]}]}
    assert _parse_embeddings_response(duplicate, 2) is None
    assert _parse_embeddings_response(missing, 2) is None


def test_failed_microbatch_retry_only_reembeds_selected_chunks(isolated_db: Path) -> None:
    """局部重试只应调用指定切块的 Embedding 并同步核验向量与 PG 证据。"""
    del isolated_db
    chunks = _chunks()
    gateway = DeterministicEmbeddingGateway(dimensions=8)
    vector_store = InMemoryHybridVectorStore()

    async def run() -> None:
        first = await index_and_verify_build(
            vector_store,
            tenant_id="tenant-pr19",
            kb_id="kb-pr19",
            doc_uid="doc-pr19",
            doc_version=1,
            generation=1,
            build_uid="build-pr19",
            chunks=chunks,
            model_gateway=gateway,
            embedding_model="pr19-embedding",
            priority=QoSPriority.P2_BULK,
            embedding_dim=8,
        )
        assert first.verified is True
        gateway.calls.clear()
        retry_id = build_chunk_doc_id("build-pr19", chunks[1].chunk_index)
        retried = await index_and_verify_build(
            vector_store,
            tenant_id="tenant-pr19",
            kb_id="kb-pr19",
            doc_uid="doc-pr19",
            doc_version=1,
            generation=1,
            build_uid="build-pr19",
            chunks=chunks,
            model_gateway=gateway,
            embedding_model="pr19-embedding",
            priority=QoSPriority.P2_BULK,
            embedding_dim=8,
            only_doc_ids=[retry_id],
        )
        assert retried.verified is True
        assert retried.sent_batches == ((retry_id,),)
        assert [len(call["input"]) for call in gateway.calls] == [1]

    asyncio.run(run())
