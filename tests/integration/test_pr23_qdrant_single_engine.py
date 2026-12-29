# -*- coding: utf-8 -*-
"""PR23 真实四件套（PG19 + Redis + RustFS + Qdrant，零 OpenSearch）单引擎集成验收测试。"""

from __future__ import annotations

import asyncio
import os
import uuid
from typing import Any

import pytest
from qdrant_client import AsyncQdrantClient, models
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import create_async_engine

from app.core.config import BaseConfig
from app.core.enums import BuildStatus
from app.db import session as db_session
from app.integrations.qdrant import DENSE_VECTOR_NAME, SPARSE_VECTOR_NAME, QdrantHybridVectorStore
from app.integrations.vector_store import ALLOWED_PAYLOAD_SCALAR_KEYS, VectorCollectionTarget
from app.models.document import KbChunkEvidence, KbDocBuild
from app.pipelines.contracts import ChunkRecord
from app.services.publication.cleanup import cleanup_build_artifacts
from app.services.publication.indexer import build_chunk_doc_id, index_and_verify_build
from app.services.releases import ensure_default_binding
from app.utils.sparse_encoder import encode_query_sparse_terms
from tests.fakes import DeterministicEmbeddingGateway, deterministic_unit_vector

RUN_REAL = os.getenv("KB_RUN_REAL_INTEGRATION", "").strip().lower() in {"1", "true", "yes"}


def _real_settings() -> BaseConfig:
    """读取当前真实四件套测试环境变量配置。"""
    return BaseConfig(
        ENV="test",
        DB_BACKEND="postgresql",
        POSTGRESQL_HOSTNAME=os.getenv("POSTGRESQL_HOSTNAME", "127.0.0.1"),
        POSTGRESQL_PORT=int(os.getenv("POSTGRESQL_PORT", "25432")),
        POSTGRESQL_USERNAME=os.getenv("POSTGRESQL_USERNAME", "ragpro"),
        POSTGRESQL_PASSWORD=os.getenv("POSTGRESQL_PASSWORD", "ragpro_dev_password"),
        POSTGRESQL_DATABASE=os.getenv("POSTGRESQL_DATABASE", "loom_rag"),
        QDRANT_ENABLED=True,
        QDRANT_URL=os.getenv("QDRANT_URL", "http://127.0.0.1:26333"),
        QDRANT_API_KEY=os.getenv("QDRANT_API_KEY", ""),
        QDRANT_TIMEOUT_SECONDS=15,
    )


@pytest.mark.skipif(not RUN_REAL, reason="设置 KB_RUN_REAL_INTEGRATION=1 后执行真实 PG19+Qdrant 集成验收")
def test_pr23_real_qdrant_and_pg19_hybrid_roundtrip_and_zero_text_payload() -> None:
    """在真实 PG19 + 真实 Qdrant 容器上验证多租户 HNSW+IDF 稀疏、零正文 Payload、半失败阻断与对称清理。"""
    cfg = _real_settings()
    suffix = uuid.uuid4().hex[:8]
    tenant_id = f"tenant-real-pr23-{suffix}"
    kb_id = f"kb-real-pr23-{suffix}"
    doc_uid = f"doc-real-{suffix}"
    build_uid = f"build-real-{suffix}"

    target = VectorCollectionTarget(
        tenant_id=tenant_id,
        kb_id=kb_id,
        generation=1,
        dimensions=1024,
        model="embedding-default",
        allow_lexical_fallback=True,
    )
    store = QdrantHybridVectorStore.from_settings(cfg)
    embed = DeterministicEmbeddingGateway(dimensions=1024)

    async def _run() -> None:
        engine = create_async_engine(cfg.database_url)
        old_engine = db_session.engine
        db_session.configure_engine(engine)
        client = AsyncQdrantClient(url=cfg.QDRANT_URL, api_key=cfg.QDRANT_API_KEY or None, check_compatibility=False)
        try:
            # 1. Ping 真实 Qdrant
            ping_info = await store.ping()
            assert ping_info["status"] == "ok"
            assert ping_info["provider"] == "qdrant"

            # 2. 构造 2 条含文号、型号与标题的中文切块并写入双目标
            chunks = [
                ChunkRecord(
                    chunk_uid=f"{build_uid}-c0",
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=doc_uid,
                    doc_version=1,
                    build_uid=build_uid,
                    chunk_index=0,
                    node_id="sec-1",
                    parent_node_id=None,
                    doc_title="主变压器油色谱在线监测规程",
                    heading_path="第四章 巡视与诊断",
                    chunk_text="GB/T 50001-2024 第4.2条 全封闭组合电器 SF6-252kV-LW30 断路器乙炔注意值 5uL/L。",
                    raw_text="GB/T 50001-2024 第4.2条 全封闭组合电器 SF6-252kV-LW30 断路器乙炔注意值 5uL/L。",
                    page_start=1,
                    std_code="GB/T 50001-2024",
                    doc_year=2024,
                    tag_facets=["doc_kind:安规"],
                    prov_boxes=[],
                    token_count=32,
                ),
                ChunkRecord(
                    chunk_uid=f"{build_uid}-c1",
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=doc_uid,
                    doc_version=1,
                    build_uid=build_uid,
                    chunk_index=1,
                    node_id="sec-2",
                    parent_node_id=None,
                    doc_title="后勤办公用品申领记录",
                    heading_path="采购明细",
                    chunk_text="普通办公耗材记录，含正文同音词朱边压器测试干扰。",
                    raw_text="普通办公耗材记录，含正文同音词朱边压器测试干扰。",
                    page_start=1,
                    std_code=None,
                    doc_year=2024,
                    tag_facets=["doc_kind:行政"],
                    prov_boxes=[],
                    token_count=20,
                ),
            ]
            async with db_session.AsyncSessionLocal() as db:
                binding, _release = await ensure_default_binding(db, tenant_id=tenant_id, kb_id=kb_id)
                db.add(
                    KbDocBuild(
                        build_uid=build_uid,
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        doc_uid=doc_uid,
                        doc_version=1,
                        generation=1,
                        release_code=binding.active_release_code,
                        build_status=BuildStatus.INDEXING.value,
                        raw_object_key=f"raw/{doc_uid}.md",
                        chunk_count=2,
                    ),
                )
                await db.commit()

            batch_res = await index_and_verify_build(
                store,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_uid,
                doc_version=1,
                generation=1,
                build_uid=build_uid,
                chunks=chunks,
                target=target,
                model_gateway=embed,
                embedding_dim=1024,
            )
            assert batch_res.verified is True, batch_res.error_detail
            assert batch_res.proof is not None
            assert batch_res.proof.verified_targets == target.verified_targets

            # 3. 检查真实 Qdrant 集合配置（多租户 HNSW + sparse IDF + is_tenant）与存储点零正文纯洁性
            col_info = await client.get_collection(collection_name=target.collection)
            assert col_info.config.hnsw_config.m == 0
            assert col_info.config.hnsw_config.payload_m == 16
            sparse_cfg = col_info.config.params.sparse_vectors or {}
            assert SPARSE_VECTOR_NAME in sparse_cfg
            assert sparse_cfg[SPARSE_VECTOR_NAME].modifier == models.Modifier.IDF
            assert "tenant_id" in col_info.payload_schema
            assert "kb_id" in col_info.payload_schema

            pid0 = build_chunk_doc_id(build_uid, 0)
            pid1 = build_chunk_doc_id(build_uid, 1)
            stored_rows = await client.retrieve(
                collection_name=target.collection,
                ids=[pid0, pid1],
                with_payload=True,
                with_vectors=True,
            )
            assert len(stored_rows) == 2
            for row in stored_rows:
                payload: dict[str, Any] = dict(row.payload or {})
                assert set(payload.keys()) <= ALLOWED_PAYLOAD_SCALAR_KEYS
                for forbidden in ("chunk_text", "raw_text", "doc_title", "heading_path", "prov_boxes"):
                    assert forbidden not in payload
                assert isinstance(row.vector, dict)
                assert DENSE_VECTOR_NAME in row.vector
                assert SPARSE_VECTOR_NAME in row.vector

            # 4. 真实 Qdrant 单次批查：型号 + 受控同义词查时注入 + 标题全拼不误中正文同音干扰块
            q_syn = encode_query_sparse_terms("GIS组合开关柜", expanded_terms=["全封闭组合电器"])
            syn_res = await store.search_hybrid(target, dense_vector=None, sparse_vector=q_syn, limit=5)
            assert syn_res.sparse_hits
            assert syn_res.sparse_hits[0][0] == pid0

            q_pinyin = encode_query_sparse_terms("zhubianyaqi")
            py_res = await store.search_hybrid(target, dense_vector=None, sparse_vector=q_pinyin, limit=5)
            assert py_res.sparse_hits
            assert py_res.sparse_hits[0][0] == pid0
            assert all(hit_id != pid1 for hit_id, _ in py_res.sparse_hits)

            q_dense = deterministic_unit_vector(chunks[0].chunk_text, dim=1024)
            hybrid_res = await store.search_hybrid(
                target,
                dense_vector=q_dense,
                sparse_vector=encode_query_sparse_terms("SF6-252kV-LW30"),
                limit=5,
                tag_filters=["doc_kind:安规"],
            )
            assert hybrid_res.dense_hits
            assert hybrid_res.dense_hits[0][0] == pid0
            assert hybrid_res.sparse_hits
            assert hybrid_res.sparse_hits[0][0] == pid0

            # 5. 半失败检测：直接从真实 Qdrant 删除 1 个点后 verify_build 必须返回 False
            await client.delete(
                collection_name=target.collection,
                points_selector=models.PointIdsList(points=[pid1]),
                wait=True,
            )
            assert (
                await store.verify_build(
                    target,
                    build_uid=build_uid,
                    doc_uid=doc_uid,
                    doc_version=1,
                    expected_chunks={pid0: 0, pid1: 1},
                    non_empty_sparse_ids={pid0, pid1},
                )
                is False
            )

            # 6. 对称清理：退役构建同时清空真实 Qdrant 点与 PG19 kb_chunk_evidences 行
            async with db_session.AsyncSessionLocal() as db:
                b_row = (await db.execute(select(KbDocBuild).where(KbDocBuild.build_uid == build_uid))).scalar_one()
                b_row.build_status = BuildStatus.RETIRED.value
                await db.commit()

                report = await cleanup_build_artifacts(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=doc_uid,
                    build_uid=build_uid,
                    vector_store=store,
                    retention_seconds=0,
                )
                assert report.cleaned is True
                assert await store.count_points(target, build_uid=build_uid) == 0
                pg_left = int((await db.execute(select(func.count(KbChunkEvidence.id)).where(KbChunkEvidence.build_uid == build_uid))).scalar_one())
                assert pg_left == 0
        finally:
            if await client.collection_exists(target.collection):
                await client.delete_collection(collection_name=target.collection)
            await client.close()
            await store.close()
            await engine.dispose()
            db_session.configure_engine(old_engine)

    asyncio.run(_run())
