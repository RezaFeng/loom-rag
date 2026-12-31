# -*- coding: utf-8 -*-
# @Time    : 2026-12-27 01:15:00
# @Author  : yangyuexiong
# @File    : test_pr09_retrieval_releases.py
"""PR09 真实 PG + RustFS + Qdrant 方案演进、双代际回填/切流/回滚与检索质量评测集成验收（PR09-AC01..AC08）。"""

from __future__ import annotations

import asyncio
import contextlib
import copy
import json
import os
import subprocess
import sys
from collections.abc import AsyncGenerator
from pathlib import Path
from typing import Any

import asyncpg
import httpx
import pytest
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.api.deps import get_db_session
from app.core.config import BaseConfig
from app.core.custom_exception import CustomException
from app.core.enums import AuthMode, DocumentLifecycleStatus, IngestRunStatus
from app.integrations.model_gateway import ModelGatewayClient
from app.integrations.qdrant import QdrantHybridVectorStore
from app.integrations.storage import RustFSClient
from app.integrations.vector_store import HybridVectorStore, VectorCollectionTarget
from app.main import create_app
from app.models.access import KbAuditLog
from app.models.document import KbActivePointer, KbIngestRun
from app.models.release import KbBinding, KbRelease
from app.pipelines.templates import (
    DEFAULT_HYBRID_RETRIEVE_PIPELINE,
    DEFAULT_PDF_INGEST_PIPELINE,
    DEFAULT_RELEASE_DEFINITION,
)
from app.services.catalog import create_knowledge_base
from app.services.documents.mutations import apply_lifecycle_transition
from app.services.evidence.evaluation import (
    FROZEN_EVAL_CORPUS,
    FROZEN_EVAL_QUERIES,
    EvalOperatorConfig,
    run_retrieval_evaluation,
)
from app.services.evidence.search import execute_retrieval
from app.services.ingestion.worker_runner import run_ingest_worker_job
from app.services.publication.rebuild import rebuild_index_from_published_manifests
from app.services.releases import (
    RECOMPUTE_SCOPE_REBUILD_FROM_CHUNKS,
    RECOMPUTE_SCOPE_REBUILD_FROM_DOM,
    RECOMPUTE_SCOPE_REBUILD_FROM_INDEX_INPUT,
    RECOMPUTE_SCOPE_REBUILD_FROM_RAW,
    RECOMPUTE_SCOPE_REUSE_INDEX,
    register_immutable_release,
    rollback_binding_generation,
    run_backfill_batch,
    start_generation_backfill,
    switch_binding_generation,
    validate_and_preview_release,
)
from app.services.releases.backfill_lease import reserve_backfill_dispatch_slot
from app.utils.uuid_tools import generate_uuid7
from tests.fakes import DeterministicEmbeddingGateway

pytestmark = pytest.mark.skipif(
    os.getenv("KB_RUN_REAL_INTEGRATION") != "1",
    reason="仅在显式开启 KB_RUN_REAL_INTEGRATION=1 的真实 PG + RustFS + Qdrant 集成环境运行",
)

REPO_ROOT = Path(__file__).resolve().parents[2]
PG_HOST = os.getenv("PR09_PG_HOST") or os.getenv("POSTGRESQL_HOSTNAME") or "127.0.0.1"
PG_PORT = int(os.getenv("PR09_PG_PORT") or os.getenv("POSTGRESQL_PORT") or "25432")
PG_USER = os.getenv("PR09_PG_USER") or os.getenv("POSTGRESQL_USERNAME") or "ragpro"
PG_PASSWORD = os.getenv("PR09_PG_PASSWORD") or os.getenv("POSTGRESQL_PASSWORD") or "ragpro_dev_password"
PG_TEST_DB = os.getenv("PR09_PG_DB", "loom_rag_pr09_test")

RUSTFS_ENDPOINT = os.getenv("RUSTFS_ENDPOINT_URL") or "http://127.0.0.1:29000"
RUSTFS_ACCESS_KEY = os.getenv("RUSTFS_ACCESS_KEY") or "ragpro_access_key"
RUSTFS_SECRET_KEY = os.getenv("RUSTFS_SECRET_KEY") or "ragpro_secret_key_change_me"
RUSTFS_REGION = os.getenv("RUSTFS_REGION") or "cn-north-1"
QDRANT_URL = os.getenv("PR09_QDRANT_URL") or os.getenv("QDRANT_URL") or "http://127.0.0.1:26333"


def _pg_env(db_name: str) -> dict[str, str]:
    env = os.environ.copy()
    env.update(
        {
            "ENV": "test",
            "DB_BACKEND": "postgresql",
            "POSTGRESQL_HOSTNAME": PG_HOST,
            "POSTGRESQL_PORT": str(PG_PORT),
            "POSTGRESQL_USERNAME": PG_USER,
            "POSTGRESQL_PASSWORD": PG_PASSWORD,
            "POSTGRESQL_DATABASE": db_name,
        },
    )
    return env


def _run_alembic(args: list[str], *, db_name: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603
        [sys.executable, "-m", "alembic", *args],
        cwd=str(REPO_ROOT),
        env=_pg_env(db_name),
        capture_output=True,
        text=True,
        check=False,
    )


async def _recreate_database(db_name: str) -> None:
    conn = await asyncpg.connect(
        host=PG_HOST,
        port=PG_PORT,
        user=PG_USER,
        password=PG_PASSWORD,
        database="postgres",
    )
    try:
        await conn.execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()",
            db_name,
        )
        await conn.execute(f'DROP DATABASE IF EXISTS "{db_name}"')
        await conn.execute(f'CREATE DATABASE "{db_name}"')
    finally:
        await conn.close()


async def _drop_database(db_name: str) -> None:
    conn = await asyncpg.connect(
        host=PG_HOST,
        port=PG_PORT,
        user=PG_USER,
        password=PG_PASSWORD,
        database="postgres",
    )
    try:
        await conn.execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()",
            db_name,
        )
        await conn.execute(f'DROP DATABASE IF EXISTS "{db_name}"')
    finally:
        await conn.close()


def _make_settings(*, db_name: str, model_gateway_url: str = "") -> BaseConfig:
    return BaseConfig(
        ENV="test",
        AUTH_MODE=AuthMode.DEV_PASSTHROUGH.value,
        KB_STRICT_INTEGRATION=False,
        DB_BACKEND="postgresql",
        POSTGRESQL_HOSTNAME=PG_HOST,
        POSTGRESQL_PORT=PG_PORT,
        POSTGRESQL_USERNAME=PG_USER,
        POSTGRESQL_PASSWORD=PG_PASSWORD,
        POSTGRESQL_DATABASE=db_name,
        RUSTFS_ENABLED=True,
        RUSTFS_ENDPOINT_URL=RUSTFS_ENDPOINT,
        RUSTFS_ACCESS_KEY=RUSTFS_ACCESS_KEY,
        RUSTFS_SECRET_KEY=RUSTFS_SECRET_KEY,
        RUSTFS_REGION=RUSTFS_REGION,
        QDRANT_ENABLED=True,
        QDRANT_URL=QDRANT_URL,
        MODEL_GATEWAY_BASE_URL=model_gateway_url,
        MODEL_RERANKER_NAME="rerank-test" if model_gateway_url else "",
        MODEL_EMBEDDING_NAME="embed-test" if model_gateway_url else "",
    )


def _collection_target(tenant_id: str, kb_id: str, generation: int = 1, model: str = "sparse_local_v1") -> VectorCollectionTarget:
    return VectorCollectionTarget(
        tenant_id=tenant_id,
        kb_id=kb_id,
        generation=generation,
        dimensions=1024,
        model=model,
        allow_lexical_fallback=True,
    )


@contextlib.asynccontextmanager
async def _pr09_env(
    db_name: str,
    *,
    model_gateway_url: str = "",
    cleanup_collections: tuple[str, ...] = (),
) -> AsyncGenerator[tuple[async_sessionmaker[AsyncSession], RustFSClient, QdrantHybridVectorStore, BaseConfig, Any], None]:
    await _recreate_database(db_name)
    up = _run_alembic(["upgrade", "head"], db_name=db_name)
    assert up.returncode == 0, f"alembic upgrade head failed: {up.stdout}\n{up.stderr}"
    chk = _run_alembic(["check"], db_name=db_name)
    assert chk.returncode == 0, f"alembic check failed: {chk.stdout}\n{chk.stderr}"

    settings = _make_settings(db_name=db_name, model_gateway_url=model_gateway_url)
    engine = create_async_engine(settings.database_url, future=True, poolclass=NullPool)
    session_factory = async_sessionmaker(bind=engine, class_=AsyncSession, expire_on_commit=False, autoflush=False)

    storage = RustFSClient.from_settings(settings)
    vector_store = QdrantHybridVectorStore.from_settings(settings)

    app = create_app(settings=settings)
    app.state.rustfs_client = storage
    app.state.vector_store = vector_store

    async def _override_db() -> AsyncGenerator[AsyncSession, None]:
        async with session_factory() as session:
            yield session

    app.dependency_overrides[get_db_session] = _override_db
    try:
        yield session_factory, storage, vector_store, settings, app
    finally:
        for collection_name in cleanup_collections:
            with contextlib.suppress(Exception):
                client = vector_store._get_client()
                if await client.collection_exists(collection_name):
                    await client.delete_collection(collection_name=collection_name)
        await vector_store.close()
        await storage.close()
        await engine.dispose()
        with contextlib.suppress(Exception):
            await _drop_database(db_name)


async def _upload_and_publish_markdown(
    *,
    app: Any,
    session_factory: async_sessionmaker[AsyncSession],
    storage: RustFSClient,
    vector_store: HybridVectorStore,
    settings: BaseConfig,
    tenant_id: str,
    kb_id: str,
    title: str,
    markdown_text: str,
    external_doc_id: str,
    tags: list[str] | None = None,
) -> dict[str, Any]:
    """经正式 HTTP 上传入口受理并经真实 Worker 完成入库与 Qdrant 发布。"""
    headers = {
        "X-Tenant-ID": tenant_id,
        "X-KB-ID": kb_id,
        "X-Authorized-KB-IDs": kb_id,
    }
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        data: dict[str, Any] = {
            "title": title,
            "client_doc_id": external_doc_id,
            "wait_timeout_ms": "0",
        }
        if tags:
            data["caller_tags_json"] = json.dumps(tags)
        resp = await client.post(
            "/v1/documents/upload",
            headers=headers,
            data=data,
            files={"file": (f"{external_doc_id}.md", markdown_text.encode("utf-8"), "text/markdown")},
        )
        assert resp.status_code in (200, 202), f"upload failed: {resp.status_code} {resp.text}"
        body = resp.json()["data"]
        run_uid = str(body["run_uid"])
        doc_uid = str(body["doc_uid"])

    result = await run_ingest_worker_job(
        session_factory,
        model_gateway=DeterministicEmbeddingGateway(),
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=doc_uid,
        run_uid=run_uid,
        worker_id="pr09-integration-worker",
        storage_client=storage,
        vector_store=vector_store,
        settings=settings,
    )
    if result.get("status") != "completed":
        async with session_factory() as db:
            error = await db.scalar(select(KbIngestRun.error_detail).where(KbIngestRun.run_uid == run_uid))
            pytest.fail(f"worker failed: {result}, detail={error}")

    return {"doc_uid": doc_uid, "run_uid": run_uid, "worker_result": result}


async def _run_pr09_ac01_and_ac02() -> None:
    """PR09-AC01 & PR09-AC02: 预览有效方案、端口错误、维度不匹配、缺失引用与五层依赖摘要影响分析（严格零变更）。"""
    db_name = f"{PG_TEST_DB}_ac01_02"
    tenant_id = "t-pr09-ac01"
    kb_id = f"kb-pr09-ac01-{generate_uuid7()[:8]}"

    async with _pr09_env(db_name) as (session_factory, _storage, vector_store, _settings, app):
        async with session_factory() as db:
            await create_knowledge_base(db, tenant_id=tenant_id, name="PR09 AC01 KB", kb_id=kb_id)

            binding_before = (await db.execute(select(KbBinding).where(KbBinding.tenant_id == tenant_id, KbBinding.kb_id == kb_id))).scalar_one()
            release_count_before = int(
                (await db.execute(select(func.count()).select_from(KbRelease).where(KbRelease.tenant_id == tenant_id, KbRelease.kb_id == kb_id))).scalar_one(),
            )
            before_snapshot = (binding_before.active_release_code, int(binding_before.active_generation), int(binding_before.revision))

        target_g1 = _collection_target(tenant_id, kb_id, generation=1)
        points_before = await vector_store.count_points(target_g1)

        headers = {"X-Tenant-ID": tenant_id, "X-KB-ID": kb_id, "X-Authorized-KB-IDs": kb_id}
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            # 1. Valid candidate (ranking/synonym only change -> REUSE_INDEX)
            ranking_only_def = copy.deepcopy(DEFAULT_RELEASE_DEFINITION)
            ranking_only_def["synonyms"] = {"接地电阻": ["保护接地电阻", "防雷接地电阻"]}
            resp_ok = await client.post(
                "/v1/releases/preview",
                headers=headers,
                json={"kb_id": kb_id, "release_code": "cand-ranking@2", "definition": ranking_only_def},
            )
            assert resp_ok.status_code == 200, resp_ok.text
            data_ok = resp_ok.json()["data"]
            assert data_ok["dry_run"] is True
            assert data_ok["valid"] is True
            assert data_ok["diagnostics"] == []
            assert data_ok["impact"]["recompute_scope"] == RECOMPUTE_SCOPE_REUSE_INDEX
            assert data_ok["impact"]["requires_new_generation"] is False
            assert data_ok["impact"]["target_generation"] == 1
            assert data_ok["impact"]["recompute_stages"] == []

            # 2. Port incompatibility error -> exact node_id pinpointed
            bad_port_def = copy.deepcopy(DEFAULT_RELEASE_DEFINITION)
            bad_port_def["retrieve_profiles"]["default"] = {
                "kind": "retrieve",
                "name": "bad-port",
                "version": 1,
                "input": "query/v1",
                "nodes": [
                    {"id": "plan", "op": "query.analyze@1.0.0", "from": "input"},
                    {"id": "bad_pack", "op": "evidence.pack@1.0.0", "from": "plan"},
                ],
                "output": "bad_pack",
            }
            resp_port = await client.post(
                "/v1/releases/preview",
                headers=headers,
                json={"kb_id": kb_id, "definition": bad_port_def},
            )
            assert resp_port.status_code == 200
            data_port = resp_port.json()["data"]
            assert data_port["valid"] is False
            assert any(d["code"] == "PORT_INCOMPATIBLE" and d["node_id"] == "bad_pack" for d in data_port["diagnostics"])

            # 3. Embedding dimension mismatch -> exact node_id pinpointed
            bad_dim_def = copy.deepcopy(DEFAULT_RELEASE_DEFINITION)
            bad_dim_def["index_contract"]["embedding"]["dimensions"] = 1024
            hybrid_copy = copy.deepcopy(DEFAULT_HYBRID_RETRIEVE_PIPELINE)
            for node in hybrid_copy["nodes"]:
                if node["id"] == "semantic":
                    node["with"]["dimensions"] = 768
            bad_dim_def["retrieve_profiles"]["default"] = hybrid_copy
            resp_dim = await client.post(
                "/v1/releases/preview",
                headers=headers,
                json={"kb_id": kb_id, "definition": bad_dim_def},
            )
            assert resp_dim.status_code == 200
            data_dim = resp_dim.json()["data"]
            assert data_dim["valid"] is False
            assert any(d["code"] == "EMBEDDING_DIM_MISMATCH" and d["node_id"] == "semantic" for d in data_dim["diagnostics"])

            # 4. Missing reference -> MISSING_REFERENCE diagnostic
            missing_ref_def = copy.deepcopy(DEFAULT_RELEASE_DEFINITION)
            missing_ref_def["retrieve_profiles"]["default"] = "nonexistent-template@99"
            resp_ref = await client.post(
                "/v1/releases/preview",
                headers=headers,
                json={"kb_id": kb_id, "definition": missing_ref_def},
            )
            assert resp_ref.status_code == 200
            data_ref = resp_ref.json()["data"]
            assert data_ref["valid"] is False
            assert any(d["code"] == "MISSING_REFERENCE" for d in data_ref["diagnostics"])

        # PR09-AC02: Verify all 4 rebuild tiers
        async with session_factory() as db:
            # Embedding change -> REBUILD_FROM_CHUNKS
            embed_def = copy.deepcopy(DEFAULT_RELEASE_DEFINITION)
            embed_def["index_contract"]["embedding"]["model"] = "bge-m3-v2"
            res_embed = await validate_and_preview_release(db, tenant_id=tenant_id, kb_id=kb_id, candidate_definition=embed_def)
            assert res_embed["valid"] is True
            assert res_embed["impact"]["recompute_scope"] == RECOMPUTE_SCOPE_REBUILD_FROM_CHUNKS
            assert res_embed["impact"]["requires_new_generation"] is True
            assert res_embed["impact"]["target_generation"] == 2
            assert res_embed["impact"]["recompute_stages"] == ["embedding", "index"]

            # Analyzer/mapping change -> REBUILD_FROM_INDEX_INPUT
            analyzer_def = copy.deepcopy(DEFAULT_RELEASE_DEFINITION)
            analyzer_def["index_contract"]["analyzer"] = "zh_v2"
            res_analyzer = await validate_and_preview_release(db, tenant_id=tenant_id, kb_id=kb_id, candidate_definition=analyzer_def)
            assert res_analyzer["valid"] is True
            assert res_analyzer["impact"]["recompute_scope"] == RECOMPUTE_SCOPE_REBUILD_FROM_INDEX_INPUT
            assert res_analyzer["impact"]["requires_new_generation"] is True
            assert res_analyzer["impact"]["recompute_stages"] == ["index_input", "index"]

            # Chunking change -> REBUILD_FROM_DOM
            chunk_def = copy.deepcopy(DEFAULT_RELEASE_DEFINITION)
            pdf_chunk_mod = copy.deepcopy(DEFAULT_PDF_INGEST_PIPELINE)
            for node in pdf_chunk_mod["nodes"]:
                if node["id"] == "chunks":
                    node["with"]["target_tokens"] = 512
            chunk_def["ingest_routes"]["application/pdf"] = pdf_chunk_mod
            res_chunk = await validate_and_preview_release(db, tenant_id=tenant_id, kb_id=kb_id, candidate_definition=chunk_def)
            assert res_chunk["valid"] is True
            assert res_chunk["impact"]["recompute_scope"] == RECOMPUTE_SCOPE_REBUILD_FROM_DOM
            assert res_chunk["impact"]["requires_new_generation"] is True
            assert res_chunk["impact"]["recompute_stages"] == ["chunk", "index_input", "embedding", "index"]

            # Decoder/OCR change -> REBUILD_FROM_RAW (pinpointing affected_routes)
            decode_def = copy.deepcopy(DEFAULT_RELEASE_DEFINITION)
            pdf_decode_mod = copy.deepcopy(DEFAULT_PDF_INGEST_PIPELINE)
            for node in pdf_decode_mod["nodes"]:
                if node["id"] == "resolved":
                    node["with"]["window_pages"] = 16
            decode_def["ingest_routes"]["application/pdf"] = pdf_decode_mod
            res_decode = await validate_and_preview_release(db, tenant_id=tenant_id, kb_id=kb_id, candidate_definition=decode_def)
            assert res_decode["valid"] is True
            assert res_decode["impact"]["recompute_scope"] == RECOMPUTE_SCOPE_REBUILD_FROM_RAW
            assert res_decode["impact"]["requires_new_generation"] is True
            assert res_decode["impact"]["affected_routes"] == ["application/pdf"]
            assert res_decode["impact"]["recompute_stages"] == ["decode", "dom", "chunk", "index_input", "embedding", "index"]

            # Strictly ZERO mutation verified
            binding_after = (await db.execute(select(KbBinding).where(KbBinding.tenant_id == tenant_id, KbBinding.kb_id == kb_id))).scalar_one()
            release_count_after = int(
                (await db.execute(select(func.count()).select_from(KbRelease).where(KbRelease.tenant_id == tenant_id, KbRelease.kb_id == kb_id))).scalar_one(),
            )
            assert (binding_after.active_release_code, int(binding_after.active_generation), int(binding_after.revision)) == before_snapshot
            assert release_count_after == release_count_before
            assert await vector_store.count_points(target_g1) == points_before


def test_pr09_ac01_and_ac02_preview_diagnostics_impact_and_zero_mutation() -> None:
    """PR09-AC01 & PR09-AC02: 预览有效方案、端口错误、维度不匹配、缺失引用与五层依赖摘要影响分析（严格零变更）。"""
    asyncio.run(_run_pr09_ac01_and_ac02())


async def _run_pr09_ac03() -> None:
    """PR09-AC03: 双模板(lexical-fast / enterprise-hybrid RRF & DBSF)回放、语义不可用词法回退、精排超时回退融合顺序与权限隔离。"""
    db_name = f"{PG_TEST_DB}_ac03"
    tenant_id = "t-pr09-ac03"
    kb_id = f"kb-pr09-ac03-{generate_uuid7()[:8]}"
    other_kb_id = f"kb-pr09-other-{generate_uuid7()[:8]}"

    target_g1 = _collection_target(tenant_id, kb_id, generation=1)
    async with _pr09_env(db_name, cleanup_collections=(target_g1.collection,)) as (session_factory, storage, vector_store, settings, app):
        async with session_factory() as db:
            await create_knowledge_base(db, tenant_id=tenant_id, name="PR09 AC03 KB", kb_id=kb_id)

        active_doc = await _upload_and_publish_markdown(
            app=app,
            session_factory=session_factory,
            storage=storage,
            vector_store=vector_store,
            settings=settings,
            tenant_id=tenant_id,
            kb_id=kb_id,
            title="接地设计规范 GB/T 50065-2011",
            markdown_text="# GB/T 50065-2011\n\n## 第4.2.1条\n有效接地系统保护接地电阻限值应满足 R <= 2000/I 且最大不超过 5 欧姆。",
            external_doc_id="ac03-active-doc",
        )
        abolished_doc = await _upload_and_publish_markdown(
            app=app,
            session_factory=session_factory,
            storage=storage,
            vector_store=vector_store,
            settings=settings,
            tenant_id=tenant_id,
            kb_id=kb_id,
            title="废止接地旧规程",
            markdown_text="# 旧规程\n\n## 第4.2.1条\nABOLISHED_AC03_MARKER 有效接地系统保护接地电阻限值旧版条款。",
            external_doc_id="ac03-abolished-doc",
        )
        async with session_factory() as db:
            await apply_lifecycle_transition(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=abolished_doc["doc_uid"],
                target_status=DocumentLifecycleStatus.ABOLISHED,
                auto_commit=True,
            )

        # 1. Replay lexical-fast & enterprise-hybrid (DBSF) on real Qdrant
        async with session_factory() as db:
            lex_res = await execute_retrieval(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                query="GB/T 50065-2011 第4.2.1条 保护接地电阻限值",
                profile="lexical-fast",
                top_k=5,
                authorized_kb_ids=frozenset({kb_id}),
                debug_trace=True,
                vector_store=vector_store,
                model_gateway=DeterministicEmbeddingGateway(),
                settings=settings,
            )
            assert lex_res["evidences"], "lexical-fast must hit active doc"
            assert lex_res["_meta"]["retrieval_backend"] == "qdrant"
            assert all(ev["doc_uid"] == active_doc["doc_uid"] for ev in lex_res["evidences"])
            assert lex_res["_meta"]["stage_latencies_ms"]

            hyb_res = await execute_retrieval(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                query="GB/T 50065-2011 第4.2.1条 保护接地电阻限值",
                profile="enterprise-hybrid",
                top_k=5,
                authorized_kb_ids=frozenset({kb_id}),
                debug_trace=True,
                vector_store=vector_store,
                model_gateway=DeterministicEmbeddingGateway(),
                settings=settings,
            )
            assert hyb_res["evidences"], "enterprise-hybrid must hit active doc"
            assert hyb_res["_meta"]["retrieval_backend"] == "qdrant"
            assert all(ev["doc_uid"] == active_doc["doc_uid"] for ev in hyb_res["evidences"])
            assert hyb_res["trace"]["fusion_metrics"]

            # 2. Disable semantic/embedding service -> cleanly degrade to Qdrant sparse recall
            async def _failing_transport(request: httpx.Request) -> httpx.Response:
                if request.url.path.endswith("/embeddings"):
                    return httpx.Response(503, json={"error": "embedding_down"})
                return httpx.Response(200, json={"results": []})

            async with httpx.AsyncClient(transport=httpx.MockTransport(_failing_transport), base_url="http://mock-model") as mock_http:
                down_embed_gw = ModelGatewayClient(base_url="http://mock-model", client=mock_http)
                sem_deg_res = await execute_retrieval(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    query="保护接地电阻限值 2000/I",
                    profile="enterprise-hybrid",
                    top_k=5,
                    authorized_kb_ids=frozenset({kb_id}),
                    debug_trace=True,
                    vector_store=vector_store,
                    model_gateway=down_embed_gw,
                    settings=settings,
                )
            assert sem_deg_res["evidences"], "must fall back to sparse lexical recall when embedding is unavailable"
            assert sem_deg_res["_meta"]["retrieval_backend"] == "qdrant"
            assert all(ev["doc_uid"] == active_doc["doc_uid"] for ev in sem_deg_res["evidences"])
            assert sem_deg_res["_meta"]["degraded"] is True
            assert any("embedding" in r or "semantic" in r for r in sem_deg_res["_meta"]["degradation_reasons"])
            assert sem_deg_res["_meta"]["stage_latencies_ms"]

            # 3. Inject reranker timeout -> fall back to fusion order with explicit degradation reason
            async def _timeout_rerank_transport(request: httpx.Request) -> httpx.Response:
                if request.url.path.endswith("/rerank"):
                    await asyncio.sleep(0.8)
                    return httpx.Response(200, json={"results": []})
                return httpx.Response(200, json={"data": [{"index": 0, "embedding": [0.01] * 1024}]})

            settings_with_reranker = _make_settings(db_name=db_name, model_gateway_url="http://mock-model")
            async with httpx.AsyncClient(transport=httpx.MockTransport(_timeout_rerank_transport), base_url="http://mock-model") as mock_http:
                slow_rerank_gw = ModelGatewayClient(base_url="http://mock-model", client=mock_http, read_timeout_seconds=1.5)
                rerank_deg_res = await execute_retrieval(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    query="保护接地电阻限值 2000/I",
                    profile="enterprise-hybrid",
                    top_k=5,
                    authorized_kb_ids=frozenset({kb_id}),
                    debug_trace=True,
                    vector_store=vector_store,
                    model_gateway=slow_rerank_gw,
                    settings=settings_with_reranker,
                )
            assert rerank_deg_res["evidences"], "must preserve fusion order when reranker times out"
            assert rerank_deg_res["_meta"]["retrieval_backend"] == "qdrant"
            assert all(ev["doc_uid"] == active_doc["doc_uid"] for ev in rerank_deg_res["evidences"])
            assert rerank_deg_res["_meta"]["degraded"] is True
            assert any("rerank" in r.lower() or "timeout" in r.lower() for r in rerank_deg_res["_meta"]["degradation_reasons"])

            # 4. Unauthorized KB must still be rejected with 403 even in degraded mode
            with pytest.raises(CustomException) as exc_info:
                await execute_retrieval(
                    db,
                    tenant_id=tenant_id,
                    kb_id=other_kb_id,
                    query="保护接地电阻限值",
                    profile="lexical-fast",
                    authorized_kb_ids=frozenset({kb_id}),
                    vector_store=vector_store,
                    settings=settings,
                )
            assert exc_info.value.status_code == 403


def test_pr09_ac03_dual_templates_fusion_and_degradation() -> None:
    """PR09-AC03: 双模板(lexical-fast / enterprise-hybrid RRF & DBSF)回放、语义不可用词法回退、精排超时回退融合顺序与权限隔离。"""
    asyncio.run(_run_pr09_ac03())


async def _run_pr09_ac04_ac05_ac06_ac08() -> None:
    """PR09-AC04/05/06/08 & PR07-DOM-004: 双代际回填追平、并发 CAS 切换、拒绝缺块/未追平、安全回滚与旧 revision 重放拦截。"""
    db_name = f"{PG_TEST_DB}_ac04_08"
    tenant_id = "t-pr09-gen"
    kb_id = f"kb-pr09-gen-{generate_uuid7()[:8]}"
    target_g1 = _collection_target(tenant_id, kb_id, generation=1)
    target_g2 = _collection_target(tenant_id, kb_id, generation=2, model="embed-v2")
    target_g3 = _collection_target(tenant_id, kb_id, generation=3, model="embed-v2")

    async with _pr09_env(
        db_name,
        cleanup_collections=(target_g1.collection, target_g2.collection, target_g3.collection),
    ) as (session_factory, storage, vector_store, settings, app):
        async with session_factory() as db:
            await create_knowledge_base(db, tenant_id=tenant_id, name="PR09 Gen KB", kb_id=kb_id)

        # Seed Gen 1 docs: Doc A (v1) & Doc B (v1)
        doc_a_v1 = await _upload_and_publish_markdown(
            app=app,
            session_factory=session_factory,
            storage=storage,
            vector_store=vector_store,
            settings=settings,
            tenant_id=tenant_id,
            kb_id=kb_id,
            title="核心设备规程 A",
            markdown_text="# 核心设备规程 A\n\n## 第1条\nDOC_A_V1_OLD_CONTENT 变压器初始版本。",
            external_doc_id="gen-doc-a",
        )
        doc_b = await _upload_and_publish_markdown(
            app=app,
            session_factory=session_factory,
            storage=storage,
            vector_store=vector_store,
            settings=settings,
            tenant_id=tenant_id,
            kb_id=kb_id,
            title="待删规程 B",
            markdown_text="# 待删规程 B\n\n## 第1条\nDOC_B_DELETED_MARKER 将在回填期间被删除。",
            external_doc_id="gen-doc-b",
        )

        # Register new release rel-gen2@2 and start backfill (gen 1 -> gen 2)
        gen2_def = copy.deepcopy(DEFAULT_RELEASE_DEFINITION)
        gen2_def["index_contract"]["embedding"]["model"] = "embed-v2"
        async with session_factory() as db:
            await register_immutable_release(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                release_code="rel-gen2@2",
                release_version=2,
                compiled_digest="digest-rel-gen2",
                definition_json=gen2_def,
                index_contract_json=gen2_def["index_contract"],
                creator="admin",
                auto_commit=True,
            )
            binding0 = (await db.execute(select(KbBinding).where(KbBinding.tenant_id == tenant_id, KbBinding.kb_id == kb_id))).scalar_one()
            initial_release_code = binding0.active_release_code
            headers = {"X-Tenant-ID": tenant_id, "X-KB-ID": kb_id, "X-Authorized-KB-IDs": kb_id, "X-Principal-Role": "admin"}
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://testserver", headers=headers) as client:
                response = await client.post("/v1/releases/backfill", json={"target_release_code": "rel-gen2@2", "expected_revision": int(binding0.revision)})
                assert response.status_code == 200, response.text
                bf = response.json()["data"]
                status = await client.get("/v1/releases/backfill")
                assert status.json()["data"]["watermark"]["status"] == "queued"
                assert (await client.get("/v1/releases/backfill", params={"kb_id": "outside"})).status_code == 403
                assert (await client.get("/v1/releases/backfill", headers={"X-Principal-Role": "reader"})).status_code == 403
            await db.commit()
            assert bf["backfill_generation"] == 2
            assert bf["active_generation"] == 1
            rev_after_bf = int(bf["revision"])

        async def _reserve_and_backfill(db: Any, **kwargs: Any) -> Any:
            reserved, _, _ = await reserve_backfill_dispatch_slot(db)
            if reserved is None:
                return None
            bid, tok = reserved
            return await run_backfill_batch(db, binding_id=bid, dispatch_token=tok, **kwargs)

        # 第一页只写入 A，模拟认领第二页时进程退出。新会话必须等待过期并从游标继续。
        async with session_factory() as db:
            first = await _reserve_and_backfill(db, model_gateway=DeterministicEmbeddingGateway(), storage=storage, vector_store=vector_store, batch_size=1)
            assert first is not None
            assert first.synced_doc_uids == (doc_a_v1["doc_uid"],)
            task = (await db.execute(select(KbBinding).where(KbBinding.kb_id == kb_id))).scalar_one()
            progress = dict(task.backfill_watermark_json or {})
            assert progress["cursor"] == doc_a_v1["doc_uid"]
            assert progress["status"] == "queued"
            task.backfill_watermark_json = {**progress, "status": "running", "lease_until": 4102444800, "claim": "lost"}
            await db.commit()
        async with session_factory() as db:
            assert await _reserve_and_backfill(db, model_gateway=DeterministicEmbeddingGateway(), storage=storage, vector_store=vector_store) is None
            task = (await db.execute(select(KbBinding).where(KbBinding.kb_id == kb_id))).scalar_one()
            task.backfill_watermark_json = {**task.backfill_watermark_json, "lease_until": 0}
            await db.commit()

        # During backfill: create Doc C, replace Doc A v1 -> v2, delete Doc B, create & abolish Doc D, insert stale gen-1 queued run
        doc_c = await _upload_and_publish_markdown(
            app=app,
            session_factory=session_factory,
            storage=storage,
            vector_store=vector_store,
            settings=settings,
            tenant_id=tenant_id,
            kb_id=kb_id,
            title="回填期新增规程 C",
            markdown_text="# 规程 C\n\n## 第2条\nDOC_C_DURING_BACKFILL 回填期新增文档。",
            external_doc_id="gen-doc-c",
        )
        await _upload_and_publish_markdown(
            app=app,
            session_factory=session_factory,
            storage=storage,
            vector_store=vector_store,
            settings=settings,
            tenant_id=tenant_id,
            kb_id=kb_id,
            title="核心设备规程 A v2",
            markdown_text="# 核心设备规程 A v2\n\n## 第1条\nDOC_A_V2_NEW_CONTENT 变压器换版后新内容。",
            external_doc_id="gen-doc-a",
        )
        doc_d = await _upload_and_publish_markdown(
            app=app,
            session_factory=session_factory,
            storage=storage,
            vector_store=vector_store,
            settings=settings,
            tenant_id=tenant_id,
            kb_id=kb_id,
            title="回填期废止规程 D",
            markdown_text="# 规程 D\n\n## 第1条\nDOC_D_ABOLISHED_MARKER 回填期被废止文档。",
            external_doc_id="gen-doc-d",
        )

        stale_run_uid = generate_uuid7()
        async with session_factory() as db:
            await apply_lifecycle_transition(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_b["doc_uid"],
                target_status=DocumentLifecycleStatus.DELETED,
                auto_commit=False,
            )
            await apply_lifecycle_transition(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_d["doc_uid"],
                target_status=DocumentLifecycleStatus.ABOLISHED,
                auto_commit=False,
            )
            db.add(
                KbIngestRun(
                    run_uid=stale_run_uid,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=doc_c["doc_uid"],
                    doc_version=1,
                    generation=1,
                    release_code=initial_release_code,
                    plan_digest="stale-plan-digest",
                    run_epoch=0,
                    run_status=IngestRunStatus.QUEUED.value,
                    current_stage="queued",
                    revision=1,
                ),
            )
            await db.commit()

        # PR09-AC05: Cutover BEFORE catch-up must be REJECTED (40913)
        async with session_factory() as db:
            with pytest.raises(CustomException) as exc_uncaught:
                await switch_binding_generation(
                    db,
                    vector_store=vector_store,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    target_release_code="rel-gen2@2",
                    target_generation=2,
                    expected_revision=rev_after_bf,
                )
            assert exc_uncaught.value.status_code == 409
            assert exc_uncaught.value.custom_code == 40913

        # PR09-AC04: Catch up watermark to generation 2
        async with session_factory() as db:
            resumed = await _reserve_and_backfill(db, model_gateway=DeterministicEmbeddingGateway(), storage=storage, vector_store=vector_store)
            assert resumed is not None
            assert not resumed.manifest_parity
            assert doc_c["doc_uid"] in resumed.synced_doc_uids
            assert doc_a_v1["doc_uid"] not in resumed.synced_doc_uids
        async with session_factory() as db:
            catch_up = await _reserve_and_backfill(db, model_gateway=DeterministicEmbeddingGateway(), storage=storage, vector_store=vector_store)
            assert catch_up is not None
            assert catch_up.manifest_parity
            assert doc_a_v1["doc_uid"] in catch_up.synced_doc_uids
            assert doc_c["doc_uid"] not in catch_up.synced_doc_uids
            assert await _reserve_and_backfill(db, model_gateway=DeterministicEmbeddingGateway(), storage=storage, vector_store=vector_store) is None
            assert any(old_id == stale_run_uid for old_id, _ in catch_up.rescheduled_runs)

            # Verify stale gen-1 run was superseded and new run targets gen 2 (complete it so cutover backlog is clear)
            stale_row = (await db.execute(select(KbIngestRun).where(KbIngestRun.run_uid == stale_run_uid))).scalar_one()
            assert stale_row.run_status == IngestRunStatus.SUPERSEDED.value
            new_run_uid = stale_row.superseded_by_run_uid
            assert new_run_uid is not None
            new_run = (await db.execute(select(KbIngestRun).where(KbIngestRun.run_uid == new_run_uid))).scalar_one()
            assert int(new_run.generation) == 2
            new_run.run_status = IngestRunStatus.SUCCEEDED.value
            await db.commit()

            # Zero resurrection check in gen 2 pointers & Qdrant
            gen2_ptrs = {
                str(p.doc_uid): int(p.active_doc_version)
                for p in (
                    await db.execute(
                        select(KbActivePointer).where(
                            KbActivePointer.tenant_id == tenant_id,
                            KbActivePointer.kb_id == kb_id,
                            KbActivePointer.generation == 2,
                        ),
                    )
                )
                .scalars()
                .all()
            }
            assert gen2_ptrs == {doc_a_v1["doc_uid"]: 2, doc_c["doc_uid"]: 1}
            assert doc_b["doc_uid"] not in gen2_ptrs
            assert doc_d["doc_uid"] not in gen2_ptrs

        # PR07-DOM-004: Rebuild generation 2 with preserve_other_generations=True MUST NOT wipe generation 1!
        gen1_count_before = await vector_store.count_points(target_g1)
        assert gen1_count_before > 0
        async with session_factory() as db:
            rebuild_summary = await rebuild_index_from_published_manifests(
                db,
                model_gateway=DeterministicEmbeddingGateway(),
                tenant_id=tenant_id,
                kb_id=kb_id,
                generation=2,
                storage=storage,
                vector_store=vector_store,
                preserve_other_generations=True,
            )
            assert rebuild_summary.documents_rebuilt == 2
        gen1_count_after = await vector_store.count_points(target_g1)
        assert gen1_count_after == gen1_count_before, "PR07-DOM-004 regression: rebuilding gen 2 wiped gen 1!"

        # PR09-AC05: Simulate missing chunks in gen 2 -> cutover MUST be rejected (40913)
        await vector_store.prune_page(target_g2, doc_uids=[doc_c["doc_uid"]], retained_build_uids=[])
        async with session_factory() as db:
            with pytest.raises(CustomException) as exc_missing_chunks:
                await switch_binding_generation(
                    db,
                    vector_store=vector_store,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    target_release_code="rel-gen2@2",
                    target_generation=2,
                    expected_revision=rev_after_bf,
                )
            assert exc_missing_chunks.value.status_code == 409
            assert exc_missing_chunks.value.custom_code == 40913

            # Restore gen 2 chunk parity via catch-up
            resume = await start_generation_backfill(
                db, tenant_id=tenant_id, kb_id=kb_id, target_generation=2, target_release_code="rel-gen2@2", expected_revision=rev_after_bf
            )
            rev_after_bf = int(resume["revision"])
            await _reserve_and_backfill(db, model_gateway=DeterministicEmbeddingGateway(), storage=storage, vector_store=vector_store)

        # PR09-AC05: Concurrent CAS cutover with asyncio.Barrier(2) on same expected_revision
        barrier = asyncio.Barrier(2)

        async def _compete_switch(worker_label: str) -> tuple[str, int, int | None]:
            async with session_factory() as db:
                await barrier.wait()
                try:
                    await switch_binding_generation(
                        db,
                        vector_store=vector_store,
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        target_release_code="rel-gen2@2",
                        target_generation=2,
                        expected_revision=rev_after_bf,
                        actor=worker_label,
                    )
                    return ("ok", 200, None)
                except CustomException as exc:
                    return ("conflict", exc.status_code, exc.custom_code)

        outcomes = await asyncio.gather(_compete_switch("admin-1"), _compete_switch("admin-2"))
        assert sorted(outcomes) == [("conflict", 409, 40911), ("ok", 200, None)], f"Expected 1 ok + 1 conflict, got {outcomes}"

        # PR09-AC08: Stale revision replay after switch MUST be rejected (40911)
        async with session_factory() as db:
            with pytest.raises(CustomException) as exc_stale:
                await switch_binding_generation(
                    db,
                    vector_store=vector_store,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    target_release_code=initial_release_code,
                    target_generation=1,
                    expected_revision=rev_after_bf,
                )
            assert exc_stale.value.status_code == 409
            assert exc_stale.value.custom_code == 40911

            binding_gen2 = (await db.execute(select(KbBinding).where(KbBinding.tenant_id == tenant_id, KbBinding.kb_id == kb_id))).scalar_one()
            assert int(binding_gen2.active_generation) == 2
            assert binding_gen2.active_release_code == "rel-gen2@2"
            rev_gen2 = int(binding_gen2.revision)

            audits = list(
                (
                    await db.execute(
                        select(KbAuditLog).where(
                            KbAuditLog.tenant_id == tenant_id,
                            KbAuditLog.kb_id == kb_id,
                            KbAuditLog.command == "switch_binding_generation",
                        ),
                    )
                )
                .scalars()
                .all(),
            )
            assert len(audits) == 1

        # PR09-AC06: Post-cutover mutations (add Doc E in gen 2, abolish Doc C) -> reject premature rollback -> catch up gen 1 -> rollback succeeds!
        doc_e = await _upload_and_publish_markdown(
            app=app,
            session_factory=session_factory,
            storage=storage,
            vector_store=vector_store,
            settings=settings,
            tenant_id=tenant_id,
            kb_id=kb_id,
            title="切流后新增规程 E",
            markdown_text="# 规程 E\n\n## 第3条\nDOC_E_POST_CUTOVER_MARKER 切流后新增文档必须回滚可见。",
            external_doc_id="gen-doc-e",
        )
        async with session_factory() as db:
            await apply_lifecycle_transition(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_c["doc_uid"],
                target_status=DocumentLifecycleStatus.ABOLISHED,
                auto_commit=True,
            )

            # Premature rollback to gen 1 MUST be rejected (40914)
            with pytest.raises(CustomException) as exc_premature:
                await rollback_binding_generation(
                    db,
                    vector_store=vector_store,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    target_release_code=initial_release_code,
                    target_generation=1,
                    expected_revision=rev_gen2,
                    actor="admin",
                )
            assert exc_premature.value.status_code == 409
            assert exc_premature.value.custom_code == 40914

            # Catch up gen 1 so Doc E is present and Doc C is removed
            resume = await start_generation_backfill(
                db, tenant_id=tenant_id, kb_id=kb_id, target_generation=1, target_release_code=initial_release_code, expected_revision=rev_gen2
            )
            rev_gen2 = int(resume["revision"])
            await _reserve_and_backfill(db, model_gateway=DeterministicEmbeddingGateway(), storage=storage, vector_store=vector_store)

            # Now rollback to gen 1 succeeds cleanly
            rb = await rollback_binding_generation(
                db,
                vector_store=vector_store,
                tenant_id=tenant_id,
                kb_id=kb_id,
                target_release_code=initial_release_code,
                target_generation=1,
                expected_revision=rev_gen2,
                actor="admin",
            )
            assert rb["active_generation"] == 1
            assert rb["active_release_code"] == initial_release_code

            # Verify live retrieval on rolled-back gen 1: Doc E searchable, abolished Doc C invisible!
            res_e = await execute_retrieval(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                query="DOC_E_POST_CUTOVER_MARKER",
                profile="lexical-fast",
                top_k=5,
                authorized_kb_ids=frozenset({kb_id}),
                vector_store=vector_store,
                settings=settings,
            )
            assert res_e["_meta"]["active_generation"] == 1
            assert res_e["_meta"]["retrieval_backend"] == "qdrant"
            assert any(ev["doc_uid"] == doc_e["doc_uid"] for ev in res_e["evidences"])

            res_c = await execute_retrieval(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                query="DOC_C_DURING_BACKFILL",
                profile="lexical-fast",
                top_k=5,
                authorized_kb_ids=frozenset({kb_id}),
                vector_store=vector_store,
                settings=settings,
            )
            assert res_c["_meta"]["retrieval_backend"] == "qdrant"
            assert all(ev["doc_uid"] != doc_c["doc_uid"] for ev in res_c["evidences"])

            # PR09-DOM-002: Post-rollback backfill MUST allocate monotonic generation 3 (never colliding with gen 2)
            bf_post_rb = await start_generation_backfill(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                target_release_code="rel-gen2@2",
                expected_revision=int(rb["revision"]),
                actor="admin",
            )
            assert bf_post_rb["backfill_generation"] == 3


def test_pr09_ac04_ac05_ac06_ac08_dual_generation_lifecycle_and_pr07_dom_004() -> None:
    """PR09-AC04/05/06/08 & PR07-DOM-004: 双代际回填追平、并发 CAS 切换、拒绝缺块/未追平、安全回滚与旧 revision 重放拦截。"""
    asyncio.run(_run_pr09_ac04_ac05_ac06_ac08())


async def _run_pr09_ac07() -> None:
    """PR09-AC07: 在真实 PG + RustFS + Qdrant 上回放冻结中英文标注语料，输出 Recall@20/nDCG@10/出处/精确条款首位/P95/P99。"""
    db_name = f"{PG_TEST_DB}_ac07"
    tenant_id = "t-pr09-eval"
    kb_id = f"kb-pr09-eval-{generate_uuid7()[:8]}"
    target_g1 = _collection_target(tenant_id, kb_id, generation=1)

    async with _pr09_env(db_name, cleanup_collections=(target_g1.collection,)) as (session_factory, storage, vector_store, settings, app):
        async with session_factory() as db:
            await create_knowledge_base(db, tenant_id=tenant_id, name="PR09 Eval KB", kb_id=kb_id)

        doc_uid_to_key: dict[str, str] = {}
        for corpus_doc in FROZEN_EVAL_CORPUS:
            uploaded = await _upload_and_publish_markdown(
                app=app,
                session_factory=session_factory,
                storage=storage,
                vector_store=vector_store,
                settings=settings,
                tenant_id=tenant_id,
                kb_id=kb_id,
                title=corpus_doc.title,
                markdown_text=corpus_doc.content,
                external_doc_id=corpus_doc.doc_key,
                tags=list(corpus_doc.tags),
            )
            doc_uid_to_key[uploaded["doc_uid"]] = corpus_doc.doc_key

        configs = (
            EvalOperatorConfig(config_id="lexical-fast", profile="lexical-fast", description="Sparse + Anchor + RRF"),
            EvalOperatorConfig(config_id="enterprise-hybrid", profile="enterprise-hybrid", description="Sparse + Dense + DBSF + Rerank + DPP"),
        )
        eval_embed = DeterministicEmbeddingGateway()
        async with session_factory() as db:
            report1 = await run_retrieval_evaluation(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid_to_key=doc_uid_to_key,
                configs=configs,
                queries=FROZEN_EVAL_QUERIES,
                corpus=FROZEN_EVAL_CORPUS,
                authorized_kb_ids=frozenset({kb_id}),
                vector_store=vector_store,
                model_gateway=eval_embed,
                settings=settings,
            )
            report2 = await run_retrieval_evaluation(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid_to_key=doc_uid_to_key,
                configs=configs,
                queries=FROZEN_EVAL_QUERIES,
                corpus=FROZEN_EVAL_CORPUS,
                authorized_kb_ids=frozenset({kb_id}),
                vector_store=vector_store,
                model_gateway=eval_embed,
                settings=settings,
            )

        assert report1["input_digest"] == report2["input_digest"]
        assert len(report1["configs"]) == 2
        for cfg_report in report1["configs"]:
            assert cfg_report["query_count"] == len(FROZEN_EVAL_QUERIES)
            assert cfg_report["recall_at_20"] >= 0.75, f"Low Recall@20 for {cfg_report['config_id']}: {cfg_report}"
            assert cfg_report["ndcg_at_10"] >= 0.75, f"Low nDCG@10 for {cfg_report['config_id']}: {cfg_report}"
            assert cfg_report["citation_hit_rate"] >= 0.75
            assert cfg_report["exact_clause_top1_hit_rate"] >= 0.75
            assert cfg_report["p95_latency_ms"] >= 0.0
            assert cfg_report["p99_latency_ms"] >= cfg_report["p95_latency_ms"]
            assert len(cfg_report["per_query_diagnostics"]) == len(FROZEN_EVAL_QUERIES)
            assert all(q["retrieval_backend"] == "qdrant" for q in cfg_report["per_query_diagnostics"])


def test_pr09_ac07_reproducible_retrieval_evaluation_harness() -> None:
    """PR09-AC07: 在真实 PG + RustFS + Qdrant 上回放冻结中英文标注语料，输出 Recall@20/nDCG@10/出处/精确条款首位/P95/P99。"""
    asyncio.run(_run_pr09_ac07())
