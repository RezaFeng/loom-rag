# -*- coding: utf-8 -*-
"""PR21/PR23 Qdrant 单引擎混合检索、零正文契约、双代际回填切流与缺失点门禁集成验收。"""

from __future__ import annotations

import asyncio
import contextlib
import copy
import os
from pathlib import Path
from typing import Any

import httpx
import pytest
from qdrant_client import AsyncQdrantClient, models
from sqlalchemy import select

from app.core.config import BaseConfig, get_config
from app.core.custom_exception import CustomException, QoSDeferred
from app.db import session as db_session
from app.integrations.qdrant import DENSE_VECTOR_NAME, SPARSE_VECTOR_NAME
from app.integrations.storage import RustFSClient
from app.integrations.vector_store import (
    PG_EVIDENCE_TARGET_NAME,
    freeze_vector_contract,
    resolve_vector_target,
)
from app.models.document import KbDocBuild
from app.models.release import KbRelease
from app.pipelines.templates import DEFAULT_RELEASE_DEFINITION
from app.services.catalog.service import create_knowledge_base
from app.services.evidence.search import execute_retrieval
from app.services.publication.indexer import build_chunk_doc_id
from app.services.releases import run_backfill_batch
from app.services.releases.backfill_lease import reserve_backfill_dispatch_slot
from app.utils.sparse_encoder import encode_document_sparse_terms
from app.utils.uuid_tools import generate_uuid7
from tests.fakes import DeterministicEmbeddingGateway, InMemoryHybridVectorStore
from tests.ingest_support import create_ingest_app
from tests.integration.test_pr09_retrieval_releases import _pr09_env, _upload_and_publish_markdown


def test_pr23_qdrant_single_engine_contract_and_evolution_in_memory(
    isolated_db: Path,
    fake_vector_store: InMemoryHybridVectorStore,
    fake_embedding: DeterministicEmbeddingGateway,
) -> None:
    """离线集成验证 PR23 单引擎 Qdrant 契约拒绝 opensearch、零正文载荷、丢点拦截、标签同步与双代际切换回滚。"""
    del isolated_db

    # 1. 校验 PR23 冻结向量契约：拒绝已退役 opensearch 与未知 provider (422 / 42214)
    base_embedding = {"model": "bge-m3", "dimensions": 1024, "metric": "cosine"}
    frozen = freeze_vector_contract({"vector_provider": "qdrant", "embedding": base_embedding})
    assert frozen["vector_provider"] == "qdrant"

    for retired_provider in ("opensearch", "unknown", ""):
        with pytest.raises(CustomException) as exc_info:
            freeze_vector_contract({"vector_provider": retired_provider, "embedding": base_embedding})
        assert exc_info.value.status_code == 422
        assert exc_info.value.custom_code == 42214

    async def _run() -> None:
        tenant = "pr23-inmem"
        kb = f"kb-{generate_uuid7()[:8]}"
        settings = BaseConfig(
            ENV="test",
            AUTH_MODE="dev_passthrough",
            KB_STRICT_INTEGRATION=False,
            REDIS_ENABLED=False,
            RUSTFS_ENABLED=False,
            QDRANT_ENABLED=False,
            VECTOR_DEFAULT_PROVIDER="qdrant",
        )
        storage = RustFSClient.from_settings(settings)
        app = create_ingest_app(settings, vector_store=fake_vector_store, model_gateway=fake_embedding)
        app.state.rustfs_client = storage
        app.state.vector_store = fake_vector_store
        app.state.model_gateway = fake_embedding

        async with db_session.AsyncSessionLocal() as db:
            await create_knowledge_base(db, tenant_id=tenant, kb_id=kb, name="PR23 单引擎验证库")
            release = (await db.scalars(select(KbRelease).where(KbRelease.kb_id == kb))).one()
            contract = dict(release.index_contract_json)
            assert contract["vector_provider"] == "qdrant"

        target_g1 = resolve_vector_target(contract, tenant_id=tenant, kb_id=kb, generation=1)
        assert target_g1.verified_targets == (f"qdrant:{target_g1.collection}", PG_EVIDENCE_TARGET_NAME)

        # 2. 经完整上传 + Worker 发布，验证双目标核验、零正文载荷、稠密+稀疏检索与快路径零模型调用
        doc = await _upload_and_publish_markdown(
            app=app,
            session_factory=db_session.AsyncSessionLocal,
            storage=storage,
            vector_store=fake_vector_store,
            settings=settings,
            tenant_id=tenant,
            kb_id=kb,
            title="继电保护规程",
            markdown_text="# 继电保护\n第七条 断路器动作时限为25ms，并校验母线差动保护。",
            external_doc_id="pr23-relay",
            tags=["org_domain:power"],
        )

        async with db_session.AsyncSessionLocal() as db:
            build = (await db.scalars(select(KbDocBuild).where(KbDocBuild.doc_uid == doc["doc_uid"]))).one()
            build_uid = build.build_uid
            assert tuple(build.manifest_json["index_verification"]["verified_targets"]) == target_g1.verified_targets

            hybrid_resp = await execute_retrieval(
                db,
                tenant_id=tenant,
                kb_id=kb,
                query="断路器动作时限",
                profile="default",
                top_k=3,
                authorized_kb_ids=frozenset({kb}),
                vector_store=fake_vector_store,
                model_gateway=fake_embedding,
                storage_client=storage,
                settings=settings,
            )
            assert hybrid_resp["evidences"][0]["doc_uid"] == doc["doc_uid"]
            assert hybrid_resp["_meta"]["retrieval_backend"] == "qdrant"
            assert hybrid_resp["_meta"]["citations"][0]["build_uid"] == build_uid

            offline_model = DeterministicEmbeddingGateway(fail_with=TimeoutError("lexical-only"))
            fast_resp = await execute_retrieval(
                db,
                tenant_id=tenant,
                kb_id=kb,
                query="断路器动作时限",
                profile="fast",
                top_k=3,
                authorized_kb_ids=frozenset({kb}),
                vector_store=fake_vector_store,
                model_gateway=offline_model,
                storage_client=storage,
                settings=settings,
            )
            assert fast_resp["evidences"][0]["doc_uid"] == doc["doc_uid"]
            assert offline_model.calls == []
            assert not fast_resp["_meta"]["degraded"]

        points = fake_vector_store.list_collection_points(target_g1.collection)
        assert points
        assert "chunk_text" not in points[0]["payload"]
        assert points[0]["dense_vector"]
        assert points[0]["sparse_vector"]

        hit_power = await fake_vector_store.search_hybrid(
            target_g1,
            dense_vector=points[0]["dense_vector"],
            sparse_vector=points[0]["sparse_vector"],
            limit=3,
            tag_filters=["power"],
        )
        assert hit_power.dense_hits
        assert hit_power.sparse_hits
        hit_unrelated = await fake_vector_store.search_hybrid(
            target_g1,
            dense_vector=points[0]["dense_vector"],
            sparse_vector=points[0]["sparse_vector"],
            limit=3,
            tag_filters=["unrelated"],
        )
        assert not hit_unrelated.dense_hits
        assert not hit_unrelated.sparse_hits
        hit_excluded = await fake_vector_store.search_hybrid(
            target_g1,
            dense_vector=points[0]["dense_vector"],
            sparse_vector=points[0]["sparse_vector"],
            limit=3,
            exclude_build_uids=[build_uid],
        )
        assert not hit_excluded.dense_hits
        assert not hit_excluded.sparse_hits

        # 3. 演进至 gen 2（Qdrant 新模型代际）：回填 -> 丢点阻断切流(409/40913) -> 重补 -> 改标签阻断 -> 重补 -> 切流 -> 回滚
        gen2_def = copy.deepcopy(DEFAULT_RELEASE_DEFINITION)
        gen2_def["index_contract"]["vector_provider"] = "qdrant"
        gen2_def["index_contract"]["embedding"]["model"] = "bge-m3-v2"
        target_g2 = resolve_vector_target(gen2_def["index_contract"], tenant_id=tenant, kb_id=kb, generation=2)

        headers = {"X-Tenant-ID": tenant, "X-KB-ID": kb, "X-Principal-Role": "admin", "X-Authorized-KB-IDs": kb}
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), headers=headers, base_url="http://testserver") as api:
            reg = await api.post(
                f"/v1/admin/kbs/{kb}/releases",
                json={"definition": gen2_def, "release_code": "qdrant-v2@2", "expected_revision": 1, "activate": False},
            )
            assert reg.status_code == 200, reg.text
            original_release = reg.json()["data"]["active_release_code"]

            async def _backfill(code: str, rev: int, generation: int | None = None) -> int:
                resp = await api.post(
                    "/v1/releases/backfill",
                    json={"target_release_code": code, "expected_revision": rev, "target_generation": generation},
                )
                assert resp.status_code == 200, resp.text
                async with db_session.AsyncSessionLocal() as db:
                    reserved, _, _ = await reserve_backfill_dispatch_slot(db)
                    assert reserved is not None
                    batch = await run_backfill_batch(
                        db,
                        storage=storage,
                        vector_store=fake_vector_store,
                        model_gateway=fake_embedding,
                        binding_id=reserved[0],
                        dispatch_token=reserved[1],
                    )
                    assert batch is not None
                    assert batch.manifest_parity
                progress = (await api.get("/v1/releases/backfill")).json()["data"]
                assert progress["watermark"]["status"] == "ready"
                return int(progress["revision"])

            rev = await _backfill("qdrant-v2@2", 1)
            g2_points = fake_vector_store.list_collection_points(target_g2.collection)
            assert g2_points
            assert fake_vector_store.delete_single_point_for_test(target_g2.collection, g2_points[0]["point_id"])

            switch_payload: dict[str, Any] = {"target_release_code": "qdrant-v2@2", "target_generation": 2, "expected_revision": rev}
            denied = await api.post("/v1/releases/switch", json=switch_payload)
            assert denied.status_code == 409, denied.text
            assert denied.json()["code"] == 40913

            switch_payload["expected_revision"] = await _backfill("qdrant-v2@2", rev, 2)
            patched = await api.patch(f"/v1/documents/{doc['doc_uid']}/metadata", json={"tags": ["org_domain:grid"]})
            assert patched.status_code == 200, patched.text

            stale = await api.post("/v1/releases/switch", json=switch_payload)
            assert stale.status_code == 409, stale.text
            assert stale.json()["code"] == 40913

            switch_payload["expected_revision"] = await _backfill("qdrant-v2@2", switch_payload["expected_revision"], 2)
            synced_points = fake_vector_store.list_collection_points(target_g2.collection)
            assert synced_points
            assert all("grid" in pt["payload"]["tags"] for pt in synced_points)

            switched = await api.post("/v1/releases/switch", json=switch_payload)
            assert switched.status_code == 200, switched.text
            assert switched.json()["data"]["active_generation"] == 2

            rollback_rev = await _backfill(original_release, int(switched.json()["data"]["revision"]), 1)
            rolled = await api.post(
                "/v1/releases/rollback",
                json={"target_release_code": original_release, "target_generation": 1, "expected_revision": rollback_rev},
            )
            assert rolled.status_code == 200, rolled.text
            assert rolled.json()["data"]["active_generation"] == 1

    asyncio.run(_run())


@pytest.mark.skipif(os.getenv("KB_RUN_REAL_INTEGRATION") != "1" or not os.getenv("QDRANT_URL"), reason="需要隔离的 Qdrant 和真实基础设施")
def test_pr21_qdrant_split_publication_and_evidence(monkeypatch: pytest.MonkeyPatch) -> None:
    """验证真实 Qdrant 单引擎新建默认值、退役 opensearch 拒绝、零正文载荷、双路检索、跨库过滤和缺块拒绝。"""
    monkeypatch.setenv("VECTOR_DEFAULT_PROVIDER", "qdrant")
    get_config.cache_clear()
    try:
        asyncio.run(_verify_single_engine())
    finally:
        get_config.cache_clear()


async def _verify_single_engine() -> None:
    tenant, kb = "pr21", generate_uuid7()
    async with _pr09_env("pr21_qdrant_test") as (factory, storage, vector_store, settings, app):
        async with factory() as db:
            await create_knowledge_base(db, tenant_id=tenant, kb_id=kb, name="向量隔离")
            release = (await db.scalars(select(KbRelease).where(KbRelease.kb_id == kb))).one()
            contract = release.index_contract_json
            assert contract["vector_provider"] == "qdrant"
            for bad_provider in ("opensearch", "unknown"):
                with pytest.raises(CustomException) as exc_info:
                    freeze_vector_contract(
                        {
                            "vector_provider": bad_provider,
                            "embedding": {"model": "bge-m3", "dimensions": 1024, "metric": "cosine"},
                        }
                    )
                assert exc_info.value.status_code == 422
                assert exc_info.value.custom_code == 42214

        target = resolve_vector_target(contract, tenant_id=tenant, kb_id=kb, generation=1)
        client = AsyncQdrantClient(url=settings.QDRANT_URL, api_key=settings.QDRANT_API_KEY or None, check_compatibility=False)
        try:
            result = await _upload_and_publish_markdown(
                app=app,
                session_factory=factory,
                storage=storage,
                vector_store=vector_store,
                settings=settings,
                tenant_id=tenant,
                kb_id=kb,
                title="继电保护",
                markdown_text="# 继电保护\n第七条 断路器动作时限为25ms。",
                external_doc_id="pr21",
                tags=["org_domain:power"],
            )
            async with factory() as db:
                build = (await db.scalars(select(KbDocBuild).where(KbDocBuild.doc_uid == result["doc_uid"]))).one()
                build_uid = build.build_uid
                assert tuple(build.manifest_json["index_verification"]["verified_targets"]) == target.verified_targets
                response = await execute_retrieval(
                    db,
                    tenant_id=tenant,
                    kb_id=kb,
                    query="SECONDARY_SEMANTIC_ONLY",
                    profile="default",
                    top_k=3,
                    authorized_kb_ids=frozenset({kb}),
                    vector_store=vector_store,
                    model_gateway=DeterministicEmbeddingGateway(),
                    storage_client=storage,
                    settings=settings,
                )
                assert response["evidences"][0]["doc_uid"] == result["doc_uid"]
                assert response["_meta"]["retrieval_backend"] == "qdrant"
                assert response["_meta"]["citations"][0]["build_uid"] == build_uid
                offline_model = DeterministicEmbeddingGateway(fail_with=TimeoutError("lexical-only"))
                fast = await execute_retrieval(
                    db,
                    tenant_id=tenant,
                    kb_id=kb,
                    query="断路器动作时限",
                    profile="fast",
                    top_k=3,
                    authorized_kb_ids=frozenset({kb}),
                    vector_store=vector_store,
                    model_gateway=offline_model,
                    storage_client=storage,
                    settings=settings,
                )
                assert fast["evidences"][0]["doc_uid"] == result["doc_uid"]
                assert offline_model.calls == []
                assert not fast["_meta"]["degraded"]

            rows, _ = await client.scroll(target.collection, with_vectors=True)
            assert rows
            assert "chunk_text" not in (rows[0].payload or {})
            assert isinstance(rows[0].vector, dict)
            dense_vec = rows[0].vector[DENSE_VECTOR_NAME]
            assert SPARSE_VECTOR_NAME in rows[0].vector
            sparse_q = encode_document_sparse_terms("断路器动作时限")

            hit_power = await vector_store.search_hybrid(
                target,
                dense_vector=dense_vec,
                sparse_vector=sparse_q,
                limit=3,
                tag_filters=["power"],
            )
            assert hit_power.dense_hits
            assert hit_power.sparse_hits
            hit_unrelated = await vector_store.search_hybrid(
                target,
                dense_vector=dense_vec,
                sparse_vector=sparse_q,
                limit=3,
                tag_filters=["unrelated"],
            )
            assert not hit_unrelated.dense_hits
            assert not hit_unrelated.sparse_hits
            hit_excluded = await vector_store.search_hybrid(
                target,
                dense_vector=dense_vec,
                sparse_vector=sparse_q,
                limit=3,
                exclude_build_uids=[build_uid],
            )
            assert not hit_excluded.dense_hits
            assert not hit_excluded.sparse_hits

            expected = {str(row.id): int((row.payload or {})["chunk_index"]) for row in rows}
            non_empty_sparse = {build_chunk_doc_id(build_uid, idx) for idx in expected.values()}
            await client.delete(target.collection, points_selector=models.PointIdsList(points=[rows[0].id]), wait=True)
            assert not await vector_store.verify_build(
                target,
                build_uid=build_uid,
                doc_uid=result["doc_uid"],
                doc_version=1,
                expected_chunks=expected,
                non_empty_sparse_ids=non_empty_sparse,
            )
        finally:
            with contextlib.suppress(Exception):
                if await client.collection_exists(target.collection):
                    await client.delete_collection(target.collection)
            await client.close()


@pytest.mark.skipif(os.getenv("KB_RUN_REAL_INTEGRATION") != "1" or not os.getenv("QDRANT_URL"), reason="需要隔离的 Qdrant 和真实基础设施")
def test_pr21_admin_migration_and_missing_point(monkeypatch: pytest.MonkeyPatch) -> None:
    """真实 Qdrant 管理入口回填、QoS 退避、丢点拒绝切流、标签刷新重验与回切。"""
    monkeypatch.setenv("VECTOR_DEFAULT_PROVIDER", "qdrant")
    get_config.cache_clear()
    try:
        asyncio.run(_migrate())
    finally:
        get_config.cache_clear()


async def _migrate() -> None:
    tenant, kb = "pr21-migration", generate_uuid7()
    definition = copy.deepcopy(DEFAULT_RELEASE_DEFINITION)
    definition["index_contract"]["vector_provider"] = "qdrant"
    definition["index_contract"]["embedding"]["model"] = "bge-m3-v2"
    contract = definition["index_contract"]
    headers = {"X-Tenant-ID": tenant, "X-KB-ID": kb, "X-Principal-Role": "admin", "X-Authorized-KB-IDs": kb}

    target_g1 = resolve_vector_target(DEFAULT_RELEASE_DEFINITION["index_contract"], tenant_id=tenant, kb_id=kb, generation=1)
    target_g2 = resolve_vector_target(contract, tenant_id=tenant, kb_id=kb, generation=2)

    async with _pr09_env(
        "pr21_migration_test",
        cleanup_collections=(target_g1.collection, target_g2.collection),
    ) as (factory, storage, vector_store, settings, app):
        app.state.vector_store = vector_store
        app.state.model_gateway = DeterministicEmbeddingGateway()
        async with factory() as db:
            await create_knowledge_base(db, tenant_id=tenant, kb_id=kb, name="存量迁移")
        document = await _upload_and_publish_markdown(
            app=app,
            session_factory=factory,
            storage=storage,
            vector_store=vector_store,
            settings=settings,
            tenant_id=tenant,
            kb_id=kb,
            title="电力安全",
            markdown_text="# 电力安全\n第六条 安全验电后操作。",
            external_doc_id="original",
        )
        client = AsyncQdrantClient(url=settings.QDRANT_URL, api_key=settings.QDRANT_API_KEY or None, check_compatibility=False)
        try:
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), headers=headers, base_url="http://testserver") as api:
                result = await api.post(
                    f"/v1/admin/kbs/{kb}/releases",
                    json={"definition": definition, "release_code": "qdrant-v2@2", "expected_revision": 1, "activate": False},
                )
                assert result.status_code == 200, result.text
                assert result.json()["data"]["active_generation"] == 1
                original = result.json()["data"]["active_release_code"]

                async def backfill(code: str, rev: int, generation: int | None = None) -> int:
                    response = await api.post(
                        "/v1/releases/backfill",
                        json={"target_release_code": code, "expected_revision": rev, "target_generation": generation},
                    )
                    assert response.status_code == 200, response.text
                    if rev == 1:
                        async with factory() as db:
                            deferred = DeterministicEmbeddingGateway(fail_with=QoSDeferred("pool_recovery", retry_after_seconds=1))
                            res1, _, _ = await reserve_backfill_dispatch_slot(db)
                            assert res1 is not None
                            assert (
                                await run_backfill_batch(
                                    db,
                                    storage=storage,
                                    vector_store=vector_store,
                                    model_gateway=deferred,
                                    binding_id=res1[0],
                                    dispatch_token=res1[1],
                                )
                                is None
                            )
                            watermark = (await api.get("/v1/releases/backfill")).json()["data"]["watermark"]
                            assert watermark["status"] == "queued"
                            assert watermark["error"] == "pool_recovery"
                            assert watermark["cursor"] == ""
                            assert "lease_until" not in watermark
                            res2, _, _ = await reserve_backfill_dispatch_slot(db)
                            assert res2 is None
                        await asyncio.sleep(1)
                    async with factory() as db:
                        res3, _, _ = await reserve_backfill_dispatch_slot(db)
                        assert res3 is not None
                        batch = await run_backfill_batch(
                            db,
                            storage=storage,
                            vector_store=vector_store,
                            model_gateway=DeterministicEmbeddingGateway(),
                            binding_id=res3[0],
                            dispatch_token=res3[1],
                        )
                        assert batch is not None
                        assert batch.manifest_parity
                    progress = (await api.get("/v1/releases/backfill")).json()["data"]
                    assert progress["watermark"]["status"] == "ready"
                    return int(progress["revision"])

                rev = await backfill("qdrant-v2@2", 1)
                points, _ = await client.scroll(target_g2.collection)
                assert points
                await client.delete(target_g2.collection, points_selector=models.PointIdsList(points=[points[0].id]), wait=True)
                switch: dict[str, Any] = {"target_release_code": "qdrant-v2@2", "target_generation": 2, "expected_revision": rev}
                denied = await api.post("/v1/releases/switch", json=switch)
                assert denied.status_code == 409, denied.text
                assert denied.json()["code"] == 40913
                assert (await api.get("/v1/releases/backfill")).json()["data"]["active_generation"] == 1
                switch["expected_revision"] = await backfill("qdrant-v2@2", rev, 2)
                updated = await api.patch(f"/v1/documents/{document['doc_uid']}/metadata", json={"tags": ["org_domain:power"]})
                assert updated.status_code == 200, updated.text
                stale = await api.post("/v1/releases/switch", json=switch)
                assert stale.status_code == 409, stale.text
                assert stale.json()["code"] == 40913, stale.text
                switch["expected_revision"] = await backfill("qdrant-v2@2", switch["expected_revision"], 2)
                points, _ = await client.scroll(target_g2.collection)
                assert points
                assert all("power" in (point.payload or {}).get("tags", []) for point in points)
                switched = await api.post("/v1/releases/switch", json=switch)
                assert switched.status_code == 200, switched.text
                assert switched.json()["data"]["active_generation"] == 2
                rollback_rev = await backfill(original, int(switched.json()["data"]["revision"]), 1)
                rollback = await api.post(
                    "/v1/releases/rollback",
                    json={"target_release_code": original, "target_generation": 1, "expected_revision": rollback_rev},
                )
                assert rollback.status_code == 200, rollback.text
                assert rollback.json()["data"]["active_generation"] == 1
        finally:
            await client.close()
