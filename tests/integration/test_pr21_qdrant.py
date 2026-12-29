"""PR21 通过真实 PG、RustFS、OpenSearch、Qdrant 验证分离部署。"""

import asyncio
import os

import httpx
import pytest
from qdrant_client import AsyncQdrantClient, models
from sqlalchemy import select

from app.core.config import get_config
from app.core.custom_exception import CustomException, QoSDeferred
from app.integrations.opensearch import build_chunk_index_name
from app.integrations.qdrant import QdrantTarget, freeze_vector_contract
from app.models.document import KbDocBuild
from app.models.release import KbRelease
from app.pipelines.templates import DEFAULT_RELEASE_DEFINITION
from app.services.catalog.service import create_knowledge_base
from app.services.evidence.search import execute_retrieval
from app.services.releases import run_backfill_batch
from app.utils.uuid_tools import generate_uuid7
from tests.fakes import DeterministicEmbeddingGateway
from tests.integration.test_pr09_retrieval_releases import _pr09_env, _upload_and_publish_markdown


@pytest.mark.skipif(os.getenv("KB_RUN_REAL_INTEGRATION") != "1" or not os.getenv("QDRANT_URL"), reason="需要隔离的 Qdrant 和真实基础设施")
def test_pr21_qdrant_split_publication_and_evidence(monkeypatch: pytest.MonkeyPatch) -> None:
    """验证新建默认值、只写单个向量目标、跨库过滤和缺块拒绝。"""
    monkeypatch.setenv("VECTOR_DEFAULT_PROVIDER", "qdrant")
    get_config.cache_clear()
    try:
        asyncio.run(_verify_split())
    finally:
        get_config.cache_clear()


async def _verify_split() -> None:
    tenant, kb = "pr21", generate_uuid7()
    async with _pr09_env("pr21_qdrant_test") as (factory, storage, search, settings, app):
        async with factory() as db:
            await create_knowledge_base(db, tenant_id=tenant, kb_id=kb, name="向量隔离")
            release = (await db.scalars(select(KbRelease).where(KbRelease.kb_id == kb))).one()
            contract = release.index_contract_json
            assert contract["vector_provider"] == "qdrant"
            assert freeze_vector_contract({"vector_provider": "opensearch"})["vector_provider"] == "opensearch"
            with pytest.raises(CustomException):
                freeze_vector_contract({"vector_provider": "unknown"})
        settings.VECTOR_DEFAULT_PROVIDER = "opensearch"
        target = QdrantTarget.resolve(contract, tenant, kb, 1, settings)
        assert target is not None
        client = AsyncQdrantClient(url=settings.QDRANT_URL, api_key=settings.QDRANT_API_KEY or None, check_compatibility=False)
        try:
            result = await _upload_and_publish_markdown(
                app=app,
                session_factory=factory,
                storage=storage,
                os_gw=search,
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
                assert tuple(build.manifest_json["index_verification"]["verified_targets"]) == target.targets
                response = await execute_retrieval(
                    db,
                    tenant_id=tenant,
                    kb_id=kb,
                    query="SECONDARY_SEMANTIC_ONLY",
                    profile="default",
                    top_k=3,
                    authorized_kb_ids=frozenset({kb}),
                    opensearch_gateway=search,
                    model_gateway=DeterministicEmbeddingGateway(),
                    storage_client=storage,
                    settings=settings,
                )
                assert response["evidences"][0]["doc_uid"] == result["doc_uid"]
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
                    opensearch_gateway=search,
                    model_gateway=offline_model,
                    storage_client=storage,
                    settings=settings,
                )
                assert fast["evidences"][0]["doc_uid"] == result["doc_uid"]
                assert offline_model.calls == []
                assert not fast["_meta"]["degraded"]
            mapping = await search._get_client().indices.get_mapping(index=target.index)
            assert "dense_vec" not in mapping[target.index]["mappings"]["properties"]
            raw = await search.search_documents(index=target.index, body={"query": {"match_all": {}}})
            assert "dense_vec" not in raw["hits"]["hits"][0]["_source"]
            rows, _ = await client.scroll(target.collection, with_vectors=True)
            assert rows
            assert "chunk_text" not in rows[0].payload
            vector = rows[0].vector
            assert await target.search(vector, 3, ["power"], [])
            assert not await target.search(vector, 3, ["unrelated"], [])
            assert not await target.search(vector, 3, [], [build_uid])
            expected = {str(row.id): row.payload["chunk_index"] for row in rows}
            await client.delete(target.collection, points_selector=models.PointIdsList(points=[rows[0].id]), wait=True)
            assert not await target.verify(build_uid, result["doc_uid"], 1, expected)
        finally:
            await search.delete_index(index=target.index)
            await client.delete_collection(target.collection)
            await client.close()


@pytest.mark.skipif(os.getenv("KB_RUN_REAL_INTEGRATION") != "1" or not os.getenv("QDRANT_URL"), reason="需要隔离的 Qdrant 和真实基础设施")
def test_pr21_admin_migration_and_missing_point(monkeypatch: pytest.MonkeyPatch) -> None:
    """管理入口回填、丢点拒绝切流、重验与回切。"""
    monkeypatch.setenv("VECTOR_DEFAULT_PROVIDER", "opensearch")
    get_config.cache_clear()
    try:
        asyncio.run(_migrate())
    finally:
        get_config.cache_clear()


async def _migrate() -> None:
    tenant, kb = "pr21-migration", generate_uuid7()
    contract = {**DEFAULT_RELEASE_DEFINITION["index_contract"], "vector_provider": "qdrant"}
    definition = {**DEFAULT_RELEASE_DEFINITION, "index_contract": contract}
    headers = {"X-Tenant-ID": tenant, "X-KB-ID": kb, "X-Principal-Role": "admin", "X-Authorized-KB-IDs": kb}
    async with _pr09_env("pr21_migration_test", cleanup_indices=(build_chunk_index_name(tenant, kb),)) as (factory, storage, search, settings, app):
        target = QdrantTarget.resolve(contract, tenant, kb, 2, settings)
        assert target is not None
        app.state.opensearch_gateway = search
        app.state.model_gateway = DeterministicEmbeddingGateway()
        async with factory() as db:
            await create_knowledge_base(db, tenant_id=tenant, kb_id=kb, name="存量迁移")
        document = await _upload_and_publish_markdown(
            app=app,
            session_factory=factory,
            storage=storage,
            os_gw=search,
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
                    f"/v1/admin/kbs/{kb}/releases", json={"definition": definition, "release_code": "split@2", "expected_revision": 1, "activate": False}
                )
                assert result.status_code == 200, result.text
                assert result.json()["data"]["active_generation"] == 1
                original = result.json()["data"]["active_release_code"]

                async def backfill(code: str, rev: int, generation: int | None = None) -> int:
                    response = await api.post(
                        "/v1/releases/backfill", json={"target_release_code": code, "expected_revision": rev, "target_generation": generation}
                    )
                    assert response.status_code == 200, response.text
                    if rev == 1:
                        async with factory() as db:
                            deferred = DeterministicEmbeddingGateway(fail_with=QoSDeferred("pool_recovery", retry_after_seconds=1))
                            assert await run_backfill_batch(db, storage=storage, opensearch_gateway=search, model_gateway=deferred) is None
                            watermark = (await api.get("/v1/releases/backfill")).json()["data"]["watermark"]
                            assert watermark["status"] == "queued"
                            assert watermark["error"] == "pool_recovery"
                            assert watermark["cursor"] == ""
                            assert "lease_until" not in watermark
                            assert await run_backfill_batch(db, storage=storage, opensearch_gateway=search, model_gateway=deferred) is None
                        await asyncio.sleep(1)
                    async with factory() as db:
                        batch = await run_backfill_batch(db, storage=storage, opensearch_gateway=search, model_gateway=DeterministicEmbeddingGateway())
                        assert batch is not None
                        assert batch.manifest_parity
                    progress = (await api.get("/v1/releases/backfill")).json()["data"]
                    assert progress["watermark"]["status"] == "ready"
                    return int(progress["revision"])

                rev = await backfill("split@2", 1)
                points, _ = await client.scroll(target.collection)
                assert points
                await client.delete(target.collection, points_selector=models.PointIdsList(points=[points[0].id]), wait=True)
                switch = {"target_release_code": "split@2", "target_generation": 2, "expected_revision": rev}
                denied = await api.post("/v1/releases/switch", json=switch)
                assert denied.status_code == 409, denied.text
                assert denied.json()["code"] == 40913
                assert (await api.get("/v1/releases/backfill")).json()["data"]["active_generation"] == 1
                switch["expected_revision"] = await backfill("split@2", rev, 2)
                updated = await api.patch(f"/v1/documents/{document['doc_uid']}/metadata", json={"tags": ["org_domain:power"]})
                assert updated.status_code == 200, updated.text
                stale = await api.post("/v1/releases/switch", json=switch)
                assert stale.status_code == 409, stale.text
                assert stale.json()["code"] == 40913, stale.text
                switch["expected_revision"] = await backfill("split@2", switch["expected_revision"], 2)
                points, _ = await client.scroll(target.collection)
                assert points
                assert all("power" in point.payload["tags"] for point in points)
                switched = await api.post("/v1/releases/switch", json=switch)
                assert switched.status_code == 200, switched.text
                assert switched.json()["data"]["active_generation"] == 2
                rollback_rev = await backfill(original, switched.json()["data"]["revision"], 1)
                rollback = await api.post(
                    "/v1/releases/rollback", json={"target_release_code": original, "target_generation": 1, "expected_revision": rollback_rev}
                )
                assert rollback.status_code == 200, rollback.text
                assert rollback.json()["data"]["active_generation"] == 1
        finally:
            await search.delete_index(index=target.index)
            await client.delete_collection(target.collection)
            await client.close()
