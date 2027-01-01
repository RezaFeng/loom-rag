# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 23:20:00
# @Author  : yangyuexiong
# @File    : test_pr08_evidence_closed_loop.py
"""PR08 真实 PG + RustFS + Qdrant 统一只读证据域与多协议闭环集成验收测试（PR08-AC01..AC07）。"""

from __future__ import annotations

import asyncio
import contextlib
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
from sqlalchemy import text
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.api.deps import get_db_session
from app.core.config import BaseConfig
from app.core.enums import AuthMode
from app.integrations.model_gateway import ModelGatewayClient
from app.integrations.qdrant import QdrantHybridVectorStore
from app.integrations.storage import RustFSClient
from app.integrations.vector_store import VectorCollectionTarget
from app.main import create_app
from app.services.access import create_api_credential, revoke_api_credential
from app.services.catalog import create_knowledge_base
from app.services.ingestion.worker_runner import PermanentIngestError, run_ingest_worker_job
from app.utils.uuid_tools import generate_uuid7
from tests.fakes import DeterministicEmbeddingGateway
from tests.fixtures.pr01_baseline.samples import (
    FIXTURE_DIR,
    _build_cid_chinese_pdf_bytes,
    load_baseline_bravo_markdown,
    load_baseline_markdown_v1,
    load_baseline_markdown_v2,
    load_expected_evidence,
)

pytestmark = pytest.mark.skipif(
    os.getenv("KB_RUN_REAL_INTEGRATION") != "1",
    reason="仅在显式开启 KB_RUN_REAL_INTEGRATION=1 的真实 PG + RustFS + Qdrant 集成环境运行",
)

REPO_ROOT = Path(__file__).resolve().parents[2]
NATIVE_PDF_PATH = FIXTURE_DIR / "native_chinese.pdf"
SAMPLE_MARKDOWN_V1 = load_baseline_markdown_v1()
SAMPLE_MARKDOWN_V2 = load_baseline_markdown_v2()
SAMPLE_BRAVO_MD = load_baseline_bravo_markdown()
EXPECTED_EVIDENCE = load_expected_evidence()

PG_HOST = os.getenv("PR08_PG_HOST") or os.getenv("POSTGRESQL_HOSTNAME") or "127.0.0.1"
PG_PORT = int(os.getenv("PR08_PG_PORT") or os.getenv("POSTGRESQL_PORT") or "25432")
PG_USER = os.getenv("PR08_PG_USER") or os.getenv("POSTGRESQL_USERNAME") or "ragpro"
PG_PASSWORD = os.getenv("PR08_PG_PASSWORD") or os.getenv("POSTGRESQL_PASSWORD") or "ragpro_dev_password"
PG_TEST_DB = os.getenv("PR08_PG_DB", "loom_rag_pr08_test")

RUSTFS_ENDPOINT = os.getenv("RUSTFS_ENDPOINT_URL") or "http://127.0.0.1:29000"
RUSTFS_ACCESS_KEY = os.getenv("RUSTFS_ACCESS_KEY") or "ragpro_access_key"
RUSTFS_SECRET_KEY = os.getenv("RUSTFS_SECRET_KEY") or "ragpro_secret_key_change_me"
RUSTFS_REGION = os.getenv("RUSTFS_REGION") or "cn-north-1"
QDRANT_URL = os.getenv("PR08_QDRANT_URL") or os.getenv("QDRANT_URL") or "http://127.0.0.1:26333"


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


def _make_settings(
    *,
    db_name: str,
    auth_mode: AuthMode = AuthMode.SERVICE_TOKEN,
    qdrant_url: str = QDRANT_URL,
    strict_integration: bool = True,
) -> BaseConfig:
    return BaseConfig(
        ENV="test",
        DB_BACKEND="postgresql",
        POSTGRESQL_HOSTNAME=PG_HOST,
        POSTGRESQL_PORT=PG_PORT,
        POSTGRESQL_USERNAME=PG_USER,
        POSTGRESQL_PASSWORD=PG_PASSWORD,
        POSTGRESQL_DATABASE=db_name,
        AUTH_MODE=auth_mode,
        SECRET_KEY="pr08-real-integration-secret-key",
        MCP_CURSOR_SECRET="pr08-real-integration-cursor-secret",
        RUSTFS_ENABLED=True,
        RUSTFS_ENDPOINT_URL=RUSTFS_ENDPOINT,
        RUSTFS_ACCESS_KEY=RUSTFS_ACCESS_KEY,
        RUSTFS_SECRET_KEY=RUSTFS_SECRET_KEY,
        RUSTFS_REGION=RUSTFS_REGION,
        QDRANT_ENABLED=True,
        QDRANT_URL=qdrant_url,
        REDIS_ENABLED=False,
        MODEL_GATEWAY_BASE_URL="",
        KB_STRICT_INTEGRATION=strict_integration,
    )


async def _cleanup_qdrant_collection(store: QdrantHybridVectorStore, tenant_id: str, kb_id: str, generation: int = 1) -> None:
    target = VectorCollectionTarget(
        tenant_id=tenant_id,
        kb_id=kb_id,
        generation=generation,
        dimensions=1024,
        model="sparse_local_v1",
        allow_lexical_fallback=True,
    )
    with contextlib.suppress(Exception):
        client = store._get_client()
        if await client.collection_exists(target.collection):
            await client.delete_collection(collection_name=target.collection)


def _build_session_factory(db_name: str) -> tuple[Any, async_sessionmaker[AsyncSession]]:
    url = f"postgresql+asyncpg://{PG_USER}:{PG_PASSWORD}@{PG_HOST}:{PG_PORT}/{db_name}"
    engine = create_async_engine(url, poolclass=NullPool)
    return engine, async_sessionmaker(engine, expire_on_commit=False)


def _make_table_markdown() -> str:
    rows = [f"| R-{idx:02d} | 控制项{idx:02d} | {idx * 10} |" for idx in range(1, 24)]
    return f"{SAMPLE_MARKDOWN_V1}\n\n## 8.4 控制项评分明细表\n\n| item_code | control_name | score |\n| --- | --- | --- |\n" + "\n".join(rows) + "\n"


async def _mcp_call(
    client: httpx.AsyncClient,
    *,
    headers: dict[str, str],
    tool_name: str,
    arguments: dict[str, Any],
    req_id: int = 1,
) -> httpx.Response:
    return await client.post(
        "/v1/mcp",
        headers=headers,
        json={
            "jsonrpc": "2.0",
            "id": req_id,
            "method": "tools/call",
            "params": {"name": tool_name, "arguments": arguments},
        },
    )


@pytest.fixture(scope="module")
def pr08_pg_db() -> str:
    """初始化并升级 PR08 隔离 PostgreSQL 测试数据库。"""
    asyncio.run(_recreate_database(PG_TEST_DB))
    res = _run_alembic(["upgrade", "head"], db_name=PG_TEST_DB)
    assert res.returncode == 0, f"alembic upgrade head failed: {res.stdout}\n{res.stderr}"
    return PG_TEST_DB


async def _setup_app_and_resources(
    db_name: str,
    *,
    qdrant_url: str = QDRANT_URL,
    strict_integration: bool = True,
) -> tuple[Any, Any, async_sessionmaker[AsyncSession], RustFSClient, QdrantHybridVectorStore, DeterministicEmbeddingGateway, BaseConfig]:
    settings = _make_settings(
        db_name=db_name,
        qdrant_url=qdrant_url,
        strict_integration=strict_integration,
    )
    engine, session_factory = _build_session_factory(db_name)
    storage = RustFSClient.from_settings(settings)
    vector_store = QdrantHybridVectorStore.from_settings(settings)
    model_gateway = DeterministicEmbeddingGateway()

    app = create_app(settings)
    app.state.settings = settings
    app.state.rustfs_client = storage
    app.state.vector_store = vector_store
    app.state.model_gateway = model_gateway

    async def _override_db() -> AsyncGenerator[AsyncSession, None]:
        async with session_factory() as session:
            yield session

    app.dependency_overrides[get_db_session] = _override_db
    return app, engine, session_factory, storage, vector_store, model_gateway, settings


def test_pr08_ac01_ac02_upload_publish_and_cross_protocol_provenance(pr08_pg_db: str) -> None:
    """PR08-AC01 & AC02: 真实 PG + RustFS + Qdrant 上传 Markdown 与原生中文 PDF，全协议返回一致的 (doc_uid, doc_version, active_build_uid) 与页码溯源。"""

    async def _run() -> None:
        app, engine, sf, storage, vector_store, model_gateway, settings = await _setup_app_and_resources(pr08_pg_db)
        tenant_id = f"tenant-pr08-ac01-{generate_uuid7()[-12:]}"
        kb_alpha = "kb-alpha"

        try:
            async with sf() as db:
                await create_knowledge_base(db, tenant_id=tenant_id, kb_id=kb_alpha, name="Alpha KB")
                cred_alpha = await create_api_credential(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_alpha,
                    name="alpha-reader",
                    scope="read_write",
                    authorized_kb_ids=[kb_alpha],
                )
            token_alpha = cred_alpha["secret_once"]
            hdrs = {"Authorization": f"Bearer {token_alpha}", "X-KB-ID": kb_alpha}

            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                # 1. 上传 Markdown (含结构化表格) + 原生中文 PDF
                md_resp = await client.post(
                    "/v1/documents/upload?wait_timeout_ms=0",
                    headers={**hdrs, "Idempotency-Key": f"pr08-md-{generate_uuid7()}"},
                    files={"file": ("iso27001.md", _make_table_markdown().encode("utf-8"), "text/markdown")},
                    data={"client_doc_id": EXPECTED_EVIDENCE["markdown_sample"]["client_doc_id"]},
                )
                assert md_resp.status_code == 202, md_resp.text
                md_sub = md_resp.json()["data"]

                pdf_bytes = NATIVE_PDF_PATH.read_bytes()
                pdf_resp = await client.post(
                    "/v1/documents/upload?wait_timeout_ms=0",
                    headers={**hdrs, "Idempotency-Key": f"pr08-pdf-{generate_uuid7()}"},
                    files={"file": ("gbt35273.pdf", pdf_bytes, "application/pdf")},
                    data={"client_doc_id": EXPECTED_EVIDENCE["pdf_sample"]["client_doc_id"]},
                )
                assert pdf_resp.status_code == 202, pdf_resp.text
                pdf_sub = pdf_resp.json()["data"]

                # 2. 独立 Worker 在真实 PG + RustFS + Qdrant 执行并原子发布
                md_job = await run_ingest_worker_job(
                    sf,
                    tenant_id=tenant_id,
                    kb_id=kb_alpha,
                    doc_uid=md_sub["doc_uid"],
                    run_uid=md_sub["run_uid"],
                    storage_client=storage,
                    vector_store=vector_store,
                    model_gateway=model_gateway,
                    settings=settings,
                )
                assert md_job["status"] == "completed", md_job

                pdf_job = await run_ingest_worker_job(
                    sf,
                    tenant_id=tenant_id,
                    kb_id=kb_alpha,
                    doc_uid=pdf_sub["doc_uid"],
                    run_uid=pdf_sub["run_uid"],
                    storage_client=storage,
                    vector_store=vector_store,
                    model_gateway=model_gateway,
                    settings=settings,
                )
                assert pdf_job["status"] == "completed", pdf_job

                md_uid = md_sub["doc_uid"]
                md_build = md_job["build_uid"]
                pdf_uid = pdf_sub["doc_uid"]
                pdf_build = pdf_job["build_uid"]

                # 3. 验证文档详情返回 active_version / active_build_uid / visible / latest_run
                detail_md = (await client.get(f"/v1/documents/{md_uid}", headers=hdrs)).json()["data"]
                assert detail_md["active_version"] == 1
                assert detail_md["active_build_uid"] == md_build
                assert detail_md["visible"] is True
                assert detail_md["latest_run"]["run_status"] == "SUCCEEDED"

                # 4. REST /retrieve 验证 Markdown 8.2 + PDF 第 1/2 页目标短语与页码溯源
                ret_md = (
                    await client.post(
                        "/v1/retrieve",
                        headers=hdrs,
                        json={"query": EXPECTED_EVIDENCE["markdown_sample"]["v1_query"], "top_k": 5},
                    )
                ).json()["data"]
                assert any(EXPECTED_EVIDENCE["markdown_sample"]["v1_expected_phrase"] in ev["content"] for ev in ret_md["evidences"])
                md_cits = [c for c in ret_md["_meta"]["citations"] if c["doc_uid"] == md_uid]
                assert md_cits
                assert all(c["doc_version"] == 1 and c["build_uid"] == md_build and c["active_build_uid"] == md_build for c in md_cits)

                ret_p1 = (
                    await client.post(
                        "/v1/retrieve",
                        headers=hdrs,
                        json={"query": EXPECTED_EVIDENCE["pdf_sample"]["page_1_query"], "top_k": 5},
                    )
                ).json()["data"]
                assert any(EXPECTED_EVIDENCE["pdf_sample"]["page_1_expected_phrase"] in ev["content"] for ev in ret_p1["evidences"])
                p1_cits = [c for c in ret_p1["_meta"]["citations"] if c["doc_uid"] == pdf_uid and c["page_start"] == 1]
                assert p1_cits
                assert p1_cits[0]["build_uid"] == pdf_build

                ret_p2 = (
                    await client.post(
                        "/v1/retrieve",
                        headers=hdrs,
                        json={"query": EXPECTED_EVIDENCE["pdf_sample"]["page_2_query"], "top_k": 5},
                    )
                ).json()["data"]
                assert any(EXPECTED_EVIDENCE["pdf_sample"]["page_2_expected_phrase"] in ev["content"] for ev in ret_p2["evidences"])
                p2_cits = [c for c in ret_p2["_meta"]["citations"] if c["doc_uid"] == pdf_uid and c["page_start"] == 2]
                assert p2_cits
                assert p2_cits[0]["build_uid"] == pdf_build

                # 5. 全协议比对一致的 (doc_uid, doc_version, active_build_uid)
                raw_resp = await client.get(f"/v1/documents/{md_uid}/raw", headers=hdrs)
                assert raw_resp.status_code == 200
                assert EXPECTED_EVIDENCE["markdown_sample"]["v1_expected_phrase"].encode("utf-8") in raw_resp.content

                dom_data = (await client.get(f"/v1/documents/{md_uid}/dom", headers=hdrs)).json()["data"]
                assert (dom_data["doc_uid"], dom_data["doc_version"], dom_data["build_uid"]) == (md_uid, 1, md_build)

                docpack_data = (await client.get(f"/v1/documents/{md_uid}/docpack", headers=hdrs)).json()["data"]
                assert (docpack_data["doc_uid"], docpack_data["doc_version"], docpack_data["build_uid"]) == (md_uid, 1, md_build)

                chunks_data = (await client.get(f"/v1/documents/{md_uid}/chunks", headers=hdrs)).json()["data"]
                assert chunks_data["total"] >= 1
                assert all(c["doc_version"] == 1 and c["build_uid"] == md_build for c in chunks_data["records"])

                prev_p1 = await client.get(f"/v1/documents/{pdf_uid}/pages/1/preview", headers=hdrs)
                assert prev_p1.status_code == 200

                tables_list = (await client.get(f"/v1/tables?doc_uid={md_uid}", headers=hdrs)).json()["data"]
                assert len(tables_list) >= 1
                tbl_uid = tables_list[0]["table_uid"]
                assert (tables_list[0]["doc_uid"], tables_list[0]["doc_version"], tables_list[0]["build_uid"]) == (md_uid, 1, md_build)

                tbl_query = (
                    await client.post(
                        f"/v1/tables/{tbl_uid}/query",
                        headers=hdrs,
                        json={"limit": 5},
                    )
                ).json()["data"]
                assert (tbl_query["doc_uid"], tbl_query["build_uid"]) == (md_uid, md_build)

                # MCP 4 工具回放
                mcp_search = (
                    await _mcp_call(
                        client,
                        headers=hdrs,
                        tool_name="kb_search",
                        arguments={"query": EXPECTED_EVIDENCE["markdown_sample"]["v1_query"], "top_k": 5},
                        req_id=10,
                    )
                ).json()["result"]["structuredContent"]
                assert any(h["doc_uid"] == md_uid for h in mcp_search["hits"])

                mcp_inspect = (
                    await _mcp_call(
                        client,
                        headers=hdrs,
                        tool_name="kb_inspect_doc",
                        arguments={"doc_uid": md_uid},
                        req_id=11,
                    )
                ).json()["result"]["structuredContent"]
                assert (mcp_inspect["doc_uid"], mcp_inspect["active_version"], mcp_inspect["active_build_uid"]) == (md_uid, 1, md_build)

                mcp_read = (
                    await _mcp_call(
                        client,
                        headers=hdrs,
                        tool_name="kb_read",
                        arguments={"doc_uid": md_uid, "max_tokens": 500},
                        req_id=12,
                    )
                ).json()["result"]["structuredContent"]
                assert (mcp_read["doc_uid"], mcp_read["active_version"], mcp_read["active_build_uid"]) == (md_uid, 1, md_build)

                mcp_tbl = (
                    await _mcp_call(
                        client,
                        headers=hdrs,
                        tool_name="kb_query_table",
                        arguments={"table_uid": tbl_uid, "limit": 5},
                        req_id=13,
                    )
                ).json()["result"]["structuredContent"]
                assert (mcp_tbl["doc_uid"], mcp_tbl["build_uid"]) == (md_uid, md_build)

                # Dify 外部知识库回放
                dify_resp = await client.post(
                    "/v1/dify/retrieval",
                    headers=hdrs,
                    json={
                        "knowledge_id": kb_alpha,
                        "query": EXPECTED_EVIDENCE["markdown_sample"]["v1_query"],
                        "retrieval_setting": {"top_k": 5, "score_threshold": 0.0},
                    },
                )
                assert dify_resp.status_code == 200, dify_resp.text
                dify_records = dify_resp.json()["records"]
                assert dify_records
                md_dify = [r for r in dify_records if r["metadata"]["doc_uid"] == md_uid]
                assert md_dify
                assert md_dify[0]["metadata"]["doc_version"] == 1
                assert md_dify[0]["metadata"]["build_uid"] == md_build
        finally:
            await _cleanup_qdrant_collection(vector_store, tenant_id, kb_alpha)
            await vector_store.close()
            await storage.close()
            await engine.dispose()

    asyncio.run(_run())


def test_pr08_ac03_ac07_replace_v2_failure_recovery_cursor_and_revocation(pr08_pg_db: str) -> None:
    """PR08-AC03 & AC07: v2 换版失败时 v1 跨全协议持续可读且 latest_run 揭示失败；v2 恢复成功后仅新版可见且旧游标报错；撤权后全协议立即拒访。"""

    async def _run() -> None:
        app, engine, sf, storage, vector_store, model_gateway, settings = await _setup_app_and_resources(pr08_pg_db)
        tenant_id = f"tenant-pr08-ac03-{generate_uuid7()[-12:]}"
        kb_alpha = "kb-alpha"

        try:
            async with sf() as db:
                await create_knowledge_base(db, tenant_id=tenant_id, kb_id=kb_alpha, name="Alpha KB")
                cred = await create_api_credential(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_alpha,
                    name="alpha-v2",
                    scope="read_write",
                    authorized_kb_ids=[kb_alpha],
                )
            hdrs = {"Authorization": f"Bearer {cred['secret_once']}", "X-KB-ID": kb_alpha}

            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                # 1. 发布 v1
                r_v1 = await client.post(
                    "/v1/documents/upload?wait_timeout_ms=0",
                    headers={**hdrs, "Idempotency-Key": f"pr08-v1-{generate_uuid7()}"},
                    files={"file": ("iso27001.md", SAMPLE_MARKDOWN_V1.encode("utf-8"), "text/markdown")},
                    data={"client_doc_id": "std-iso-v2-test"},
                )
                assert r_v1.status_code == 202
                v1_sub = r_v1.json()["data"]
                doc_uid = v1_sub["doc_uid"]
                v1_job = await run_ingest_worker_job(
                    sf,
                    tenant_id=tenant_id,
                    kb_id=kb_alpha,
                    doc_uid=doc_uid,
                    run_uid=v1_sub["run_uid"],
                    storage_client=storage,
                    vector_store=vector_store,
                    model_gateway=model_gateway,
                    settings=settings,
                )
                assert v1_job["status"] == "completed"
                v1_build = v1_job["build_uid"]

                # 在 v1 上获取一个未读完的 MCP 游标
                mcp_read_v1 = (
                    await _mcp_call(
                        client,
                        headers=hdrs,
                        tool_name="kb_read",
                        arguments={"doc_uid": doc_uid, "max_tokens": 20},
                        req_id=20,
                    )
                ).json()["result"]["structuredContent"]
                v1_cursor = mcp_read_v1["next_cursor"]
                assert v1_cursor, "v1 精读应返回翻页游标"

                # 2. 换版提交 v2 并注入永久失败
                r_v2_fail = await client.post(
                    "/v1/documents/upload?wait_timeout_ms=0",
                    headers={**hdrs, "Idempotency-Key": f"pr08-v2-fail-{generate_uuid7()}"},
                    files={"file": ("iso27001_v2.md", SAMPLE_MARKDOWN_V2.encode("utf-8"), "text/markdown")},
                    data={"mode": "replace", "target_doc_uid": doc_uid, "expected_version": "1"},
                )
                assert r_v2_fail.status_code == 202
                v2_fail_sub = r_v2_fail.json()["data"]

                async def _fail_on_parsing(stage: str, _info: dict[str, Any]) -> None:
                    if stage == "parsing":
                        raise PermanentIngestError("INJECTED_V2_FAILURE", "模拟 v2 解析阶段永久失败")

                fail_res = await run_ingest_worker_job(
                    sf,
                    tenant_id=tenant_id,
                    kb_id=kb_alpha,
                    doc_uid=doc_uid,
                    run_uid=v2_fail_sub["run_uid"],
                    storage_client=storage,
                    vector_store=vector_store,
                    model_gateway=model_gateway,
                    settings=settings,
                    before_stage_hook=_fail_on_parsing,
                )
                assert fail_res["status"] == "failed"

                # 3. 验证详情同时展示 v1 生效可读 + v2 latest_run 失败，且所有协议仍读到 v1
                detail = (await client.get(f"/v1/documents/{doc_uid}", headers=hdrs)).json()["data"]
                assert detail["active_version"] == 1
                assert detail["active_build_uid"] == v1_build
                assert detail["visible"] is True
                assert detail["latest_run"]["doc_version"] == 2
                assert detail["latest_run"]["run_status"] == "FAILED"
                assert detail["latest_run"]["error_code"] == "INJECTED_V2_FAILURE"

                ret_during_fail = (
                    await client.post(
                        "/v1/retrieve",
                        headers=hdrs,
                        json={"query": EXPECTED_EVIDENCE["markdown_sample"]["v1_query"], "top_k": 5},
                    )
                ).json()["data"]
                assert any(EXPECTED_EVIDENCE["markdown_sample"]["v1_expected_phrase"] in ev["content"] for ev in ret_during_fail["evidences"])
                assert all(c["doc_version"] == 1 and c["build_uid"] == v1_build for c in ret_during_fail["_meta"]["citations"])

                dom_v1 = (await client.get(f"/v1/documents/{doc_uid}/dom", headers=hdrs)).json()["data"]
                assert (dom_v1["doc_version"], dom_v1["build_uid"]) == (1, v1_build)

                mcp_inspect_v1 = (await _mcp_call(client, headers=hdrs, tool_name="kb_inspect_doc", arguments={"doc_uid": doc_uid}, req_id=21)).json()[
                    "result"
                ]["structuredContent"]
                assert (mcp_inspect_v1["active_version"], mcp_inspect_v1["active_build_uid"]) == (1, v1_build)

                dify_v1 = (
                    await client.post(
                        "/v1/dify/retrieval",
                        headers=hdrs,
                        json={
                            "knowledge_id": kb_alpha,
                            "query": EXPECTED_EVIDENCE["markdown_sample"]["v1_query"],
                            "retrieval_setting": {"top_k": 5, "score_threshold": 0.0},
                        },
                    )
                ).json()["records"]
                assert dify_v1
                assert dify_v1[0]["metadata"]["build_uid"] == v1_build

                # 4. 恢复并重新解析发布 v2 (或替换 v3 -> 成功发布新版)
                r_reparse = await client.post(
                    f"/v1/documents/{doc_uid}/reparse?wait_timeout_ms=0",
                    headers={**hdrs, "Idempotency-Key": f"pr08-v2-recover-{generate_uuid7()}"},
                )
                assert r_reparse.status_code == 202
                recover_sub = r_reparse.json()["data"]
                v2_job = await run_ingest_worker_job(
                    sf,
                    tenant_id=tenant_id,
                    kb_id=kb_alpha,
                    doc_uid=doc_uid,
                    run_uid=recover_sub["run_uid"],
                    storage_client=storage,
                    vector_store=vector_store,
                    model_gateway=model_gateway,
                    settings=settings,
                )
                assert v2_job["status"] == "completed"
                v2_build = v2_job["build_uid"]
                assert v2_build != v1_build

                # 验证仅新版可见且旧 v1 内容不再出现
                ret_v2 = (
                    await client.post(
                        "/v1/retrieve",
                        headers=hdrs,
                        json={"query": EXPECTED_EVIDENCE["markdown_sample"]["v1_query"], "top_k": 5},
                    )
                ).json()["data"]
                merged_v2 = "\n".join(ev["content"] for ev in ret_v2["evidences"])
                assert EXPECTED_EVIDENCE["markdown_sample"]["v2_expected_phrase"] in merged_v2
                assert EXPECTED_EVIDENCE["markdown_sample"]["v1_expected_phrase"] not in merged_v2
                assert all(c["build_uid"] == v2_build for c in ret_v2["_meta"]["citations"])

                # 验证旧游标报告构建版本变化（CURSOR_BUILD_MISMATCH）
                stale_cursor_resp = (
                    await _mcp_call(
                        client,
                        headers=hdrs,
                        tool_name="kb_read",
                        arguments={"doc_uid": doc_uid, "cursor": v1_cursor},
                        req_id=22,
                    )
                ).json()
                assert stale_cursor_resp.get("error") is not None or stale_cursor_resp.get("result", {}).get("isError") is True
                assert "CURSOR_BUILD_MISMATCH" in json.dumps(stale_cursor_resp, ensure_ascii=False)

                # 4b. PR08-AC03: 对原生中文 PDF 同样执行 v1 -> v2 换版失败 -> v1 持续可读 -> v2 恢复发布闭环
                pdf_v1_bytes = NATIVE_PDF_PATH.read_bytes()
                r_pdf_v1 = await client.post(
                    "/v1/documents/upload?wait_timeout_ms=0",
                    headers={**hdrs, "Idempotency-Key": f"pr08-pdf-v1-{generate_uuid7()}"},
                    files={"file": ("gbt35273_v1.pdf", pdf_v1_bytes, "application/pdf")},
                    data={"client_doc_id": "std-pdf-v2-test"},
                )
                assert r_pdf_v1.status_code == 202
                pdf_v1_sub = r_pdf_v1.json()["data"]
                pdf_doc_uid = pdf_v1_sub["doc_uid"]
                pdf_v1_job = await run_ingest_worker_job(
                    sf,
                    tenant_id=tenant_id,
                    kb_id=kb_alpha,
                    doc_uid=pdf_doc_uid,
                    run_uid=pdf_v1_sub["run_uid"],
                    storage_client=storage,
                    vector_store=vector_store,
                    model_gateway=model_gateway,
                    settings=settings,
                )
                assert pdf_v1_job["status"] == "completed"
                pdf_v1_build = pdf_v1_job["build_uid"]

                pdf_v2_bytes = _build_cid_chinese_pdf_bytes(
                    pages=(
                        (
                            "GB/T 35273-2026 个人信息安全规范（第二版）",
                            "第1章 范围",
                            "1.1 本标准新增跨境传输安全评估与自动化决策透明性要求。",
                        ),
                        (
                            "第5章 个人信息收集",
                            "5.4 第二版新增条款：生物识别信息必须独立明示同意并加密隔离存储。",
                        ),
                    ),
                )
                r_pdf_v2 = await client.post(
                    "/v1/documents/upload?wait_timeout_ms=0",
                    headers={**hdrs, "Idempotency-Key": f"pr08-pdf-v2-fail-{generate_uuid7()}"},
                    files={"file": ("gbt35273_v2.pdf", pdf_v2_bytes, "application/pdf")},
                    data={"mode": "replace", "target_doc_uid": pdf_doc_uid, "expected_version": "1"},
                )
                assert r_pdf_v2.status_code == 202
                pdf_v2_sub = r_pdf_v2.json()["data"]
                pdf_fail_res = await run_ingest_worker_job(
                    sf,
                    tenant_id=tenant_id,
                    kb_id=kb_alpha,
                    doc_uid=pdf_doc_uid,
                    run_uid=pdf_v2_sub["run_uid"],
                    storage_client=storage,
                    vector_store=vector_store,
                    model_gateway=model_gateway,
                    settings=settings,
                    before_stage_hook=_fail_on_parsing,
                )
                assert pdf_fail_res["status"] == "failed"

                pdf_detail_during_fail = (await client.get(f"/v1/documents/{pdf_doc_uid}", headers=hdrs)).json()["data"]
                assert pdf_detail_during_fail["active_version"] == 1
                assert pdf_detail_during_fail["active_build_uid"] == pdf_v1_build
                assert pdf_detail_during_fail["latest_run"]["doc_version"] == 2
                assert pdf_detail_during_fail["latest_run"]["run_status"] == "FAILED"

                r_pdf_recover = await client.post(
                    f"/v1/documents/{pdf_doc_uid}/reparse?wait_timeout_ms=0",
                    headers={**hdrs, "Idempotency-Key": f"pr08-pdf-v2-recover-{generate_uuid7()}"},
                )
                assert r_pdf_recover.status_code == 202
                pdf_v2_job = await run_ingest_worker_job(
                    sf,
                    tenant_id=tenant_id,
                    kb_id=kb_alpha,
                    doc_uid=pdf_doc_uid,
                    run_uid=r_pdf_recover.json()["data"]["run_uid"],
                    storage_client=storage,
                    vector_store=vector_store,
                    model_gateway=model_gateway,
                    settings=settings,
                )
                assert pdf_v2_job["status"] == "completed"
                pdf_v2_build = pdf_v2_job["build_uid"]
                assert pdf_v2_build != pdf_v1_build

                ret_pdf_v2 = (
                    await client.post(
                        "/v1/retrieve",
                        headers=hdrs,
                        json={"query": "生物识别信息 加密隔离存储", "top_k": 5},
                    )
                ).json()["data"]
                assert any("生物识别信息必须独立明示同意" in ev["content"] for ev in ret_pdf_v2["evidences"])
                pdf_v2_cits = [c for c in ret_pdf_v2["_meta"]["citations"] if c["doc_uid"] == pdf_doc_uid]
                assert pdf_v2_cits
                assert all(c["build_uid"] == pdf_v2_build for c in pdf_v2_cits)
                assert any(c["page_start"] == 2 for c in pdf_v2_cits)

                # 5. AC07: 吊销凭证后所有协议立即拒绝（401）
                async with sf() as db:
                    await revoke_api_credential(db, tenant_id=tenant_id, cred_id=cred["id"])

                assert (await client.post("/v1/retrieve", headers=hdrs, json={"query": "风险评估"})).status_code == 401
                assert (await client.get(f"/v1/documents/{doc_uid}", headers=hdrs)).status_code == 401
                assert (await client.get(f"/v1/documents/{doc_uid}/raw", headers=hdrs)).status_code == 401
                assert (await client.get(f"/v1/documents/{doc_uid}/dom", headers=hdrs)).status_code == 401
                assert (await client.get(f"/v1/documents/{doc_uid}/docpack", headers=hdrs)).status_code == 401
                assert (await client.get(f"/v1/documents/{doc_uid}/chunks", headers=hdrs)).status_code == 401
                assert (await _mcp_call(client, headers=hdrs, tool_name="kb_read", arguments={"doc_uid": doc_uid}, req_id=23)).status_code == 401
                assert (
                    await client.post(
                        "/v1/dify/retrieval",
                        headers=hdrs,
                        json={"knowledge_id": kb_alpha, "query": "风险评估", "retrieval_setting": {"top_k": 3}},
                    )
                ).status_code == 401
        finally:
            await _cleanup_qdrant_collection(vector_store, tenant_id, kb_alpha)
            await vector_store.close()
            await storage.close()
            await engine.dispose()

    asyncio.run(_run())


def test_pr08_ac04_ac05_dual_principal_isolation_and_delete_all_endpoints(pr08_pg_db: str) -> None:
    """PR08-AC04 & AC05: 双主体双库零泄露隔离（改库/复用引用/游标/资源 ID 均拒绝），以及删除后全入口清零与 404。"""

    async def _run() -> None:
        app, engine, sf, storage, vector_store, model_gateway, settings = await _setup_app_and_resources(pr08_pg_db)
        tenant_id = f"tenant-pr08-ac04-{generate_uuid7()[-12:]}"
        kb_alpha = "kb-alpha"
        kb_bravo = "kb-bravo"

        try:
            async with sf() as db:
                await create_knowledge_base(db, tenant_id=tenant_id, kb_id=kb_alpha, name="Alpha KB")
                await create_knowledge_base(db, tenant_id=tenant_id, kb_id=kb_bravo, name="Bravo KB")
                cred_a = await create_api_credential(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_alpha,
                    name="principal-a",
                    scope="read_write",
                    authorized_kb_ids=[kb_alpha],
                )
                cred_b = await create_api_credential(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_bravo,
                    name="principal-b",
                    scope="admin",
                    authorized_kb_ids=[kb_bravo],
                )
            hdrs_a = {"Authorization": f"Bearer {cred_a['secret_once']}", "X-KB-ID": kb_alpha}
            hdrs_b = {"Authorization": f"Bearer {cred_b['secret_once']}", "X-KB-ID": kb_bravo}

            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                # 1. Principal B 在 kb-bravo 上传并发布哨兵文档
                r_b = await client.post(
                    "/v1/documents/upload?wait_timeout_ms=0",
                    headers={**hdrs_b, "Idempotency-Key": f"pr08-bravo-{generate_uuid7()}"},
                    files={"file": ("bravo.md", SAMPLE_BRAVO_MD.encode("utf-8"), "text/markdown")},
                )
                assert r_b.status_code == 202
                b_sub = r_b.json()["data"]
                b_uid = b_sub["doc_uid"]
                b_job = await run_ingest_worker_job(
                    sf,
                    tenant_id=tenant_id,
                    kb_id=kb_bravo,
                    doc_uid=b_uid,
                    run_uid=b_sub["run_uid"],
                    storage_client=storage,
                    vector_store=vector_store,
                    model_gateway=model_gateway,
                    settings=settings,
                )
                assert b_job["status"] == "completed"

                # Principal B 证实哨兵存在且可读，并拿到 B 的 MCP 游标
                b_ret = (
                    await client.post(
                        "/v1/retrieve",
                        headers=hdrs_b,
                        json={"query": EXPECTED_EVIDENCE["bravo_sample"]["overlap_query"], "top_k": 5},
                    )
                ).json()["data"]
                assert any(EXPECTED_EVIDENCE["bravo_sample"]["exclusive_sentinel"] in ev["content"] for ev in b_ret["evidences"])

                b_read = (
                    await _mcp_call(
                        client,
                        headers=hdrs_b,
                        tool_name="kb_read",
                        arguments={"doc_uid": b_uid, "max_tokens": 20},
                        req_id=30,
                    )
                ).json()["result"]["structuredContent"]
                b_cursor = b_read["next_cursor"]
                assert b_cursor

                # 2. Principal A 越权尝试（改库、复用 B 的 doc_uid / cursor、Dify 改库、MCP 发现）-> 零泄露
                a_switch = await client.post(
                    "/v1/retrieve",
                    headers={"Authorization": f"Bearer {cred_a['secret_once']}", "X-KB-ID": kb_bravo},
                    json={"query": EXPECTED_EVIDENCE["bravo_sample"]["overlap_query"]},
                )
                assert a_switch.status_code == 403
                assert a_switch.json()["code"] == 40301

                a_overlap = (
                    await client.post(
                        "/v1/retrieve",
                        headers=hdrs_a,
                        json={"query": EXPECTED_EVIDENCE["bravo_sample"]["overlap_query"], "top_k": 5},
                    )
                ).json()["data"]
                assert EXPECTED_EVIDENCE["bravo_sample"]["exclusive_sentinel"] not in json.dumps(a_overlap, ensure_ascii=False)

                # A 用 B 的 doc_uid 访问全部资源入口
                for suffix in ("", "/raw", "/dom", "/docpack", "/chunks", "/pages/1/preview"):
                    resp = await client.get(f"/v1/documents/{b_uid}{suffix}", headers=hdrs_a)
                    assert resp.status_code in {403, 404}, f"A 不应访问 B 资源 {suffix}: {resp.status_code}"

                # A 复用 B 的 MCP 游标
                a_replay_cursor = (
                    await _mcp_call(
                        client,
                        headers=hdrs_a,
                        tool_name="kb_read",
                        arguments={"doc_uid": b_uid, "cursor": b_cursor},
                        req_id=31,
                    )
                ).json()
                assert a_replay_cursor.get("error") is not None or a_replay_cursor.get("result", {}).get("isError") is True

                # A 调用 Dify 指向 kb-bravo
                a_dify = await client.post(
                    "/v1/dify/retrieval",
                    headers=hdrs_a,
                    json={"knowledge_id": kb_bravo, "query": "风险评估", "retrieval_setting": {"top_k": 3}},
                )
                assert a_dify.status_code == 403

                # A 调用 MCP kb_list_kbs 不泄露 kb-bravo
                a_kbs = (await _mcp_call(client, headers=hdrs_a, tool_name="kb_list_kbs", arguments={}, req_id=32)).json()["result"]["structuredContent"]
                assert kb_bravo not in {item["kb_id"] for item in a_kbs["knowledge_bases"]}

                # 3. AC05: B 删除文档后，全入口立即清零并 404 / 失败
                del_resp = await client.delete(f"/v1/documents/{b_uid}", headers=hdrs_b)
                assert del_resp.status_code == 200
                assert del_resp.json()["data"]["lifecycle_status"] == "DELETED"

                after_del_ret = (
                    await client.post(
                        "/v1/retrieve",
                        headers=hdrs_b,
                        json={"query": EXPECTED_EVIDENCE["bravo_sample"]["overlap_query"], "top_k": 5},
                    )
                ).json()["data"]
                assert len([c for c in after_del_ret["_meta"]["citations"] if c["doc_uid"] == b_uid]) == 0

                for suffix in ("/raw", "/dom", "/docpack", "/chunks", "/pages/1/preview"):
                    resp = await client.get(f"/v1/documents/{b_uid}{suffix}", headers=hdrs_b)
                    assert resp.status_code == 404, f"删除后 {suffix} 必须返回 404，实际 {resp.status_code}"

                mcp_after_del = (
                    await _mcp_call(
                        client,
                        headers=hdrs_b,
                        tool_name="kb_read",
                        arguments={"doc_uid": b_uid},
                        req_id=33,
                    )
                ).json()
                assert mcp_after_del.get("error") is not None or mcp_after_del.get("result", {}).get("isError") is True
        finally:
            for kb_cleanup in (kb_alpha, kb_bravo):
                await _cleanup_qdrant_collection(vector_store, tenant_id, kb_cleanup)
            await vector_store.close()
            await storage.close()
            await engine.dispose()

    asyncio.run(_run())


def test_pr08_ac06_fail_closed_pg_opensearch_empty_and_degraded(pr08_pg_db: str) -> None:
    """PR08-AC06: 验证无匹配词返回真实空结果、Qdrant/PG 故障 fail-closed 返回 503/50310 与 trace_id，以及可区分的 DEGRADED 状态。"""

    async def _run() -> None:
        app, engine, sf, storage, vector_store, model_gateway, settings = await _setup_app_and_resources(pr08_pg_db)
        tenant_id = f"tenant-pr08-ac06-{generate_uuid7()[-12:]}"
        kb_alpha = "kb-alpha"

        try:
            async with sf() as db:
                await create_knowledge_base(db, tenant_id=tenant_id, kb_id=kb_alpha, name="Alpha KB")
                cred = await create_api_credential(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_alpha,
                    name="alpha-ac06",
                    scope="read_write",
                    authorized_kb_ids=[kb_alpha],
                )
            hdrs = {"Authorization": f"Bearer {cred['secret_once']}", "X-KB-ID": kb_alpha}

            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                # 0. 先发布一篇真实文档，确保知识库非空且检索真实经过 Qdrant
                up = await client.post(
                    "/v1/documents/upload?wait_timeout_ms=0",
                    headers={**hdrs, "Idempotency-Key": f"pr08-ac06-{generate_uuid7()}"},
                    files={"file": ("iso27001.md", SAMPLE_MARKDOWN_V1.encode("utf-8"), "text/markdown")},
                )
                assert up.status_code == 202
                up_sub = up.json()["data"]
                up_job = await run_ingest_worker_job(
                    sf,
                    tenant_id=tenant_id,
                    kb_id=kb_alpha,
                    doc_uid=up_sub["doc_uid"],
                    run_uid=up_sub["run_uid"],
                    storage_client=storage,
                    vector_store=vector_store,
                    model_gateway=model_gateway,
                    settings=settings,
                )
                assert up_job["status"] == "completed"

                # 1. 无匹配词（词法快路径）-> 真实空结果（200，evidences=[]，degraded=False）
                empty_resp = await client.post(
                    "/v1/retrieve",
                    headers=hdrs,
                    json={"query": "zzzz_nonexistent_sentinel_phrase_99999", "profile": "lexical-fast", "top_k": 5},
                )
                assert empty_resp.status_code == 200
                empty_data = empty_resp.json()["data"]
                assert empty_data["evidences"] == []
                assert empty_data["_meta"]["degraded"] is False

                # 1b. PR08-AC06: 模型网关不可达时返回可区分的 DEGRADED 降级结果（200，degraded=True，含 degradation_reasons）
                dead_rerank_gw = ModelGatewayClient(base_url="http://127.0.0.1:29998")
                prev_model_gw = getattr(app.state, "model_gateway", None)
                app.state.model_gateway = dead_rerank_gw
                try:
                    degraded_resp = await client.post(
                        "/v1/retrieve",
                        headers=hdrs,
                        json={"query": EXPECTED_EVIDENCE["markdown_sample"]["v1_query"], "top_k": 5},
                    )
                    assert degraded_resp.status_code == 200, degraded_resp.text
                    degraded_data = degraded_resp.json()["data"]
                    assert degraded_data["evidences"]
                    assert degraded_data["_meta"]["degraded"] is True
                    assert degraded_data["_meta"]["degradation_reasons"]
                finally:
                    await dead_rerank_gw.close()
                    app.state.model_gateway = prev_model_gw

                # 2. 不可达 Qdrant（strict_integration=True）-> fail-closed 503/50310 + trace_id
                dead_store = QdrantHybridVectorStore.from_settings(
                    _make_settings(db_name=pr08_pg_db, qdrant_url="http://127.0.0.1:29999"),
                )
                app.state.vector_store = dead_store
                try:
                    qdrant_down_resp = await client.post(
                        "/v1/retrieve",
                        headers={**hdrs, "X-Trace-ID": "trace-pr08-qdrant-down"},
                        json={"query": "风险评估", "top_k": 5},
                    )
                    assert qdrant_down_resp.status_code == 503, qdrant_down_resp.text
                    qdrant_body = qdrant_down_resp.json()
                    assert qdrant_body["code"] == 50310
                    assert qdrant_body.get("trace_id") or qdrant_down_resp.headers.get("X-Trace-ID")
                finally:
                    await dead_store.close()
                    app.state.vector_store = vector_store

                # 3. 不可达 PG（在 evidence 层触发 OperationalError）-> fail-closed 503/50310 + trace_id
                class _BrokenDbSession:
                    async def execute(self, *_args: Any, **_kwargs: Any) -> Any:
                        raise OperationalError("SELECT 1", {}, Exception("PG connection refused"))

                async def _broken_db() -> AsyncGenerator[Any, None]:
                    yield _BrokenDbSession()

                # 切为 dev_passthrough 绕过鉴权表查询，直接命中 evidence.visibility PG 门控
                settings_dev = _make_settings(
                    db_name=pr08_pg_db,
                    auth_mode=AuthMode.DEV_PASSTHROUGH,
                )
                app_pg_down = create_app(settings_dev)
                app_pg_down.state.settings = settings_dev
                app_pg_down.state.rustfs_client = storage
                app_pg_down.state.vector_store = vector_store
                app_pg_down.state.model_gateway = model_gateway
                app_pg_down.dependency_overrides[get_db_session] = _broken_db

                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app_pg_down), base_url="http://testserver") as pg_down_client:
                    dev_hdrs = {"X-Tenant-ID": tenant_id, "X-KB-ID": kb_alpha, "X-Trace-ID": "trace-pr08-pg-down"}
                    for method, url, body in (
                        ("POST", "/v1/retrieve", {"query": "风险评估"}),
                        ("GET", "/v1/documents/0194b1a0-0000-7000-8000-000000000099/dom", None),
                        ("GET", "/v1/documents/0194b1a0-0000-7000-8000-000000000099/docpack", None),
                        ("GET", "/v1/tables", None),
                    ):
                        resp = await pg_down_client.request(method, url, headers=dev_hdrs, json=body)
                        assert resp.status_code == 503, f"PG 不可用时 {url} 必须 fail-closed 503，实际 {resp.status_code}: {resp.text}"
                        body_json = resp.json()
                        assert body_json["code"] == 50310
                        assert body_json.get("trace_id") or resp.headers.get("X-Trace-ID")

                # 确认真实 PG 连接仍然健康（测试无副作用）
                async with sf() as check_db:
                    assert (await check_db.execute(text("SELECT 1"))).scalar_one() == 1
        finally:
            await _cleanup_qdrant_collection(vector_store, tenant_id, kb_alpha)
            await vector_store.close()
            await storage.close()
            await engine.dispose()

    asyncio.run(_run())
