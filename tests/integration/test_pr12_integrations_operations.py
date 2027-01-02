# -*- coding: utf-8 -*-
# @Time    : 2026-12-27 03:20:00
# @Author  : yangyuexiong
# @File    : test_pr12_integrations_operations.py
"""PR12 真实 PG + RustFS + Qdrant 开放接入（6 工具 MCP / REST）、跨实例 QoS、运维授权与事件游标集成验收（PR12-AC01..AC10）。"""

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
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.api.deps import get_db_session
from app.core.config import BaseConfig
from app.core.enums import AuthMode, IngestRunStatus, OutboxEventType, OutboxTargetStatus, QoSPriority
from app.integrations.qdrant import QdrantHybridVectorStore
from app.integrations.qos import QoSGovernor
from app.integrations.storage import RustFSClient
from app.integrations.vector_store import VectorCollectionTarget
from app.main import create_app
from app.models.document import KbIngestRun
from app.models.outbox import KbOutboxEvent
from app.models.taxonomy import KbTableMeta
from app.services.access import create_api_credential, revoke_api_credential
from app.services.catalog import create_knowledge_base
from app.services.ingestion.worker_runner import run_ingest_worker_job
from app.services.operations import sync_qos_policy_from_db
from app.services.vocabulary.governance import (
    create_executable_rule,
    upsert_ontology_module,
    upsert_ontology_process,
)
from app.utils.uuid_tools import generate_uuid7
from tests.fakes import DeterministicEmbeddingGateway

pytestmark = pytest.mark.skipif(
    os.getenv("KB_RUN_REAL_INTEGRATION") != "1",
    reason="仅在显式开启 KB_RUN_REAL_INTEGRATION=1 的真实 PG + RustFS + Qdrant 集成环境运行",
)

REPO_ROOT = Path(__file__).resolve().parents[2]
PG_HOST = os.getenv("PR12_PG_HOST") or os.getenv("POSTGRESQL_HOSTNAME") or "127.0.0.1"
PG_PORT = int(os.getenv("PR12_PG_PORT") or os.getenv("POSTGRESQL_PORT") or "25432")
PG_USER = os.getenv("PR12_PG_USER") or os.getenv("POSTGRESQL_USERNAME") or "ragpro"
PG_PASSWORD = os.getenv("PR12_PG_PASSWORD") or os.getenv("POSTGRESQL_PASSWORD") or "ragpro_dev_password"
PG_TEST_DB = os.getenv("PR12_PG_DB", "loom_rag_pr12_test")

RUSTFS_ENDPOINT = os.getenv("RUSTFS_ENDPOINT_URL") or "http://127.0.0.1:29000"
RUSTFS_ACCESS_KEY = os.getenv("RUSTFS_ACCESS_KEY") or "ragpro_access_key"
RUSTFS_SECRET_KEY = os.getenv("RUSTFS_SECRET_KEY") or "ragpro_secret_key_change_me"
RUSTFS_REGION = os.getenv("RUSTFS_REGION") or "cn-north-1"
QDRANT_URL = os.getenv("PR12_QDRANT_URL") or os.getenv("QDRANT_URL") or "http://127.0.0.1:26333"

EXPECTED_SIX_MCP_TOOLS = {
    "kb_list_kbs",
    "kb_search",
    "kb_inspect_doc",
    "kb_read",
    "kb_query_table",
    "kb_verify_process",
}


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


def _pg_async_url(db_name: str) -> str:
    return f"postgresql+asyncpg://{PG_USER}:{PG_PASSWORD}@{PG_HOST}:{PG_PORT}/{db_name}"


async def _recreate_pg_database(db_name: str) -> None:
    conn = await asyncpg.connect(host=PG_HOST, port=PG_PORT, user=PG_USER, password=PG_PASSWORD, database="postgres")
    try:
        await conn.execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()",
            db_name,
        )
        await conn.execute(f'DROP DATABASE IF EXISTS "{db_name}"')
        await conn.execute(f'CREATE DATABASE "{db_name}"')
    finally:
        await conn.close()


async def _drop_pg_database(db_name: str) -> None:
    conn = await asyncpg.connect(host=PG_HOST, port=PG_PORT, user=PG_USER, password=PG_PASSWORD, database="postgres")
    try:
        await conn.execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()",
            db_name,
        )
        await conn.execute(f'DROP DATABASE IF EXISTS "{db_name}"')
    finally:
        await conn.close()


def _run_alembic_upgrade(db_name: str) -> None:
    proc = subprocess.run(
        [sys.executable, "-m", "alembic", "upgrade", "head"],
        cwd=REPO_ROOT,
        env=_pg_env(db_name),
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"alembic upgrade head 失败: stdout={proc.stdout}\nstderr={proc.stderr}"


def _build_settings(db_name: str) -> BaseConfig:
    return BaseConfig(
        ENV="test",
        SECRET_KEY="pr12-real-integration-secret-key-0123456789abcdef",
        MCP_CURSOR_SECRET="pr12-real-integration-cursor-hmac-secret",
        AUTH_MODE=AuthMode.SERVICE_TOKEN,
        AUTH_GATEWAY_TOKEN="pr12-gateway-root-token",
        DB_BACKEND="postgresql",
        POSTGRESQL_HOSTNAME=PG_HOST,
        POSTGRESQL_PORT=PG_PORT,
        POSTGRESQL_USERNAME=PG_USER,
        POSTGRESQL_PASSWORD=PG_PASSWORD,
        POSTGRESQL_DATABASE=db_name,
        REDIS_ENABLED=False,
        RUSTFS_ENABLED=True,
        RUSTFS_ENDPOINT_URL=RUSTFS_ENDPOINT,
        RUSTFS_ACCESS_KEY=RUSTFS_ACCESS_KEY,
        RUSTFS_SECRET_KEY=RUSTFS_SECRET_KEY,
        RUSTFS_REGION=RUSTFS_REGION,
        QDRANT_ENABLED=True,
        QDRANT_URL=QDRANT_URL,
        MODEL_GATEWAY_BASE_URL="",
        QOS_TOTAL_WEIGHT_CAPACITY=8,
        QOS_RESERVED_P0_WEIGHT=4,
        QOS_RESERVED_P1_WEIGHT=2,
    )


def _build_60_row_xlsx_bytes() -> bytes:
    from tests.fixtures.office_builders import build_xlsx_bytes

    rows: list[list[object]] = [["item_code", "region", "limit_hours", "owner_team"]]
    rows.extend([f"SLA-{idx:03d}", "east" if idx % 2 == 0 else "west", float(idx * 2), "ops-team"] for idx in range(1, 61))
    return build_xlsx_bytes(rows, sheet_name="sla_matrix")


async def _mcp_rpc(
    client: httpx.AsyncClient,
    endpoint: str,
    *,
    method: str,
    params: dict[str, Any],
    headers: dict[str, str],
    req_id: int = 1,
) -> httpx.Response:
    return await client.post(
        endpoint,
        headers={
            **headers,
            "Accept": "application/json, text/event-stream",
            "Content-Type": "application/json",
        },
        json={
            "jsonrpc": "2.0",
            "id": req_id,
            "method": method,
            "params": params,
        },
    )


def _parse_mcp_json(resp: httpx.Response) -> dict[str, Any]:
    text = resp.text.strip()
    if text.startswith("event:") or "\ndata:" in text:
        for line in text.splitlines():
            if line.startswith("data:"):
                return json.loads(line[len("data:") :].strip())
    return resp.json()


def test_pr12_integrations_qos_operations_real_infrastructure() -> None:
    """PR12-AC01..AC10 真实 PG + RustFS + Qdrant 全闭环集成验收。"""

    async def _run() -> None:
        db_name = PG_TEST_DB
        tenant_id = "t-pr12-real"
        kb_alpha = "kb-pr12-alpha"
        kb_bravo = "kb-pr12-bravo"

        await _recreate_pg_database(db_name)
        _run_alembic_upgrade(db_name)

        settings = _build_settings(db_name)
        engine = create_async_engine(_pg_async_url(db_name), poolclass=NullPool, future=True)
        session_factory = async_sessionmaker(bind=engine, class_=AsyncSession, expire_on_commit=False)
        rustfs = RustFSClient.from_settings(settings)
        vector_store = QdrantHybridVectorStore.from_settings(settings)
        model_gateway = DeterministicEmbeddingGateway()
        created_collections: set[str] = {
            VectorCollectionTarget(
                tenant_id=tenant_id,
                kb_id=kb,
                generation=1,
                dimensions=1024,
                model="sparse_local_v1",
                allow_lexical_fallback=True,
            ).collection
            for kb in (kb_alpha, kb_bravo)
        }

        try:
            async with session_factory() as db:
                await create_knowledge_base(db, tenant_id=tenant_id, kb_id=kb_alpha, name="PR12 授权主库")
                await create_knowledge_base(db, tenant_id=tenant_id, kb_id=kb_bravo, name="PR12 隔离库")

                # 签发 4 个真实持久化凭证：admin、alpha 主体 A、alpha 主体 B、bravo 主体
                cred_admin = await create_api_credential(
                    db,
                    tenant_id=tenant_id,
                    name="pr12-admin",
                    scope="admin",
                    kb_id=kb_alpha,
                    authorized_kb_ids=[kb_alpha, kb_bravo],
                    creator="bootstrap",
                )
                cred_alpha_a = await create_api_credential(
                    db,
                    tenant_id=tenant_id,
                    name="pr12-alpha-reader-a",
                    scope="retrieve_only",
                    kb_id=kb_alpha,
                    authorized_kb_ids=[kb_alpha],
                    creator="bootstrap",
                )
                cred_alpha_b = await create_api_credential(
                    db,
                    tenant_id=tenant_id,
                    name="pr12-alpha-reader-b",
                    scope="retrieve_only",
                    kb_id=kb_alpha,
                    authorized_kb_ids=[kb_alpha],
                    creator="bootstrap",
                )
                cred_bravo = await create_api_credential(
                    db,
                    tenant_id=tenant_id,
                    name="pr12-bravo-reader",
                    scope="retrieve_only",
                    kb_id=kb_bravo,
                    authorized_kb_ids=[kb_bravo],
                    creator="bootstrap",
                )

                # 在 kb_alpha 登记可执行本体模块、流程与强制规则供 kb_verify_process 校验
                await upsert_ontology_module(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_alpha,
                    module_code="mod_sec_ops",
                    name="安全运维流程模块",
                    description="PR12 确定性流程校验",
                )
                await upsert_ontology_process(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_alpha,
                    module_code="mod_sec_ops",
                    process_code="proc_export_audit",
                    name="敏感数据导出审批流程",
                    stages=[
                        {"code": "draft", "name": "草稿"},
                        {"code": "dept_review", "name": "部门复核"},
                        {"code": "sec_committee", "name": "安全委员会审批"},
                    ],
                    transitions=[
                        {
                            "from_stage": "dept_review",
                            "action": "export_batch",
                            "to_stage": "sec_committee",
                            "required_approval_roles": ["信息安全委员会"],
                        },
                    ],
                    review_status="ENFORCED",
                    admin_confirmed=True,
                )
                await create_executable_rule(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_alpha,
                    doc_uid="pr12-seed-rule-doc",
                    subject_ref="超千行导出须安全审批",
                    target_concept_uid="concept-export-audit",
                    module_code="mod_sec_ops",
                    process_code="proc_export_audit",
                    rule_code="rule_export_limit",
                    action_scope="export_batch",
                    stage_scope="dept_review",
                    expression="export_rows >= 1000",
                    required_approval_roles=["信息安全委员会"],
                    verdict_on_violation="REQUIRES_APPROVAL",
                    review_status="ENFORCED",
                    admin_confirmed=True,
                )

            app = create_app(settings=settings)
            app.state.settings = settings
            app.state.rustfs_client = rustfs
            app.state.vector_store = vector_store
            app.state.model_gateway = model_gateway
            app.state.qos_governor = QoSGovernor.from_settings(settings)

            async def _override_db() -> AsyncGenerator[AsyncSession, None]:
                async with session_factory() as session:
                    yield session

            app.dependency_overrides[get_db_session] = _override_db

            admin_headers = {"Authorization": f"Bearer {cred_admin['secret_once']}", "X-KB-ID": kb_alpha}
            alpha_a_headers = {"Authorization": f"Bearer {cred_alpha_a['secret_once']}", "X-KB-ID": kb_alpha}
            alpha_b_headers = {"Authorization": f"Bearer {cred_alpha_b['secret_once']}", "X-KB-ID": kb_alpha}
            bravo_headers = {"Authorization": f"Bearer {cred_bravo['secret_once']}", "X-KB-ID": kb_bravo}

            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                # --- 入库：1 篇长 Markdown 文档（kb_alpha，支持多页 kb_read 游标）、1 篇短 Markdown（kb_bravo）、1 份 60 行 XLSX（kb_alpha） ---
                long_sections = "\n\n".join(
                    f"## 第 {i} 节 运维安全条款\n\n"
                    f"条目 SEC-{i:02d}：核心系统 L3 账号须每月复核，发生离职或转岗时必须在两小时内回收全部凭证权限，并保留审计留痕记录。"
                    + (" 详细合规核验要求与审批流程说明。" * 18)
                    for i in range(1, 10)
                )
                sub_alpha = await client.post(
                    "/v1/documents",
                    headers={**admin_headers, "Idempotency-Key": "pr12-doc-alpha-v1"},
                    json={
                        "title": "PR12-安全运维规范.md",
                        "client_doc_id": "pr12-sec-policy",
                        "mime_type": "text/markdown",
                        "content": f"# PR12 安全运维规范\n\n{long_sections}",
                    },
                )
                assert sub_alpha.status_code == 202, sub_alpha.text
                doc_alpha_uid = sub_alpha.json()["data"]["doc_uid"]
                run_alpha_uid = sub_alpha.json()["data"]["run_uid"]

                sub_bravo = await client.post(
                    "/v1/documents",
                    headers={
                        "Authorization": f"Bearer {cred_admin['secret_once']}",
                        "X-KB-ID": kb_bravo,
                        "Idempotency-Key": "pr12-doc-bravo-v1",
                    },
                    json={
                        "title": "PR12-隔离库机密规范.md",
                        "client_doc_id": "pr12-bravo-secret",
                        "mime_type": "text/markdown",
                        "content": "# 隔离库机密规范\n\n## 第 1 节\n\nBRAVO_SENTINEL_ONLY 核心系统 L3 账号内部豁免条款。",
                    },
                )
                assert sub_bravo.status_code == 202, sub_bravo.text
                run_bravo_uid = sub_bravo.json()["data"]["run_uid"]

                xlsx_bytes = _build_60_row_xlsx_bytes()
                sub_table = await client.post(
                    "/v1/documents/upload",
                    headers={**admin_headers, "Idempotency-Key": "pr12-xlsx-60rows"},
                    files={
                        "file": (
                            "pr12_sla_60.xlsx",
                            xlsx_bytes,
                            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                        ),
                    },
                )
                assert sub_table.status_code == 202, sub_table.text
                doc_table_uid = sub_table.json()["data"]["doc_uid"]
                run_table_uid = sub_table.json()["data"]["run_uid"]

                doc_bravo_uid = sub_bravo.json()["data"]["doc_uid"]
                # 通过真实 Worker 执行三份入库任务并发布到 PG + RustFS + Qdrant
                for run_uid_item, doc_uid_item, target_kb in [
                    (run_alpha_uid, doc_alpha_uid, kb_alpha),
                    (run_bravo_uid, doc_bravo_uid, kb_bravo),
                    (run_table_uid, doc_table_uid, kb_alpha),
                ]:
                    worker_res = await run_ingest_worker_job(
                        session_factory,
                        tenant_id=tenant_id,
                        kb_id=target_kb,
                        doc_uid=doc_uid_item,
                        run_uid=run_uid_item,
                        worker_id="pr12-worker",
                        settings=settings,
                        storage_client=rustfs,
                        vector_store=vector_store,
                        model_gateway=model_gateway,
                    )
                    assert worker_res["status"] == "completed", worker_res

                # 查找 60 行表格的 table_uid
                async with session_factory() as db:
                    table_row = (
                        await db.execute(
                            select(KbTableMeta).where(
                                KbTableMeta.tenant_id == tenant_id,
                                KbTableMeta.kb_id == kb_alpha,
                                KbTableMeta.doc_uid == doc_table_uid,
                            ),
                        )
                    ).scalar_one()
                    table_uid = table_row.table_uid

                # =====================================================================
                # PR12-AC01: REST & MCP 版本/引用一致、跨库拒绝、空命中 vs 错误、瞬时吊销
                # =====================================================================
                rest_ret = await client.post(
                    "/v1/retrieve",
                    headers=alpha_a_headers,
                    json={"query": "核心系统 L3 账号 两小时内回收", "top_k": 5},
                )
                assert rest_ret.status_code == 200, rest_ret.text
                rest_data = rest_ret.json()["data"]
                assert len(rest_data["evidences"]) >= 1
                assert "BRAVO_SENTINEL_ONLY" not in json.dumps(rest_data, ensure_ascii=False)

                mcp_ret = _parse_mcp_json(
                    await _mcp_rpc(
                        client,
                        "/mcp",
                        method="tools/call",
                        params={
                            "name": "kb_search",
                            "arguments": {"query": "核心系统 L3 账号 两小时内回收", "kb_ids": [kb_alpha], "top_k": 5},
                        },
                        headers=alpha_a_headers,
                    ),
                )
                mcp_sc = mcp_ret["result"]["structuredContent"]
                assert len(mcp_sc["hits"]) >= 1
                assert mcp_sc["citations"][0]["doc_uid"] == rest_data["evidences"][0]["doc_uid"]
                assert mcp_sc["citations"][0]["doc_version"] == rest_data["evidences"][0]["doc_version"]

                # REST 跨库拒绝 (403/40301) 与 MCP 跨库拒绝
                rest_cross = await client.post(
                    "/v1/retrieve",
                    headers={**alpha_a_headers, "X-KB-ID": kb_bravo},
                    json={"query": "BRAVO_SENTINEL_ONLY", "top_k": 3},
                )
                assert rest_cross.status_code == 403
                assert rest_cross.json()["code"] == 40301

                mcp_cross = _parse_mcp_json(
                    await _mcp_rpc(
                        client,
                        "/mcp",
                        method="tools/call",
                        params={
                            "name": "kb_search",
                            "arguments": {"query": "BRAVO_SENTINEL_ONLY", "kb_ids": [kb_bravo], "top_k": 3},
                        },
                        headers=alpha_a_headers,
                    ),
                )
                assert mcp_cross.get("error") is not None or mcp_cross.get("result", {}).get("isError") is True

                # REST 空命中（200, evidences=[]）与权限/故障错误（403/401）清晰区分
                rest_empty = await client.post(
                    "/v1/retrieve",
                    headers=alpha_a_headers,
                    json={"query": "完全不存在的量子火星殖民条例XYZ999", "top_k": 3, "tag_filters": ["doc_type:不存在的标签XYZ"]},
                )
                assert rest_empty.status_code == 200
                assert rest_empty.json()["data"]["evidences"] == []

                # =====================================================================
                # PR12-AC02: /mcp 与 /v1/mcp 精确 6 工具、禁 kb_list_docs、双主体交集隔离
                # =====================================================================
                for mcp_path in ("/mcp", "/v1/mcp"):
                    tools_resp = await _mcp_rpc(client, mcp_path, method="tools/list", params={}, headers=alpha_a_headers)
                    assert tools_resp.status_code == 200, tools_resp.text
                    tools_json = _parse_mcp_json(tools_resp)
                    tool_names = {t["name"] for t in tools_json["result"]["tools"]}
                    assert tool_names == EXPECTED_SIX_MCP_TOOLS
                    assert "kb_list_docs" not in tool_names

                # kb_list_kbs 双主体隔离
                list_a = _parse_mcp_json(
                    await _mcp_rpc(
                        client,
                        "/mcp",
                        method="tools/call",
                        params={"name": "kb_list_kbs", "arguments": {}},
                        headers=alpha_a_headers,
                    ),
                )
                kbs_a = {item["kb_id"] for item in list_a["result"]["structuredContent"]["knowledge_bases"]}
                assert kbs_a == {kb_alpha}

                list_b = _parse_mcp_json(
                    await _mcp_rpc(
                        client,
                        "/v1/mcp",
                        method="tools/call",
                        params={"name": "kb_list_kbs", "arguments": {}},
                        headers=bravo_headers,
                    ),
                )
                kbs_b = {item["kb_id"] for item in list_b["result"]["structuredContent"]["knowledge_bases"]}
                assert kbs_b == {kb_bravo}

                # kb_verify_process 第 6 工具受授权库约束
                verify_ok = _parse_mcp_json(
                    await _mcp_rpc(
                        client,
                        "/mcp",
                        method="tools/call",
                        params={
                            "name": "kb_verify_process",
                            "arguments": {
                                "process_code": "proc_export_audit",
                                "proposed_action": "export_batch",
                                "current_stage": "dept_review",
                                "facts": {"export_rows": 1500},
                            },
                        },
                        headers=alpha_a_headers,
                    ),
                )
                assert not verify_ok["result"]["isError"]
                assert verify_ok["result"]["structuredContent"]["verdict"] == "REQUIRES_APPROVAL"
                assert verify_ok["result"]["structuredContent"]["audit_id"]

                # bravo 主体无权在 kb_alpha 上校验流程（跨库请求返回 isError=True + 403）
                verify_cross = _parse_mcp_json(
                    await _mcp_rpc(
                        client,
                        "/mcp",
                        method="tools/call",
                        params={
                            "name": "kb_verify_process",
                            "arguments": {
                                "process_code": "proc_export_audit",
                                "proposed_action": "export_batch",
                                "kb_ids": [kb_alpha],
                                "facts": {"export_rows": 1500},
                            },
                        },
                        headers=bravo_headers,
                    ),
                )
                assert verify_cross["result"]["isError"] is True
                assert verify_cross["result"]["structuredContent"]["status_code"] == 403

                # =====================================================================
                # PR12-AC03 & AC10: kb_search / kb_inspect_doc / kb_read 预算 + doc_id 边界别名
                # =====================================================================
                search_res = _parse_mcp_json(
                    await _mcp_rpc(
                        client,
                        "/mcp",
                        method="tools/call",
                        params={"name": "kb_search", "arguments": {"query": "L3 账号 回收", "top_k": 10}},
                        headers=alpha_a_headers,
                    ),
                )
                assert not search_res["result"]["isError"]
                search_sc = search_res["result"]["structuredContent"]
                assert len(search_sc["hits"]) <= 10
                assert int(search_sc["total_tokens"]) <= 3500

                # doc_id 旧别名在 MCP 协议边界映射到 doc_uid
                inspect_alias = _parse_mcp_json(
                    await _mcp_rpc(
                        client,
                        "/mcp",
                        method="tools/call",
                        params={"name": "kb_inspect_doc", "arguments": {"doc_id": doc_alpha_uid}},
                        headers=alpha_a_headers,
                    ),
                )
                assert not inspect_alias["result"]["isError"]
                inspect_sc = inspect_alias["result"]["structuredContent"]
                assert inspect_sc["doc_uid"] == doc_alpha_uid
                if inspect_sc.get("fast_path"):
                    assert int(inspect_sc["total_tokens"]) <= 2000

                read_p1 = _parse_mcp_json(
                    await _mcp_rpc(
                        client,
                        "/mcp",
                        method="tools/call",
                        params={"name": "kb_read", "arguments": {"doc_id": doc_alpha_uid, "max_tokens": 220}},
                        headers=alpha_a_headers,
                    ),
                )
                assert not read_p1["result"]["isError"]
                read_p1_sc = read_p1["result"]["structuredContent"]
                assert read_p1_sc["doc_uid"] == doc_alpha_uid
                assert int(read_p1_sc["total_tokens"]) <= 6000
                assert read_p1_sc["has_more"] is True
                cursor_a = read_p1_sc["next_cursor"]
                assert isinstance(cursor_a, str)
                assert "." in cursor_a

                # =====================================================================
                # PR12-AC04 & AC10: kb_query_table 单页 <= 50 行、全量统计、跨库拒、table_id 别名
                # =====================================================================
                tbl_res = _parse_mcp_json(
                    await _mcp_rpc(
                        client,
                        "/mcp",
                        method="tools/call",
                        params={
                            "name": "kb_query_table",
                            "arguments": {"table_id": table_uid, "limit": 50},
                        },
                        headers=alpha_a_headers,
                    ),
                )
                assert not tbl_res["result"]["isError"], tbl_res
                tbl_sc = tbl_res["result"]["structuredContent"]
                assert tbl_sc["table_uid"] == table_uid
                assert len(tbl_sc["rows"]) == 50
                assert int(tbl_sc["total_matched_rows"]) == 60
                assert int(tbl_sc["summary_stats"]["total_matched_rows"]) == 60
                assert tbl_sc["truncated"] is True

                # 跨库表 ID 拒绝（bravo 主体查询 alpha 表）
                tbl_cross = _parse_mcp_json(
                    await _mcp_rpc(
                        client,
                        "/mcp",
                        method="tools/call",
                        params={"name": "kb_query_table", "arguments": {"table_id": table_uid, "limit": 10}},
                        headers=bravo_headers,
                    ),
                )
                assert tbl_cross["result"]["isError"] is True
                assert tbl_cross["result"]["structuredContent"]["status_code"] in {403, 404}

                # =====================================================================
                # PR12-AC05: 游标安全（跨主体 403、篡改拒绝、撤权 401、换版 CURSOR_BUILD_MISMATCH）
                # =====================================================================
                # 1. 同租户同库不同主体 B 复用主体 A 的游标 -> 403 拒绝且零内容泄露
                cross_principal_read = _parse_mcp_json(
                    await _mcp_rpc(
                        client,
                        "/mcp",
                        method="tools/call",
                        params={"name": "kb_read", "arguments": {"cursor": cursor_a}},
                        headers=alpha_b_headers,
                    ),
                )
                assert cross_principal_read["result"]["isError"] is True
                assert cross_principal_read["result"]["structuredContent"]["status_code"] == 403
                assert "CURSOR_PRINCIPAL_MISMATCH" in cross_principal_read["result"]["structuredContent"]["error"]
                assert "SEC-01" not in json.dumps(cross_principal_read, ensure_ascii=False)

                # 2. 篡改游标签名 -> JSON-RPC -32602 CURSOR_SIGNATURE_INVALID
                tampered_cursor = cursor_a[:-2] + ("AA" if not cursor_a.endswith("AA") else "BB")
                tampered_read = _parse_mcp_json(
                    await _mcp_rpc(
                        client,
                        "/mcp",
                        method="tools/call",
                        params={"name": "kb_read", "arguments": {"cursor": tampered_cursor}},
                        headers=alpha_a_headers,
                    ),
                )
                assert tampered_read["error"]["code"] == -32602
                assert tampered_read["error"]["data"]["error_code"] == "CURSOR_SIGNATURE_INVALID"

                # 3. 同一主体 A 正常翻页成功
                read_p2 = _parse_mcp_json(
                    await _mcp_rpc(
                        client,
                        "/mcp",
                        method="tools/call",
                        params={"name": "kb_read", "arguments": {"cursor": cursor_a}},
                        headers=alpha_a_headers,
                    ),
                )
                assert not read_p2["result"]["isError"], read_p2
                p2_sc = read_p2["result"]["structuredContent"]
                assert (int(p2_sc["offset"]), int(p2_sc["char_offset"])) > (0, 0)

                # 4. 文档换版发布 v2 后，旧 build_uid 游标报 CURSOR_BUILD_MISMATCH
                sub_alpha_v2 = await client.post(
                    "/v1/documents",
                    headers={**admin_headers, "Idempotency-Key": "pr12-doc-alpha-v2"},
                    json={
                        "title": "PR12-安全运维规范.md",
                        "client_doc_id": "pr12-sec-policy",
                        "mode": "replace",
                        "target_doc_uid": doc_alpha_uid,
                        "expected_version": 1,
                        "mime_type": "text/markdown",
                        "content": f"# PR12 安全运维规范 v2\n\n{long_sections}\n\n## 第 10 节 v2 修订\n\n新增双人联签要求。",
                    },
                )
                assert sub_alpha_v2.status_code == 202, sub_alpha_v2.text
                v2_res = await run_ingest_worker_job(
                    session_factory,
                    tenant_id=tenant_id,
                    kb_id=kb_alpha,
                    doc_uid=doc_alpha_uid,
                    run_uid=sub_alpha_v2.json()["data"]["run_uid"],
                    worker_id="pr12-worker-v2",
                    settings=settings,
                    storage_client=rustfs,
                    vector_store=vector_store,
                    model_gateway=model_gateway,
                )
                assert v2_res["status"] == "completed", v2_res

                stale_cursor_read = _parse_mcp_json(
                    await _mcp_rpc(
                        client,
                        "/mcp",
                        method="tools/call",
                        params={"name": "kb_read", "arguments": {"cursor": cursor_a}},
                        headers=alpha_a_headers,
                    ),
                )
                assert stale_cursor_read["error"]["code"] == -32602
                assert stale_cursor_read["error"]["data"]["error_code"] == "CURSOR_BUILD_MISMATCH"

                # 5. 吊销主体 B 凭证后，翻页与 MCP/REST 立即返回 401/40101
                async with session_factory() as db:
                    await revoke_api_credential(
                        db,
                        tenant_id=tenant_id,
                        cred_id=cred_alpha_b["credential_uid"],
                        actor="pr12-admin",
                        reason="PR12-AC01/AC05 瞬时吊销验证",
                    )
                revoked_mcp = await _mcp_rpc(
                    client,
                    "/mcp",
                    method="tools/call",
                    params={"name": "kb_list_kbs", "arguments": {}},
                    headers=alpha_b_headers,
                )
                assert revoked_mcp.status_code == 401
                assert revoked_mcp.json()["code"] == 40101

                revoked_rest = await client.post(
                    "/v1/retrieve",
                    headers=alpha_b_headers,
                    json={"query": "L3", "top_k": 3},
                )
                assert revoked_rest.status_code == 401
                assert revoked_rest.json()["code"] == 40101

                # =====================================================================
                # PR12-AC06 & AC10: 跨实例 QoS 策略持久化 + P2 积压保护 P0
                # =====================================================================
                # 普通角色更新 QoS 策略被拒绝 403/40302
                non_admin_qos = await client.post(
                    "/v1/admin/qos/policy",
                    headers=alpha_a_headers,
                    json={"day_bulk_quota": 1, "night_bulk_quota": 2, "pause_bulk": True},
                )
                assert non_admin_qos.status_code == 403
                assert non_admin_qos.json()["code"] == 40302

                # 管理员更新 QoS 策略并持久化至 PG
                qos_update = await client.post(
                    "/v1/admin/qos/policy",
                    headers=admin_headers,
                    json={"day_bulk_quota": 1, "night_bulk_quota": 2, "pause_bulk": True},
                )
                assert qos_update.status_code == 200, qos_update.text
                updated_rev = int(qos_update.json()["data"]["policy_revision"])
                assert updated_rev >= 2

                # 模拟第二个独立实例 B（全新内存 QoSGovernor）从 PG 同步策略
                instance_b_governor = QoSGovernor.from_settings(settings)
                async with session_factory() as db:
                    synced_gov, synced_policy = await sync_qos_policy_from_db(
                        db,
                        tenant_id=tenant_id,
                        governor=instance_b_governor,
                        settings=settings,
                    )
                assert int(synced_policy.revision) == updated_rev
                assert synced_policy.pause_bulk is True
                assert int(synced_policy.day_bulk_quota) == 1
                policy_snap = synced_gov.runtime_policy_snapshot()
                assert policy_snap["pause_bulk"] is True
                assert int(policy_snap["day_bulk_quota"]) == 1
                assert int(policy_snap["night_bulk_quota"]) == 2
                effective_bulk = 0 if policy_snap["pause_bulk"] else min(int(policy_snap["day_bulk_quota"]), synced_gov.aimd.effective_bulk_limit())
                assert effective_bulk == 0  # pause_bulk=True 暂停 P2 批量

                # 在 P2 被限流/积压情况下，P0 在线检索依然可立即获取算力租约
                p2_lease = await synced_gov.semaphore.acquire(
                    QoSPriority.P2_BULK,
                    weight=1,
                    bulk_limit=effective_bulk,
                )
                assert p2_lease is None
                p0_lease = await synced_gov.semaphore.acquire(
                    QoSPriority.P0_ONLINE,
                    weight=2,
                    bulk_limit=effective_bulk,
                )
                assert p0_lease is not None
                await synced_gov.semaphore.release(p0_lease)

                # =====================================================================
                # PR12-AC07: 运维授权（普通角色 403、管理员幂等重试/重放 + operator/reason/audit_id）
                # =====================================================================
                failed_run_uid = generate_uuid7()
                async with session_factory() as db:
                    failed_run = KbIngestRun(
                        run_uid=failed_run_uid,
                        tenant_id=tenant_id,
                        kb_id=kb_alpha,
                        doc_uid=doc_alpha_uid,
                        doc_version=2,
                        generation=1,
                        release_code="enterprise-standard@1",
                        build_uid=None,
                        run_epoch=1,
                        run_status=IngestRunStatus.FAILED.value,
                        current_stage="parsing",
                        error_code="INJECTED_PARSE_ERR",
                        error_detail="模拟解析阶段失败待人工重试",
                        revision=1,
                        is_deleted=0,
                        status=1,
                    )
                    dead_outbox = KbOutboxEvent(
                        tenant_id=tenant_id,
                        kb_id=kb_alpha,
                        doc_uid=doc_alpha_uid,
                        doc_version=2,
                        build_uid=None,
                        event_type=OutboxEventType.WEBHOOK_NOTIFY.value,
                        dedup_key=f"webhook:{tenant_id}:{kb_alpha}:{doc_alpha_uid}:v2:pr12",
                        target_status=OutboxTargetStatus.DEAD.value,
                        payload_json={"webhook_url": "http://127.0.0.1:9/dead", "status": "DEAD"},
                        target_mask=1,
                        done_mask=0,
                        retry_count=5,
                        last_error="simulated webhook timeout",
                        is_deleted=0,
                        status=1,
                    )
                    db.add(failed_run)
                    db.add(dead_outbox)
                    await db.commit()
                    await db.refresh(dead_outbox)
                    dead_event_id = int(dead_outbox.id)
                    dead_dedup_key = str(dead_outbox.dedup_key)

                # 普通身份尝试重试和重放 -> 全部 403/40302
                non_admin_retry = await client.post(
                    f"/v1/admin/runs/{failed_run_uid}/retry",
                    headers=alpha_a_headers,
                    json={"reason": "普通用户越权重试", "idempotency_key": "unauth-retry-1"},
                )
                assert non_admin_retry.status_code == 403
                assert non_admin_retry.json()["code"] == 40302

                non_admin_replay = await client.post(
                    f"/v1/admin/outbox/{dead_event_id}/replay",
                    headers=alpha_a_headers,
                    json={"reason": "普通用户越权重放", "idempotency_key": "unauth-replay-1"},
                )
                assert non_admin_replay.status_code == 403
                assert non_admin_replay.json()["code"] == 40302

                non_admin_creds = await client.get("/v1/admin/credentials", headers=alpha_a_headers)
                assert non_admin_creds.status_code == 403
                assert non_admin_creds.json()["code"] == 40302

                # 管理员幂等重试失败任务 -> 新 run_uid + operator + reason + audit_id
                retry_1 = await client.post(
                    f"/v1/admin/runs/{failed_run_uid}/retry",
                    headers=admin_headers,
                    json={"reason": "模型网关恢复后人工重试", "idempotency_key": "pr12-retry-idem-1"},
                )
                assert retry_1.status_code == 200, retry_1.text
                r1 = retry_1.json()["data"]
                assert r1["original_run_uid"] == failed_run_uid
                assert r1["new_run_uid"] != failed_run_uid
                assert r1["run_status"] == IngestRunStatus.QUEUED.value
                assert r1["idempotent_hit"] is False
                assert r1["operator"] == cred_admin["credential_uid"]
                assert r1["reason"] == "模型网关恢复后人工重试"
                assert r1["audit_id"]

                retry_2 = await client.post(
                    f"/v1/admin/runs/{failed_run_uid}/retry",
                    headers=admin_headers,
                    json={"reason": "模型网关恢复后人工重试", "idempotency_key": "pr12-retry-idem-1"},
                )
                assert retry_2.status_code == 200, retry_2.text
                r2 = retry_2.json()["data"]
                assert r2["idempotent_hit"] is True
                assert r2["new_run_uid"] == r1["new_run_uid"]
                assert r2["audit_id"] == r1["audit_id"]

                # 管理员幂等重放死信发件箱 -> DEAD -> PENDING + 保留稳定 dedup_key + audit_id
                replay_1 = await client.post(
                    f"/v1/admin/outbox/{dead_event_id}/replay",
                    headers=admin_headers,
                    json={"reason": "下游 Webhook 恢复重放", "idempotency_key": "pr12-replay-idem-1"},
                )
                assert replay_1.status_code == 200, replay_1.text
                rp1 = replay_1.json()["data"]
                assert rp1["event_id"] == dead_event_id
                assert rp1["dedup_key"] == dead_dedup_key
                assert rp1["target_status"] == OutboxTargetStatus.PENDING.value
                assert rp1["idempotent_hit"] is False
                assert rp1["operator"] == cred_admin["credential_uid"]
                assert rp1["reason"] == "下游 Webhook 恢复重放"
                assert rp1["audit_id"]

                replay_2 = await client.post(
                    f"/v1/admin/outbox/{dead_event_id}/replay",
                    headers=admin_headers,
                    json={"reason": "下游 Webhook 恢复重放", "idempotency_key": "pr12-replay-idem-1"},
                )
                assert replay_2.status_code == 200, replay_2.text
                rp2 = replay_2.json()["data"]
                assert rp2["idempotent_hit"] is True
                assert rp2["dedup_key"] == dead_dedup_key
                assert rp2["audit_id"] == rp1["audit_id"]

                # =====================================================================
                # PR12-AC08: GET /v1/events?after_seq=... 单调游标 + 严格授权库过滤 + 稳定去重键
                # =====================================================================
                ev_p1 = await client.get(
                    "/v1/events?after_seq=0&limit=2&all_authorized=true",
                    headers=alpha_a_headers,
                )
                assert ev_p1.status_code == 200, ev_p1.text
                ev_d1 = ev_p1.json()["data"]
                assert len(ev_d1["events"]) >= 1
                assert all(ev["kb_id"] == kb_alpha for ev in ev_d1["events"])
                seqs_1 = [int(ev["seq"]) for ev in ev_d1["events"]]
                assert seqs_1 == sorted(seqs_1)
                assert ev_d1["next_seq"] == seqs_1[-1]

                ev_p2 = await client.get(
                    f"/v1/events?after_seq={ev_d1['next_seq']}&limit=50&all_authorized=true",
                    headers=alpha_a_headers,
                )
                assert ev_p2.status_code == 200, ev_p2.text
                ev_d2 = ev_p2.json()["data"]
                assert all(ev["kb_id"] == kb_alpha for ev in ev_d2["events"])
                assert all(int(ev["seq"]) > ev_d1["next_seq"] for ev in ev_d2["events"])
                all_alpha_events = ev_d1["events"] + ev_d2["events"]
                assert any(ev["dedup_key"] == dead_dedup_key for ev in all_alpha_events)
                assert not any(ev["kb_id"] == kb_bravo for ev in all_alpha_events)

                # bravo 主体仅能拉取 kb_bravo 事件
                ev_bravo = await client.get(
                    "/v1/events?after_seq=0&limit=50&all_authorized=true",
                    headers=bravo_headers,
                )
                assert ev_bravo.status_code == 200, ev_bravo.text
                bravo_events = ev_bravo.json()["data"]["events"]
                assert len(bravo_events) >= 1
                assert all(ev["kb_id"] == kb_bravo for ev in bravo_events)

                # PR12-DOM-002: retrieve_only 凭证亦严禁调用其他变更型 /v1/admin/* 端点
                non_admin_create_kb = await client.post(
                    "/v1/admin/kbs",
                    headers=alpha_a_headers,
                    json={"name": "越权新建知识库", "kb_id": "kb-unauth-create"},
                )
                assert non_admin_create_kb.status_code == 403
                assert non_admin_create_kb.json()["code"] == 40302

        finally:
            await engine.dispose()
            for collection_name in created_collections:
                with contextlib.suppress(Exception):
                    client = vector_store._get_client()
                    if await client.collection_exists(collection_name):
                        await client.delete_collection(collection_name=collection_name)
            await vector_store.close()
            await rustfs.close()
            await _drop_pg_database(db_name)

    asyncio.run(_run())
