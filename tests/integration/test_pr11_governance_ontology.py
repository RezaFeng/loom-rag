# -*- coding: utf-8 -*-
# @Time    : 2026-12-27 02:50:00
# @Author  : yangyuexiong
# @File    : test_pr11_governance_ontology.py
"""PR11 真实 PG + RustFS + Qdrant 知识治理、轻量可执行本体与血缘集成验收（PR11-AC01..AC08）。"""

from __future__ import annotations

import asyncio
import contextlib
import os
import subprocess
import sys
from collections.abc import AsyncGenerator
from datetime import UTC, datetime, timedelta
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
from app.core.enums import AuthMode, DocumentLifecycleStatus, OntologyReviewStatus
from app.integrations.qdrant import QdrantHybridVectorStore
from app.integrations.storage import RustFSClient
from app.integrations.vector_store import HybridVectorStore, VectorCollectionTarget
from app.main import create_app
from app.models.document import KbDocument
from app.models.ontology import KbOntologyRule
from app.ontology.quality_gate import compute_clause_fingerprint
from app.pipelines.templates import DEFAULT_RELEASE_DEFINITION
from app.services.catalog import create_knowledge_base
from app.services.documents.transitions import delete_or_abolish_document
from app.services.evidence.search import execute_retrieval
from app.services.ingestion.worker_runner import run_ingest_worker_job
from app.services.releases.evolution import validate_and_preview_release
from app.services.vocabulary.governance import bootstrap_document_ontology_advisory
from app.services.vocabulary.lexicon import upsert_kb_synonym
from tests.fakes import DeterministicEmbeddingGateway

pytestmark = pytest.mark.skipif(
    os.getenv("KB_RUN_REAL_INTEGRATION") != "1",
    reason="仅在显式开启 KB_RUN_REAL_INTEGRATION=1 的真实 PG + RustFS + Qdrant 集成环境运行",
)

REPO_ROOT = Path(__file__).resolve().parents[2]
PG_HOST = os.getenv("PR11_PG_HOST") or os.getenv("POSTGRESQL_HOSTNAME") or "127.0.0.1"
PG_PORT = int(os.getenv("PR11_PG_PORT") or os.getenv("POSTGRESQL_PORT") or "25432")
PG_USER = os.getenv("PR11_PG_USER") or os.getenv("POSTGRESQL_USERNAME") or "ragpro"
PG_PASSWORD = os.getenv("PR11_PG_PASSWORD") or os.getenv("POSTGRESQL_PASSWORD") or "ragpro_dev_password"
PG_TEST_DB = os.getenv("PR11_PG_DB", "loom_rag_pr11_test")

RUSTFS_ENDPOINT = os.getenv("RUSTFS_ENDPOINT_URL") or "http://127.0.0.1:29000"
RUSTFS_ACCESS_KEY = os.getenv("RUSTFS_ACCESS_KEY") or "ragpro_access_key"
RUSTFS_SECRET_KEY = os.getenv("RUSTFS_SECRET_KEY") or "ragpro_secret_key_change_me"
RUSTFS_REGION = os.getenv("RUSTFS_REGION") or "cn-north-1"
QDRANT_URL = os.getenv("PR11_QDRANT_URL") or os.getenv("QDRANT_URL") or "http://127.0.0.1:26333"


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
    assert proc.returncode == 0, f"alembic upgrade head 失败:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"


def _make_settings(db_name: str) -> BaseConfig:
    return BaseConfig(
        ENV="test",
        DB_BACKEND="postgresql",
        POSTGRESQL_HOSTNAME=PG_HOST,
        POSTGRESQL_PORT=PG_PORT,
        POSTGRESQL_USERNAME=PG_USER,
        POSTGRESQL_PASSWORD=PG_PASSWORD,
        POSTGRESQL_DATABASE=db_name,
        AUTH_MODE=AuthMode.DEV_PASSTHROUGH.value,
        RUSTFS_ENABLED=True,
        RUSTFS_ENDPOINT_URL=RUSTFS_ENDPOINT,
        RUSTFS_ACCESS_KEY=RUSTFS_ACCESS_KEY,
        RUSTFS_SECRET_KEY=RUSTFS_SECRET_KEY,
        RUSTFS_REGION=RUSTFS_REGION,
        QDRANT_ENABLED=True,
        QDRANT_URL=QDRANT_URL,
        REDIS_ENABLED=False,
        MODEL_GATEWAY_BASE_URL="",
        KB_VISION_PROVIDERS=[],
    )


def _headers(tenant_id: str, kb_id: str, *, authorized_kbs: str | None = None, allow_historical: bool = False) -> dict[str, str]:
    hdrs = {
        "X-Tenant-ID": tenant_id,
        "X-KB-ID": kb_id,
        "X-Authorized-KB-IDs": authorized_kbs if authorized_kbs is not None else kb_id,
    }
    if allow_historical:
        hdrs["X-Allow-Historical"] = "true"
    return hdrs


def _build_excel_ledger_bytes() -> bytes:
    from tests.fixtures.office_builders import build_xlsx_bytes

    rows: list[list[object]] = [["asset_code", "station_id", "voltage_kv", "budget_cny"]]
    rows.extend([f"AST-{idx:03d}", f"ST-{'A' if idx % 2 else 'B'}", 110 if idx % 2 else 220, 30000 + idx * 5000] for idx in range(1, 26))
    return build_xlsx_bytes(rows, sheet_name="设备台账")


async def _submit_and_run_worker(
    client: httpx.AsyncClient,
    session_factory: async_sessionmaker[AsyncSession],
    *,
    tenant_id: str,
    kb_id: str,
    title: str,
    content: bytes,
    filename: str,
    mime_type: str,
    client_doc_id: str,
    storage: RustFSClient,
    vector_store: HybridVectorStore,
    model_gateway: DeterministicEmbeddingGateway,
    settings: BaseConfig,
    effective_date: str | None = None,
) -> dict[str, Any]:
    if effective_date:
        resp = await client.post(
            "/v1/documents?wait_timeout_ms=0",
            headers=_headers(tenant_id, kb_id),
            json={
                "title": title,
                "client_doc_id": client_doc_id,
                "mime_type": mime_type,
                "content": content.decode("utf-8"),
                "effective_date": effective_date,
            },
        )
    else:
        form_data: dict[str, str] = {
            "title": title,
            "client_doc_id": client_doc_id,
            "mime_type": mime_type,
            "wait_timeout_ms": "0",
        }
        resp = await client.post(
            "/v1/documents/upload",
            headers=_headers(tenant_id, kb_id),
            data=form_data,
            files={"file": (filename, content, mime_type)},
        )
    assert resp.status_code == 202, f"upload failed: {resp.status_code} {resp.text}"
    sub = resp.json()["data"]
    worker_res = await run_ingest_worker_job(
        session_factory,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=sub["doc_uid"],
        run_uid=sub["run_uid"],
        worker_id="pr11-real-worker",
        storage_client=storage,
        vector_store=vector_store,
        model_gateway=model_gateway,
        settings=settings,
    )
    assert (
        str(worker_res.get("status") or "").upper() in {"SUCCEEDED", "PUBLISHED", "COMPLETED", "PENDING_EFFECTIVE", "ABOLISHED"}
        or worker_res.get("published") is True
    )
    return {**sub, "worker_res": worker_res}


def test_pr11_governance_executable_ontology_end_to_end_real_infra() -> None:
    """PR11-AC01..AC08 全链路真实 PG + RustFS + Qdrant 集成验收。"""

    async def _run() -> None:
        await _recreate_pg_database(PG_TEST_DB)
        _run_alembic_upgrade(PG_TEST_DB)
        settings = _make_settings(PG_TEST_DB)
        engine = create_async_engine(_pg_async_url(PG_TEST_DB), poolclass=NullPool)
        session_factory = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)
        storage = RustFSClient.from_settings(settings)
        vector_store = QdrantHybridVectorStore.from_settings(settings)
        model_gateway = DeterministicEmbeddingGateway()

        tenant_id = "tenant-pr11"
        kb_group = "kb-pr11-group"
        kb_dept = "kb-pr11-dept"
        created_collections: list[str] = [
            VectorCollectionTarget(
                tenant_id=tenant_id,
                kb_id=kb,
                generation=1,
                dimensions=1024,
                model="sparse_local_v1",
                allow_lexical_fallback=True,
            ).collection
            for kb in (kb_group, kb_dept)
        ]

        try:
            async with session_factory() as db:
                await create_knowledge_base(db, tenant_id=tenant_id, kb_id=kb_group, name="集团公共基础库")
                await create_knowledge_base(db, tenant_id=tenant_id, kb_id=kb_dept, name="部门专项业务库")

            app = create_app(settings)

            async def _override_db() -> AsyncGenerator[AsyncSession, None]:
                async with session_factory() as session:
                    yield session

            app.dependency_overrides[get_db_session] = _override_db
            app.state.rustfs_client = storage
            app.state.vector_store = vector_store
            app.state.model_gateway = model_gateway

            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                # -----------------------------------------------------------------
                # PR11-AC01: 主入库秒级 ACTIVE + P2 异步冷启动跳过普通通知 + QualityGate 拦截幻觉 + 默认 ADVISORY
                # -----------------------------------------------------------------
                notice_sub = await _submit_and_run_worker(
                    client,
                    session_factory,
                    tenant_id=tenant_id,
                    kb_id=kb_dept,
                    title="2026年春季放假通知",
                    content="# 放假通知\n\n各位同事，本周五下午放假，请提前安排行程。\n".encode(),
                    filename="notice.md",
                    mime_type="text/markdown",
                    client_doc_id="doc-notice-1",
                    storage=storage,
                    vector_store=vector_store,
                    model_gateway=model_gateway,
                    settings=settings,
                )
                notice_boot = (
                    await client.post(
                        "/v1/ontology/bootstrap",
                        headers=_headers(tenant_id, kb_dept),
                        json={"doc_uid": notice_sub["doc_uid"]},
                    )
                ).json()["data"]
                assert notice_boot["status"] == "SKIPPED"
                assert notice_boot["model_calls"] == 0

                sop_v1_text = (
                    "# 重大架构变更风控规范\n\n"
                    "## 8.1 术语定义\n"
                    "重大架构变更（简称MAC）是指涉及核心拓扑调整的系统变更。\n\n"
                    "## 8.2 信息安全风险评估\n"
                    "重大架构变更后三十日内应当完成全面风险复核，未经安全与审计双部门会签不得发布。\n"
                )
                sop_sub = await _submit_and_run_worker(
                    client,
                    session_factory,
                    tenant_id=tenant_id,
                    kb_id=kb_dept,
                    title="重大架构变更风控规范",
                    content=sop_v1_text.encode("utf-8"),
                    filename="sop_v1.md",
                    mime_type="text/markdown",
                    client_doc_id="doc-sop-arch",
                    storage=storage,
                    vector_store=vector_store,
                    model_gateway=model_gateway,
                    settings=settings,
                )
                sop_doc_uid = sop_sub["doc_uid"]

                # 验证含幻觉无出处候选被 QualityGate 拦截，合法项落为 ADVISORY
                async with session_factory() as db:
                    boot_res = await bootstrap_document_ontology_advisory(
                        db,
                        tenant_id=tenant_id,
                        kb_id=kb_dept,
                        doc_uid=sop_doc_uid,
                        extra_candidates={
                            "concepts": [
                                {
                                    "concept_code": "hallucinated_no_source",
                                    "canonical_label": "无出处幻觉词",
                                    "source_doc_uid": "",
                                    "evidence_refs": [],
                                },
                            ],
                        },
                    )
                assert boot_res["status"] == "COMPLETED"
                assert boot_res["default_review_status"] == OntologyReviewStatus.ADVISORY.value
                assert boot_res["persisted_concepts"] >= 1
                assert boot_res["persisted_rules"] >= 1
                assert any(r["item_code"] == "hallucinated_no_source" for r in boot_res["rejections"])

                # -----------------------------------------------------------------
                # PR11-AC02 + AC03 + AC08:
                # 1) 模块只读继承 + 授权裁剪 + 细则覆盖总则 + 同级双出处冲突
                # 2) kb_search 下发 certified_terms & matched_processes
                # 3) MCP 第6工具 kb_verify_process & REST /v1/ontology/verify
                # 4) 未审核规则不能生效，ADVISORY 永不返回 BLOCKED
                # -----------------------------------------------------------------
                # 集团公共库登记通用流程与总则（precedence=10）
                group_concept_resp = await client.post(
                    "/v1/ontology/concepts",
                    headers=_headers(tenant_id, kb_group),
                    json={
                        "concept_code": "group_change_policy",
                        "canonical_label": "集团变更总则",
                        "review_status": "APPROVED",
                    },
                )
                assert group_concept_resp.status_code == 201
                group_concept_uid = group_concept_resp.json()["data"]["concept_uid"]

                group_proc_resp = await client.post(
                    "/v1/ontology/processes",
                    headers=_headers(tenant_id, kb_group),
                    json={
                        "process_code": "group_base_review",
                        "name": "集团基础复核流程",
                        "stages": [{"code": "init"}, {"code": "done"}],
                        "transitions": [{"from_stage": "init", "action": "approve", "to_stage": "done"}],
                        "review_status": "ENFORCED",
                        "admin_confirmed": True,
                        "evidence_refs": ["g-c1"],
                    },
                )
                assert group_proc_resp.status_code == 201

                group_rule_resp = await client.post(
                    "/v1/ontology/rules",
                    headers=_headers(tenant_id, kb_group),
                    json={
                        "process_code": "arch_change_risk_review",
                        "rule_code": "group-15d-limit",
                        "doc_uid": sop_doc_uid,
                        "subject_ref": "集团总则第1条",
                        "target_concept_uid": group_concept_uid,
                        "expression": "days_since_change <= 15",
                        "precedence": 10,
                        "evidence_refs": ["group-c1"],
                        "review_status": "ENFORCED",
                        "admin_confirmed": True,
                    },
                )
                assert group_rule_resp.status_code == 201

                # 部门库声明只读继承集团公共库
                mod_resp = await client.post(
                    "/v1/ontology/modules",
                    headers=_headers(tenant_id, kb_dept),
                    json={
                        "module_code": "arch_governance",
                        "name": "架构变更治理模块",
                        "inherited_kb_ids": [kb_group],
                        "review_status": "ENFORCED",
                    },
                )
                assert mod_resp.status_code == 201

                # 部门库尝试未审核直接写 ENFORCED 规则必须被 403 拒绝（PR11-AC08）
                dept_concept_resp = await client.post(
                    "/v1/ontology/concepts",
                    headers=_headers(tenant_id, kb_dept),
                    json={
                        "concept_code": "major_arch_change",
                        "canonical_label": "重大架构变更",
                        "review_status": "APPROVED",
                    },
                )
                assert dept_concept_resp.status_code == 201
                dept_concept_uid = dept_concept_resp.json()["data"]["concept_uid"]

                unreviewed_enforced = await client.post(
                    "/v1/ontology/rules",
                    headers=_headers(tenant_id, kb_dept),
                    json={
                        "process_code": "arch_change_risk_review",
                        "rule_code": "bypass-rule",
                        "doc_uid": sop_doc_uid,
                        "subject_ref": "绕过审核规则",
                        "target_concept_uid": dept_concept_uid,
                        "expression": "days_since_change <= 1",
                        "review_status": "ENFORCED",
                        "admin_confirmed": False,
                    },
                )
                assert unreviewed_enforced.status_code == 403

                # 写入 CANDIDATE 草稿规则：严禁在 verify 中生效（PR11-AC08）
                draft_rule_resp = await client.post(
                    "/v1/ontology/rules",
                    headers=_headers(tenant_id, kb_dept),
                    json={
                        "process_code": "arch_change_risk_review",
                        "rule_code": "draft-never-active",
                        "doc_uid": sop_doc_uid,
                        "subject_ref": "未审核草案",
                        "target_concept_uid": dept_concept_uid,
                        "expression": "days_since_change <= 0",
                        "precedence": 999,
                        "evidence_refs": ["draft-c1"],
                        "review_status": "CANDIDATE",
                    },
                )
                assert draft_rule_resp.status_code == 201
                draft_rule_uid = draft_rule_resp.json()["data"]["rule_uid"]

                # 写入跨文档子流程 + 主流程（含多部门并行会签 AND 前置 + sub_process_ref）
                sub_proc_resp = await client.post(
                    "/v1/ontology/processes",
                    headers=_headers(tenant_id, kb_dept),
                    json={
                        "process_code": "vendor_security_sub",
                        "name": "跨文档第三方安全评估子流程",
                        "stages": [{"code": "check"}],
                        "required_slots": ["vendor_scan_passed"],
                        "source_doc_uid": sop_doc_uid,
                        "evidence_refs": ["sub-c1"],
                        "review_status": "ENFORCED",
                        "admin_confirmed": True,
                    },
                )
                assert sub_proc_resp.status_code == 201

                main_proc_resp = await client.post(
                    "/v1/ontology/processes",
                    headers=_headers(tenant_id, kb_dept),
                    json={
                        "process_code": "arch_change_risk_review",
                        "name": "重大架构变更风险复核流程",
                        "stages": [{"code": "risk_assessed"}, {"code": "committee_approved"}],
                        "transitions": [
                            {
                                "from_stage": "risk_assessed",
                                "action": "approve_release",
                                "to_stage": "committee_approved",
                                "countersign_slots": ["security_review_passed", "audit_review_passed"],
                                "required_approval_roles": ["security_committee"],
                                "sub_process_ref": "vendor_security_sub",
                            },
                        ],
                        "required_slots": ["days_since_change"],
                        "sub_process_refs": ["vendor_security_sub"],
                        "source_doc_uid": sop_doc_uid,
                        "evidence_refs": ["c1"],
                        "review_status": "ENFORCED",
                        "admin_confirmed": True,
                    },
                )
                assert main_proc_resp.status_code == 201

                # 部门细则（precedence=100）覆盖集团总则（precedence=10）
                clause_82_text = "重大架构变更后三十日内应当完成全面风险复核，未经安全与审计双部门会签不得发布。"
                clause_81_text = "重大架构变更（简称MAC）是指涉及核心拓扑调整的系统变更。"
                dept_rule_82 = (
                    await client.post(
                        "/v1/ontology/rules",
                        headers=_headers(tenant_id, kb_dept),
                        json={
                            "process_code": "arch_change_risk_review",
                            "rule_code": "dept-30d-rule",
                            "doc_uid": sop_doc_uid,
                            "doc_version": 1,
                            "node_id": "clause-8-2",
                            "subject_ref": "8.2 信息安全风险评估",
                            "target_concept_uid": dept_concept_uid,
                            "expression": "days_since_change <= 30",
                            "precedence": 100,
                            "evidence_refs": ["c1"],
                            "source_clause_fingerprint": compute_clause_fingerprint(clause_82_text),
                            "review_status": "ENFORCED",
                            "admin_confirmed": True,
                        },
                    )
                ).json()["data"]
                dept_rule_81 = (
                    await client.post(
                        "/v1/ontology/rules",
                        headers=_headers(tenant_id, kb_dept),
                        json={
                            "process_code": "arch_change_risk_review",
                            "rule_code": "dept-stable-rule",
                            "doc_uid": sop_doc_uid,
                            "doc_version": 1,
                            "node_id": "clause-8-1",
                            "subject_ref": "8.1 术语定义",
                            "target_concept_uid": dept_concept_uid,
                            "expression": "days_since_change >= 0",
                            "precedence": 100,
                            "evidence_refs": ["c0"],
                            "source_clause_fingerprint": compute_clause_fingerprint(clause_81_text),
                            "review_status": "ENFORCED",
                            "admin_confirmed": True,
                        },
                    )
                ).json()["data"]

                # 验证授权裁剪：未授权 kb_group 时，kb_dept 不可见 kb_group 的 group_base_review（PR11-AC03）
                no_group_procs = (
                    await client.get(
                        "/v1/ontology/processes",
                        headers=_headers(tenant_id, kb_dept, authorized_kbs=kb_dept),
                    )
                ).json()["data"]["items"]
                assert "group_base_review" not in {p["process_code"] for p in no_group_procs}

                async with session_factory() as db:
                    from app.services.vocabulary.governance import list_ontology_processes

                    with_group_procs = (
                        await list_ontology_processes(
                            db,
                            tenant_id=tenant_id,
                            kb_id=kb_dept,
                            authorized_kb_ids=frozenset({kb_dept, kb_group}),
                        )
                    )["items"]
                assert "group_base_review" in {p["process_code"] for p in with_group_procs}

                # 验证 MCP tools/list 返回 6 工具（含 kb_verify_process，严禁 kb_list_docs）
                mcp_url = f"/mcp?kb_ids={kb_dept},{kb_group}"
                mcp_list = await client.post(
                    mcp_url,
                    headers={"X-Tenant-ID": tenant_id, "X-KB-ID": kb_dept},
                    json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"},
                )
                tool_names = [t["name"] for t in mcp_list.json()["result"]["tools"]]
                assert len(tool_names) == 6
                assert "kb_verify_process" in tool_names
                assert "kb_list_docs" not in tool_names

                # 验证 MCP kb_search 自动下发 certified_terms 和 matched_processes（PR11-AC02）
                mcp_search = await client.post(
                    mcp_url,
                    headers={"X-Tenant-ID": tenant_id, "X-KB-ID": kb_dept},
                    json={
                        "jsonrpc": "2.0",
                        "id": 2,
                        "method": "tools/call",
                        "params": {
                            "name": "kb_search",
                            "arguments": {"query": "重大架构变更 风险复核", "kb_ids": [kb_dept], "top_k": 5},
                        },
                    },
                )
                search_sc = mcp_search.json()["result"]["structuredContent"]
                assert any(t["pref_label"] == "重大架构变更" for t in search_sc["certified_terms"])
                assert any(p["process_code"] == "arch_change_risk_review" for p in search_sc["matched_processes"])

                # 验证 MCP kb_verify_process：
                # a) 部门细则（<=30天）覆盖集团总则（<=15天），20天仍走 REQUIRES_APPROVAL 且未审核草案未生效
                mcp_verify = await client.post(
                    mcp_url,
                    headers={"X-Tenant-ID": tenant_id, "X-KB-ID": kb_dept},
                    json={
                        "jsonrpc": "2.0",
                        "id": 3,
                        "method": "tools/call",
                        "params": {
                            "name": "kb_verify_process",
                            "arguments": {
                                "kb_ids": [kb_dept],
                                "process_code": "arch_change_risk_review",
                                "current_stage": "risk_assessed",
                                "proposed_action": "approve_release",
                                "actor_role": "release_manager",
                                "facts": {
                                    "days_since_change": 20,
                                    "security_review_passed": True,
                                    "audit_review_passed": True,
                                    "vendor_scan_passed": True,
                                },
                            },
                        },
                    },
                )
                verify_sc = mcp_verify.json()["result"]["structuredContent"]
                assert verify_sc["verdict"] == "REQUIRES_APPROVAL"
                assert verify_sc["required_approval_roles"] == ["security_committee"]
                assert verify_sc["audit_id"]
                assert verify_sc["latency_ms"] < 50.0
                assert draft_rule_uid not in verify_sc["matched_rule_uids"]
                assert any(e.get("result") == "OVERRIDDEN_BY_HIGHER_PRECEDENCE" for e in verify_sc["explain"])

                # b) 缺参返回 NEEDS_INPUT
                verify_needs = (
                    await client.post(
                        "/v1/ontology/verify",
                        headers=_headers(tenant_id, kb_dept),
                        json={
                            "process_code": "arch_change_risk_review",
                            "current_stage": "risk_assessed",
                            "proposed_action": "approve_release",
                            "facts": {"days_since_change": 20, "security_review_passed": True},
                        },
                    )
                ).json()["data"]
                assert verify_needs["verdict"] == "NEEDS_INPUT"
                assert "audit_review_passed" in verify_needs["missing_slots"]

                # c) 违规返回 BLOCKED
                verify_blocked = (
                    await client.post(
                        "/v1/ontology/verify",
                        headers=_headers(tenant_id, kb_dept),
                        json={
                            "process_code": "arch_change_risk_review",
                            "current_stage": "risk_assessed",
                            "proposed_action": "approve_release",
                            "facts": {
                                "days_since_change": 45,
                                "security_review_passed": True,
                                "audit_review_passed": True,
                                "vendor_scan_passed": True,
                            },
                        },
                    )
                ).json()["data"]
                assert verify_blocked["verdict"] == "BLOCKED"
                blocked_audit_id = verify_blocked["audit_id"]

                # -----------------------------------------------------------------
                # PR11-AC04: 审计异议 -> 不改线上 -> Golden 回归冲突拦截 -> 100% 全绿发布 ENFORCED + 一键回滚
                # -----------------------------------------------------------------
                # 登记历史 Golden 回归用例（20天应为 REQUIRES_APPROVAL）
                gc_resp = await client.post(
                    "/v1/ontology/golden-cases",
                    headers=_headers(tenant_id, kb_dept),
                    json={
                        "process_code": "arch_change_risk_review",
                        "proposed_action": "approve_release",
                        "current_stage": "risk_assessed",
                        "input_facts": {
                            "days_since_change": 20,
                            "security_review_passed": True,
                            "audit_review_passed": True,
                            "vendor_scan_passed": True,
                        },
                        "expected_verdict": "REQUIRES_APPROVAL",
                    },
                )
                assert gc_resp.status_code == 201

                # 上报异议：严禁直接修改线上本体
                disp_resp = await client.post(
                    f"/v1/ontology/audits/{blocked_audit_id}/dispute",
                    headers=_headers(tenant_id, kb_dept),
                    json={"reason": "应急演练豁免场景误拦截", "expected_verdict": "REQUIRES_APPROVAL"},
                )
                assert disp_resp.status_code == 200
                assert disp_resp.json()["data"]["live_ontology_mutated"] is False

                # 模拟破坏历史 Golden 用例的错误补丁（将阈值改为 <= 10 天）-> 必须被 409/40940 阻断发布！
                bad_publish = await client.post(
                    f"/v1/ontology/audits/{blocked_audit_id}/patch/publish",
                    headers=_headers(tenant_id, kb_dept),
                    json={
                        "patch_ops": [
                            {"op": "update_rule", "rule_uid": dept_rule_82["rule_uid"], "expression": "days_since_change <= 10"},
                        ],
                        "admin_confirmed": True,
                    },
                )
                assert bad_publish.status_code == 409

                # 模拟合法补丁（追加应急演练例外 + 放宽至 60 天）-> 100% Golden 通过后原子发布 ENFORCED 并生成快照
                good_publish = await client.post(
                    f"/v1/ontology/audits/{blocked_audit_id}/patch/publish",
                    headers=_headers(tenant_id, kb_dept),
                    json={
                        "patch_ops": [
                            {
                                "op": "update_rule",
                                "rule_uid": dept_rule_82["rule_uid"],
                                "expression": "days_since_change <= 60",
                                "review_status": "ENFORCED",
                            },
                        ],
                        "expected_verdict": "REQUIRES_APPROVAL",
                        "admin_confirmed": True,
                    },
                )
                assert good_publish.status_code == 200
                pub_data = good_publish.json()["data"]
                assert pub_data["published"] is True
                snapshot_id = pub_data["snapshot_id"]

                # 发布后 45 天变为 REQUIRES_APPROVAL
                after_pub = (
                    await client.post(
                        "/v1/ontology/verify",
                        headers=_headers(tenant_id, kb_dept),
                        json={
                            "process_code": "arch_change_risk_review",
                            "current_stage": "risk_assessed",
                            "proposed_action": "approve_release",
                            "facts": {
                                "days_since_change": 45,
                                "security_review_passed": True,
                                "audit_review_passed": True,
                                "vendor_scan_passed": True,
                            },
                        },
                    )
                ).json()["data"]
                assert after_pub["verdict"] == "REQUIRES_APPROVAL"

                # 一键回滚快照：恢复回 <=30 天（45天重新 BLOCKED）且恢复 Golden 基线
                rb_resp = await client.post(
                    f"/v1/ontology/snapshots/{snapshot_id}/rollback",
                    headers=_headers(tenant_id, kb_dept),
                )
                assert rb_resp.status_code == 200
                assert rb_resp.json()["data"]["rolled_back"] is True
                assert rb_resp.json()["data"]["disabled_golden_cases"] == 1

                after_rb = (
                    await client.post(
                        "/v1/ontology/verify",
                        headers=_headers(tenant_id, kb_dept),
                        json={
                            "process_code": "arch_change_risk_review",
                            "current_stage": "risk_assessed",
                            "proposed_action": "approve_release",
                            "facts": {
                                "days_since_change": 45,
                                "security_review_passed": True,
                                "audit_review_passed": True,
                                "vendor_scan_passed": True,
                            },
                        },
                    )
                ).json()["data"]
                assert after_rb["verdict"] == "BLOCKED"

                # -----------------------------------------------------------------
                # PR11-AC05: 文档 v1 -> v2 局部修改第 8.2 条 -> 未变条款继承 ENFORCED，已变条款降 ADVISORY + v2 草案；删除同事务停用
                # -----------------------------------------------------------------
                sop_v2_text = (
                    "# 重大架构变更风控规范\n\n"
                    "## 8.1 术语定义\n"
                    "重大架构变更（简称MAC）是指涉及核心拓扑调整的系统变更。\n\n"
                    "## 8.2 信息安全风险评估\n"
                    "重大架构变更后十五日内应当完成全面风险复核，并由首席安全官复签。\n"
                )
                await _submit_and_run_worker(
                    client,
                    session_factory,
                    tenant_id=tenant_id,
                    kb_id=kb_dept,
                    title="重大架构变更风控规范",
                    content=sop_v2_text.encode("utf-8"),
                    filename="sop_v2.md",
                    mime_type="text/markdown",
                    client_doc_id="doc-sop-arch",
                    storage=storage,
                    vector_store=vector_store,
                    model_gateway=model_gateway,
                    settings=settings,
                )
                async with session_factory() as db:
                    r81 = (await db.execute(select(KbOntologyRule).where(KbOntologyRule.rule_uid == dept_rule_81["rule_uid"]))).scalar_one()
                    r82 = (await db.execute(select(KbOntologyRule).where(KbOntologyRule.rule_uid == dept_rule_82["rule_uid"]))).scalar_one()
                    v2_drafts = list(
                        (
                            await db.execute(
                                select(KbOntologyRule).where(
                                    KbOntologyRule.doc_uid == sop_doc_uid,
                                    KbOntologyRule.doc_version == 2,
                                    KbOntologyRule.review_status == OntologyReviewStatus.ADVISORY.value,
                                ),
                            )
                        )
                        .scalars()
                        .all(),
                    )
                assert r81.review_status == OntologyReviewStatus.ENFORCED.value
                assert int(r81.doc_version) == 2
                assert r82.review_status == OntologyReviewStatus.ADVISORY.value
                assert len(v2_drafts) >= 1

                # 删除/废止文档：同事务停用关联规则与流程
                async with session_factory() as db:
                    await delete_or_abolish_document(
                        db,
                        tenant_id=tenant_id,
                        kb_id=kb_dept,
                        doc_uid=sop_doc_uid,
                        target_status=DocumentLifecycleStatus.ABOLISHED,
                        actor="pr11-admin",
                        is_admin=True,
                        reason="规程废止",
                    )
                    r81_after = (await db.execute(select(KbOntologyRule).where(KbOntologyRule.rule_uid == dept_rule_81["rule_uid"]))).scalar_one()
                    assert r81_after.review_status == OntologyReviewStatus.SUPERSEDED.value

                # -----------------------------------------------------------------
                # PR11-AC06: SUPERSEDES 阻止旧标准乱序复活 + 未来生效 + AMENDS 联带召回与宿主废止级联
                # -----------------------------------------------------------------
                # 先导入新标准声明替代旧标准 STD-2020-001
                new_std = await _submit_and_run_worker(
                    client,
                    session_factory,
                    tenant_id=tenant_id,
                    kb_id=kb_dept,
                    title="STD-2026-001 新版安全规范",
                    content="# STD-2026-001\n\n本标准自发布之日起替代 STD-2020-001，规定零信任访问控制要求。\n".encode(),
                    filename="std_2026.md",
                    mime_type="text/markdown",
                    client_doc_id="std-2026-001",
                    storage=storage,
                    vector_store=vector_store,
                    model_gateway=model_gateway,
                    settings=settings,
                )
                # 注册 SUPERSEDES 血缘（基于 kb_doc_references）
                sup_resp = await client.post(
                    "/v1/admin/tombstones",
                    headers=_headers(tenant_id, kb_dept),
                    json={
                        "target_std_key": "STD-2020-001",
                        "declared_by_doc_uid": new_std["doc_uid"],
                        "rel_type": "SUPERSEDES",
                    },
                )
                assert sup_resp.status_code in {200, 201}

                # 乱序晚到导入旧标准 STD-2020-001：必须被 SUPERSEDES 阻止复活且现行模式零命中
                old_std = await _submit_and_run_worker(
                    client,
                    session_factory,
                    tenant_id=tenant_id,
                    kb_id=kb_dept,
                    title="STD-2020-001 旧版安全规范",
                    content="# STD-2020-001\n\n旧版废弃哨兵条款 OLD_ABOLISHED_SENTINEL_2020。\n".encode(),
                    filename="std_2020.md",
                    mime_type="text/markdown",
                    client_doc_id="std-2020-001",
                    storage=storage,
                    vector_store=vector_store,
                    model_gateway=model_gateway,
                    settings=settings,
                )
                async with session_factory() as db:
                    old_doc = (await db.execute(select(KbDocument).where(KbDocument.doc_uid == old_std["doc_uid"]))).scalar_one()
                    assert old_doc.lifecycle_status == DocumentLifecycleStatus.ABOLISHED.value
                    old_search = await execute_retrieval(
                        db,
                        tenant_id=tenant_id,
                        kb_id=kb_dept,
                        query="OLD_ABOLISHED_SENTINEL_2020",
                        top_k=5,
                        vector_store=vector_store,
                        model_gateway=model_gateway,
                        settings=settings,
                    )
                    assert all(ev.get("doc_uid") != old_std["doc_uid"] for ev in (old_search.get("evidences") or []))

                # 未来生效标准测试
                future_date = (datetime.now(UTC).date() + timedelta(days=30)).isoformat()
                future_sub = await _submit_and_run_worker(
                    client,
                    session_factory,
                    tenant_id=tenant_id,
                    kb_id=kb_dept,
                    title="STD-2027-FUTURE 未来标准",
                    content="# STD-2027-FUTURE\n\n未来生效专用哨兵条款 FUTURE_SENTINEL_2027。\n".encode(),
                    filename="std_future.md",
                    mime_type="text/markdown",
                    client_doc_id="std-2027-future",
                    storage=storage,
                    vector_store=vector_store,
                    model_gateway=model_gateway,
                    settings=settings,
                    effective_date=future_date,
                )
                async with session_factory() as db:
                    f_doc = (await db.execute(select(KbDocument).where(KbDocument.doc_uid == future_sub["doc_uid"]))).scalar_one()
                    assert f_doc.lifecycle_status == DocumentLifecycleStatus.PENDING_EFFECTIVE.value

                # -----------------------------------------------------------------
                # PR11-AC07: 查询期同义词零重建生效 + kb_query_table 本体连接键/单位校验 + PR09 预览联动
                # -----------------------------------------------------------------
                # 上传结构化台账 Excel
                excel_sub = await _submit_and_run_worker(
                    client,
                    session_factory,
                    tenant_id=tenant_id,
                    kb_id=kb_dept,
                    title="核心设备台账",
                    content=_build_excel_ledger_bytes(),
                    filename="ledger.xlsx",
                    mime_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                    client_doc_id="doc-excel-ledger",
                    storage=storage,
                    vector_store=vector_store,
                    model_gateway=model_gateway,
                    settings=settings,
                )
                tables_resp = await client.get(
                    "/v1/tables",
                    headers=_headers(tenant_id, kb_dept),
                    params={"doc_uid": excel_sub["doc_uid"]},
                )
                assert tables_resp.status_code == 200
                tables_data = tables_resp.json()["data"]
                table_items = tables_data["items"] if isinstance(tables_data, dict) else tables_data
                table_uid = table_items[0]["table_uid"]

                # 登记合法本体关联边 (asset -> station, join_keys=["station_id"])
                link_resp = await client.post(
                    "/v1/ontology/links",
                    headers=_headers(tenant_id, kb_dept),
                    json={
                        "source_type": "asset",
                        "relation": "LOCATED_AT",
                        "target_type": "station",
                        "join_keys": ["station_id"],
                        "review_status": "ENFORCED",
                    },
                )
                assert link_resp.status_code == 201

                # 合法跨表连接键通过 kb_query_table
                ok_tbl = await client.post(
                    "/mcp",
                    headers=_headers(tenant_id, kb_dept),
                    json={
                        "jsonrpc": "2.0",
                        "id": 10,
                        "method": "tools/call",
                        "params": {
                            "name": "kb_query_table",
                            "arguments": {
                                "table_uid": table_uid,
                                "join": {"source_type": "asset", "target_type": "station", "join_keys": ["station_id"]},
                                "limit": 10,
                            },
                        },
                    },
                )
                assert ok_tbl.json()["result"]["isError"] is False

                # 非法跨表连接键被本体校验拒绝（422 / 42240）
                bad_tbl = await client.post(
                    "/mcp",
                    headers=_headers(tenant_id, kb_dept),
                    json={
                        "jsonrpc": "2.0",
                        "id": 11,
                        "method": "tools/call",
                        "params": {
                            "name": "kb_query_table",
                            "arguments": {
                                "table_uid": table_uid,
                                "join": {"source_type": "asset", "target_type": "station", "join_keys": ["budget_cny"]},
                                "limit": 10,
                            },
                        },
                    },
                )
                assert bad_tbl.json()["result"]["isError"] is True
                assert bad_tbl.json()["result"]["structuredContent"]["custom_code"] == 42240

                # 查询期同义词扩展（零索引重建）+ PR09 变更影响预览（仅改 synonyms -> REUSE_INDEX, requires_new_generation=False）
                async with session_factory() as db:
                    await upsert_kb_synonym(
                        db,
                        tenant_id=tenant_id,
                        kb_id=kb_dept,
                        canonical_term="零信任访问控制",
                        aliases=["ZTNA_ALIAS_TERM"],
                    )
                    ret_syn = await execute_retrieval(
                        db,
                        tenant_id=tenant_id,
                        kb_id=kb_dept,
                        query="ZTNA_ALIAS_TERM",
                        top_k=5,
                        vector_store=vector_store,
                        model_gateway=model_gateway,
                        settings=settings,
                    )
                    assert len(ret_syn.get("evidences") or []) >= 1

                    candidate_def = {
                        **DEFAULT_RELEASE_DEFINITION,
                        "synonyms": {"零信任访问控制": ["ZTNA_ALIAS_TERM"]},
                    }
                    preview = await validate_and_preview_release(
                        db,
                        tenant_id=tenant_id,
                        kb_id=kb_dept,
                        candidate_definition=candidate_def,
                    )
                    assert preview["valid"] is True
                    impact = preview["impact"]
                    assert impact["recompute_scope"] == "REUSE_INDEX"
                    assert impact["requires_new_generation"] is False
        finally:
            for collection_name in created_collections:
                with contextlib.suppress(Exception):
                    client = vector_store._get_client()
                    if await client.collection_exists(collection_name):
                        await client.delete_collection(collection_name=collection_name)
            with contextlib.suppress(Exception):
                await vector_store.close()
            with contextlib.suppress(Exception):
                await storage.close()
            await engine.dispose()
            await _drop_pg_database(PG_TEST_DB)

    asyncio.run(_run())
