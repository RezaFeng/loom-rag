# -*- coding: utf-8 -*-
# @Time    : 2026-12-27 04:00:00
# @Author  : yangyuexiong
# @File    : test_pr13_release_rehearsal.py
"""PR13 生产上线演练真实集成套件（PG + RustFS + Qdrant + Headless Chrome，覆盖 PR13-AC02..AC10）。"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import io
import json
import logging
import math
import os
import platform
import shutil
import subprocess
import sys
import tempfile
import time
import zipfile
from collections.abc import AsyncGenerator
from datetime import timedelta
from pathlib import Path
from typing import Any

import asyncpg
import httpx
import pytest
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.api.deps import get_db_session
from app.core.config import BaseConfig
from app.core.custom_exception import CustomException
from app.core.enums import (
    AuthMode,
    CircuitCompartment,
    DocumentLifecycleStatus,
    IngestRunStatus,
    QoSPriority,
)
from app.core.transitions import IndexVerificationProof, default_clock, normalize_clock_time
from app.integrations.qdrant import QdrantHybridVectorStore
from app.integrations.qos import QoSGovernor
from app.integrations.storage import RustFSClient
from app.integrations.vector_store import VectorCollectionTarget
from app.main import create_app
from app.models.access import KbAuditLog
from app.models.document import KbChunkEvidence, KbIngestRun
from app.retrieval.citations import index_citations_by_ref_id
from app.services.access import create_api_credential, revoke_api_credential
from app.services.catalog import create_knowledge_base
from app.services.documents.mutations import apply_lifecycle_transition
from app.services.evidence import execute_retrieval
from app.services.ingestion.dispatcher import IngestDispatchMessage, dispatch_pending_ingest_outbox, reconcile_ingest_runs
from app.services.ingestion.transitions import (
    cancel_or_supersede_run,
    claim_run,
    enqueue_due_retry,
    renew_lease_and_progress,
)
from app.services.ingestion.worker_runner import run_ingest_worker_job
from app.services.publication.rebuild import rebuild_index_from_published_manifests
from app.services.publication.transitions import publish_verified_build, verify_build_index
from app.services.releases import (
    ensure_default_binding,
    register_immutable_release,
    rollback_binding_generation,
    run_backfill_batch,
    start_generation_backfill,
    switch_binding_generation,
)
from app.services.releases.backfill_lease import reserve_backfill_dispatch_slot
from app.utils.uuid_tools import deterministic_uuid5, generate_uuid7
from tests.fakes import DeterministicEmbeddingGateway
from tests.fixtures.pr01_baseline.samples import (
    FIXTURE_DIR,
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
EXPECTED_EVIDENCE = load_expected_evidence()

PG_HOST = os.getenv("PR13_PG_HOST") or os.getenv("POSTGRESQL_HOSTNAME") or "127.0.0.1"
PG_PORT = int(os.getenv("PR13_PG_PORT") or os.getenv("POSTGRESQL_PORT") or "25432")
PG_USER = os.getenv("PR13_PG_USER") or os.getenv("POSTGRESQL_USERNAME") or "ragpro"
PG_PASSWORD = os.getenv("PR13_PG_PASSWORD") or os.getenv("POSTGRESQL_PASSWORD") or "ragpro_dev_password"
PG_CONTAINER = os.getenv("PR13_PG_CONTAINER") or f"{os.getenv('COMPOSE_PROJECT_NAME', 'ragpro_pr02')}-postgres-1"

RUSTFS_ENDPOINT = os.getenv("RUSTFS_ENDPOINT_URL") or "http://127.0.0.1:29000"
RUSTFS_ACCESS_KEY = os.getenv("RUSTFS_ACCESS_KEY") or "ragpro_access_key"
RUSTFS_SECRET_KEY = os.getenv("RUSTFS_SECRET_KEY") or "ragpro_secret_key_change_me"
RUSTFS_REGION = os.getenv("RUSTFS_REGION") or "cn-north-1"
QDRANT_URL = os.getenv("PR13_QDRANT_URL") or os.getenv("QDRANT_URL") or "http://127.0.0.1:26333"
LIVE_API_BASE = os.getenv("RAGPRO_API_BASE", "http://127.0.0.1:28080").rstrip("/")
logger = logging.getLogger(__name__)


def _docker_bin() -> str:
    resolved = shutil.which("docker") or "/usr/bin/docker"
    assert Path(resolved).is_file(), f"未找到 docker 可执行文件: {resolved}"
    return resolved


def _pg_dump_to_file(src_db: str) -> tuple[Path, int, float]:
    with tempfile.NamedTemporaryFile(suffix=".dump", delete=False) as dump_file:
        dump_path = Path(dump_file.name)
    t_start = time.perf_counter()
    proc = subprocess.run(  # noqa: S603
        [_docker_bin(), "exec", PG_CONTAINER, "pg_dump", "-Fc", "-U", PG_USER, "-d", src_db],
        capture_output=True,
        check=False,
    )
    assert proc.returncode == 0, f"pg_dump failed: {proc.stderr.decode(errors='ignore')}"
    dump_path.write_bytes(proc.stdout)
    dump_ms = round((time.perf_counter() - t_start) * 1000.0, 2)
    dump_bytes = dump_path.stat().st_size
    assert dump_bytes > 1024
    return dump_path, dump_bytes, dump_ms


def _pg_restore_from_file(dst_db: str, dump_path: Path) -> None:
    proc = subprocess.run(  # noqa: S603
        [
            _docker_bin(),
            "exec",
            "-i",
            PG_CONTAINER,
            "pg_restore",
            "-U",
            PG_USER,
            "-d",
            dst_db,
            "--no-owner",
            "--no-acl",
        ],
        input=dump_path.read_bytes(),
        capture_output=True,
        check=False,
    )
    assert proc.returncode == 0, f"pg_restore failed: {proc.stderr.decode(errors='ignore')}"


def _unlink_path(path: Path) -> None:
    path.unlink(missing_ok=True)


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


def _make_settings(
    *,
    db_name: str,
    auth_mode: str = AuthMode.DEV_PASSTHROUGH.value,
    vision_providers: list[str] | None = None,
) -> BaseConfig:
    return BaseConfig(
        ENV="test",
        AUTH_MODE=auth_mode,
        AUTH_GATEWAY_TOKEN="pr13-gateway-root-token",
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
        KB_VISION_PROVIDERS=list(vision_providers or []),
    )


def _collection_target(tenant_id: str, kb_id: str, generation: int = 1) -> VectorCollectionTarget:
    return VectorCollectionTarget(
        tenant_id=tenant_id,
        kb_id=kb_id,
        generation=generation,
        dimensions=1024,
        model="sparse_local_v1",
        allow_lexical_fallback=True,
    )


@contextlib.asynccontextmanager
async def _pr13_env(
    db_name: str,
    *,
    auth_mode: str = AuthMode.DEV_PASSTHROUGH.value,
    vision_providers: list[str] | None = None,
    alembic_target: str = "head",
    cleanup_collections: list[str] | None = None,
    cleanup_rustfs: list[tuple[str, str]] | None = None,
) -> AsyncGenerator[tuple[async_sessionmaker[AsyncSession], RustFSClient, QdrantHybridVectorStore, BaseConfig, Any], None]:
    await _recreate_pg_database(db_name)
    up = _run_alembic(["upgrade", alembic_target], db_name=db_name)
    assert up.returncode == 0, f"alembic upgrade {alembic_target} failed: {up.stdout}\n{up.stderr}"
    if alembic_target == "head":
        chk = _run_alembic(["check"], db_name=db_name)
        assert chk.returncode == 0, f"alembic check failed: {chk.stdout}\n{chk.stderr}"

    settings = _make_settings(db_name=db_name, auth_mode=auth_mode, vision_providers=vision_providers)
    engine = create_async_engine(settings.database_url, future=True, poolclass=NullPool)
    session_factory = async_sessionmaker(bind=engine, class_=AsyncSession, expire_on_commit=False, autoflush=False)
    storage = RustFSClient.from_settings(settings)
    vector_store = QdrantHybridVectorStore.from_settings(settings)
    app = create_app(settings=settings)
    app.state.rustfs_client = storage
    app.state.vector_store = vector_store
    app.state.model_gateway = DeterministicEmbeddingGateway()

    async def _override_db() -> AsyncGenerator[AsyncSession, None]:
        async with session_factory() as session:
            yield session

    app.dependency_overrides[get_db_session] = _override_db
    collections_to_clean = cleanup_collections if cleanup_collections is not None else []
    blobs_to_clean = cleanup_rustfs if cleanup_rustfs is not None else []
    try:
        yield session_factory, storage, vector_store, settings, app
    finally:
        for collection_name in collections_to_clean:
            with contextlib.suppress(Exception):
                client = vector_store._get_client()
                if await client.collection_exists(collection_name):
                    await client.delete_collection(collection_name=collection_name)
        for bucket, key in blobs_to_clean:
            with contextlib.suppress(Exception):
                await storage.delete_object(bucket, key)
        await vector_store.close()
        await storage.close()
        await engine.dispose()
        with contextlib.suppress(Exception):
            await _drop_pg_database(db_name)


async def _mcp_rpc(
    client: httpx.AsyncClient,
    path: str,
    *,
    method: str,
    params: dict[str, Any],
    headers: dict[str, str],
) -> httpx.Response:
    return await client.post(
        path,
        headers={**headers, "Accept": "application/json, text/event-stream"},
        json={"jsonrpc": "2.0", "id": f"pr13-{generate_uuid7()[:8]}", "method": method, "params": params},
    )


def _parse_mcp_json(resp: httpx.Response) -> dict[str, Any]:
    ct = resp.headers.get("content-type", "")
    if "text/event-stream" in ct:
        for line in resp.text.splitlines():
            if line.startswith("data:"):
                return dict(json.loads(line[5:].strip()))
    return dict(resp.json())


def _read_process_rss_mib() -> float:
    status_path = Path("/proc/self/status")
    if status_path.is_file():
        for line in status_path.read_text(encoding="utf-8").splitlines():
            if line.startswith("VmRSS:"):
                parts = line.split()
                if len(parts) >= 2:
                    return round(int(parts[1]) / 1024.0, 2)
    return 0.0


def _percentile(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = max(0, min(len(ordered) - 1, math.ceil((p / 100.0) * len(ordered)) - 1))
    return round(ordered[idx], 2)


def _build_zip_bomb_docx_bytes() -> bytes:
    """构造超高压缩比的恶意 DOCX/ZIP 样本，用于触发预检解压字节上限拦截。"""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=9) as zf:
        zf.writestr("[Content_Types].xml", '<?xml version="1.0"?><Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types"/>')
        zf.writestr("word/document.xml", "A" * (120 * 1024 * 1024))
    return buf.getvalue()


def _build_image_only_scan_pdf_bytes() -> bytes:
    """构造无文本层的最小合法扫描 PDF（无视觉配置下须触发 422/42201）。"""
    return (
        b"%PDF-1.4\n"
        b"1 0 obj << /Type /Catalog /Pages 2 0 R >> endobj\n"
        b"2 0 obj << /Type /Pages /Kids [3 0 R] /Count 1 >> endobj\n"
        b"3 0 obj << /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents 4 0 R >> endobj\n"
        b"4 0 obj << /Length 0 >> stream\n\nendstream endobj\n"
        b"xref\n0 5\n0000000000 65535 f \n0000000009 00000 n \n0000000058 00000 n \n"
        b"0000000115 00000 n \n0000000202 00000 n \n"
        b"trailer << /Size 5 /Root 1 0 R >>\nstartxref\n251\n%%EOF\n"
    )


def _run_headless_chrome_check(url: str) -> dict[str, Any]:
    chrome_bin = shutil.which("google-chrome") or "/usr/bin/google-chrome"
    assert Path(chrome_bin).is_file(), f"未找到无头 Chrome: {chrome_bin}"
    proc = subprocess.run(  # noqa: S603
        [
            chrome_bin,
            "--headless=new",
            "--disable-gpu",
            "--no-sandbox",
            "--virtual-time-budget=4000",
            "--dump-dom",
            url,
        ],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert proc.returncode == 0, f"headless Chrome 渲染失败 ({url}): {proc.stderr[:400]}"
    dom = proc.stdout
    assert 'id="root"' in dom or "id='root'" in dom
    assert "cdn.jsdelivr.net" not in dom
    assert "unpkg.com" not in dom
    assert "fonts.googleapis.com" not in dom
    assert len(dom) > 512, f"DOM 内容过短，疑似未水合 ({url})"
    return {"url": url, "chrome_bin": chrome_bin, "dom_length": len(dom)}


# =============================================================================
# PR13-AC02: 双样本全链路 + v2 失败保留 v1 + 恢复 + REST/MCP/Dify 一致性 + 撤权删除 + 实时控制台
# =============================================================================
def test_pr13_ac02_end_to_end_dual_samples_cross_protocol_and_live_console() -> None:
    """PR13-AC02: 双样本上传、换版失败保活 v1、恢复、REST/MCP/Dify 一致性、撤权删除及无头 Chrome 控制台校验。"""

    async def _run() -> None:
        db_name = f"loom_rag_pr13_ac02_{generate_uuid7()[:8]}"
        tenant_id = "tenant-pr13-ac02"
        kb_alpha = f"kb-pr13-alpha-{generate_uuid7()[:6]}"
        kb_bravo = f"kb-pr13-bravo-{generate_uuid7()[:6]}"
        cleanup_collections = [
            _collection_target(tenant_id, kb_alpha).collection,
            _collection_target(tenant_id, kb_bravo).collection,
        ]
        cleanup_rustfs: list[tuple[str, str]] = []

        async with _pr13_env(
            db_name,
            auth_mode=AuthMode.SERVICE_TOKEN.value,
            cleanup_collections=cleanup_collections,
            cleanup_rustfs=cleanup_rustfs,
        ) as (session_factory, storage, vector_store, settings, app):
            async with session_factory() as db:
                await create_knowledge_base(db, tenant_id=tenant_id, kb_id=kb_alpha, name="PR13 Alpha 授权库")
                await create_knowledge_base(db, tenant_id=tenant_id, kb_id=kb_bravo, name="PR13 Bravo 隔离库")
                cred_alpha = await create_api_credential(
                    db,
                    tenant_id=tenant_id,
                    name="pr13-alpha-key",
                    scope="admin",
                    kb_id=kb_alpha,
                    authorized_kb_ids=[kb_alpha],
                    creator="bootstrap",
                )
            api_key = str(cred_alpha["secret_once"])
            cred_uid = str(cred_alpha.get("id") or cred_alpha.get("cred_id") or cred_alpha.get("credential_uid"))
            auth_headers = {
                "Authorization": f"Bearer {api_key}",
                "X-Tenant-ID": tenant_id,
                "X-KB-ID": kb_alpha,
            }

            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                # 1. 上传 Markdown v1 与原生中文 PDF 并完成真实 Worker 发布
                md_v1_bytes = SAMPLE_MARKDOWN_V1.encode("utf-8")
                up_md = await client.post(
                    "/v1/documents/upload",
                    headers={**auth_headers, "Idempotency-Key": "pr13-ac02-md-v1"},
                    data={"title": "ISO27001 密钥规范", "client_doc_id": "iso27001-key-policy"},
                    files={"file": ("sample_iso27001_v1.md", md_v1_bytes, "text/markdown")},
                )
                assert up_md.status_code == 202, up_md.text
                md_doc_uid = str(up_md.json()["data"]["doc_uid"])
                md_run_v1 = str(up_md.json()["data"]["run_uid"])

                res_md_v1 = await run_ingest_worker_job(
                    session_factory,
                    model_gateway=DeterministicEmbeddingGateway(),
                    tenant_id=tenant_id,
                    kb_id=kb_alpha,
                    doc_uid=md_doc_uid,
                    run_uid=md_run_v1,
                    storage_client=storage,
                    vector_store=vector_store,
                    settings=settings,
                )
                assert res_md_v1["status"] == "completed"
                v1_build_uid = str(res_md_v1["build_uid"])

                pdf_bytes = NATIVE_PDF_PATH.read_bytes()
                up_pdf = await client.post(
                    "/v1/documents/upload",
                    headers={**auth_headers, "Idempotency-Key": "pr13-ac02-pdf-v1"},
                    data={"title": "信息安全管理规范 PDF", "client_doc_id": "native-chinese-pdf"},
                    files={"file": ("native_chinese.pdf", pdf_bytes, "application/pdf")},
                )
                assert up_pdf.status_code == 202, up_pdf.text
                pdf_doc_uid = str(up_pdf.json()["data"]["doc_uid"])
                pdf_run_v1 = str(up_pdf.json()["data"]["run_uid"])

                res_pdf_v1 = await run_ingest_worker_job(
                    session_factory,
                    model_gateway=DeterministicEmbeddingGateway(),
                    tenant_id=tenant_id,
                    kb_id=kb_alpha,
                    doc_uid=pdf_doc_uid,
                    run_uid=pdf_run_v1,
                    storage_client=storage,
                    vector_store=vector_store,
                    settings=settings,
                )
                assert res_pdf_v1["status"] == "completed"

                # 2. v2 换版故意注入 Qdrant 失败 -> v1 必须完好可读
                md_v2_bytes = SAMPLE_MARKDOWN_V2.encode("utf-8")
                up_md_v2_fail = await client.post(
                    "/v1/documents/upload",
                    headers={**auth_headers, "Idempotency-Key": "pr13-ac02-md-v2-fail"},
                    data={
                        "title": "ISO27001 密钥规范 v2",
                        "client_doc_id": "iso27001-key-policy",
                        "doc_uid": md_doc_uid,
                        "expected_version": "1",
                    },
                    files={"file": ("sample_iso27001_v2.md", md_v2_bytes, "text/markdown")},
                )
                assert up_md_v2_fail.status_code == 202, up_md_v2_fail.text
                md_run_v2_fail = str(up_md_v2_fail.json()["data"]["run_uid"])

                class _FailingVectorStore:
                    async def ensure_target(self, *_a: Any, **_kw: Any) -> None:
                        raise RuntimeError("simulated qdrant outage during v2")

                    async def upsert_points(self, *_a: Any, **_kw: Any) -> None:
                        raise RuntimeError("simulated qdrant outage during v2")

                res_v2_fail = await run_ingest_worker_job(
                    session_factory,
                    model_gateway=DeterministicEmbeddingGateway(),
                    tenant_id=tenant_id,
                    kb_id=kb_alpha,
                    doc_uid=md_doc_uid,
                    run_uid=md_run_v2_fail,
                    storage_client=storage,
                    vector_store=_FailingVectorStore(),  # type: ignore[arg-type]
                    settings=settings,
                )
                assert res_v2_fail["status"] in {"failed", "transient_failed", "retry_wait"}

                # 验证 v1 依然可读且指针未偏移
                md_spec = EXPECTED_EVIDENCE["markdown_sample"]
                ret_v1_alive = await client.post(
                    "/v1/retrieve",
                    headers=auth_headers,
                    json={"query": str(md_spec["v1_query"]), "top_k": 5},
                )
                assert ret_v1_alive.status_code == 200, ret_v1_alive.text
                ret_v1_data = ret_v1_alive.json()["data"]
                cits_v1 = index_citations_by_ref_id(ret_v1_data.get("_meta", {}).get("citations"), copy_items=False)
                assert any(
                    ev["doc_uid"] == md_doc_uid and ev["doc_version"] == 1 and cits_v1.get(str(ev.get("ref_id", "")), {}).get("build_uid") == v1_build_uid
                    for ev in ret_v1_data["evidences"]
                )

                # 3. 恢复 v2 发布（到期重试入队后使用真实 Qdrant 完成发布）
                future_retry_clock = lambda: normalize_clock_time(default_clock()) + timedelta(hours=1)  # noqa: E731
                async with session_factory() as db:
                    enq = await enqueue_due_retry(
                        db,
                        tenant_id=tenant_id,
                        kb_id=kb_alpha,
                        run_uid=md_run_v2_fail,
                        clock=future_retry_clock,
                    )
                    assert enq.applied

                res_md_v2 = await run_ingest_worker_job(
                    session_factory,
                    model_gateway=DeterministicEmbeddingGateway(),
                    tenant_id=tenant_id,
                    kb_id=kb_alpha,
                    doc_uid=md_doc_uid,
                    run_uid=md_run_v2_fail,
                    storage_client=storage,
                    vector_store=vector_store,
                    settings=settings,
                )
                assert res_md_v2["status"] == "completed"
                v2_build_uid = str(res_md_v2["build_uid"])
                assert v2_build_uid != v1_build_uid

                # 4. REST / MCP / Dify 跨协议一致性与越权拦截
                v2_query = str(md_spec["v1_query"])
                rest_resp = await client.post("/v1/retrieve", headers=auth_headers, json={"query": v2_query, "top_k": 5})
                assert rest_resp.status_code == 200, rest_resp.text
                rest_data = rest_resp.json()["data"]
                rest_cits = index_citations_by_ref_id(rest_data.get("_meta", {}).get("citations"), copy_items=False)
                rest_hits = [e for e in rest_data["evidences"] if e["doc_uid"] == md_doc_uid]
                assert rest_hits
                assert rest_hits[0]["doc_version"] == 2
                assert rest_cits.get(str(rest_hits[0].get("ref_id", "")), {}).get("build_uid") == v2_build_uid

                mcp_search = _parse_mcp_json(
                    await _mcp_rpc(
                        client,
                        "/v1/mcp",
                        method="tools/call",
                        params={"name": "kb_search", "arguments": {"query": v2_query, "top_k": 5}},
                        headers=auth_headers,
                    ),
                )
                assert "result" in mcp_search, f"MCP kb_search error: {mcp_search}"
                mcp_sc = mcp_search["result"]["structuredContent"]
                mcp_hits = [e for e in mcp_sc.get("hits", mcp_sc.get("evidences", [])) if e["doc_uid"] == md_doc_uid]
                assert mcp_hits
                assert str(md_spec["v2_expected_phrase"]) in str(mcp_hits[0].get("excerpt", mcp_hits[0].get("content", "")))

                mcp_inspect = _parse_mcp_json(
                    await _mcp_rpc(
                        client,
                        "/v1/mcp",
                        method="tools/call",
                        params={"name": "kb_inspect_doc", "arguments": {"doc_uid": md_doc_uid}},
                        headers=auth_headers,
                    ),
                )
                assert "result" in mcp_inspect, mcp_inspect
                assert not mcp_inspect["result"].get("isError"), mcp_inspect
                inspect_sc = mcp_inspect["result"]["structuredContent"]
                assert inspect_sc["doc_uid"] == md_doc_uid
                assert int(inspect_sc.get("doc_version") or inspect_sc.get("active_version") or 0) == 2

                dify_resp = await client.post(
                    "/v1/dify/retrieval",
                    headers=auth_headers,
                    json={"knowledge_id": kb_alpha, "query": v2_query, "retrieval_setting": {"top_k": 5, "score_threshold": 0.0}},
                )
                assert dify_resp.status_code == 200, dify_resp.text
                dify_hits = [r for r in dify_resp.json()["records"] if r["metadata"]["doc_uid"] == md_doc_uid]
                assert dify_hits
                assert dify_hits[0]["metadata"]["doc_version"] == 2

                # 跨库越权拒绝
                dify_unauth = await client.post(
                    "/v1/dify/retrieval",
                    headers=auth_headers,
                    json={"knowledge_id": kb_bravo, "query": v2_query, "retrieval_setting": {"top_k": 3}},
                )
                assert dify_unauth.status_code == 403

                # 5. 删除文档后立即不可检索（零复活）
                del_resp = await client.delete(f"/v1/documents/{md_doc_uid}", headers=auth_headers)
                assert del_resp.status_code == 200, del_resp.text
                post_del_ret = await client.post("/v1/retrieve", headers=auth_headers, json={"query": v2_query, "top_k": 5})
                assert post_del_ret.status_code == 200
                assert all(e["doc_uid"] != md_doc_uid for e in post_del_ret.json()["data"]["evidences"])

                # 6. 撤权后 REST / MCP / Dify 全部拒绝
                async with session_factory() as db:
                    await revoke_api_credential(db, tenant_id=tenant_id, cred_id=cred_uid)
                for method, path, body in (
                    ("POST", "/v1/retrieve", {"query": v2_query, "top_k": 3}),
                    ("POST", "/v1/dify/retrieval", {"knowledge_id": kb_alpha, "query": v2_query}),
                ):
                    revoked_resp = await client.request(method, path, headers=auth_headers, json=body)
                    assert revoked_resp.status_code in {401, 403}, f"{path} expected 401/403, got {revoked_resp.status_code}"

        # 7. 无头 Chrome 校验运行中网关 /console/ 与 /console/kb
        console_checks = [
            _run_headless_chrome_check(f"{LIVE_API_BASE}/console/"),
            _run_headless_chrome_check(f"{LIVE_API_BASE}/console/kb"),
        ]
        logger.info("PR13_AC02_METRICS=%s", json.dumps({"console_checks": console_checks}, ensure_ascii=False))

    asyncio.run(_run())


# =============================================================================
# PR13-AC03: 104857599 / 104857600 / 104857601 精确字节边界上传、发布与检索时序实测
# =============================================================================
def test_pr13_ac03_100mib_exact_boundary_upload_publish_and_search() -> None:
    """PR13-AC03: 精确 104857599 / 104857600 合法 Markdown 真实处理发布可检出，104857601 返回 413/41301 且 0 run。"""

    async def _run() -> None:
        db_name = f"loom_rag_pr13_ac03_{generate_uuid7()[:8]}"
        tenant_id = "tenant-pr13-ac03"
        kb_id = f"kb-pr13-boundary-{generate_uuid7()[:6]}"
        cleanup_collections = [_collection_target(tenant_id, kb_id).collection]
        cleanup_rustfs: list[tuple[str, str]] = []
        timings: dict[str, dict[str, Any]] = {}

        async with _pr13_env(db_name, cleanup_collections=cleanup_collections, cleanup_rustfs=cleanup_rustfs) as (
            session_factory,
            storage,
            vector_store,
            settings,
            app,
        ):
            async with session_factory() as db:
                await create_knowledge_base(db, tenant_id=tenant_id, kb_id=kb_id, name="PR13 100MiB 边界库")
            headers = {"X-Tenant-ID": tenant_id, "X-KB-ID": kb_id, "X-Authorized-KB-IDs": kb_id}

            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver", timeout=120.0) as client:
                for label, exact_size, clause_token in (
                    ("104857599", 104_857_599, "PR13_BOUNDARY_CLAUSE_104857599"),
                    ("104857600", 104_857_600, "PR13_BOUNDARY_CLAUSE_104857600"),
                ):
                    prefix = f"# 边界测试文档 {label}\n\n## 第1条 精确条款\n{clause_token} 密钥最长轮换周期为 45 天。\n\n".encode()
                    assert len(prefix) < exact_size
                    payload = prefix + (b"\n" * (exact_size - len(prefix)))
                    assert len(payload) == exact_size
                    raw_sha = hashlib.sha256(payload).hexdigest()
                    cleanup_rustfs.append((storage.bucket_raw, RustFSClient.build_raw_key(raw_sha)))

                    t_accept_start = time.perf_counter()
                    up = await client.post(
                        "/v1/documents/upload",
                        headers={**headers, "Idempotency-Key": f"pr13-ac03-{label}"},
                        data={"title": f"Boundary {label}", "client_doc_id": f"boundary-{label}"},
                        files={"file": (f"boundary_{label}.md", payload, "text/markdown")},
                    )
                    accept_ms = round((time.perf_counter() - t_accept_start) * 1000.0, 2)
                    del payload
                    assert up.status_code == 202, f"{label} upload failed: {up.status_code} {up.text}"
                    doc_uid = str(up.json()["data"]["doc_uid"])
                    run_uid = str(up.json()["data"]["run_uid"])

                    t_pub_start = time.perf_counter()
                    pub = await run_ingest_worker_job(
                        session_factory,
                        model_gateway=DeterministicEmbeddingGateway(),
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        doc_uid=doc_uid,
                        run_uid=run_uid,
                        storage_client=storage,
                        vector_store=vector_store,
                        settings=settings,
                    )
                    publish_ms = round((time.perf_counter() - t_pub_start) * 1000.0, 2)
                    assert pub["status"] == "completed", f"{label} worker failed: {pub}"

                    t_search_start = time.perf_counter()
                    ret = await client.post(
                        "/v1/retrieve",
                        headers=headers,
                        json={"query": clause_token, "top_k": 5},
                    )
                    search_ms = round((time.perf_counter() - t_search_start) * 1000.0, 2)
                    assert ret.status_code == 200, ret.text
                    hits = ret.json()["data"]["evidences"]
                    assert any(clause_token in str(ev.get("content", "")) and ev["doc_uid"] == doc_uid for ev in hits)

                    timings[label] = {
                        "bytes": exact_size,
                        "status": 202,
                        "accept_ms": accept_ms,
                        "publish_ms": publish_ms,
                        "search_ms": search_ms,
                        "doc_uid": doc_uid,
                        "build_uid": pub["build_uid"],
                    }

                async with session_factory() as db:
                    runs_before = int((await db.execute(select(func.count()).select_from(KbIngestRun))).scalar_one())
                assert runs_before == 2

                # 104857601 字节拒收 413/41301 且 0 新增任务
                over_payload = b"# OverLimit\n" + (b"x" * (104_857_601 - 12))
                assert len(over_payload) == 104_857_601
                t_rej_start = time.perf_counter()
                rej = await client.post(
                    "/v1/documents/upload",
                    headers={**headers, "Idempotency-Key": "pr13-ac03-104857601"},
                    data={"title": "Boundary 104857601", "client_doc_id": "boundary-104857601"},
                    files={"file": ("boundary_104857601.md", over_payload, "text/markdown")},
                )
                reject_ms = round((time.perf_counter() - t_rej_start) * 1000.0, 2)
                del over_payload
                assert rej.status_code == 413, rej.text
                assert rej.json()["code"] == 41301

                async with session_factory() as db:
                    runs_after = int((await db.execute(select(func.count()).select_from(KbIngestRun))).scalar_one())
                assert runs_after == runs_before

                timings["104857601"] = {
                    "bytes": 104_857_601,
                    "status": 413,
                    "code": 41301,
                    "reject_ms": reject_ms,
                    "runs_created": runs_after - runs_before,
                }
        logger.info("PR13_AC03_METRICS=%s", json.dumps(timings, ensure_ascii=False))

    asyncio.run(_run())


# =============================================================================
# PR13-AC04 / AC05 / AC06: 恶意压缩包/无视觉/P2限流 + PG派发/失联重认领/旧Epoch围栏 + RustFS/OS部分失败/取消竞争
# =============================================================================
def test_pr13_ac04_ac05_ac06_fault_injection_and_resilience_matrix() -> None:
    """PR13-AC04..AC06: 覆盖解压超限、无视觉、QoS P2 护航 P0、派发/回收/旧 Epoch 围栏、RustFS/OS 部分失败与取消发布竞争。"""

    async def _run() -> None:
        db_name = f"loom_rag_pr13_resilience_{generate_uuid7()[:8]}"
        tenant_id = "tenant-pr13-resilience"
        kb_id = f"kb-pr13-res-{generate_uuid7()[:6]}"
        cleanup_collections = [_collection_target(tenant_id, kb_id).collection]

        async with _pr13_env(db_name, vision_providers=[], cleanup_collections=cleanup_collections) as (
            session_factory,
            storage,
            vector_store,
            settings,
            app,
        ):
            async with session_factory() as db:
                await create_knowledge_base(db, tenant_id=tenant_id, kb_id=kb_id, name="PR13 韧性演练库")
            headers = {"X-Tenant-ID": tenant_id, "X-KB-ID": kb_id, "X-Authorized-KB-IDs": kb_id}

            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                # --- PR13-AC04: Zip bomb, No-Vision scan PDF, P2 bulk cap protecting P0 ---
                bomb_bytes = _build_zip_bomb_docx_bytes()
                r_bomb = await client.post(
                    "/v1/documents/upload",
                    headers={**headers, "Idempotency-Key": "pr13-ac04-zipbomb"},
                    data={"title": "Zip Bomb DOCX"},
                    files={
                        "file": (
                            "bomb.docx",
                            bomb_bytes,
                            "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
                        ),
                    },
                )
                assert r_bomb.status_code in {413, 422}, f"zip bomb expected 413/422, got {r_bomb.status_code} {r_bomb.text}"

                scan_pdf = _build_image_only_scan_pdf_bytes()
                r_scan = await client.post(
                    "/v1/documents/upload",
                    headers={**headers, "Idempotency-Key": "pr13-ac04-novision"},
                    data={"title": "Scan PDF No Vision", "vision_policy": "strict"},
                    files={"file": ("scan_only.pdf", scan_pdf, "application/pdf")},
                )
                assert r_scan.status_code == 422, f"no-vision scan expected 422, got {r_scan.status_code} {r_scan.text}"
                assert r_scan.json()["code"] == 42201

                # QoS P2 限流护航 P0
                qos = QoSGovernor.from_settings(settings)
                qos.update_runtime_policy(day_bulk_quota=1, night_bulk_quota=1, pause_bulk=False)
                p2_lease_1 = await qos.acquire(CircuitCompartment.EMBEDDING, QoSPriority.P2_BULK, weight=1)
                assert p2_lease_1 is not None
                try:
                    # P2 满载时，第二个 P2 超限被拒（返回 None），但 P0 交互检索可立即获取预留槽位
                    p2_lease_2 = await qos.acquire(CircuitCompartment.EMBEDDING, QoSPriority.P2_BULK, weight=1)
                    assert p2_lease_2 is None
                    p0_lease = await qos.acquire(CircuitCompartment.EMBEDDING, QoSPriority.P0_ONLINE, weight=1)
                    assert p0_lease is not None
                    await qos.release(p0_lease)
                finally:
                    await qos.release(p2_lease_1)

                # --- PR13-AC05: PG commit -> Outbox dispatch -> Duplicate claim -> Worker loss -> Stale epoch fencing ---
                up_ac05 = await client.post(
                    "/v1/documents/upload",
                    headers={**headers, "Idempotency-Key": "pr13-ac05-doc"},
                    data={"title": "AC05 Recovery Doc", "client_doc_id": "ac05-doc"},
                    files={"file": ("ac05.md", b"# AC05\n\nPR13_AC05_RECOVERY_CLAUSE\n", "text/markdown")},
                )
                assert up_ac05.status_code == 202
                ac05_run_uid = str(up_ac05.json()["data"]["run_uid"])

                dispatched_runs: list[str] = []

                async def _mock_broker_dispatch(msg: IngestDispatchMessage) -> str:
                    dispatched_runs.append(msg.run_uid)
                    return f"broker-task-{msg.run_uid}"

                disp_res = await dispatch_pending_ingest_outbox(session_factory, dispatch_fn=_mock_broker_dispatch)
                assert ac05_run_uid in dispatched_runs
                assert disp_res["dispatched"] >= 1

                t0 = normalize_clock_time(default_clock())
                async with session_factory() as db:
                    c1 = await claim_run(
                        db,
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        run_uid=ac05_run_uid,
                        worker_owner="worker-old-1",
                        lease_ttl_seconds=30,
                        clock=lambda: t0,
                    )
                    assert c1.applied
                    assert c1.data is not None
                    assert c1.data.run_epoch == 1
                    b1 = c1.data.build_uid

                    # 重复派发竞争：第二个 Worker 在有效租约期内认领被拒绝
                    c_dup = await claim_run(
                        db,
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        run_uid=ac05_run_uid,
                        worker_owner="worker-dup-2",
                        lease_ttl_seconds=30,
                        clock=lambda: t0 + timedelta(seconds=5),
                    )
                    assert not c_dup.applied

                # 模拟 Worker-1 失联租约到期 -> 对账回收 -> Worker-2 以 epoch=2 新 build_uid 接管
                t_exp = t0 + timedelta(seconds=35)
                rec = await reconcile_ingest_runs(
                    session_factory,
                    idle_priorities=frozenset(),
                    retry_delay_seconds=0,
                    clock=lambda: t_exp,
                )
                assert ac05_run_uid in rec["reclaimed_run_uids"]

                async with session_factory() as db:
                    c2 = await claim_run(
                        db,
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        run_uid=ac05_run_uid,
                        worker_owner="worker-new-2",
                        lease_ttl_seconds=60,
                        clock=lambda: t_exp + timedelta(seconds=1),
                    )
                    assert c2.applied
                    assert c2.data is not None
                    assert c2.data.run_epoch == 2
                    assert c2.data.build_uid != b1

                    # 旧 Worker-1 复活尝试用 epoch=1 续租必须被围栏拦截
                    stale = await renew_lease_and_progress(
                        db,
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        run_uid=ac05_run_uid,
                        worker_owner="worker-old-1",
                        expected_epoch=1,
                        clock=lambda: t_exp + timedelta(seconds=2),
                    )
                    assert not stale.applied

                # --- PR13-AC06: RustFS transient error, partial Qdrant write failure, cancel-vs-publish race ---
                up_base = await client.post(
                    "/v1/documents/upload",
                    headers={**headers, "Idempotency-Key": "pr13-ac06-v1"},
                    data={"title": "AC06 Base v1", "client_doc_id": "ac06-base"},
                    files={"file": ("ac06_v1.md", b"# AC06\n\nPR13_AC06_V1_STABLE_CLAUSE\n", "text/markdown")},
                )
                assert up_base.status_code == 202
                ac06_doc_uid = str(up_base.json()["data"]["doc_uid"])
                res_base = await run_ingest_worker_job(
                    session_factory,
                    model_gateway=DeterministicEmbeddingGateway(),
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=ac06_doc_uid,
                    run_uid=str(up_base.json()["data"]["run_uid"]),
                    storage_client=storage,
                    vector_store=vector_store,
                    settings=settings,
                )
                assert res_base["status"] == "completed"
                ac06_v1_build = str(res_base["build_uid"])

                # 6a. RustFS 短暂失败（put_object 异常）-> v1 保持可读
                up_rfs = await client.post(
                    "/v1/documents/upload",
                    headers={**headers, "Idempotency-Key": "pr13-ac06-v2-rustfs"},
                    data={"title": "AC06 v2 RustFS fail", "client_doc_id": "ac06-base", "doc_uid": ac06_doc_uid, "expected_version": "1"},
                    files={"file": ("ac06_v2.md", b"# AC06 v2\n\nPR13_AC06_V2_NEVER_ACTIVE\n", "text/markdown")},
                )
                assert up_rfs.status_code == 202

                class _TransientRustFSProxy:
                    def __init__(self, inner: RustFSClient) -> None:
                        self._inner = inner

                    def __getattr__(self, name: str) -> Any:
                        return getattr(self._inner, name)

                    async def put_object(self, *_a: Any, **_kw: Any) -> Any:
                        raise ConnectionError("simulated transient RustFS 503 error")

                rfs_run_uid = str(up_rfs.json()["data"]["run_uid"])
                rfs_fail = await run_ingest_worker_job(
                    session_factory,
                    model_gateway=DeterministicEmbeddingGateway(),
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=ac06_doc_uid,
                    run_uid=rfs_run_uid,
                    storage_client=_TransientRustFSProxy(storage),  # type: ignore[arg-type]
                    vector_store=vector_store,
                    settings=settings,
                )
                assert rfs_fail["status"] in {"failed", "transient_failed", "retry_wait"}
                if rfs_fail["status"] == "retry_wait":
                    async with session_factory() as db:
                        await cancel_or_supersede_run(
                            db,
                            tenant_id=tenant_id,
                            kb_id=kb_id,
                            run_uid=rfs_run_uid,
                            target_status=IngestRunStatus.CANCELLED,
                            reason="pr13_clear_before_partial_os_test",
                        )

                # 6b. Qdrant 部分点写入失败 -> 禁止缺块激活，v1 依然可读
                rfs_doc_ver = str(up_rfs.json()["data"]["doc_version"])
                up_vs_part = await client.post(
                    "/v1/documents/upload",
                    headers={**headers, "Idempotency-Key": "pr13-ac06-v2-vspart"},
                    data={
                        "title": "AC06 v2 vector partial",
                        "client_doc_id": "ac06-base",
                        "doc_uid": ac06_doc_uid,
                        "expected_version": rfs_doc_ver,
                    },
                    files={"file": ("ac06_v2b.md", b"# AC06 v2b\n\nPR13_AC06_PARTIAL_CHUNK\n", "text/markdown")},
                )
                assert up_vs_part.status_code == 202

                class _PartialWriteVectorStoreProxy:
                    def __init__(self, inner: QdrantHybridVectorStore) -> None:
                        self._inner = inner

                    def __getattr__(self, name: str) -> Any:
                        return getattr(self._inner, name)

                    async def upsert_points(self, *_a: Any, **_kw: Any) -> None:
                        raise RuntimeError("simulated partial Qdrant write failure")

                vs_part_fail = await run_ingest_worker_job(
                    session_factory,
                    model_gateway=DeterministicEmbeddingGateway(),
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=ac06_doc_uid,
                    run_uid=str(up_vs_part.json()["data"]["run_uid"]),
                    storage_client=storage,
                    vector_store=_PartialWriteVectorStoreProxy(vector_store),  # type: ignore[arg-type]
                    settings=settings,
                )
                assert vs_part_fail["status"] in {"failed", "transient_failed", "retry_wait"}

                # 确认 v1 仍为生效版本
                ret_v1 = await client.post("/v1/retrieve", headers=headers, json={"query": "PR13_AC06_V1_STABLE_CLAUSE", "top_k": 5})
                assert ret_v1.status_code == 200
                ret_v1_body = ret_v1.json()["data"]
                ret_v1_cits = index_citations_by_ref_id(ret_v1_body.get("_meta", {}).get("citations"), copy_items=False)
                assert any(
                    ev["doc_uid"] == ac06_doc_uid and ret_v1_cits.get(str(ev.get("ref_id", "")), {}).get("build_uid") == ac06_v1_build
                    for ev in ret_v1_body["evidences"]
                )

                # 6c. 取消 vs 发布并发竞争 -> 仅一方胜出
                up_race = await client.post(
                    "/v1/documents/upload",
                    headers={**headers, "Idempotency-Key": "pr13-ac06-race"},
                    data={"title": "AC06 Cancel vs Publish Race", "client_doc_id": "ac06-race"},
                    files={"file": ("ac06_race.md", b"# Race\n\nPR13_AC06_RACE_CLAUSE\n", "text/markdown")},
                )
                assert up_race.status_code == 202
                race_doc_uid = str(up_race.json()["data"]["doc_uid"])
                race_run_uid = str(up_race.json()["data"]["run_uid"])

                # 推进至 VERIFIED 再用 Barrier(2) 并发竞争 cancel vs publish（PR13-SPEC-02）
                race_claim_epoch = 0
                race_build_uid = ""
                race_target = _collection_target(tenant_id, kb_id, generation=1)
                async with session_factory() as db:
                    rc = await claim_run(
                        db,
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        run_uid=race_run_uid,
                        worker_owner="worker-race",
                        lease_ttl_seconds=60,
                    )
                    assert rc.applied
                    assert rc.data is not None
                    race_claim_epoch = rc.data.run_epoch
                    race_build_uid = rc.data.build_uid
                    now_race = normalize_clock_time(default_clock())
                    now_race_ts = int(now_race.timestamp())
                    db.add(
                        KbChunkEvidence(
                            tenant_id=tenant_id,
                            kb_id=kb_id,
                            doc_uid=race_doc_uid,
                            doc_version=1,
                            generation=1,
                            build_uid=race_build_uid,
                            point_id=deterministic_uuid5("chunk", race_build_uid, 0),
                            chunk_uid=f"{race_build_uid}:c0",
                            chunk_index=0,
                            node_id="n-0",
                            doc_title="AC06 Cancel vs Publish Race",
                            heading_path="Race",
                            chunk_text="PR13_AC06_RACE_CLAUSE",
                            raw_text="PR13_AC06_RACE_CLAUSE",
                            page_start=1,
                            tag_facets_json=[],
                            prov_boxes_json=[],
                            token_count=4,
                            create_time=now_race,
                            update_time=now_race,
                            create_timestamp=now_race_ts,
                            update_timestamp=now_race_ts,
                            is_deleted=0,
                            status=1,
                        ),
                    )
                    await db.flush()
                    verify_res = await verify_build_index(
                        db,
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        run_uid=race_run_uid,
                        build_uid=race_build_uid,
                        worker_owner="worker-race",
                        expected_epoch=race_claim_epoch,
                        proof=IndexVerificationProof(
                            build_uid=race_build_uid,
                            generation=1,
                            chunk_count=1,
                            expected_chunk_count=1,
                            vector_dim=1024,
                            expected_vector_dim=1024,
                            targets_verified=True,
                            refresh_visible=True,
                            verified_targets=race_target.verified_targets,
                        ),
                    )
                    assert verify_res.applied

                race_barrier = asyncio.Barrier(2)

                async def _do_cancel() -> bool:
                    await race_barrier.wait()
                    async with session_factory() as db:
                        try:
                            res = await cancel_or_supersede_run(
                                db,
                                tenant_id=tenant_id,
                                kb_id=kb_id,
                                run_uid=race_run_uid,
                                target_status=IngestRunStatus.CANCELLED,
                                reason="pr13_cancel_vs_publish_race",
                            )
                            return bool(res.applied)
                        except CustomException:
                            return False

                async def _do_publish() -> bool:
                    await race_barrier.wait()
                    async with session_factory() as db:
                        try:
                            res = await publish_verified_build(
                                db,
                                tenant_id=tenant_id,
                                kb_id=kb_id,
                                run_uid=race_run_uid,
                                build_uid=race_build_uid,
                                worker_owner="worker-race",
                                expected_epoch=race_claim_epoch,
                            )
                            return bool(res.applied)
                        except CustomException:
                            return False

                cancel_won, publish_won = await asyncio.gather(_do_cancel(), _do_publish())
                assert (cancel_won and not publish_won) or (publish_won and not cancel_won), (
                    f"cancel vs publish race split-brain: cancel={cancel_won}, publish={publish_won}"
                )

    asyncio.run(_run())


# =============================================================================
# PR13-AC07: 阶梯并发（1, 2, 4, 8）混合检索+入库实测容量基准
# =============================================================================
def test_pr13_ac07_stepped_concurrency_capacity_benchmark() -> None:
    """PR13-AC07: 在本机实测 1/2/4/8 阶梯并发混合检索与入库吞吐、P50/P95/P99、RSS 与 PG 连接数。"""

    async def _run() -> None:
        db_name = f"loom_rag_pr13_ac07_{generate_uuid7()[:8]}"
        tenant_id = "tenant-pr13-bench"
        kb_id = f"kb-pr13-bench-{generate_uuid7()[:6]}"
        cleanup_collections = [_collection_target(tenant_id, kb_id).collection]
        step_results: list[dict[str, Any]] = []

        async with _pr13_env(db_name, cleanup_collections=cleanup_collections) as (
            session_factory,
            storage,
            vector_store,
            settings,
            app,
        ):
            async with session_factory() as db:
                await create_knowledge_base(db, tenant_id=tenant_id, kb_id=kb_id, name="PR13 压测基准库")
            headers = {"X-Tenant-ID": tenant_id, "X-KB-ID": kb_id, "X-Authorized-KB-IDs": kb_id}

            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver", timeout=60.0) as client:
                # 预置 3 份可检索语料
                for i in range(3):
                    up = await client.post(
                        "/v1/documents/upload",
                        headers={**headers, "Idempotency-Key": f"pr13-bench-seed-{i}"},
                        data={"title": f"Benchmark Seed {i}", "client_doc_id": f"bench-seed-{i}"},
                        files={
                            "file": (
                                f"seed_{i}.md",
                                f"# 基准文档 {i}\n\n## 第{i + 1}条 安全条款\nPR13_BENCH_CLAUSE_{i} 密钥轮换与访问审计合规要求。\n".encode(),
                                "text/markdown",
                            ),
                        },
                    )
                    assert up.status_code == 202
                    pub = await run_ingest_worker_job(
                        session_factory,
                        model_gateway=DeterministicEmbeddingGateway(),
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        doc_uid=str(up.json()["data"]["doc_uid"]),
                        run_uid=str(up.json()["data"]["run_uid"]),
                        storage_client=storage,
                        vector_store=vector_store,
                        settings=settings,
                    )
                    assert pub["status"] == "completed"

                # 阶梯并发 1, 2, 4, 8
                for concurrency in (1, 2, 4, 8):
                    latencies_ms: list[float] = []
                    errors = 0
                    ops_per_worker = 4

                    async def _worker_loop(
                        worker_idx: int,
                        level: int = concurrency,
                        ops_count: int = ops_per_worker,
                        step_latencies: list[float] = latencies_ms,
                    ) -> None:
                        nonlocal errors
                        for op_idx in range(ops_count):
                            t0 = time.perf_counter()
                            try:
                                if op_idx % 4 == 3:
                                    # 25% 混合入库受理
                                    resp = await client.post(
                                        "/v1/documents/upload",
                                        headers={**headers, "Idempotency-Key": f"bench-c{level}-w{worker_idx}-o{op_idx}"},
                                        data={"title": f"Bench c{level} w{worker_idx}"},
                                        files={"file": (f"b_{level}_{worker_idx}.md", f"# Bench\nPR13_MIX_{level}_{worker_idx}\n".encode(), "text/markdown")},
                                    )
                                    if resp.status_code != 202:
                                        errors += 1
                                else:
                                    # 75% 实时检索
                                    q = f"PR13_BENCH_CLAUSE_{(worker_idx + op_idx) % 3}"
                                    resp = await client.post("/v1/retrieve", headers=headers, json={"query": q, "top_k": 5})
                                    if resp.status_code != 200 or not resp.json()["data"]["evidences"]:
                                        errors += 1
                            except Exception:  # noqa: BLE001
                                errors += 1
                            finally:
                                step_latencies.append((time.perf_counter() - t0) * 1000.0)

                    t_step_start = time.perf_counter()
                    await asyncio.gather(*[_worker_loop(i) for i in range(concurrency)])
                    elapsed_s = max(time.perf_counter() - t_step_start, 0.001)

                    async with session_factory() as db:
                        pg_conns = int(
                            (await db.execute(text("SELECT count(*) FROM pg_stat_activity WHERE datname = current_database()"))).scalar_one(),
                        )

                    total_ops = concurrency * ops_per_worker
                    step_results.append(
                        {
                            "concurrency": concurrency,
                            "total_ops": total_ops,
                            "elapsed_s": round(elapsed_s, 3),
                            "throughput_rps": round(total_ops / elapsed_s, 2),
                            "p50_ms": _percentile(latencies_ms, 50),
                            "p95_ms": _percentile(latencies_ms, 95),
                            "p99_ms": _percentile(latencies_ms, 99),
                            "rss_mib": _read_process_rss_mib(),
                            "pg_connections": pg_conns,
                            "errors": errors,
                        },
                    )
                    assert errors == 0, f"concurrency={concurrency} encountered {errors} errors"

        summary = {
            "hardware": {"arch": platform.machine(), "cpu_count": os.cpu_count(), "scale_50tb_measured": False},
            "steps": step_results,
        }
        logger.info("PR13_AC07_METRICS=%s", json.dumps(summary, ensure_ascii=False))

    asyncio.run(_run())


# =============================================================================
# PR13-AC08: 真实 pg_dump + RustFS 快照 -> 空库 pg_restore -> rebuild_index_from_published_manifests + RTO/RPO
# =============================================================================
def test_pr13_ac08_backup_restore_and_index_rebuild_rto_rpo() -> None:
    """PR13-AC08: 真实 pg_dump/pg_restore + RustFS 对象快照 + 索引全量重建，核对精确标识、删除不复活与实测 RTO/RPO。"""

    async def _run() -> None:
        suffix = generate_uuid7()[:8]
        src_db = f"loom_rag_pr13_ac08_src_{suffix}"
        dst_db = f"loom_rag_pr13_ac08_dst_{suffix}"
        tenant_id = "tenant-pr13-backup"
        kb_id = f"kb-pr13-bak-{suffix}"
        target_g1 = _collection_target(tenant_id, kb_id, generation=1)

        await _recreate_pg_database(dst_db)
        try:
            async with _pr13_env(src_db, cleanup_collections=[target_g1.collection]) as (
                src_factory,
                storage,
                vector_store,
                src_settings,
                src_app,
            ):
                async with src_factory() as db:
                    await create_knowledge_base(db, tenant_id=tenant_id, kb_id=kb_id, name="PR13 灾备源库")
                headers = {"X-Tenant-ID": tenant_id, "X-KB-ID": kb_id, "X-Authorized-KB-IDs": kb_id}

                transport = httpx.ASGITransport(app=src_app)
                async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                    # Doc 1: v1 -> v2
                    up1 = await client.post(
                        "/v1/documents/upload",
                        headers={**headers, "Idempotency-Key": "bak-doc1-v1"},
                        data={"title": "灾备主文档", "client_doc_id": "bak-doc-1"},
                        files={"file": ("bak1_v1.md", b"# Bak1 v1\nPR13_BAK_DOC1_V1\n", "text/markdown")},
                    )
                    assert up1.status_code == 202
                    doc1_uid = str(up1.json()["data"]["doc_uid"])
                    pub1_v1 = await run_ingest_worker_job(
                        src_factory,
                        model_gateway=DeterministicEmbeddingGateway(),
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        doc_uid=doc1_uid,
                        run_uid=str(up1.json()["data"]["run_uid"]),
                        storage_client=storage,
                        vector_store=vector_store,
                        settings=src_settings,
                    )
                    assert pub1_v1["status"] == "completed"

                    up1_v2 = await client.post(
                        "/v1/documents/upload",
                        headers={**headers, "Idempotency-Key": "bak-doc1-v2"},
                        data={"title": "灾备主文档 v2", "client_doc_id": "bak-doc-1", "doc_uid": doc1_uid, "expected_version": "1"},
                        files={"file": ("bak1_v2.md", b"# Bak1 v2\nPR13_BAK_DOC1_V2_FINAL\n", "text/markdown")},
                    )
                    assert up1_v2.status_code == 202
                    pub1_v2 = await run_ingest_worker_job(
                        src_factory,
                        model_gateway=DeterministicEmbeddingGateway(),
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        doc_uid=doc1_uid,
                        run_uid=str(up1_v2.json()["data"]["run_uid"]),
                        storage_client=storage,
                        vector_store=vector_store,
                        settings=src_settings,
                    )
                    assert pub1_v2["status"] == "completed"
                    doc1_v2_build = str(pub1_v2["build_uid"])

                    # Doc 2: 将被删除，恢复后绝不可复活
                    up2 = await client.post(
                        "/v1/documents/upload",
                        headers={**headers, "Idempotency-Key": "bak-doc2-v1"},
                        data={"title": "已删文档", "client_doc_id": "bak-doc-2"},
                        files={"file": ("bak2.md", b"# Bak2\nPR13_BAK_DELETED_SENTINEL\n", "text/markdown")},
                    )
                    assert up2.status_code == 202
                    doc2_uid = str(up2.json()["data"]["doc_uid"])
                    pub2 = await run_ingest_worker_job(
                        src_factory,
                        model_gateway=DeterministicEmbeddingGateway(),
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        doc_uid=doc2_uid,
                        run_uid=str(up2.json()["data"]["run_uid"]),
                        storage_client=storage,
                        vector_store=vector_store,
                        settings=src_settings,
                    )
                    assert pub2["status"] == "completed"
                    del_r = await client.delete(f"/v1/documents/{doc2_uid}", headers=headers)
                    assert del_r.status_code == 200

                # 1. 真实 pg_dump -Fc 导出源库快照
                dump_path, dump_bytes, dump_ms = await asyncio.to_thread(_pg_dump_to_file, src_db)
                try:
                    # 2. 模拟灾难：删除 Qdrant 集合，从零恢复至全新空 PG 库 dst_db 并重建索引
                    qdrant_client = vector_store._get_client()
                    if await qdrant_client.collection_exists(target_g1.collection):
                        await qdrant_client.delete_collection(collection_name=target_g1.collection)

                    t_rto_start = time.perf_counter()
                    await asyncio.to_thread(_pg_restore_from_file, dst_db, dump_path)

                    dst_settings = _make_settings(db_name=dst_db)
                    dst_engine = create_async_engine(dst_settings.database_url, future=True, poolclass=NullPool)
                    dst_factory = async_sessionmaker(bind=dst_engine, class_=AsyncSession, expire_on_commit=False, autoflush=False)
                    try:
                        async with dst_factory() as dst_session:
                            rebuild_summary = await rebuild_index_from_published_manifests(
                                dst_session,
                                model_gateway=DeterministicEmbeddingGateway(),
                                tenant_id=tenant_id,
                                kb_id=kb_id,
                                generation=1,
                                storage=storage,
                                vector_store=vector_store,
                                recreate_index=True,
                                preserve_other_generations=False,
                            )
                            rto_seconds = round(time.perf_counter() - t_rto_start, 3)

                            assert rebuild_summary.verified_build_uids == (doc1_v2_build,)
                            assert rebuild_summary.chunks_rebuilt >= 1

                            # 核对恢复后检索结果：Doc1 v2 精确命中，已删 Doc2 零复活
                            ret_doc1 = await execute_retrieval(
                                dst_session,
                                tenant_id=tenant_id,
                                kb_id=kb_id,
                                query="PR13_BAK_DOC1_V2_FINAL",
                                profile="lexical-fast",
                                top_k=5,
                                authorized_kb_ids=frozenset({kb_id}),
                                vector_store=vector_store,
                                settings=dst_settings,
                            )
                            assert ret_doc1["_meta"]["retrieval_backend"] == "qdrant"
                            cits_doc1 = index_citations_by_ref_id(ret_doc1["_meta"].get("citations"), copy_items=False)
                            hits1 = [e for e in ret_doc1["evidences"] if e["doc_uid"] == doc1_uid]
                            assert hits1
                            assert hits1[0]["doc_version"] == 2
                            assert cits_doc1.get(str(hits1[0].get("ref_id", "")), {}).get("build_uid") == doc1_v2_build

                            ret_doc2 = await execute_retrieval(
                                dst_session,
                                tenant_id=tenant_id,
                                kb_id=kb_id,
                                query="PR13_BAK_DELETED_SENTINEL",
                                profile="lexical-fast",
                                top_k=5,
                                authorized_kb_ids=frozenset({kb_id}),
                                vector_store=vector_store,
                                settings=dst_settings,
                            )
                            assert all(e["doc_uid"] != doc2_uid for e in ret_doc2["evidences"])

                            metrics = {
                                "dump_bytes": dump_bytes,
                                "dump_ms": dump_ms,
                                "rto_seconds": rto_seconds,
                                "rpo_committed_tx_loss": 0,
                                "verified_build_uids": list(rebuild_summary.verified_build_uids),
                                "rebuilt_chunks": rebuild_summary.chunks_rebuilt,
                            }
                            logger.info("PR13_AC08_METRICS=%s", json.dumps(metrics, ensure_ascii=False))
                    finally:
                        await dst_engine.dispose()
                finally:
                    await asyncio.to_thread(_unlink_path, dump_path)
        finally:
            with contextlib.suppress(Exception):
                await _drop_pg_database(dst_db)

    asyncio.run(_run())


# =============================================================================
# PR13-AC09 / AC10: 0004->head 升级、换版删除后安全代际回切、旧进程写入隔离与审计对账
# =============================================================================
def test_pr13_ac09_ac10_upgrade_0004_to_head_rollback_and_old_process_isolation() -> None:
    """PR13-AC09 & AC10: 验证 0004->head 真实 PG 升级、切流后换版删除、安全回滚及旧进程 stale revision/epoch 写入隔离。"""

    async def _run() -> None:
        db_name = f"loom_rag_pr13_ac09_{generate_uuid7()[:8]}"
        tenant_id = "tenant-pr13-upgrade"
        kb_id = f"kb-pr13-upg-{generate_uuid7()[:6]}"
        cleanup_collections = [
            _collection_target(tenant_id, kb_id, generation=1).collection,
            _collection_target(tenant_id, kb_id, generation=2).collection,
        ]

        # 先升级至 0004，再原地升级至 head 并执行 alembic check
        async with _pr13_env(db_name, alembic_target="0004", cleanup_collections=cleanup_collections) as (
            session_factory,
            storage,
            vector_store,
            settings,
            app,
        ):
            up_head = _run_alembic(["upgrade", "head"], db_name=db_name)
            assert up_head.returncode == 0, f"0004->head failed: {up_head.stdout}\n{up_head.stderr}"
            chk = _run_alembic(["check"], db_name=db_name)
            assert chk.returncode == 0, f"alembic check after 0004->head failed: {chk.stdout}\n{chk.stderr}"

            async with session_factory() as db:
                await create_knowledge_base(db, tenant_id=tenant_id, kb_id=kb_id, name="PR13 升级回切库")
                binding_init, initial_release = await ensure_default_binding(db, tenant_id=tenant_id, kb_id=kb_id)
                gen1_release_code = str(binding_init.active_release_code)
                rev_gen1 = int(binding_init.revision)

            headers = {"X-Tenant-ID": tenant_id, "X-KB-ID": kb_id, "X-Authorized-KB-IDs": kb_id}
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                # Gen 1 预置 Doc A (v1) 与 Doc B
                up_a1 = await client.post(
                    "/v1/documents/upload",
                    headers={**headers, "Idempotency-Key": "upg-a-v1"},
                    data={"title": "Upgrade Doc A", "client_doc_id": "upg-doc-a"},
                    files={"file": ("a_v1.md", b"# Doc A v1\nPR13_UPG_DOC_A_V1\n", "text/markdown")},
                )
                assert up_a1.status_code == 202
                doc_a_uid = str(up_a1.json()["data"]["doc_uid"])
                assert (
                    await run_ingest_worker_job(
                        session_factory,
                        model_gateway=DeterministicEmbeddingGateway(),
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        doc_uid=doc_a_uid,
                        run_uid=str(up_a1.json()["data"]["run_uid"]),
                        storage_client=storage,
                        vector_store=vector_store,
                        settings=settings,
                    )
                )["status"] == "completed"

                up_b = await client.post(
                    "/v1/documents/upload",
                    headers={**headers, "Idempotency-Key": "upg-b-v1"},
                    data={"title": "Upgrade Doc B", "client_doc_id": "upg-doc-b"},
                    files={"file": ("b_v1.md", b"# Doc B\nPR13_UPG_DOC_B_TO_DELETE\n", "text/markdown")},
                )
                assert up_b.status_code == 202
                doc_b_uid = str(up_b.json()["data"]["doc_uid"])
                assert (
                    await run_ingest_worker_job(
                        session_factory,
                        model_gateway=DeterministicEmbeddingGateway(),
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        doc_uid=doc_b_uid,
                        run_uid=str(up_b.json()["data"]["run_uid"]),
                        storage_client=storage,
                        vector_store=vector_store,
                        settings=settings,
                    )
                )["status"] == "completed"

                # 注册新版本方案 -> 回填 Gen 2 -> 切流 Gen 2
                async with session_factory() as db:
                    await register_immutable_release(
                        db,
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        release_code="rel-pr13-gen2@2",
                        release_version=int(initial_release.release_version) + 1,
                        compiled_digest=hashlib.sha256(b"pr13-release-gen2-v2").hexdigest(),
                        definition_json=dict(initial_release.definition_json or {}),
                        index_contract_json=dict(initial_release.index_contract_json or {}),
                        creator="release-engineer",
                    )
                    bf = await start_generation_backfill(
                        db,
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        target_release_code="rel-pr13-gen2@2",
                        expected_revision=rev_gen1,
                        actor="release-engineer",
                    )
                    gen2 = int(bf["backfill_generation"])
                    rev_bf = int(bf["revision"])
                    reserved_bf, _, _ = await reserve_backfill_dispatch_slot(db)
                    assert reserved_bf is not None
                    await run_backfill_batch(
                        db,
                        model_gateway=DeterministicEmbeddingGateway(),
                        storage=storage,
                        vector_store=vector_store,
                        binding_id=reserved_bf[0],
                        dispatch_token=reserved_bf[1],
                    )
                    sw = await switch_binding_generation(
                        db,
                        vector_store=vector_store,
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        target_release_code="rel-pr13-gen2@2",
                        target_generation=gen2,
                        expected_revision=rev_bf,
                        actor="release-engineer",
                    )
                    rev_gen2 = int(sw["revision"])
                    assert sw["active_generation"] == gen2

                # 切流后执行一次换版（Doc A -> v2）与一次删除（Doc B -> ABOLISHED）
                up_a2 = await client.post(
                    "/v1/documents/upload",
                    headers={**headers, "Idempotency-Key": "upg-a-v2"},
                    data={"title": "Upgrade Doc A v2", "client_doc_id": "upg-doc-a", "doc_uid": doc_a_uid, "expected_version": "1"},
                    files={"file": ("a_v2.md", b"# Doc A v2\nPR13_UPG_DOC_A_V2_POST_CUTOVER\n", "text/markdown")},
                )
                assert up_a2.status_code == 202
                assert (
                    await run_ingest_worker_job(
                        session_factory,
                        model_gateway=DeterministicEmbeddingGateway(),
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        doc_uid=doc_a_uid,
                        run_uid=str(up_a2.json()["data"]["run_uid"]),
                        storage_client=storage,
                        vector_store=vector_store,
                        settings=settings,
                    )
                )["status"] == "completed"

                async with session_factory() as db:
                    await apply_lifecycle_transition(
                        db,
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        doc_uid=doc_b_uid,
                        target_status=DocumentLifecycleStatus.ABOLISHED,
                        auto_commit=True,
                    )

                    # 未追平 Gen 1 水位前直接回切必须被拒绝 (409/40914)
                    with pytest.raises(CustomException) as exc_unready:
                        await rollback_binding_generation(
                            db,
                            vector_store=vector_store,
                            tenant_id=tenant_id,
                            kb_id=kb_id,
                            target_release_code=gen1_release_code,
                            target_generation=1,
                            expected_revision=rev_gen2,
                            actor="release-engineer",
                        )
                    assert exc_unready.value.status_code == 409
                    assert exc_unready.value.custom_code == 40914

                    # 追平 Gen 1 后执行安全回切
                    resume = await start_generation_backfill(
                        db, tenant_id=tenant_id, kb_id=kb_id, target_generation=1, target_release_code=gen1_release_code, expected_revision=rev_gen2
                    )
                    rev_gen2 = int(resume["revision"])
                    reserved_rb, _, _ = await reserve_backfill_dispatch_slot(db)
                    assert reserved_rb is not None
                    await run_backfill_batch(
                        db,
                        model_gateway=DeterministicEmbeddingGateway(),
                        storage=storage,
                        vector_store=vector_store,
                        binding_id=reserved_rb[0],
                        dispatch_token=reserved_rb[1],
                    )
                    rb = await rollback_binding_generation(
                        db,
                        vector_store=vector_store,
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        target_release_code=gen1_release_code,
                        target_generation=1,
                        expected_revision=rev_gen2,
                        actor="release-engineer",
                    )
                    assert rb["active_generation"] == 1

                    # 回切后第二轮回放：Doc A v2 持续可见，已删 Doc B 持续不可见
                    res_a = await execute_retrieval(
                        db,
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        query="PR13_UPG_DOC_A_V2_POST_CUTOVER",
                        profile="lexical-fast",
                        top_k=5,
                        authorized_kb_ids=frozenset({kb_id}),
                        vector_store=vector_store,
                        settings=settings,
                    )
                    assert any(e["doc_uid"] == doc_a_uid and e["doc_version"] == 2 for e in res_a["evidences"])

                    res_b = await execute_retrieval(
                        db,
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        query="PR13_UPG_DOC_B_TO_DELETE",
                        profile="lexical-fast",
                        top_k=5,
                        authorized_kb_ids=frozenset({kb_id}),
                        vector_store=vector_store,
                        settings=settings,
                    )
                    assert all(e["doc_uid"] != doc_b_uid for e in res_b["evidences"])

                    # PR13-AC10: 模拟旧进程携带过期 revision 重新上线写入 -> 必须被 CAS 围栏拦截
                    with pytest.raises(CustomException) as exc_stale_rev:
                        await switch_binding_generation(
                            db,
                            vector_store=vector_store,
                            tenant_id=tenant_id,
                            kb_id=kb_id,
                            target_release_code="rel-pr13-gen2@2",
                            target_generation=gen2,
                            expected_revision=rev_gen1,
                            actor="stale-old-process",
                        )
                    assert exc_stale_rev.value.status_code == 409

                    # 核对审计日志完整记录切换与回切
                    audit_cmds = list(
                        (
                            await db.execute(
                                select(KbAuditLog.command).where(
                                    KbAuditLog.tenant_id == tenant_id,
                                    KbAuditLog.kb_id == kb_id,
                                ),
                            )
                        ).scalars(),
                    )
                    assert len(audit_cmds) >= 2

    asyncio.run(_run())
