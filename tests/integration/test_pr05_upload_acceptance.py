# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 20:20:00
# @Author  : yangyuexiong
# @File    : test_pr05_upload_acceptance.py
"""PR05 真实 PostgreSQL + RustFS 流式上传、有界受理与任务查询集成验收测试（PR05-AC01..PR05-AC09）。"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import os
import subprocess
import sys
import time
from collections.abc import AsyncIterator, Generator
from pathlib import Path
from typing import Any

import asyncpg
import httpx
import pytest
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

from app.core.config import BaseConfig
from app.core.enums import IngestRunStatus
from app.db import session as db_session
from app.integrations.qdrant import QdrantHybridVectorStore
from app.integrations.storage import RustFSClient
from app.integrations.vector_store import VectorCollectionTarget
from app.main import create_app
from app.models.document import KbDocument, KbIngestRun
from app.models.outbox import KbOutboxEvent
from app.services.document_service import submit_document
from app.services.ingestion.worker_runner import run_ingest_worker_job
from tests.fakes import DeterministicEmbeddingGateway

pytestmark = pytest.mark.skipif(
    os.getenv("KB_RUN_REAL_INTEGRATION") != "1",
    reason="仅在显式开启 KB_RUN_REAL_INTEGRATION=1 的真实 PG + RustFS 集成环境运行",
)

REPO_ROOT = Path(__file__).resolve().parents[2]
PG_HOST = os.getenv("PR05_PG_HOST") or os.getenv("POSTGRESQL_HOSTNAME") or "127.0.0.1"
PG_PORT = int(os.getenv("PR05_PG_PORT") or os.getenv("POSTGRESQL_PORT") or "25432")
PG_USER = os.getenv("PR05_PG_USER") or os.getenv("POSTGRESQL_USERNAME") or "ragpro"
PG_PASSWORD = os.getenv("PR05_PG_PASSWORD") or os.getenv("POSTGRESQL_PASSWORD") or "ragpro_dev_password"
PG_TEST_DB = os.getenv("PR05_PG_DB", "loom_rag_pr05_test")

RUSTFS_ENDPOINT = os.getenv("RUSTFS_ENDPOINT_URL") or "http://127.0.0.1:29000"
RUSTFS_ACCESS_KEY = os.getenv("RUSTFS_ACCESS_KEY") or "ragpro_access_key"
RUSTFS_SECRET_KEY = os.getenv("RUSTFS_SECRET_KEY") or "ragpro_secret_key_change_me"
RUSTFS_REGION = os.getenv("RUSTFS_REGION") or "cn-north-1"
QDRANT_URL = os.getenv("PR05_QDRANT_URL") or os.getenv("QDRANT_URL") or "http://127.0.0.1:26333"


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


async def _ensure_rustfs_buckets(client: RustFSClient) -> None:
    def _create_if_missing() -> None:
        s3 = client._get_client()
        for bucket in (client.bucket_raw, client.bucket_docpack, client.bucket_parquet):
            try:
                s3.head_bucket(Bucket=bucket)
            except Exception:  # noqa: BLE001
                s3.create_bucket(Bucket=bucket)

    await client._run_sync(_create_if_missing)
    assert await client.ping()


@pytest.fixture(scope="module")
def pr05_pg_and_rustfs(tmp_path_factory: pytest.TempPathFactory) -> Generator[tuple[BaseConfig, RustFSClient, Path], None, None]:
    """初始化隔离的真实 PG 测试库（Alembic 升级至 head）与真实 RustFS 客户端。"""
    asyncio.run(_recreate_database(PG_TEST_DB))
    upgrade = _run_alembic(["upgrade", "head"], db_name=PG_TEST_DB)
    assert upgrade.returncode == 0, f"Alembic upgrade head 失败:\n{upgrade.stdout}\n{upgrade.stderr}"

    upload_tmp_dir = tmp_path_factory.mktemp("pr05_upload_tmp")
    settings = BaseConfig(
        ENV="test",
        DB_BACKEND="postgresql",
        POSTGRESQL_HOSTNAME=PG_HOST,
        POSTGRESQL_PORT=PG_PORT,
        POSTGRESQL_USERNAME=PG_USER,
        POSTGRESQL_PASSWORD=PG_PASSWORD,
        POSTGRESQL_DATABASE=PG_TEST_DB,
        REDIS_ENABLED=False,
        CELERY_BROKER_URL="redis://127.0.0.1:1/0",
        RUSTFS_ENABLED=True,
        RUSTFS_ENDPOINT_URL=RUSTFS_ENDPOINT,
        RUSTFS_ACCESS_KEY=RUSTFS_ACCESS_KEY,
        RUSTFS_SECRET_KEY=RUSTFS_SECRET_KEY,
        RUSTFS_REGION=RUSTFS_REGION,
        QDRANT_ENABLED=True,
        QDRANT_URL=QDRANT_URL,
        KB_UPLOAD_TEMP_DIR=str(upload_tmp_dir),
        KB_VISION_PROVIDERS=[],
        VISION_LOCAL_OCR_ENABLED=False,
    )
    storage = RustFSClient.from_settings(settings)
    asyncio.run(_ensure_rustfs_buckets(storage))

    pg_engine = create_async_engine(settings.pg_async_url, poolclass=NullPool, future=True)
    old_engine = db_session.engine
    db_session.configure_engine(pg_engine)
    try:
        yield settings, storage, upload_tmp_dir
    finally:
        db_session.configure_engine(old_engine)
        asyncio.run(pg_engine.dispose())
        asyncio.run(storage.close())


def _build_app(settings: BaseConfig, storage: RustFSClient) -> Any:
    app = create_app(settings)
    app.state.rustfs_client = storage
    return app


async def _count_runs_and_outbox(tenant_id: str, kb_id: str) -> tuple[int, int]:
    async with db_session.AsyncSessionLocal() as db:
        runs = int(
            (
                await db.execute(
                    select(func.count())
                    .select_from(KbIngestRun)
                    .where(
                        KbIngestRun.tenant_id == tenant_id,
                        KbIngestRun.kb_id == kb_id,
                    ),
                )
            ).scalar_one(),
        )
        outbox = int(
            (
                await db.execute(
                    select(func.count())
                    .select_from(KbOutboxEvent)
                    .where(
                        KbOutboxEvent.tenant_id == tenant_id,
                        KbOutboxEvent.kb_id == kb_id,
                    ),
                )
            ).scalar_one(),
        )
        return runs, outbox


def test_pr05_ac01_capabilities_100mib_exact_boundary_and_lowered_config(
    pr05_pg_and_rustfs: tuple[BaseConfig, RustFSClient, Path],
) -> None:
    """PR05-AC01: 能力下发、104857599/104857600 受理与 104857601 拒收（413/41301），以及下调配置复测。"""
    base_settings, storage, upload_tmp_dir = pr05_pg_and_rustfs
    settings = base_settings.model_copy(deep=True)
    app = _build_app(settings, storage)
    kb_id = "kb-pr05-ac01"
    headers = {"X-Tenant-ID": "tenant-pr05", "X-KB-ID": kb_id}

    async def _run() -> None:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            # 1. 读取默认上传能力
            cap_resp = await client.get("/v1/documents/upload-capabilities", headers=headers)
            assert cap_resp.status_code == 200, cap_resp.text
            caps = cap_resp.json()["data"]
            assert caps["max_upload_bytes"] == 104_857_600
            assert caps["multipart_overhead_bytes"] == 2_097_152
            assert caps["max_request_body_bytes"] == 104_857_600 + 2_097_152
            assert caps["default_wait_timeout_ms"] == 0
            assert caps["allow_replace"] is True

            # 2. 精确边界 104857599 与 104857600 合法格式通过，104857601 返回 413/41301
            payload_minus1 = b"#" + b"a" * (104_857_599 - 1)
            r_m1 = await client.post(
                "/v1/documents/upload",
                headers={**headers, "Idempotency-Key": "ac01-minus1"},
                files={"file": ("bound-m1.md", payload_minus1, "text/markdown")},
            )
            assert r_m1.status_code == 202, r_m1.text
            d_m1 = r_m1.json()["data"]
            assert d_m1["build_uid"] is None
            assert r_m1.headers.get("location") == f"/v1/runs/{d_m1['run_uid']}"
            assert r_m1.headers.get("idempotency-key") == "ac01-minus1"
            sha_m1 = hashlib.sha256(payload_minus1).hexdigest()
            assert await storage.exists(storage.bucket_raw, RustFSClient.build_raw_key(sha_m1))
            del payload_minus1

            payload_exact = b"#" + b"b" * (104_857_600 - 1)
            r_exact = await client.post(
                "/v1/documents/upload",
                headers={**headers, "Idempotency-Key": "ac01-exact"},
                files={"file": ("bound-exact.md", payload_exact, "text/markdown")},
            )
            assert r_exact.status_code == 202, r_exact.text
            sha_exact = hashlib.sha256(payload_exact).hexdigest()
            assert await storage.exists(storage.bucket_raw, RustFSClient.build_raw_key(sha_exact))
            del payload_exact

            runs_before, _ = await _count_runs_and_outbox("tenant-pr05", kb_id)
            assert runs_before == 2

            payload_plus1 = b"#" + b"c" * 104_857_600
            r_p1 = await client.post(
                "/v1/documents/upload",
                headers={**headers, "Idempotency-Key": "ac01-plus1"},
                files={"file": ("bound-p1.md", payload_plus1, "text/markdown")},
            )
            del payload_plus1
            assert r_p1.status_code == 413, r_p1.text
            assert r_p1.json()["code"] == 41301
            runs_after, _ = await _count_runs_and_outbox("tenant-pr05", kb_id)
            assert runs_after == 2

            # 3. 下调配置复测
            app.state.settings.KB_MAX_UPLOAD_BYTES = 2048
            cap_low = (await client.get("/v1/documents/upload-capabilities", headers=headers)).json()["data"]
            assert cap_low["max_upload_bytes"] == 2048

            r_ok_low = await client.post(
                "/v1/documents/upload",
                headers={**headers, "Idempotency-Key": "ac01-low-ok"},
                files={"file": ("low-ok.md", b"x" * 2048, "text/markdown")},
            )
            assert r_ok_low.status_code == 202, r_ok_low.text

            r_over_low = await client.post(
                "/v1/documents/upload",
                headers={**headers, "Idempotency-Key": "ac01-low-over"},
                files={"file": ("low-over.md", b"x" * 2049, "text/markdown")},
            )
            assert r_over_low.status_code == 413, r_over_low.text
            assert r_over_low.json()["code"] == 41301

            # 清理检查：临时目录零残留
            assert list(upload_tmp_dir.glob("upload_*.tmp")) == []

    asyncio.run(_run())


def test_pr05_ac02_chunked_no_content_length_json_and_temp_disk_budget(
    pr05_pg_and_rustfs: tuple[BaseConfig, RustFSClient, Path],
) -> None:
    """PR05-AC02: 省略 Content-Length、超出内联 JSON 上限与临时盘预算均即时止损并零临时文件残留。"""
    base_settings, storage, upload_tmp_dir = pr05_pg_and_rustfs
    settings = base_settings.model_copy(
        update={
            "KB_MAX_UPLOAD_BYTES": 4096,
            "KB_MULTIPART_OVERHEAD_BYTES": 1024,
            "KB_MAX_INLINE_JSON_BYTES": 1024,
            "KB_TEMP_DISK_BUDGET_BYTES": 3072,
        },
    )
    app = _build_app(settings, storage)
    kb_id = "kb-pr05-ac02"
    headers = {"X-Tenant-ID": "tenant-pr05", "X-KB-ID": kb_id}

    def _build_multipart_bytes(filename: str, payload: bytes, boundary: str = "pr05boundary") -> bytes:
        return (
            (f'--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="{filename}"\r\nContent-Type: text/markdown\r\n\r\n').encode()
            + payload
            + f"\r\n--{boundary}--\r\n".encode()
        )

    async def _chunk_gen(data: bytes, chunk_size: int = 256) -> AsyncIterator[bytes]:
        for idx in range(0, len(data), chunk_size):
            yield data[idx : idx + chunk_size]

    async def _run() -> None:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            # 1. 无 Content-Length 流式合法上传（<= temp_disk_budget & <= max_upload_bytes）
            raw_ok = _build_multipart_bytes("chunked-ok.md", b"# OK\n" + b"a" * 1000)
            r_ok = await client.post(
                "/v1/documents/upload",
                headers={**headers, "Content-Type": "multipart/form-data; boundary=pr05boundary"},
                content=_chunk_gen(raw_ok),
            )
            assert r_ok.status_code == 202, r_ok.text

            # 2. 无 Content-Length 超出总预算（> max_upload + overhead）立即 413/41301
            raw_over = _build_multipart_bytes("chunked-over.md", b"b" * 6000)
            r_over = await client.post(
                "/v1/documents/upload",
                headers={**headers, "Content-Type": "multipart/form-data; boundary=pr05boundary"},
                content=_chunk_gen(raw_over),
            )
            assert r_over.status_code == 413, r_over.text
            assert r_over.json()["code"] == 41301

            # 3. 超出临时盘预算（> 3072 但 <= 4096）-> 507/50701 并清理临时文件
            r_disk = await client.post(
                "/v1/documents/upload",
                headers=headers,
                files={"file": ("disk-over.md", b"d" * 3500, "text/markdown")},
            )
            assert r_disk.status_code == 507, r_disk.text
            assert r_disk.json()["code"] == 50701

            # 4. 内联 JSON 超限 -> 413/41301
            r_json = await client.post(
                "/v1/documents?wait_timeout_ms=0",
                headers=headers,
                json={"title": "big-inline.md", "content": "z" * 2000, "mime_type": "text/markdown"},
            )
            assert r_json.status_code == 413, r_json.text
            assert r_json.json()["code"] == 41301

            runs_cnt, _ = await _count_runs_and_outbox("tenant-pr05", kb_id)
            assert runs_cnt == 1
            assert list(upload_tmp_dir.glob("upload_*.tmp")) == []

    asyncio.run(_run())


def test_pr05_ac03_precheck_rejections_zero_runs(
    pr05_pg_and_rustfs: tuple[BaseConfig, RustFSClient, Path],
) -> None:
    """PR05-AC03: 坏包、加密文件与无视觉纯扫描件/图片在预检阶段拒绝（422/42201 等），PG 零任务。"""
    base_settings, storage, _ = pr05_pg_and_rustfs
    app = _build_app(base_settings.model_copy(deep=True), storage)
    kb_id = "kb-pr05-ac03"
    headers = {"X-Tenant-ID": "tenant-pr05", "X-KB-ID": kb_id}

    async def _run() -> None:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            # 1. 损坏 ZIP/DOCX -> 422/42204
            r_bad_zip = await client.post(
                "/v1/documents/upload",
                headers=headers,
                files={"file": ("corrupt.docx", b"PK\x03\x04corrupted_zip_payload", "application/vnd.openxmlformats-officedocument.wordprocessingml.document")},
            )
            assert r_bad_zip.status_code == 422, r_bad_zip.text
            assert r_bad_zip.json()["code"] == 42204

            # 2. 无视觉纯图片 -> 422/42201
            png_stub = b"\x89PNG\r\n\x1a\n" + b"\x00" * 64
            r_img = await client.post(
                "/v1/documents/upload",
                headers=headers,
                files={"file": ("scan.png", png_stub, "image/png")},
            )
            assert r_img.status_code == 422, r_img.text
            assert r_img.json()["code"] == 42201

            # 3. 真实密码加密 PDF（pikepdf 生成）-> 精确断言 422/42202
            import io

            import pikepdf

            enc_buf = io.BytesIO()
            with pikepdf.Pdf.new() as pdf:
                pdf.add_blank_page(page_size=(595, 842))
                pdf.save(enc_buf, encryption=pikepdf.Encryption(owner="owner-secret", user="user-secret", R=4))
            r_enc = await client.post(
                "/v1/documents/upload",
                headers=headers,
                files={"file": ("locked.pdf", enc_buf.getvalue(), "application/pdf")},
            )
            assert r_enc.status_code == 422, r_enc.text
            assert r_enc.json()["code"] == 42202

            runs_cnt, outbox_cnt = await _count_runs_and_outbox("tenant-pr05", kb_id)
            assert runs_cnt == 0
            assert outbox_cnt == 0

    asyncio.run(_run())


def test_pr05_ac04_create_vs_replace_version_conflict_and_cross_kb_auth(
    pr05_pg_and_rustfs: tuple[BaseConfig, RustFSClient, Path],
) -> None:
    """PR05-AC04: 同名新增区分身份、明确换版沿用 doc_uid 升版、期望版本冲突 409/40914、跨库替换 403/40301 无变更。"""
    base_settings, storage, _ = pr05_pg_and_rustfs
    app = _build_app(base_settings.model_copy(deep=True), storage)
    hdr_a = {"X-Tenant-ID": "tenant-pr05", "X-KB-ID": "kb-pr05-ac04-a"}
    hdr_b = {"X-Tenant-ID": "tenant-pr05", "X-KB-ID": "kb-pr05-ac04-b"}

    async def _run() -> None:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            # 1. 同名 create 两次 -> 分配两个不同 doc_uid
            r1 = await client.post(
                "/v1/documents/upload",
                headers=hdr_a,
                files={"file": ("policy.md", b"# Policy A1", "text/markdown")},
                data={"mode": "create"},
            )
            r2 = await client.post(
                "/v1/documents/upload",
                headers=hdr_a,
                files={"file": ("policy.md", b"# Policy A2", "text/markdown")},
                data={"mode": "create"},
            )
            assert r1.status_code == r2.status_code == 202
            doc_a1 = r1.json()["data"]["doc_uid"]
            doc_a2 = r2.json()["data"]["doc_uid"]
            assert doc_a1 != doc_a2

            # 2. 明确 replace 沿用 target_doc_uid 且分配 v2
            r_rep = await client.post(
                "/v1/documents/upload",
                headers=hdr_a,
                files={"file": ("policy-v2.md", b"# Policy A1 v2", "text/markdown")},
                data={"mode": "replace", "target_doc_uid": doc_a1, "expected_version": "1"},
            )
            assert r_rep.status_code == 202, r_rep.text
            assert r_rep.json()["data"]["doc_uid"] == doc_a1
            assert r_rep.json()["data"]["doc_version"] == 2

            # 3. 错误 expected_version -> 409/40914，版本保持 2
            r_conflict = await client.post(
                "/v1/documents/upload",
                headers=hdr_a,
                files={"file": ("policy-stale.md", b"# Stale", "text/markdown")},
                data={"mode": "replace", "target_doc_uid": doc_a1, "expected_version": "1"},
            )
            assert r_conflict.status_code == 409, r_conflict.text
            assert r_conflict.json()["code"] == 40914

            # 4. 跨库替换（kb-b 试图替换 kb-a 的 doc_a1）-> 403/40301 且 kb-a 文档零变更
            r_cross = await client.post(
                "/v1/documents/upload",
                headers=hdr_b,
                files={"file": ("hijack.md", b"# Hijack", "text/markdown")},
                data={"mode": "replace", "target_doc_uid": doc_a1},
            )
            assert r_cross.status_code == 403, r_cross.text
            assert r_cross.json()["code"] == 40301

            async with db_session.AsyncSessionLocal() as db:
                doc_row = (await db.execute(select(KbDocument).where(KbDocument.doc_uid == doc_a1))).scalar_one()
                assert int(doc_row.latest_version) == 2
                assert doc_row.kb_id == "kb-pr05-ac04-a"

    asyncio.run(_run())


def test_pr05_ac05_ac06_ac07_ac09_zero_wait_idempotency_cancel_and_broker_down(
    pr05_pg_and_rustfs: tuple[BaseConfig, RustFSClient, Path],
) -> None:
    """PR05-AC05/AC06/AC07/AC09: 零等待受理、Idempotency-Key 重放与 409/40930 冲突、短等待超时不取消、Broker 断开照常受理与取消语义。"""
    base_settings, storage, _ = pr05_pg_and_rustfs
    app = _build_app(base_settings.model_copy(deep=True), storage)
    kb_id = "kb-pr05-ac0509"
    headers = {"X-Tenant-ID": "tenant-pr05", "X-KB-ID": kb_id}

    async def _run() -> None:
        vector_store = QdrantHybridVectorStore.from_settings(base_settings)
        model_gateway = DeterministicEmbeddingGateway()
        try:
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                # 1. AC05 & AC09: Broker 不可达（127.0.0.1:1），wait_timeout_ms=0 照常返回 202 + Location + Idempotency-Key + build_uid=null
                idem_key = "pr05-ac06-idem-key-001"
                r1 = await client.post(
                    "/v1/documents/upload",
                    headers={**headers, "Idempotency-Key": idem_key},
                    files={"file": ("durable.md", b"# Durable Acceptance\nContent A", "text/markdown")},
                )
                assert r1.status_code == 202, r1.text
                d1 = r1.json()["data"]
                assert d1["build_uid"] is None
                assert d1["idempotent_hit"] is False
                assert r1.headers.get("idempotency-key") == idem_key
                assert r1.headers.get("location") == f"/v1/runs/{d1['run_uid']}"

                # 2. AC06: 同键同摘要重放 -> 返回原 run_uid（idempotent_hit=true），Outbox 仍只有 1 条
                r_replay = await client.post(
                    "/v1/documents/upload",
                    headers={**headers, "Idempotency-Key": idem_key},
                    files={"file": ("durable.md", b"# Durable Acceptance\nContent A", "text/markdown")},
                )
                assert r_replay.status_code == 202, r_replay.text
                d_replay = r_replay.json()["data"]
                assert d_replay["run_uid"] == d1["run_uid"]
                assert d_replay["doc_uid"] == d1["doc_uid"]
                assert d_replay["idempotent_hit"] is True
                runs_cnt, outbox_cnt = await _count_runs_and_outbox("tenant-pr05", kb_id)
                assert runs_cnt == 1
                assert outbox_cnt == 1

                # 3. AC06: 同键异摘要 -> 409/40930
                r_diff = await client.post(
                    "/v1/documents/upload",
                    headers={**headers, "Idempotency-Key": idem_key},
                    files={"file": ("durable.md", b"# DIFFERENT CONTENT", "text/markdown")},
                )
                assert r_diff.status_code == 409, r_diff.text
                assert r_diff.json()["code"] == 40930

                # 4. AC05: GET /v1/runs/{run_uid} 与 POST /v1/runs/{run_uid}/cancel（含重复取消幂等）
                r_run = await client.get(f"/v1/runs/{d1['run_uid']}", headers=headers)
                assert r_run.status_code == 200
                assert r_run.json()["data"]["run_status"] == IngestRunStatus.QUEUED.value
                assert r_run.json()["data"]["build_uid"] is None

                r_cancel_1 = await client.post(f"/v1/runs/{d1['run_uid']}/cancel", headers=headers)
                assert r_cancel_1.status_code == 200, r_cancel_1.text
                assert r_cancel_1.json()["data"]["run_status"] == IngestRunStatus.CANCELLED.value
                assert r_cancel_1.json()["data"]["already_terminal"] is False

                r_cancel_2 = await client.post(f"/v1/runs/{d1['run_uid']}/cancel", headers=headers)
                assert r_cancel_2.status_code == 200, r_cancel_2.text
                assert r_cancel_2.json()["data"]["already_terminal"] is True

                # 5. AC07: 短等待超时（120ms）返回 202 且绝不取消任务；随后 Worker 仍可执行成功，成功后再取消返回 409/40921
                t0 = time.perf_counter()
                r_wait = await client.post(
                    "/v1/documents/upload?wait_timeout_ms=120",
                    headers={**headers, "Idempotency-Key": "pr05-ac07-short-wait"},
                    files={"file": ("short-wait.md", b"# Short Wait\nShould stay queued after timeout", "text/markdown")},
                )
                elapsed = time.perf_counter() - t0
                assert r_wait.status_code == 202, r_wait.text
                assert elapsed >= 0.1
                wait_run_uid = r_wait.json()["data"]["run_uid"]
                wait_doc_uid = r_wait.json()["data"]["doc_uid"]

                r_after_timeout = await client.get(f"/v1/runs/{wait_run_uid}", headers=headers)
                assert r_after_timeout.json()["data"]["run_status"] == IngestRunStatus.QUEUED.value

                # 模拟独立 Worker 认领执行完成
                worker_res = await run_ingest_worker_job(
                    db_session.AsyncSessionLocal,
                    tenant_id="tenant-pr05",
                    kb_id=kb_id,
                    doc_uid=wait_doc_uid,
                    run_uid=wait_run_uid,
                    worker_id="pr05-integration-worker",
                    settings=base_settings,
                    storage_client=storage,
                    vector_store=vector_store,
                    model_gateway=model_gateway,
                )
                assert worker_res["status"] == "completed"

                # 已成功任务禁止迟到取消 -> 409/40921
                r_late_cancel = await client.post(f"/v1/runs/{wait_run_uid}/cancel", headers=headers)
                assert r_late_cancel.status_code == 409, r_late_cancel.text
                assert r_late_cancel.json()["code"] == 40921

                # 6. AC07 (PR05-SPEC-03): 短等待期间 Worker 在超时前完成 -> 返回 HTTP 200 COMPLETED
                async def _drive_worker_short_wait() -> None:
                    for _ in range(50):
                        await asyncio.sleep(0.05)
                        async with db_session.AsyncSessionLocal() as probe_db:
                            queued_row = (
                                await probe_db.execute(
                                    select(KbIngestRun)
                                    .where(
                                        KbIngestRun.tenant_id == "tenant-pr05",
                                        KbIngestRun.kb_id == kb_id,
                                        KbIngestRun.run_status == IngestRunStatus.QUEUED.value,
                                    )
                                    .order_by(KbIngestRun.id.desc())
                                    .limit(1),
                                )
                            ).scalar_one_or_none()
                        if queued_row is not None:
                            await run_ingest_worker_job(
                                db_session.AsyncSessionLocal,
                                tenant_id="tenant-pr05",
                                kb_id=kb_id,
                                doc_uid=str(queued_row.doc_uid),
                                run_uid=str(queued_row.run_uid),
                                worker_id="pr05-short-wait-worker",
                                settings=base_settings,
                                storage_client=storage,
                                vector_store=vector_store,
                                model_gateway=model_gateway,
                            )
                            return

                worker_bg = asyncio.create_task(_drive_worker_short_wait())
                try:
                    r_sync_ok = await client.post(
                        "/v1/documents/upload?wait_timeout_ms=5000",
                        headers={**headers, "Idempotency-Key": "pr05-ac07-short-wait-200"},
                        files={"file": ("short-wait-200.md", b"# Short Wait 200\nCompleted before timeout.", "text/markdown")},
                    )
                finally:
                    await worker_bg
                assert r_sync_ok.status_code == 200, r_sync_ok.text
                assert r_sync_ok.json()["data"]["ingest_status"] == "COMPLETED"
                assert r_sync_ok.json()["data"]["build_uid"] is not None

                # 7. AC07 (PR05-SPEC-03): 上传流中途取消/断开时彻底清理临时文件并归零临时盘预算
                from app.services.ingestion.upload_streaming import (
                    stream_reader_to_bounded_temp_file,
                    temp_disk_budget_tracker,
                )

                chunks_emitted = 0

                async def _aborting_reader(_size: int) -> bytes:
                    nonlocal chunks_emitted
                    chunks_emitted += 1
                    if chunks_emitted == 1:
                        return b"X" * 2048
                    raise asyncio.CancelledError("client disconnected mid-upload")

                budget_before = temp_disk_budget_tracker.used_bytes
                with pytest.raises(asyncio.CancelledError):
                    async with stream_reader_to_bounded_temp_file(
                        _aborting_reader,
                        max_upload_bytes=1024 * 1024,
                        temp_dir=base_settings.KB_UPLOAD_TEMP_DIR,
                        temp_disk_budget_bytes=1024 * 1024,
                    ):
                        pass
                assert temp_disk_budget_tracker.used_bytes == budget_before
        finally:
            target = VectorCollectionTarget(
                tenant_id="tenant-pr05",
                kb_id=kb_id,
                generation=1,
                dimensions=1024,
                model="sparse_local_v1",
                allow_lexical_fallback=True,
            )
            with contextlib.suppress(Exception):
                q_client = vector_store._get_client()
                if await q_client.collection_exists(target.collection):
                    await q_client.delete_collection(collection_name=target.collection)
            await vector_store.close()

    asyncio.run(_run())
    assert list(Path(base_settings.KB_UPLOAD_TEMP_DIR).glob("upload_*.tmp")) == []


def test_pr05_ac08_raw_object_rollback_with_concurrent_write_lease_protection(
    pr05_pg_and_rustfs: tuple[BaseConfig, RustFSClient, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """受理失败依旧保留原件，恢复后跨租户引用阻止清理。"""
    from app.services import document_service
    from app.services.documents import raw_objects

    settings, storage, _ = pr05_pg_and_rustfs
    body = f"# Shared raw {time.time_ns()}".encode()
    key = RustFSClient.build_raw_key(hashlib.sha256(body).hexdigest())

    async def fail_accept(*args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("simulated acceptance failure")

    async def submit(tenant_id: str) -> dict[str, Any]:
        async with db_session.AsyncSessionLocal() as db:
            return await submit_document(
                db,
                tenant_id=tenant_id,
                kb_id="kb-pr05-ac08",
                title="raw.md",
                raw_bytes=body,
                mime_type="text/markdown",
                wait_timeout_ms=0,
                settings=settings,
                storage_client=storage,
            )

    async def check() -> None:
        with monkeypatch.context() as fault:
            fault.setattr(document_service, "accept_submission", fail_accept)
            with pytest.raises(RuntimeError, match="simulated acceptance failure"):
                await submit("tenant-pr05-failed")
        assert await storage.get_object(storage.bucket_raw, key) == body
        winner = await asyncio.wait_for(submit("tenant-pr05-winner"), timeout=5)
        assert winner["http_status"] == 202
        async with db_session.AsyncSessionLocal() as db:
            assert await raw_objects.reclaim_raw_object(db, storage, key, observed_key=key) is None
        assert await storage.get_object(storage.bucket_raw, key) == body

    asyncio.run(check())


def test_pr17_ac01_fresh_object_releases_probe_and_late_delete_stays_fenced(
    pr05_pg_and_rustfs: tuple[BaseConfig, RustFSClient, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """HEAD freshness releases a probe, while uncertain deletion prevents physical key reuse."""
    from datetime import UTC, datetime, timedelta

    from app.services.documents import raw_objects

    _, storage, _ = pr05_pg_and_rustfs
    body = f"# Raw recovery {time.time_ns()}".encode()
    key = RustFSClient.build_raw_key(hashlib.sha256(body).hexdigest())
    delete = storage.delete_object

    async def recover() -> tuple[str, bool] | None:
        async with db_session.AsyncSessionLocal() as db:
            return await raw_objects.reclaim_raw_object(db, storage, key, observed_key=key, lease_seconds=1)

    async def check() -> None:
        now = raw_objects.default_clock()
        monkeypatch.setattr(raw_objects, "default_clock", lambda: now)
        await storage.put_object(storage.bucket_raw, key, body)
        async with db_session.AsyncSessionLocal() as db:
            result = await raw_objects.reclaim_raw_object(db, storage, key, observed_key=key, cutoff=datetime.now(UTC) - timedelta(hours=1))
            assert result == (key, False)
            write = await asyncio.wait_for(raw_objects.register_raw_write(db, key, lease_seconds=5), timeout=5)
            assert write.object_key == key
            await raw_objects.abandon_raw_write(db, write, grace_seconds=0, storage_settled=True)

        async def lost_reply(bucket: str, object_key: str) -> bool:
            await delete(bucket, object_key)
            raise TimeoutError("DELETE completed before transport timeout")

        with monkeypatch.context() as fault:
            fault.setattr(storage, "delete_object", lost_reply)
            assert await recover() == (key, False)
        assert not await storage.exists(storage.bucket_raw, key)
        async with db_session.AsyncSessionLocal() as db:
            waiting = asyncio.create_task(raw_objects.register_raw_write(db, key, lease_seconds=5))
            await asyncio.sleep(0.2)
            assert not waiting.done()
            now += timedelta(seconds=2)
            assert await recover() == (key, True)
            replacement = await asyncio.wait_for(waiting, timeout=5)
        assert replacement.object_key != key
        await storage.put_object(storage.bucket_raw, replacement.object_key, body)
        await delete(storage.bucket_raw, key)
        assert await storage.get_object(storage.bucket_raw, replacement.object_key) == body

    asyncio.run(check())
