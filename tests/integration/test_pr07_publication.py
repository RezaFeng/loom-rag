# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 22:20:00
# @Author  : yangyuexiong
# @File    : test_pr07_publication.py
"""PR07 真实 PostgreSQL + RustFS + Qdrant 索引核验、原子发布、未来生效、重建与清理集成验收测试（PR07-AC01..AC08）。"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import os
import subprocess
import sys
from collections.abc import Sequence
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import asyncpg
import pytest
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.core.config import BaseConfig
from app.core.enums import (
    BuildStatus,
    DocumentLifecycleStatus,
    IngestRunStatus,
    OutboxEventType,
    OutboxTargetStatus,
    TransitionConflictKind,
)
from app.core.transitions import IndexVerificationProof, default_clock, normalize_clock_time
from app.integrations.qdrant import QdrantHybridVectorStore
from app.integrations.storage import RustFSClient, build_raw_key
from app.integrations.vector_store import HybridVectorPoint, VectorCollectionTarget
from app.models.access import KbAuditLog
from app.models.document import KbActivePointer, KbDocBuild, KbDocument, KbIngestRun
from app.models.outbox import KbOutboxEvent
from app.models.release import KbBinding
from app.services.documents.transitions import delete_or_abolish_document
from app.services.evidence.search import execute_retrieval
from app.services.ingestion.transitions import (
    accept_submission,
    cancel_or_supersede_run,
    enqueue_due_retry,
)
from app.services.ingestion.worker_runner import run_ingest_worker_job
from app.services.publication.chunk_loader import load_build_chunks
from app.services.publication.delivery import (
    ack_outbox_target,
    dispatch_single_outbox_event,
    enqueue_outbox_event,
)
from app.services.publication.indexer import (
    build_chunk_doc_id,
    index_and_verify_build,
)
from app.services.publication.rebuild import rebuild_index_from_published_manifests
from app.services.publication.transitions import (
    activate_due_pending_effective_documents,
    publish_verified_build,
    verify_build_index,
)
from app.services.releases.service import ensure_default_binding
from app.utils.sparse_encoder import encode_document_sparse_terms
from app.utils.uuid_tools import deterministic_uuid5, generate_uuid7
from tests.fakes import DeterministicEmbeddingGateway

pytestmark = pytest.mark.skipif(
    os.getenv("KB_RUN_REAL_INTEGRATION") != "1",
    reason="仅在显式开启 KB_RUN_REAL_INTEGRATION=1 的真实 PG + RustFS + Qdrant 集成环境运行",
)

REPO_ROOT = Path(__file__).resolve().parents[2]
NATIVE_PDF_FIXTURE = REPO_ROOT / "tests" / "fixtures" / "pr01_baseline" / "native_chinese.pdf"

PG_HOST = os.getenv("PR07_PG_HOST") or os.getenv("POSTGRESQL_HOSTNAME") or "127.0.0.1"
PG_PORT = int(os.getenv("PR07_PG_PORT") or os.getenv("POSTGRESQL_PORT") or "25432")
PG_USER = os.getenv("PR07_PG_USER") or os.getenv("POSTGRESQL_USERNAME") or "ragpro"
PG_PASSWORD = os.getenv("PR07_PG_PASSWORD") or os.getenv("POSTGRESQL_PASSWORD") or "ragpro_dev_password"
PG_TEST_DB = os.getenv("PR07_PG_DB", "loom_rag_pr07_test")

RUSTFS_ENDPOINT = os.getenv("RUSTFS_ENDPOINT_URL") or "http://127.0.0.1:29000"
RUSTFS_ACCESS_KEY = os.getenv("RUSTFS_ACCESS_KEY") or "ragpro_access_key"
RUSTFS_SECRET_KEY = os.getenv("RUSTFS_SECRET_KEY") or "ragpro_secret_key_change_me"
RUSTFS_REGION = os.getenv("RUSTFS_REGION") or "cn-north-1"

QDRANT_URL = os.getenv("PR07_QDRANT_URL") or os.getenv("QDRANT_URL") or "http://127.0.0.1:26333"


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


def _build_session_factory(db_name: str) -> tuple[Any, Any]:
    url = f"postgresql+asyncpg://{PG_USER}:{PG_PASSWORD}@{PG_HOST}:{PG_PORT}/{db_name}"
    engine = create_async_engine(url, echo=False, poolclass=NullPool)
    factory = async_sessionmaker(bind=engine, expire_on_commit=False)
    return engine, factory


def _build_storage() -> RustFSClient:
    return RustFSClient(
        enabled=True,
        endpoint_url=RUSTFS_ENDPOINT,
        access_key=RUSTFS_ACCESS_KEY,
        secret_key=RUSTFS_SECRET_KEY,
        region=RUSTFS_REGION,
    )


def _build_settings() -> BaseConfig:
    return BaseConfig(
        ENV="test",
        DB_BACKEND="postgresql",
        POSTGRESQL_HOSTNAME=PG_HOST,
        POSTGRESQL_PORT=PG_PORT,
        POSTGRESQL_USERNAME=PG_USER,
        POSTGRESQL_PASSWORD=PG_PASSWORD,
        POSTGRESQL_DATABASE=PG_TEST_DB,
        RUSTFS_ENABLED=True,
        RUSTFS_ENDPOINT_URL=RUSTFS_ENDPOINT,
        RUSTFS_ACCESS_KEY=RUSTFS_ACCESS_KEY,
        RUSTFS_SECRET_KEY=RUSTFS_SECRET_KEY,
        RUSTFS_REGION=RUSTFS_REGION,
        QDRANT_ENABLED=True,
        QDRANT_URL=QDRANT_URL,
    )


def _build_vector_store() -> QdrantHybridVectorStore:
    return QdrantHybridVectorStore.from_settings(_build_settings())


def _target_for(tenant_id: str, kb_id: str, generation: int = 1) -> VectorCollectionTarget:
    return VectorCollectionTarget(
        tenant_id=tenant_id,
        kb_id=kb_id,
        generation=generation,
        dimensions=1024,
        model="sparse_local_v1",
        allow_lexical_fallback=True,
    )


async def _delete_collection_if_exists(store: QdrantHybridVectorStore, target: VectorCollectionTarget) -> None:
    with contextlib.suppress(Exception):
        client = store._get_client()
        if await client.collection_exists(target.collection):
            await client.delete_collection(collection_name=target.collection)


@pytest.fixture(scope="module")
def pr07_pg_db() -> str:
    """创建并迁移隔离的 PR07 PostgreSQL 测试数据库。"""
    asyncio.run(_recreate_database(PG_TEST_DB))
    up = _run_alembic(["upgrade", "head"], db_name=PG_TEST_DB)
    assert up.returncode == 0, f"alembic upgrade head 失败:\n{up.stdout}\n{up.stderr}"
    return PG_TEST_DB


async def _upload_and_accept(
    session_factory: Any,
    storage: RustFSClient,
    *,
    tenant_id: str,
    kb_id: str,
    title: str,
    raw_bytes: bytes,
    mime_type: str = "text/markdown",
    client_doc_id: str | None = None,
    doc_uid: str | None = None,
    expected_version: int | None = None,
    mode: str = "create",
    effective_date: Any = None,
    clock: Any = default_clock,
) -> dict[str, Any]:
    raw_sha = hashlib.sha256(raw_bytes).hexdigest()
    raw_key = build_raw_key(raw_sha)
    await storage.put_object(storage.bucket_raw, raw_key, raw_bytes, content_type=mime_type)
    async with session_factory() as db:
        binding, _release = await ensure_default_binding(db, tenant_id=tenant_id, kb_id=kb_id)
        target_generation = int(binding.active_generation)
        sub_res = await accept_submission(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            submission_key=f"sub-{generate_uuid7()}",
            request_digest=hashlib.sha256(f"{tenant_id}:{kb_id}:{raw_sha}:{generate_uuid7()}".encode()).hexdigest(),
            title=title,
            mime_type=mime_type,
            raw_sha256=raw_sha,
            raw_object_key=raw_key,
            release_code=str(binding.active_release_code),
            generation=target_generation,
            byte_size=len(raw_bytes),
            client_doc_id=client_doc_id,
            doc_uid=doc_uid,
            expected_version=expected_version,
            forbid_existing=(mode == "create"),
            require_existing=(mode == "replace"),
            effective_date=effective_date,
            clock=clock,
            auto_commit=True,
        )
    assert sub_res.data is not None
    return {
        "doc_uid": sub_res.data.doc_uid,
        "run_uid": sub_res.data.run_uid,
        "doc_version": sub_res.data.doc_version,
        "generation": target_generation,
        "raw_object_key": raw_key,
        "raw_sha256": raw_sha,
    }


async def _load_chunks_for_build(
    session_factory: Any,
    *,
    storage: RustFSClient,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    build_uid: str,
) -> list[Any]:
    async with session_factory() as db:
        return await load_build_chunks(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=doc_uid,
            build_uid=build_uid,
            storage=storage,
        )


class _SingleItemUpsertFaultVectorStore(QdrantHybridVectorStore):
    """包装真实 QdrantHybridVectorStore，仅在首轮 upsert 丢弃指定目标点以触发核验阻断，其余透传真实 Qdrant。"""

    def __init__(self, *, fail_first_doc_id: str) -> None:
        super().__init__(settings=_build_settings())
        self.fail_first_doc_id = fail_first_doc_id
        self.injected = False
        self.sent_doc_ids_per_call: list[list[str]] = []

    async def upsert_points(
        self,
        target: VectorCollectionTarget,
        points: Sequence[HybridVectorPoint],
    ) -> None:
        sent_ids = [pt.point_id for pt in points]
        self.sent_doc_ids_per_call.append(sent_ids)
        if not self.injected and self.fail_first_doc_id in sent_ids:
            self.injected = True
            filtered = [pt for pt in points if pt.point_id != self.fail_first_doc_id]
            if filtered:
                await super().upsert_points(target, filtered)
            return
        await super().upsert_points(target, points)


class _OutageToggleVectorStore(QdrantHybridVectorStore):
    """可切换写入故障与正常透传的真实 Qdrant 混合向量存储包装器。"""

    def __init__(self) -> None:
        super().__init__(settings=_build_settings())
        self.outage = False

    async def upsert_points(
        self,
        target: VectorCollectionTarget,
        points: Sequence[HybridVectorPoint],
    ) -> None:
        if self.outage:
            raise ConnectionError("injected Qdrant outage during indexing")
        await super().upsert_points(target, points)


class _FailOnceDeleteStorage(RustFSClient):
    """首次 delete_object 注入临时故障，重放时透传真实 RustFS 删除。"""

    def __init__(self) -> None:
        super().__init__(
            enabled=True,
            endpoint_url=RUSTFS_ENDPOINT,
            access_key=RUSTFS_ACCESS_KEY,
            secret_key=RUSTFS_SECRET_KEY,
            region=RUSTFS_REGION,
        )
        self.fail_next_delete = False
        self.delete_attempts: list[tuple[str, str]] = []

    async def delete_object(self, bucket: str, key: str) -> None:
        self.delete_attempts.append((bucket, key))
        if self.fail_next_delete:
            self.fail_next_delete = False
            raise OSError(f"injected transient RustFS delete error for {bucket}/{key}")
        await super().delete_object(bucket, key)


# ---------------------------------------------------------------------------
# PR07-AC01: 双样本（Markdown + native_chinese.pdf）、单条 Bulk 失败阻塞 VERIFIED、局部重试与刷新核验
# ---------------------------------------------------------------------------


def test_pr07_ac01_dual_samples_single_item_bulk_failure_and_refresh_visibility(pr07_pg_db: str) -> None:
    """PR07-AC01: 双样本写入真实 Qdrant，注入单点缺失阻止 VERIFIED，局部重试仅补失败项，刷新后查询匹配清单。"""

    async def _run() -> None:
        engine, session_factory = _build_session_factory(pr07_pg_db)
        storage = _build_storage()
        vector_store = _build_vector_store()
        cfg = _build_settings()
        tenant_id = f"t-ac01-{generate_uuid7()[:8]}"
        kb_id = f"kb-ac01-{generate_uuid7()[:8]}"
        target = _target_for(tenant_id, kb_id, generation=1)

        try:
            await _ensure_rustfs_buckets(storage)
            assert (await vector_store.ping())["status"] == "ok"

            # 样本 1: 多段 Markdown（产生多个切块以便注入单点缺失失败）
            md_content = (
                "# 第一章 索引核验规范\n\n"
                + ("PR07_AC01_CLAUSE_ALPHA 规定逐项写入核验必须阻断缺块构建进入 VERIFIED。\n" * 18)
                + "\n## 第二章 刷新可见性\n\n"
                + ("PR07_AC01_CLAUSE_BETA 规定刷新后必须按构建标识与块序号核对文本与出处页码。\n" * 18)
            ).encode("utf-8")
            md_sub = await _upload_and_accept(
                session_factory,
                storage,
                tenant_id=tenant_id,
                kb_id=kb_id,
                title="pr07-ac01-spec.md",
                raw_bytes=md_content,
                mime_type="text/markdown",
            )
            md_staged = await run_ingest_worker_job(
                session_factory,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=md_sub["doc_uid"],
                run_uid=md_sub["run_uid"],
                worker_id="worker-ac01-md",
                storage_client=storage,
                model_gateway=DeterministicEmbeddingGateway(),
                settings=cfg,
                stage_only=True,
            )
            assert md_staged["status"] == "staged"
            md_build_uid = md_staged["build_uid"]
            md_epoch = md_staged["epoch"]
            md_chunks = await _load_chunks_for_build(
                session_factory,
                storage=storage,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=md_sub["doc_uid"],
                build_uid=md_build_uid,
            )
            assert len(md_chunks) >= 2

            target_fail_id = build_chunk_doc_id(md_build_uid, md_chunks[1].chunk_index)
            fault_store = _SingleItemUpsertFaultVectorStore(fail_first_doc_id=target_fail_id)
            fake_embed = DeterministicEmbeddingGateway()
            try:
                # 首轮写入：注入单点缺失 -> 必须阻止 VERIFIED
                async with session_factory() as db:
                    first_res = await index_and_verify_build(
                        fault_store,
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        doc_uid=md_sub["doc_uid"],
                        doc_version=md_sub["doc_version"],
                        generation=md_sub["generation"],
                        build_uid=md_build_uid,
                        chunks=md_chunks,
                        target=target,
                        db=db,
                        model_gateway=fake_embed,
                        manifest_digest=md_sub["raw_sha256"],
                        auto_retry_retryable=False,
                    )
                assert first_res.verified is False
                assert first_res.proof is not None
                assert first_res.proof.targets_verified is False
                assert first_res.proof.refresh_visible is False

                async with session_factory() as db:
                    blocked_verify = await verify_build_index(
                        db,
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        run_uid=md_sub["run_uid"],
                        build_uid=md_build_uid,
                        worker_owner="worker-ac01-md",
                        expected_epoch=md_epoch,
                        proof=first_res.proof,
                        auto_commit=True,
                    )
                    assert blocked_verify.applied is False
                    assert blocked_verify.error_code in {"INDEX_PROOF_CHUNK_MISMATCH", "INDEX_PROOF_UNVERIFIED"}

                # 二轮局部重试：仅补发失败项 target_fail_id，绝不重发已成功项
                async with session_factory() as db:
                    retry_res = await index_and_verify_build(
                        fault_store,
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        doc_uid=md_sub["doc_uid"],
                        doc_version=md_sub["doc_version"],
                        generation=md_sub["generation"],
                        build_uid=md_build_uid,
                        chunks=md_chunks,
                        target=target,
                        db=db,
                        model_gateway=fake_embed,
                        manifest_digest=md_sub["raw_sha256"],
                        only_doc_ids=(target_fail_id,),
                    )
                assert retry_res.verified is True
                assert retry_res.sent_batches == ((target_fail_id,),)
                assert fault_store.sent_doc_ids_per_call[1] == [target_fail_id]
                assert retry_res.proof is not None
                assert retry_res.proof.targets_verified is True
                assert retry_res.proof.refresh_visible is True
                assert retry_res.proof.chunk_count == len(md_chunks)

                async with session_factory() as db:
                    ok_verify = await verify_build_index(
                        db,
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        run_uid=md_sub["run_uid"],
                        build_uid=md_build_uid,
                        worker_owner="worker-ac01-md",
                        expected_epoch=md_epoch,
                        proof=retry_res.proof,
                        auto_commit=False,
                    )
                    assert ok_verify.applied is True
                    ok_pub = await publish_verified_build(
                        db,
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        run_uid=md_sub["run_uid"],
                        build_uid=md_build_uid,
                        worker_owner="worker-ac01-md",
                        expected_epoch=md_epoch,
                        actor="worker-ac01-md",
                        auto_commit=True,
                    )
                    assert ok_pub.applied is True
            finally:
                await fault_store.close()

            # 样本 2: 原生中文 PDF（tests/fixtures/pr01_baseline/native_chinese.pdf）走完整 Worker 真实索引与核验发布
            pdf_bytes = NATIVE_PDF_FIXTURE.read_bytes()
            pdf_sub = await _upload_and_accept(
                session_factory,
                storage,
                tenant_id=tenant_id,
                kb_id=kb_id,
                title="native_chinese.pdf",
                raw_bytes=pdf_bytes,
                mime_type="application/pdf",
            )
            pdf_done = await run_ingest_worker_job(
                session_factory,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=pdf_sub["doc_uid"],
                run_uid=pdf_sub["run_uid"],
                worker_id="worker-ac01-pdf",
                storage_client=storage,
                vector_store=vector_store,
                model_gateway=fake_embed,
                settings=cfg,
            )
            assert pdf_done["status"] == "completed"
            pdf_build_uid = pdf_done["build_uid"]

            # 通过真实 Qdrant 混合检索验证双样本均已可查且内容与构建标识精确一致
            async with session_factory() as db:
                md_ret = await execute_retrieval(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    query="PR07_AC01_CLAUSE_BETA",
                    top_k=10,
                    vector_store=vector_store,
                    model_gateway=fake_embed,
                    settings=cfg,
                )
            assert any(
                ev["doc_uid"] == md_sub["doc_uid"] and "PR07_AC01_CLAUSE_BETA" in str(ev.get("raw_text") or ev.get("content") or "")
                for ev in md_ret["evidences"]
            )
            assert any(c["build_uid"] == md_build_uid for c in md_ret["_meta"]["citations"])

            pdf_chunks = await _load_chunks_for_build(
                session_factory,
                storage=storage,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=pdf_sub["doc_uid"],
                build_uid=pdf_build_uid,
            )
            assert len(pdf_chunks) >= 1
            pdf_expected = {build_chunk_doc_id(pdf_build_uid, c.chunk_index): int(c.chunk_index) for c in pdf_chunks}
            pdf_non_empty = {
                build_chunk_doc_id(pdf_build_uid, c.chunk_index)
                for c in pdf_chunks
                if encode_document_sparse_terms(c.chunk_text, doc_title=c.doc_title, heading_path=c.heading_path)
            }
            pdf_vis = await vector_store.verify_build(
                target,
                build_uid=pdf_build_uid,
                doc_uid=pdf_sub["doc_uid"],
                doc_version=pdf_sub["doc_version"],
                expected_chunks=pdf_expected,
                non_empty_sparse_ids=pdf_non_empty,
            )
            assert pdf_vis is True
        finally:
            await _delete_collection_if_exists(vector_store, target)
            await vector_store.close()
            await storage.close()
            await engine.dispose()

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# PR07-AC02: v1 生效期间 Qdrant 故障上传 v2 -> v1 持续可读，恢复后完整 v2 仅切换一次
# ---------------------------------------------------------------------------


def test_pr07_ac02_v1_served_during_opensearch_outage_and_v2_recovers_cleanly(pr07_pg_db: str) -> None:
    """PR07-AC02: v1 生效后注入 Qdrant 写入故障上传 v2，v1 持续可读且 v2 明确失败，恢复后完整 v2 仅切换指针一次。"""

    async def _run() -> None:
        engine, session_factory = _build_session_factory(pr07_pg_db)
        storage = _build_storage()
        toggle_store = _OutageToggleVectorStore()
        cfg = _build_settings()
        tenant_id = f"t-ac02-{generate_uuid7()[:8]}"
        kb_id = f"kb-ac02-{generate_uuid7()[:8]}"
        target = _target_for(tenant_id, kb_id, generation=1)
        now = normalize_clock_time(default_clock())

        try:
            await _ensure_rustfs_buckets(storage)
            v1_sub = await _upload_and_accept(
                session_factory,
                storage,
                tenant_id=tenant_id,
                kb_id=kb_id,
                title="policy-v1.md",
                client_doc_id="ac02-doc",
                raw_bytes="# 规范 v1\nPR07_AC02_V1_SERVED 第一版持续服务内容。".encode(),
                clock=lambda: now,
            )
            v1_done = await run_ingest_worker_job(
                session_factory,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=v1_sub["doc_uid"],
                run_uid=v1_sub["run_uid"],
                worker_id="worker-ac02-v1",
                storage_client=storage,
                vector_store=toggle_store,
                model_gateway=DeterministicEmbeddingGateway(),
                settings=cfg,
                clock=lambda: now,
            )
            assert v1_done["status"] == "completed"
            v1_build = v1_done["build_uid"]

            # 注入 Qdrant 写入不可用后上传 v2
            toggle_store.outage = True
            v2_sub = await _upload_and_accept(
                session_factory,
                storage,
                tenant_id=tenant_id,
                kb_id=kb_id,
                title="policy-v2.md",
                doc_uid=v1_sub["doc_uid"],
                expected_version=1,
                mode="replace",
                raw_bytes="# 规范 v2\nPR07_AC02_V2_RECOVERED 第二版恢复后生效内容。".encode(),
                clock=lambda: now + timedelta(seconds=5),
            )
            v2_failed = await run_ingest_worker_job(
                session_factory,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=v1_sub["doc_uid"],
                run_uid=v2_sub["run_uid"],
                worker_id="worker-ac02-v2-fail",
                storage_client=storage,
                vector_store=toggle_store,
                model_gateway=DeterministicEmbeddingGateway(),
                settings=cfg,
                clock=lambda: now + timedelta(seconds=6),
            )
            assert v2_failed["status"] == "retry_wait"
            assert v2_failed["error_code"] in {"VECTOR_STORE_UNAVAILABLE", "VECTOR_STORE_UPSERT_FAILED"}

            # 故障期间 PG 指针与真实 Qdrant 检索均维持 v1 完整可读
            async with session_factory() as db:
                ptr_during = (
                    await db.execute(
                        select(KbActivePointer).where(
                            KbActivePointer.tenant_id == tenant_id,
                            KbActivePointer.kb_id == kb_id,
                            KbActivePointer.doc_uid == v1_sub["doc_uid"],
                        ),
                    )
                ).scalar_one()
                assert ptr_during.active_build_uid == v1_build
                assert ptr_during.active_doc_version == 1
                assert ptr_during.revision == 1
                v2_run = (await db.execute(select(KbIngestRun).where(KbIngestRun.run_uid == v2_sub["run_uid"]))).scalar_one()
                assert v2_run.run_status == IngestRunStatus.RETRY_WAIT.value
                assert v2_run.error_code in {"VECTOR_STORE_UNAVAILABLE", "VECTOR_STORE_UPSERT_FAILED"}

                v1_ret = await execute_retrieval(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    query="PR07_AC02_V1_SERVED",
                    top_k=5,
                    vector_store=toggle_store,
                    model_gateway=DeterministicEmbeddingGateway(),
                    settings=cfg,
                )
            assert len(v1_ret["evidences"]) >= 1
            assert all(c["build_uid"] == v1_build for c in v1_ret["_meta"]["citations"])

            # 恢复 Qdrant -> 到期重试入队 -> 完整 v2 仅切换指针一次
            toggle_store.outage = False
            recover_time = now + timedelta(minutes=2)
            async with session_factory() as db:
                enq = await enqueue_due_retry(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    run_uid=v2_sub["run_uid"],
                    clock=lambda: recover_time,
                    auto_commit=True,
                )
                assert enq.applied is True

            v2_ok = await run_ingest_worker_job(
                session_factory,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=v1_sub["doc_uid"],
                run_uid=v2_sub["run_uid"],
                worker_id="worker-ac02-v2-ok",
                storage_client=storage,
                vector_store=toggle_store,
                model_gateway=DeterministicEmbeddingGateway(),
                settings=cfg,
                clock=lambda: recover_time + timedelta(seconds=1),
            )
            assert v2_ok["status"] == "completed"
            v2_build = v2_ok["build_uid"]

            async with session_factory() as db:
                ptr_after = (
                    await db.execute(
                        select(KbActivePointer).where(
                            KbActivePointer.tenant_id == tenant_id,
                            KbActivePointer.kb_id == kb_id,
                            KbActivePointer.doc_uid == v1_sub["doc_uid"],
                        ),
                    )
                ).scalar_one()
                assert ptr_after.active_build_uid == v2_build
                assert ptr_after.active_doc_version == 2
                assert ptr_after.revision == 2
                b1_row = (await db.execute(select(KbDocBuild).where(KbDocBuild.build_uid == v1_build))).scalar_one()
                b2_row = (await db.execute(select(KbDocBuild).where(KbDocBuild.build_uid == v2_build))).scalar_one()
                assert b1_row.build_status == BuildStatus.RETIRED.value
                assert b2_row.build_status == BuildStatus.PUBLISHED.value
        finally:
            await _delete_collection_if_exists(toggle_store, target)
            await toggle_store.close()
            await storage.close()
            await engine.dispose()

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# PR07-AC03: 重放乱序核验、过期发布、重复发布与单独投递确认
# ---------------------------------------------------------------------------


def test_pr07_ac03_replay_out_of_order_verify_stale_publish_duplicate_publish_and_delivery_ack(pr07_pg_db: str) -> None:
    """PR07-AC03: 乱序核验与过期发布无法激活，重复发布幂等返回原结果，单独投递确认零误退役。"""

    async def _run() -> None:
        engine, session_factory = _build_session_factory(pr07_pg_db)
        storage = _build_storage()
        vector_store = _build_vector_store()
        cfg = _build_settings()
        tenant_id = f"t-ac03-{generate_uuid7()[:8]}"
        kb_id = f"kb-ac03-{generate_uuid7()[:8]}"
        target = _target_for(tenant_id, kb_id, generation=1)

        try:
            await _ensure_rustfs_buckets(storage)
            v1_sub = await _upload_and_accept(
                session_factory,
                storage,
                tenant_id=tenant_id,
                kb_id=kb_id,
                title="ac03-v1.md",
                client_doc_id="ac03-doc",
                raw_bytes="# AC03 V1\n初版内容。".encode(),
            )
            v1_done = await run_ingest_worker_job(
                session_factory,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=v1_sub["doc_uid"],
                run_uid=v1_sub["run_uid"],
                worker_id="worker-ac03-v1",
                storage_client=storage,
                vector_store=vector_store,
                model_gateway=DeterministicEmbeddingGateway(),
                settings=cfg,
            )
            b1_uid = v1_done["build_uid"]

            v2_sub = await _upload_and_accept(
                session_factory,
                storage,
                tenant_id=tenant_id,
                kb_id=kb_id,
                title="ac03-v2.md",
                doc_uid=v1_sub["doc_uid"],
                expected_version=1,
                mode="replace",
                raw_bytes="# AC03 V2\n第二版内容。".encode(),
            )
            v2_done = await run_ingest_worker_job(
                session_factory,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=v1_sub["doc_uid"],
                run_uid=v2_sub["run_uid"],
                worker_id="worker-ac03-v2",
                storage_client=storage,
                vector_store=vector_store,
                model_gateway=DeterministicEmbeddingGateway(),
                settings=cfg,
            )
            b2_uid = v2_done["build_uid"]

            async with session_factory() as db:
                audit_before = len(
                    (
                        await db.execute(
                            select(KbAuditLog).where(
                                KbAuditLog.tenant_id == tenant_id,
                                KbAuditLog.kb_id == kb_id,
                                KbAuditLog.command == "publish_verified_build",
                            ),
                        )
                    )
                    .scalars()
                    .all(),
                )

                # 1. 重放乱序核验（针对已退役的 v1/b1）
                late_verify = await verify_build_index(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    run_uid=v1_sub["run_uid"],
                    build_uid=b1_uid,
                    worker_owner="worker-ac03-v1",
                    expected_epoch=v1_done["epoch"],
                    proof=IndexVerificationProof(
                        build_uid=b1_uid,
                        generation=1,
                        chunk_count=1,
                        expected_chunk_count=1,
                        vector_dim=1024,
                        expected_vector_dim=1024,
                        verified_targets=target.verified_targets,
                    ),
                    auto_commit=True,
                )
                assert late_verify.applied is False

                # 2. 重放过期发布（v1/b1）
                stale_pub = await publish_verified_build(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    run_uid=v1_sub["run_uid"],
                    build_uid=b1_uid,
                    worker_owner="worker-ac03-v1",
                    expected_epoch=v1_done["epoch"],
                    auto_commit=True,
                )
                assert stale_pub.applied is False

                # 3. 重放相同发布（v2/b2）-> 幂等返回原结果，零重复审计与零指针递增
                dup_pub = await publish_verified_build(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    run_uid=v2_sub["run_uid"],
                    build_uid=b2_uid,
                    worker_owner="worker-ac03-v2",
                    expected_epoch=v2_done["epoch"],
                    auto_commit=True,
                )
                assert dup_pub.applied is False
                assert dup_pub.conflict_kind == TransitionConflictKind.REPLAY_IDEMPOTENT
                assert dup_pub.data is not None
                assert dup_pub.data.build_uid == b2_uid
                assert dup_pub.data.pointer_revision == 2

                # 4. 重放针对当前有效构建 b2 的清理事件与单独投递确认 -> 零误退役
                rogue_del = await enqueue_outbox_event(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=v1_sub["doc_uid"],
                    doc_version=2,
                    build_uid=b2_uid,
                    dedup_key=deterministic_uuid5("rogue-del", b2_uid),
                    event_type=OutboxEventType.DELETE_VERSION,
                    payload={"doc_uid": v1_sub["doc_uid"], "retired_build_uid": b2_uid},
                )
                del_res = await dispatch_single_outbox_event(
                    db,
                    rogue_del,
                    storage_client=storage,
                    vector_store=vector_store,
                    retention_seconds=0,
                )
                assert del_res["acked"] is True
                assert del_res["cleaned"] is False
                assert del_res["skipped_reason"] == "active_pointer_referenced"

                ptr = (
                    await db.execute(
                        select(KbActivePointer).where(
                            KbActivePointer.tenant_id == tenant_id,
                            KbActivePointer.kb_id == kb_id,
                            KbActivePointer.doc_uid == v1_sub["doc_uid"],
                        ),
                    )
                ).scalar_one()
                assert ptr.active_build_uid == b2_uid
                assert ptr.revision == 2
                b2_row = (await db.execute(select(KbDocBuild).where(KbDocBuild.build_uid == b2_uid))).scalar_one()
                assert b2_row.build_status == BuildStatus.PUBLISHED.value
                audit_after = len(
                    (
                        await db.execute(
                            select(KbAuditLog).where(
                                KbAuditLog.tenant_id == tenant_id,
                                KbAuditLog.kb_id == kb_id,
                                KbAuditLog.command == "publish_verified_build",
                            ),
                        )
                    )
                    .scalars()
                    .all(),
                )
                assert audit_after == audit_before
        finally:
            await _delete_collection_if_exists(vector_store, target)
            await vector_store.close()
            await storage.close()
            await engine.dispose()

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# PR07-AC04: 发布事务中断回滚 + 取消与删除竞争（各代际不可见且迟到事件无法复活）
# ---------------------------------------------------------------------------


def test_pr07_ac04_mid_tx_rollback_and_concurrent_cancel_delete_races(pr07_pg_db: str) -> None:
    """PR07-AC04: 发布事务中断完整回滚；取消与删除竞争后迟到发布均受拒且无法复活已删文档。"""

    async def _run() -> None:
        engine, session_factory = _build_session_factory(pr07_pg_db)
        storage = _build_storage()
        vector_store = _build_vector_store()
        cfg = _build_settings()
        tenant_id = f"t-ac04-{generate_uuid7()[:8]}"
        kb_id = f"kb-ac04-{generate_uuid7()[:8]}"
        target = _target_for(tenant_id, kb_id, generation=1)

        try:
            await _ensure_rustfs_buckets(storage)

            # A. 事务中断回滚：stage + verify 后在 publish_verified_build(auto_commit=False) 主动回滚
            sub_a = await _upload_and_accept(
                session_factory,
                storage,
                tenant_id=tenant_id,
                kb_id=kb_id,
                title="ac04-rollback.md",
                raw_bytes="# AC04 Rollback\n事务中断测试内容。".encode(),
            )
            staged_a = await run_ingest_worker_job(
                session_factory,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=sub_a["doc_uid"],
                run_uid=sub_a["run_uid"],
                worker_id="worker-ac04-a",
                storage_client=storage,
                model_gateway=DeterministicEmbeddingGateway(),
                settings=cfg,
                stage_only=True,
            )
            chunks_a = await _load_chunks_for_build(
                session_factory,
                storage=storage,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=sub_a["doc_uid"],
                build_uid=staged_a["build_uid"],
            )
            async with session_factory() as db:
                idx_a = await index_and_verify_build(
                    vector_store,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=sub_a["doc_uid"],
                    doc_version=1,
                    generation=1,
                    build_uid=staged_a["build_uid"],
                    chunks=chunks_a,
                    target=target,
                    db=db,
                    model_gateway=DeterministicEmbeddingGateway(),
                )
            assert idx_a.verified
            assert idx_a.proof is not None
            async with session_factory() as db:
                ver_a = await verify_build_index(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    run_uid=sub_a["run_uid"],
                    build_uid=staged_a["build_uid"],
                    worker_owner="worker-ac04-a",
                    expected_epoch=staged_a["epoch"],
                    proof=idx_a.proof,
                    auto_commit=True,
                )
                assert ver_a.applied is True

            # 模拟 PG 提交前注入异常中断并回滚（原子回滚，零指针切换、零审计残留）
            async def _publish_and_abort() -> None:
                async with session_factory() as db:
                    try:
                        pub_uncommitted = await publish_verified_build(
                            db,
                            tenant_id=tenant_id,
                            kb_id=kb_id,
                            run_uid=sub_a["run_uid"],
                            build_uid=staged_a["build_uid"],
                            worker_owner="worker-ac04-a",
                            expected_epoch=staged_a["epoch"],
                            auto_commit=False,
                        )
                        assert pub_uncommitted.applied is True
                        raise RuntimeError("injected_mid_tx_failure")
                    except RuntimeError:
                        await db.rollback()
                        raise

            with pytest.raises(RuntimeError, match="injected_mid_tx_failure"):
                await _publish_and_abort()

            async with session_factory() as db:
                ptr_none = (
                    await db.execute(
                        select(KbActivePointer).where(
                            KbActivePointer.tenant_id == tenant_id,
                            KbActivePointer.kb_id == kb_id,
                            KbActivePointer.doc_uid == sub_a["doc_uid"],
                        ),
                    )
                ).scalar_one_or_none()
                assert ptr_none is None
                build_a = (await db.execute(select(KbDocBuild).where(KbDocBuild.build_uid == staged_a["build_uid"]))).scalar_one()
                assert build_a.build_status == BuildStatus.VERIFIED.value

            # B. 与取消竞争：取消后迟到 publish_verified_build 必须被拒绝
            async with session_factory() as db:
                cancel_res = await cancel_or_supersede_run(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    run_uid=sub_a["run_uid"],
                    target_status=IngestRunStatus.CANCELLED,
                    actor="admin",
                    reason="test cancel race",
                    auto_commit=True,
                )
                assert cancel_res.applied is True
                late_pub_after_cancel = await publish_verified_build(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    run_uid=sub_a["run_uid"],
                    build_uid=staged_a["build_uid"],
                    worker_owner="worker-ac04-a",
                    expected_epoch=staged_a["epoch"],
                    auto_commit=True,
                )
                assert late_pub_after_cancel.applied is False
                assert late_pub_after_cancel.error_code == "RUN_CANCELLED_OR_SUPERSEDED"

            # C. 真实双连接并发删除 vs 发布竞争（asyncio.Barrier(2)）+ 迟到事件不可复活
            sub_c1 = await _upload_and_accept(
                session_factory,
                storage,
                tenant_id=tenant_id,
                kb_id=kb_id,
                title="ac04-delete-race.md",
                client_doc_id="ac04-del-doc",
                raw_bytes="# AC04 Delete Race V1\n待删除旧版。".encode(),
            )
            done_c1 = await run_ingest_worker_job(
                session_factory,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=sub_c1["doc_uid"],
                run_uid=sub_c1["run_uid"],
                worker_id="worker-ac04-c1",
                storage_client=storage,
                vector_store=vector_store,
                model_gateway=DeterministicEmbeddingGateway(),
                settings=cfg,
            )
            assert done_c1["status"] == "completed"

            sub_c2 = await _upload_and_accept(
                session_factory,
                storage,
                tenant_id=tenant_id,
                kb_id=kb_id,
                title="ac04-delete-race-v2.md",
                doc_uid=sub_c1["doc_uid"],
                expected_version=1,
                mode="replace",
                raw_bytes="# AC04 Delete Race V2\n在途新版。".encode(),
            )
            staged_c2 = await run_ingest_worker_job(
                session_factory,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=sub_c1["doc_uid"],
                run_uid=sub_c2["run_uid"],
                worker_id="worker-ac04-c2",
                storage_client=storage,
                model_gateway=DeterministicEmbeddingGateway(),
                settings=cfg,
                stage_only=True,
            )
            chunks_c2 = await _load_chunks_for_build(
                session_factory,
                storage=storage,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=sub_c1["doc_uid"],
                build_uid=staged_c2["build_uid"],
            )
            async with session_factory() as db:
                idx_c2 = await index_and_verify_build(
                    vector_store,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=sub_c1["doc_uid"],
                    doc_version=2,
                    generation=1,
                    build_uid=staged_c2["build_uid"],
                    chunks=chunks_c2,
                    target=target,
                    db=db,
                    model_gateway=DeterministicEmbeddingGateway(),
                )
            assert idx_c2.verified
            assert idx_c2.proof is not None
            async with session_factory() as db:
                await verify_build_index(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    run_uid=sub_c2["run_uid"],
                    build_uid=staged_c2["build_uid"],
                    worker_owner="worker-ac04-c2",
                    expected_epoch=staged_c2["epoch"],
                    proof=idx_c2.proof,
                    auto_commit=True,
                )

            barrier = asyncio.Barrier(2)

            async def _concurrent_delete() -> Any:
                async with session_factory() as del_db:
                    await barrier.wait()
                    return await delete_or_abolish_document(
                        del_db,
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        doc_uid=sub_c1["doc_uid"],
                        target_status=DocumentLifecycleStatus.DELETED,
                        actor="admin",
                        is_admin=True,
                        reason="concurrent delete race",
                        auto_commit=True,
                    )

            async def _concurrent_publish() -> Any:
                async with session_factory() as pub_db:
                    await barrier.wait()
                    return await publish_verified_build(
                        pub_db,
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        run_uid=sub_c2["run_uid"],
                        build_uid=staged_c2["build_uid"],
                        worker_owner="worker-ac04-c2",
                        expected_epoch=staged_c2["epoch"],
                        auto_commit=True,
                    )

            del_res, race_pub_res = await asyncio.gather(_concurrent_delete(), _concurrent_publish())
            assert del_res.applied is True

            # 无论并发锁竞争谁先提交，删除生效后最终状态必须为 DELETED、零有效指针，且后续迟到事件绝对无法复活
            async with session_factory() as db:
                late_resurrect = await publish_verified_build(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    run_uid=sub_c2["run_uid"],
                    build_uid=staged_c2["build_uid"],
                    worker_owner="worker-ac04-c2",
                    expected_epoch=staged_c2["epoch"],
                    auto_commit=True,
                )
                assert late_resurrect.applied is False

                ptrs = list(
                    (
                        await db.execute(
                            select(KbActivePointer).where(
                                KbActivePointer.tenant_id == tenant_id,
                                KbActivePointer.kb_id == kb_id,
                                KbActivePointer.doc_uid == sub_c1["doc_uid"],
                            ),
                        )
                    )
                    .scalars()
                    .all(),
                )
                assert ptrs == []
                doc_final = (await db.execute(select(KbDocument).where(KbDocument.doc_uid == sub_c1["doc_uid"]))).scalar_one()
                assert doc_final.lifecycle_status == DocumentLifecycleStatus.DELETED.value
                b_c2 = (await db.execute(select(KbDocBuild).where(KbDocBuild.build_uid == staged_c2["build_uid"]))).scalar_one()
                assert b_c2.build_status in {BuildStatus.DISCARDED.value, BuildStatus.RETIRED.value}
                if not race_pub_res.applied:
                    assert race_pub_res.error_code == "DOC_DELETED_OR_SUPERSEDED"
        finally:
            await _delete_collection_if_exists(vector_store, target)
            await vector_store.close()
            await storage.close()
            await engine.dispose()

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# PR07-AC05: 未来生效替换版本：到期前旧版继续服务，到期复核绑定/删除状态，有效候选原子激活
# ---------------------------------------------------------------------------


def test_pr07_ac05_future_effective_replacement_binding_change_delete_and_clock_activation(pr07_pg_db: str) -> None:
    """PR07-AC05: 未来生效替换版本到期前维持 v1，到期前删除或改绑定阻断激活，有效候选到期切换至 v2。"""

    async def _run() -> None:
        engine, session_factory = _build_session_factory(pr07_pg_db)
        storage = _build_storage()
        vector_store = _build_vector_store()
        cfg = _build_settings()
        tenant_id = f"t-ac05-{generate_uuid7()[:8]}"
        kb_main = f"kb-ac05-main-{generate_uuid7()[:8]}"
        kb_bind = f"kb-ac05-bind-{generate_uuid7()[:8]}"
        t0 = datetime(2026, 6, 1, 10, 0, 0, tzinfo=timezone(timedelta(hours=8)))
        eff_date = (t0 + timedelta(days=10)).date()

        try:
            await _ensure_rustfs_buckets(storage)

            async def _publish_v1_and_stage_future_v2(kb: str, tag: str) -> tuple[str, str, str]:
                s1 = await _upload_and_accept(
                    session_factory,
                    storage,
                    tenant_id=tenant_id,
                    kb_id=kb,
                    title=f"{tag}-v1.md",
                    client_doc_id=f"ac05-{tag}",
                    raw_bytes=f"# {tag} V1\nAC05_V1_{tag} 当前生效内容。".encode(),
                    clock=lambda: t0,
                )
                d1 = await run_ingest_worker_job(
                    session_factory,
                    tenant_id=tenant_id,
                    kb_id=kb,
                    doc_uid=s1["doc_uid"],
                    run_uid=s1["run_uid"],
                    worker_id=f"w-ac05-{tag}-v1",
                    storage_client=storage,
                    vector_store=vector_store,
                    model_gateway=DeterministicEmbeddingGateway(),
                    settings=cfg,
                    clock=lambda: t0,
                )
                assert d1["status"] == "completed"
                b1 = d1["build_uid"]

                s2 = await _upload_and_accept(
                    session_factory,
                    storage,
                    tenant_id=tenant_id,
                    kb_id=kb,
                    title=f"{tag}-v2.md",
                    doc_uid=s1["doc_uid"],
                    expected_version=1,
                    mode="replace",
                    effective_date=eff_date,
                    raw_bytes=f"# {tag} V2\nAC05_V2_{tag} 未来生效替换内容。".encode(),
                    clock=lambda: t0 + timedelta(hours=1),
                )
                d2 = await run_ingest_worker_job(
                    session_factory,
                    tenant_id=tenant_id,
                    kb_id=kb,
                    doc_uid=s1["doc_uid"],
                    run_uid=s2["run_uid"],
                    worker_id=f"w-ac05-{tag}-v2",
                    storage_client=storage,
                    vector_store=vector_store,
                    model_gateway=DeterministicEmbeddingGateway(),
                    settings=cfg,
                    clock=lambda: t0 + timedelta(hours=1),
                )
                assert d2["status"] == "completed"
                return s1["doc_uid"], b1, d2["build_uid"]

            doc_valid, b1_valid, b2_valid = await _publish_v1_and_stage_future_v2(kb_main, "valid")
            doc_del, b1_del, b2_del = await _publish_v1_and_stage_future_v2(kb_main, "deleted")
            doc_bind, b1_bind, b2_bind = await _publish_v1_and_stage_future_v2(kb_bind, "bindchg")

            # 到期前（T0 + 5 天）：全部指针仍指向 v1，且定时激活任务不得提前切换
            before_due = t0 + timedelta(days=5)
            async with session_factory() as db:
                early_summary = await activate_due_pending_effective_documents(
                    db,
                    tenant_id=tenant_id,
                    clock=lambda: before_due,
                    auto_commit=True,
                )
                assert early_summary.evaluated == 0
                assert early_summary.not_due_yet == 3
                for kb, duid, b1 in ((kb_main, doc_valid, b1_valid), (kb_main, doc_del, b1_del), (kb_bind, doc_bind, b1_bind)):
                    ptr = (
                        await db.execute(
                            select(KbActivePointer).where(
                                KbActivePointer.tenant_id == tenant_id,
                                KbActivePointer.kb_id == kb,
                                KbActivePointer.doc_uid == duid,
                            ),
                        )
                    ).scalar_one()
                    assert ptr.active_build_uid == b1
                    assert ptr.active_doc_version == 1

            # 到期前：删除 doc_del，并变更 kb_bind 的绑定 release_code
            async with session_factory() as db:
                await delete_or_abolish_document(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_main,
                    doc_uid=doc_del,
                    target_status=DocumentLifecycleStatus.DELETED,
                    actor="admin",
                    is_admin=True,
                    reason="delete before effective_date",
                    clock=lambda: before_due,
                    auto_commit=True,
                )
                await db.execute(
                    update(KbBinding).where(KbBinding.tenant_id == tenant_id, KbBinding.kb_id == kb_bind).values(active_release_code="rel-changed-before-due"),
                )
                await db.commit()

            # 推进受控时钟至到期日（T0 + 10 天）执行批量复核与激活
            due_time = t0 + timedelta(days=10)
            async with session_factory() as db:
                due_summary = await activate_due_pending_effective_documents(
                    db,
                    tenant_id=tenant_id,
                    clock=lambda: due_time,
                    auto_commit=True,
                )
                assert due_summary.evaluated == 3
                assert len(due_summary.activated) == 1
                assert due_summary.activated[0].doc_uid == doc_valid
                assert due_summary.activated[0].build_uid == b2_valid
                assert due_summary.activated[0].retired_build_uid == b1_valid

                rejected_by_doc = {item.doc_uid: item for item in due_summary.rejected}
                assert set(rejected_by_doc.keys()) == {doc_del, doc_bind}
                assert rejected_by_doc[doc_del].reason == "document_deleted_or_superseded"
                assert "binding_release_changed" in rejected_by_doc[doc_bind].reason

                # 校验最终指针状态
                ptr_valid = (
                    await db.execute(
                        select(KbActivePointer).where(
                            KbActivePointer.tenant_id == tenant_id,
                            KbActivePointer.kb_id == kb_main,
                            KbActivePointer.doc_uid == doc_valid,
                        ),
                    )
                ).scalar_one()
                assert ptr_valid.active_build_uid == b2_valid
                assert ptr_valid.active_doc_version == 2

                ptr_del = (
                    await db.execute(
                        select(KbActivePointer).where(
                            KbActivePointer.tenant_id == tenant_id,
                            KbActivePointer.kb_id == kb_main,
                            KbActivePointer.doc_uid == doc_del,
                        ),
                    )
                ).scalar_one_or_none()
                assert ptr_del is None

                ptr_bind = (
                    await db.execute(
                        select(KbActivePointer).where(
                            KbActivePointer.tenant_id == tenant_id,
                            KbActivePointer.kb_id == kb_bind,
                            KbActivePointer.doc_uid == doc_bind,
                        ),
                    )
                ).scalar_one()
                assert ptr_bind.active_build_uid == b1_bind
                assert ptr_bind.active_doc_version == 1

                for rejected_build in (b2_del, b2_bind):
                    b_row = (await db.execute(select(KbDocBuild).where(KbDocBuild.build_uid == rejected_build))).scalar_one()
                    assert b_row.build_status == BuildStatus.DISCARDED.value
        finally:
            await _delete_collection_if_exists(vector_store, _target_for(tenant_id, kb_main, generation=1))
            await _delete_collection_if_exists(vector_store, _target_for(tenant_id, kb_bind, generation=1))
            await vector_store.close()
            await storage.close()
            await engine.dispose()

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# PR07-AC06: 重切后块数变少无旧尾块；索引清空后从 RustFS 已发布清单全量重建且删除文档持续排除
# ---------------------------------------------------------------------------


def test_pr07_ac06_rechunk_fewer_chunks_and_rebuild_from_published_manifests(pr07_pg_db: str) -> None:
    """PR07-AC06: 重切块数变少后无旧尾块，清空 Qdrant 后从已发布 RustFS 清单重建并保持已删文档排除。"""

    async def _run() -> None:
        engine, session_factory = _build_session_factory(pr07_pg_db)
        storage = _build_storage()
        vector_store = _build_vector_store()
        cfg = _build_settings()
        tenant_id = f"t-ac06-{generate_uuid7()[:8]}"
        kb_id = f"kb-ac06-{generate_uuid7()[:8]}"
        target = _target_for(tenant_id, kb_id, generation=1)

        try:
            await _ensure_rustfs_buckets(storage)

            # 文档 A v1：较长文档产生较多切块
            long_md = (
                "# 第一章 初始条款\n\n"
                + ("AC06_V1_TAIL_MARKER 旧版本尾部冗余条款文本。\n" * 40)
                + "\n## 第二章 扩展条款\n\n"
                + ("AC06_V1_EXTRA_TAIL 旧版本第二章扩展内容。\n" * 40)
            ).encode("utf-8")
            sub_a1 = await _upload_and_accept(
                session_factory,
                storage,
                tenant_id=tenant_id,
                kb_id=kb_id,
                title="ac06-doc-a.md",
                client_doc_id="ac06-a",
                raw_bytes=long_md,
            )
            done_a1 = await run_ingest_worker_job(
                session_factory,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=sub_a1["doc_uid"],
                run_uid=sub_a1["run_uid"],
                worker_id="w-ac06-a1",
                storage_client=storage,
                vector_store=vector_store,
                model_gateway=DeterministicEmbeddingGateway(),
                settings=cfg,
            )
            assert done_a1["status"] == "completed"
            v1_chunk_count = done_a1["chunk_count"]
            assert v1_chunk_count >= 2

            # 文档 A v2：精简换版后块数严格变少
            short_md = "# 精简版条款\nAC06_V2_EXACT_CLAUSE 重建后必须精确命中且页码出处可复核。".encode()
            sub_a2 = await _upload_and_accept(
                session_factory,
                storage,
                tenant_id=tenant_id,
                kb_id=kb_id,
                title="ac06-doc-a.md",
                doc_uid=sub_a1["doc_uid"],
                expected_version=1,
                mode="replace",
                raw_bytes=short_md,
            )
            done_a2 = await run_ingest_worker_job(
                session_factory,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=sub_a1["doc_uid"],
                run_uid=sub_a2["run_uid"],
                worker_id="w-ac06-a2",
                storage_client=storage,
                vector_store=vector_store,
                model_gateway=DeterministicEmbeddingGateway(),
                settings=cfg,
            )
            assert done_a2["status"] == "completed"
            v2_build_a = done_a2["build_uid"]
            v2_chunk_count = done_a2["chunk_count"]
            assert v2_chunk_count < v1_chunk_count

            # 文档 B：发布后删除，重建时必须持续排除
            sub_b = await _upload_and_accept(
                session_factory,
                storage,
                tenant_id=tenant_id,
                kb_id=kb_id,
                title="ac06-doc-b.md",
                client_doc_id="ac06-b",
                raw_bytes="# 已删文档 B\nAC06_DELETED_DOC_SECRET 绝不能在重建后重现。".encode(),
            )
            done_b = await run_ingest_worker_job(
                session_factory,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=sub_b["doc_uid"],
                run_uid=sub_b["run_uid"],
                worker_id="w-ac06-b",
                storage_client=storage,
                vector_store=vector_store,
                model_gateway=DeterministicEmbeddingGateway(),
                settings=cfg,
            )
            assert done_b["status"] == "completed"
            async with session_factory() as db:
                await delete_or_abolish_document(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=sub_b["doc_uid"],
                    target_status=DocumentLifecycleStatus.DELETED,
                    actor="admin",
                    is_admin=True,
                    reason="exclude from rebuild",
                    auto_commit=True,
                )

            # 清空真实 Qdrant 集合并验证归零
            await _delete_collection_if_exists(vector_store, target)
            assert await vector_store.count_points(target) == 0

            # 从 PG PUBLISHED 生效指针对应的 RustFS 构建清单重建索引
            async with session_factory() as db:
                summary = await rebuild_index_from_published_manifests(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    generation=1,
                    storage=storage,
                    vector_store=vector_store,
                    model_gateway=DeterministicEmbeddingGateway(),
                )
            assert summary.documents_rebuilt == 1
            assert summary.chunks_rebuilt == v2_chunk_count
            assert summary.indexed_document_count == v2_chunk_count
            assert summary.verified_build_uids == (v2_build_a,)

            # 复核重建后命中：文档 A v2 精确命中，无旧尾块，已删文档 B 为 0 命中
            async with session_factory() as db:
                a_ret = await execute_retrieval(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    query="AC06_V2_EXACT_CLAUSE",
                    profile="lexical-fast",
                    top_k=10,
                    vector_store=vector_store,
                    model_gateway=DeterministicEmbeddingGateway(),
                    settings=cfg,
                )
                assert len(a_ret["evidences"]) == 1
                assert a_ret["evidences"][0]["doc_uid"] == sub_a1["doc_uid"]
                assert a_ret["evidences"][0]["doc_version"] == 2
                assert a_ret["_meta"]["citations"][0]["build_uid"] == v2_build_a
                assert a_ret["_meta"]["citations"][0]["page_start"] == 1

                tail_ret = await execute_retrieval(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    query="AC06_V1_TAIL_MARKER",
                    profile="lexical-fast",
                    top_k=10,
                    vector_store=vector_store,
                    model_gateway=DeterministicEmbeddingGateway(),
                    settings=cfg,
                )
                assert tail_ret["evidences"] == []

                del_ret = await execute_retrieval(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    query="AC06_DELETED_DOC_SECRET",
                    profile="lexical-fast",
                    top_k=10,
                    vector_store=vector_store,
                    model_gateway=DeterministicEmbeddingGateway(),
                    settings=cfg,
                )
                assert del_ret["evidences"] == []
        finally:
            await _delete_collection_if_exists(vector_store, target)
            await vector_store.close()
            await storage.close()
            await engine.dispose()

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# PR07-AC07: 引用安全构建回收 + RustFS 删除失败重放恢复（保留共享原件与在用构建）
# ---------------------------------------------------------------------------


def test_pr07_ac07_reference_safe_cleanup_with_rustfs_failure_retry(pr07_pg_db: str) -> None:
    """PR07-AC07: 仅回收无引用且过保留期的退役构建；RustFS 删除失败可安全重放，共享原件与有效构建完整保留。"""

    async def _run() -> None:
        engine, session_factory = _build_session_factory(pr07_pg_db)
        storage = _FailOnceDeleteStorage()
        vector_store = _build_vector_store()
        cfg = _build_settings()
        tenant_id = f"t-ac07-{generate_uuid7()[:8]}"
        kb_id = f"kb-ac07-{generate_uuid7()[:8]}"
        target = _target_for(tenant_id, kb_id, generation=1)
        t0 = datetime(2026, 7, 1, 12, 0, 0, tzinfo=timezone(timedelta(hours=8)))

        try:
            await _ensure_rustfs_buckets(storage)
            shared_bytes = "# 共享原件文档\nAC07_SHARED_RAW_CONTENT 换版复测共享原件保护。".encode()

            sub1 = await _upload_and_accept(
                session_factory,
                storage,
                tenant_id=tenant_id,
                kb_id=kb_id,
                title="ac07-v1.md",
                client_doc_id="ac07-doc",
                raw_bytes=shared_bytes,
                clock=lambda: t0,
            )
            done1 = await run_ingest_worker_job(
                session_factory,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=sub1["doc_uid"],
                run_uid=sub1["run_uid"],
                worker_id="w-ac07-v1",
                storage_client=storage,
                vector_store=vector_store,
                model_gateway=DeterministicEmbeddingGateway(),
                settings=cfg,
                clock=lambda: t0,
            )
            b1_uid = done1["build_uid"]
            b1_docpack = done1["docpack_object_key"]
            shared_raw_key = sub1["raw_object_key"]

            # 换版 v2（复用同一原件字节 -> 共享 raw_object_key），b1 自动退役并入队 DELETE_VERSION
            sub2 = await _upload_and_accept(
                session_factory,
                storage,
                tenant_id=tenant_id,
                kb_id=kb_id,
                title="ac07-v2.md",
                doc_uid=sub1["doc_uid"],
                expected_version=1,
                mode="replace",
                raw_bytes=shared_bytes,
                clock=lambda: t0 + timedelta(seconds=10),
            )
            done2 = await run_ingest_worker_job(
                session_factory,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=sub1["doc_uid"],
                run_uid=sub2["run_uid"],
                worker_id="w-ac07-v2",
                storage_client=storage,
                vector_store=vector_store,
                model_gateway=DeterministicEmbeddingGateway(),
                settings=cfg,
                clock=lambda: t0 + timedelta(seconds=10),
            )
            b2_uid = done2["build_uid"]
            b2_docpack = done2["docpack_object_key"]

            async with session_factory() as db:
                del_ev = (
                    await db.execute(
                        select(KbOutboxEvent).where(
                            KbOutboxEvent.tenant_id == tenant_id,
                            KbOutboxEvent.kb_id == kb_id,
                            KbOutboxEvent.build_uid == b1_uid,
                            KbOutboxEvent.event_type == OutboxEventType.DELETE_VERSION.value,
                        ),
                    )
                ).scalar_one()
                del_ev_id = int(del_ev.id)

                # 1. 保留期内（t0 + 60s < 3600s）-> 延后 next_retry_at 且不递增 retry_count、绝不死信（PR07-DOM-001）
                r_early = await dispatch_single_outbox_event(
                    db,
                    del_ev,
                    storage_client=storage,
                    vector_store=vector_store,
                    retention_seconds=3600,
                    backoff_seconds=0,
                    clock=lambda: t0 + timedelta(seconds=60),
                )
                assert r_early["acked"] is False
                assert r_early["dead_lettered"] is False
                assert r_early["deferred"] is True
                assert r_early["retry_count"] == 0
                assert r_early["retry_after_seconds"] >= 3500
                assert r_early["skipped_reason"] == "within_retention_period"
                await db.refresh(del_ev)
                assert del_ev.retry_count == 0
                assert del_ev.target_status == OutboxTargetStatus.RETRY_WAIT.value
                assert del_ev.next_retry_at is not None
                assert await storage.head_object(storage.bucket_docpack, b1_docpack)

                # 2. 过保留期后首次执行注入 RustFS delete_object 故障 -> 不确认事件，进入 RETRYING
                storage.fail_next_delete = True
                await db.execute(
                    update(KbOutboxEvent).where(KbOutboxEvent.id == del_ev_id).values(locked_until=None, next_retry_at=None),
                )
                await db.commit()
                ev_retry1 = (await db.execute(select(KbOutboxEvent).where(KbOutboxEvent.id == del_ev_id))).scalar_one()
                r_fail = await dispatch_single_outbox_event(
                    db,
                    ev_retry1,
                    storage_client=storage,
                    vector_store=vector_store,
                    retention_seconds=3600,
                    backoff_seconds=0,
                    clock=lambda: t0 + timedelta(hours=2),
                )
                assert r_fail["acked"] is False
                assert r_fail["skipped_reason"] == "storage_delete_failed"
                assert len(r_fail["failed_storage_objects"]) == 1

                # 3. RustFS 恢复后重放 -> 回收成功，仅删除 b1 专属 DocPack 与向量点
                await db.execute(
                    update(KbOutboxEvent).where(KbOutboxEvent.id == del_ev_id).values(locked_until=None, next_retry_at=None),
                )
                await db.commit()
                ev_retry2 = (await db.execute(select(KbOutboxEvent).where(KbOutboxEvent.id == del_ev_id))).scalar_one()
                r_ok = await dispatch_single_outbox_event(
                    db,
                    ev_retry2,
                    storage_client=storage,
                    vector_store=vector_store,
                    retention_seconds=3600,
                    backoff_seconds=0,
                    clock=lambda: t0 + timedelta(hours=2, minutes=1),
                )
                assert r_ok["acked"] is True
                assert r_ok["cleaned"] is True
                assert r_ok["preserved_raw_object_key"] == shared_raw_key

            # 验证：b1 DocPack 已删、b1 Qdrant 点归零；共享原件与在用 b2 完整保留
            with pytest.raises(FileNotFoundError):
                await storage.head_object(storage.bucket_docpack, b1_docpack)
            assert await storage.head_object(storage.bucket_raw, shared_raw_key)
            assert await storage.head_object(storage.bucket_docpack, b2_docpack)

            b1_count = await vector_store.count_points(target, build_uid=b1_uid)
            b2_count = await vector_store.count_points(target, build_uid=b2_uid)
            assert b1_count == 0
            assert b2_count >= 1
        finally:
            await _delete_collection_if_exists(vector_store, target)
            await vector_store.close()
            await storage.close()
            await engine.dispose()

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# PR07-AC08: 单独确认投递与重放旧构建 ACK 均无法切换生效指针或 active_version
# ---------------------------------------------------------------------------


def test_pr07_ac08_delivery_ack_and_legacy_upsert_ack_cannot_promote_pointer(pr07_pg_db: str) -> None:
    """PR07-AC08: ack_outbox_target 与重放遗留 UPSERT_INDEX ACK 均绝对无法切换 KbActivePointer 或 active_version。"""

    async def _run() -> None:
        engine, session_factory = _build_session_factory(pr07_pg_db)
        storage = _build_storage()
        vector_store = _build_vector_store()
        cfg = _build_settings()
        tenant_id = f"t-ac08-{generate_uuid7()[:8]}"
        kb_id = f"kb-ac08-{generate_uuid7()[:8]}"
        target = _target_for(tenant_id, kb_id, generation=1)

        try:
            await _ensure_rustfs_buckets(storage)
            sub1 = await _upload_and_accept(
                session_factory,
                storage,
                tenant_id=tenant_id,
                kb_id=kb_id,
                title="ac08-v1.md",
                client_doc_id="ac08-doc",
                raw_bytes="# AC08 V1\n已发布初版。".encode(),
            )
            done1 = await run_ingest_worker_job(
                session_factory,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=sub1["doc_uid"],
                run_uid=sub1["run_uid"],
                worker_id="w-ac08-v1",
                storage_client=storage,
                vector_store=vector_store,
                model_gateway=DeterministicEmbeddingGateway(),
                settings=cfg,
            )
            b1_uid = done1["build_uid"]

            # 暂存 v2（不发布），此时 stage_only 会登记 UPSERT_INDEX 事件
            sub2 = await _upload_and_accept(
                session_factory,
                storage,
                tenant_id=tenant_id,
                kb_id=kb_id,
                title="ac08-v2.md",
                doc_uid=sub1["doc_uid"],
                expected_version=1,
                mode="replace",
                raw_bytes="# AC08 V2\n未发布的候选新版。".encode(),
            )
            staged2 = await run_ingest_worker_job(
                session_factory,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=sub1["doc_uid"],
                run_uid=sub2["run_uid"],
                worker_id="w-ac08-v2",
                storage_client=storage,
                model_gateway=DeterministicEmbeddingGateway(),
                settings=cfg,
                stage_only=True,
            )
            b2_uid = staged2["build_uid"]

            async with session_factory() as db:
                ev1 = (
                    await db.execute(
                        select(KbOutboxEvent).where(
                            KbOutboxEvent.tenant_id == tenant_id,
                            KbOutboxEvent.kb_id == kb_id,
                            KbOutboxEvent.build_uid == b2_uid,
                            KbOutboxEvent.event_type == OutboxEventType.UPSERT_INDEX.value,
                        ),
                    )
                ).scalar_one()

                # 1. 直接调用 ack_outbox_target 确认投递
                done_mask = await ack_outbox_target(db, event_id=int(ev1.id), completed_bit=int(ev1.target_mask))
                assert done_mask == int(ev1.target_mask)
                await db.refresh(ev1)
                assert ev1.target_status == OutboxTargetStatus.DELIVERED.value

                # 2. 构造并重放遗留 UPSERT_INDEX（带 target_version/target_build_uid）经 dispatch_single_outbox_event
                legacy_ev = await enqueue_outbox_event(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=sub1["doc_uid"],
                    doc_version=2,
                    build_uid=b2_uid,
                    dedup_key=deterministic_uuid5("legacy-replay-ack", b2_uid),
                    event_type=OutboxEventType.UPSERT_INDEX,
                    payload={
                        "doc_uid": sub1["doc_uid"],
                        "target_version": 2,
                        "target_build_uid": b2_uid,
                        "previous_build_uid": b1_uid,
                        "generation": 1,
                    },
                )
                replay_res = await dispatch_single_outbox_event(
                    db,
                    legacy_ev,
                    storage_client=storage,
                    vector_store=vector_store,
                    model_gateway=DeterministicEmbeddingGateway(),
                )
                assert replay_res["acked"] is True
                assert replay_res["promoted"] is False

                # 校验两次确认均绝对未切换 KbActivePointer 或 KbDocument.active_version
                ptr = (
                    await db.execute(
                        select(KbActivePointer).where(
                            KbActivePointer.tenant_id == tenant_id,
                            KbActivePointer.kb_id == kb_id,
                            KbActivePointer.doc_uid == sub1["doc_uid"],
                        ),
                    )
                ).scalar_one()
                assert ptr.active_build_uid == b1_uid
                assert ptr.active_doc_version == 1
                assert ptr.revision == 1

                doc = (await db.execute(select(KbDocument).where(KbDocument.doc_uid == sub1["doc_uid"]))).scalar_one()
                assert doc.active_version == 1
        finally:
            await _delete_collection_if_exists(vector_store, target)
            await vector_store.close()
            await storage.close()
            await engine.dispose()

    asyncio.run(_run())
