# -*- coding: utf-8 -*-
# @Time    : 2026-12-25 18:20:00
# @Author  : yangyuexiong
# @File    : test_document_upload_architecture.py
"""文档上传协议一致性、任务进度与失败原因契约、事务存储补偿及孤儿对象回收回归测试。"""

import asyncio
import hashlib
import os
import time
from datetime import timedelta
from pathlib import Path

import httpx
import pytest
from sqlalchemy import select, update

from app.core import config as config_module
from app.core.enums import DocumentIngestStatus, IngestRunStatus
from app.db import session as db_session
from app.integrations.storage import RustFSClient
from app.models.document import KbDocBuild, KbDocument, KbIngestRun
from app.models.outbox import KbOutboxEvent
from app.models.raw_object import KbRawObject
from app.services import document_service
from app.services.document_service import reconcile_orphan_objects
from app.services.documents import raw_objects
from app.tasks import celery_app as celery_module
from app.tasks import ingest_tasks
from tests.ingest_support import create_ingest_app, submit_with_test_worker

app = create_ingest_app()


def test_multipart_upload_bounded_size_empty_and_vision_policy(
    isolated_db: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证 multipart 上传严格执行有界流式上限校验（413）、空文件拒绝（400）与策略校验（422）。"""
    del isolated_db
    original_max = app.state.settings.KB_MAX_UPLOAD_BYTES
    monkeypatch.setattr(app.state.settings, "KB_MAX_UPLOAD_BYTES", 1024)

    async def _run() -> None:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            headers = {"X-KB-ID": "kb-upload-limits"}

            # 1. 超过上限直接返回 413 且不会落库
            oversized = b"A" * 2048
            r_big = await client.post(
                "/v1/documents/upload?wait_timeout_ms=5000",
                headers=headers,
                files={"file": ("oversized.txt", oversized, "text/plain")},
            )
            assert r_big.status_code == 413, r_big.text
            assert r_big.json()["code"] == 41301

            # 2. 空文件返回 400
            r_empty = await client.post(
                "/v1/documents/upload?wait_timeout_ms=5000",
                headers=headers,
                files={"file": ("empty.txt", b"", "text/plain")},
            )
            assert r_empty.status_code == 400, r_empty.text
            assert r_empty.json()["code"] == 40001

            # 3. 非法 vision_policy 被参数校验拦截（应用统一将 RequestValidationError 映射为 400）
            r_bad_policy = await client.post(
                "/v1/documents/upload?wait_timeout_ms=5000",
                headers=headers,
                files={"file": ("valid.md", b"# OK\ncontent", "text/markdown")},
                data={"vision_policy": "invalid_policy"},
            )
            assert r_bad_policy.status_code == 400, r_bad_policy.text
            assert any("vision_policy" in str(item.get("loc")) for item in (r_bad_policy.json().get("data") or []))

    try:
        asyncio.run(_run())
    finally:
        app.state.settings.KB_MAX_UPLOAD_BYTES = original_max


def test_multipart_upload_client_doc_id_idempotency(isolated_db: Path) -> None:
    """验证 multipart 上传透传 client_doc_id 时重复提交命中幂等短路且不产生重复文档。"""
    del isolated_db

    async def _run() -> None:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            headers = {"X-KB-ID": "kb-idempotent"}
            payload_bytes = "# 幂等上传测试\n重复点击不得产生多份文档。".encode()

            r1 = await client.post(
                "/v1/documents/upload?wait_timeout_ms=10000",
                headers=headers,
                files={"file": ("idempotent.md", payload_bytes, "text/markdown")},
                data={"client_doc_id": "console:kb-idempotent:idempotent.md:100:1"},
            )
            assert r1.status_code == 200, r1.text
            d1 = r1.json()["data"]
            assert d1["idempotent_hit"] is False

            r2 = await client.post(
                "/v1/documents/upload?wait_timeout_ms=10000",
                headers=headers,
                files={"file": ("idempotent.md", payload_bytes, "text/markdown")},
                data={"client_doc_id": "console:kb-idempotent:idempotent.md:100:1"},
            )
            assert r2.status_code == 200, r2.text
            d2 = r2.json()["data"]
            assert d2["idempotent_hit"] is True
            assert d2["doc_uid"] == d1["doc_uid"]

            r_list = await client.get("/v1/documents", headers=headers)
            assert r_list.status_code == 200
            assert r_list.json()["data"]["total"] == 1

    asyncio.run(_run())


def test_pending_upgrade_keeps_active_file_and_reuses_run(isolated_db: Path) -> None:
    """换版排队期间重传应复用任务，原件应跟随生效版本，删除后立即不可读。"""
    del isolated_db

    async def _run() -> None:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test", headers={"X-KB-ID": "kb-active-raw"}) as client:
            data = {"client_doc_id": "doc-a"}
            first = await client.post("/v1/documents/upload?wait_timeout_ms=10000", files={"file": ("first.md", b"# Original", "text/markdown")}, data=data)
            assert first.status_code == 200
            path = "/v1/documents/" + first.json()["data"]["doc_uid"]
            files = {"file": ("second.md", b"# Replacement", "text/markdown")}
            url = "/v1/documents/upload?wait_timeout_ms=0"
            queued = await client.post(url, files=files, data=data)
            retry = await client.post(url, files=files, data=data)
            assert queued.status_code == retry.status_code == 202
            assert queued.json()["data"]["run_uid"] == retry.json()["data"]["run_uid"]
            assert (await client.get(path + "/raw")).content == b"# Original"
            assert (await client.delete(path)).is_success
            assert (await client.get(path + "/raw")).status_code == 404

    asyncio.run(_run())


def test_run_status_and_document_list_progress_warnings_error_retryable(isolated_db: Path) -> None:
    """验证 GET /v1/runs/{run_uid} 与 GET /v1/documents 返回阶段、进度、告警、失败原因与可重试状态。"""
    del isolated_db

    async def _run() -> None:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            headers = {"X-KB-ID": "kb-run-diagnostics"}

            # 1. 异步 202 入队状态检查
            r_queued = await client.post(
                "/v1/documents/upload?wait_timeout_ms=0",
                headers=headers,
                files={"file": ("async-status.md", "# 异步诊断文档\n验证进度与失败原因暴露。".encode(), "text/markdown")},
            )
            assert r_queued.status_code == 202, r_queued.text
            queued_data = r_queued.json()["data"]
            doc_uid = queued_data["doc_uid"]
            run_uid = queued_data["run_uid"]

            r_run_pending = await client.get(f"/v1/runs/{run_uid}", headers=headers)
            assert r_run_pending.status_code == 200, r_run_pending.text
            run_pending = r_run_pending.json()["data"]
            assert run_pending["run_status"] == IngestRunStatus.QUEUED.value
            assert run_pending["build_uid"] is None
            assert run_pending["progress_pct"] == 10
            assert run_pending["retryable"] is False
            assert run_pending["ingest_status"] == DocumentIngestStatus.QUEUED.value
            assert isinstance(run_pending["warnings"], list)

            r_docs_pending = await client.get("/v1/documents", headers=headers)
            assert r_docs_pending.status_code == 200
            doc_row_pending = r_docs_pending.json()["data"]["records"][0]
            assert doc_row_pending["run_uid"] == run_uid
            assert doc_row_pending["run_status"] == IngestRunStatus.QUEUED.value
            assert doc_row_pending["current_stage"] == "queued"
            assert doc_row_pending["ingest_progress"] == 10
            assert doc_row_pending["retryable"] is False

            # 2. 模拟解析失败并核对 error_code / error_detail / retryable=True
            async with db_session.AsyncSessionLocal() as db:
                await db.execute(
                    update(KbIngestRun)
                    .where(KbIngestRun.run_uid == run_uid)
                    .values(
                        run_status=IngestRunStatus.FAILED.value,
                        current_stage="executing_pipeline",
                        error_code="ERR_PARSER_BROKEN",
                        error_detail="模拟 PDF 解析器遇到损坏交叉引用表",
                    ),
                )
                await db.execute(
                    update(KbDocument).where(KbDocument.doc_uid == doc_uid).values(ingest_status=DocumentIngestStatus.FAILED.value),
                )
                await db.commit()

            r_run_failed = await client.get(f"/v1/runs/{run_uid}", headers=headers)
            assert r_run_failed.status_code == 200
            run_failed = r_run_failed.json()["data"]
            assert run_failed["run_status"] == IngestRunStatus.FAILED.value
            assert run_failed["progress_pct"] == 0
            assert run_failed["error_code"] == "ERR_PARSER_BROKEN"
            assert "交叉引用表" in str(run_failed["error_detail"])
            assert run_failed["retryable"] is True

            r_docs_failed = await client.get("/v1/documents", headers=headers)
            assert r_docs_failed.status_code == 200
            doc_row_failed = r_docs_failed.json()["data"]["records"][0]
            assert doc_row_failed["error_code"] == "ERR_PARSER_BROKEN"
            assert "交叉引用表" in str(doc_row_failed["error_detail"])
            assert doc_row_failed["retryable"] is True

            # 3. 毒文档隔离状态 retryable 必须为 False（同时更新权威 KbIngestRun.run_status=POISONED）
            async with db_session.AsyncSessionLocal() as db:
                await db.execute(
                    update(KbIngestRun).where(KbIngestRun.run_uid == run_uid).values(run_status=IngestRunStatus.POISONED.value),
                )
                await db.execute(
                    update(KbDocument).where(KbDocument.doc_uid == doc_uid).values(ingest_status=DocumentIngestStatus.POISONED.value),
                )
                await db.commit()

            r_run_poisoned = await client.get(f"/v1/runs/{run_uid}", headers=headers)
            assert r_run_poisoned.status_code == 200
            assert r_run_poisoned.json()["data"]["retryable"] is False

    asyncio.run(_run())


def test_submit_document_storage_compensation_on_db_commit_failure(
    isolated_db: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证 PR17 契约：数据库受理失败时先保留原件并登记回收意图，宽限期后仅回收无引用孤儿，绝不误删共享原件。"""
    del isolated_db

    async def _run() -> None:
        cfg = config_module.get_config()
        storage = RustFSClient.from_settings(cfg)
        now = raw_objects.default_clock()
        monkeypatch.setattr(raw_objects, "default_clock", lambda: now)

        async def _failing_accept(*_args: object, **_kwargs: object) -> object:
            raise RuntimeError("simulated db commit failure")

        try:
            # 场景 1：全新原件写入后数据库受理失败 -> 立即保留原件并登记回收意图；宽限期后安全回收
            orphan_bytes = "# 孤儿原件补偿测试\n数据库提交失败时必须登记回收意图。".encode()
            orphan_sha = hashlib.sha256(orphan_bytes).hexdigest()
            orphan_raw_key = RustFSClient.build_raw_key(orphan_sha)

            with monkeypatch.context() as fault:
                fault.setattr(document_service, "accept_submission", _failing_accept)
                async with db_session.AsyncSessionLocal() as db:
                    with pytest.raises(RuntimeError, match="simulated db commit failure"):
                        await submit_with_test_worker(
                            db,
                            tenant_id="default-tenant",
                            kb_id="kb-comp",
                            title="orphan-fail.md",
                            raw_bytes=orphan_bytes,
                            mime_type="text/markdown",
                            wait_timeout_ms=0,
                            settings=cfg,
                            storage_client=storage,
                        )

            assert await storage.exists(storage.bucket_raw, orphan_raw_key)
            async with db_session.AsyncSessionLocal() as db:
                coord = (await db.execute(select(KbRawObject).where(KbRawObject.content_key == orphan_raw_key))).scalar_one()
                assert coord.writer_token is None
                assert coord.reclaim_after is not None
            async with db_session.AsyncSessionLocal() as db:
                assert await raw_objects.reclaim_raw_object(db, storage, orphan_raw_key, observed_key=orphan_raw_key) is None

            now += timedelta(seconds=cfg.KB_RAW_OBJECT_LEASE_GRACE_SECONDS + 1)
            async with db_session.AsyncSessionLocal() as db:
                reclaimed = await raw_objects.reclaim_raw_object(db, storage, orphan_raw_key, observed_key=orphan_raw_key)
                assert reclaimed == (orphan_raw_key, True)
            assert not await storage.exists(storage.bucket_raw, orphan_raw_key)

            # 场景 2：已有文档引用同一 SHA-256 原件，第二份文档受理失败 -> 宽限期后也绝不能误删共享原件
            shared_bytes = "# 共享内容原件\n多份文档共享相同 SHA-256 原件键。".encode()
            shared_sha = hashlib.sha256(shared_bytes).hexdigest()
            shared_raw_key = RustFSClient.build_raw_key(shared_sha)

            async with db_session.AsyncSessionLocal() as db:
                first_res = await submit_with_test_worker(
                    db,
                    tenant_id="default-tenant",
                    kb_id="kb-comp",
                    title="shared-1.md",
                    raw_bytes=shared_bytes,
                    mime_type="text/markdown",
                    wait_timeout_ms=10000,
                    settings=cfg,
                    storage_client=storage,
                )
                assert first_res["ingest_status"] == DocumentIngestStatus.COMPLETED.value
            assert await storage.exists(storage.bucket_raw, shared_raw_key)

            with monkeypatch.context() as fault:
                fault.setattr(document_service, "accept_submission", _failing_accept)
                async with db_session.AsyncSessionLocal() as db:
                    with pytest.raises(RuntimeError, match="simulated db commit failure"):
                        await submit_with_test_worker(
                            db,
                            tenant_id="default-tenant",
                            kb_id="kb-comp",
                            title="shared-2.md",
                            raw_bytes=shared_bytes,
                            mime_type="text/markdown",
                            wait_timeout_ms=0,
                            settings=cfg,
                            storage_client=storage,
                        )

            now += timedelta(seconds=cfg.KB_RAW_OBJECT_LEASE_GRACE_SECONDS + 1)
            async with db_session.AsyncSessionLocal() as db:
                assert await raw_objects.reclaim_raw_object(db, storage, shared_raw_key, observed_key=shared_raw_key) is None
            assert await storage.exists(storage.bucket_raw, shared_raw_key)
        finally:
            await storage.close()

    asyncio.run(_run())


def test_reconcile_orphan_objects_respects_references_and_grace_period(isolated_db: Path) -> None:
    """验证孤儿对象回收仅清理超宽限期的无引用文件，保护活文档、在途宽限期对象并注册 Beat 任务。"""
    del isolated_db

    beat_tasks = {entry["task"] for entry in celery_module.celery_app.conf.beat_schedule.values()}
    assert celery_module.BEAT_TASK_RECONCILE_ORPHAN_OBJECTS in beat_tasks
    assert ingest_tasks.reconcile_orphan_objects_task.name == celery_module.BEAT_TASK_RECONCILE_ORPHAN_OBJECTS
    assert celery_module.BEAT_TASK_RECONCILE_ORPHAN_OBJECTS in celery_module.celery_app.tasks

    async def _run() -> None:
        cfg = config_module.get_config()
        storage = RustFSClient.from_settings(cfg)
        try:
            async with db_session.AsyncSessionLocal() as db:
                res = await submit_with_test_worker(
                    db,
                    tenant_id="default-tenant",
                    kb_id="kb-gc",
                    title="live-doc.md",
                    raw_bytes="# 活文档\n原件与归档包必须受到孤儿回收保护。".encode(),
                    mime_type="text/markdown",
                    wait_timeout_ms=10000,
                    settings=cfg,
                    storage_client=storage,
                )
                doc_uid = res["doc_uid"]
                doc_row = (await db.execute(select(KbDocument).where(KbDocument.doc_uid == doc_uid))).scalar_one()
                live_raw_key = doc_row.raw_object_key
                live_docpack_key = (
                    await db.execute(select(KbDocBuild.docpack_object_key).where(KbDocBuild.build_uid == res["build_uid"]))
                ).scalar_one_or_none() or doc_row.docpack_object_key
                assert live_docpack_key

            # 写入 3 类已过宽限期的孤儿对象 + 1 个宽限期内的新鲜对象
            expired_raw_key = "aa/bb/expired_orphan_raw"
            expired_docpack_key = "aa/bb/expired_orphan_docpack.zip"
            expired_parquet_key = "default-tenant/kb-gc/expired_orphan.parquet"
            fresh_raw_key = "cc/dd/fresh_inflight_raw"

            await storage.put_object(storage.bucket_raw, expired_raw_key, b"orphan-raw")
            await storage.put_object(storage.bucket_docpack, expired_docpack_key, b"orphan-zip")
            await storage.put_object(storage.bucket_parquet, expired_parquet_key, b"orphan-parquet")
            await storage.put_object(storage.bucket_raw, fresh_raw_key, b"fresh-inflight")

            old_mtime = time.time() - 7200
            for bucket_name, key in (
                (storage.bucket_raw, expired_raw_key),
                (storage.bucket_docpack, expired_docpack_key),
                (storage.bucket_parquet, expired_parquet_key),
            ):
                p = storage.resolve_local_path(bucket_name, key)
                os.utime(p, (old_mtime, old_mtime))

            async with db_session.AsyncSessionLocal() as db:
                dry_report = await reconcile_orphan_objects(
                    db,
                    storage_client=storage,
                    settings=cfg,
                    grace_period_seconds=1800,
                    dry_run=True,
                )
                assert dry_report["orphan_total"] == 3
                assert dry_report["deleted_total"] == 0
                assert dry_report["skipped_within_grace_total"] >= 1

                real_report = await reconcile_orphan_objects(
                    db,
                    storage_client=storage,
                    settings=cfg,
                    grace_period_seconds=1800,
                    dry_run=False,
                )
                assert real_report["orphan_total"] == 3
                assert real_report["deleted_total"] == 3
                assert expired_raw_key in real_report["buckets"]["raw"]["deleted_keys"]
                assert expired_docpack_key in real_report["buckets"]["docpack"]["deleted_keys"]
                assert expired_parquet_key in real_report["buckets"]["parquet"]["deleted_keys"]

            # 活文档原件/归档包与宽限期内的对象必须完好保留，过期孤儿已删除
            assert await storage.exists(storage.bucket_raw, live_raw_key)
            assert await storage.exists(storage.bucket_docpack, live_docpack_key)
            assert await storage.exists(storage.bucket_raw, fresh_raw_key)
            assert not await storage.exists(storage.bucket_raw, expired_raw_key)
            assert not await storage.exists(storage.bucket_docpack, expired_docpack_key)
            assert not await storage.exists(storage.bucket_parquet, expired_parquet_key)
        finally:
            await storage.close()

    asyncio.run(_run())


def test_pr18_upload_replay_precedes_bulk_admission_limit(isolated_db: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """PR18-AC01 exercises the multipart route and the authoritative run and Outbox rows."""
    del isolated_db
    monkeypatch.setattr(app.state.settings, "KB_BULK_MAX_PENDING_PER_TENANT", 1)
    monkeypatch.setattr(app.state.settings, "KB_MAX_CONCURRENT_UPLOADS", 2)
    batch = "32129f3a-5165-41db-b252-c80944a69c12"

    async def verify() -> None:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
            headers={"X-KB-ID": "kb-pr18-upload"},
        ) as client:
            assert (await client.get("/v1/documents/upload-capabilities")).json()["data"]["max_concurrent_uploads"] == 2
            files = {"file": ("bulk.md", b"# Bulk", "text/markdown")}
            key = {"Idempotency-Key": "pr18-bulk-first"}
            data = {"batch_uid": batch}
            bulk = await client.post("/v1/documents/upload", files=files, data=data, headers=key)
            assert bulk.status_code == 202, bulk.text
            rejected_files = {"file": ("rejected.md", b"# Rejected", "text/markdown")}
            rejected = await client.post("/v1/documents/upload", files=rejected_files, data=data)
            assert rejected.status_code == 429, rejected.text
            assert int(rejected.headers["Retry-After"]) >= 1
            replay = await client.post("/v1/documents/upload", files=files, data=data, headers=key)
            assert replay.status_code == 202
            assert replay.json()["data"]["idempotent_hit"] is True
            assert replay.json()["data"]["run_uid"] == bulk.json()["data"]["run_uid"]
            assert (await client.post("/v1/documents/upload", files=files, headers=key)).status_code == 409
            single = await client.post("/v1/documents/upload", files={"file": ("single.md", b"# Single", "text/markdown")})
            assert single.status_code == 202, single.text
        async with db_session.AsyncSessionLocal() as db:
            runs = {run.run_uid: run for run in await db.scalars(select(KbIngestRun))}
            events = {event.dispatch_run_uid: event for event in await db.scalars(select(KbOutboxEvent))}
            bulk_uid = bulk.json()["data"]["run_uid"]
            single_uid = single.json()["data"]["run_uid"]
            assert set(runs) == set(events) == {bulk_uid, single_uid}
            assert (runs[bulk_uid].priority, runs[bulk_uid].batch_uid) == ("p2_bulk", batch)
            assert (runs[single_uid].priority, runs[single_uid].batch_uid) == ("p1_fasttrack", None)
            assert (events[bulk_uid].payload_json["priority"], events[bulk_uid].payload_json["batch_uid"]) == ("p2_bulk", batch)
            rejected_key = RustFSClient.build_raw_key(hashlib.sha256(b"# Rejected").hexdigest())
            assert not await db.scalar(select(KbRawObject.content_key).where(KbRawObject.content_key == rejected_key))

    asyncio.run(verify())
