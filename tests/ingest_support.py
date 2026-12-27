# -*- coding: utf-8 -*-
"""显式注入的测试消费者夹具。零生产钩子，在独立会话中驱动 QUEUED 任务完成以配合只读观察测试。"""

import asyncio
import contextlib
from typing import Any
from urllib.parse import parse_qs

from fastapi import FastAPI
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import BaseConfig
from app.core.enums import DocumentIngestStatus, IngestRunStatus
from app.db import session as db_session
from app.main import create_app
from app.models.document import KbDocBuild, KbDocTree, KbDocument, KbIngestRun
from app.services.document_service import submit_document
from app.services.ingestion.worker_runner import run_ingest_worker_job


async def _consume_queued_runs_once(
    *,
    seen_run_uids: set[str],
    **resources: Any,
) -> bool:
    """在独立会话中扫描并执行需要测试消费者推进的 QUEUED 任务（wait_timeout_ms > 0）。"""
    async with db_session.AsyncSessionLocal() as probe_db:
        rows = (
            await probe_db.execute(
                select(
                    KbIngestRun.tenant_id,
                    KbIngestRun.kb_id,
                    KbIngestRun.doc_uid,
                    KbIngestRun.run_uid,
                    KbIngestRun.checkpoint_json,
                ).where(KbIngestRun.run_status == IngestRunStatus.QUEUED.value),
            )
        ).all()

    consumed = False
    for row in rows:
        run_uid = str(row.run_uid)
        if run_uid in seen_run_uids:
            continue
        cp = row.checkpoint_json if isinstance(row.checkpoint_json, dict) else {}
        if not int(cp.get("wait_timeout_ms") or 0):
            continue
        seen_run_uids.add(run_uid)
        consumed = True
        await run_ingest_worker_job(
            db_session.AsyncSessionLocal,
            tenant_id=str(row.tenant_id),
            kb_id=str(row.kb_id),
            doc_uid=str(row.doc_uid),
            run_uid=run_uid,
            worker_id="fixture-worker",
            **resources,
        )
    return consumed


def _should_drive_test_worker(scope: dict[str, Any]) -> bool:
    """判断当前测试 HTTP 请求是否开启了非零 wait_timeout_ms 需要测试消费者协同推进。"""
    if scope.get("type") != "http" or scope.get("method") != "POST":
        return False
    path = str(scope.get("path") or "").rstrip("/")
    is_json_submit = path == "/v1/documents"
    is_upload_submit = path == "/v1/documents/upload"
    is_reparse = path.startswith("/v1/documents/") and path.endswith("/reparse")
    if not (is_json_submit or is_upload_submit or is_reparse):
        return False
    query_str = bytes(scope.get("query_string") or b"").decode("latin-1")
    params = parse_qs(query_str)
    if "wait_timeout_ms" in params:
        try:
            return int(params["wait_timeout_ms"][0]) > 0
        except (ValueError, IndexError):
            return False
    return False


class _TestWorkerObservationMiddleware:
    """仅用于测试夹具的 ASGI 包装器：在请求进入只读等待时于后台独立会话驱动测试 Worker。"""

    def __init__(self, app: Any, *, root_app: FastAPI) -> None:
        self.app = app
        self.root_app = root_app

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if not _should_drive_test_worker(scope):
            await self.app(scope, receive, send)
            return

        stop_event = asyncio.Event()
        seen_run_uids: set[str] = set()

        async def _pump_worker() -> None:
            while not stop_event.is_set():
                with contextlib.suppress(Exception):
                    await _consume_queued_runs_once(
                        seen_run_uids=seen_run_uids,
                        settings=self.root_app.state.settings,
                        storage_client=getattr(self.root_app.state, "rustfs_client", None),
                        opensearch_gateway=getattr(self.root_app.state, "opensearch_gateway", None),
                        model_gateway=getattr(self.root_app.state, "model_gateway", None),
                        vision_registry=getattr(self.root_app.state, "vision_registry", None),
                    )
                await asyncio.sleep(0.02)

        pump_task = asyncio.create_task(_pump_worker())
        try:
            await self.app(scope, receive, send)
        finally:
            stop_event.set()
            with contextlib.suppress(asyncio.CancelledError):
                await pump_task


def create_ingest_app(settings: BaseConfig | None = None) -> FastAPI:
    """创建连接测试消费者的 FastAPI 应用，零生产代码钩子。"""
    app = create_app(settings)
    app.add_middleware(_TestWorkerObservationMiddleware, root_app=app)
    return app


async def submit_with_test_worker(db: AsyncSession, **submission: Any) -> dict[str, Any]:
    """为直接调用受理用例的测试装配消费者与存储、索引依赖。"""
    store = submission.pop("store", None)
    gateway = submission.pop("opensearch_gateway", None)
    requested_wait = int(submission.pop("wait_timeout_ms", 8000))

    receipt = await submit_document(db, wait_timeout_ms=0, **submission)
    if requested_wait <= 0 or receipt.get("http_status") != 202 or receipt.get("idempotent_hit"):
        return receipt

    tenant_id = str(submission["tenant_id"])
    kb_id = str(submission["kb_id"])
    doc_uid = str(receipt["doc_uid"])
    run_uid = str(receipt["run_uid"])

    await run_ingest_worker_job(
        db_session.AsyncSessionLocal,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=doc_uid,
        run_uid=run_uid,
        worker_id="fixture-worker",
        settings=submission.get("settings"),
        storage_client=submission.get("storage_client"),
        store=store,
        opensearch_gateway=gateway,
    )

    async with db_session.AsyncSessionLocal() as read_db:
        doc = (
            await read_db.execute(
                select(KbDocument).where(
                    KbDocument.tenant_id == tenant_id,
                    KbDocument.kb_id == kb_id,
                    KbDocument.doc_uid == doc_uid,
                ),
            )
        ).scalar_one()
        run = (
            await read_db.execute(
                select(KbIngestRun).where(
                    KbIngestRun.tenant_id == tenant_id,
                    KbIngestRun.kb_id == kb_id,
                    KbIngestRun.run_uid == run_uid,
                ),
            )
        ).scalar_one()
        build = (await read_db.execute(select(KbDocBuild).where(KbDocBuild.build_uid == run.build_uid))).scalar_one_or_none() if run.build_uid else None
        tree = (
            (
                await read_db.execute(
                    select(KbDocTree).where(
                        KbDocTree.doc_uid == doc_uid,
                        KbDocTree.build_uid == run.build_uid,
                    ),
                )
            ).scalar_one_or_none()
            if run.build_uid
            else None
        )

    return {
        **receipt,
        "http_status": 200 if run.run_status == IngestRunStatus.SUCCEEDED.value else 202,
        "build_uid": run.build_uid,
        "active_version": int(doc.active_version),
        "lifecycle_status": doc.lifecycle_status,
        "ingest_status": (
            DocumentIngestStatus.COMPLETED_WITH_DEGRADATION.value
            if run.run_status == IngestRunStatus.SUCCEEDED.value and run.outcome == "DEGRADED"
            else DocumentIngestStatus.COMPLETED.value
            if run.run_status == IngestRunStatus.SUCCEEDED.value
            else doc.ingest_status
        ),
        "chunk_count": int(build.chunk_count or 0) if build is not None else 0,
        "warnings": list(tree.warnings_json or []) if tree is not None else list(receipt.get("warnings") or []),
    }


class ExistingIndexGateway:
    """显式模拟索引已存在的 OpenSearch 2.x 网关。"""

    async def detect_server_major_version(self) -> int:
        """固定为当前集成基线版本。"""
        return 2

    async def ensure_index(self, *, index: str, body: dict[str, Any]) -> bool:
        """索引已存在，无需创建。"""
        return False


class MemoryIndices(dict[str, dict[str, dict[str, Any]]]):
    """可按真实客户端协议探测和创建的内存索引。"""

    async def exists(self, *, index: str) -> bool:
        """按名称检查索引。"""
        return index in self

    async def create(self, *, index: str, body: dict[str, Any]) -> None:
        """按名称创建空索引。"""
        self.setdefault(index, {})

    async def refresh(self, *, index: str) -> dict[str, Any]:
        """内存索引即时可见，返回标准 OpenSearch refresh 响应。"""
        self.setdefault(index, {})
        return {"_shards": {"total": 1, "successful": 1, "failed": 0}}


class OpenSearchTestClient:
    """显式声明索引服务版本。"""

    async def info(self) -> dict[str, Any]:
        """提供版本协商响应。"""
        return {"version": {"number": "2.18.0"}}
