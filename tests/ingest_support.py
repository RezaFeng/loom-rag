# -*- coding: utf-8 -*-
"""显式注入的测试消费者夹具。零生产钩子，在独立会话中驱动 QUEUED 任务完成并显式注入测试替身。"""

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
from tests.fakes import DeterministicEmbeddingGateway, InMemoryOpenSearchGateway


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
    """仅用于测试夹具的 ASGI 包装器：在 lifespan 启动后注入显式测试替身，并在等待期内驱动测试 Worker。"""

    def __init__(
        self,
        app: Any,
        *,
        root_app: FastAPI,
        opensearch_gateway: Any | None = None,
        model_gateway: Any | None = None,
        inject_fakes: bool = True,
    ) -> None:
        self.app = app
        self.root_app = root_app
        self.opensearch_gateway = opensearch_gateway
        self.model_gateway = model_gateway
        self.inject_fakes = inject_fakes
        self._fakes_initialized = False

    def _ensure_test_fakes_on_state(self) -> None:
        """在 lifespan 启动完成后（或无 lifespan 的 ASGITransport 首次请求时）为测试应用显式挂载内存替身。"""
        if not self.inject_fakes:
            return
        self._fakes_initialized = True
        if self.opensearch_gateway is not None:
            self.root_app.state.opensearch_gateway = self.opensearch_gateway
        elif getattr(self.root_app.state, "opensearch_gateway", None) is None:
            self.root_app.state.opensearch_gateway = InMemoryOpenSearchGateway()

        if self.model_gateway is not None:
            self.root_app.state.model_gateway = self.model_gateway
        else:
            existing_mg = getattr(self.root_app.state, "model_gateway", None)
            has_base_url = bool(str(getattr(existing_mg, "base_url", "") or "").strip())
            if existing_mg is None or not has_base_url:
                dim = int(getattr(getattr(self.root_app.state, "settings", None), "MODEL_EMBEDDING_DIMENSIONS", 1024))
                self.root_app.state.model_gateway = DeterministicEmbeddingGateway(dimensions=dim)

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope.get("type") == "lifespan":

            async def _wrapped_send(message: dict[str, Any]) -> None:
                if message.get("type") == "lifespan.startup.complete":
                    self._ensure_test_fakes_on_state()
                await send(message)

            await self.app(scope, receive, _wrapped_send)
            return

        if scope.get("type") == "http" and not self._fakes_initialized:
            self._ensure_test_fakes_on_state()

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


def create_ingest_app(
    settings: BaseConfig | None = None,
    *,
    opensearch_gateway: Any | None = None,
    model_gateway: Any | None = None,
    inject_fakes: bool = True,
) -> FastAPI:
    """创建连接测试消费者的 FastAPI 应用，零生产代码钩子。"""
    app = create_app(settings)
    app.add_middleware(
        _TestWorkerObservationMiddleware,
        root_app=app,
        opensearch_gateway=opensearch_gateway,
        model_gateway=model_gateway,
        inject_fakes=inject_fakes,
    )
    return app


async def submit_with_test_worker(db: AsyncSession, **submission: Any) -> dict[str, Any]:
    """为直接调用受理用例的测试装配消费者与显式测试替身依赖。"""
    gateway = submission.pop("opensearch_gateway", None) or InMemoryOpenSearchGateway()
    model_gateway = submission.pop("model_gateway", None) or DeterministicEmbeddingGateway()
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
        opensearch_gateway=gateway,
        model_gateway=model_gateway,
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
    """显式模拟索引已存在的 OpenSearch 网关。"""

    async def ensure_index(self, *, index: str, body: dict[str, Any]) -> bool:
        """索引已存在，无需创建。"""
        return False


class MemoryIndices:
    """分别存放索引定义和文档，按 OpenSearch 的 flat_settings 返回元数据。"""

    def __init__(self) -> None:
        """初始化独立索引与文档集合。"""
        self.created_indices: dict[str, dict[str, Any]] = {}
        self.docs: dict[str, dict[str, dict[str, Any]]] = {}

    async def exists(self, *, index: str) -> bool:
        """判断索引是否存在。"""
        return index in self.created_indices

    async def create(self, *, index: str, body: dict[str, Any]) -> None:
        """保存创建时的设置和映射。"""
        self.created_indices[index] = body
        self.docs.setdefault(index, {})

    async def get(self, *, index: str, params: dict[str, str]) -> dict[str, Any]:
        """读取指定索引或全部切块索引。"""
        assert params["flat_settings"] == "true"
        return {
            name: {
                "settings": {f"index.{key}": str(value).lower() for key, value in body["settings"]["index"].items()},
                "mappings": body["mappings"],
            }
            for name, body in self.created_indices.items()
            if name == index or index == "kb_chunks_*"
        }

    async def refresh(self, *, index: str) -> dict[str, Any]:
        """返回即时可见的刷新结果。"""
        return {"_shards": {"total": 1, "successful": 1, "failed": 0}}


class _Nodes:
    async def info(self, *, metric: str) -> dict[str, Any]:
        assert metric == "plugins"
        return {
            "_nodes": {"total": 1, "failed": 0},
            "nodes": {"local": {"version": "3.10.1", "plugins": [{"name": "opensearch-knn", "version": "3.10.1.0"}]}},
        }


class OpenSearchTestClient:
    """显式声明索引服务版本与插件。"""

    nodes = _Nodes()

    async def info(self) -> dict[str, Any]:
        """返回目标发行版。"""
        return {"version": {"distribution": "opensearch", "number": "3.10.1"}}
