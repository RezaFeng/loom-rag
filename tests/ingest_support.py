# -*- coding: utf-8 -*-
"""显式注入的测试队列。隔离消费者会话，留出手工认领、并发与中断测试窗口。"""

from typing import Any

from fastapi import FastAPI
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import BaseConfig
from app.db import session as db_session
from app.main import create_app
from app.models.document import KbIngestRun
from app.services.document_service import execute_claimed_ingest_run, submit_document


async def consume_test_submission(*, tenant_id: str, kb_id: str, doc_uid: str, run_uid: str, **resources: Any) -> str:
    """零等待的用例由测试手动推进消费者，其他用例在独立会话运行实际入库用例。"""
    async with db_session.AsyncSessionLocal() as worker:
        checkpoint = await worker.scalar(select(KbIngestRun.checkpoint_json).where(KbIngestRun.run_uid == run_uid))
        assert checkpoint is not None
        if checkpoint["wait_timeout_ms"]:
            await execute_claimed_ingest_run(
                worker,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_uid,
                run_uid=run_uid,
                worker_id="fixture-worker",
                **resources,
            )
    return run_uid


def create_ingest_app(settings: BaseConfig | None = None) -> FastAPI:
    """创建显式连接测试消费者的 API，使用当前用例注入的客户端。"""
    app = create_app(settings)

    async def dispatch(**identifiers: str) -> str:
        return await consume_test_submission(
            **identifiers,
            settings=app.state.settings,
            storage_client=getattr(app.state, "rustfs_client", None),
            opensearch_gateway=getattr(app.state, "opensearch_gateway", None),
            model_gateway=getattr(app.state, "model_gateway", None),
            vision_registry=getattr(app.state, "vision_registry", None),
        )

    app.state.ingest_dispatcher = dispatch
    return app


async def submit_with_test_worker(db: AsyncSession, **submission: Any) -> dict[str, Any]:
    """为直接调用受理用例的测试装配消费者与存储、索引依赖。"""
    store = submission.pop("store", None)
    gateway = submission.pop("opensearch_gateway", None)

    async def dispatch(**identifiers: str) -> str:
        return await consume_test_submission(
            **identifiers,
            settings=submission.get("settings"),
            storage_client=submission.get("storage_client"),
            store=store,
            opensearch_gateway=gateway,
        )

    return await submit_document(db, dispatcher=dispatch, **submission)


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


class OpenSearchTestClient:
    """显式声明索引服务版本。"""

    async def info(self) -> dict[str, Any]:
        """提供版本协商响应。"""
        return {"version": {"number": "2.18.0"}}
