# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 22:32:00
# @Author  : yangyuexiong
# @File    : task_dispatch.py
"""文档异步入库任务派发器注册表与回调协议（用于解耦服务层与 Celery 任务层）。"""

from typing import Protocol

from loguru import logger


class IngestTaskDispatcher(Protocol):
    """文档异步入库任务派发回调协议（严格遵循仅传 ID 契约）。"""

    def __call__(
        self,
        *,
        tenant_id: str,
        kb_id: str,
        doc_uid: str,
        run_uid: str,
        is_bulk: bool = False,
    ) -> str:
        """按文档优先级派发异步入库任务并返回任务标识。"""
        ...


_ingest_task_dispatcher: IngestTaskDispatcher | None = None


def register_ingest_task_dispatcher(dispatcher: IngestTaskDispatcher | None) -> None:
    """注册或清空全局文档异步入库任务派发器。

    Args:
        dispatcher: 满足 ``IngestTaskDispatcher`` 协议的派发回调函数；传 ``None`` 表示清空。
    """
    global _ingest_task_dispatcher
    _ingest_task_dispatcher = dispatcher


def get_ingest_task_dispatcher() -> IngestTaskDispatcher | None:
    """返回当前已注册的文档异步入库任务派发器，未注册时返回 ``None``。"""
    return _ingest_task_dispatcher


def dispatch_registered_ingest_task(
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    run_uid: str,
    is_bulk: bool = False,
) -> str:
    """通过已注册的派发器投递文档异步入库任务；未注册时降级返回本地排队标识。

    Args:
        tenant_id: 租户标识。
        kb_id: 知识库标识。
        doc_uid: 文档全局唯一标识。
        run_uid: 入库执行唯一标识。
        is_bulk: 是否路由至 P2 离线批量队列。

    Returns:
        异步任务标识字符串；未注册派发器时返回 ``local-queued:{run_uid}``。
    """
    if _ingest_task_dispatcher is not None:
        return _ingest_task_dispatcher(
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=doc_uid,
            run_uid=run_uid,
            is_bulk=is_bulk,
        )
    logger.warning(
        f"未注册异步入库任务派发器，任务保留在 QUEUED 状态等待执行: run_uid={run_uid}",
    )
    return f"local-queued:{run_uid}"
