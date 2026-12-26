# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 22:32:00
# @Author  : yangyuexiong
# @File    : task_dispatch.py
"""文档异步入库任务派发协议（用于解耦服务层与 Celery 任务层）。"""

from typing import Protocol


class IngestTaskDispatcher(Protocol):
    """文档异步入库任务派发回调协议（严格遵循仅传 ID 契约）。"""

    async def __call__(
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
