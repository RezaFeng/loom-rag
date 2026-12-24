# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:08:00
# @Author  : yangyuexiong
# @File    : deps.py
"""路由层通用依赖注入（多租户范围与数据库会话）。"""

from dataclasses import dataclass

from fastapi import Header

from app.core.config import get_config
from app.core.custom_exception import CustomException
from app.db.session import get_db_session


@dataclass(frozen=True)
class TenantScope:
    """外部智能体平台透传的多租户与知识库隔离范围。"""

    tenant_id: str
    kb_id: str


def get_tenant_scope(
    x_tenant_id: str | None = Header(default=None, alias="X-Tenant-ID"),
    x_kb_id: str | None = Header(default=None, alias="X-KB-ID"),
) -> TenantScope:
    """解析并校验请求头中的租户与知识库标识。"""
    settings = get_config()
    tenant_id = (x_tenant_id or settings.KB_DEFAULT_TENANT_ID).strip()
    kb_id = (x_kb_id or settings.KB_DEFAULT_KB_ID).strip()
    if not tenant_id or not kb_id:
        raise CustomException(status_code=400, detail="租户标识或知识库标识不能为空", custom_code=40001)
    if len(tenant_id) > 64 or len(kb_id) > 64:
        raise CustomException(status_code=400, detail="租户标识或知识库标识长度超过 64 字符限制", custom_code=40002)
    return TenantScope(tenant_id=tenant_id, kb_id=kb_id)


__all__ = [
    "TenantScope",
    "get_db_session",
    "get_tenant_scope",
]
