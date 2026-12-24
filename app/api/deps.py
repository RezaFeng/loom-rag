# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:40:00
# @Author  : yangyuexiong
# @File    : deps.py
"""路由层通用依赖注入（多租户授权范围与数据库会话）。"""

from dataclasses import dataclass

from fastapi import Header

from app.core.config import get_config
from app.core.custom_exception import CustomException
from app.db.session import get_db_session


@dataclass(frozen=True)
class TenantScope:
    """外部智能体平台透传的多租户、授权知识库集合与历史检索范围。"""

    tenant_id: str
    kb_id: str
    authorized_kb_ids: frozenset[str]
    allow_historical: bool = False


def get_tenant_scope(
    x_tenant_id: str | None = Header(default=None, alias="X-Tenant-ID"),
    x_kb_id: str | None = Header(default=None, alias="X-KB-ID"),
    x_authorized_kb_ids: str | None = Header(default=None, alias="X-Authorized-KB-IDs"),
    x_allow_historical: bool = Header(default=False, alias="X-Allow-Historical"),
) -> TenantScope:
    """解析并校验请求头中的租户、目标知识库与授权知识库范围。

    Args:
        x_tenant_id: 请求头透传的租户标识。
        x_kb_id: 请求头透传的目标知识库标识。
        x_authorized_kb_ids: 可选的逗号分隔授权知识库标识集合，提供时与目标库求交集。
        x_allow_historical: 是否授权访问历史版本内容。

    Returns:
        校验通过的不可变 TenantScope 实例。

    Raises:
        CustomException: 当标识为空、超长或目标知识库不在授权集合中时抛出。
    """
    settings = get_config()
    tenant_id = (x_tenant_id or settings.KB_DEFAULT_TENANT_ID).strip()
    kb_id = (x_kb_id or settings.KB_DEFAULT_KB_ID).strip()
    if not tenant_id or not kb_id:
        raise CustomException(status_code=400, detail="租户标识或知识库标识不能为空", custom_code=40001)
    if len(tenant_id) > 64 or len(kb_id) > 64:
        raise CustomException(status_code=400, detail="租户标识或知识库标识长度超过 64 字符限制", custom_code=40002)

    if x_authorized_kb_ids is not None:
        parsed_authorized = {item.strip() for item in x_authorized_kb_ids.split(",") if item.strip()}
        if any(len(item) > 64 for item in parsed_authorized):
            raise CustomException(status_code=400, detail="授权知识库标识长度超过 64 字符限制", custom_code=40002)
        effective_kb_ids = frozenset({kb_id} & parsed_authorized)
        if not effective_kb_ids:
            raise CustomException(
                status_code=403,
                detail="当前请求未获目标知识库访问授权",
                custom_code=40301,
            )
    else:
        effective_kb_ids = frozenset({kb_id})

    return TenantScope(
        tenant_id=tenant_id,
        kb_id=kb_id,
        authorized_kb_ids=effective_kb_ids,
        allow_historical=x_allow_historical,
    )


__all__ = [
    "TenantScope",
    "get_db_session",
    "get_tenant_scope",
]
