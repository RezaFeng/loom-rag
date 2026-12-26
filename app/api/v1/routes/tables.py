# -*- coding: utf-8 -*-
# @Time    : 2026-12-25 02:35:00
# @Author  : yangyuexiong
# @File    : tables.py
"""结构化表格目录查询与只读聚合 DSL 执行路由。"""

from typing import Annotated

from fastapi import APIRouter, Depends, Path, Query, Request
from fastapi.responses import JSONResponse
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import TenantScope, get_db_session, get_tenant_scope
from app.core.config import BaseConfig, get_config
from app.core.response import api_response
from app.schemas.common import ApiResponseOut
from app.schemas.table import TableMetaOut, TableQueryIn, TableQueryOut
from app.services.evidence.tables import list_structured_tables, query_structured_table

router = APIRouter(
    prefix="/tables",
    tags=["结构化表格查询"],
    dependencies=[Depends(get_tenant_scope)],
)


@router.get(
    "",
    response_model=ApiResponseOut[list[TableMetaOut]],
    summary="列出当前知识库生效文档的结构化表格目录",
)
async def get_structured_tables(
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
    doc_uid: Annotated[str | None, Query(max_length=36, description="可选按所属文档唯一标识过滤")] = None,
    limit: Annotated[int, Query(ge=1, le=200, description="最多返回的结构化表格条数")] = 50,
) -> JSONResponse:
    """按租户、知识库及当前生效构建可见性返回结构化表格目录元数据。"""
    tables = await list_structured_tables(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        doc_uid=doc_uid,
        limit=limit,
        authorized_kb_ids=scope.authorized_kb_ids,
    )
    return api_response(data=tables)


@router.post(
    "/{table_uid}/query",
    response_model=ApiResponseOut[TableQueryOut],
    summary="执行结构化表格只读筛选与聚合查询 DSL",
)
async def run_structured_table_query(
    request: Request,
    table_uid: Annotated[str, Path(min_length=1, max_length=36, description="结构化表格唯一标识")],
    payload: TableQueryIn,
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """校验多租户隔离与生效版本后，对目标结构化表格执行只读查询 DSL 并返回全量统计摘要。"""
    settings: BaseConfig = getattr(request.app.state, "settings", None) or get_config()
    storage_client = getattr(request.app.state, "rustfs_client", None)
    result = await query_structured_table(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        table_uid=table_uid,
        query_spec=payload.model_dump(),
        storage_client=storage_client,
        settings=settings,
        authorized_kb_ids=scope.authorized_kb_ids,
    )
    return api_response(data=result)
