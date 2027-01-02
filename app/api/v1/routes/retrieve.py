# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:32:00
# @Author  : yangyuexiong
# @File    : retrieve.py
"""标准在线混合检索与白盒诊断路由。"""

from typing import Annotated

from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import TenantScope, get_db_session, get_tenant_scope
from app.core.response import api_response
from app.schemas.common import ApiResponseOut
from app.schemas.retrieval import RetrieveIn, RetrieveOut
from app.services.evidence.search import execute_retrieval

router = APIRouter(tags=["知识检索"])


@router.post(
    "/retrieve",
    response_model=ApiResponseOut[RetrieveOut],
    summary="执行标准混合检索与双层引用打包",
)
async def retrieve_knowledge(
    request: Request,
    payload: RetrieveIn,
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> JSONResponse:
    """执行知识库绑定检索流水线、PG 可见性门控、策略驱动修订置顶并返回双层引用。"""
    storage_client = getattr(request.app.state, "rustfs_client", None)
    vector_store = getattr(request.app.state, "vector_store", None)
    model_gateway = getattr(request.app.state, "model_gateway", None)
    settings = getattr(request.app.state, "settings", None)
    result = await execute_retrieval(
        db,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        query=payload.query,
        profile=payload.profile if "profile" in payload.model_fields_set else None,
        top_k=payload.top_k,
        include_abolished=payload.include_abolished,
        allow_historical=scope.allow_historical,
        authorized_kb_ids=scope.authorized_kb_ids,
        principal_id=scope.principal_id,
        tag_filters=payload.tag_filters,
        query_facts=payload.query_facts,
        caller_timeout_ms=payload.timeout_ms,
        debug_trace=bool(payload.debug_trace and scope.is_admin),
        storage_client=storage_client,
        vector_store=vector_store,
        model_gateway=model_gateway,
        settings=settings,
    )
    return api_response(data=result)
