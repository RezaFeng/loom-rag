# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:32:00
# @Author  : yangyuexiong
# @File    : dify.py
"""Dify 外部知识库标准检索协议兼容路由。"""

from typing import Annotated

from fastapi import APIRouter, Depends, Header, Request
from fastapi.responses import JSONResponse
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import get_db_session, get_tenant_scope
from app.core.custom_exception import CustomException
from app.schemas.retrieval import DifyRetrievalIn, DifyRetrievalOut
from app.services.evidence.search import execute_dify_retrieval

router = APIRouter(tags=["Dify 兼容协议"])


@router.post(
    "/dify/retrieval",
    response_model=DifyRetrievalOut,
    summary="Dify 外部知识库标准检索接口",
)
async def dify_retrieval(
    request: Request,
    payload: DifyRetrievalIn,
    db: Annotated[AsyncSession, Depends(get_db_session)],
    x_tenant_id: Annotated[str | None, Header(alias="X-Tenant-ID")] = None,
    x_kb_id: Annotated[str | None, Header(alias="X-KB-ID")] = None,
    x_authorized_kb_ids: Annotated[str | None, Header(alias="X-Authorized-KB-IDs")] = None,
    x_allow_historical: Annotated[bool, Header(alias="X-Allow-Historical")] = False,
    authorization: Annotated[str | None, Header(alias="Authorization")] = None,
    x_service_token: Annotated[str | None, Header(alias="X-Service-Token")] = None,
    x_gateway_timestamp: Annotated[str | None, Header(alias="X-Gateway-Timestamp")] = None,
    x_gateway_signature: Annotated[str | None, Header(alias="X-Gateway-Signature")] = None,
) -> JSONResponse:
    """校验授权知识库集合并按 Dify 外部知识库协议格式返回 records 列表。"""
    scope = await get_tenant_scope(
        request=request,
        db=db,
        x_tenant_id=x_tenant_id,
        x_kb_id=x_kb_id or payload.knowledge_id,
        x_authorized_kb_ids=x_authorized_kb_ids,
        x_allow_historical=x_allow_historical,
        authorization=authorization,
        x_service_token=x_service_token,
        x_gateway_timestamp=x_gateway_timestamp,
        x_gateway_signature=x_gateway_signature,
    )
    if "*" not in scope.authorized_kb_ids and payload.knowledge_id not in scope.authorized_kb_ids:
        raise CustomException(
            status_code=403,
            detail="当前请求未获目标知识库访问授权",
            custom_code=40301,
        )

    storage_client = getattr(request.app.state, "rustfs_client", None)
    opensearch_gateway = getattr(request.app.state, "opensearch_gateway", None)
    model_gateway = getattr(request.app.state, "model_gateway", None)
    settings = getattr(request.app.state, "settings", None)
    records = await execute_dify_retrieval(
        db,
        tenant_id=scope.tenant_id,
        kb_id=payload.knowledge_id,
        query=payload.query,
        top_k=payload.retrieval_setting.top_k,
        score_threshold=float(payload.retrieval_setting.score_threshold),
        metadata_condition=payload.metadata_condition,
        allow_historical=scope.allow_historical,
        authorized_kb_ids=scope.authorized_kb_ids,
        storage_client=storage_client,
        opensearch_gateway=opensearch_gateway,
        model_gateway=model_gateway,
        settings=settings,
    )

    return JSONResponse(
        status_code=200,
        content={
            "records": records,
        },
    )
