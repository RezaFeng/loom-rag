# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 18:45:00
# @Author  : yangyuexiong
# @File    : mcp.py
"""无状态 MCP（Streamable HTTP）JSON-RPC 2.0 路由入口（同时挂载于 /mcp 与 /v1/mcp）。"""

from typing import Annotated

from fastapi import APIRouter, Depends, Request
from fastapi.responses import Response
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import TenantScope, get_db_session, get_tenant_scope
from app.core.config import get_config
from app.services.mcp_service import handle_mcp_http_request, resolve_mcp_request_kb_scope

router = APIRouter(tags=["MCP 协议"])


@router.post(
    "/mcp",
    summary="无状态 MCP Streamable HTTP JSON-RPC 2.0 入口",
)
async def mcp_streamable_http_endpoint(
    request: Request,
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> Response:
    """通过官方 MCP Python SDK 无状态 Streamable HTTP 传输层处理 MCP JSON-RPC 请求与通知。"""
    raw_body = await request.body()
    settings = getattr(request.app.state, "settings", None) or get_config()
    storage_client = getattr(request.app.state, "rustfs_client", None)
    vector_store = getattr(request.app.state, "vector_store", None)
    model_gateway = getattr(request.app.state, "model_gateway", None)

    connection_scope = resolve_mcp_request_kb_scope(
        default_kb_id=scope.kb_id,
        authorized_kb_ids=scope.authorized_kb_ids,
        auth_mode=settings.AUTH_MODE,
        has_explicit_authorized_header="x-authorized-kb-ids" in request.headers,
        has_explicit_single_kb=scope.explicit_single_kb,
        query_kb_id=request.query_params.get("kb_id"),
        query_kb_ids=request.query_params.get("kb_ids"),
    )

    mcp_response = await handle_mcp_http_request(
        db,
        scope=request.scope,
        raw_body=raw_body,
        tenant_id=scope.tenant_id,
        kb_id=connection_scope.default_kb_id,
        authorized_kb_ids=connection_scope.authorized_kb_ids,
        allow_historical=scope.allow_historical,
        connection_scope=connection_scope,
        principal_id=scope.principal_id,
        storage_client=storage_client,
        vector_store=vector_store,
        model_gateway=model_gateway,
        settings=settings,
    )
    return Response(
        content=mcp_response.body,
        status_code=mcp_response.status_code,
        headers=mcp_response.headers,
    )
