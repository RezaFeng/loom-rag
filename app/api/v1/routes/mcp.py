# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 18:45:00
# @Author  : yangyuexiong
# @File    : mcp.py
"""无状态 MCP（Streamable HTTP）JSON-RPC 2.0 路由入口（同时挂载于 /mcp 与 /v1/mcp）。"""

import json
from typing import Annotated, Any

from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse, Response
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.deps import TenantScope, get_db_session, get_tenant_scope
from app.schemas.mcp import (
    JSONRPC_INVALID_REQUEST,
    JSONRPC_PARSE_ERROR,
    JsonRpcRequest,
)
from app.services.mcp_service import build_jsonrpc_error, dispatch_mcp_jsonrpc

router = APIRouter(tags=["MCP 协议"])


def _extract_safe_req_id(raw_obj: dict[str, Any]) -> str | int | None:
    """从原始 JSON 对象中安全提取符合 JSON-RPC 2.0 规范的请求标识。"""
    candidate = raw_obj.get("id")
    if isinstance(candidate, bool):
        return None
    if isinstance(candidate, (str, int)):
        return candidate
    return None


@router.post(
    "/mcp",
    summary="无状态 MCP Streamable HTTP JSON-RPC 2.0 入口",
)
async def mcp_streamable_http_endpoint(
    request: Request,
    scope: Annotated[TenantScope, Depends(get_tenant_scope)],
    db: Annotated[AsyncSession, Depends(get_db_session)],
) -> Response:
    """处理无状态 MCP JSON-RPC 2.0 请求与通知（initialize、ping、tools/list、tools/call）。"""
    raw_bytes = await request.body()
    try:
        decoded_text = raw_bytes.decode("utf-8")
        raw_payload = json.loads(decoded_text)
    except (UnicodeDecodeError, json.JSONDecodeError):
        return JSONResponse(
            status_code=200,
            content=build_jsonrpc_error(
                None,
                code=JSONRPC_PARSE_ERROR,
                message="JSON 解析失败",
            ),
        )

    if not isinstance(raw_payload, dict):
        return JSONResponse(
            status_code=200,
            content=build_jsonrpc_error(
                None,
                code=JSONRPC_INVALID_REQUEST,
                message="JSON-RPC 请求必须为单个 JSON 对象",
            ),
        )

    try:
        rpc_request = JsonRpcRequest.model_validate(raw_payload)
    except ValidationError as exc:
        return JSONResponse(
            status_code=200,
            content=build_jsonrpc_error(
                _extract_safe_req_id(raw_payload),
                code=JSONRPC_INVALID_REQUEST,
                message="非法的 JSON-RPC 2.0 请求信封",
                data=exc.errors(),
            ),
        )

    settings = getattr(request.app.state, "settings", None)
    storage_client = getattr(request.app.state, "rustfs_client", None)
    opensearch_gateway = getattr(request.app.state, "opensearch_gateway", None)
    model_gateway = getattr(request.app.state, "model_gateway", None)

    http_status, response_body = await dispatch_mcp_jsonrpc(
        db,
        rpc_request=rpc_request,
        tenant_id=scope.tenant_id,
        kb_id=scope.kb_id,
        authorized_kb_ids=scope.authorized_kb_ids,
        allow_historical=scope.allow_historical,
        storage_client=storage_client,
        opensearch_gateway=opensearch_gateway,
        model_gateway=model_gateway,
        settings=settings,
    )
    if response_body is None:
        return Response(status_code=http_status)
    return JSONResponse(status_code=http_status, content=response_body)
