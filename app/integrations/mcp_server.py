# -*- coding: utf-8 -*-
# @Time    : 2026-12-25 03:00:00
# @Author  : yangyuexiong
# @File    : mcp_server.py
"""基于官方 MCP Python SDK 的无状态 Streamable HTTP 服务端与 ASGI 桥接适配器。"""

import json
from collections.abc import Awaitable, Callable, Mapping, MutableMapping, Sequence
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any

import anyio
from anyio.abc import TaskStatus
from mcp.server.lowlevel import Server
from mcp.server.streamable_http import StreamableHTTPServerTransport
from mcp.shared.exceptions import McpError
from mcp.types import (
    CallToolRequest,
    CallToolResult,
    ErrorData,
    ServerResult,
    TextContent,
    Tool,
)

DEFAULT_MCP_SERVER_NAME = "loom-rag-mcp"
DEFAULT_MCP_SERVER_VERSION = "1.0.0"
DEFAULT_MCP_PROTOCOL_VERSION = "2025-03-26"

JSONRPC_VERSION = "2.0"
JSONRPC_PARSE_ERROR = -32700
JSONRPC_INVALID_REQUEST = -32600
JSONRPC_METHOD_NOT_FOUND = -32601
JSONRPC_INVALID_PARAMS = -32602

_ALLOWED_ENVELOPE_KEYS = frozenset({"jsonrpc", "method", "params", "id"})
_NOTIFICATION_METHODS = frozenset({"notifications/initialized", "notifications/cancelled"})
_SUPPORTED_MCP_METHODS = frozenset(
    {
        "initialize",
        "ping",
        "tools/list",
        "tools/call",
        "notifications/initialized",
        "notifications/cancelled",
    },
)
_STREAMABLE_ACCEPT_HEADER = b"application/json, text/event-stream"
_JSON_CONTENT_TYPE_HEADER = b"application/json"

AsgiScope = MutableMapping[str, Any]
AsgiMessage = MutableMapping[str, Any]
McpToolResultLike = CallToolResult | dict[str, Any] | tuple[str, dict[str, Any]]
McpToolExecutor = Callable[[str, dict[str, Any]], Awaitable[McpToolResultLike]]

_pending_protocol_error_ctx: ContextVar[list[McpError] | None] = ContextVar(
    "loom_mcp_pending_protocol_error",
    default=None,
)


@dataclass(slots=True, frozen=True)
class McpHttpResponse:
    """无状态 MCP Streamable HTTP 响应数据容器。"""

    status_code: int
    body: bytes
    headers: dict[str, str]


def build_mcp_tools(tool_descriptors: Sequence[Tool | Mapping[str, Any]]) -> list[Tool]:
    """将工具描述符序列转换为官方 ``mcp.types.Tool`` 列表。"""
    tools: list[Tool] = []
    for descriptor in tool_descriptors:
        if isinstance(descriptor, Tool):
            tools.append(descriptor)
        else:
            tools.append(Tool.model_validate(dict(descriptor)))
    return tools


def build_mcp_call_tool_result(
    *,
    text: str,
    structured_content: dict[str, Any] | None = None,
    is_error: bool = False,
) -> CallToolResult:
    """构造官方 ``mcp.types.CallToolResult`` 工具调用响应对象。"""
    return CallToolResult(
        content=[TextContent(type="text", text=text)],
        structuredContent=structured_content,
        isError=is_error,
    )


def build_mcp_protocol_error(
    code: int,
    message: str,
    *,
    data: Any = None,
) -> McpError:
    """构造官方 ``mcp.shared.exceptions.McpError`` JSON-RPC 协议异常。"""
    return McpError(ErrorData(code=int(code), message=message, data=data))


def _coerce_call_tool_result(result: McpToolResultLike) -> CallToolResult:
    """将工具执行器返回值归一化为官方 ``mcp.types.CallToolResult``。"""
    if isinstance(result, CallToolResult):
        return result
    if isinstance(result, tuple) and len(result) == 2:
        text, structured = result
        return build_mcp_call_tool_result(
            text=str(text),
            structured_content=dict(structured),
            is_error=False,
        )
    if isinstance(result, dict):
        return build_mcp_call_tool_result(
            text=json.dumps(result, ensure_ascii=False),
            structured_content=dict(result),
            is_error=False,
        )
    return build_mcp_call_tool_result(text=str(result), structured_content=None, is_error=False)


def create_loom_mcp_server(
    tool_descriptors: Sequence[Tool | Mapping[str, Any]],
    tool_executor: McpToolExecutor,
    *,
    server_name: str = DEFAULT_MCP_SERVER_NAME,
    server_version: str = DEFAULT_MCP_SERVER_VERSION,
) -> Server:
    """创建注册四大防爆工具的官方 ``mcp.server.lowlevel.Server`` 实例。"""
    server: Server = Server(name=server_name, version=server_version)
    registered_tools = build_mcp_tools(tool_descriptors)

    @server.list_tools()
    async def _list_tools() -> list[Tool]:
        return list(registered_tools)

    @server.call_tool(validate_input=False)
    async def _call_tool(name: str, arguments: dict[str, Any]) -> CallToolResult:
        try:
            raw_result = await tool_executor(name, dict(arguments))
        except McpError as exc:
            pending_slot = _pending_protocol_error_ctx.get()
            if pending_slot is not None:
                pending_slot.append(exc)
                return build_mcp_call_tool_result(
                    text=exc.error.message,
                    structured_content=None,
                    is_error=True,
                )
            raise
        return _coerce_call_tool_result(raw_result)

    base_call_tool_handler = server.request_handlers[CallToolRequest]

    async def _call_tool_request_handler(req: CallToolRequest) -> ServerResult:
        pending_slot: list[McpError] = []
        token = _pending_protocol_error_ctx.set(pending_slot)
        try:
            result = await base_call_tool_handler(req)
        finally:
            _pending_protocol_error_ctx.reset(token)
        if pending_slot:
            raise pending_slot[0]
        return result

    server.request_handlers[CallToolRequest] = _call_tool_request_handler
    return server


def _extract_safe_req_id(raw_obj: Mapping[str, Any]) -> str | int | None:
    """从原始 JSON-RPC 字典中提取合法请求标识（拒绝布尔值）。"""
    candidate = raw_obj.get("id")
    if isinstance(candidate, bool):
        return None
    if isinstance(candidate, (str, int)):
        return candidate
    return None


def _build_jsonrpc_error_response(
    req_id: str | int | None,
    *,
    code: int,
    message: str,
    data: Any = None,
) -> McpHttpResponse:
    """构造标准 JSON-RPC 2.0 错误 HTTP 200 响应。"""
    error_obj: dict[str, Any] = {
        "code": int(code),
        "message": message,
    }
    if data is not None:
        error_obj["data"] = data
    payload = {
        "jsonrpc": JSONRPC_VERSION,
        "id": req_id,
        "error": error_obj,
    }
    return McpHttpResponse(
        status_code=200,
        body=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        headers={"content-type": "application/json"},
    )


def _prepare_jsonrpc_body(raw_body: bytes) -> tuple[bytes | None, McpHttpResponse | None]:
    """预检 JSON-RPC 2.0 请求信封并规范化 ``initialize`` 默认参数，保证标准错误码与 SDK 兼容。"""
    try:
        decoded_text = raw_body.decode("utf-8")
        raw_payload = json.loads(decoded_text)
    except (UnicodeDecodeError, json.JSONDecodeError):
        return (
            None,
            _build_jsonrpc_error_response(
                None,
                code=JSONRPC_PARSE_ERROR,
                message="JSON 解析失败",
            ),
        )

    if not isinstance(raw_payload, dict):
        return (
            None,
            _build_jsonrpc_error_response(
                None,
                code=JSONRPC_INVALID_REQUEST,
                message="JSON-RPC 请求必须为单个 JSON 对象",
            ),
        )

    safe_req_id = _extract_safe_req_id(raw_payload)
    extra_keys = set(raw_payload.keys()) - _ALLOWED_ENVELOPE_KEYS
    raw_id = raw_payload.get("id")
    raw_method = raw_payload.get("method")
    raw_params = raw_payload.get("params")

    invalid_id = "id" in raw_payload and raw_id is not None and (isinstance(raw_id, bool) or not isinstance(raw_id, (str, int)))
    invalid_method = not isinstance(raw_method, str) or not raw_method.strip() or len(raw_method) > 128
    invalid_params_envelope = raw_params is not None and not isinstance(raw_params, dict)
    if raw_payload.get("jsonrpc") != JSONRPC_VERSION or extra_keys or invalid_id or invalid_method or invalid_params_envelope:
        return (
            None,
            _build_jsonrpc_error_response(
                safe_req_id,
                code=JSONRPC_INVALID_REQUEST,
                message="非法的 JSON-RPC 2.0 请求信封",
            ),
        )

    method = str(raw_method)
    if method not in _SUPPORTED_MCP_METHODS:
        if "id" not in raw_payload or raw_id is None:
            return (None, McpHttpResponse(status_code=202, body=b"", headers={"content-type": "application/json"}))
        return (
            None,
            _build_jsonrpc_error_response(
                safe_req_id,
                code=JSONRPC_METHOD_NOT_FOUND,
                message=f"不支持的 JSON-RPC 方法: {method}",
            ),
        )

    if method in _NOTIFICATION_METHODS and "id" in raw_payload and raw_id is None:
        normalized_notif = {k: v for k, v in raw_payload.items() if k != "id"}
        return (json.dumps(normalized_notif, ensure_ascii=False).encode("utf-8"), None)

    if method == "initialize":
        normalized_params = dict(raw_params) if isinstance(raw_params, dict) else {}
        normalized_params.setdefault("protocolVersion", DEFAULT_MCP_PROTOCOL_VERSION)
        normalized_params.setdefault("capabilities", {})
        normalized_params.setdefault("clientInfo", {"name": "mcp-client", "version": "0.0.0"})
        normalized_init = dict(raw_payload)
        normalized_init["params"] = normalized_params
        return (json.dumps(normalized_init, ensure_ascii=False).encode("utf-8"), None)

    return (raw_body, None)


def _should_normalize_accept_header(accept_value: str) -> bool:
    """判断客户端 ``Accept`` 头是否需要规范化为同时包含 JSON 与 SSE 媒体类型。"""
    cleaned = accept_value.strip().lower()
    if not cleaned:
        return True
    parts = [part.split(";")[0].strip() for part in cleaned.split(",")]
    has_json = any(part == "application/json" for part in parts)
    has_sse = any(part == "text/event-stream" for part in parts)
    has_wildcard = any(part in {"*/*", "application/*"} for part in parts)
    return (has_wildcard or has_json) and not (has_json and has_sse)


def normalize_streamable_http_scope(
    scope: Mapping[str, Any],
    *,
    body_length: int,
) -> dict[str, Any]:
    """包装并规范化 ASGI ``scope`` 请求头，兼容标准 JSON-RPC 与官方 MCP SDK 客户端。"""
    normalized: dict[str, Any] = dict(scope)
    normalized.setdefault("type", "http")
    normalized.setdefault("method", "POST")
    normalized.setdefault("path", "/mcp")
    normalized.setdefault("query_string", b"")

    raw_headers = scope.get("headers") or []
    updated_headers: list[tuple[bytes, bytes]] = []
    has_accept = False
    has_content_type = False

    for raw_key, raw_val in raw_headers:
        key_bytes = bytes(raw_key)
        val_bytes = bytes(raw_val)
        lower_key = key_bytes.lower()

        if lower_key == b"accept":
            has_accept = True
            accept_text = val_bytes.decode("latin-1")
            if _should_normalize_accept_header(accept_text):
                updated_headers.append((b"accept", _STREAMABLE_ACCEPT_HEADER))
            else:
                updated_headers.append((key_bytes, val_bytes))
        elif lower_key == b"content-type":
            has_content_type = True
            if not val_bytes.strip():
                updated_headers.append((b"content-type", _JSON_CONTENT_TYPE_HEADER))
            else:
                updated_headers.append((key_bytes, val_bytes))
        elif lower_key == b"content-length":
            continue
        else:
            updated_headers.append((key_bytes, val_bytes))

    if not has_accept:
        updated_headers.append((b"accept", _STREAMABLE_ACCEPT_HEADER))
    if not has_content_type:
        updated_headers.append((b"content-type", _JSON_CONTENT_TYPE_HEADER))
    updated_headers.append((b"content-length", str(body_length).encode("ascii")))

    normalized["headers"] = updated_headers
    return normalized


async def handle_mcp_streamable_http_request(
    server: Server,
    *,
    scope: Mapping[str, Any],
    raw_body: bytes,
) -> McpHttpResponse:
    """通过官方 ``StreamableHTTPServerTransport`` 无状态处理单次 MCP HTTP 请求。"""
    prepared_body, early_response = _prepare_jsonrpc_body(raw_body)
    if early_response is not None or prepared_body is None:
        return early_response or _build_jsonrpc_error_response(
            None,
            code=JSONRPC_INVALID_REQUEST,
            message="非法的 JSON-RPC 2.0 请求信封",
        )

    normalized_scope = normalize_streamable_http_scope(scope, body_length=len(prepared_body))
    body_consumed = False

    async def _receive() -> AsgiMessage:
        nonlocal body_consumed
        if not body_consumed:
            body_consumed = True
            return {
                "type": "http.request",
                "body": prepared_body,
                "more_body": False,
            }
        return {"type": "http.disconnect"}

    status_code = 200
    response_headers: dict[str, str] = {}
    body_chunks: list[bytes] = []

    async def _send(message: AsgiMessage) -> None:
        nonlocal status_code
        msg_type = message.get("type")
        if msg_type == "http.response.start":
            status_code = int(message.get("status", 200))
            for raw_k, raw_v in message.get("headers") or []:
                key = bytes(raw_k).decode("latin-1").lower()
                if key == "content-length":
                    continue
                response_headers[key] = bytes(raw_v).decode("latin-1")
        elif msg_type == "http.response.body":
            chunk = message.get("body", b"")
            if chunk:
                body_chunks.append(bytes(chunk))

    transport = StreamableHTTPServerTransport(
        mcp_session_id=None,
        is_json_response_enabled=True,
    )
    init_options = server.create_initialization_options()
    if init_options.capabilities.experimental == {}:
        init_options.capabilities.experimental = None

    async def _run_server(*, task_status: TaskStatus[None] = anyio.TASK_STATUS_IGNORED) -> None:
        async with transport.connect() as (read_stream, write_stream):
            task_status.started()
            await server.run(
                read_stream,
                write_stream,
                init_options,
                stateless=True,
            )

    async with anyio.create_task_group() as tg:
        await tg.start(_run_server)
        try:
            await transport.handle_request(normalized_scope, _receive, _send)
        finally:
            with anyio.CancelScope(shield=True):
                await transport.terminate()

    return McpHttpResponse(
        status_code=status_code,
        body=b"".join(body_chunks),
        headers=response_headers,
    )


__all__ = [
    "DEFAULT_MCP_PROTOCOL_VERSION",
    "DEFAULT_MCP_SERVER_NAME",
    "DEFAULT_MCP_SERVER_VERSION",
    "McpHttpResponse",
    "McpToolExecutor",
    "build_mcp_call_tool_result",
    "build_mcp_protocol_error",
    "build_mcp_tools",
    "create_loom_mcp_server",
    "handle_mcp_streamable_http_request",
    "normalize_streamable_http_scope",
]
