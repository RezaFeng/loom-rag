# -*- coding: utf-8 -*-
# @Time    : 2026-12-25 03:10:00
# @Author  : yangyuexiong
# @File    : test_stage10_mcp_sdk.py
"""PR #10 Slice 3 单元测试与协议集成测试：官方 MCP Python SDK 无状态 Streamable HTTP 迁移验证。"""

import ast
import asyncio
import json
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client
from mcp.server.lowlevel import Server
from mcp.server.streamable_http import StreamableHTTPServerTransport
from mcp.types import CallToolResult, ListToolsRequest, TextContent, Tool

from app.core.config import BaseConfig
from app.core.enums import ContentLayer, DocumentIngestStatus, DocumentLifecycleStatus
from app.db import session as db_session
from app.integrations import mcp_server as mcp_server_module
from app.integrations.mcp_server import (
    build_mcp_call_tool_result,
    build_mcp_protocol_error,
    create_loom_mcp_server,
    handle_mcp_streamable_http_request,
    normalize_streamable_http_scope,
)
from app.integrations.storage import RustFSClient
from app.main import create_app
from app.models.document import KbDocBuild, KbDocTree, KbDocument
from app.pipelines.contracts import ChunkRecord, DOMNode, UnifiedDOM
from app.schemas.mcp import JSONRPC_INVALID_PARAMS, get_mcp_tool_descriptors
from app.services.publication.tables import persist_structured_tables_for_build
from app.utils.html_table import table_grid_from_rows_and_meta
from app.utils.uuid_tools import deterministic_uuid5, generate_uuid7
from tests.fakes import DeterministicEmbeddingGateway, InMemoryHybridVectorStore
from tests.fakes.docpack_helper import index_test_chunks, write_test_docpack


def _make_settings(**overrides: Any) -> BaseConfig:
    """构造离线测试配置。"""
    defaults: dict[str, Any] = {
        "ENV": "test",
        "SECRET_KEY": "stage10-mcp-sdk-test-secret",
        "MCP_CURSOR_SECRET": "stage10-mcp-sdk-cursor-secret",
        "QDRANT_ENABLED": False,
        "QDRANT_URL": "",
        "REDIS_ENABLED": False,
        "MODEL_GATEWAY_BASE_URL": "",
    }
    defaults.update(overrides)
    return BaseConfig(**defaults)


def _headers(*, tenant_id: str = "tenant-sdk", kb_id: str = "kb-sdk", accept: str | None = None) -> dict[str, str]:
    """构造测试用租户隔离与可选 Accept 请求头。"""
    hdrs: dict[str, str] = {
        "X-Tenant-ID": tenant_id,
        "X-KB-ID": kb_id,
    }
    if accept is not None:
        hdrs["Accept"] = accept
    return hdrs


def _seed_full_mcp_fixture(*, tenant_id: str, kb_id: str, settings: BaseConfig) -> tuple[str, str, InMemoryHybridVectorStore]:
    """写入支持全部 4 个防爆工具联调的文档、目录树、DocPack 切块与结构化表格，返回 ``(doc_uid, table_uid, fake_vs)``。"""
    doc_uid = generate_uuid7()
    build_uid = generate_uuid7()
    table_rows = [["item_name", "amount"]] + [[f"item-{i:02d}", f"{i * 10}元"] for i in range(1, 26)]
    fake_vs = InMemoryHybridVectorStore()

    async def _seed() -> str:
        storage = RustFSClient.from_settings(settings)
        chunk = ChunkRecord(
            chunk_uid=deterministic_uuid5("chunk", doc_uid, build_uid, 0),
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=doc_uid,
            doc_version=1,
            build_uid=build_uid,
            chunk_index=0,
            node_id="sec-1",
            parent_node_id=None,
            doc_title="企业级访问审计与指标台账规范",
            heading_path="企业级访问审计与指标台账规范 > 第1章 访问审计要求",
            chunk_text="SDKVERIFYKEY 所有关键系统必须按月执行访问审计并保留完整校验日志。",
            raw_text="SDKVERIFYKEY 所有关键系统必须按月执行访问审计并保留完整校验日志。",
            page_start=1,
            std_code="CORP-SDK-01",
            doc_year=2025,
            tag_facets=["org_domain:信息安全"],
            prov_boxes=[],
            token_count=32,
        )
        docpack_key = await write_test_docpack(
            storage,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=doc_uid,
            doc_version=1,
            build_uid=build_uid,
            chunks=[chunk],
        )

        async with db_session.AsyncSessionLocal() as session:
            await index_test_chunks(fake_vs, tenant_id=tenant_id, kb_id=kb_id, chunks=[chunk], db=session)
            session.add(
                KbDocument(
                    doc_uid=doc_uid,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    client_doc_id=f"cid-{doc_uid}",
                    title="企业级访问审计与指标台账规范",
                    mime_type="text/markdown",
                    std_series_key="CORP-SDK-01",
                    std_year=2025,
                    doc_sha256="c" * 64,
                    latest_version=1,
                    active_version=1,
                    active_build_uid=build_uid,
                    lifecycle_status=DocumentLifecycleStatus.ACTIVE.value,
                    ingest_status=DocumentIngestStatus.COMPLETED.value,
                    raw_object_key=f"raw/{doc_uid}.md",
                ),
            )
            session.add(
                KbDocBuild(
                    build_uid=build_uid,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=doc_uid,
                    doc_version=1,
                    generation=1,
                    release_code="rel-default-v1",
                    raw_object_key=f"raw/{doc_uid}.md",
                    docpack_object_key=docpack_key,
                    chunk_count=1,
                    manifest_json={"normalized_facets": ["org_domain:信息安全"], "page_numbers": [1]},
                ),
            )
            session.add(
                KbDocTree(
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=doc_uid,
                    doc_version=1,
                    build_uid=build_uid,
                    tree_json={
                        "doc_title": "企业级访问审计与指标台账规范",
                        "root_nodes": [
                            {
                                "node_id": "sec-1",
                                "parent_id": None,
                                "kind": "section",
                                "title": "第1章 访问审计要求",
                                "level": 1,
                                "layer": "BODY",
                                "page_no": 1,
                                "chunk_start": 0,
                                "chunk_end": 1,
                                "children": [],
                            },
                        ],
                    },
                    total_tokens=260,
                    warnings_json=[],
                ),
            )
            dom = UnifiedDOM(
                doc_title="企业级访问审计与指标台账规范",
                std_series_key="CORP-SDK-01",
                std_year=2025,
                is_draft=False,
                root_nodes=[
                    DOMNode(
                        node_id="tbl-1",
                        parent_id=None,
                        kind="table",
                        title="审计指标台账表",
                        text="",
                        level=1,
                        layer=ContentLayer.BODY,
                        page_no=2,
                        table_grid=table_grid_from_rows_and_meta(table_rows),
                    ),
                ],
                total_tokens=260,
            )
            persisted = await persist_structured_tables_for_build(
                session,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_uid,
                doc_version=1,
                build_uid=build_uid,
                dom=dom,
                storage=storage,
                min_rows=20,
            )
            await session.commit()
            return str(persisted[0]["table_uid"])

    table_uid = asyncio.run(_seed())
    return (doc_uid, table_uid, fake_vs)


def test_create_loom_mcp_server_returns_official_sdk_server_with_four_tools() -> None:
    """验证 create_loom_mcp_server 返回真实 mcp.server.lowlevel.Server 并注册 4 个官方 Tool 描述符。"""
    invoked: list[tuple[str, dict[str, Any]]] = []

    async def _executor(name: str, arguments: dict[str, Any]) -> CallToolResult:
        invoked.append((name, arguments))
        return build_mcp_call_tool_result(
            text=f"called:{name}",
            structured_content={"tool": name, "args": arguments},
            is_error=False,
        )

    server = create_loom_mcp_server(get_mcp_tool_descriptors(), _executor)
    assert isinstance(server, Server)
    assert server.name == "loom-rag-mcp"
    assert server.version == "1.0.0"

    list_handler = server.request_handlers[ListToolsRequest]
    list_result = asyncio.run(list_handler(ListToolsRequest(method="tools/list")))
    tools = list_result.root.tools
    assert len(tools) == 6
    assert all(isinstance(tool, Tool) for tool in tools)
    assert [tool.name for tool in tools] == [
        "kb_search",
        "kb_inspect_doc",
        "kb_read",
        "kb_query_table",
        "kb_list_kbs",
        "kb_verify_process",
    ]

    # 直接通过无状态 StreamableHTTPServerTransport 桥接调用 tools/call 并校验官方 CallToolResult 序列化
    call_body = json.dumps(
        {
            "jsonrpc": "2.0",
            "id": "call-1",
            "method": "tools/call",
            "params": {"name": "kb_search", "arguments": {"query": "access audit"}},
        },
    ).encode("utf-8")
    http_resp = asyncio.run(
        handle_mcp_streamable_http_request(
            server,
            scope={"type": "http", "method": "POST", "path": "/mcp", "headers": [(b"accept", b"application/json")]},
            raw_body=call_body,
        ),
    )
    assert http_resp.status_code == 200
    payload = json.loads(http_resp.body.decode("utf-8"))
    assert payload["result"]["isError"] is False
    assert payload["result"]["content"] == [{"type": "text", "text": "called:kb_search"}]
    assert payload["result"]["structuredContent"] == {"tool": "kb_search", "args": {"query": "access audit"}}
    assert invoked == [("kb_search", {"query": "access audit"})]


def test_mcp_server_propagates_protocol_errors_through_streamable_http() -> None:
    """验证工具执行器抛出的官方 McpError 能通过 StreamableHTTPServerTransport 精确还原 JSON-RPC 错误码与 data。"""

    async def _failing_executor(name: str, arguments: dict[str, Any]) -> CallToolResult:
        del name, arguments
        raise build_mcp_protocol_error(
            JSONRPC_INVALID_PARAMS,
            "翻页游标签名无效",
            data={"error_code": "CURSOR_SIGNATURE_INVALID"},
        )

    server = create_loom_mcp_server(get_mcp_tool_descriptors(), _failing_executor)
    body = json.dumps(
        {
            "jsonrpc": "2.0",
            "id": 99,
            "method": "tools/call",
            "params": {"name": "kb_read", "arguments": {"cursor": "bad.cursor"}},
        },
    ).encode("utf-8")
    http_resp = asyncio.run(
        handle_mcp_streamable_http_request(
            server,
            scope={"type": "http", "method": "POST", "path": "/mcp", "headers": []},
            raw_body=body,
        ),
    )
    assert http_resp.status_code == 200
    payload = json.loads(http_resp.body.decode("utf-8"))
    assert payload["id"] == 99
    assert payload["error"]["code"] == -32602
    assert payload["error"]["data"] == {"error_code": "CURSOR_SIGNATURE_INVALID"}


def test_normalize_streamable_http_scope_accept_header_variants() -> None:
    """验证 ASGI scope 规范化器对缺失、*/*、application/json 与不兼容 Accept 头的精确处理。"""
    cases = [
        ([], b"application/json, text/event-stream"),
        ([(b"accept", b"*/*")], b"application/json, text/event-stream"),
        ([(b"accept", b"application/json")], b"application/json, text/event-stream"),
        ([(b"accept", b"application/json, text/event-stream")], b"application/json, text/event-stream"),
        ([(b"accept", b"text/plain")], b"text/plain"),
    ]
    for headers, expected_accept in cases:
        scope = normalize_streamable_http_scope({"type": "http", "method": "POST", "path": "/mcp", "headers": headers}, body_length=12)
        hdr_map = {k.lower(): v for k, v in scope["headers"]}
        assert hdr_map[b"accept"] == expected_accept
        assert hdr_map[b"content-length"] == b"12"


def test_mcp_modules_respect_top_level_sdk_imports_and_route_layer_boundary() -> None:
    """验证 mcp_server.py 顶层静态导入官方 SDK（无函数内懒加载），且 routes/mcp.py 严格零底层依赖导入。"""
    mcp_server_src = Path("app/integrations/mcp_server.py").read_text(encoding="utf-8")
    mcp_server_tree = ast.parse(mcp_server_src)

    top_level_mcp_imports = [node for node in mcp_server_tree.body if isinstance(node, ast.ImportFrom) and node.module and node.module.startswith("mcp")]
    assert len(top_level_mcp_imports) >= 3

    nested_mcp_imports: list[str] = []
    for node in ast.walk(mcp_server_tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            for child in ast.walk(node):
                if isinstance(child, ast.ImportFrom) and child.module and child.module.startswith("mcp"):
                    nested_mcp_imports.append(child.module)
                elif isinstance(child, ast.Import):
                    nested_mcp_imports.extend(alias.name for alias in child.names if alias.name.startswith("mcp"))
    assert nested_mcp_imports == []

    route_src = Path("app/api/v1/routes/mcp.py").read_text(encoding="utf-8")
    route_tree = ast.parse(route_src)
    forbidden_prefixes = ("mcp", "app.integrations", "app.db", "app.models")
    for node in ast.walk(route_tree):
        if isinstance(node, ast.ImportFrom) and node.module:
            assert not node.module.startswith(forbidden_prefixes), f"Forbidden import in route: {node.module}"
        elif isinstance(node, ast.Import):
            for alias in node.names:
                assert not alias.name.startswith(forbidden_prefixes), f"Forbidden import in route: {alias.name}"


@pytest.mark.parametrize("endpoint", ["/mcp", "/v1/mcp"])
@pytest.mark.parametrize("accept_header", ["application/json, text/event-stream", "application/json", "*/*"])
def test_mcp_endpoints_route_all_protocol_methods_and_four_tools_via_streamable_http_transport(
    isolated_db: Path,
    monkeypatch: pytest.MonkeyPatch,
    endpoint: str,
    accept_header: str,
) -> None:
    """验证 /mcp 与 /v1/mcp 在不同 Accept 头下均真实经过 StreamableHTTPServerTransport 完成握手与 4 大工具调用。"""
    del isolated_db
    tenant_id = "tenant-sdk-e2e"
    kb_id = "kb-sdk-e2e"
    settings = _make_settings()
    doc_uid, table_uid, fake_vs = _seed_full_mcp_fixture(tenant_id=tenant_id, kb_id=kb_id, settings=settings)

    transport_calls = 0
    original_handle_request = StreamableHTTPServerTransport.handle_request

    async def _spy_handle_request(self: StreamableHTTPServerTransport, scope: Any, receive: Any, send: Any) -> None:
        nonlocal transport_calls
        transport_calls += 1
        await original_handle_request(self, scope, receive, send)

    monkeypatch.setattr(StreamableHTTPServerTransport, "handle_request", _spy_handle_request)

    app = create_app(settings)
    hdrs = _headers(tenant_id=tenant_id, kb_id=kb_id, accept=accept_header)

    with TestClient(app) as client:
        app.state.vector_store = fake_vs
        app.state.model_gateway = DeterministicEmbeddingGateway()
        # 1. initialize
        init_resp = client.post(
            endpoint,
            headers=hdrs,
            json={
                "jsonrpc": "2.0",
                "id": "init-1",
                "method": "initialize",
                "params": {
                    "protocolVersion": "2025-03-26",
                    "capabilities": {},
                    "clientInfo": {"name": "sdk-e2e-test", "version": "1.0.0"},
                },
            },
        )
        assert init_resp.status_code == 200
        init_res = init_resp.json()["result"]
        assert init_res["protocolVersion"] == "2025-03-26"
        assert init_res["capabilities"] == {"tools": {"listChanged": False}}
        assert init_res["serverInfo"] == {"name": "loom-rag-mcp", "version": "1.0.0"}

        # 2. notifications/initialized -> 202 Accepted
        notif_resp = client.post(
            endpoint,
            headers=hdrs,
            json={"jsonrpc": "2.0", "method": "notifications/initialized"},
        )
        assert notif_resp.status_code == 202
        assert notif_resp.content == b""

        # 3. ping -> {}
        ping_resp = client.post(endpoint, headers=hdrs, json={"jsonrpc": "2.0", "id": 2, "method": "ping"})
        assert ping_resp.status_code == 200
        assert ping_resp.json() == {"jsonrpc": "2.0", "id": 2, "result": {}}

        # 4. tools/list -> 6 tools
        list_resp = client.post(endpoint, headers=hdrs, json={"jsonrpc": "2.0", "id": 3, "method": "tools/list"})
        assert list_resp.status_code == 200
        tool_names = [t["name"] for t in list_resp.json()["result"]["tools"]]
        assert tool_names == ["kb_search", "kb_inspect_doc", "kb_read", "kb_query_table", "kb_list_kbs", "kb_verify_process"]

        # 5. tools/call: kb_search
        search_resp = client.post(
            endpoint,
            headers=hdrs,
            json={
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": {"name": "kb_search", "arguments": {"query": "SDKVERIFYKEY 访问审计"}},
            },
        )
        assert search_resp.status_code == 200
        search_res = search_resp.json()["result"]
        assert search_res["isError"] is False
        assert len(search_res["structuredContent"]["hits"]) >= 1

        # 6. tools/call: kb_inspect_doc
        inspect_resp = client.post(
            endpoint,
            headers=hdrs,
            json={
                "jsonrpc": "2.0",
                "id": 5,
                "method": "tools/call",
                "params": {"name": "kb_inspect_doc", "arguments": {"doc_uid": doc_uid}},
            },
        )
        assert inspect_resp.status_code == 200
        inspect_res = inspect_resp.json()["result"]
        assert inspect_res["isError"] is False
        assert inspect_res["structuredContent"]["fast_path"] is True

        # 7. tools/call: kb_read
        read_resp = client.post(
            endpoint,
            headers=hdrs,
            json={
                "jsonrpc": "2.0",
                "id": 6,
                "method": "tools/call",
                "params": {"name": "kb_read", "arguments": {"doc_uid": doc_uid}},
            },
        )
        assert read_resp.status_code == 200
        read_res = read_resp.json()["result"]
        assert read_res["isError"] is False
        assert "SDKVERIFYKEY" in read_res["structuredContent"]["content"]

        # 8. tools/call: kb_query_table
        table_resp = client.post(
            endpoint,
            headers=hdrs,
            json={
                "jsonrpc": "2.0",
                "id": 7,
                "method": "tools/call",
                "params": {"name": "kb_query_table", "arguments": {"table_uid": table_uid, "order_by": "-amount", "limit": 2}},
            },
        )
        assert table_resp.status_code == 200
        table_res = table_resp.json()["result"]
        assert table_res["isError"] is False
        assert [row["amount"] for row in table_res["structuredContent"]["rows"]] == [250, 240]

        # PR25 无状态 JSON-RPC 直通快路径覆盖上述 8 次标准 POST 请求，不经由 StreamableHTTPServerTransport
        assert transport_calls == 0

        # 非快路径方法（notifications/cancelled）仍回退至官方 StreamableHTTPServerTransport.handle_request
        cancel_resp = client.post(
            endpoint,
            headers=hdrs,
            json={
                "jsonrpc": "2.0",
                "method": "notifications/cancelled",
                "params": {"requestId": "req-cancel-1", "reason": "client_cancelled"},
            },
        )
        assert cancel_resp.status_code == 202
        assert transport_calls == 1


def test_official_mcp_python_client_session_over_streamable_http(isolated_db: Path) -> None:
    """验证官方 mcp Python SDK ClientSession 通过 streamable_http_client 与 FastAPI /mcp 端点全链路互通。"""
    del isolated_db
    tenant_id = "tenant-sdk-client"
    kb_id = "kb-sdk-client"
    settings = _make_settings()
    doc_uid, table_uid, fake_vs = _seed_full_mcp_fixture(tenant_id=tenant_id, kb_id=kb_id, settings=settings)
    app = create_app(settings)
    app.state.vector_store = fake_vs
    app.state.model_gateway = DeterministicEmbeddingGateway()

    async def _run_client_session() -> None:
        async with (
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app),
                base_url="http://testserver",
                headers=_headers(tenant_id=tenant_id, kb_id=kb_id),
            ) as http_client,
            streamable_http_client("http://testserver/mcp", http_client=http_client) as (read_stream, write_stream, _),
            ClientSession(read_stream, write_stream) as session,
        ):
            init_result = await session.initialize()
            assert init_result.serverInfo.name == "loom-rag-mcp"
            assert init_result.serverInfo.version == "1.0.0"

            await session.send_ping()

            tools_result = await session.list_tools()
            assert [tool.name for tool in tools_result.tools] == [
                "kb_search",
                "kb_inspect_doc",
                "kb_read",
                "kb_query_table",
                "kb_list_kbs",
                "kb_verify_process",
            ]

            inspect_result = await session.call_tool("kb_inspect_doc", {"doc_uid": doc_uid})
            assert inspect_result.isError is False
            assert inspect_result.structuredContent is not None
            assert inspect_result.structuredContent["doc_uid"] == doc_uid
            assert isinstance(inspect_result.content[0], TextContent)

            table_result = await session.call_tool("kb_query_table", {"table_uid": table_uid, "limit": 3})
            assert table_result.isError is False
            assert table_result.structuredContent is not None
            assert len(table_result.structuredContent["rows"]) == 3

    asyncio.run(_run_client_session())


def test_mcp_server_exports_official_types() -> None:
    """验证 mcp_server 模块导出与官方 SDK 类型对齐。"""
    assert mcp_server_module.Server is Server
    assert mcp_server_module.StreamableHTTPServerTransport is StreamableHTTPServerTransport
    assert mcp_server_module.Tool is Tool
    assert mcp_server_module.TextContent is TextContent
    assert mcp_server_module.CallToolResult is CallToolResult
