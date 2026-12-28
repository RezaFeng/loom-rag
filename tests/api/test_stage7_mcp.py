# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 19:00:00
# @Author  : yangyuexiong
# @File    : test_stage7_mcp.py
"""PR #7 Slice 2 端到端测试：无状态 MCP（Streamable HTTP）JSON-RPC 2.0 协议与四大防爆核心工具。"""

import asyncio
import json
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from app.core.config import BaseConfig
from app.core.enums import (
    AuthMode,
    BuildStatus,
    ContentLayer,
    DocReferenceStatus,
    DocRelationType,
    DocumentIngestStatus,
    DocumentLifecycleStatus,
)
from app.db import session as db_session
from app.documents.tagging import estimate_token_count
from app.integrations.storage import RustFSClient
from app.main import create_app
from app.models.document import KbActivePointer, KbDocBuild, KbDocTree, KbDocument
from app.models.lineage import KbDocReference
from app.models.taxonomy import KbTableMeta
from app.pipelines.contracts import ChunkRecord, DOMNode, UnifiedDOM
from app.services.mcp_service import McpInvalidParamsError, decode_and_verify_read_cursor, encode_read_cursor
from app.services.publication.tables import persist_structured_tables_for_build
from app.utils.html_table import table_grid_from_rows_and_meta
from app.utils.uuid_tools import deterministic_uuid5, generate_uuid7
from tests.fakes import DeterministicEmbeddingGateway, InMemoryOpenSearchGateway, index_test_chunks, write_test_docpack
from tests.ingest_support import create_ingest_app


def _headers(
    *,
    tenant_id: str = "tenant-mcp",
    kb_id: str = "kb-mcp",
    authorized_kb_ids: str | None = None,
    allow_historical: bool = False,
    bearer_token: str | None = None,
) -> dict[str, str]:
    """构造测试用多租户与鉴权请求头。"""
    hdrs: dict[str, str] = {
        "X-Tenant-ID": tenant_id,
        "X-KB-ID": kb_id,
    }
    if authorized_kb_ids is not None:
        hdrs["X-Authorized-KB-IDs"] = authorized_kb_ids
    if allow_historical:
        hdrs["X-Allow-Historical"] = "true"
    if bearer_token is not None:
        hdrs["Authorization"] = f"Bearer {bearer_token}"
    return hdrs


def _make_settings(**overrides: Any) -> BaseConfig:
    """构造离线测试配置（带确定性 HMAC 签名密钥）。"""
    defaults: dict[str, Any] = {
        "ENV": "test",
        "SECRET_KEY": "stage7-mcp-test-hmac-secret-key",
        "MCP_CURSOR_SECRET": "stage7-mcp-test-cursor-hmac-secret",
        "OPENSEARCH_ENABLED": False,
        "REDIS_ENABLED": False,
        "MODEL_GATEWAY_BASE_URL": "",
    }
    defaults.update(overrides)
    return BaseConfig(**defaults)


def _rpc_call(
    client: TestClient,
    *,
    path: str,
    headers: dict[str, str],
    method: str,
    params: dict[str, Any] | None = None,
    req_id: str | int | None = 1,
) -> dict[str, Any]:
    """发送标准 JSON-RPC 2.0 请求并返回解析后的响应 JSON。"""
    payload: dict[str, Any] = {
        "jsonrpc": "2.0",
        "method": method,
    }
    if params is not None:
        payload["params"] = params
    if req_id is not None:
        payload["id"] = req_id
    resp = client.post(path, headers=headers, json=payload)
    assert resp.status_code == 200
    return resp.json()


def _seed_document_fixture(
    *,
    tenant_id: str,
    kb_id: str,
    title: str,
    chunks_spec: list[dict[str, Any]],
    tree_nodes: list[dict[str, Any]],
    total_tokens: int,
    std_series_key: str | None = None,
    std_year: int | None = None,
    lifecycle_status: str = DocumentLifecycleStatus.ACTIVE.value,
    tables_spec: list[dict[str, Any]] | None = None,
    stale_table_build_uid: str | None = None,
    opensearch_gateway: InMemoryOpenSearchGateway | None = None,
    settings: BaseConfig | None = None,
) -> tuple[str, str]:
    """向隔离测试库写入完整的文档、构建、生效指针、DOM 树、RustFS DocPack 及可选 OpenSearch 索引并返回 ``(doc_uid, build_uid)``。"""
    doc_uid = generate_uuid7()
    build_uid = generate_uuid7()
    cfg = settings or _make_settings()

    async def _insert() -> None:
        chunk_records: list[ChunkRecord] = []
        for idx, spec in enumerate(chunks_spec):
            content_text = str(spec["content"])
            raw_hp = spec.get("heading_path") or [title]
            heading_str = " > ".join(str(x) for x in raw_hp) if isinstance(raw_hp, list) else str(raw_hp)
            chunk_records.append(
                ChunkRecord(
                    chunk_uid=deterministic_uuid5("chunk", doc_uid, build_uid, idx),
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=doc_uid,
                    doc_version=1,
                    build_uid=build_uid,
                    chunk_index=idx,
                    node_id=str(spec.get("node_id", f"n-{idx}")),
                    parent_node_id=spec.get("parent_node_id"),
                    doc_title=title,
                    heading_path=heading_str,
                    chunk_text=content_text,
                    raw_text=content_text,
                    page_start=int(spec.get("page_no", 1)),
                    std_code=std_series_key,
                    doc_year=std_year,
                    tag_facets=list(spec.get("tags") or ["org_domain:信息安全"]),
                    prov_boxes=[],
                    token_count=int(spec.get("token_count", max(len(content_text.split()), 10))),
                ),
            )

        storage = RustFSClient.from_settings(cfg)
        docpack_key = await write_test_docpack(
            storage,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=doc_uid,
            doc_version=1,
            build_uid=build_uid,
            chunks=chunk_records,
            dom_payload={
                "doc_title": title,
                "std_series_key": std_series_key,
                "std_year": std_year,
                "root_nodes": tree_nodes,
            },
        )
        if opensearch_gateway is not None and chunk_records:
            await index_test_chunks(
                opensearch_gateway,
                tenant_id=tenant_id,
                kb_id=kb_id,
                chunks=chunk_records,
                generation=1,
            )

        async with db_session.AsyncSessionLocal() as session:
            session.add(
                KbDocument(
                    doc_uid=doc_uid,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    client_doc_id=f"cid-{doc_uid}",
                    title=title,
                    mime_type="text/markdown",
                    std_series_key=std_series_key,
                    std_year=std_year,
                    doc_sha256="a" * 64,
                    latest_version=1,
                    active_version=1,
                    active_build_uid=build_uid,
                    lifecycle_status=lifecycle_status,
                    ingest_status=DocumentIngestStatus.COMPLETED.value,
                    raw_object_key=f"raw/{doc_uid}.md",
                    docpack_object_key=docpack_key,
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
                    build_status=BuildStatus.PUBLISHED.value,
                    raw_object_key=f"raw/{doc_uid}.md",
                    docpack_object_key=docpack_key,
                    chunk_count=len(chunk_records),
                    manifest_json={"title": title, "doc_version": 1, "chunk_count": len(chunk_records)},
                ),
            )
            session.add(
                KbActivePointer(
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=doc_uid,
                    generation=1,
                    active_doc_version=1,
                    active_build_uid=build_uid,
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
                        "doc_title": title,
                        "std_series_key": std_series_key,
                        "std_year": std_year,
                        "root_nodes": tree_nodes,
                    },
                    total_tokens=total_tokens,
                    warnings_json=[],
                ),
            )
            for tbl in tables_spec or []:
                session.add(
                    KbTableMeta(
                        table_uid=str(tbl["table_uid"]),
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        doc_uid=doc_uid,
                        doc_version=1,
                        build_uid=str(tbl.get("build_uid") or build_uid),
                        table_title=str(tbl.get("table_title") or "汇总明细表"),
                        kv_context_json=tbl.get("kv_context"),
                        schema_json=dict(tbl.get("schema_json") or {"column_names": ["item_code", "amount"]}),
                        row_count=int(tbl.get("row_count", 25)),
                        parquet_object_key=f"parquet/{tbl['table_uid']}.parquet",
                    ),
                )
            if stale_table_build_uid:
                session.add(
                    KbTableMeta(
                        table_uid=generate_uuid7(),
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        doc_uid=doc_uid,
                        doc_version=1,
                        build_uid=stale_table_build_uid,
                        table_title="已过期旧构建表格",
                        schema_json={"column_names": ["legacy_col"]},
                        row_count=30,
                        parquet_object_key="parquet/stale.parquet",
                    ),
                )
            await session.commit()

    asyncio.run(_insert())
    return (doc_uid, build_uid)


def _seed_reference(
    *,
    tenant_id: str,
    kb_id: str,
    src_doc_uid: str,
    rel_type: str,
    src_build_uid: str | None = None,
    src_node_id: str | None = None,
    dst_doc_uid: str | None = None,
    dst_std_key: str | None = None,
    dst_clause: str | None = None,
) -> None:
    """向隔离测试库写入一条活跃的跨文档引用或局部修订关系边。"""

    async def _insert() -> None:
        async with db_session.AsyncSessionLocal() as session:
            session.add(
                KbDocReference(
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    src_doc_uid=src_doc_uid,
                    src_build_uid=src_build_uid,
                    src_node_id=src_node_id,
                    rel_type=rel_type,
                    dst_doc_uid=dst_doc_uid,
                    dst_std_key=dst_std_key,
                    dst_clause=dst_clause,
                    ref_status=DocReferenceStatus.ACTIVE.value,
                ),
            )
            await session.commit()

    asyncio.run(_insert())


@pytest.mark.parametrize("endpoint", ["/mcp", "/v1/mcp"])
def test_mcp_jsonrpc_protocol_lifecycle_and_error_codes(isolated_db: Path, endpoint: str) -> None:
    """验证 /mcp 与 /v1/mcp 两个挂载点的 JSON-RPC 2.0 握手、通知 202、ping、tools/list 与标准错误码。"""
    del isolated_db
    app = create_app(_make_settings())
    hdrs = _headers()

    with TestClient(app) as client:
        # 1. initialize
        init_body = _rpc_call(
            client,
            path=endpoint,
            headers=hdrs,
            method="initialize",
            params={"protocolVersion": "2025-03-26", "clientInfo": {"name": "test-client", "version": "0.1"}},
            req_id="init-1",
        )
        assert init_body["jsonrpc"] == "2.0"
        assert init_body["id"] == "init-1"
        init_res = init_body["result"]
        assert init_res["protocolVersion"] == "2025-03-26"
        assert init_res["capabilities"] == {"tools": {"listChanged": False}}
        assert init_res["serverInfo"] == {"name": "loom-rag-mcp", "version": "1.0.0"}

        # 2. notifications/initialized -> 202 Accepted 空响应体
        notif_resp = client.post(
            endpoint,
            headers=hdrs,
            json={"jsonrpc": "2.0", "method": "notifications/initialized"},
        )
        assert notif_resp.status_code == 202
        assert notif_resp.content == b""

        # 3. ping -> {}
        ping_body = _rpc_call(client, path=endpoint, headers=hdrs, method="ping", req_id=2)
        assert ping_body == {"jsonrpc": "2.0", "id": 2, "result": {}}

        # 4. tools/list -> 精确返回 5 个工具与合法 JSON Schema
        tools_body = _rpc_call(client, path=endpoint, headers=hdrs, method="tools/list", req_id=3)
        tools = tools_body["result"]["tools"]
        tool_names = [tool["name"] for tool in tools]
        assert tool_names == ["kb_search", "kb_inspect_doc", "kb_read", "kb_query_table", "kb_list_kbs", "kb_verify_process"]
        for tool in tools:
            assert isinstance(tool["description"], str)
            assert tool["description"]
            assert tool["inputSchema"]["type"] == "object"
            assert isinstance(tool["inputSchema"]["properties"], dict)

        # 5. 未知方法 -> -32601
        unknown_method = _rpc_call(client, path=endpoint, headers=hdrs, method="resources/read", req_id=4)
        assert unknown_method["error"]["code"] == -32601
        assert unknown_method["id"] == 4

        # 6. 未知工具 -> -32601
        unknown_tool = _rpc_call(
            client,
            path=endpoint,
            headers=hdrs,
            method="tools/call",
            params={"name": "kb_list_docs", "arguments": {}},
            req_id=5,
        )
        assert unknown_tool["error"]["code"] == -32601

        # 7. 非法 JSON-RPC 请求 -> -32600
        bad_ver_resp = client.post(
            endpoint,
            headers=hdrs,
            json={"jsonrpc": "1.0", "method": "ping", "id": 6},
        )
        assert bad_ver_resp.status_code == 200
        assert bad_ver_resp.json()["error"]["code"] == -32600
        assert bad_ver_resp.json()["id"] == 6

        non_obj_resp = client.post(endpoint, headers=hdrs, json=["not", "an", "object"])
        assert non_obj_resp.status_code == 200
        assert non_obj_resp.json()["error"]["code"] == -32600

        # 8. 非法 JSON 文本 -> -32700
        parse_err_resp = client.post(
            endpoint,
            headers={**hdrs, "Content-Type": "application/json"},
            content=b"{invalid json",
        )
        assert parse_err_resp.status_code == 200
        assert parse_err_resp.json()["error"]["code"] == -32700

        # 9. 非法工具参数 -> -32602
        bad_params = _rpc_call(
            client,
            path=endpoint,
            headers=hdrs,
            method="tools/call",
            params={"name": "kb_search", "arguments": {}},
            req_id=7,
        )
        assert bad_params["error"]["code"] == -32602


def test_mcp_endpoints_protected_by_tenant_scope_auth(isolated_db: Path) -> None:
    """验证 /mcp 与 /v1/mcp 均受 get_tenant_scope 鉴权边界保护。"""
    del isolated_db
    creds = json.dumps(
        {
            "svc-mcp-token": {
                "tenant_id": "tenant-secured",
                "authorized_kb_ids": ["kb-alpha"],
                "allow_historical": False,
            },
        },
    )
    app = create_app(
        _make_settings(
            AUTH_MODE=AuthMode.SERVICE_TOKEN,
            AUTH_SERVICE_CREDENTIALS_JSON=creds,
        ),
    )

    with TestClient(app) as client:
        for endpoint in ("/mcp", "/v1/mcp"):
            unauth = client.post(endpoint, json={"jsonrpc": "2.0", "method": "ping", "id": 1})
            assert unauth.status_code == 401

            authed = client.post(
                endpoint,
                headers={"Authorization": "Bearer svc-mcp-token"},
                json={"jsonrpc": "2.0", "method": "ping", "id": 1},
            )
            assert authed.status_code == 200
            assert authed.json()["result"] == {}


def test_mcp_kb_search_caps_tokens_at_3500_and_pins_amends(isolated_db: Path) -> None:
    """验证 kb_search 即使调用方请求超额预算仍硬卡 <=3500 Token，并强制置顶 AMENDS 修订通知。"""
    del isolated_db
    tenant_id = "tenant-search"
    kb_id = "kb-compliance"
    hdrs = _headers(tenant_id=tenant_id, kb_id=kb_id)

    # 预置超长多切块宿主规范（总计远超 3500 Token）与关联局部修订单
    host_chunks = [
        {
            "node_id": f"sec-3-{i}",
            "heading_path": ["ISO/IEC 27001-2022 信息安全访问控制规范", f"3.{i} 安全访问控制要求条目{i}"],
            "content": (
                f"3.{i} 关键业务系统访问权限复核审计 TOKENBUDGETCHECK 条目 {i}："
                + ("本条规定关键业务系统访问权限每季度执行复核审计与最小权限校验，保留完整审计追踪记录。" * 25)
            ),
            "page_no": i,
            "token_count": 900,
            "tags": ["org_domain:信息安全"],
        }
        for i in range(1, 8)
    ]
    fake_os = InMemoryOpenSearchGateway()
    host_doc_uid, _ = _seed_document_fixture(
        tenant_id=tenant_id,
        kb_id=kb_id,
        title="ISO/IEC 27001-2022 信息安全访问控制规范",
        total_tokens=6300,
        std_series_key="ISO/IEC_27001",
        std_year=2022,
        tree_nodes=[],
        chunks_spec=host_chunks,
        opensearch_gateway=fake_os,
    )

    amend_doc_uid, _ = _seed_document_fixture(
        tenant_id=tenant_id,
        kb_id=kb_id,
        title="ISO/IEC 27001-2022 第1号局部修订单",
        total_tokens=120,
        tree_nodes=[],
        chunks_spec=[
            {
                "node_id": "am-3-1",
                "heading_path": ["ISO/IEC 27001-2022 第1号局部修订单", "修订条目 3.1"],
                "content": "将季度复核升级为月度自动化权限审计并强制启用双因素认证 MFA。",
                "page_no": 1,
                "token_count": 32,
                "tags": ["doc_type:修订单", "org_domain:信息安全"],
            },
        ],
        opensearch_gateway=fake_os,
    )

    _seed_reference(
        tenant_id=tenant_id,
        kb_id=kb_id,
        src_doc_uid=amend_doc_uid,
        rel_type=DocRelationType.AMENDS.value,
        dst_doc_uid=host_doc_uid,
        dst_clause="3.1",
    )

    app = create_ingest_app(
        _make_settings(),
        opensearch_gateway=fake_os,
        model_gateway=DeterministicEmbeddingGateway(),
    )
    with TestClient(app) as client:
        # 请求超大 max_tokens=99999 与 top_k=50，验证服务端硬卡 <=3500 Token 与 <=10 条命中，且置顶 AMENDS。
        search_rpc = _rpc_call(
            client,
            path="/mcp",
            headers=hdrs,
            method="tools/call",
            params={
                "name": "kb_search",
                "arguments": {
                    "query": "关键业务系统访问权限复核审计 TOKENBUDGETCHECK",
                    "max_tokens": 99999,
                    "top_k": 50,
                },
            },
            req_id=10,
        )
        result = search_rpc["result"]
        assert result["isError"] is False
        sc = result["structuredContent"]
        assert sc["max_tokens"] == 3500
        assert sc["total_tokens"] <= 3500
        assert 1 <= len(sc["hits"]) <= 10
        assert len(sc["citations"]) == len(sc["hits"])
        assert isinstance(sc["facets"], dict)

        # 验证 AMENDS 修订置顶在首条命中且出现在 amends_notices 中
        assert len(sc["amends_notices"]) >= 1
        assert sc["amends_notices"][0]["doc_uid"] == amend_doc_uid
        assert sc["amends_notices"][0]["amendment_of_doc_uid"] == host_doc_uid
        assert sc["hits"][0]["is_amendment"] is True
        assert "[AMENDS NOTICE]" in result["content"][0]["text"]

        # 较小的 max_tokens=120 预算也严格生效
        tight_rpc = _rpc_call(
            client,
            path="/v1/mcp",
            headers=hdrs,
            method="tools/call",
            params={
                "name": "kb_search",
                "arguments": {
                    "query": "关键业务系统访问权限复核审计 TOKENBUDGETCHECK",
                    "max_tokens": 120,
                    "top_k": 8,
                },
            },
            req_id=11,
        )
        tight_sc = tight_rpc["result"]["structuredContent"]
        assert tight_sc["max_tokens"] == 120
        assert tight_sc["total_tokens"] <= 120

        # 未授权 kb_ids 被拒绝返回 isError=True (403)
        denied_kb = _rpc_call(
            client,
            path="/mcp",
            headers=hdrs,
            method="tools/call",
            params={
                "name": "kb_search",
                "arguments": {
                    "query": "TOKENBUDGETCHECK",
                    "kb_ids": ["kb-unauthorized"],
                },
            },
            req_id=12,
        )["result"]
        assert denied_kb["isError"] is True
        assert denied_kb["structuredContent"]["status_code"] == 403


def test_mcp_kb_inspect_doc_fast_path_vs_long_doc_and_isolation(isolated_db: Path) -> None:
    """验证 kb_inspect_doc 短文档 <=2000 Token 内联快路径、长文档纯大纲模式、活跃构建表清单与租户/废止隔离。"""
    del isolated_db
    tenant_a = "tenant-inspect-a"
    tenant_b = "tenant-inspect-b"
    kb_id = "kb-docs"

    short_table_uid = generate_uuid7()
    short_doc_uid, _ = _seed_document_fixture(
        tenant_id=tenant_a,
        kb_id=kb_id,
        title="简明安全巡检清单",
        total_tokens=480,
        std_series_key="CORP-CHECK-01",
        std_year=2025,
        tree_nodes=[
            {
                "node_id": "sec-1",
                "parent_id": None,
                "kind": "section",
                "title": "1. 日常巡检项",
                "text": "每日核查日志留存与备份告警状态。",
                "level": 1,
                "layer": "BODY",
                "page_no": 1,
                "children": [],
            },
        ],
        chunks_spec=[
            {
                "node_id": "sec-1",
                "heading_path": ["简明安全巡检清单", "1. 日常巡检项"],
                "content": "每日核查日志留存与备份告警状态，确认异常工单在两小时内闭环。",
                "page_no": 1,
                "token_count": 32,
            },
        ],
        tables_spec=[
            {
                "table_uid": short_table_uid,
                "table_title": "巡检指标台账",
                "schema_json": {"column_names": ["metric_name", "threshold", "unit"]},
                "row_count": 28,
            },
        ],
        stale_table_build_uid="stale-build-0001",
    )

    long_doc_uid, _ = _seed_document_fixture(
        tenant_id=tenant_a,
        kb_id=kb_id,
        title="超长企业架构与治理白皮书",
        total_tokens=18500,
        tree_nodes=[
            {
                "node_id": "ch-1",
                "parent_id": None,
                "kind": "section",
                "title": "第1章 总则",
                "text": "总则导言文本。",
                "level": 1,
                "layer": "BODY",
                "page_no": 1,
                "children": [
                    {
                        "node_id": "ch-1-1",
                        "parent_id": "ch-1",
                        "kind": "section",
                        "title": "1.1 适用范围",
                        "text": "适用范围详细说明。",
                        "level": 2,
                        "layer": "BODY",
                        "page_no": 2,
                        "children": [],
                    },
                ],
            },
        ],
        chunks_spec=[
            {
                "node_id": "ch-1",
                "heading_path": ["超长企业架构与治理白皮书", "第1章 总则"],
                "content": "总则导言文本。" * 100,
                "page_no": 1,
                "token_count": 900,
            },
        ],
    )

    abolished_doc_uid, _ = _seed_document_fixture(
        tenant_id=tenant_a,
        kb_id=kb_id,
        title="2018版旧合规管理办法",
        total_tokens=600,
        lifecycle_status=DocumentLifecycleStatus.ABOLISHED.value,
        tree_nodes=[
            {
                "node_id": "old-1",
                "parent_id": None,
                "kind": "section",
                "title": "旧版条款",
                "text": "已废止的历史条款内容。",
                "level": 1,
                "layer": "BODY",
                "page_no": 1,
                "children": [],
            },
        ],
        chunks_spec=[
            {
                "node_id": "old-1",
                "heading_path": ["2018版旧合规管理办法", "旧版条款"],
                "content": "已废止的历史条款内容。",
                "page_no": 1,
                "token_count": 15,
            },
        ],
    )

    app = create_app(_make_settings())
    hdrs_a = _headers(tenant_id=tenant_a, kb_id=kb_id)
    hdrs_a_hist = _headers(tenant_id=tenant_a, kb_id=kb_id, allow_historical=True)
    hdrs_b = _headers(tenant_id=tenant_b, kb_id=kb_id)

    with TestClient(app) as client:
        # 1. 短文档触发 inline fast path，且仅返回当前生效构建的表格（不泄露旧构建表）
        short_res = _rpc_call(
            client,
            path="/mcp",
            headers=hdrs_a,
            method="tools/call",
            params={"name": "kb_inspect_doc", "arguments": {"doc_id": short_doc_uid}},
            req_id=20,
        )["result"]
        assert short_res["isError"] is False
        short_sc = short_res["structuredContent"]
        assert short_sc["fast_path"] is True
        assert short_sc["total_tokens"] == 480
        assert "确认异常工单在两小时内闭环" in (short_sc["inline_content"] or "")
        assert len(short_sc["outline"]) == 1
        assert len(short_sc["tables"]) == 1
        assert short_sc["tables"][0]["table_uid"] == short_table_uid
        assert short_sc["tables"][0]["columns"] == ["metric_name", "threshold", "unit"]

        # 2. 长文档（total_tokens > 2000）仅返回层次化目录大纲，不返回 inline_content
        long_res = _rpc_call(
            client,
            path="/v1/mcp",
            headers=hdrs_a,
            method="tools/call",
            params={"name": "kb_inspect_doc", "arguments": {"doc_uid": long_doc_uid}},
            req_id=21,
        )["result"]
        assert long_res["isError"] is False
        long_sc = long_res["structuredContent"]
        assert long_sc["fast_path"] is False
        assert long_sc["inline_content"] is None
        assert long_sc["outline"][0]["node_id"] == "ch-1"
        assert long_sc["outline"][0]["children"][0]["node_id"] == "ch-1-1"

        # 3. 已废止文档默认返回 isError=True (404)；未授权传 include_abolished 返回 403；持历史授权时可读
        ab_default = _rpc_call(
            client,
            path="/mcp",
            headers=hdrs_a,
            method="tools/call",
            params={"name": "kb_inspect_doc", "arguments": {"doc_uid": abolished_doc_uid}},
            req_id=22,
        )["result"]
        assert ab_default["isError"] is True
        assert ab_default["structuredContent"]["status_code"] == 404

        ab_denied = _rpc_call(
            client,
            path="/mcp",
            headers=hdrs_a,
            method="tools/call",
            params={"name": "kb_inspect_doc", "arguments": {"doc_uid": abolished_doc_uid, "include_abolished": True}},
            req_id=23,
        )["result"]
        assert ab_denied["isError"] is True
        assert ab_denied["structuredContent"]["status_code"] == 403

        ab_allowed = _rpc_call(
            client,
            path="/mcp",
            headers=hdrs_a_hist,
            method="tools/call",
            params={"name": "kb_inspect_doc", "arguments": {"doc_uid": abolished_doc_uid, "include_abolished": True}},
            req_id=24,
        )["result"]
        assert ab_allowed["isError"] is False
        assert ab_allowed["structuredContent"]["lifecycle_status"] == DocumentLifecycleStatus.ABOLISHED.value

        # 4. 跨租户隔离：租户 B 无法查看租户 A 的文档
        cross_tenant = _rpc_call(
            client,
            path="/mcp",
            headers=hdrs_b,
            method="tools/call",
            params={"name": "kb_inspect_doc", "arguments": {"doc_uid": short_doc_uid}},
            req_id=25,
        )["result"]
        assert cross_tenant["isError"] is True
        assert cross_tenant["structuredContent"]["status_code"] == 404


def test_mcp_kb_read_preamble_refs_amends_budget_and_hmac_cursor(isolated_db: Path) -> None:
    """验证 kb_read 的 <=6000 预算硬顶、parent_preamble、refs_out、AMENDS 置顶、无状态 HMAC 游标翻页与篡改/过期/跨租户拦截。"""
    del isolated_db
    tenant_a = "tenant-read-a"
    tenant_b = "tenant-read-b"
    kb_id = "kb-read"

    cited_doc_uid, _ = _seed_document_fixture(
        tenant_id=tenant_a,
        kb_id=kb_id,
        title="GB/T 19001-2024 质量管理体系基础要求",
        total_tokens=300,
        std_series_key="GB/T_19001",
        std_year=2024,
        tree_nodes=[],
        chunks_spec=[
            {
                "node_id": "q-1",
                "heading_path": ["GB/T 19001-2024", "第4章 质量要求"],
                "content": "质量管理文档应建立全生命周期可追溯审批记录。",
                "page_no": 1,
                "token_count": 25,
            },
        ],
    )

    tree_nodes = [
        {
            "node_id": "sec-parent",
            "parent_id": None,
            "kind": "section",
            "title": "第2章 数据安全治理总则",
            "text": "本章规定企业全部生产与分析数据的分级分类及权限边界总前提。",
            "level": 1,
            "layer": "BODY",
            "page_no": 1,
            "children": [
                {
                    "node_id": "sec-2-1",
                    "parent_id": "sec-parent",
                    "kind": "clause",
                    "title": "2.1 分级脱敏要求",
                    "text": "敏感字段在导出与联调前必须执行确定性脱敏。",
                    "level": 2,
                    "layer": "BODY",
                    "page_no": 2,
                    "children": [],
                },
                {
                    "node_id": "sec-2-2",
                    "parent_id": "sec-parent",
                    "kind": "clause",
                    "title": "2.2 密钥轮换周期",
                    "text": "所有接口签名密钥应每九十天轮换一次。",
                    "level": 2,
                    "layer": "BODY",
                    "page_no": 3,
                    "children": [],
                },
                {
                    "node_id": "sec-2-3",
                    "parent_id": "sec-parent",
                    "kind": "clause",
                    "title": "2.3 审计留痕归档",
                    "text": "操作审计日志至少保留一百八十天并支持校验和防篡改。",
                    "level": 2,
                    "layer": "BODY",
                    "page_no": 4,
                    "children": [],
                },
            ],
        },
    ]

    # 构造足够长的内容以同时测试分页游标与 6000 Token 硬上限
    chunks_spec = [
        {
            "node_id": "sec-parent",
            "parent_node_id": None,
            "heading_path": ["企业数据安全规范", "第2章 数据安全治理总则"],
            "content": "本章规定企业全部生产与分析数据的分级分类及权限边界总前提。",
            "page_no": 1,
            "token_count": 30,
        },
        {
            "node_id": "sec-2-1",
            "parent_node_id": "sec-parent",
            "heading_path": ["企业数据安全规范", "第2章 数据安全治理总则", "2.1 分级脱敏要求"],
            "content": "2.1 敏感字段在导出与联调前必须执行确定性脱敏并记录审批单号。" + ("脱敏策略细则补充说明文本。" * 18),
            "page_no": 2,
            "token_count": 240,
        },
        {
            "node_id": "sec-2-2",
            "parent_node_id": "sec-parent",
            "heading_path": ["企业数据安全规范", "第2章 数据安全治理总则", "2.2 密钥轮换周期"],
            "content": "2.2 所有接口签名密钥应每九十天轮换一次并启用双密钥平滑过渡。" + ("密钥管理与分发细则描述文本。" * 18),
            "page_no": 3,
            "token_count": 240,
        },
        {
            "node_id": "sec-2-3",
            "parent_node_id": "sec-parent",
            "heading_path": ["企业数据安全规范", "第2章 数据安全治理总则", "2.3 审计留痕归档"],
            "content": "2.3 操作审计日志至少保留一百八十天并支持校验和防篡改。" + ("日志审计留存与归档说明文本。" * 18),
            "page_no": 4,
            "token_count": 240,
        },
    ]

    host_doc_uid, host_build_uid = _seed_document_fixture(
        tenant_id=tenant_a,
        kb_id=kb_id,
        title="企业数据安全规范",
        total_tokens=9000,
        std_series_key="CORP-SEC-200",
        std_year=2024,
        tree_nodes=tree_nodes,
        chunks_spec=chunks_spec,
    )

    amend_doc_uid, _ = _seed_document_fixture(
        tenant_id=tenant_a,
        kb_id=kb_id,
        title="企业数据安全规范局部修订通知",
        total_tokens=200,
        tree_nodes=[],
        chunks_spec=[
            {
                "node_id": "am-1",
                "heading_path": ["企业数据安全规范局部修订通知", "修订 2.2"],
                "content": "将 2.2 条密钥轮换周期由九十天缩短为六十天，即日起生效。",
                "page_no": 1,
                "token_count": 30,
            },
        ],
    )

    # 绑定入边 AMENDS（指向宿主文档）和出边 CITES（从 sec-2-1 指向 GB/T 19001）
    _seed_reference(
        tenant_id=tenant_a,
        kb_id=kb_id,
        src_doc_uid=amend_doc_uid,
        rel_type=DocRelationType.AMENDS.value,
        dst_doc_uid=host_doc_uid,
        dst_clause="2.2",
    )
    _seed_reference(
        tenant_id=tenant_a,
        kb_id=kb_id,
        src_doc_uid=host_doc_uid,
        src_build_uid=host_build_uid,
        src_node_id="sec-2-1",
        rel_type=DocRelationType.CITES.value,
        dst_doc_uid=cited_doc_uid,
        dst_std_key="GB/T_19001",
        dst_clause="4.2",
    )

    # 再构造一篇超 6000 Token 的巨型文档验证硬顶截断
    huge_chunks = [
        {
            "node_id": f"huge-{i}",
            "heading_path": ["巨型规范文档", f"第{i}节"],
            "content": f"第{i}节超长正文内容。" + ("企业级技术规范详细条文校验要求说明。" * 80),
            "page_no": i,
            "token_count": 1400,
        }
        for i in range(1, 9)
    ]
    huge_doc_uid, _ = _seed_document_fixture(
        tenant_id=tenant_a,
        kb_id=kb_id,
        title="巨型规范文档",
        total_tokens=11200,
        tree_nodes=[],
        chunks_spec=huge_chunks,
    )

    settings = _make_settings()
    app_one = create_app(settings)
    app_two = create_app(settings)
    hdrs_a = _headers(tenant_id=tenant_a, kb_id=kb_id)
    hdrs_b = _headers(tenant_id=tenant_b, kb_id=kb_id)

    with TestClient(app_one) as client_one, TestClient(app_two) as client_two:
        # 1. 按 node_id 读取子条款：验证 parent_preamble、AMENDS 置顶、refs_out 出边
        node_read = _rpc_call(
            client_one,
            path="/mcp",
            headers=hdrs_a,
            method="tools/call",
            params={
                "name": "kb_read",
                "arguments": {
                    "doc_uid": host_doc_uid,
                    "node_id": "sec-2-1",
                },
            },
            req_id=30,
        )["result"]
        assert node_read["isError"] is False
        node_sc = node_read["structuredContent"]
        assert node_sc["parent_preamble"]["parent_node_id"] == "sec-parent"
        assert "分级分类及权限边界总前提" in node_sc["parent_preamble"]["preamble_text"]
        assert "2.1 分级脱敏要求" in node_sc["parent_preamble"]["heading_path"]
        assert len(node_sc["amends_notices"]) == 1
        assert node_sc["amends_notices"][0]["doc_uid"] == amend_doc_uid
        assert "六十天" in node_sc["amends_notices"][0]["excerpt"]
        assert len(node_sc["refs_out"]) == 1
        assert node_sc["refs_out"][0]["rel_type"] == "CITES"
        assert node_sc["refs_out"][0]["dst_doc_uid"] == cited_doc_uid
        assert node_sc["refs_out"][0]["dst_doc_title"] == "GB/T 19001-2024 质量管理体系基础要求"
        assert node_sc["stop_hint"] == "END_OF_DOCUMENT"

        # 2. 跨两个独立 FastAPI 应用实例使用无状态 HMAC next_cursor 完成多页翻页（零服务端会话状态）
        collected_nodes: list[str] = []
        cursor: str | None = None
        page_count = 0
        first_cursor: str | None = None
        while True:
            active_client = client_one if page_count % 2 == 0 else client_two
            call_args: dict[str, Any] = {"doc_uid": host_doc_uid}
            if cursor is None:
                call_args["max_tokens"] = 360
            else:
                call_args["cursor"] = cursor
            resp = _rpc_call(
                active_client,
                path="/v1/mcp" if page_count % 2 == 1 else "/mcp",
                headers=hdrs_a,
                method="tools/call",
                params={"name": "kb_read", "arguments": call_args},
                req_id=40 + page_count,
            )["result"]
            assert resp["isError"] is False
            sc = resp["structuredContent"]
            assert sc["total_tokens"] <= 360
            collected_nodes.extend(item["node_id"] for item in sc["items"])
            page_count += 1
            if sc["has_more"]:
                assert sc["stop_hint"] == "STOP_IF_SUFFICIENT"
                assert isinstance(sc["next_cursor"], str)
                assert "." in sc["next_cursor"]
                assert sc["next_section_title"]
                if first_cursor is None:
                    first_cursor = sc["next_cursor"]
                cursor = sc["next_cursor"]
            else:
                assert sc["stop_hint"] == "END_OF_DOCUMENT"
                assert sc["next_cursor"] is None
                break

        assert page_count >= 2
        assert collected_nodes == ["sec-parent", "sec-2-1", "sec-2-2", "sec-2-3"]
        assert first_cursor is not None

        # 3. 篡改游标（签名或载荷任意改动）-> 拒绝 -32602
        # 修改完整的编码位，避免只改动末尾填充位而产生相同的测试输入。
        tampered_sig = first_cursor[:-2] + ("A" if first_cursor[-2] != "A" else "B") + first_cursor[-1]
        tampered_resp = _rpc_call(
            client_one,
            path="/mcp",
            headers=hdrs_a,
            method="tools/call",
            params={"name": "kb_read", "arguments": {"doc_uid": host_doc_uid, "cursor": tampered_sig}},
            req_id=50,
        )
        assert tampered_resp["error"]["code"] == -32602
        assert tampered_resp["error"]["data"]["error_code"] == "CURSOR_SIGNATURE_INVALID"

        # 4. 跨租户游标重放 -> 拒绝 -32602
        cross_tenant_cursor = _rpc_call(
            client_one,
            path="/mcp",
            headers=hdrs_b,
            method="tools/call",
            params={"name": "kb_read", "arguments": {"doc_uid": host_doc_uid, "cursor": first_cursor}},
            req_id=51,
        )
        assert cross_tenant_cursor["error"]["code"] == -32602
        assert cross_tenant_cursor["error"]["data"]["error_code"] == "CURSOR_SCOPE_MISMATCH"

        # 5. 已过期游标 -> 拒绝 -32602
        expired_cursor = encode_read_cursor(
            tenant_id=tenant_a,
            kb_id=kb_id,
            doc_uid=host_doc_uid,
            build_uid=host_build_uid,
            offset=1,
            limit=360,
            ttl_seconds=1,
            now_ts=1_700_000_000,
            settings=settings,
        )
        expired_resp = _rpc_call(
            client_one,
            path="/mcp",
            headers=hdrs_a,
            method="tools/call",
            params={"name": "kb_read", "arguments": {"doc_uid": host_doc_uid, "cursor": expired_cursor}},
            req_id=52,
        )
        assert expired_resp["error"]["code"] == -32602
        assert expired_resp["error"]["data"]["error_code"] == "CURSOR_EXPIRED"

        # 6. 旧构建游标（build_uid 不匹配）-> 拒绝 -32602
        stale_build_cursor = encode_read_cursor(
            tenant_id=tenant_a,
            kb_id=kb_id,
            doc_uid=host_doc_uid,
            build_uid="stale-build-uid-9999",
            offset=1,
            limit=360,
            principal_id="dev-console",
            settings=settings,
        )
        stale_resp = _rpc_call(
            client_one,
            path="/mcp",
            headers=hdrs_a,
            method="tools/call",
            params={"name": "kb_read", "arguments": {"doc_uid": host_doc_uid, "cursor": stale_build_cursor}},
            req_id=53,
        )
        assert stale_resp["error"]["code"] == -32602
        assert stale_resp["error"]["data"]["error_code"] == "CURSOR_BUILD_MISMATCH"

        # 7. 超大 max_tokens=50000 在巨型文档上严格硬卡 <=6000 Token
        huge_read = _rpc_call(
            client_one,
            path="/mcp",
            headers=hdrs_a,
            method="tools/call",
            params={
                "name": "kb_read",
                "arguments": {
                    "doc_uid": huge_doc_uid,
                    "max_tokens": 50000,
                },
            },
            req_id=54,
        )["result"]
        assert huge_read["isError"] is False
        huge_sc = huge_read["structuredContent"]
        assert huge_sc["max_tokens"] == 6000
        assert huge_sc["total_tokens"] <= 6000
        assert huge_sc["has_more"] is True
        assert huge_sc["stop_hint"] == "STOP_IF_SUFFICIENT"

        # 8. 跨租户直接读取文档 -> 404 isError=True
        cross_read = _rpc_call(
            client_one,
            path="/mcp",
            headers=hdrs_b,
            method="tools/call",
            params={"name": "kb_read", "arguments": {"doc_uid": host_doc_uid}},
            req_id=55,
        )["result"]
        assert cross_read["isError"] is True
        assert cross_read["structuredContent"]["status_code"] == 404


def test_mcp_kb_query_table_delegation_and_end_to_end(isolated_db: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """验证 kb_query_table 的 limit<=50 硬上限委托契约以及与 table_service 的端到端联调与租户隔离。"""
    del isolated_db
    tenant_a = "tenant-tbl-a"
    tenant_b = "tenant-tbl-b"
    kb_id = "kb-tables"
    settings = _make_settings()
    app = create_app(settings)
    hdrs_a = _headers(tenant_id=tenant_a, kb_id=kb_id)
    hdrs_b = _headers(tenant_id=tenant_b, kb_id=kb_id)

    # Part A: 端到端写入真实结构化表格（65 行）并通过 MCP kb_query_table 查询验证 limit<=50 硬截断与汇总统计
    doc_uid, build_uid = _seed_document_fixture(
        tenant_id=tenant_a,
        kb_id=kb_id,
        title="2025年度采购台账",
        total_tokens=1500,
        tree_nodes=[],
        chunks_spec=[],
    )

    table_rows = [["item_name", "department", "amount"]] + [[f"asset-{i:03d}", "ops" if i % 2 == 0 else "sec", f"{100 + i}元"] for i in range(1, 66)]
    dom = UnifiedDOM(
        doc_title="2025年度采购台账",
        std_series_key=None,
        std_year=2025,
        is_draft=False,
        root_nodes=[
            DOMNode(
                node_id="tbl-node-1",
                parent_id=None,
                kind="table",
                title="年度采购明细表",
                text="",
                level=1,
                layer=ContentLayer.BODY,
                page_no=1,
                table_grid=table_grid_from_rows_and_meta(table_rows),
            ),
        ],
        total_tokens=1500,
    )

    async def _persist_table() -> str:
        storage = RustFSClient.from_settings(settings)
        async with db_session.AsyncSessionLocal() as session:
            persisted = await persist_structured_tables_for_build(
                session,
                tenant_id=tenant_a,
                kb_id=kb_id,
                doc_uid=doc_uid,
                doc_version=1,
                build_uid=build_uid,
                dom=dom,
                storage=storage,
                min_rows=20,
            )
            await session.commit()
            assert len(persisted) == 1
            return str(persisted[0]["table_uid"])

    table_uid = asyncio.run(_persist_table())

    with TestClient(app) as client:
        # 请求 limit=500 -> 服务端强卡 limit=50 且返回全量 summary_stats
        e2e_res = _rpc_call(
            client,
            path="/mcp",
            headers=hdrs_a,
            method="tools/call",
            params={
                "name": "kb_query_table",
                "arguments": {
                    "table_id": table_uid,
                    "limit": 500,
                },
            },
            req_id=60,
        )["result"]
        assert e2e_res["isError"] is False
        sc = e2e_res["structuredContent"]
        assert sc["table_uid"] == table_uid
        assert sc["applied_limit"] == 50
        assert len(sc["rows"]) == 50
        assert sc["total_matched_rows"] == 65
        assert sc["truncated"] is True
        assert sc["summary_stats"]["total_matched_rows"] == 65

        # 租户 B 访问租户 A 的表格 -> isError=True (404)
        cross_tbl = _rpc_call(
            client,
            path="/mcp",
            headers=hdrs_b,
            method="tools/call",
            params={"name": "kb_query_table", "arguments": {"table_uid": table_uid}},
            req_id=61,
        )["result"]
        assert cross_tbl["isError"] is True
        assert cross_tbl["structuredContent"]["status_code"] == 404

        # Part B: 校验委托签名参数传递（mock query_structured_table 验证 tenant_id/kb_id/table_uid/limit<=50）
        captured: dict[str, Any] = {}

        async def _fake_query_structured_table(
            session: Any,
            *,
            tenant_id: str,
            kb_id: str,
            table_uid: str,
            query_spec: dict[str, Any],
            storage_client: Any = None,
            settings: Any = None,
            authorized_kb_ids: Any = None,
        ) -> dict[str, Any]:
            captured.update(
                {
                    "has_session": session is not None,
                    "tenant_id": tenant_id,
                    "kb_id": kb_id,
                    "table_uid": table_uid,
                    "query_spec": query_spec,
                    "settings_present": settings is not None,
                    "authorized_kb_ids": authorized_kb_ids,
                },
            )
            return {
                "table_uid": table_uid,
                "rows": [{"department": "ops", "total_amount": 3200}],
                "total_matched": 1,
                "summary_stats": {"row_count": 1},
            }

        monkeypatch.setattr("app.services.mcp_service.query_structured_table", _fake_query_structured_table)

        mock_res = _rpc_call(
            client,
            path="/v1/mcp",
            headers=hdrs_a,
            method="tools/call",
            params={
                "name": "kb_query_table",
                "arguments": {
                    "table_uid": "tbl-mock-001",
                    "filters": [{"column": "department", "op": "eq", "value": "ops"}],
                    "group_by": ["department"],
                    "aggregations": [{"column": "amount", "op": "sum", "alias": "total_amount"}],
                    "limit": 999,
                },
            },
            req_id=62,
        )["result"]
        assert mock_res["isError"] is False
        assert captured["has_session"] is True
        assert captured["tenant_id"] == tenant_a
        assert captured["kb_id"] == kb_id
        assert captured["table_uid"] == "tbl-mock-001"
        assert captured["query_spec"]["limit"] == 50
        assert captured["query_spec"]["group_by"] == ["department"]
        assert captured["settings_present"] is True


def test_mcp_cursor_secret_declared_and_fail_closed_in_prod_staging() -> None:
    """验证 BaseConfig 声明 MCP_CURSOR_SECRET、禁止复用 AUTH_GATEWAY_TOKEN，且在 staging/prod 未配置时快速失败。"""
    cfg_a = _make_settings(MCP_CURSOR_SECRET="cursor-secret-alpha")
    cfg_b = _make_settings(MCP_CURSOR_SECRET="cursor-secret-beta")
    assert cfg_a.MCP_CURSOR_SECRET == "cursor-secret-alpha"

    cursor = encode_read_cursor(
        tenant_id="t1",
        kb_id="kb1",
        doc_uid="doc1",
        build_uid="b1",
        offset=0,
        char_offset=12,
        limit=1000,
        settings=cfg_a,
    )
    decoded = decode_and_verify_read_cursor(
        cursor,
        expected_tenant_id="t1",
        expected_kb_id="kb1",
        settings=cfg_a,
    )
    assert decoded["char_offset"] == 12

    # 不同 MCP_CURSOR_SECRET 必须验签失败（确认未使用 extra="ignore" 丢弃字段）。
    with pytest.raises(McpInvalidParamsError) as exc_diff:
        decode_and_verify_read_cursor(
            cursor,
            expected_tenant_id="t1",
            expected_kb_id="kb1",
            settings=cfg_b,
        )
    assert exc_diff.value.error_code == "CURSOR_SIGNATURE_INVALID"

    # 在 staging 与 production 中未配置 MCP_CURSOR_SECRET 时（即使设置了 SECRET_KEY 与 AUTH_GATEWAY_TOKEN），必须 fail-closed 抛 RuntimeError。
    for protected_env in ("staging", "production"):
        cfg_protected = BaseConfig(
            ENV=protected_env,
            MCP_CURSOR_SECRET="",
            SECRET_KEY="x" * 64,
            AUTH_GATEWAY_TOKEN="bearer-gateway-token-must-not-be-reused",
            AUTH_GATEWAY_HMAC_SECRET="gw-hmac-secret",
            WEBHOOK_HMAC_SECRET="wh-hmac-secret",
        )
        with pytest.raises(RuntimeError, match="MCP_CURSOR_SECRET"):
            encode_read_cursor(
                tenant_id="t1",
                kb_id="kb1",
                doc_uid="doc1",
                build_uid="b1",
                offset=0,
                limit=500,
                settings=cfg_protected,
            )

    # 在 test/dev 环境未配置 MCP_CURSOR_SECRET 时使用确定性回退密钥，且不依赖 AUTH_GATEWAY_TOKEN。
    dev_tok_1 = BaseConfig(ENV="test", MCP_CURSOR_SECRET="", AUTH_GATEWAY_TOKEN="token-one")
    dev_tok_2 = BaseConfig(ENV="test", MCP_CURSOR_SECRET="", AUTH_GATEWAY_TOKEN="token-two")
    dev_cursor = encode_read_cursor(
        tenant_id="t1",
        kb_id="kb1",
        doc_uid="doc1",
        build_uid="b1",
        offset=0,
        limit=500,
        now_ts=1_900_000_000,
        settings=dev_tok_1,
    )
    decoded_dev = decode_and_verify_read_cursor(
        dev_cursor,
        expected_tenant_id="t1",
        expected_kb_id="kb1",
        now_ts=1_900_000_010,
        settings=dev_tok_2,
    )
    assert decoded_dev["offset"] == 0


def test_mcp_kb_search_rendered_text_strictly_capped_at_3500_with_large_amends(isolated_db: Path) -> None:
    """验证携带超长 AMENDS 修订命中时，kb_search 渲染文本严格 <= max_tokens <= 3500 且不重复渲染修订正文。"""
    del isolated_db
    tenant_id = "tenant-search-cap"
    kb_id = "kb-search-cap"
    hdrs = _headers(tenant_id=tenant_id, kb_id=kb_id)

    host_chunks = [
        {
            "node_id": f"cap-host-{i}",
            "heading_path": ["企业网络准入规范", f"第{i}条 准入控制"],
            "content": (f"第{i}条 STRICTTOKENLIMIT 宿主规范正文条目：" + ("终端设备接入企业内部网络前必须完成证书核验与合规基线扫描。" * 45)),
            "page_no": i,
            "token_count": 1300,
            "tags": ["org_domain:信息安全"],
        }
        for i in range(1, 6)
    ]
    fake_os = InMemoryOpenSearchGateway()
    host_doc_uid, _ = _seed_document_fixture(
        tenant_id=tenant_id,
        kb_id=kb_id,
        title="企业网络准入规范",
        total_tokens=6500,
        std_series_key="CORP-NAC-01",
        std_year=2025,
        tree_nodes=[],
        chunks_spec=host_chunks,
        opensearch_gateway=fake_os,
    )

    amend_content = "修订条款 STRICTTOKENLIMIT 局部补遗：" + ("新增零信任持续鉴权与每小时令牌刷新强制要求，涵盖全部远程接入节点。" * 95)
    amend_doc_uid, _ = _seed_document_fixture(
        tenant_id=tenant_id,
        kb_id=kb_id,
        title="企业网络准入规范第2号局部修订单",
        total_tokens=2800,
        tree_nodes=[],
        chunks_spec=[
            {
                "node_id": "cap-amend-1",
                "heading_path": ["企业网络准入规范第2号局部修订单", "修订条款 1"],
                "content": amend_content,
                "page_no": 1,
                "token_count": 2800,
                "tags": ["doc_type:修订单", "org_domain:信息安全"],
            },
        ],
        opensearch_gateway=fake_os,
    )
    _seed_reference(
        tenant_id=tenant_id,
        kb_id=kb_id,
        src_doc_uid=amend_doc_uid,
        rel_type=DocRelationType.AMENDS.value,
        dst_doc_uid=host_doc_uid,
        dst_clause="1",
    )

    app = create_ingest_app(
        _make_settings(),
        opensearch_gateway=fake_os,
        model_gateway=DeterministicEmbeddingGateway(),
    )
    with TestClient(app) as client:
        # 1. 请求超额 max_tokens=99999 -> 服务端渲染文本严格 <= 3500，且修订 ref_id 仅出现一次（无重复渲染）。
        res_max = _rpc_call(
            client,
            path="/mcp",
            headers=hdrs,
            method="tools/call",
            params={
                "name": "kb_search",
                "arguments": {
                    "query": "STRICTTOKENLIMIT 终端设备接入 零信任",
                    "max_tokens": 99999,
                    "top_k": 10,
                },
            },
            req_id=70,
        )["result"]
        assert res_max["isError"] is False
        sc_max = res_max["structuredContent"]
        rendered_max = res_max["content"][0]["text"]
        assert sc_max["max_tokens"] == 3500
        assert sc_max["total_tokens"] <= 3500
        assert estimate_token_count(rendered_max) <= sc_max["max_tokens"] <= 3500
        assert "[AMENDS NOTICE]" in rendered_max
        assert len(sc_max["amends_notices"]) >= 1
        amend_ref = f"[ref:{sc_max['amends_notices'][0]['ref_id']}]"
        assert rendered_max.count(amend_ref) == 1

        # 2. 较小预算 max_tokens=150 同样严格遵守渲染文本 Token 上限。
        res_small = _rpc_call(
            client,
            path="/mcp",
            headers=hdrs,
            method="tools/call",
            params={
                "name": "kb_search",
                "arguments": {
                    "query": "STRICTTOKENLIMIT 终端设备接入 零信任",
                    "max_tokens": 150,
                    "top_k": 10,
                },
            },
            req_id=71,
        )["result"]
        assert res_small["isError"] is False
        sc_small = res_small["structuredContent"]
        rendered_small = res_small["content"][0]["text"]
        assert sc_small["max_tokens"] == 150
        assert sc_small["total_tokens"] <= 150
        assert estimate_token_count(rendered_small) <= 150


def test_mcp_kb_read_oversized_single_chunk_char_offset_and_omitted_kb_id(isolated_db: Path) -> None:
    """验证 kb_read 对超长单切块使用 char_offset 多页续读不丢尾部，以及省略 kb_id 时沿用游标内已授权 kb_id。"""
    del isolated_db
    tenant_id = "tenant-char-offset"
    primary_kb = "kb-primary"
    secondary_kb = "kb-secondary"
    forbidden_kb = "kb-forbidden"

    oversized_body = (
        "START_MARKER_ALPHA "
        + ("企业级存储系统在发生主备切换时需按既定一致性校验流程完成日志回放与校验和核对。" * 18)
        + " MID_MARKER_BETA "
        + ("全部节点完成状态同步后方可重新开放写入流量并上报健康检查指标。" * 18)
        + " TAIL_MARKER_OMEGA"
    )
    second_chunk_body = "SECOND_CHUNK_MARKER_FINAL 后续独立条款正文内容。"

    doc_uid, build_uid = _seed_document_fixture(
        tenant_id=tenant_id,
        kb_id=secondary_kb,
        title="超长单切块续读测试文档",
        total_tokens=2600,
        tree_nodes=[],
        chunks_spec=[
            {
                "node_id": "oversized-1",
                "heading_path": ["超长单切块续读测试文档", "第1节 超长条款"],
                "content": oversized_body,
                "page_no": 1,
                "token_count": 2000,
            },
            {
                "node_id": "normal-2",
                "heading_path": ["超长单切块续读测试文档", "第2节 后续条款"],
                "content": second_chunk_body,
                "page_no": 2,
                "token_count": 30,
            },
        ],
    )

    # 另建仅含 1 个超长切块的文档，验证未读完前绝不提前输出 END_OF_DOCUMENT。
    single_only_uid, _ = _seed_document_fixture(
        tenant_id=tenant_id,
        kb_id=primary_kb,
        title="纯单切块超长文档",
        total_tokens=2000,
        tree_nodes=[],
        chunks_spec=[
            {
                "node_id": "solo-1",
                "heading_path": ["纯单切块超长文档", "全文"],
                "content": oversized_body,
                "page_no": 1,
                "token_count": 2000,
            },
        ],
    )

    creds = json.dumps(
        {
            "svc-multi-kb-token": {
                "tenant_id": tenant_id,
                "kb_id": primary_kb,
                "authorized_kb_ids": [primary_kb, secondary_kb],
                "allow_historical": False,
            },
        },
    )
    settings = _make_settings(
        AUTH_MODE=AuthMode.SERVICE_TOKEN,
        AUTH_SERVICE_CREDENTIALS_JSON=creds,
    )
    app = create_app(settings)
    hdrs = {"Authorization": "Bearer svc-multi-kb-token"}

    with TestClient(app) as client:
        # Part A: 纯单切块超长文档多页续读，校验无字符丢失/重复且每页均 <= max_tokens。
        solo_pieces: list[str] = []
        solo_cursor: str | None = None
        solo_pages = 0
        while True:
            args: dict[str, Any] = {"doc_uid": single_only_uid, "max_tokens": 220} if solo_cursor is None else {"cursor": solo_cursor}
            resp = _rpc_call(
                client,
                path="/mcp",
                headers=hdrs,
                method="tools/call",
                params={"name": "kb_read", "arguments": args},
                req_id=80 + solo_pages,
            )["result"]
            assert resp["isError"] is False
            sc = resp["structuredContent"]
            assert sc["total_tokens"] <= 220
            solo_pieces.extend(item["content"] for item in sc["items"])
            solo_pages += 1
            if sc["has_more"]:
                assert sc["stop_hint"] == "STOP_IF_SUFFICIENT"
                assert sc["next_cursor"] is not None
                assert sc["next_offset"] == 0
                assert sc["next_char_offset"] > 0
                solo_cursor = sc["next_cursor"]
            else:
                assert sc["stop_hint"] == "END_OF_DOCUMENT"
                assert sc["next_cursor"] is None
                break

        assert solo_pages >= 4
        assert "".join(solo_pieces) == oversized_body
        assert "START_MARKER_ALPHA" in "".join(solo_pieces)
        assert "MID_MARKER_BETA" in "".join(solo_pieces)
        assert "TAIL_MARKER_OMEGA" in "".join(solo_pieces)

        # Part B: 二级授权库 kb-secondary 发起读取后，后续仅传 cursor（省略 kb_id 与 doc_uid）续读直至切到下一 chunk。
        first_sec = _rpc_call(
            client,
            path="/mcp",
            headers=hdrs,
            method="tools/call",
            params={
                "name": "kb_read",
                "arguments": {
                    "doc_uid": doc_uid,
                    "kb_id": secondary_kb,
                    "max_tokens": 300,
                },
            },
            req_id=95,
        )["result"]
        assert first_sec["isError"] is False
        first_sc = first_sec["structuredContent"]
        assert first_sc["kb_id"] == secondary_kb
        assert first_sc["has_more"] is True
        assert first_sc["stop_hint"] == "STOP_IF_SUFFICIENT"

        sec_chunks_by_node: dict[str, list[str]] = {}
        for item in first_sc["items"]:
            sec_chunks_by_node.setdefault(item["node_id"], []).append(item["content"])

        cur = first_sc["next_cursor"]
        step = 0
        while cur is not None:
            step += 1
            nxt = _rpc_call(
                client,
                path="/mcp",
                headers=hdrs,
                method="tools/call",
                params={"name": "kb_read", "arguments": {"cursor": cur}},
                req_id=95 + step,
            )["result"]
            assert nxt["isError"] is False
            nxt_sc = nxt["structuredContent"]
            assert nxt_sc["kb_id"] == secondary_kb
            for item in nxt_sc["items"]:
                sec_chunks_by_node.setdefault(item["node_id"], []).append(item["content"])
            cur = nxt_sc["next_cursor"]

        assert "".join(sec_chunks_by_node["oversized-1"]) == oversized_body
        assert "".join(sec_chunks_by_node["normal-2"]) == second_chunk_body

        # 未授权知识库的游标（kb-forbidden 不在 authorized_kb_ids）即便省略 kb_id 也必须被拒绝。
        forbidden_cursor = encode_read_cursor(
            tenant_id=tenant_id,
            kb_id=forbidden_kb,
            doc_uid=doc_uid,
            build_uid=build_uid,
            offset=0,
            char_offset=10,
            limit=300,
            settings=settings,
        )
        forbidden_resp = _rpc_call(
            client,
            path="/mcp",
            headers=hdrs,
            method="tools/call",
            params={"name": "kb_read", "arguments": {"cursor": forbidden_cursor}},
            req_id=120,
        )
        assert forbidden_resp["error"]["code"] == -32602
        assert forbidden_resp["error"]["data"]["error_code"] == "CURSOR_SCOPE_MISMATCH"


def test_mcp_kb_query_table_order_by_string_shorthand(isolated_db: Path) -> None:
    """验证 kb_query_table 支持 tools/list 声明的 order_by 字符串简写（如 '-amount'、'amount desc'、'amount'）。"""
    del isolated_db
    tenant_id = "tenant-tbl-order"
    kb_id = "kb-tbl-order"
    settings = _make_settings()
    app = create_app(settings)
    hdrs = _headers(tenant_id=tenant_id, kb_id=kb_id)

    doc_uid, build_uid = _seed_document_fixture(
        tenant_id=tenant_id,
        kb_id=kb_id,
        title="2025年度采购排序台账",
        total_tokens=1200,
        tree_nodes=[],
        chunks_spec=[],
    )
    table_rows = [["item_name", "amount"]] + [[f"item-{i:02d}", f"{i * 10}元"] for i in range(1, 26)]
    dom = UnifiedDOM(
        doc_title="2025年度采购排序台账",
        std_series_key=None,
        std_year=2025,
        is_draft=False,
        root_nodes=[
            DOMNode(
                node_id="tbl-order-1",
                parent_id=None,
                kind="table",
                title="排序测试表",
                text="",
                level=1,
                layer=ContentLayer.BODY,
                page_no=1,
                table_grid=table_grid_from_rows_and_meta(table_rows),
            ),
        ],
        total_tokens=1200,
    )

    async def _seed_tbl() -> str:
        storage = RustFSClient.from_settings(settings)
        async with db_session.AsyncSessionLocal() as session:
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

    table_uid = asyncio.run(_seed_tbl())

    with TestClient(app) as client:
        desc_res = _rpc_call(
            client,
            path="/mcp",
            headers=hdrs,
            method="tools/call",
            params={
                "name": "kb_query_table",
                "arguments": {
                    "table_uid": table_uid,
                    "order_by": "-amount",
                    "limit": 3,
                },
            },
            req_id=130,
        )["result"]
        assert desc_res["isError"] is False
        assert [row["amount"] for row in desc_res["structuredContent"]["rows"]] == [250, 240, 230]

        desc_kw_res = _rpc_call(
            client,
            path="/mcp",
            headers=hdrs,
            method="tools/call",
            params={
                "name": "kb_query_table",
                "arguments": {
                    "table_uid": table_uid,
                    "order_by": "amount desc",
                    "limit": 3,
                },
            },
            req_id=131,
        )["result"]
        assert desc_kw_res["isError"] is False
        assert [row["amount"] for row in desc_kw_res["structuredContent"]["rows"]] == [250, 240, 230]

        asc_res = _rpc_call(
            client,
            path="/mcp",
            headers=hdrs,
            method="tools/call",
            params={
                "name": "kb_query_table",
                "arguments": {
                    "table_uid": table_uid,
                    "order_by": "amount",
                    "limit": 3,
                },
            },
            req_id=132,
        )["result"]
        assert asc_res["isError"] is False
        assert [row["amount"] for row in asc_res["structuredContent"]["rows"]] == [10, 20, 30]


def test_mcp_url_kb_id_binding_and_kb_list_kbs(isolated_db: Path) -> None:
    """验证 /mcp?kb_id=<target> 与 /mcp?kb_id=* 的目标库绑定、kb_list_kbs 发现及鉴权越界拦截。"""
    del isolated_db
    tenant_id = "tenant-mcp-bind"
    fake_os = InMemoryOpenSearchGateway()
    _seed_document_fixture(
        tenant_id=tenant_id,
        kb_id="kb-alpha",
        title="Alpha 制度规范",
        total_tokens=200,
        tree_nodes=[],
        chunks_spec=[
            {
                "node_id": "a1",
                "heading_path": ["Alpha 制度规范", "第1条"],
                "content": "ALPHA_UNIQUE_RULE 核心权限每月复核一次。",
                "page_no": 1,
                "token_count": 40,
            },
        ],
        opensearch_gateway=fake_os,
    )
    _seed_document_fixture(
        tenant_id=tenant_id,
        kb_id="kb-beta",
        title="Beta 运维手册",
        total_tokens=200,
        tree_nodes=[],
        chunks_spec=[
            {
                "node_id": "b1",
                "heading_path": ["Beta 运维手册", "第1条"],
                "content": "BETA_UNIQUE_RULE 应急切换必须在 5 分钟内完成。",
                "page_no": 1,
                "token_count": 40,
            },
        ],
        opensearch_gateway=fake_os,
    )

    app = create_ingest_app(
        _make_settings(),
        opensearch_gateway=fake_os,
        model_gateway=DeterministicEmbeddingGateway(),
    )
    tenant_hdrs = {
        "X-Tenant-ID": tenant_id,
        "Accept": "application/json, text/event-stream",
    }

    with TestClient(app) as client:
        # 1. URL ?kb_id=kb-beta 锁定单库（不传 X-KB-ID Header）
        list_beta = _rpc_call(
            client,
            path="/mcp?kb_id=kb-beta",
            headers=tenant_hdrs,
            method="tools/call",
            params={"name": "kb_list_kbs", "arguments": {}},
            req_id=201,
        )["result"]
        assert list_beta["isError"] is False
        assert list_beta["structuredContent"]["default_kb_id"] == "kb-beta"
        assert [k["kb_id"] for k in list_beta["structuredContent"]["knowledge_bases"]] == ["kb-beta"]

        search_beta = _rpc_call(
            client,
            path="/mcp?kb_id=kb-beta",
            headers=tenant_hdrs,
            method="tools/call",
            params={"name": "kb_search", "arguments": {"query": "BETA_UNIQUE_RULE"}},
            req_id=202,
        )["result"]
        assert search_beta["isError"] is False
        assert any(h["kb_id"] == "kb-beta" for h in search_beta["structuredContent"]["hits"])

        # 2. URL ?kb_id=* 授权全部知识库，kb_list_kbs 返回两个库，kb_search 自动跨库检索
        list_all = _rpc_call(
            client,
            path="/mcp?kb_id=*",
            headers=tenant_hdrs,
            method="tools/call",
            params={"name": "kb_list_kbs", "arguments": {}},
            req_id=203,
        )["result"]
        assert list_all["isError"] is False
        assert list_all["structuredContent"]["scope_mode"] == "all_authorized"
        all_kb_ids = {k["kb_id"] for k in list_all["structuredContent"]["knowledge_bases"]}
        assert {"kb-alpha", "kb-beta"}.issubset(all_kb_ids)

        search_all = _rpc_call(
            client,
            path="/mcp?kb_id=*",
            headers=tenant_hdrs,
            method="tools/call",
            params={"name": "kb_search", "arguments": {"query": "ALPHA_UNIQUE_RULE"}},
            req_id=204,
        )["result"]
        assert search_all["isError"] is False
        assert any(h["kb_id"] == "kb-alpha" for h in search_all["structuredContent"]["hits"])

    # 3. SERVICE_TOKEN 鉴权模式下，URL ?kb_id= 越界必须返回 403
    creds = json.dumps(
        {
            "svc-bind-token": {
                "tenant_id": tenant_id,
                "authorized_kb_ids": ["kb-alpha"],
                "allow_historical": False,
            },
        },
    )
    secured_app = create_app(
        _make_settings(
            AUTH_MODE=AuthMode.SERVICE_TOKEN,
            AUTH_SERVICE_CREDENTIALS_JSON=creds,
        ),
    )
    with TestClient(secured_app) as client:
        forbidden = client.post(
            "/mcp?kb_id=kb-beta",
            headers={"Authorization": "Bearer svc-bind-token"},
            json={"jsonrpc": "2.0", "id": 205, "method": "tools/list"},
        )
        assert forbidden.status_code == 403

        allowed = client.post(
            "/mcp?kb_id=kb-alpha",
            headers={"Authorization": "Bearer svc-bind-token"},
            json={
                "jsonrpc": "2.0",
                "id": 206,
                "method": "tools/call",
                "params": {"name": "kb_list_kbs", "arguments": {}},
            },
        )
        assert allowed.status_code == 200
        assert [k["kb_id"] for k in allowed.json()["result"]["structuredContent"]["knowledge_bases"]] == ["kb-alpha"]
