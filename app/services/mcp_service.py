# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 18:40:00
# @Author  : yangyuexiong
# @File    : mcp_service.py
"""无状态 MCP（Streamable HTTP）工具调度与五项防爆核心工具实现。"""

import asyncio
import base64
import binascii
import contextlib
import hashlib
import hmac
import json
import re
import secrets
import time
from collections.abc import AsyncIterator, Mapping
from typing import Any

from pydantic import ValidationError
from sqlalchemy import func, or_, select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.core.config import BaseConfig, get_config
from app.core.custom_exception import CustomException
from app.core.enums import AuthMode, ContentLayer, DocReferenceStatus, DocRelationType, DocumentLifecycleStatus
from app.documents.table_store import normalize_order_by_spec
from app.documents.tagging import estimate_token_count
from app.integrations.mcp_server import (
    McpHttpResponse,
    build_mcp_call_tool_result,
    build_mcp_protocol_error,
    freeze_mcp_tools,
    handle_mcp_stateless_http_request,
)
from app.integrations.model_gateway import ModelGatewayClient
from app.integrations.storage import RustFSClient
from app.integrations.vector_store import DEFAULT_DENSE_VECTOR_DIM, HybridVectorStore
from app.models.base import shanghai_now
from app.models.document import KbChunkEvidence, KbDocTree, KbDocument
from app.models.lineage import KbDocReference
from app.models.taxonomy import KbTableMeta
from app.pipelines.contracts import ChunkRecord
from app.retrieval.citations import index_citations_by_ref_id
from app.schemas.mcp import (
    JSONRPC_INVALID_PARAMS,
    JSONRPC_METHOD_NOT_FOUND,
    KB_INSPECT_FAST_PATH_MAX_TOKENS,
    KB_QUERY_TABLE_MAX_LIMIT,
    KB_READ_DEFAULT_MAX_TOKENS,
    KB_READ_MAX_TOKENS_CAP,
    KB_SEARCH_MAX_TOKENS_CAP,
    KB_SEARCH_MAX_TOP_K,
    MCP_SERVER_NAME,
    MCP_SERVER_VERSION,
    McpInspectDocArgs,
    McpListKbsArgs,
    McpQueryTableArgs,
    McpReadArgs,
    McpSearchArgs,
    McpVerifyProcessArgs,
    get_frozen_mcp_tool_descriptors,
)
from app.services.catalog import list_knowledge_bases
from app.services.evidence.search import execute_retrieval, resolve_query_dense_vectors_batch
from app.services.evidence.tables import query_structured_table
from app.services.evidence.visibility import (
    VisibleDocumentRef,
    query_visible_documents_batch,
    resolve_visible_document,
)
from app.services.publication.chunk_loader import load_build_chunks
from app.services.vocabulary import build_kb_taxonomy_summary
from app.services.vocabulary.governance import (
    load_certified_terms_and_matched_processes,
    verify_process,
)

_SINGLE_TOKEN_PATTERN = re.compile(r"[\u4e00-\u9fff]|[A-Za-z0-9_./-]+|[^\s\w]")
_PAGE_RANGE_STR_PATTERN = re.compile(r"^\s*(\d+)(?:\s*[-:,~]\s*(\d+))?\s*$")

_OUTLINE_PART_SIZE = 50
_DEFAULT_CURSOR_TTL_SECONDS = 3600
_KB_LIST_KBS_MAX_TOKENS_BUDGET = 3000
_KB_LIST_KBS_MAX_CHARS_BUDGET = 12000
_VISIBLE_BODY_LAYERS = frozenset({ContentLayer.BODY.value, "BODY", ""})
_MCP_MULTI_KB_CONCURRENCY = 8
_MCP_READ_PG_WINDOW_SIZE = 64

_FROZEN_MCP_TOOLS = freeze_mcp_tools(get_frozen_mcp_tool_descriptors())
_FROZEN_MCP_TOOLS_JSON = tuple(tool.model_dump(by_alias=True, mode="json", exclude_none=True) for tool in _FROZEN_MCP_TOOLS)


class McpInvalidParamsError(Exception):
    """MCP JSON-RPC ``-32602`` 参数或游标校验失败异常。"""

    def __init__(self, message: str, *, error_code: str = "INVALID_PARAMS", data: Any = None) -> None:
        """初始化参数错误详情与机器可读错误码。"""
        super().__init__(message)
        self.message = message
        self.error_code = error_code
        self.data = data


class McpMethodNotFoundError(Exception):
    """MCP JSON-RPC ``-32601`` 方法或工具不存在异常。"""

    def __init__(self, message: str) -> None:
        """初始化方法/工具未找到错误摘要。"""
        super().__init__(message)
        self.message = message


def _estimate_tokens(text: str) -> int:
    """基于统一中英文词元与标点规则估算文本 Token 数量。"""
    return estimate_token_count(text)


def _slice_to_token_budget(text: str, max_tokens: int) -> tuple[str, int]:
    """按词元边界截取前缀切片（保留完整字符边界用于游标续读），确保估算 Token 数 <= ``max_tokens``。"""
    budget = max(1, int(max_tokens))
    if not text:
        return ("", 0)
    total = _estimate_tokens(text)
    if total <= budget:
        return (text, total)

    count = 0
    end_pos = 0
    for match in _SINGLE_TOKEN_PATTERN.finditer(text):
        count += 1
        end_pos = match.end()
        if count >= budget:
            break

    if count == 0:
        sliced = text[:budget]
        return (sliced, min(_estimate_tokens(sliced), budget))

    sliced = text[:end_pos]
    return (sliced, min(count, budget))


def _truncate_to_token_budget(text: str, max_tokens: int) -> tuple[str, int]:
    """按词元边界安全截断文本，确保返回文本的估算 Token 数严格不超过 ``max_tokens``。"""
    sliced, token_count = _slice_to_token_budget(text, max_tokens)
    trimmed = sliced.rstrip()
    return (trimmed, min(_estimate_tokens(trimmed), token_count))


_EPHEMERAL_DEV_CURSOR_SECRET: bytes = secrets.token_bytes(32)


def _resolve_cursor_hmac_secret(settings: BaseConfig | None = None) -> bytes:
    """解析用于签署与校验无状态 MCP 分页游标的 HMAC-SHA256 服务端密钥。

    仅读取专用配置项 ``MCP_CURSOR_SECRET``，不复用 Bearer 网关令牌；
    在预发布与生产环境中未配置时快速失败（fail-closed），开发与测试环境未配置时使用进程内随机临时密钥而非静态可预测种子。
    """
    cfg = settings or get_config()
    raw = cfg.MCP_CURSOR_SECRET.strip()
    if raw:
        return raw.encode("utf-8")
    if cfg.IS_PROD or cfg.IS_STAGING or not (cfg.IS_DEV or cfg.IS_TEST):
        raise RuntimeError("生产和预发布环境必须配置 MCP_CURSOR_SECRET 以签署无状态 MCP 分页游标")
    return _EPHEMERAL_DEV_CURSOR_SECRET


def _b64url_encode(raw: bytes) -> str:
    """将字节串编码为无尾部填充的 Base64URL 字符串。"""
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _b64url_decode(encoded: str) -> bytes:
    """解码无填充或带填充的 Base64URL 字符串，格式非法时抛出参数异常。"""
    if not encoded or not encoded.isascii():
        raise McpInvalidParamsError("翻页游标编码非法", error_code="CURSOR_MALFORMED")
    padding = "=" * ((4 - len(encoded) % 4) % 4)
    try:
        return base64.urlsafe_b64decode(f"{encoded}{padding}".encode("ascii"))
    except (binascii.Error, ValueError) as exc:
        raise McpInvalidParamsError("翻页游标 Base64URL 解码失败", error_code="CURSOR_MALFORMED") from exc


def encode_read_cursor(
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    build_uid: str,
    offset: int,
    limit: int,
    char_offset: int = 0,
    principal_id: str | None = None,
    node_id: str | None = None,
    page_range: tuple[int, int] | None = None,
    ttl_seconds: int = _DEFAULT_CURSOR_TTL_SECONDS,
    now_ts: int | None = None,
    settings: BaseConfig | None = None,
) -> str:
    """生成 HMAC-SHA256 签名的无状态 ``kb_read`` 分页游标。

    载荷绑定 ``(principal_id, tenant_id, kb_id, doc_uid, build_uid, offset, char_offset, limit)`` 与过期时间，
    确保无服务端会话状态且杜绝篡改、重放过期、跨主体复用及跨租户越权使用。
    """
    issued_at = int(time.time()) if now_ts is None else int(now_ts)
    payload: dict[str, Any] = {
        "v": 1,
        "tenant_id": tenant_id,
        "kb_id": kb_id,
        "doc_uid": doc_uid,
        "build_uid": build_uid,
        "offset": int(offset),
        "char_offset": max(0, int(char_offset)),
        "limit": int(limit),
        "iat": issued_at,
        "exp": issued_at + max(1, int(ttl_seconds)),
    }
    if principal_id is not None and principal_id.strip():
        payload["principal_id"] = principal_id.strip()
    if node_id is not None:
        payload["node_id"] = node_id
    if page_range is not None:
        payload["page_range"] = [int(page_range[0]), int(page_range[1])]

    canonical = json.dumps(payload, separators=(",", ":"), sort_keys=True, ensure_ascii=False).encode("utf-8")
    payload_b64 = _b64url_encode(canonical)
    secret = _resolve_cursor_hmac_secret(settings)
    signature = hmac.new(secret, payload_b64.encode("ascii"), hashlib.sha256).digest()
    sig_b64 = _b64url_encode(signature)
    return f"{payload_b64}.{sig_b64}"


def decode_and_verify_read_cursor(
    cursor: str,
    *,
    expected_tenant_id: str,
    expected_kb_id: str | None = None,
    authorized_kb_ids: frozenset[str] | None = None,
    expected_principal_id: str | None = None,
    expected_doc_uid: str | None = None,
    expected_build_uid: str | None = None,
    now_ts: int | None = None,
    settings: BaseConfig | None = None,
) -> dict[str, Any]:
    """验签并校验无状态 ``kb_read`` 分页游标的完整性、有效期及主体/租户/文档/构建绑定。"""
    cleaned = cursor.strip()
    parts = cleaned.split(".")
    if len(parts) != 2 or not parts[0] or not parts[1]:
        raise McpInvalidParamsError("翻页游标格式非法", error_code="CURSOR_MALFORMED")

    payload_b64, sig_b64 = parts
    actual_sig = _b64url_decode(sig_b64)
    secret = _resolve_cursor_hmac_secret(settings)
    expected_sig = hmac.new(secret, payload_b64.encode("ascii"), hashlib.sha256).digest()
    if not hmac.compare_digest(actual_sig, expected_sig):
        raise McpInvalidParamsError("翻页游标 HMAC 签名校验失败", error_code="CURSOR_SIGNATURE_INVALID")

    raw_payload = _b64url_decode(payload_b64)
    try:
        payload = json.loads(raw_payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise McpInvalidParamsError("翻页游标载荷解析失败", error_code="CURSOR_MALFORMED") from exc

    if not isinstance(payload, dict):
        raise McpInvalidParamsError("翻页游标载荷必须为 JSON 对象", error_code="CURSOR_MALFORMED")

    required_str_keys = ("tenant_id", "kb_id", "doc_uid", "build_uid")
    for key in required_str_keys:
        val = payload.get(key)
        if not isinstance(val, str) or not val.strip():
            raise McpInvalidParamsError(f"翻页游标缺少合法字段 {key}", error_code="CURSOR_MALFORMED")

    raw_offset = payload.get("offset")
    raw_char_offset = payload.get("char_offset", 0)
    raw_limit = payload.get("limit")
    raw_exp = payload.get("exp")
    if (
        isinstance(raw_offset, bool)
        or not isinstance(raw_offset, int)
        or raw_offset < 0
        or isinstance(raw_char_offset, bool)
        or not isinstance(raw_char_offset, int)
        or raw_char_offset < 0
        or isinstance(raw_limit, bool)
        or not isinstance(raw_limit, int)
        or raw_limit < 1
        or isinstance(raw_exp, bool)
        or not isinstance(raw_exp, int)
    ):
        raise McpInvalidParamsError("翻页游标分页参数或过期时间非法", error_code="CURSOR_MALFORMED")
    payload["char_offset"] = raw_char_offset

    current_ts = int(time.time()) if now_ts is None else int(now_ts)
    if current_ts > raw_exp:
        raise McpInvalidParamsError("翻页游标已过期，请重新发起读取", error_code="CURSOR_EXPIRED")

    if payload["tenant_id"] != expected_tenant_id:
        raise McpInvalidParamsError("翻页游标与当前租户或知识库隔离范围不匹配", error_code="CURSOR_SCOPE_MISMATCH")

    cursor_kb_id = payload["kb_id"]
    if expected_kb_id is not None:
        if cursor_kb_id != expected_kb_id:
            raise McpInvalidParamsError("翻页游标与当前租户或知识库隔离范围不匹配", error_code="CURSOR_SCOPE_MISMATCH")
    elif authorized_kb_ids is not None and "*" not in authorized_kb_ids and cursor_kb_id not in authorized_kb_ids:
        raise McpInvalidParamsError("翻页游标与当前租户或知识库隔离范围不匹配", error_code="CURSOR_SCOPE_MISMATCH")

    if expected_principal_id is not None and expected_principal_id.strip():
        cursor_principal = payload.get("principal_id")
        if not isinstance(cursor_principal, str) or not cursor_principal.strip() or cursor_principal.strip() != expected_principal_id.strip():
            raise CustomException(
                status_code=403,
                detail="翻页游标与当前调用主体不匹配，禁止跨主体复用 (CURSOR_PRINCIPAL_MISMATCH)",
                custom_code=40301,
            )

    if expected_doc_uid is not None and payload["doc_uid"] != expected_doc_uid:
        raise McpInvalidParamsError("翻页游标与目标文档标识不匹配", error_code="CURSOR_DOC_MISMATCH")

    if expected_build_uid is not None and payload["build_uid"] != expected_build_uid:
        raise McpInvalidParamsError("目标文档构建版本已切换，翻页游标已失效", error_code="CURSOR_BUILD_MISMATCH")

    return payload


def resolve_mcp_request_kb_scope(
    *,
    default_kb_id: str,
    authorized_kb_ids: frozenset[str],
    auth_mode: AuthMode,
    has_explicit_authorized_header: bool,
    query_kb_id: str | None = None,
    query_kb_ids: str | None = None,
) -> tuple[str, frozenset[str]]:
    """解析 MCP URL 查询参数（?kb_id= / ?kb_ids=）并在严格鉴权边界内收窄或绑定目标知识库。"""
    raw_items: list[str] = []
    if query_kb_ids is not None and query_kb_ids.strip():
        raw_items = [item.strip() for item in query_kb_ids.split(",") if item.strip()]
    elif query_kb_id is not None and query_kb_id.strip():
        raw_items = [query_kb_id.strip()]

    if not raw_items:
        return (default_kb_id, authorized_kb_ids)

    deduped: list[str] = []
    seen: set[str] = set()
    for item in raw_items:
        if item != "*" and len(item) > 64:
            raise CustomException(
                status_code=400,
                detail="租户标识或知识库标识长度超过 64 字符限制",
                custom_code=40002,
            )
        if item not in seen:
            seen.add(item)
            deduped.append(item)

    allow_dev_expand = auth_mode == AuthMode.DEV_PASSTHROUGH and not has_explicit_authorized_header

    if "*" in deduped:
        if allow_dev_expand:
            return (default_kb_id, frozenset({"*"}))
        return (default_kb_id, authorized_kb_ids)

    if not allow_dev_expand:
        for target in deduped:
            if "*" not in authorized_kb_ids and target not in authorized_kb_ids:
                raise CustomException(
                    status_code=403,
                    detail="当前请求未获目标知识库访问授权",
                    custom_code=40301,
                )

    return (deduped[0], frozenset(deduped))


def _resolve_target_kb_id(
    *,
    requested_kb_id: str | None,
    default_kb_id: str,
    authorized_kb_ids: frozenset[str],
) -> str:
    """校验并返回单个目标知识库标识，越权访问时抛出 403 业务异常。"""
    target = (requested_kb_id or default_kb_id).strip()
    if not target or ("*" not in authorized_kb_ids and target not in authorized_kb_ids):
        raise CustomException(
            status_code=403,
            detail="当前请求未获目标知识库访问授权",
            custom_code=40301,
        )
    return target


def _resolve_target_kb_ids(
    *,
    requested_kb_ids: list[str] | None,
    default_kb_id: str,
    authorized_kb_ids: frozenset[str],
) -> list[str]:
    """校验并返回去重后的目标知识库标识列表。"""
    if not requested_kb_ids:
        return [_resolve_target_kb_id(requested_kb_id=None, default_kb_id=default_kb_id, authorized_kb_ids=authorized_kb_ids)]

    resolved: list[str] = []
    seen: set[str] = set()
    for raw_kb in requested_kb_ids:
        cleaned = str(raw_kb).strip()
        if not cleaned:
            continue
        if "*" not in authorized_kb_ids and cleaned not in authorized_kb_ids:
            raise CustomException(
                status_code=403,
                detail=f"当前请求未获目标知识库访问授权: kb_id={cleaned}",
                custom_code=40301,
            )
        if cleaned not in seen:
            seen.add(cleaned)
            resolved.append(cleaned)

    if not resolved:
        return [_resolve_target_kb_id(requested_kb_id=None, default_kb_id=default_kb_id, authorized_kb_ids=authorized_kb_ids)]
    return resolved


async def _load_accessible_document(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    include_abolished: bool,
    allow_historical: bool,
    authorized_kb_ids: frozenset[str] | None = None,
) -> VisibleDocumentRef:
    """经 evidence.visibility 共享三重门控加载单篇可访问的生效文档快照。"""
    return await resolve_visible_document(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=doc_uid,
        authorized_kb_ids=authorized_kb_ids,
        include_abolished=include_abolished,
        allow_historical=allow_historical,
    )


def _extract_table_columns(schema_json: dict[str, Any] | None) -> list[str]:
    """从 ``KbTableMeta.schema_json`` 中稳健提取规范化列名列表。"""
    if not isinstance(schema_json, dict):
        return []
    raw_column_names = schema_json.get("column_names")
    if isinstance(raw_column_names, list) and raw_column_names:
        return [str(item).strip() for item in raw_column_names if str(item).strip()]
    raw_columns = schema_json.get("columns")
    if isinstance(raw_columns, list):
        names: list[str] = []
        for item in raw_columns:
            if isinstance(item, str) and item.strip():
                names.append(item.strip())
            elif isinstance(item, dict):
                col_name = str(item.get("name") or item.get("column") or item.get("original_name") or "").strip()
                if col_name:
                    names.append(col_name)
        return names
    if isinstance(raw_columns, dict):
        return [str(key).strip() for key in raw_columns if str(key).strip()]
    return [str(key).strip() for key in schema_json if str(key).strip() and key not in {"version", "metadata"}]


def _project_outline_node(node: dict[str, Any]) -> dict[str, Any] | None:
    """将统一 DOM 树节点裁剪为防爆轻量化目录大纲节点（不包含整段正文）。"""
    layer = str(node.get("layer") or ContentLayer.BODY.value)
    if layer not in _VISIBLE_BODY_LAYERS:
        return None

    raw_children = node.get("children")
    children: list[dict[str, Any]] = []
    if isinstance(raw_children, list):
        for child in raw_children:
            if isinstance(child, dict):
                projected = _project_outline_node(child)
                if projected is not None:
                    children.append(projected)

    title = str(node.get("title") or "").strip()
    text = str(node.get("text") or "").strip()
    node_tokens = _estimate_tokens(f"{title} {text}".strip()) if (title or text) else 0
    return {
        "node_id": str(node.get("node_id") or ""),
        "parent_id": node.get("parent_id"),
        "kind": str(node.get("kind") or "section"),
        "title": title or str(node.get("node_id") or ""),
        "level": int(node.get("level") or 0),
        "page_no": int(node.get("page_no") or 1),
        "token_count": node_tokens,
        "children_count": len(children),
        "children": children,
    }


def _flatten_dom_body_units(
    root_nodes: list[Any],
    *,
    doc_uid: str,
    doc_title: str,
) -> list[dict[str, Any]]:
    """当文档尚无持久切块行时，按前序遍历从 DOM 树提取正文阅读单元。"""
    units: list[dict[str, Any]] = []

    def _walk(node: Any, ancestor_titles: list[str]) -> None:
        if not isinstance(node, dict):
            return
        layer = str(node.get("layer") or ContentLayer.BODY.value)
        if layer not in _VISIBLE_BODY_LAYERS:
            return
        title = str(node.get("title") or "").strip()
        text = str(node.get("text") or "").strip()
        current_path = [*ancestor_titles, title] if title else list(ancestor_titles)
        if text or title:
            body_text = f"{title}\n{text}".strip() if (title and text and not text.startswith(title)) else (text or title)
            units.append(
                {
                    "chunk_uid": f"{doc_uid}:{node.get('node_id') or len(units)}",
                    "chunk_index": len(units),
                    "node_id": str(node.get("node_id") or f"n{len(units)}"),
                    "parent_node_id": node.get("parent_id"),
                    "heading_path": current_path or [doc_title],
                    "page_no": int(node.get("page_no") or 1),
                    "content": body_text,
                    "token_count": _estimate_tokens(body_text),
                },
            )
        raw_children = node.get("children")
        if isinstance(raw_children, list):
            for child in raw_children:
                _walk(child, current_path)

    for root in root_nodes:
        _walk(root, [])
    return units


def _index_dom_nodes(root_nodes: list[Any]) -> tuple[dict[str, dict[str, Any]], dict[str, list[str]]]:
    """构建 DOM 节点索引与节点祖先标题链映射。"""
    node_map: dict[str, dict[str, Any]] = {}
    ancestors_map: dict[str, list[str]] = {}

    def _walk(node: Any, ancestor_titles: list[str]) -> None:
        if not isinstance(node, dict):
            return
        node_id = str(node.get("node_id") or "").strip()
        title = str(node.get("title") or "").strip()
        current_path = [*ancestor_titles, title] if title else list(ancestor_titles)
        if node_id:
            node_map[node_id] = node
            ancestors_map[node_id] = current_path
        raw_children = node.get("children")
        if isinstance(raw_children, list):
            for child in raw_children:
                _walk(child, current_path)

    for root in root_nodes:
        _walk(root, [])
    return (node_map, ancestors_map)


def _collect_subtree_node_ids(node: dict[str, Any]) -> set[str]:
    """收集目标 DOM 节点及其可见子孙节点的全部 ``node_id``。"""
    ids: set[str] = set()

    def _walk(current: Any) -> None:
        if not isinstance(current, dict):
            return
        layer = str(current.get("layer") or ContentLayer.BODY.value)
        if layer not in _VISIBLE_BODY_LAYERS:
            return
        nid = str(current.get("node_id") or "").strip()
        if nid:
            ids.add(nid)
        raw_children = current.get("children")
        if isinstance(raw_children, list):
            for child in raw_children:
                _walk(child)

    _walk(node)
    return ids


def _parse_page_range(raw_range: list[int] | str | dict[str, int] | None) -> tuple[int, int] | None:
    """解析并校验 ``kb_read`` 的 ``page_range`` 入参为闭区间 ``(start, end)``。"""
    if raw_range is None:
        return None
    start: int
    end: int
    if isinstance(raw_range, list):
        if len(raw_range) == 1:
            start = end = int(raw_range[0])
        elif len(raw_range) == 2:
            start, end = int(raw_range[0]), int(raw_range[1])
        else:
            raise McpInvalidParamsError("page_range 列表长度必须为 1 或 2", error_code="INVALID_PAGE_RANGE")
    elif isinstance(raw_range, dict):
        if "start" not in raw_range or "end" not in raw_range:
            raise McpInvalidParamsError("page_range 对象必须包含 start 与 end 字段", error_code="INVALID_PAGE_RANGE")
        start, end = int(raw_range["start"]), int(raw_range["end"])
    elif isinstance(raw_range, str):
        match = _PAGE_RANGE_STR_PATTERN.match(raw_range)
        if match is None:
            raise McpInvalidParamsError("page_range 字符串格式须为 'start-end' 或单页数字", error_code="INVALID_PAGE_RANGE")
        start = int(match.group(1))
        end = int(match.group(2)) if match.group(2) is not None else start
    else:
        raise McpInvalidParamsError("page_range 类型不受支持", error_code="INVALID_PAGE_RANGE")

    if start < 1 or end < start:
        raise McpInvalidParamsError("page_range 必须满足 1 <= start <= end", error_code="INVALID_PAGE_RANGE")
    return (start, end)


@contextlib.asynccontextmanager
async def _borrow_storage_client(
    storage_client: RustFSClient | None,
    settings: BaseConfig | None,
) -> AsyncIterator[RustFSClient]:
    """复用注入的 RustFSClient，缺省时按当前配置临时创建并在退出时关闭。"""
    if storage_client is not None:
        yield storage_client
        return
    owned = RustFSClient.from_settings(settings or get_config())
    try:
        yield owned
    finally:
        await owned.close()


async def _load_active_amends_notices_for_doc(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc: KbDocument,
    max_tokens_budget: int = 800,
    storage_client: RustFSClient | None = None,
    settings: BaseConfig | None = None,
) -> tuple[list[dict[str, Any]], int]:
    """查询指向目标文档的活跃 ``AMENDS`` 局部修订文档并提取强制置顶通知条款。"""
    conditions: list[Any] = [KbDocReference.dst_doc_uid == doc.doc_uid]
    if doc.std_series_key:
        conditions.append(
            (KbDocReference.dst_doc_uid.is_(None)) & (KbDocReference.dst_std_key == doc.std_series_key),
        )

    amend_refs = list(
        (
            await db.execute(
                select(KbDocReference)
                .where(
                    KbDocReference.tenant_id == tenant_id,
                    KbDocReference.kb_id == kb_id,
                    KbDocReference.rel_type == DocRelationType.AMENDS.value,
                    KbDocReference.ref_status == DocReferenceStatus.ACTIVE.value,
                    or_(*conditions),
                )
                .order_by(KbDocReference.id.asc()),
            )
        )
        .scalars()
        .all(),
    )
    if not amend_refs:
        return ([], 0)

    src_uids = sorted({ref.src_doc_uid for ref in amend_refs})
    today = shanghai_now().date()
    visible_amends = await query_visible_documents_batch(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        include_abolished=False,
        allow_historical=False,
        doc_uids=src_uids,
        today=today,
    )
    if not visible_amends:
        return ([], 0)

    notices: list[dict[str, Any]] = []
    seen_keys: set[tuple[str, str | None]] = set()
    used_tokens = 0
    budget = max(32, int(max_tokens_budget))

    async with _borrow_storage_client(storage_client, settings) as storage:
        for ref in amend_refs:
            visible_amend = visible_amends.get(ref.src_doc_uid)
            if visible_amend is None:
                continue
            amend_doc = visible_amend.doc

            dedup_key = (amend_doc.doc_uid, ref.dst_clause)
            if dedup_key in seen_keys:
                continue
            seen_keys.add(dedup_key)

            chunk_rows = await load_build_chunks(
                db,
                storage=storage,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=amend_doc.doc_uid,
                build_uid=visible_amend.active_build_uid,
            )
            chosen: ChunkRecord | None = None
            if ref.src_node_id:
                chosen = next((row for row in chunk_rows if row.node_id == ref.src_node_id), None)
            if chosen is None and ref.dst_clause:
                needle = ref.dst_clause.strip()
                chosen = next(
                    (row for row in chunk_rows if needle and (needle in row.chunk_text or needle in row.heading_path)),
                    None,
                )
            if chosen is None and chunk_rows:
                chosen = chunk_rows[0]

            raw_excerpt = chosen.chunk_text if chosen is not None else amend_doc.title
            remaining = budget - used_tokens
            if remaining <= 0:
                break
            excerpt, excerpt_tokens = _truncate_to_token_budget(raw_excerpt, remaining)
            used_tokens += excerpt_tokens

            heading_parts = (
                [part.strip() for part in chosen.heading_path.split(" > ") if part.strip()] if chosen is not None and chosen.heading_path else [amend_doc.title]
            )
            notices.append(
                {
                    "doc_uid": amend_doc.doc_uid,
                    "doc_title": amend_doc.title,
                    "amendment_of_doc_uid": doc.doc_uid,
                    "dst_clause": ref.dst_clause,
                    "src_node_id": chosen.node_id if chosen is not None else ref.src_node_id,
                    "heading_path": heading_parts,
                    "page_no": int(chosen.page_start) if chosen is not None else 1,
                    "excerpt": excerpt,
                    "token_count": excerpt_tokens,
                },
            )

    return (notices, used_tokens)


async def _load_outgoing_references_for_slice(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc: KbDocument,
    slice_node_ids: set[str],
) -> list[dict[str, Any]]:
    """查询目标阅读范围的活跃出边引用（``CITES`` / ``AMENDS``），并补充目标文档元信息。"""
    refs = list(
        (
            await db.execute(
                select(KbDocReference)
                .where(
                    KbDocReference.tenant_id == tenant_id,
                    KbDocReference.kb_id == kb_id,
                    KbDocReference.src_doc_uid == doc.doc_uid,
                    KbDocReference.rel_type.in_([DocRelationType.CITES.value, DocRelationType.AMENDS.value]),
                    KbDocReference.ref_status == DocReferenceStatus.ACTIVE.value,
                    or_(
                        KbDocReference.src_build_uid.is_(None),
                        KbDocReference.src_build_uid == doc.active_build_uid,
                    ),
                )
                .order_by(KbDocReference.id.asc()),
            )
        )
        .scalars()
        .all(),
    )

    scoped_refs = [ref for ref in refs if ref.src_node_id is None or not slice_node_ids or ref.src_node_id in slice_node_ids]
    if not scoped_refs:
        return []

    dst_uids = {ref.dst_doc_uid for ref in scoped_refs if ref.dst_doc_uid}
    dst_std_keys = {ref.dst_std_key for ref in scoped_refs if not ref.dst_doc_uid and ref.dst_std_key}
    target_conditions: list[Any] = []
    if dst_uids:
        target_conditions.append(KbDocument.doc_uid.in_(dst_uids))
    if dst_std_keys:
        target_conditions.append(KbDocument.std_series_key.in_(dst_std_keys))

    target_by_uid: dict[str, KbDocument] = {}
    target_by_std: dict[str, KbDocument] = {}
    if target_conditions:
        target_docs = list(
            (
                await db.execute(
                    select(KbDocument).where(
                        KbDocument.tenant_id == tenant_id,
                        KbDocument.kb_id == kb_id,
                        KbDocument.lifecycle_status == DocumentLifecycleStatus.ACTIVE.value,
                        or_(*target_conditions),
                    ),
                )
            )
            .scalars()
            .all(),
        )
        for target in target_docs:
            target_by_uid[target.doc_uid] = target
            if target.std_series_key and target.std_series_key not in target_by_std:
                target_by_std[target.std_series_key] = target

    refs_out: list[dict[str, Any]] = []
    seen: set[tuple[str, str | None, str | None, str | None, str | None]] = set()
    for ref in scoped_refs:
        resolved_doc = target_by_uid.get(ref.dst_doc_uid) if ref.dst_doc_uid else (target_by_std.get(ref.dst_std_key) if ref.dst_std_key else None)
        resolved_uid = ref.dst_doc_uid or (resolved_doc.doc_uid if resolved_doc is not None else None)
        dedup_key = (ref.rel_type, ref.src_node_id, resolved_uid, ref.dst_std_key, ref.dst_clause)
        if dedup_key in seen:
            continue
        seen.add(dedup_key)
        refs_out.append(
            {
                "rel_type": ref.rel_type,
                "src_node_id": ref.src_node_id,
                "dst_doc_uid": resolved_uid,
                "dst_std_key": ref.dst_std_key,
                "dst_clause": ref.dst_clause,
                "dst_doc_title": resolved_doc.title if resolved_doc is not None else None,
                "dst_lifecycle_status": resolved_doc.lifecycle_status if resolved_doc is not None else None,
            },
        )
    return refs_out


async def execute_mcp_search(
    db: AsyncSession,
    *,
    tenant_id: str,
    default_kb_id: str,
    authorized_kb_ids: frozenset[str],
    allow_historical: bool,
    args: McpSearchArgs,
    storage_client: RustFSClient | None = None,
    vector_store: HybridVectorStore | None = None,
    model_gateway: ModelGatewayClient | None = None,
    settings: BaseConfig | None = None,
) -> dict[str, Any]:
    """执行 MCP ``kb_search`` 工具：委托 ``execute_retrieval`` 并强制硬卡 ``<= 3500`` Token 预算。"""
    if not args.kb_ids and "*" in authorized_kb_ids:
        discovered_kbs = await list_knowledge_bases(
            db,
            tenant_id=tenant_id,
            authorized_kb_ids=authorized_kb_ids,
        )
        discovered_ids = [str(item["kb_id"]) for item in discovered_kbs if item.get("kb_id")]
        target_kb_ids = discovered_ids or [default_kb_id]
    else:
        target_kb_ids = _resolve_target_kb_ids(
            requested_kb_ids=args.kb_ids,
            default_kb_id=default_kb_id,
            authorized_kb_ids=authorized_kb_ids,
        )
    effective_top_k = min(max(1, int(args.top_k)), KB_SEARCH_MAX_TOP_K)
    effective_max_tokens = min(max(1, int(args.max_tokens)), KB_SEARCH_MAX_TOKENS_CAP)

    merged_tag_filters = [item.strip() for item in args.tag_filters if item.strip()]
    filter_year: int | None = None
    filter_std_code: str | None = None
    if isinstance(args.filters, dict):
        for key in ("tags", "tag_filters"):
            raw_tags = args.filters.get(key)
            if isinstance(raw_tags, list):
                for raw_tag in raw_tags:
                    cleaned = str(raw_tag).strip()
                    if cleaned and cleaned not in merged_tag_filters:
                        merged_tag_filters.append(cleaned)
        raw_year = args.filters.get("doc_year", args.filters.get("year"))
        if isinstance(raw_year, int) and not isinstance(raw_year, bool):
            filter_year = raw_year
        raw_std = args.filters.get("std_code")
        if isinstance(raw_std, str) and raw_std.strip():
            filter_std_code = raw_std.strip().lower()

    has_post_filter = filter_year is not None or filter_std_code is not None
    fetch_top_k = min(max(effective_top_k * 3, 20), 30) if has_post_filter else effective_top_k

    combined_entries: list[tuple[dict[str, Any], dict[str, Any], str]] = []
    merged_facets: dict[str, int] = {}
    any_degraded = False

    cfg = settings or get_config()
    precomputed_vec: list[float] | None = None
    precomputed_deg: str | None = None
    owns_gateway = False
    shared_gateway: ModelGatewayClient | None = model_gateway
    if len(target_kb_ids) > 1:
        if shared_gateway is None and cfg.MODEL_GATEWAY_BASE_URL:
            shared_gateway = ModelGatewayClient.from_settings(cfg)
            owns_gateway = True
        if shared_gateway is not None and shared_gateway.base_url.strip():
            embedding_model = str(getattr(cfg, "MODEL_EMBEDDING_NAME", "") or "").strip() or "embedding-default"
            embedding_dim = max(
                1,
                int(getattr(cfg, "MODEL_EMBEDDING_DIMENSIONS", DEFAULT_DENSE_VECTOR_DIM) or DEFAULT_DENSE_VECTOR_DIM),
            )
            query_instruction = str(getattr(cfg, "MODEL_EMBEDDING_QUERY_INSTRUCTION", "") or "")
            vec_map = await resolve_query_dense_vectors_batch(
                queries=[args.query],
                model_gateway=shared_gateway,
                embedding_model=embedding_model,
                query_instruction=query_instruction,
                expected_dim=embedding_dim,
                max_concurrency=1,
            )
            vec_entry = vec_map.get(args.query.strip())
            if vec_entry is not None:
                precomputed_vec, precomputed_deg = vec_entry

    try:
        raw_bind = db.bind
        session_factory: async_sessionmaker[AsyncSession] | None = (
            async_sessionmaker(raw_bind, expire_on_commit=False, class_=AsyncSession) if len(target_kb_ids) > 1 and isinstance(raw_bind, AsyncEngine) else None
        )

        if session_factory is not None:
            if db.in_transaction():
                await db.rollback()
            sem = asyncio.Semaphore(_MCP_MULTI_KB_CONCURRENCY)

            async def _search_one_kb(target_kb: str) -> tuple[str, dict[str, Any]]:
                async with sem, session_factory() as task_session:
                    try:
                        res = await execute_retrieval(
                            task_session,
                            tenant_id=tenant_id,
                            kb_id=target_kb,
                            query=args.query,
                            profile=args.profile,
                            top_k=fetch_top_k,
                            include_abolished=args.include_abolished,
                            allow_historical=allow_historical,
                            tag_filters=merged_tag_filters,
                            debug_trace=False,
                            storage_client=storage_client,
                            vector_store=vector_store,
                            model_gateway=shared_gateway,
                            settings=cfg,
                            precomputed_query_vector=precomputed_vec,
                            precomputed_embedding_degradation=precomputed_deg,
                        )
                    finally:
                        if task_session.in_transaction():
                            await task_session.rollback()
                return (target_kb, res)

            per_kb_results = await asyncio.gather(*(_search_one_kb(kid) for kid in target_kb_ids))
        else:
            per_kb_results = []
            for kb_id in target_kb_ids:
                res = await execute_retrieval(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    query=args.query,
                    profile=args.profile,
                    top_k=fetch_top_k,
                    include_abolished=args.include_abolished,
                    allow_historical=allow_historical,
                    tag_filters=merged_tag_filters,
                    debug_trace=False,
                    storage_client=storage_client,
                    vector_store=vector_store,
                    model_gateway=shared_gateway if len(target_kb_ids) > 1 else model_gateway,
                    settings=cfg,
                    precomputed_query_vector=precomputed_vec,
                    precomputed_embedding_degradation=precomputed_deg,
                )
                per_kb_results.append((kb_id, res))
    finally:
        if owns_gateway and shared_gateway is not None:
            await shared_gateway.close()

    for kb_id, retrieval_result in per_kb_results:
        meta = retrieval_result.get("_meta") or {}
        if bool(meta.get("degraded", False)):
            any_degraded = True
        citation_map = index_citations_by_ref_id(meta.get("citations"), copy_items=True)

        for facet_key, count in (retrieval_result.get("facets") or {}).items():
            merged_facets[str(facet_key)] = merged_facets.get(str(facet_key), 0) + int(count)

        for ev in retrieval_result.get("evidences") or []:
            if not isinstance(ev, dict):
                continue
            ref_id = str(ev.get("ref_id") or "")
            citation = dict(citation_map.get(ref_id, {}))
            combined_entries.append((dict(ev), citation, kb_id))

    if has_post_filter:
        surviving_host_uids: set[str] = set()
        non_amend_kept: list[tuple[dict[str, Any], dict[str, Any], str]] = []
        amend_candidates: list[tuple[dict[str, Any], dict[str, Any], str]] = []
        for ev, citation, kb_id in combined_entries:
            if bool(ev.get("is_amendment", False)):
                amend_candidates.append((ev, citation, kb_id))
                continue
            cand_year = citation.get("doc_year")
            cand_std = str(citation.get("std_code") or "").strip().lower()
            if filter_year is not None and cand_year != filter_year:
                continue
            if filter_std_code is not None and filter_std_code not in cand_std:
                continue
            non_amend_kept.append((ev, citation, kb_id))
            doc_uid = str(ev.get("doc_uid") or citation.get("doc_uid") or "")
            if doc_uid:
                surviving_host_uids.add(doc_uid)

        amend_kept = [
            entry for entry in amend_candidates if not entry[0].get("amendment_of_doc_uid") or str(entry[0].get("amendment_of_doc_uid")) in surviving_host_uids
        ]
        combined_entries = [*amend_kept, *non_amend_kept]

    # 置顶 AMENDS 修订命中，其余按得分降序排列。
    combined_entries.sort(
        key=lambda item: (
            0 if bool(item[0].get("is_amendment", False)) else 1,
            -float(item[0].get("score", 0.0)),
        ),
    )

    compact_hits: list[dict[str, Any]] = []
    aligned_citations: list[dict[str, Any]] = []
    amends_notices: list[dict[str, Any]] = []
    used_tokens = 0
    has_amends_header = False
    amends_header_tokens = _estimate_tokens("[AMENDS NOTICE]")
    truncated = False

    for idx, (ev, citation, kb_id) in enumerate(combined_entries, start=1):
        if len(compact_hits) >= effective_top_k:
            truncated = True
            break

        raw_content = str(ev.get("content") or ev.get("text") or ev.get("chunk_text") or "").strip()
        # 去除旧 ref 锚点后再统一重编 [ref:cN]，确保多库合并后 1-to-1 对齐。
        cleaned_content = re.sub(r"^\[ref:c\d+\]\s*", "", raw_content)
        new_ref_id = f"c{len(compact_hits) + 1}"
        new_anchor = f"[ref:{new_ref_id}]"
        anchored_content = f"{new_anchor} {cleaned_content}".strip()

        is_amendment = bool(ev.get("is_amendment", False))
        amendment_of = ev.get("amendment_of_doc_uid") or citation.get("amendment_of_doc_uid")
        doc_uid = str(ev.get("doc_uid") or citation.get("doc_uid") or "")
        doc_title = str(ev.get("doc_title") or citation.get("doc_title") or "").strip()
        heading_path = ev.get("heading_path") or citation.get("heading_path") or ""

        remaining = effective_max_tokens - used_tokens
        if remaining <= 0:
            truncated = True
            break

        if is_amendment:
            header_overhead = amends_header_tokens if not has_amends_header else 0
            notice_title = doc_title
            notice_prefix = f"- {notice_title}: " if notice_title else "- "
            prefix_overhead = _estimate_tokens(notice_prefix)
            content_budget = remaining - header_overhead - prefix_overhead
            if content_budget <= 0 and notice_title:
                # 预算极小时缩减修订标题包装开销，优先保留锚点与核心修订摘录。
                notice_title = ""
                notice_prefix = "- "
                prefix_overhead = _estimate_tokens(notice_prefix)
                content_budget = remaining - header_overhead - prefix_overhead
            if content_budget <= 0:
                truncated = True
                if compact_hits:
                    break
                continue

            raw_hit_tokens = _estimate_tokens(anchored_content)
            if raw_hit_tokens > content_budget:
                if not compact_hits or content_budget >= 24:
                    anchored_content, _ = _truncate_to_token_budget(anchored_content, content_budget)
                    truncated = True
                else:
                    truncated = True
                    break

            rendered_line = f"{notice_prefix}{anchored_content}".strip()
            line_tokens = _estimate_tokens(rendered_line)
            if header_overhead + line_tokens > remaining:
                overflow = (header_overhead + line_tokens) - remaining
                shrunk_budget = max(1, _estimate_tokens(anchored_content) - overflow)
                anchored_content, _ = _truncate_to_token_budget(anchored_content, shrunk_budget)
                rendered_line = f"{notice_prefix}{anchored_content}".strip()
                line_tokens = _estimate_tokens(rendered_line)
                truncated = True

            entry_tokens = header_overhead + line_tokens
            if entry_tokens > remaining:
                truncated = True
                break

            hit_tokens = _estimate_tokens(anchored_content)
            used_tokens += entry_tokens
            has_amends_header = True
            amends_notices.append(
                {
                    "ref_id": new_ref_id,
                    "doc_uid": doc_uid,
                    "doc_title": notice_title,
                    "amendment_of_doc_uid": amendment_of,
                    "heading_path": heading_path,
                    "excerpt": anchored_content,
                    "token_count": line_tokens,
                },
            )
        else:
            hit_tokens = _estimate_tokens(anchored_content)
            if hit_tokens > remaining:
                if not compact_hits or remaining >= 24:
                    anchored_content, hit_tokens = _truncate_to_token_budget(anchored_content, remaining)
                    truncated = True
                else:
                    truncated = True
                    break
            used_tokens += hit_tokens

        compact_hit = {
            "ref_id": new_ref_id,
            "anchor": new_anchor,
            "kb_id": kb_id,
            "doc_uid": doc_uid,
            "doc_title": doc_title,
            "heading_path": heading_path,
            "content": anchored_content,
            "score": round(float(ev.get("score", 0.0)), 6),
            "rank": len(compact_hits) + 1,
            "is_amendment": is_amendment,
            "amendment_of_doc_uid": amendment_of,
            "tag_facets": list(ev.get("tag_facets") or []),
            "token_count": hit_tokens,
        }
        compact_hits.append(compact_hit)

        aligned_citation = {
            **citation,
            "ref_id": new_ref_id,
            "anchor": new_anchor,
            "kb_id": kb_id,
            "doc_uid": doc_uid,
            "doc_title": doc_title,
            "is_amendment": is_amendment,
            "amendment_of_doc_uid": amendment_of,
        }
        aligned_citations.append(aligned_citation)

        if idx < len(combined_entries) and used_tokens >= effective_max_tokens:
            truncated = True
            break

    hit_doc_uids = [str(h.get("doc_uid") or "") for h in compact_hits if h.get("doc_uid")]
    hit_texts = [str(h.get("content") or "") for h in compact_hits if h.get("content")]
    certified_terms, matched_processes = await load_certified_terms_and_matched_processes(
        db,
        tenant_id=tenant_id,
        kb_ids=target_kb_ids,
        authorized_kb_ids=authorized_kb_ids,
        query=args.query,
        hit_doc_uids=hit_doc_uids,
        hit_texts=hit_texts,
    )

    return {
        "query": args.query,
        "kb_ids": target_kb_ids,
        "hits": compact_hits,
        "amends_notices": amends_notices,
        "facets": merged_facets,
        "citations": aligned_citations,
        "certified_terms": certified_terms,
        "matched_processes": matched_processes,
        "total_tokens": used_tokens,
        "max_tokens": effective_max_tokens,
        "truncated": truncated,
        "degraded": any_degraded,
    }


async def execute_mcp_inspect_doc(
    db: AsyncSession,
    *,
    tenant_id: str,
    default_kb_id: str,
    authorized_kb_ids: frozenset[str],
    allow_historical: bool,
    args: McpInspectDocArgs,
    storage_client: RustFSClient | None = None,
    settings: BaseConfig | None = None,
) -> dict[str, Any]:
    """执行 MCP ``kb_inspect_doc`` 工具：返回文档元数据、目录大纲、表格清单及短文档直出快路径。"""
    target_kb_id = _resolve_target_kb_id(
        requested_kb_id=args.kb_id,
        default_kb_id=default_kb_id,
        authorized_kb_ids=authorized_kb_ids,
    )
    visible = await _load_accessible_document(
        db,
        tenant_id=tenant_id,
        kb_id=target_kb_id,
        doc_uid=args.doc_uid,
        include_abolished=args.include_abolished,
        allow_historical=allow_historical,
        authorized_kb_ids=authorized_kb_ids,
    )
    doc = visible.doc
    active_build_uid = visible.active_build_uid
    active_version = int(visible.active_version)

    tree = (
        await db.execute(
            select(KbDocTree).where(
                KbDocTree.tenant_id == tenant_id,
                KbDocTree.kb_id == target_kb_id,
                KbDocTree.doc_uid == doc.doc_uid,
                KbDocTree.build_uid == active_build_uid,
            ),
        )
    ).scalar_one_or_none()
    if tree is None:
        raise CustomException(
            status_code=404,
            detail=f"文档生效构建的目录树尚未生成: doc_uid={doc.doc_uid}",
            custom_code=40402,
        )

    table_rows = list(
        (
            await db.execute(
                select(KbTableMeta)
                .where(
                    KbTableMeta.tenant_id == tenant_id,
                    KbTableMeta.kb_id == target_kb_id,
                    KbTableMeta.doc_uid == doc.doc_uid,
                    KbTableMeta.build_uid == active_build_uid,
                )
                .order_by(KbTableMeta.id.asc()),
            )
        )
        .scalars()
        .all(),
    )
    tables = [
        {
            "table_uid": row.table_uid,
            "table_title": row.table_title or "",
            "row_count": int(row.row_count),
            "columns": _extract_table_columns(row.schema_json),
            "kv_context": dict(row.kv_context_json) if isinstance(row.kv_context_json, dict) else None,
        }
        for row in table_rows
    ]

    tree_dict = dict(tree.tree_json or {})
    raw_roots = tree_dict.get("root_nodes")
    root_nodes = raw_roots if isinstance(raw_roots, list) else []
    full_outline = [projected for node in root_nodes if isinstance(node, dict) and (projected := _project_outline_node(node)) is not None]

    total_parts = max(1, (len(full_outline) + _OUTLINE_PART_SIZE - 1) // _OUTLINE_PART_SIZE)
    part = min(max(1, int(args.part)), total_parts)
    start_idx = (part - 1) * _OUTLINE_PART_SIZE
    outline_slice = full_outline[start_idx : start_idx + _OUTLINE_PART_SIZE]

    total_tokens = int(tree.total_tokens)
    fast_path = total_tokens <= KB_INSPECT_FAST_PATH_MAX_TOKENS
    inline_content: str | None = None

    if fast_path:
        async with _borrow_storage_client(storage_client, settings) as storage:
            chunk_rows = await load_build_chunks(
                db,
                storage=storage,
                tenant_id=tenant_id,
                kb_id=target_kb_id,
                doc_uid=doc.doc_uid,
                build_uid=active_build_uid,
            )
        if chunk_rows:
            assembled = "\n\n".join(str(row.chunk_text).strip() for row in chunk_rows if str(row.chunk_text).strip())
        else:
            units = _flatten_dom_body_units(root_nodes, doc_uid=doc.doc_uid, doc_title=doc.title)
            assembled = "\n\n".join(str(unit["content"]).strip() for unit in units if str(unit["content"]).strip())
        inline_content, _ = _truncate_to_token_budget(assembled, KB_INSPECT_FAST_PATH_MAX_TOKENS)

    amends_notices, _ = await _load_active_amends_notices_for_doc(
        db,
        tenant_id=tenant_id,
        kb_id=target_kb_id,
        doc=doc,
        max_tokens_budget=400,
        storage_client=storage_client,
        settings=settings,
    )

    return {
        "doc_uid": doc.doc_uid,
        "kb_id": target_kb_id,
        "title": doc.title,
        "mime_type": doc.mime_type,
        "active_version": active_version,
        "active_build_uid": active_build_uid,
        "lifecycle_status": doc.lifecycle_status,
        "std_series_key": doc.std_series_key,
        "std_year": doc.std_year,
        "effective_date": doc.effective_date.isoformat() if doc.effective_date is not None else None,
        "total_tokens": total_tokens,
        "fast_path": fast_path,
        "inline_content": inline_content,
        "outline": outline_slice,
        "part": part,
        "total_parts": total_parts,
        "has_more_outline": part < total_parts,
        "tables": tables,
        "amends_notices": amends_notices,
        "warnings": list(tree.warnings_json or []),
    }


def _build_parent_preamble(
    *,
    doc_title: str,
    first_unit: dict[str, Any],
    all_units: list[dict[str, Any]],
    returned_chunk_uids: set[str],
    dom_node_map: dict[str, dict[str, Any]],
    dom_ancestors_map: dict[str, list[str]],
    max_tokens_budget: int,
) -> tuple[dict[str, Any], int]:
    """为当前精读分片构造祖先章节标题路径与父章前导导言（严格受 Token 预算约束）。"""
    node_id = str(first_unit.get("node_id") or "")
    parent_node_id = first_unit.get("parent_node_id")

    raw_heading_path = first_unit.get("heading_path")
    heading_path = [str(item).strip() for item in raw_heading_path if str(item).strip()] if isinstance(raw_heading_path, list) else []
    if not heading_path and node_id and node_id in dom_ancestors_map:
        heading_path = list(dom_ancestors_map[node_id])
    if not heading_path:
        heading_path = [doc_title]

    preamble_parts: list[str] = []
    if parent_node_id:
        parent_unit = next(
            (unit for unit in all_units if unit["node_id"] == parent_node_id and unit["chunk_uid"] not in returned_chunk_uids),
            None,
        )
        if parent_unit is not None and str(parent_unit.get("content") or "").strip():
            preamble_parts.append(str(parent_unit["content"]).strip())
        elif str(parent_node_id) in dom_node_map:
            parent_dom = dom_node_map[str(parent_node_id)]
            p_title = str(parent_dom.get("title") or "").strip()
            p_text = str(parent_dom.get("text") or "").strip()
            combined = f"{p_title}: {p_text}".strip(": ")
            if combined:
                preamble_parts.append(combined)

    if not preamble_parts:
        preamble_parts.append(" > ".join(heading_path))

    raw_preamble = "\n".join(preamble_parts)
    bounded_preamble, preamble_tokens = _truncate_to_token_budget(raw_preamble, max(16, max_tokens_budget))
    return (
        {
            "heading_path": heading_path,
            "parent_node_id": parent_node_id,
            "preamble_text": bounded_preamble,
        },
        preamble_tokens,
    )


async def execute_mcp_read(
    db: AsyncSession,
    *,
    tenant_id: str,
    default_kb_id: str,
    authorized_kb_ids: frozenset[str],
    allow_historical: bool,
    args: McpReadArgs,
    principal_id: str | None = None,
    storage_client: RustFSClient | None = None,
    settings: BaseConfig | None = None,
) -> dict[str, Any]:
    """执行 MCP ``kb_read`` 工具：严格 ``<= 6000`` Token 预算精读、父章导言、AMENDS 置顶、出边引用与无状态 HMAC 游标翻页。"""
    cfg = settings or get_config()
    cursor_payload: dict[str, Any] | None = None
    if args.cursor:
        if args.kb_id is not None:
            target_kb_id = _resolve_target_kb_id(
                requested_kb_id=args.kb_id,
                default_kb_id=default_kb_id,
                authorized_kb_ids=authorized_kb_ids,
            )
            cursor_payload = decode_and_verify_read_cursor(
                args.cursor,
                expected_tenant_id=tenant_id,
                expected_kb_id=target_kb_id,
                expected_principal_id=principal_id,
                expected_doc_uid=args.doc_uid,
                settings=cfg,
            )
        else:
            cursor_payload = decode_and_verify_read_cursor(
                args.cursor,
                expected_tenant_id=tenant_id,
                expected_kb_id=None,
                authorized_kb_ids=authorized_kb_ids,
                expected_principal_id=principal_id,
                expected_doc_uid=args.doc_uid,
                settings=cfg,
            )
            target_kb_id = _resolve_target_kb_id(
                requested_kb_id=str(cursor_payload["kb_id"]),
                default_kb_id=default_kb_id,
                authorized_kb_ids=authorized_kb_ids,
            )
    else:
        target_kb_id = _resolve_target_kb_id(
            requested_kb_id=args.kb_id,
            default_kb_id=default_kb_id,
            authorized_kb_ids=authorized_kb_ids,
        )

    resolved_doc_uid = args.doc_uid or (str(cursor_payload["doc_uid"]) if cursor_payload is not None else "")
    if not resolved_doc_uid:
        raise McpInvalidParamsError("kb_read 缺少目标 doc_uid", error_code="MISSING_DOC_UID")

    visible = await _load_accessible_document(
        db,
        tenant_id=tenant_id,
        kb_id=target_kb_id,
        doc_uid=resolved_doc_uid,
        include_abolished=args.include_abolished,
        allow_historical=allow_historical,
        authorized_kb_ids=authorized_kb_ids,
    )
    doc = visible.doc
    active_build_uid = visible.active_build_uid
    active_version = int(visible.active_version)

    if cursor_payload is not None and cursor_payload["build_uid"] != active_build_uid:
        raise McpInvalidParamsError("目标文档构建版本已切换，翻页游标已失效", error_code="CURSOR_BUILD_MISMATCH")

    cursor_node_id = cursor_payload.get("node_id") if cursor_payload else None
    if cursor_node_id is not None and args.node_id is not None and args.node_id != cursor_node_id:
        raise McpInvalidParamsError("翻页游标与请求节点范围不匹配", error_code="CURSOR_RANGE_MISMATCH")
    effective_node_id = args.node_id if args.node_id is not None else cursor_node_id
    parsed_page_range = _parse_page_range(args.page_range)
    if cursor_payload and isinstance(cursor_payload.get("page_range"), list) and len(cursor_payload["page_range"]) == 2:
        cursor_page_range = (int(cursor_payload["page_range"][0]), int(cursor_payload["page_range"][1]))
        if parsed_page_range is not None and parsed_page_range != cursor_page_range:
            raise McpInvalidParamsError("翻页游标与请求页码范围不匹配", error_code="CURSOR_RANGE_MISMATCH")
        if parsed_page_range is None:
            parsed_page_range = cursor_page_range

    if args.max_tokens is not None:
        requested_budget = int(args.max_tokens)
    elif cursor_payload is not None:
        requested_budget = int(cursor_payload["limit"])
    else:
        requested_budget = KB_READ_DEFAULT_MAX_TOKENS
    effective_max_tokens = min(max(1, requested_budget), KB_READ_MAX_TOKENS_CAP)

    tree = (
        await db.execute(
            select(KbDocTree).where(
                KbDocTree.tenant_id == tenant_id,
                KbDocTree.kb_id == target_kb_id,
                KbDocTree.doc_uid == doc.doc_uid,
                KbDocTree.build_uid == active_build_uid,
            ),
        )
    ).scalar_one_or_none()
    tree_dict = dict(tree.tree_json or {}) if tree is not None else {}
    raw_roots = tree_dict.get("root_nodes")
    root_nodes = raw_roots if isinstance(raw_roots, list) else []
    dom_node_map, dom_ancestors_map = _index_dom_nodes(root_nodes)

    offset = int(cursor_payload["offset"]) if cursor_payload is not None else 0
    char_offset = int(cursor_payload.get("char_offset", 0)) if cursor_payload is not None else 0

    def _evidence_row_to_unit(row: KbChunkEvidence) -> dict[str, Any]:
        return {
            "chunk_uid": row.chunk_uid,
            "chunk_index": int(row.chunk_index),
            "node_id": row.node_id,
            "parent_node_id": row.parent_node_id,
            "heading_path": ([part.strip() for part in row.heading_path.split(" > ") if part.strip()] if row.heading_path else [doc.title]),
            "page_no": int(row.page_start),
            "content": str(row.chunk_text or ""),
            "token_count": int(row.token_count) if int(row.token_count) > 0 else _estimate_tokens(str(row.chunk_text or "")),
        }

    # 优先从 PG kb_chunk_evidences 游标分页读取，仅当 PG 无记录时回退 DocPack / DOM。
    pg_base_where: list[Any] = [
        KbChunkEvidence.tenant_id == tenant_id,
        KbChunkEvidence.kb_id == target_kb_id,
        KbChunkEvidence.doc_uid == doc.doc_uid,
        KbChunkEvidence.build_uid == active_build_uid,
    ]
    pg_doc_total = int((await db.execute(select(func.count(KbChunkEvidence.id)).where(*pg_base_where))).scalar_one() or 0)

    use_pg_cursor = False
    pg_scoped_where: list[Any] = list(pg_base_where)
    total_scoped_units = 0
    all_units: list[dict[str, Any]] = []
    scoped_units: list[dict[str, Any]] = []
    pg_window_units: list[dict[str, Any]] = []

    if pg_doc_total > 0:
        if effective_node_id:
            target_node = dom_node_map.get(str(effective_node_id))
            subtree_ids = sorted(_collect_subtree_node_ids(target_node) if target_node is not None else {str(effective_node_id)})
            chunk_start = target_node.get("chunk_start") if isinstance(target_node, dict) else None
            chunk_end = target_node.get("chunk_end") if isinstance(target_node, dict) else None
            node_conds: list[Any] = [
                KbChunkEvidence.node_id.in_(subtree_ids),
                KbChunkEvidence.parent_node_id.in_(subtree_ids),
            ]
            if isinstance(chunk_start, int) and isinstance(chunk_end, int):
                node_conds.append((KbChunkEvidence.chunk_index >= chunk_start) & (KbChunkEvidence.chunk_index < chunk_end))
            pg_scoped_where.append(or_(*node_conds))
            node_scoped_total = int((await db.execute(select(func.count(KbChunkEvidence.id)).where(*pg_scoped_where))).scalar_one() or 0)
            if node_scoped_total > 0:
                use_pg_cursor = True
                total_scoped_units = node_scoped_total
            elif target_node is not None:
                scoped_units = _flatten_dom_body_units([target_node], doc_uid=doc.doc_uid, doc_title=doc.title)
                total_scoped_units = len(scoped_units)
            else:
                raise CustomException(
                    status_code=404,
                    detail=f"文档节点不存在: node_id={effective_node_id}",
                    custom_code=40405,
                )
        elif parsed_page_range is not None:
            start_page, end_page = parsed_page_range
            pg_scoped_where.append(KbChunkEvidence.page_start.between(start_page, end_page))
            use_pg_cursor = True
            total_scoped_units = int((await db.execute(select(func.count(KbChunkEvidence.id)).where(*pg_scoped_where))).scalar_one() or 0)
        else:
            use_pg_cursor = True
            total_scoped_units = pg_doc_total
    else:
        async with _borrow_storage_client(storage_client, cfg) as storage:
            chunk_rows = await load_build_chunks(
                db,
                storage=storage,
                tenant_id=tenant_id,
                kb_id=target_kb_id,
                doc_uid=doc.doc_uid,
                build_uid=active_build_uid,
            )

        if chunk_rows:
            all_units = [
                {
                    "chunk_uid": row.chunk_uid,
                    "chunk_index": int(row.chunk_index),
                    "node_id": row.node_id,
                    "parent_node_id": row.parent_node_id,
                    "heading_path": ([part.strip() for part in row.heading_path.split(" > ") if part.strip()] if row.heading_path else [doc.title]),
                    "page_no": int(row.page_start),
                    "content": str(row.chunk_text or ""),
                    "token_count": int(row.token_count) if int(row.token_count) > 0 else _estimate_tokens(str(row.chunk_text or "")),
                }
                for row in chunk_rows
            ]
        else:
            all_units = _flatten_dom_body_units(root_nodes, doc_uid=doc.doc_uid, doc_title=doc.title)

        scoped_units = all_units
        if effective_node_id:
            target_node = dom_node_map.get(str(effective_node_id))
            subtree_ids_set = _collect_subtree_node_ids(target_node) if target_node is not None else {str(effective_node_id)}
            chunk_start = target_node.get("chunk_start") if isinstance(target_node, dict) else None
            chunk_end = target_node.get("chunk_end") if isinstance(target_node, dict) else None
            matched = [
                unit
                for unit in all_units
                if unit["node_id"] in subtree_ids_set
                or unit.get("parent_node_id") in subtree_ids_set
                or (isinstance(chunk_start, int) and isinstance(chunk_end, int) and chunk_start <= int(unit["chunk_index"]) < chunk_end)
            ]
            if matched:
                scoped_units = matched
            elif target_node is not None:
                scoped_units = _flatten_dom_body_units([target_node], doc_uid=doc.doc_uid, doc_title=doc.title)
            else:
                raise CustomException(
                    status_code=404,
                    detail=f"文档节点不存在: node_id={effective_node_id}",
                    custom_code=40405,
                )
        elif parsed_page_range is not None:
            start_page, end_page = parsed_page_range
            scoped_units = [unit for unit in all_units if start_page <= int(unit["page_no"]) <= end_page]
        total_scoped_units = len(scoped_units)

    if offset > total_scoped_units:
        raise McpInvalidParamsError("翻页游标偏移量超出文档范围", error_code="CURSOR_OFFSET_OUT_OF_RANGE")
    if offset == total_scoped_units and char_offset > 0:
        raise McpInvalidParamsError("翻页游标字符偏移量超出文档范围", error_code="CURSOR_OFFSET_OUT_OF_RANGE")

    async def _fetch_pg_window(win_offset: int, win_limit: int) -> list[dict[str, Any]]:
        rows = list(
            (
                await db.execute(
                    select(KbChunkEvidence).where(*pg_scoped_where).order_by(KbChunkEvidence.chunk_index.asc()).offset(win_offset).limit(win_limit),
                )
            )
            .scalars()
            .all(),
        )
        return [_evidence_row_to_unit(row) for row in rows]

    first_unit: dict[str, Any] | None = None
    if offset < total_scoped_units:
        if use_pg_cursor:
            pg_window_units = await _fetch_pg_window(offset, _MCP_READ_PG_WINDOW_SIZE)
            first_unit = pg_window_units[0] if pg_window_units else None
        else:
            first_unit = scoped_units[offset]
        if first_unit is not None and char_offset > 0 and char_offset >= len(str(first_unit["content"])):
            raise McpInvalidParamsError("翻页游标字符偏移量超出当前分片长度", error_code="CURSOR_OFFSET_OUT_OF_RANGE")

    # 预分配 AMENDS 与父章导言预算，保证整体返回严格 <= effective_max_tokens <= 6000。
    amends_budget = min(600, max(32, effective_max_tokens // 4)) if effective_max_tokens >= 120 else 0
    amends_notices: list[dict[str, Any]] = []
    amends_tokens = 0
    if amends_budget > 0:
        amends_notices, amends_tokens = await _load_active_amends_notices_for_doc(
            db,
            tenant_id=tenant_id,
            kb_id=target_kb_id,
            doc=doc,
            max_tokens_budget=amends_budget,
            storage_client=storage_client,
            settings=cfg,
        )

    preamble_budget = min(300, max(16, (effective_max_tokens - amends_tokens) // 4)) if effective_max_tokens - amends_tokens >= 48 else 0
    parent_preamble: dict[str, Any] = {
        "heading_path": [doc.title],
        "parent_node_id": None,
        "preamble_text": "",
    }
    preamble_tokens = 0
    if first_unit is not None and preamble_budget > 0:
        preamble_lookup_units = all_units
        if use_pg_cursor and first_unit.get("parent_node_id"):
            parent_row = (
                await db.execute(
                    select(KbChunkEvidence)
                    .where(
                        *pg_base_where,
                        KbChunkEvidence.node_id == str(first_unit["parent_node_id"]),
                    )
                    .order_by(KbChunkEvidence.chunk_index.asc())
                    .limit(1),
                )
            ).scalar_one_or_none()
            preamble_lookup_units = [_evidence_row_to_unit(parent_row)] if parent_row is not None else []
        parent_preamble, preamble_tokens = _build_parent_preamble(
            doc_title=doc.title,
            first_unit=first_unit,
            all_units=preamble_lookup_units,
            returned_chunk_uids={first_unit["chunk_uid"]},
            dom_node_map=dom_node_map,
            dom_ancestors_map=dom_ancestors_map,
            max_tokens_budget=preamble_budget,
        )

    items_budget = max(1, effective_max_tokens - amends_tokens - preamble_tokens)
    selected_items: list[dict[str, Any]] = []
    items_tokens = 0
    next_offset = offset
    next_char_offset = char_offset
    truncated_item = False
    pg_window_start = offset

    while next_offset < total_scoped_units:
        if use_pg_cursor:
            rel_idx = next_offset - pg_window_start
            if rel_idx >= len(pg_window_units):
                pg_window_start = next_offset
                pg_window_units = await _fetch_pg_window(pg_window_start, _MCP_READ_PG_WINDOW_SIZE)
                if not pg_window_units:
                    break
                rel_idx = 0
            unit = pg_window_units[rel_idx]
        else:
            unit = scoped_units[next_offset]
        full_unit_text = str(unit["content"])
        active_char_offset = next_char_offset if next_offset == offset else 0
        unit_text = full_unit_text[active_char_offset:] if active_char_offset > 0 else full_unit_text
        unit_tokens = _estimate_tokens(unit_text)
        remaining = items_budget - items_tokens

        if unit_tokens <= remaining:
            selected_items.append(
                {
                    "chunk_uid": unit["chunk_uid"],
                    "chunk_index": unit["chunk_index"],
                    "node_id": unit["node_id"],
                    "parent_node_id": unit["parent_node_id"],
                    "heading_path": unit["heading_path"],
                    "page_no": unit["page_no"],
                    "content": unit_text,
                    "token_count": unit_tokens,
                    "char_offset": active_char_offset,
                    "truncated": False,
                },
            )
            items_tokens += unit_tokens
            next_offset += 1
            next_char_offset = 0
        elif not selected_items:
            trimmed_text, trimmed_tokens = _slice_to_token_budget(unit_text, remaining)
            candidate_char_offset = active_char_offset + len(trimmed_text)
            if not full_unit_text[candidate_char_offset:].strip():
                trimmed_text = unit_text
                next_offset += 1
                next_char_offset = 0
                item_has_remainder = False
            else:
                next_char_offset = candidate_char_offset
                item_has_remainder = True
                truncated_item = True
            selected_items.append(
                {
                    "chunk_uid": unit["chunk_uid"],
                    "chunk_index": unit["chunk_index"],
                    "node_id": unit["node_id"],
                    "parent_node_id": unit["parent_node_id"],
                    "heading_path": unit["heading_path"],
                    "page_no": unit["page_no"],
                    "content": trimmed_text,
                    "token_count": trimmed_tokens,
                    "char_offset": active_char_offset,
                    "truncated": item_has_remainder,
                },
            )
            items_tokens += trimmed_tokens
            break
        else:
            next_char_offset = 0
            break

    slice_node_ids = {str(item["node_id"]) for item in selected_items if item.get("node_id")}
    refs_out = await _load_outgoing_references_for_slice(
        db,
        tenant_id=tenant_id,
        kb_id=target_kb_id,
        doc=doc,
        slice_node_ids=slice_node_ids,
    )

    has_more = next_offset < total_scoped_units
    next_cursor: str | None = None
    next_section_title: str | None = None
    if has_more:
        next_cursor = encode_read_cursor(
            tenant_id=tenant_id,
            kb_id=target_kb_id,
            doc_uid=doc.doc_uid,
            build_uid=active_build_uid,
            offset=next_offset,
            char_offset=next_char_offset,
            limit=effective_max_tokens,
            principal_id=principal_id,
            node_id=str(effective_node_id) if effective_node_id else None,
            page_range=parsed_page_range,
            settings=cfg,
        )
        upcoming: dict[str, Any] | None = None
        if use_pg_cursor:
            rel_next = next_offset - pg_window_start
            if 0 <= rel_next < len(pg_window_units):
                upcoming = pg_window_units[rel_next]
            else:
                extra_rows = await _fetch_pg_window(next_offset, 1)
                upcoming = extra_rows[0] if extra_rows else None
        else:
            upcoming = scoped_units[next_offset]
        if upcoming is not None:
            upcoming_path = upcoming.get("heading_path") or []
            next_section_title = str(upcoming_path[-1]) if upcoming_path else str(upcoming.get("node_id") or "")

    stop_hint = "STOP_IF_SUFFICIENT" if has_more else "END_OF_DOCUMENT"
    total_tokens = preamble_tokens + items_tokens + amends_tokens

    return {
        "doc_uid": doc.doc_uid,
        "kb_id": target_kb_id,
        "title": doc.title,
        "active_version": active_version,
        "active_build_uid": active_build_uid,
        "lifecycle_status": doc.lifecycle_status,
        "parent_preamble": parent_preamble,
        "amends_notices": amends_notices,
        "items": selected_items,
        "content": "\n\n".join(str(item["content"]) for item in selected_items),
        "refs_out": refs_out,
        "offset": offset,
        "char_offset": char_offset,
        "next_offset": next_offset,
        "next_char_offset": next_char_offset,
        "total_items": total_scoped_units,
        "has_more": has_more,
        "next_cursor": next_cursor,
        "next_section_title": next_section_title,
        "stop_hint": stop_hint,
        "total_tokens": total_tokens,
        "max_tokens": effective_max_tokens,
        "truncated": truncated_item or has_more,
    }


async def execute_mcp_query_table(
    db: AsyncSession,
    *,
    tenant_id: str,
    default_kb_id: str,
    authorized_kb_ids: frozenset[str],
    args: McpQueryTableArgs,
    storage_client: RustFSClient | None = None,
    settings: BaseConfig | None = None,
) -> dict[str, Any]:
    """执行 MCP ``kb_query_table`` 工具：强制 ``limit <= 50`` 与租户范围并委托结构化表格查询服务。"""
    target_kb_id = _resolve_target_kb_id(
        requested_kb_id=args.kb_id,
        default_kb_id=default_kb_id,
        authorized_kb_ids=authorized_kb_ids,
    )
    effective_limit = min(max(1, int(args.limit)), KB_QUERY_TABLE_MAX_LIMIT)
    query_spec: dict[str, Any] = {
        "filters": list(args.filters),
        "group_by": list(args.group_by),
        "aggregations": list(args.aggregations),
        "auto_correct_columns": bool(args.auto_correct_columns),
        "limit": effective_limit,
    }
    if args.order_by is not None:
        query_spec["order_by"] = normalize_order_by_spec(args.order_by)
    if args.select is not None:
        query_spec["select"] = list(args.select)
    if args.join is not None:
        query_spec["join"] = dict(args.join)
    if args.expected_units is not None:
        query_spec["expected_units"] = dict(args.expected_units)

    cfg = settings or get_config()
    raw_result = await query_structured_table(
        db,
        tenant_id=tenant_id,
        kb_id=target_kb_id,
        table_uid=args.table_uid,
        query_spec=query_spec,
        storage_client=storage_client,
        settings=cfg,
        authorized_kb_ids=authorized_kb_ids,
    )
    result = dict(raw_result) if isinstance(raw_result, dict) else {"rows": list(raw_result)}
    raw_rows = result.get("rows")
    if isinstance(raw_rows, list) and len(raw_rows) > KB_QUERY_TABLE_MAX_LIMIT:
        result["rows"] = raw_rows[:KB_QUERY_TABLE_MAX_LIMIT]
        result["truncated"] = True
    result.setdefault("table_uid", args.table_uid)
    result.setdefault("kb_id", target_kb_id)
    result["applied_limit"] = effective_limit
    return result


def _render_tool_text(tool_name: str, payload: dict[str, Any]) -> str:
    """将工具结构化结果渲染为紧凑可读的 MCP 文本块。"""
    if tool_name == "kb_search":
        lines: list[str] = []
        amends = payload.get("amends_notices") or []
        amend_ref_ids: set[str] = set()
        if amends:
            lines.append("[AMENDS NOTICE]")
            for notice in amends:
                ref_id = str(notice.get("ref_id") or "").strip()
                if ref_id:
                    amend_ref_ids.add(ref_id)
                doc_title = str(notice.get("doc_title") or "").strip()
                excerpt = str(notice.get("excerpt") or "").strip()
                lines.append(f"- {doc_title}: {excerpt}".strip() if doc_title else f"- {excerpt}".strip())
        for hit in payload.get("hits") or []:
            ref_id = str(hit.get("ref_id") or "").strip()
            if ref_id and ref_id in amend_ref_ids:
                continue
            content = str(hit.get("content") or "").strip()
            if content:
                lines.append(content)
        rendered = "\n\n".join(lines) if lines else "未命中匹配的生效知识条目。"
        max_tokens = min(max(1, int(payload.get("max_tokens") or KB_SEARCH_MAX_TOKENS_CAP)), KB_SEARCH_MAX_TOKENS_CAP)
        if _estimate_tokens(rendered) > max_tokens:
            rendered, _ = _truncate_to_token_budget(rendered, max_tokens)
        return rendered

    if tool_name == "kb_inspect_doc":
        if payload.get("fast_path") and payload.get("inline_content"):
            return str(payload["inline_content"])
        return json.dumps(
            {
                "doc_uid": payload.get("doc_uid"),
                "title": payload.get("title"),
                "total_tokens": payload.get("total_tokens"),
                "fast_path": payload.get("fast_path"),
                "outline_count": len(payload.get("outline") or []),
                "tables_count": len(payload.get("tables") or []),
            },
            ensure_ascii=False,
        )

    if tool_name == "kb_read":
        sections: list[str] = []
        amends = payload.get("amends_notices") or []
        if amends:
            sections.append("[AMENDS NOTICE]\n" + "\n".join(f"- {a.get('doc_title')}: {a.get('excerpt')}" for a in amends))
        preamble_text = str((payload.get("parent_preamble") or {}).get("preamble_text") or "").strip()
        if preamble_text:
            sections.append(f"[PARENT PREAMBLE]\n{preamble_text}")
        body = str(payload.get("content") or "").strip()
        if body:
            sections.append(body)
        return "\n\n".join(sections) if sections else "当前范围无可读取正文。"

    if tool_name == "kb_list_kbs":
        items = payload.get("knowledge_bases") or []
        if not items:
            return "当前连接下暂无已授权知识库。"
        lines = [f"共 {len(items)} 个已授权知识库（默认库：{payload.get('default_kb_id')}）："]
        for item in items:
            mark = " [默认]" if item.get("is_default") else ""
            base_line = (
                f"- {item.get('kb_id')}（{item.get('name')}）{mark}：{item.get('doc_count', 0)} 文档 / "
                f"{item.get('chunk_count', 0)} 切片 / {item.get('table_count', 0)} 表格"
            )
            dim_preview = _format_taxonomy_summary_brief(item.get("taxonomy_summary"))
            lines.append(f"{base_line}；标签维度：{dim_preview}" if dim_preview else base_line)
        rendered = "\n".join(lines)
        if _estimate_tokens(rendered) > _KB_LIST_KBS_MAX_TOKENS_BUDGET:
            rendered, _ = _truncate_to_token_budget(rendered, _KB_LIST_KBS_MAX_TOKENS_BUDGET)
        return rendered

    if tool_name == "kb_verify_process":
        verdict = str(payload.get("verdict") or "VERIFIED")
        proc = str(payload.get("process_code") or "")
        next_stage = payload.get("next_stage")
        approvals = payload.get("required_approval_roles") or []
        missing = payload.get("missing_slots") or []
        detail_parts = [f"确定性流程校验裁决：{verdict}（流程：{proc}"]
        if approvals:
            detail_parts.append(f"，需 {', '.join(str(r) for r in approvals)} 审批")
        if next_stage:
            detail_parts.append(f"，目标阶段 {next_stage}")
        if missing:
            detail_parts.append(f"，缺失槽位 {', '.join(str(s) for s in missing)}")
        detail_parts.append(f"，audit_id={payload.get('audit_id')}）。")
        return "".join(detail_parts)

    return json.dumps(payload, ensure_ascii=False)


def _format_taxonomy_summary_brief(summary: Any) -> str:
    """将单个知识库的 taxonomy_summary 压缩为简短可读的维度标签预览串。"""
    if not isinstance(summary, dict):
        return ""
    raw_dims = summary.get("dimensions")
    parts: list[str] = []
    if isinstance(raw_dims, list):
        for dim_entry in raw_dims[:4]:
            if not isinstance(dim_entry, dict):
                continue
            dim_name = str(dim_entry.get("dimension") or dim_entry.get("name") or "").strip()
            if not dim_name:
                continue
            raw_vals = dim_entry.get("top_values") or dim_entry.get("values") or []
            val_strs: list[str] = []
            if isinstance(raw_vals, list):
                for val_entry in raw_vals[:3]:
                    if isinstance(val_entry, dict):
                        v_name = str(val_entry.get("value") or val_entry.get("canonical_name") or val_entry.get("name") or "").strip()
                        v_cnt = val_entry.get("doc_count", val_entry.get("count"))
                        if v_name:
                            val_strs.append(f"{v_name}({v_cnt})" if isinstance(v_cnt, int) else v_name)
                    elif isinstance(val_entry, str) and val_entry.strip():
                        val_strs.append(val_entry.strip())
            if val_strs:
                parts.append(f"{dim_name}[{', '.join(val_strs)}]")
    elif isinstance(raw_dims, dict):
        for dim_name, dim_vals in list(raw_dims.items())[:4]:
            val_strs = []
            if isinstance(dim_vals, list):
                for val_entry in dim_vals[:3]:
                    if isinstance(val_entry, dict):
                        v_name = str(val_entry.get("value") or val_entry.get("canonical_name") or "").strip()
                        v_cnt = val_entry.get("doc_count", val_entry.get("count"))
                        if v_name:
                            val_strs.append(f"{v_name}({v_cnt})" if isinstance(v_cnt, int) else v_name)
                    elif isinstance(val_entry, str) and val_entry.strip():
                        val_strs.append(val_entry.strip())
            if val_strs:
                parts.append(f"{dim_name}[{', '.join(val_strs)}]")
    return "; ".join(parts)


def _trim_single_taxonomy_summary(
    summary: dict[str, Any],
    *,
    max_dimensions: int,
    max_values_per_dim: int,
) -> dict[str, Any]:
    """按有界维度数与每维 Top-N 上限裁剪 taxonomy_summary 并准确累计溢出计数。"""
    trimmed = dict(summary)
    raw_dims = summary.get("dimensions")
    if isinstance(raw_dims, list):
        kept_dims: list[dict[str, Any]] = []
        extra_dim_overflow = max(0, len(raw_dims) - max_dimensions)
        for dim_entry in raw_dims[:max_dimensions]:
            if not isinstance(dim_entry, dict):
                continue
            entry_copy = dict(dim_entry)
            for val_key in ("values", "top_values"):
                raw_vals = entry_copy.get(val_key)
                if isinstance(raw_vals, list) and len(raw_vals) > max_values_per_dim:
                    dropped = len(raw_vals) - max_values_per_dim
                    entry_copy[val_key] = raw_vals[:max_values_per_dim]
                    prev_overflow = int(entry_copy.get("overflow_value_count") or 0)
                    entry_copy["overflow_value_count"] = prev_overflow + dropped
                    trimmed["truncated"] = True
            kept_dims.append(entry_copy)
        trimmed["dimensions"] = kept_dims
        if extra_dim_overflow > 0:
            trimmed["overflow_dimension_count"] = int(trimmed.get("overflow_dimension_count") or 0) + extra_dim_overflow
            trimmed["truncated"] = True
    elif isinstance(raw_dims, dict):
        items_list = list(raw_dims.items())
        extra_dim_overflow = max(0, len(items_list) - max_dimensions)
        new_dims: dict[str, Any] = {}
        for dim_name, dim_vals in items_list[:max_dimensions]:
            if isinstance(dim_vals, list) and len(dim_vals) > max_values_per_dim:
                new_dims[dim_name] = dim_vals[:max_values_per_dim]
                trimmed["truncated"] = True
            else:
                new_dims[dim_name] = dim_vals
        trimmed["dimensions"] = new_dims
        if extra_dim_overflow > 0:
            trimmed["overflow_dimension_count"] = int(trimmed.get("overflow_dimension_count") or 0) + extra_dim_overflow
            trimmed["truncated"] = True
    return trimmed


def _enforce_list_kbs_budget(items: list[dict[str, Any]]) -> None:
    """在多库或超高基数词表下对 kb_list_kbs 载荷实施渐进式 Token/字符防爆裁剪。"""

    def _within_budget() -> bool:
        encoded = json.dumps(items, ensure_ascii=False, separators=(",", ":"))
        return len(encoded) <= _KB_LIST_KBS_MAX_CHARS_BUDGET and _estimate_tokens(encoded) <= _KB_LIST_KBS_MAX_TOKENS_BUDGET

    if _within_budget():
        return
    for max_dims, max_vals in ((8, 5), (5, 3), (3, 2), (2, 1), (1, 1), (0, 0)):
        for item in items:
            summary = item.get("taxonomy_summary")
            if isinstance(summary, dict):
                item["taxonomy_summary"] = _trim_single_taxonomy_summary(
                    summary,
                    max_dimensions=max_dims,
                    max_values_per_dim=max_vals,
                )
        if _within_budget():
            return


async def execute_mcp_list_kbs(
    db: AsyncSession,
    *,
    tenant_id: str,
    default_kb_id: str,
    authorized_kb_ids: frozenset[str],
    args: McpListKbsArgs,
) -> dict[str, Any]:
    """执行 MCP ``kb_list_kbs`` 工具：列出当前连接授权范围内的知识库列表、摘要统计与有界馆藏标签地图。"""
    rows = await list_knowledge_bases(
        db,
        tenant_id=tenant_id,
        authorized_kb_ids=authorized_kb_ids,
    )
    kw = (args.keyword or "").strip().lower()
    filtered_rows: list[dict[str, Any]] = []
    for row in rows:
        kid = str(row.get("kb_id") or "")
        name = str(row.get("name") or kid)
        template_name = str(row.get("template_name") or "")
        if kw and kw not in kid.lower() and kw not in name.lower() and kw not in template_name.lower():
            continue
        filtered_rows.append(row)

    per_dim_limit = 5 if len(filtered_rows) > 8 else 8
    max_dims = 6 if len(filtered_rows) > 8 else 10

    raw_bind = db.bind
    session_factory: async_sessionmaker[AsyncSession] | None = (
        async_sessionmaker(raw_bind, expire_on_commit=False, class_=AsyncSession) if len(filtered_rows) > 1 and isinstance(raw_bind, AsyncEngine) else None
    )

    if session_factory is not None:
        if db.in_transaction():
            await db.rollback()
        sem = asyncio.Semaphore(_MCP_MULTI_KB_CONCURRENCY)

        async def _build_summary_one(target_kid: str) -> dict[str, Any]:
            async with sem, session_factory() as task_session:
                try:
                    return await build_kb_taxonomy_summary(
                        task_session,
                        tenant_id=tenant_id,
                        kb_id=target_kid,
                        top_values_per_dim=per_dim_limit,
                        max_dimensions=max_dims,
                    )
                finally:
                    if task_session.in_transaction():
                        await task_session.rollback()

        summaries = await asyncio.gather(*(_build_summary_one(str(row.get("kb_id") or "")) for row in filtered_rows))
    else:
        summaries = [
            await build_kb_taxonomy_summary(
                db,
                tenant_id=tenant_id,
                kb_id=str(row.get("kb_id") or ""),
                top_values_per_dim=per_dim_limit,
                max_dimensions=max_dims,
            )
            for row in filtered_rows
        ]

    items: list[dict[str, Any]] = []
    for row, taxonomy_summary in zip(filtered_rows, summaries, strict=True):
        kid = str(row.get("kb_id") or "")
        name = str(row.get("name") or kid)
        template_name = str(row.get("template_name") or "")
        items.append(
            {
                "kb_id": kid,
                "name": name,
                "template_name": template_name,
                "doc_count": int(row.get("doc_count") or 0),
                "chunk_count": int(row.get("chunk_count") or 0),
                "table_count": int(row.get("table_count") or 0),
                "active_release_code": str(row.get("active_release_code") or ""),
                "status": str(row.get("status") or "normal"),
                "is_default": kid == default_kb_id,
                "taxonomy_summary": taxonomy_summary,
            },
        )
    _enforce_list_kbs_budget(items)
    scope_mode = "all_authorized" if ("*" in authorized_kb_ids or len(authorized_kb_ids) > 1) else "single_kb"
    return {
        "default_kb_id": default_kb_id,
        "scope_mode": scope_mode,
        "total": len(items),
        "knowledge_bases": items,
    }


async def execute_mcp_verify_process(
    db: AsyncSession,
    *,
    tenant_id: str,
    default_kb_id: str,
    authorized_kb_ids: frozenset[str],
    args: McpVerifyProcessArgs,
) -> dict[str, Any]:
    """执行 MCP 第 6 工具 ``kb_verify_process``：纯 Python 确定性流程与本体规则校验。"""
    return await verify_process(
        db,
        tenant_id=tenant_id,
        kb_id=default_kb_id,
        process_code=args.process_code,
        current_stage=args.current_stage,
        proposed_action=args.proposed_action,
        actor_role=args.actor_role,
        facts=args.facts,
        kb_ids=args.kb_ids,
        authorized_kb_ids=authorized_kb_ids,
    )


async def execute_mcp_tool_call(
    db: AsyncSession,
    *,
    tool_name: str,
    arguments: dict[str, Any],
    tenant_id: str,
    kb_id: str,
    authorized_kb_ids: frozenset[str],
    allow_historical: bool,
    principal_id: str | None = None,
    storage_client: RustFSClient | None = None,
    vector_store: HybridVectorStore | None = None,
    model_gateway: ModelGatewayClient | None = None,
    settings: BaseConfig | None = None,
) -> dict[str, Any]:
    """按工具名称校验入参并分发执行防爆 MCP 核心工具。"""
    if tool_name == "kb_list_kbs":
        parsed_list = McpListKbsArgs.model_validate(arguments)
        return await execute_mcp_list_kbs(
            db,
            tenant_id=tenant_id,
            default_kb_id=kb_id,
            authorized_kb_ids=authorized_kb_ids,
            args=parsed_list,
        )
    if tool_name == "kb_search":
        parsed_search = McpSearchArgs.model_validate(arguments)
        return await execute_mcp_search(
            db,
            tenant_id=tenant_id,
            default_kb_id=kb_id,
            authorized_kb_ids=authorized_kb_ids,
            allow_historical=allow_historical,
            args=parsed_search,
            storage_client=storage_client,
            vector_store=vector_store,
            model_gateway=model_gateway,
            settings=settings,
        )
    if tool_name == "kb_inspect_doc":
        parsed_inspect = McpInspectDocArgs.model_validate(arguments)
        return await execute_mcp_inspect_doc(
            db,
            tenant_id=tenant_id,
            default_kb_id=kb_id,
            authorized_kb_ids=authorized_kb_ids,
            allow_historical=allow_historical,
            args=parsed_inspect,
            storage_client=storage_client,
            settings=settings,
        )
    if tool_name == "kb_read":
        parsed_read = McpReadArgs.model_validate(arguments)
        return await execute_mcp_read(
            db,
            tenant_id=tenant_id,
            default_kb_id=kb_id,
            authorized_kb_ids=authorized_kb_ids,
            allow_historical=allow_historical,
            args=parsed_read,
            principal_id=principal_id,
            storage_client=storage_client,
            settings=settings,
        )
    if tool_name == "kb_query_table":
        parsed_table = McpQueryTableArgs.model_validate(arguments)
        return await execute_mcp_query_table(
            db,
            tenant_id=tenant_id,
            default_kb_id=kb_id,
            authorized_kb_ids=authorized_kb_ids,
            args=parsed_table,
            storage_client=storage_client,
            settings=settings,
        )
    if tool_name == "kb_verify_process":
        parsed_verify = McpVerifyProcessArgs.model_validate(arguments)
        return await execute_mcp_verify_process(
            db,
            tenant_id=tenant_id,
            default_kb_id=kb_id,
            authorized_kb_ids=authorized_kb_ids,
            args=parsed_verify,
        )
    raise McpMethodNotFoundError(f"未知 MCP 工具: {tool_name}")


async def handle_mcp_http_request(
    db: AsyncSession,
    *,
    scope: Mapping[str, Any],
    raw_body: bytes,
    tenant_id: str,
    kb_id: str,
    authorized_kb_ids: frozenset[str],
    allow_historical: bool,
    principal_id: str | None = None,
    storage_client: RustFSClient | None = None,
    vector_store: HybridVectorStore | None = None,
    model_gateway: ModelGatewayClient | None = None,
    settings: BaseConfig | None = None,
) -> McpHttpResponse:
    """基于官方 MCP Python SDK 无状态 Streamable HTTP 传输层处理单次 HTTP JSON-RPC 请求。"""

    async def _tool_executor(name: str, arguments: dict[str, Any]) -> Any:
        try:
            structured = await execute_mcp_tool_call(
                db,
                tool_name=name,
                arguments=arguments,
                tenant_id=tenant_id,
                kb_id=kb_id,
                authorized_kb_ids=authorized_kb_ids,
                allow_historical=allow_historical,
                principal_id=principal_id,
                storage_client=storage_client,
                vector_store=vector_store,
                model_gateway=model_gateway,
                settings=settings,
            )
        except McpMethodNotFoundError as exc:
            raise build_mcp_protocol_error(
                JSONRPC_METHOD_NOT_FOUND,
                exc.message,
            ) from exc
        except ValidationError as exc:
            raise build_mcp_protocol_error(
                JSONRPC_INVALID_PARAMS,
                f"工具 {name} 入参校验失败",
                data=exc.errors(),
            ) from exc
        except McpInvalidParamsError as exc:
            raise build_mcp_protocol_error(
                JSONRPC_INVALID_PARAMS,
                exc.message,
                data={
                    "error_code": exc.error_code,
                    **({"detail": exc.data} if exc.data is not None else {}),
                },
            ) from exc
        except CustomException as exc:
            return build_mcp_call_tool_result(
                text=str(exc.detail),
                structured_content={
                    "error": str(exc.detail),
                    "status_code": int(exc.status_code),
                    "custom_code": int(exc.custom_code),
                },
                is_error=True,
            )

        return build_mcp_call_tool_result(
            text=_render_tool_text(name, structured),
            structured_content=structured,
            is_error=False,
        )

    return await handle_mcp_stateless_http_request(
        scope=scope,
        raw_body=raw_body,
        tools=_FROZEN_MCP_TOOLS,
        tools_json=_FROZEN_MCP_TOOLS_JSON,
        tool_executor=_tool_executor,
        server_name=MCP_SERVER_NAME,
        server_version=MCP_SERVER_VERSION,
    )


__all__ = [
    "McpHttpResponse",
    "McpInvalidParamsError",
    "McpMethodNotFoundError",
    "decode_and_verify_read_cursor",
    "encode_read_cursor",
    "execute_mcp_inspect_doc",
    "execute_mcp_list_kbs",
    "execute_mcp_query_table",
    "execute_mcp_read",
    "execute_mcp_search",
    "execute_mcp_tool_call",
    "handle_mcp_http_request",
    "resolve_mcp_request_kb_scope",
]
