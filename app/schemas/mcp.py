# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 18:35:00
# @Author  : yangyuexiong
# @File    : mcp.py
"""无状态 MCP（Streamable HTTP）JSON-RPC 2.0 协议与五项正交防爆工具契约。"""

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

MCP_SERVER_NAME = "loom-rag-mcp"
MCP_SERVER_VERSION = "1.0.0"

JSONRPC_METHOD_NOT_FOUND = -32601
JSONRPC_INVALID_PARAMS = -32602

KB_SEARCH_MAX_TOKENS_CAP = 3500
KB_SEARCH_DEFAULT_TOP_K = 8
KB_SEARCH_MAX_TOP_K = 10
KB_INSPECT_FAST_PATH_MAX_TOKENS = 2000
KB_READ_DEFAULT_MAX_TOKENS = 4000
KB_READ_MAX_TOKENS_CAP = 6000
KB_QUERY_TABLE_MAX_LIMIT = 50


class JsonRpcRequest(BaseModel):
    """JSON-RPC 2.0 标准请求与通知信封契约。"""

    model_config = ConfigDict(extra="forbid")

    jsonrpc: Literal["2.0"] = Field(
        ...,
        description="JSON-RPC 协议版本，固定为 2.0",
    )
    method: str = Field(
        ...,
        min_length=1,
        max_length=128,
        description="目标 JSON-RPC 方法名",
    )
    params: dict[str, Any] | None = Field(
        default=None,
        description="可选命名参数对象",
    )
    id: str | int | None = Field(
        default=None,
        description="请求关联标识（通知消息省略此字段）",
    )

    @field_validator("id", mode="before")
    @classmethod
    def _reject_boolean_id(cls, value: Any) -> Any:
        """拒绝布尔值作为 JSON-RPC 请求标识。"""
        if isinstance(value, bool):
            raise ValueError("JSON-RPC id 不能为布尔类型")
        return value


class McpToolCallParams(BaseModel):
    """MCP ``tools/call`` 方法参数契约。"""

    model_config = ConfigDict(extra="forbid")

    name: str = Field(..., min_length=1, max_length=64, description="目标工具名称")
    arguments: dict[str, Any] = Field(default_factory=dict, description="工具入参字典")


class McpListKbsArgs(BaseModel):
    """``kb_list_kbs`` 工具入参契约。"""

    model_config = ConfigDict(extra="forbid")

    keyword: str | None = Field(
        default=None,
        max_length=128,
        description="可选知识库名称或标识过滤关键词",
    )


class McpSearchArgs(BaseModel):
    """``kb_search`` 工具入参契约（服务端强制硬卡 ``max_tokens <= 3500`` 与 ``top_k <= 10``）。"""

    model_config = ConfigDict(extra="forbid")

    query: str = Field(..., min_length=1, max_length=2000, description="用户检索问句")
    kb_ids: list[str] | None = Field(default=None, max_length=16, description="可选目标知识库标识列表（须在授权集合内）")
    filters: dict[str, Any] | None = Field(
        default=None,
        description=(
            "可选结构化过滤条件（tags/tag_filters 支持同维度多值 OR、跨维度 AND 布尔分面过滤，传入不存在标签严格返回 0 命中；另支持 doc_year/std_code）"
        ),
    )
    tag_filters: list[str] = Field(
        default_factory=list,
        max_length=32,
        description=(
            "同维度多值 OR、跨维度 AND 布尔分面过滤（如 ['doc_type:安全规范', 'doc_type:技术标准', 'org_domain:工程部']）；传入不存在标签严格返回 0 命中"
        ),
    )
    top_k: int = Field(default=KB_SEARCH_DEFAULT_TOP_K, ge=1, description="期望返回条数（服务端硬上限 10）")
    max_tokens: int = Field(default=KB_SEARCH_MAX_TOKENS_CAP, ge=1, description="期望 Token 预算（服务端硬上限 3500）")
    include_abolished: bool = Field(default=False, description="是否包含历史已废止文档（须持有历史授权）")
    profile: str = Field(default="default", min_length=1, max_length=64, description="检索流水线 Profile 名称")


class McpInspectDocArgs(BaseModel):
    """``kb_inspect_doc`` 工具入参契约（支持 ``doc_uid`` 与 ``doc_id`` 别名）。"""

    model_config = ConfigDict(extra="forbid")

    doc_uid: str = Field(..., min_length=1, max_length=64, description="目标文档唯一标识")
    kb_id: str | None = Field(default=None, min_length=1, max_length=64, description="可选知识库标识（默认取当前请求范围）")
    part: int = Field(default=1, ge=1, description="长目录树分片页码（从 1 开始）")
    include_abolished: bool = Field(default=False, description="是否允许查看历史已废止文档（须持有历史授权）")

    @model_validator(mode="before")
    @classmethod
    def _normalize_doc_uid_alias(cls, data: Any) -> Any:
        """兼容外部智能体传入 ``doc_id`` 作为 ``doc_uid`` 别名。"""
        if isinstance(data, dict) and "doc_id" in data:
            normalized = dict(data)
            alias_val = normalized.pop("doc_id")
            if not normalized.get("doc_uid"):
                normalized["doc_uid"] = alias_val
            return normalized
        return data


class McpReadArgs(BaseModel):
    """``kb_read`` 工具入参契约（服务端强制硬卡 ``max_tokens <= 6000``）。"""

    model_config = ConfigDict(extra="forbid")

    doc_uid: str | None = Field(default=None, min_length=1, max_length=64, description="目标文档唯一标识（传 cursor 时可省略）")
    kb_id: str | None = Field(default=None, min_length=1, max_length=64, description="可选知识库标识（默认取当前请求范围）")
    node_id: str | None = Field(default=None, min_length=1, max_length=64, description="可选目标条款/章节 DOM 节点标识")
    page_range: list[int] | str | dict[str, int] | None = Field(
        default=None,
        description="可选页码区间（支持 [start, end]、'start-end'、单页数字串或 {'start': 1, 'end': 3}）",
    )
    cursor: str | None = Field(default=None, min_length=1, max_length=2048, description="无状态 HMAC-SHA256 签名续读游标")
    max_tokens: int | None = Field(default=None, ge=1, description="单页 Token 预算（默认 4000，服务端硬上限 6000）")
    include_abolished: bool = Field(default=False, description="是否允许精读历史已废止文档（须持有历史授权）")

    @model_validator(mode="before")
    @classmethod
    def _normalize_doc_uid_alias(cls, data: Any) -> Any:
        """兼容外部智能体传入 ``doc_id`` 作为 ``doc_uid`` 别名。"""
        if isinstance(data, dict) and "doc_id" in data:
            normalized = dict(data)
            alias_val = normalized.pop("doc_id")
            if not normalized.get("doc_uid"):
                normalized["doc_uid"] = alias_val
            return normalized
        return data

    @model_validator(mode="after")
    def _require_doc_uid_or_cursor(self) -> "McpReadArgs":
        """确保至少提供 ``doc_uid`` 或 ``cursor`` 之一。"""
        if not self.doc_uid and not self.cursor:
            raise ValueError("kb_read 至少需要提供 doc_uid（或 doc_id）或 cursor 参数")
        return self


class McpQueryTableArgs(BaseModel):
    """``kb_query_table`` 工具入参契约（服务端强制硬卡 ``limit <= 50``）。"""

    model_config = ConfigDict(extra="forbid")

    table_uid: str = Field(..., min_length=1, max_length=64, description="目标结构化表格唯一标识")
    kb_id: str | None = Field(default=None, min_length=1, max_length=64, description="可选知识库标识（默认取当前请求范围）")
    filters: list[dict[str, Any]] = Field(default_factory=list, max_length=32, description="结构化列过滤条件列表")
    group_by: list[str] = Field(default_factory=list, max_length=16, description="分组聚合列名列表")
    aggregations: list[dict[str, Any]] = Field(default_factory=list, max_length=16, description="聚合计算表达式列表")
    order_by: list[dict[str, Any] | str] | dict[str, Any] | str | None = Field(default=None, description="排序规则定义")
    select: list[str] | None = Field(default=None, max_length=64, description="可选返回列名投影列表")
    auto_correct_columns: bool = Field(default=True, description="是否启用模糊列名自动纠偏")
    join: dict[str, Any] | None = Field(default=None, description="可选跨表连接声明（由本体关联边校验合法连接键）")
    expected_units: dict[str, str] | None = Field(default=None, description="可选列计量单位口径校验声明")
    limit: int = Field(default=KB_QUERY_TABLE_MAX_LIMIT, ge=1, description="最大返回行数（服务端硬上限 50）")

    @model_validator(mode="before")
    @classmethod
    def _normalize_table_uid_alias(cls, data: Any) -> Any:
        """兼容外部智能体传入 ``table_id`` 作为 ``table_uid`` 别名。"""
        if isinstance(data, dict) and "table_id" in data:
            normalized = dict(data)
            alias_val = normalized.pop("table_id")
            if not normalized.get("table_uid"):
                normalized["table_uid"] = alias_val
            return normalized
        return data


class McpVerifyProcessArgs(BaseModel):
    """``kb_verify_process`` 第 6 项确定性流程与本体规则校验工具入参契约。"""

    model_config = ConfigDict(extra="forbid")

    kb_ids: list[str] | None = Field(default=None, max_length=16, description="可选目标知识库标识列表（须在授权集合内）")
    process_code: str = Field(..., min_length=1, max_length=128, description="业务流程编码（来自 kb_search 契约卡）")
    current_stage: str | None = Field(default=None, max_length=128, description="当前流程阶段")
    proposed_action: str = Field(..., min_length=1, max_length=128, description="拟执行动作标识")
    actor_role: str | None = Field(default=None, max_length=128, description="执行人角色")
    facts: dict[str, Any] = Field(default_factory=dict, description="业务事实槽位字典")


def get_mcp_tool_descriptors() -> list[dict[str, Any]]:
    """返回六项正交防爆 MCP 工具的完整 JSON Schema 描述符列表（严禁 kb_list_docs）。"""
    return [
        {
            "name": "kb_search",
            "description": (
                "Hybrid knowledge-base search with facet distribution, [ref:cN] citations, "
                "and automatic pinned AMENDS notices. Hard-capped at <= 3500 tokens and <= 10 hits."
            ),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "query": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": 2000,
                        "description": "Search query text.",
                    },
                    "kb_ids": {
                        "type": "array",
                        "items": {"type": "string"},
                        "maxItems": 16,
                        "description": "Optional list of authorized knowledge base IDs to search.",
                    },
                    "filters": {
                        "type": "object",
                        "description": (
                            "Optional filter object supporting tags/tag_filters (同维度多值 OR、跨维度 AND 布尔分面过滤，"
                            "如 ['doc_type:安全规范', 'doc_type:技术标准', 'org_domain:工程部']；传入不存在标签严格返回 0 命中), "
                            "doc_year, and std_code."
                        ),
                        "properties": {
                            "tags": {
                                "type": "array",
                                "items": {"type": "string"},
                                "description": (
                                    "同维度多值 OR、跨维度 AND 布尔分面过滤"
                                    "（如 ['doc_type:安全规范', 'doc_type:技术标准', 'org_domain:工程部']）；"
                                    "传入不存在标签严格返回 0 命中"
                                ),
                            },
                            "tag_filters": {
                                "type": "array",
                                "items": {"type": "string"},
                                "description": (
                                    "同维度多值 OR、跨维度 AND 布尔分面过滤"
                                    "（如 ['doc_type:安全规范', 'doc_type:技术标准', 'org_domain:工程部']）；"
                                    "传入不存在标签严格返回 0 命中"
                                ),
                            },
                            "doc_year": {"type": "integer"},
                            "year": {"type": "integer"},
                            "std_code": {"type": "string"},
                        },
                    },
                    "tag_filters": {
                        "type": "array",
                        "items": {"type": "string"},
                        "maxItems": 32,
                        "description": (
                            "同维度多值 OR、跨维度 AND 布尔分面过滤"
                            "（如 ['doc_type:安全规范', 'doc_type:技术标准', 'org_domain:工程部']）；"
                            "传入不存在标签严格返回 0 命中"
                        ),
                    },
                    "top_k": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": KB_SEARCH_MAX_TOP_K,
                        "default": KB_SEARCH_DEFAULT_TOP_K,
                        "description": "Maximum number of hits to return (hard-capped at 10).",
                    },
                    "max_tokens": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": KB_SEARCH_MAX_TOKENS_CAP,
                        "default": KB_SEARCH_MAX_TOKENS_CAP,
                        "description": "Maximum token budget for returned context (hard-capped at 3500).",
                    },
                    "include_abolished": {
                        "type": "boolean",
                        "default": False,
                        "description": "Include abolished historical documents (requires historical authorization).",
                    },
                    "profile": {
                        "type": "string",
                        "default": "default",
                        "description": "Retrieval pipeline profile name.",
                    },
                },
                "required": ["query"],
                "additionalProperties": False,
            },
        },
        {
            "name": "kb_inspect_doc",
            "description": (
                "Inspect an active document's metadata, hierarchical outline, and structured table summaries. "
                "Automatically returns inline_content with fast_path=true when total_tokens <= 2000."
            ),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "doc_uid": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": 64,
                        "description": "Target document UID (alias: doc_id).",
                    },
                    "doc_id": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": 64,
                        "description": "Alias for doc_uid.",
                    },
                    "kb_id": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": 64,
                        "description": "Optional authorized knowledge base ID.",
                    },
                    "part": {
                        "type": "integer",
                        "minimum": 1,
                        "default": 1,
                        "description": "Outline slice page number for long documents.",
                    },
                    "include_abolished": {
                        "type": "boolean",
                        "default": False,
                        "description": "Allow inspecting an abolished document (requires historical authorization).",
                    },
                },
                "anyOf": [
                    {"required": ["doc_uid"]},
                    {"required": ["doc_id"]},
                ],
                "additionalProperties": False,
            },
        },
        {
            "name": "kb_read",
            "description": (
                "Read document clauses, DOM nodes, or page ranges with parent_preamble, pinned AMENDS co-recall, "
                "outgoing refs_out, stateless HMAC-SHA256 next_cursor pagination, and STOP_IF_SUFFICIENT stop hints. "
                "Hard-capped at <= 6000 tokens per call."
            ),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "doc_uid": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": 64,
                        "description": "Target document UID (alias: doc_id).",
                    },
                    "doc_id": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": 64,
                        "description": "Alias for doc_uid.",
                    },
                    "kb_id": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": 64,
                        "description": "Optional authorized knowledge base ID.",
                    },
                    "node_id": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": 64,
                        "description": "Optional DOM node ID to read its subtree.",
                    },
                    "page_range": {
                        "description": "Optional inclusive page range ([start, end], 'start-end', or {start, end}).",
                        "oneOf": [
                            {
                                "type": "array",
                                "items": {"type": "integer", "minimum": 1},
                                "minItems": 1,
                                "maxItems": 2,
                            },
                            {"type": "string"},
                            {
                                "type": "object",
                                "properties": {
                                    "start": {"type": "integer", "minimum": 1},
                                    "end": {"type": "integer", "minimum": 1},
                                },
                                "required": ["start", "end"],
                            },
                        ],
                    },
                    "cursor": {
                        "type": "string",
                        "description": "Stateless HMAC-SHA256 signed continuation cursor from a previous kb_read call.",
                    },
                    "max_tokens": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": KB_READ_MAX_TOKENS_CAP,
                        "default": KB_READ_DEFAULT_MAX_TOKENS,
                        "description": "Maximum token budget per read call (default 4000, hard-capped at 6000).",
                    },
                    "include_abolished": {
                        "type": "boolean",
                        "default": False,
                        "description": "Allow reading an abolished document (requires historical authorization).",
                    },
                },
                "anyOf": [
                    {"required": ["doc_uid"]},
                    {"required": ["doc_id"]},
                    {"required": ["cursor"]},
                ],
                "additionalProperties": False,
            },
        },
        {
            "name": "kb_query_table",
            "description": (
                "Query structured tables with filter, group_by, aggregation, and sort operations in a read-only sandbox. "
                "Hard-capped at <= 50 rows with full-match summary_stats."
            ),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "table_uid": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": 64,
                        "description": "Target structured table UID (alias: table_id).",
                    },
                    "table_id": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": 64,
                        "description": "Alias for table_uid.",
                    },
                    "kb_id": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": 64,
                        "description": "Optional authorized knowledge base ID.",
                    },
                    "filters": {
                        "type": "array",
                        "items": {"type": "object"},
                        "maxItems": 32,
                        "description": "Optional list of column filter predicates.",
                    },
                    "group_by": {
                        "type": "array",
                        "items": {"type": "string"},
                        "maxItems": 16,
                        "description": "Optional columns to group by.",
                    },
                    "aggregations": {
                        "type": "array",
                        "items": {"type": "object"},
                        "maxItems": 16,
                        "description": "Optional aggregation specifications (e.g. count/min/max/avg/sum).",
                    },
                    "order_by": {
                        "description": "Optional sort order specification.",
                        "oneOf": [
                            {"type": "array", "items": {"type": "object"}},
                            {"type": "object"},
                            {"type": "string"},
                        ],
                    },
                    "select": {
                        "type": "array",
                        "items": {"type": "string"},
                        "maxItems": 64,
                        "description": "Optional column projection list.",
                    },
                    "auto_correct_columns": {
                        "type": "boolean",
                        "default": True,
                        "description": "Enable fuzzy column name auto-correction.",
                    },
                    "join": {
                        "type": "object",
                        "description": "Optional cross-table join specification validated against active ontology links.",
                    },
                    "expected_units": {
                        "type": "object",
                        "description": "Optional column unit assertions validated against active ontology concepts.",
                    },
                    "limit": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": KB_QUERY_TABLE_MAX_LIMIT,
                        "default": KB_QUERY_TABLE_MAX_LIMIT,
                        "description": "Maximum rows to return (hard-capped at 50).",
                    },
                },
                "anyOf": [
                    {"required": ["table_uid"]},
                    {"required": ["table_id"]},
                ],
                "additionalProperties": False,
            },
        },
        {
            "name": "kb_list_kbs",
            "description": (
                "List authorized knowledge bases available to this MCP connection, including kb_id, name, "
                "document/chunk/table counts, active_release_code, is_default, and bounded taxonomy_summary "
                "(configured tag dimensions and top active-document facet counts). "
                "Use this before routing to select target kb_id / kb_ids and boolean tag_filters "
                "for kb_search, kb_inspect_doc, kb_read, or kb_query_table."
            ),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "keyword": {
                        "type": "string",
                        "maxLength": 128,
                        "description": "Optional keyword to filter knowledge bases by kb_id or name.",
                    },
                },
                "additionalProperties": False,
            },
        },
        {
            "name": "kb_verify_process",
            "description": (
                "Deterministic pure-Python executable ontology process and rule verification (zero LLM calls). "
                "Evaluates current_stage, proposed_action, actor_role, and facts against ENFORCED/ADVISORY rules "
                "and returns VERIFIED/BLOCKED/NEEDS_INPUT/REQUIRES_APPROVAL with explain trace, citations, and audit_id."
            ),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "kb_ids": {
                        "type": "array",
                        "items": {"type": "string"},
                        "maxItems": 16,
                        "description": "Optional authorized knowledge base IDs to verify against.",
                    },
                    "process_code": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": 128,
                        "description": "Process code discovered from kb_search matched_processes contract card.",
                    },
                    "current_stage": {
                        "type": "string",
                        "maxLength": 128,
                        "description": "Current workflow stage.",
                    },
                    "proposed_action": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": 128,
                        "description": "Proposed business action to verify.",
                    },
                    "actor_role": {
                        "type": "string",
                        "maxLength": 128,
                        "description": "Role of the acting user or agent.",
                    },
                    "facts": {
                        "type": "object",
                        "description": "Structured business facts dictionary for deterministic AST evaluation.",
                    },
                },
                "required": ["process_code", "proposed_action"],
                "additionalProperties": False,
            },
        },
    ]


__all__ = [
    "JSONRPC_INVALID_PARAMS",
    "JSONRPC_METHOD_NOT_FOUND",
    "KB_INSPECT_FAST_PATH_MAX_TOKENS",
    "KB_QUERY_TABLE_MAX_LIMIT",
    "KB_READ_DEFAULT_MAX_TOKENS",
    "KB_READ_MAX_TOKENS_CAP",
    "KB_SEARCH_DEFAULT_TOP_K",
    "KB_SEARCH_MAX_TOKENS_CAP",
    "KB_SEARCH_MAX_TOP_K",
    "MCP_SERVER_NAME",
    "MCP_SERVER_VERSION",
    "JsonRpcRequest",
    "McpInspectDocArgs",
    "McpListKbsArgs",
    "McpQueryTableArgs",
    "McpReadArgs",
    "McpSearchArgs",
    "McpToolCallParams",
    "McpVerifyProcessArgs",
    "get_mcp_tool_descriptors",
]
