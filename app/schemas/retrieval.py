# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:25:00
# @Author  : yangyuexiong
# @File    : retrieval.py
"""标准混合检索接口契约。"""

from typing import Any

from pydantic import BaseModel, ConfigDict, Field


class RetrieveIn(BaseModel):
    """标准混合检索请求契约。"""

    query: str = Field(
        ...,
        min_length=1,
        max_length=2000,
        description="用户检索问句",
        examples=["ISO/IEC 27001-2022 信息安全访问控制要求"],
    )
    profile: str = Field(
        default="default",
        min_length=1,
        max_length=64,
        description="检索流水线 Profile 名称",
        examples=["default"],
    )
    top_k: int = Field(
        default=8,
        ge=1,
        le=50,
        description="期望返回的证据条目上限",
        examples=[8],
    )
    include_abolished: bool = Field(
        default=False,
        description="是否包含历史已废止文档（需配合 X-Allow-Historical: true 授权）",
        examples=[False],
    )
    tag_filters: list[str] = Field(
        default_factory=list,
        max_length=32,
        description=(
            "同维度多值 OR、跨维度 AND 布尔分面过滤（如 ['doc_type:安全规范', 'doc_type:技术标准', 'org_domain:工程部']）；传入不存在标签严格返回 0 命中"
        ),
        examples=[["doc_type:安全规范", "doc_type:技术标准", "org_domain:工程部"]],
    )
    query_facts: dict[str, Any] | None = Field(
        default=None,
        description="可选查询事实槽位键值对（供本体适用性算子按开放世界语义判定条款）",
        examples=[None],
    )
    timeout_ms: int | None = Field(
        default=None,
        ge=1,
        description="可选调用方请求截止时间预算（毫秒），可收紧但不可突破服务端 RETRIEVE_REQUEST_BUDGET_MS 上限",
        examples=[None],
    )
    debug_trace: bool = Field(
        default=False,
        description="是否返回逐算子耗时与融合明细的白盒诊断瀑布流",
        examples=[False],
    )


class RetrieveOut(BaseModel):
    """标准混合检索响应契约。"""

    model_config = ConfigDict(populate_by_name=True)

    query: str = Field(
        ...,
        min_length=1,
        max_length=2000,
        description="原始检索问句",
        examples=["ISO/IEC 27001-2022 信息安全访问控制要求"],
    )
    profile: str = Field(
        ...,
        min_length=1,
        max_length=64,
        description="实际执行的检索 Profile 名称",
        examples=["default"],
    )
    release_code: str = Field(
        ...,
        min_length=1,
        max_length=128,
        description="当前生效的知识库发布编码",
        examples=["default-enterprise@1"],
    )
    intent: str = Field(
        ...,
        min_length=1,
        max_length=64,
        description="零 LLM 四路意图路由结果",
        examples=["StandardHybrid"],
    )
    evidences: list[dict[str, Any]] = Field(
        default_factory=list,
        description="携带 [ref:cN] 短锚点的最终检索证据列表",
        examples=[[]],
    )
    facets: dict[str, int] = Field(
        default_factory=dict,
        description="命中文档的标签分面统计计数",
        examples=[
            {
                "org_domain:信息安全": 2,
            },
        ],
    )
    meta: dict[str, Any] = Field(
        default_factory=dict,
        alias="_meta",
        serialization_alias="_meta",
        description="双层 Citation 隔离元数据（含 citations 坐标与版本溯源）",
        examples=[
            {
                "citations": [],
            },
        ],
    )
    trace: dict[str, Any] | None = Field(
        default=None,
        description="白盒诊断算子瀑布流追踪信息（仅 debug_trace=true 时返回）",
        examples=[None],
    )
