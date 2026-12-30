# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:25:00
# @Author  : yangyuexiong
# @File    : retrieval.py
"""标准混合检索与 Dify 外部知识库检索协议接口契约。"""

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


class DifyRetrievalSettingIn(BaseModel):
    """Dify 外部知识库检索参数子契约。"""

    top_k: int = Field(
        default=5,
        ge=1,
        le=50,
        description="期望返回的文档片段数量上限",
        examples=[5],
    )
    score_threshold: float = Field(
        default=0.0,
        ge=0.0,
        le=1.0,
        description="最低相关性分数过滤阈值",
        examples=[0.0],
    )


class DifyRetrievalIn(BaseModel):
    """Dify 外部知识库标准检索请求契约。"""

    knowledge_id: str = Field(
        ...,
        min_length=1,
        max_length=64,
        description="Dify 目标知识库标识（映射到 kb_id）",
        examples=["default-kb"],
    )
    query: str = Field(
        ...,
        min_length=1,
        max_length=2000,
        description="用户检索问句",
        examples=["企业数据安全访问控制与审计要求"],
    )
    retrieval_setting: DifyRetrievalSettingIn = Field(
        default_factory=DifyRetrievalSettingIn,
        description="Dify 检索数量与阈值配置",
        examples=[
            {
                "top_k": 5,
                "score_threshold": 0.0,
            },
        ],
    )
    metadata_condition: dict[str, Any] | None = Field(
        default=None,
        description="可选的 Dify 元数据过滤条件",
        examples=[None],
    )


class DifyRecordOut(BaseModel):
    """Dify 外部知识库单条命中片段契约。"""

    content: str = Field(
        ...,
        min_length=1,
        description="命中的文档片段正文",
        examples=["[ref:c1] 关键业务系统访问权限应每季度复核一次。"],
    )
    score: float = Field(
        ...,
        ge=0.0,
        le=1.0,
        description="归一化后的相关性评分（范围 [0.0, 1.0]）",
        examples=[0.92],
    )
    title: str = Field(
        ...,
        min_length=1,
        max_length=512,
        description="所属文档标题",
        examples=["ISO/IEC 27001-2022 信息安全管理体系要求"],
    )
    metadata: dict[str, Any] = Field(
        default_factory=dict,
        description="片段溯源元数据字典",
        examples=[
            {
                "doc_uid": "0194b1a0-0000-7000-8000-000000000001",
                "page_start": 1,
            },
        ],
    )


class DifyRetrievalOut(BaseModel):
    """Dify 外部知识库标准检索响应契约。"""

    records: list[DifyRecordOut] = Field(
        default_factory=list,
        description="按相关性排序的命中文档片段列表",
        examples=[[]],
    )
