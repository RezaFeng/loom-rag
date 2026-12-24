# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:25:00
# @Author  : yangyuexiong
# @File    : pipeline.py
"""算子目录、流水线编译校验、发布版本切换与标签池接口契约。"""

from datetime import date
from typing import Any

from pydantic import BaseModel, Field


class OperatorSpecOut(BaseModel):
    """已注册算子元数据响应契约。"""

    op_id: str = Field(
        ...,
        min_length=1,
        max_length=128,
        description="带语义版本号的算子唯一标识",
        examples=["recall.bm25@1.0.0"],
    )
    kind: str = Field(
        ...,
        min_length=1,
        max_length=32,
        description="算子所属流水线类别（ingest/retrieve）",
        examples=["retrieve"],
    )
    input_types: list[str] = Field(
        default_factory=list,
        description="算子接受的上游端口类型列表",
        examples=[["QueryPlan"]],
    )
    output_type: str = Field(
        ...,
        min_length=1,
        max_length=64,
        description="算子输出端口类型名称",
        examples=["RecallHits"],
    )
    description: str = Field(
        ...,
        min_length=1,
        max_length=512,
        description="算子功能中文描述",
        examples=["基于 BM25 倒排索引执行词法召回"],
    )
    is_write_op: bool = Field(
        default=False,
        description="是否为写副作用算子（在线检索流禁止声明）",
        examples=[False],
    )
    default_params: dict[str, Any] = Field(
        default_factory=dict,
        description="算子默认运行参数字典",
        examples=[
            {
                "top_k": 20,
            },
        ],
    )
    allowed_params: list[str] | None = Field(
        default=None,
        description="算子允许在 with 中声明的参数白名单（为空表示不限制）",
        examples=[["top_k"]],
    )
    param_schema: dict[str, dict[str, Any]] = Field(
        default_factory=dict,
        description="算子参数静态校验规则映射（支持 type/min/max/enum）",
        examples=[
            {
                "top_k": {
                    "type": "int",
                    "min": 1,
                    "max": 200,
                },
            },
        ],
    )
    failure_semantics: str = Field(
        default="fail_fast",
        min_length=1,
        max_length=64,
        description="算子异常失败语义策略（如 fail_fast、degrade_or_fail）",
        examples=["fail_fast"],
    )
    required_capabilities: list[str] = Field(
        default_factory=list,
        description="算子运行依赖的外部能力标识列表（如 vision）",
        examples=[[]],
    )
    resource_budget: dict[str, Any] = Field(
        default_factory=dict,
        description="算子超时、并发与输入规模资源预算声明",
        examples=[
            {
                "default_timeout_ms": None,
                "max_timeout_ms": 30000,
                "max_concurrency": 1,
                "max_input_bytes": None,
                "max_pages": None,
                "max_window_pages": None,
                "max_window_pixels": None,
            },
        ],
    )


class PipelineValidateIn(BaseModel):
    """单条流水线 YAML 或 JSON 定义静态校验请求契约。"""

    definition: dict[str, Any] | str = Field(
        ...,
        description="待校验流水线的 YAML 字符串或 JSON 定义字典",
        examples=[
            {
                "kind": "retrieve",
                "name": "enterprise-hybrid",
                "version": "1.0.0",
                "nodes": [],
            },
        ],
    )


class PipelineValidateOut(BaseModel):
    """流水线静态编译校验结果响应契约。"""

    valid: bool = Field(
        default=True,
        description="流水线是否通过静态编译与拓扑校验",
        examples=[True],
    )
    kind: str = Field(
        ...,
        min_length=1,
        max_length=32,
        description="流水线类型（ingest/retrieve）",
        examples=["retrieve"],
    )
    name: str = Field(
        ...,
        min_length=1,
        max_length=128,
        description="流水线名称",
        examples=["enterprise-hybrid"],
    )
    version: int | str = Field(
        ...,
        description="流水线版本号",
        examples=[1],
    )
    compiled_digest: str = Field(
        ...,
        min_length=1,
        max_length=128,
        description="确定性编译产物 SHA-256 摘要",
        examples=["a1b2c3d4e5f6"],
    )
    node_count: int = Field(
        ...,
        ge=1,
        le=256,
        description="流水线包含的算子节点总数",
        examples=[7],
    )
    layers: list[list[str]] = Field(
        default_factory=list,
        description="按 Kahn 拓扑分层后的并行执行层级节点 ID 列表",
        examples=[[["plan"], ["bm25", "dense", "anchor"]]],
    )


class ReleasePublishIn(BaseModel):
    """知识库不可变发布与 CAS 绑定切换请求契约。"""

    release_code: str = Field(
        ...,
        min_length=1,
        max_length=128,
        description="知识库内唯一的不可变发布版本编码",
        examples=["enterprise-standard@2"],
    )
    definition: dict[str, Any] = Field(
        ...,
        description="包含 ingest_routes 与 retrieve_profiles 的完整发布定义",
        examples=[
            {
                "ingest_routes": {},
                "retrieve_profiles": {},
            },
        ],
    )
    expected_revision: int | None = Field(
        default=None,
        ge=0,
        le=1_000_000_000,
        description="CAS 乐观锁期望绑定版本号（不传则自动适配当前版本）",
        examples=[1],
    )
    creator: str | None = Field(
        default=None,
        min_length=1,
        max_length=128,
        description="发布创建人标识",
        examples=["admin"],
    )


class ReleasePublishOut(BaseModel):
    """知识库发布与绑定切换成功响应契约。"""

    tenant_id: str = Field(
        ...,
        min_length=1,
        max_length=64,
        description="租户标识",
        examples=["default-tenant"],
    )
    kb_id: str = Field(
        ...,
        min_length=1,
        max_length=64,
        description="知识库标识",
        examples=["default-kb"],
    )
    release_code: str = Field(
        ...,
        min_length=1,
        max_length=128,
        description="本次新登记的发布编码",
        examples=["enterprise-standard@2"],
    )
    release_version: int = Field(
        ...,
        ge=1,
        description="知识库内递增的发布序号",
        examples=[2],
    )
    compiled_digest: str = Field(
        ...,
        min_length=1,
        max_length=128,
        description="发布定义编译产物 SHA-256 摘要",
        examples=["e3b0c44298fc1c14"],
    )
    active_release_code: str = Field(
        ...,
        min_length=1,
        max_length=128,
        description="切换后当前生效发布编码",
        examples=["enterprise-standard@2"],
    )
    active_generation: int = Field(
        ...,
        ge=1,
        description="当前生效索引代际号",
        examples=[1],
    )
    revision: int = Field(
        ...,
        ge=1,
        description="切换后的绑定乐观锁修订号",
        examples=[2],
    )
    previous_release_code: str | None = Field(
        default=None,
        max_length=128,
        description="切换前生效的上一发布编码",
        examples=["default-enterprise@1"],
    )


class CanonicalTagOut(BaseModel):
    """标准标签池单条标签响应契约。"""

    id: int = Field(
        ...,
        ge=1,
        description="标签主键 ID",
        examples=[1],
    )
    dimension: str = Field(
        ...,
        min_length=1,
        max_length=32,
        description="标签所属维度",
        examples=["org_domain"],
    )
    canonical_name: str = Field(
        ...,
        min_length=1,
        max_length=128,
        description="标准标签规范名",
        examples=["信息安全"],
    )
    aliases: list[str] = Field(
        default_factory=list,
        description="同义别名列表",
        examples=[["信安"]],
    )
    doc_freq: int = Field(
        ...,
        ge=0,
        description="文档出现频次",
        examples=[5],
    )
    merged_into_id: int | None = Field(
        default=None,
        ge=1,
        description="归并目标标签主键 ID",
        examples=[None],
    )


class PendingTombstoneOut(BaseModel):
    """待决废止与修订墓碑记录响应契约。"""

    id: int = Field(
        ...,
        ge=1,
        description="墓碑记录主键 ID",
        examples=[1],
    )
    target_std_key: str = Field(
        ...,
        min_length=1,
        max_length=128,
        description="被废止或修订的目标标准归一化键",
        examples=["ISO/IEC_27001"],
    )
    target_max_year: int | None = Field(
        default=None,
        ge=1900,
        le=2999,
        description="隔代缺环拦截高水位年份",
        examples=[2025],
    )
    declared_by_doc_uid: str = Field(
        ...,
        min_length=1,
        max_length=36,
        description="声明废止或修订的新文档唯一标识",
        examples=["0194b1a0-0000-7000-8000-000000000001"],
    )
    rel_type: str = Field(
        ...,
        min_length=1,
        max_length=24,
        description="血缘关系类型（SUPERSEDES/AMENDS）",
        examples=["SUPERSEDES"],
    )
    effective_date: date | None = Field(
        default=None,
        description="废止或修订生效日期",
        examples=["2025-05-01"],
    )


class TagPoolOut(BaseModel):
    """标准标签池与待决废止墓碑综合响应契约。"""

    tenant_id: str = Field(
        ...,
        min_length=1,
        max_length=64,
        description="租户标识",
        examples=["default-tenant"],
    )
    kb_id: str = Field(
        ...,
        min_length=1,
        max_length=64,
        description="知识库标识",
        examples=["default-kb"],
    )
    tags: list[CanonicalTagOut] = Field(
        default_factory=list,
        description="当前知识库标准标签列表",
        examples=[[]],
    )
    tombstones: list[PendingTombstoneOut] = Field(
        default_factory=list,
        description="当前知识库待决废止与修订墓碑列表",
        examples=[[]],
    )
