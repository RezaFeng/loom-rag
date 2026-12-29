# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:25:00
# @Author  : yangyuexiong
# @File    : pipeline.py
"""算子目录、流水线编译校验、发布版本切换与标签池接口契约。"""

from datetime import date
from typing import Any, Literal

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

    activate: bool = Field(default=True, description="跨代迁移先设为 false 登记候选方案，再启动回填")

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
    summary: str | None = Field(
        default=None,
        max_length=512,
        description="可选发布变更摘要说明",
        examples=["优化企业文档混合检索与表格直查规则"],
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


class ReleasePreviewIn(BaseModel):
    """知识库候选发布定义隔离预演（Dry-Run）请求契约。"""

    kb_id: str | None = Field(
        default=None,
        min_length=1,
        max_length=64,
        description="可选目标知识库标识（默认使用当前请求租户作用域 kb_id）",
        examples=["default-kb"],
    )
    release_code: str | None = Field(
        default=None,
        min_length=1,
        max_length=128,
        description="可选候选发布编码（仅用于预览输出，不会落库）",
        examples=["enterprise-standard@2"],
    )
    definition: dict[str, Any] = Field(
        ...,
        description="包含 ingest_routes、retrieve_profiles 及可选 policies 的候选发布定义",
        examples=[
            {
                "ingest_routes": {},
                "retrieve_profiles": {},
            },
        ],
    )


class CompiledGraphPreviewOut(BaseModel):
    """单条入库路由或检索 Profile 的编译预演摘要契约。"""

    key: str = Field(
        ...,
        min_length=1,
        max_length=256,
        description="图唯一键（格式为 ingest:<mime> 或 retrieve:<profile>）",
        examples=["retrieve:default"],
    )
    kind: str = Field(
        ...,
        min_length=1,
        max_length=32,
        description="流水线类型（ingest/retrieve）",
        examples=["retrieve"],
    )
    route_or_profile: str = Field(
        ...,
        min_length=1,
        max_length=192,
        description="路由 MIME 类型或检索 Profile 名称",
        examples=["default"],
    )
    name: str = Field(
        ...,
        min_length=1,
        max_length=128,
        description="编译后流水线名称",
        examples=["enterprise-hybrid"],
    )
    version: int = Field(
        ...,
        ge=1,
        description="编译后流水线版本号",
        examples=[1],
    )
    compiled_digest: str = Field(
        ...,
        min_length=1,
        max_length=128,
        description="单图确定性编译 SHA-256 摘要",
        examples=["a1b2c3d4e5f6"],
    )
    node_count: int = Field(
        ...,
        ge=1,
        description="图内算子节点总数",
        examples=[12],
    )
    layer_count: int = Field(
        ...,
        ge=1,
        description="拓扑分层并发执行层数",
        examples=[9],
    )
    layers: list[list[str]] = Field(
        default_factory=list,
        description="Kahn 拓扑分层后的并行节点 ID 列表",
        examples=[[["plan"], ["routed"]]],
    )


class ReleaseDiffOut(BaseModel):
    """候选发布定义与当前生效绑定之间的结构差异契约。"""

    has_active_binding: bool = Field(
        default=False,
        description="目标知识库当前是否已存在生效绑定",
        examples=[True],
    )
    changed: bool = Field(
        default=True,
        description="候选发布与当前生效绑定相比是否存在变更",
        examples=[True],
    )
    active_release_code: str | None = Field(
        default=None,
        max_length=128,
        description="当前生效的发布编码（尚无绑定时为空）",
        examples=["default-enterprise@1"],
    )
    active_compiled_digest: str | None = Field(
        default=None,
        max_length=128,
        description="当前生效发布的编译摘要（尚无绑定时为空）",
        examples=["e3b0c44298fc1c14"],
    )
    added_routes: list[str] = Field(
        default_factory=list,
        description="新增的入库路由键列表",
        examples=[[]],
    )
    removed_routes: list[str] = Field(
        default_factory=list,
        description="移除的入库路由键列表",
        examples=[[]],
    )
    modified_routes: list[str] = Field(
        default_factory=list,
        description="编译摘要发生变化的入库路由键列表",
        examples=[[]],
    )
    unchanged_routes: list[str] = Field(
        default_factory=list,
        description="编译摘要未发生变化的入库路由键列表",
        examples=[[]],
    )
    added_profiles: list[str] = Field(
        default_factory=list,
        description="新增的检索 Profile 列表",
        examples=[[]],
    )
    removed_profiles: list[str] = Field(
        default_factory=list,
        description="移除的检索 Profile 列表",
        examples=[[]],
    )
    modified_profiles: list[str] = Field(
        default_factory=list,
        description="编译摘要发生变化的检索 Profile 列表",
        examples=[[]],
    )
    unchanged_profiles: list[str] = Field(
        default_factory=list,
        description="编译摘要未发生变化的检索 Profile 列表",
        examples=[[]],
    )
    added_policies: list[str] = Field(
        default_factory=list,
        description="新增声明的策略列表",
        examples=[[]],
    )
    removed_policies: list[str] = Field(
        default_factory=list,
        description="移除的策略列表",
        examples=[[]],
    )
    index_contract_changed: bool = Field(
        default=False,
        description="索引契约（index_contract）是否发生变化",
        examples=[False],
    )


class ReleasePreviewOut(BaseModel):
    """知识库候选发布隔离预演结果响应契约（严格零落库）。"""

    dry_run: bool = Field(
        default=True,
        description="是否处于零落库预演模式",
        examples=[True],
    )
    valid: bool = Field(
        default=True,
        description="全部图与策略是否通过静态编译校验",
        examples=[True],
    )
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
        description="目标知识库标识",
        examples=["default-kb"],
    )
    release_code: str | None = Field(
        default=None,
        max_length=128,
        description="候选发布编码（可选）",
        examples=["enterprise-standard@2"],
    )
    compiled_digest: str = Field(
        ...,
        min_length=1,
        max_length=128,
        description="候选发布整体确定性 SHA-256 摘要",
        examples=["e3b0c44298fc1c14"],
    )
    compiled_digests: dict[str, str] = Field(
        default_factory=dict,
        description="各入库路由与检索 Profile 的独立编译摘要映射",
        examples=[{}],
    )
    ingest_route_count: int = Field(
        ...,
        ge=0,
        description="候选发布包含的入库路由数量",
        examples=[1],
    )
    retrieve_profile_count: int = Field(
        ...,
        ge=0,
        description="候选发布包含的检索 Profile 数量",
        examples=[1],
    )
    graphs: list[CompiledGraphPreviewOut] = Field(
        default_factory=list,
        description="每条编译通过图的节点数与拓扑分层明细",
        examples=[[]],
    )
    policies: list[str] = Field(
        default_factory=list,
        description="候选发布声明并校验通过的策略列表",
        examples=[["current-version@1", "source-required@1"]],
    )
    policy_checks: dict[str, Any] = Field(
        default_factory=dict,
        description="策略一致性校验详情与告警列表",
        examples=[{}],
    )
    diff: ReleaseDiffOut = Field(
        ...,
        description="与当前生效绑定相比的结构差异详情",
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


class KnowledgeBaseCreateIn(BaseModel):
    """创建或初始化知识库工作空间请求契约。"""

    kb_id: str | None = Field(
        default=None,
        min_length=1,
        max_length=64,
        description="可选自定义知识库标识（不传时自动生成）",
    )
    name: str = Field(
        ...,
        min_length=1,
        max_length=128,
        description="知识库显示名称",
    )
    template_name: str = Field(
        default="制度标准解析模板",
        min_length=1,
        max_length=128,
        description="默认解析模板名称",
    )
    embedding_model: str = Field(
        default="sparse_local_v1",
        min_length=1,
        max_length=128,
        description="默认向量模型名称",
    )
    ontology_enabled: bool = Field(
        default=True,
        description="是否启用本体知识规则",
    )


class KnowledgeBaseSummaryOut(BaseModel):
    """知识库工作空间概览响应契约。"""

    kb_id: str
    name: str
    template_name: str
    embedding_model: str
    doc_count: int = 0
    parsing_count: int = 0
    chunk_count: int = 0
    table_count: int = 0
    total_tokens: int = 0
    config_version: str
    active_release_code: str
    active_generation: int = 1
    revision: int = 1
    ontology_enabled: bool = True
    status: str = "normal"
    updated_at: str


class KbReleaseHistoryItemOut(BaseModel):
    """知识库配置发布历史单条记录契约。"""

    release_code: str
    release_version: int
    index_version: str
    compiled_digest: str
    summary: str
    status: str
    published_at: str


class KbReleaseListOut(BaseModel):
    """知识库发布版本历史列表响应契约。"""

    tenant_id: str
    kb_id: str
    active_release_code: str
    active_generation: int
    revision: int
    previous_release_code: str | None = None
    items: list[KbReleaseHistoryItemOut] = Field(default_factory=list)


class KbDirectoriesSaveIn(BaseModel):
    """知识库目录树持久化保存请求契约。"""

    directories: list[dict[str, Any]] = Field(default_factory=list, description="目录树节点列表")


class CanonicalTagUpdateIn(BaseModel):
    """标准标签编辑请求契约。"""

    canonical_name: str | None = Field(default=None, min_length=1, max_length=128)
    dimension: str | None = Field(default=None, min_length=1, max_length=32)
    aliases: list[str] | None = Field(default=None, max_length=64)


class TombstoneCreateIn(BaseModel):
    """人工登记标准替代或局部修订拦截请求契约。"""

    target_std_key: str = Field(..., min_length=1, max_length=128, description="被替代或废止的旧标准文号")
    declared_by_doc_uid: str = Field(..., min_length=1, max_length=36, description="声明替代的新文档唯一标识")
    rel_type: str = Field(default="SUPERSEDES", pattern="^(SUPERSEDES|AMENDS)$")
    effective_date: date | None = Field(default=None)
    abolish_matching_docs: bool = Field(default=True, description="是否同步将库内匹配旧标准文档标记为已废止")


class QosPolicyUpdateIn(BaseModel):
    """运行时 QoS 分时段限流策略更新请求契约。"""

    day_bulk_quota: int | None = Field(default=None, ge=0, le=1024)
    night_bulk_quota: int | None = Field(default=None, ge=0, le=1024)
    pause_bulk: bool | None = Field(default=None)
    expected_revision: int | None = Field(default=None, ge=1)


class ApiCredentialCreateIn(BaseModel):
    """创建接入凭证请求契约。"""

    name: str = Field(..., min_length=1, max_length=128)
    scope: Literal["retrieve_only", "read_write", "operator", "admin"] = Field(default="retrieve_only")
    authorized_kb_ids: list[str] | None = Field(default=None, max_length=128)
    allow_historical: bool = Field(default=False)


class RunRetryIn(BaseModel):
    """受审计重试失败入库任务请求契约。"""

    reason: str = Field(..., min_length=1, max_length=512, description="人工重试的审计理由")
    idempotency_key: str | None = Field(default=None, min_length=1, max_length=128, description="可选幂等键（支持与 Idempotency-Key 头互备）")


class OutboxReplayIn(BaseModel):
    """受审计重放死信发件箱事件请求契约。"""

    reason: str = Field(..., min_length=1, max_length=512, description="死信重放的审计理由")
    idempotency_key: str | None = Field(default=None, min_length=1, max_length=128, description="可选幂等键（支持与 Idempotency-Key 头互备）")


class ReleaseBackfillIn(BaseModel):
    """启动知识库双代际后台回填请求契约。"""

    target_generation: int | None = Field(default=None, ge=1, description="重验当前目标或追平上一代；省略时分配新代际")

    kb_id: str | None = Field(default=None, min_length=1, max_length=64, description="目标知识库标识（默认取请求头 X-KB-ID）")
    target_release_code: str = Field(..., min_length=1, max_length=128, description="待回填的目标不可变发布编码")
    expected_revision: int = Field(..., ge=1, description="CAS 乐观锁期望绑定修订号")


class ReleaseSwitchIn(BaseModel):
    """知识库代际与方案原子 CAS 切换请求契约。"""

    kb_id: str | None = Field(default=None, min_length=1, max_length=64, description="目标知识库标识（默认取请求头 X-KB-ID）")
    target_release_code: str = Field(..., min_length=1, max_length=128, description="目标不可变发布编码")
    target_generation: int = Field(..., ge=1, description="目标索引代际号")
    expected_revision: int = Field(..., ge=1, description="CAS 乐观锁期望绑定修订号")


class ReleaseRollbackIn(BaseModel):
    """知识库代际与方案安全回滚请求契约。"""

    kb_id: str | None = Field(default=None, min_length=1, max_length=64, description="目标知识库标识（默认取请求头 X-KB-ID）")
    target_release_code: str = Field(..., min_length=1, max_length=128, description="回滚目标不可变发布编码")
    target_generation: int = Field(..., ge=1, description="回滚目标索引代际号")
    expected_revision: int = Field(..., ge=1, description="CAS 乐观锁期望绑定修订号")
