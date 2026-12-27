# -*- coding: utf-8 -*-
# @Time    : 2026-12-25 03:20:00
# @Author  : yangyuexiong
# @File    : ontology.py
"""领域本体概念、实体、双时态断言治理、适用性评估与影响分析接口契约模型。"""

from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

ConceptRelationKindLiteral = Literal["is_a", "part_of"]
ConceptInitialStatusLiteral = Literal["CANDIDATE", "APPROVED"]
OntologyReviewStatusLiteral = Literal["CANDIDATE", "APPROVED", "REJECTED", "SUPERSEDED"]
ConceptExpandModeLiteral = Literal["none", "ancestors", "descendants", "both"]
AssertionReviewActionLiteral = Literal[
    "APPROVE",
    "APPROVED",
    "REJECT",
    "REJECTED",
    "approve",
    "approved",
    "reject",
    "rejected",
]


class ConceptCreateIn(BaseModel):
    """创建受控本体概念请求契约。"""

    model_config = ConfigDict(extra="forbid")

    concept_uid: str | None = Field(
        default=None,
        min_length=1,
        max_length=36,
        description="可选自定义概念唯一标识（默认自动生成 UUIDv7）",
    )
    concept_code: str = Field(
        ...,
        min_length=1,
        max_length=128,
        description="知识库内唯一概念编码",
        examples=["industrial_asset"],
    )
    canonical_label: str = Field(
        ...,
        min_length=1,
        max_length=256,
        description="概念规范展示名称",
        examples=["工业设备资产"],
    )
    parent_concept_uid: str | None = Field(
        default=None,
        min_length=1,
        max_length=36,
        description="可选父概念唯一标识",
    )
    relation_kind: ConceptRelationKindLiteral = Field(
        default="is_a",
        description="概念层级关系类型（is_a 或 part_of）",
    )
    attributes_schema_json: dict[str, Any] = Field(
        default_factory=dict,
        description="概念属性类型、枚举与范围校验约束定义",
    )
    review_status: ConceptInitialStatusLiteral = Field(
        default="CANDIDATE",
        description="概念初始审核状态（CANDIDATE 或 APPROVED）",
    )


class ConceptUpdateIn(BaseModel):
    """更新受控本体概念层级或约束请求契约。"""

    model_config = ConfigDict(extra="forbid")

    canonical_label: str | None = Field(default=None, min_length=1, max_length=256, description="更新后的规范名称")
    parent_concept_uid: str | None = Field(default=None, min_length=1, max_length=36, description="更新后的父概念唯一标识")
    clear_parent: bool = Field(default=False, description="是否显式清空父概念关联")
    relation_kind: ConceptRelationKindLiteral | None = Field(default=None, description="更新后的层级关系类型")
    attributes_schema_json: dict[str, Any] | None = Field(default=None, description="更新后的概念属性校验约束")
    review_status: OntologyReviewStatusLiteral | None = Field(default=None, description="更新后的审核状态")


class ConceptOut(BaseModel):
    """受控本体概念响应模型。"""

    concept_uid: str = Field(description="概念全局唯一标识")
    tenant_id: str = Field(description="租户标识")
    kb_id: str = Field(description="知识库标识")
    concept_code: str = Field(description="概念编码")
    canonical_label: str = Field(description="概念规范名称")
    parent_concept_uid: str | None = Field(default=None, description="父概念唯一标识")
    relation_kind: str = Field(description="层级关系类型")
    attributes_schema_json: dict[str, Any] = Field(default_factory=dict, description="概念属性校验约束定义")
    review_status: str = Field(description="概念审核状态")
    ancestor_uids: list[str] = Field(default_factory=list, description="祖先概念标识闭包列表")
    descendant_uids: list[str] = Field(default_factory=list, description="后代概念标识闭包列表")


class ConceptListOut(BaseModel):
    """受控本体概念列表响应模型。"""

    total: int = Field(ge=0, description="匹配概念总数")
    items: list[ConceptOut] = Field(default_factory=list, description="受控概念明细列表")
    expanded_concept_uids: list[str] = Field(default_factory=list, description="层级扩展后的概念标识集合")


class EntityCreateIn(BaseModel):
    """创建资产实体及别名请求契约。"""

    model_config = ConfigDict(extra="forbid")

    concept_uid: str = Field(..., min_length=1, max_length=36, description="所属受控概念唯一标识")
    namespace: str = Field(default="default", min_length=1, max_length=128, description="实体命名空间（如业务域或站点域）")
    external_asset_code: str = Field(..., min_length=1, max_length=128, description="外部系统唯一资产编码")
    entity_name: str = Field(..., min_length=1, max_length=256, description="实体展示名称")
    site_code: str | None = Field(default=None, max_length=64, description="可选站点或位置编码")
    aliases: list[str] = Field(default_factory=list, max_length=64, description="实体别称与简称列表")
    attributes_json: dict[str, Any] = Field(default_factory=dict, description="实体扩展属性键值对")


class EntityOut(BaseModel):
    """资产实体响应模型。"""

    entity_uid: str = Field(description="实体全局唯一标识")
    tenant_id: str = Field(description="租户标识")
    kb_id: str = Field(description="知识库标识")
    concept_uid: str = Field(description="所属受控概念唯一标识")
    namespace: str = Field(description="实体命名空间")
    external_asset_code: str = Field(description="外部资产唯一编码")
    entity_name: str = Field(description="实体展示名称")
    site_code: str | None = Field(default=None, description="所属站点编码")
    aliases: list[str] = Field(default_factory=list, description="实体别称列表")
    attributes_json: dict[str, Any] = Field(default_factory=dict, description="实体属性键值对")


class EntityListOut(BaseModel):
    """资产实体列表响应模型。"""

    total: int = Field(ge=0, description="匹配实体总数")
    items: list[EntityOut] = Field(default_factory=list, description="实体明细列表")


class AssertionCreateIn(BaseModel):
    """创建双时态条件适用性断言请求契约。"""

    model_config = ConfigDict(extra="forbid")

    subject_ref: str | None = Field(
        default=None,
        min_length=1,
        max_length=256,
        description="断言主语条款或对象引用（未传时回退为 subject_entity_uid）",
    )
    subject_entity_uid: str | None = Field(
        default=None,
        min_length=1,
        max_length=36,
        description="可选关联主语实体唯一标识（须属于当前租户与知识库）",
    )
    predicate: str = Field(
        default="APPLIES_TO",
        min_length=1,
        max_length=64,
        description="断言谓词（如 APPLIES_TO、REQUIRES、EXCLUDES）",
    )
    target_concept_uid: str | None = Field(
        default=None,
        min_length=1,
        max_length=36,
        description="目标受控概念唯一标识（未传且提供 subject_entity_uid 时自动继承实体概念）",
    )
    doc_uid: str | None = Field(default=None, max_length=36, description="可选来源文档唯一标识")
    source_doc_uid: str | None = Field(default=None, max_length=36, description="来源文档唯一标识兼容别名")
    doc_version: int | None = Field(default=None, ge=1, description="可选来源文档版本号")
    build_uid: str | None = Field(default=None, max_length=36, description="可选来源构建唯一标识")
    node_id: str | None = Field(default=None, max_length=64, description="可选来源文档条款节点标识")
    all_of: list[dict[str, Any]] = Field(default_factory=list, description="必要适用条件交集列表")
    any_of: list[dict[str, Any]] = Field(default_factory=list, description="可选任一满足条件并集列表")
    except_if: list[dict[str, Any]] = Field(default_factory=list, description="显式例外排除条件列表")
    conclusion: str | None = Field(default=None, max_length=512, description="可选适用性判定结论摘要")
    value_json: Any = Field(default=None, description="可选结构化断言值载荷（将按概念属性约束执行校验）")
    evidence_refs: list[str] = Field(default_factory=list, description="支撑断言的原文证据引用列表")
    review_status: ConceptInitialStatusLiteral = Field(
        default="CANDIDATE",
        description="初始审核状态（默认 CANDIDATE，审核人显式指定时可为 APPROVED）",
    )
    valid_from: datetime | None = Field(default=None, description="业务有效时间起点（左闭）")
    valid_to: datetime | None = Field(default=None, description="业务有效时间终点（右开）")
    system_from: datetime | None = Field(default=None, description="可选系统记录时间起点（默认当前时间）")


class AssertionReviewIn(BaseModel):
    """审核候选断言并触发双时态替代演进请求契约。"""

    model_config = ConfigDict(extra="forbid")

    action: AssertionReviewActionLiteral = Field(
        ...,
        description="审核动作（APPROVE/APPROVED 或 REJECT/REJECTED）",
    )
    valid_from: datetime | None = Field(default=None, description="可选覆盖业务有效时间起点（左闭）")
    valid_to: datetime | None = Field(default=None, description="可选覆盖业务有效时间终点（右开）")
    reviewed_at: datetime | None = Field(default=None, description="可选显式审核时间戳（默认当前上海时间）")


class AssertionOut(BaseModel):
    """双时态断言响应模型。"""

    assertion_uid: str = Field(description="断言全局唯一标识")
    tenant_id: str = Field(description="租户标识")
    kb_id: str = Field(description="知识库标识")
    doc_uid: str = Field(description="来源文档唯一标识")
    doc_version: int = Field(ge=0, description="来源文档版本号")
    build_uid: str = Field(description="来源构建唯一标识")
    node_id: str | None = Field(default=None, description="来源文档条款节点标识")
    subject_ref: str = Field(description="断言主语条款或对象引用")
    subject_entity_uid: str | None = Field(default=None, description="关联主语实体唯一标识")
    predicate: str = Field(description="断言谓词")
    target_concept_uid: str = Field(description="目标受控概念唯一标识")
    all_of: list[dict[str, Any]] = Field(default_factory=list, description="必要适用条件列表")
    any_of: list[dict[str, Any]] = Field(default_factory=list, description="任一满足条件列表")
    except_if: list[dict[str, Any]] = Field(default_factory=list, description="例外排除条件列表")
    conclusion: str | None = Field(default=None, description="适用性判定结论")
    value_json: Any = Field(default=None, description="结构化断言值载荷")
    evidence_refs: list[str] = Field(default_factory=list, description="支撑证据引用列表")
    review_status: str = Field(description="断言审核状态")
    valid_from: str | None = Field(default=None, description="业务有效时间起点（左闭）")
    valid_to: str | None = Field(default=None, description="业务有效时间终点（右开）")
    system_from: str = Field(description="系统记录时间起点（左闭）")
    system_to: str | None = Field(default=None, description="系统记录时间终点（右开）")


class AssertionListOut(BaseModel):
    """双时态断言列表响应模型。"""

    total: int = Field(ge=0, description="匹配断言总数")
    items: list[AssertionOut] = Field(default_factory=list, description="断言明细列表")


class AssertionReviewOut(BaseModel):
    """断言审核结果与替代历史响应模型。"""

    assertion: AssertionOut = Field(description="审核后的断言记录")
    superseded_assertion_uids: list[str] = Field(
        default_factory=list,
        description="本次审批原子闭合并标记为 SUPERSEDED 的旧版断言标识列表",
    )


class ApplicabilityRuleIn(BaseModel):
    """单条显式条款适用性规则请求契约。"""

    model_config = ConfigDict(extra="forbid")

    clause_id: str = Field(..., min_length=1, max_length=256, description="条款或规则唯一标识")
    all_of: list[dict[str, Any]] = Field(default_factory=list, description="必要条件交集列表")
    any_of: list[dict[str, Any]] = Field(default_factory=list, description="任一满足条件并集列表")
    except_if: list[dict[str, Any]] = Field(default_factory=list, description="显式例外排除条件列表")
    conclusion: str | None = Field(default=None, max_length=512, description="规则命中时的适用结论")


class ApplicabilityEvaluateIn(BaseModel):
    """开放世界多条款适用性评估请求契约。"""

    model_config = ConfigDict(extra="forbid")

    facts: dict[str, Any] = Field(default_factory=dict, description="已知事实槽位键值对")
    rules: list[ApplicabilityRuleIn] | None = Field(
        default=None,
        description="可选显式规则列表；为空时自动加载当前知识库生效 APPROVED 断言规则",
    )
    doc_uid: str | None = Field(default=None, max_length=36, description="可选按来源文档唯一标识过滤生效断言")
    target_concept_uid: str | None = Field(default=None, max_length=36, description="可选按目标概念过滤生效断言")
    valid_at: datetime | None = Field(default=None, description="可选业务有效时间点过滤")
    system_at: datetime | None = Field(default=None, description="可选系统记录时间点过滤")


class ApplicabilityOutcomeOut(BaseModel):
    """单条条款适用性判定明细响应模型。"""

    clause_id: str = Field(description="条款或规则标识")
    status: str = Field(description="判定结果（applicable/excluded/mismatched/pending_confirmation/conflict）")
    matched_conditions: list[dict[str, Any]] = Field(default_factory=list, description="已满足条件列表")
    failed_conditions: list[dict[str, Any]] = Field(default_factory=list, description="明确不满足条件列表")
    missing_slots: list[str] = Field(default_factory=list, description="开放世界下待补充确认的缺失事实槽位")
    excluded_by: list[dict[str, Any]] = Field(default_factory=list, description="命中的例外排除条件列表")
    conclusion: str | None = Field(default=None, description="条款判定结论")


class ApplicabilityEvaluateOut(BaseModel):
    """多条款隔离适用性评估综合响应模型。"""

    overall_status: str = Field(description="整体综合判定状态")
    outcomes: list[ApplicabilityOutcomeOut] = Field(default_factory=list, description="逐条款独立评估结果列表")
    applicable_clause_ids: list[str] = Field(default_factory=list, description="判定适用的条款标识列表")
    excluded_clause_ids: list[str] = Field(default_factory=list, description="命中例外排除的条款标识列表")
    mismatched_clause_ids: list[str] = Field(default_factory=list, description="必要条件不匹配的条款标识列表")
    pending_clause_ids: list[str] = Field(default_factory=list, description="缺少必要或例外信息待确认的条款标识列表")
    conflict_clause_ids: list[str] = Field(default_factory=list, description="存在适用结论冲突的条款标识列表")
    missing_slots: list[str] = Field(default_factory=list, description="聚合去重后的缺失事实槽位列表")
    conflicts: list[dict[str, Any]] = Field(default_factory=list, description="适用条款间的结论冲突详情列表")
    evaluated_rule_count: int = Field(ge=0, description="本次参与评估的规则总数")


class ImpactedDocumentOut(BaseModel):
    """文档本体影响范围中的下游受影响文档条目。"""

    doc_uid: str = Field(description="下游文档唯一标识")
    title: str = Field(description="下游文档标题")
    lifecycle_status: str = Field(description="下游文档生命周期状态")
    impact_reasons: list[str] = Field(default_factory=list, description="受影响路径原因分类列表")
    shared_concept_uids: list[str] = Field(default_factory=list, description="共享或处于同一层级闭包的受控概念标识")
    shared_entity_uids: list[str] = Field(default_factory=list, description="共享关联的实体标识列表")
    reference_types: list[str] = Field(default_factory=list, description="显式跨文档引用或修订边类型列表")


class DocumentImpactOut(BaseModel):
    """文档本体影响范围分析响应模型。"""

    doc_uid: str = Field(description="目标分析文档唯一标识")
    doc_title: str = Field(description="目标分析文档标题")
    lifecycle_status: str = Field(description="目标文档生命周期状态")
    direct_concept_uids: list[str] = Field(default_factory=list, description="文档直接绑定的受控概念标识列表")
    closure_concept_uids: list[str] = Field(default_factory=list, description="经层级闭包扩展后的受控概念标识列表")
    concepts: list[ConceptOut] = Field(default_factory=list, description="涉及的受控概念明细列表")
    entities: list[EntityOut] = Field(default_factory=list, description="关联或归属上述概念闭包的资产实体列表")
    assertions: dict[str, list[AssertionOut]] = Field(
        default_factory=dict,
        description="按审核状态分组的文档来源断言（approved/candidate/superseded/rejected）",
    )
    downstream_documents: list[ImpactedDocumentOut] = Field(
        default_factory=list,
        description="共享受控概念、实体或显式引用关系的下游受影响文档列表",
    )
    summary: dict[str, int] = Field(default_factory=dict, description="各类受影响对象计数摘要")


class OntologyExtractIn(BaseModel):
    """从知识库生效文档自动抽取候选本体规则请求契约。"""

    max_rules: int = Field(default=20, ge=1, le=100, description="单次最大抽取候选规则条数")


class OntologyExtractOut(BaseModel):
    """从知识库生效文档自动抽取候选本体规则响应契约。"""

    scanned_chunks: int = 0
    created_concepts: int = 0
    created_assertions: int = 0
    items: list[dict[str, Any]] = Field(default_factory=list)


class OntologyModuleUpsertIn(BaseModel):
    """创建或更新可执行本体业务模块请求契约。"""

    model_config = ConfigDict(extra="forbid")

    module_code: str = Field(..., min_length=1, max_length=128, description="模块编码")
    name: str = Field(..., min_length=1, max_length=256, description="模块展示名称")
    description: str | None = Field(default=None, max_length=1000, description="模块说明")
    inherited_kb_ids: list[str] = Field(default_factory=list, max_length=16, description="显式只读继承的基础知识库标识列表")
    review_status: Literal["ADVISORY", "ENFORCED"] = Field(default="ADVISORY", description="模块生效档位")


class OntologyLinkUpsertIn(BaseModel):
    """创建或更新本体强类型关联边与合法表连接键请求契约。"""

    model_config = ConfigDict(extra="forbid")

    module_code: str = Field(default="default", min_length=1, max_length=128)
    source_type: str = Field(..., min_length=1, max_length=128)
    relation: str = Field(..., min_length=1, max_length=64)
    target_type: str = Field(..., min_length=1, max_length=128)
    cardinality: str = Field(default="many_to_one", min_length=1, max_length=32)
    join_keys: list[str] = Field(default_factory=list, max_length=16)
    source_doc_uid: str | None = Field(default=None, max_length=36)
    review_status: Literal["ADVISORY", "ENFORCED"] = Field(default="ADVISORY")


class OntologyProcessUpsertIn(BaseModel):
    """创建或更新可执行业务流程定义请求契约。"""

    model_config = ConfigDict(extra="forbid")

    module_code: str = Field(default="default", min_length=1, max_length=128)
    process_code: str = Field(..., min_length=1, max_length=128)
    name: str = Field(..., min_length=1, max_length=256)
    stages: list[dict[str, Any]] = Field(default_factory=list)
    transitions: list[dict[str, Any]] = Field(default_factory=list)
    actor_roles: list[str] = Field(default_factory=list)
    required_slots: list[str] = Field(default_factory=list)
    sub_process_refs: list[str] = Field(default_factory=list)
    source_doc_uid: str | None = Field(default=None, max_length=36)
    source_doc_version: int | None = Field(default=None, ge=1)
    source_clause_fingerprint: str | None = Field(default=None, max_length=64)
    evidence_refs: list[str] = Field(default_factory=list)
    review_status: Literal["CANDIDATE", "ADVISORY", "ENFORCED"] = Field(default="ADVISORY")
    admin_confirmed: bool = Field(default=False)


class ExecutableRuleCreateIn(BaseModel):
    """创建可执行 AST 本体规则请求契约。"""

    model_config = ConfigDict(extra="forbid")

    module_code: str = Field(default="default", min_length=1, max_length=128)
    process_code: str | None = Field(default=None, max_length=128)
    rule_code: str | None = Field(default=None, max_length=128)
    doc_uid: str = Field(..., min_length=1, max_length=36)
    doc_version: int = Field(default=1, ge=1)
    build_uid: str = Field(default="manual", min_length=1, max_length=36)
    node_id: str | None = Field(default=None, max_length=64)
    subject_ref: str = Field(..., min_length=1, max_length=256)
    predicate: str = Field(default="REQUIRES", min_length=1, max_length=64)
    target_concept_uid: str = Field(..., min_length=1, max_length=36)
    expression: str | None = Field(default=None, max_length=2000)
    action_scope: str | None = Field(default=None, max_length=128)
    stage_scope: str | None = Field(default=None, max_length=128)
    required_approval_roles: list[str] = Field(default_factory=list)
    all_of: list[dict[str, Any]] = Field(default_factory=list)
    except_if: list[dict[str, Any]] = Field(default_factory=list)
    evidence_refs: list[str] = Field(default_factory=list)
    precedence: int = Field(default=0)
    overrides_rule_uid: str | None = Field(default=None, max_length=36)
    verdict_on_violation: Literal["BLOCKED", "REQUIRES_APPROVAL"] = Field(default="BLOCKED")
    source_clause_fingerprint: str | None = Field(default=None, max_length=64)
    source_clause_text: str | None = Field(default=None, max_length=4000)
    review_status: Literal["CANDIDATE", "ADVISORY", "ENFORCED"] = Field(default="ADVISORY")
    admin_confirmed: bool = Field(default=False)


class OntologyVerifyIn(BaseModel):
    """确定性业务流程与本体规则校验请求契约（与 MCP kb_verify_process 对齐）。"""

    model_config = ConfigDict(extra="forbid")

    kb_ids: list[str] | None = Field(default=None, max_length=16)
    process_code: str = Field(..., min_length=1, max_length=128)
    current_stage: str | None = Field(default=None, max_length=128)
    proposed_action: str = Field(..., min_length=1, max_length=128)
    actor_role: str | None = Field(default=None, max_length=128)
    facts: dict[str, Any] = Field(default_factory=dict)


class OntologyBootstrapIn(BaseModel):
    """触发文档 P2 ADVISORY 本体冷启动请求契约。"""

    model_config = ConfigDict(extra="forbid")

    doc_uid: str = Field(..., min_length=1, max_length=36)
    doc_version: int | None = Field(default=None, ge=1)
    build_uid: str | None = Field(default=None, max_length=36)


class AuditDisputeIn(BaseModel):
    """上报确定性校验审计异议单请求契约（严禁直接改写线上本体）。"""

    model_config = ConfigDict(extra="forbid")

    reason: str = Field(..., min_length=1, max_length=2000)
    expected_verdict: Literal["VERIFIED", "BLOCKED", "NEEDS_INPUT", "REQUIRES_APPROVAL"] | None = Field(default=None)
    suggested_patch: list[dict[str, Any]] = Field(default_factory=list)


class AuditPatchPreviewIn(BaseModel):
    """审计补丁沙箱预览与 Golden 回归检验请求契约。"""

    model_config = ConfigDict(extra="forbid")

    patch_ops: list[dict[str, Any]] = Field(default_factory=list)
    expected_verdict: Literal["VERIFIED", "BLOCKED", "NEEDS_INPUT", "REQUIRES_APPROVAL"] | None = Field(default=None)
    expected_missing_slots: list[str] = Field(default_factory=list)


class AuditPatchPublishIn(BaseModel):
    """审计补丁 100% Golden 回归全绿后原子发布请求契约。"""

    model_config = ConfigDict(extra="forbid")

    patch_ops: list[dict[str, Any]] = Field(default_factory=list)
    expected_verdict: Literal["VERIFIED", "BLOCKED", "NEEDS_INPUT", "REQUIRES_APPROVAL"] | None = Field(default=None)
    expected_missing_slots: list[str] = Field(default_factory=list)
    admin_confirmed: bool = Field(default=True)
    actor_id: str = Field(default="admin", min_length=1, max_length=128)


class GoldenCaseCreateIn(BaseModel):
    """手动登记 Golden 回归测试用例请求契约。"""

    model_config = ConfigDict(extra="forbid")

    module_code: str = Field(default="default", min_length=1, max_length=128)
    process_code: str = Field(..., min_length=1, max_length=128)
    proposed_action: str = Field(default="approve", min_length=1, max_length=128)
    current_stage: str | None = Field(default=None, max_length=128)
    actor_role: str | None = Field(default=None, max_length=128)
    input_facts: dict[str, Any] = Field(default_factory=dict)
    expected_verdict: Literal["VERIFIED", "BLOCKED", "NEEDS_INPUT", "REQUIRES_APPROVAL"] = Field(...)
    expected_missing_slots: list[str] = Field(default_factory=list)
    expected_rule_uids: list[str] = Field(default_factory=list)


__all__ = [
    "ApplicabilityEvaluateIn",
    "ApplicabilityEvaluateOut",
    "ApplicabilityOutcomeOut",
    "ApplicabilityRuleIn",
    "AssertionCreateIn",
    "AssertionListOut",
    "AssertionOut",
    "AssertionReviewActionLiteral",
    "AssertionReviewIn",
    "AssertionReviewOut",
    "AuditDisputeIn",
    "AuditPatchPreviewIn",
    "AuditPatchPublishIn",
    "ConceptCreateIn",
    "ConceptExpandModeLiteral",
    "ConceptInitialStatusLiteral",
    "ConceptListOut",
    "ConceptOut",
    "ConceptRelationKindLiteral",
    "ConceptUpdateIn",
    "DocumentImpactOut",
    "EntityCreateIn",
    "EntityListOut",
    "EntityOut",
    "ExecutableRuleCreateIn",
    "GoldenCaseCreateIn",
    "ImpactedDocumentOut",
    "OntologyBootstrapIn",
    "OntologyExtractIn",
    "OntologyExtractOut",
    "OntologyLinkUpsertIn",
    "OntologyModuleUpsertIn",
    "OntologyProcessUpsertIn",
    "OntologyReviewStatusLiteral",
    "OntologyVerifyIn",
]
