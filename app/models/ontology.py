# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:10:00
# @Author  : yangyuexiong
# @File    : ontology.py
"""领域受控概念、资产实体与模块化可执行本体 ORM 模型定义。"""

from datetime import datetime
from typing import Any

import sqlalchemy as sa
from sqlalchemy import JSON, Boolean, Index, Integer, String, Text, UniqueConstraint
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.core.enums import ConceptRelationType, OntologyReviewStatus
from app.models.base import CustomBaseModel, ShanghaiDateTime, shanghai_now

JSON_VARIANT = JSON().with_variant(JSONB(), "postgresql")


class KbConcept(CustomBaseModel):
    """领域本体受控概念、词库标签与层级模型（吸收原动态标准标签池语义）。"""

    __table_name__ = "concepts"
    __table_args__ = (
        UniqueConstraint("concept_uid", name="uq_kb_concepts_concept_uid"),
        UniqueConstraint("tenant_id", "kb_id", "concept_code", name="uq_kb_concepts_scope_code"),
        Index("idx_kb_concepts_scope_parent", "tenant_id", "kb_id", "parent_concept_uid"),
        Index("idx_kb_concepts_scope_dim_freq", "tenant_id", "kb_id", "dimension", "doc_freq"),
        {
            "comment": "领域本体受控概念与层级表",
        },
    )

    concept_uid: Mapped[str] = mapped_column(String(36), nullable=False, comment="概念全局唯一标识（UUIDv7）")
    tenant_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="租户标识")
    kb_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="知识库标识")
    concept_code: Mapped[str] = mapped_column(String(128), nullable=False, comment="概念编码")
    canonical_label: Mapped[str] = mapped_column(String(256), nullable=False, comment="概念规范名称")
    dimension: Mapped[str | None] = mapped_column(String(32), nullable=True, comment="标签或词库维度")
    aliases_json: Mapped[list[str]] = mapped_column(JSON_VARIANT, nullable=False, default=list, comment="受控同义别名列表")
    doc_freq: Mapped[int] = mapped_column(Integer, nullable=False, default=1, comment="文档出现频次")
    merged_into_concept_uid: Mapped[str | None] = mapped_column(String(36), nullable=True, comment="同义归并目标概念唯一标识")
    module_code: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="所属本体业务模块编码")
    source_doc_uid: Mapped[str | None] = mapped_column(String(36), nullable=True, comment="来源文档唯一标识")
    source_clause_fingerprint: Mapped[str | None] = mapped_column(String(64), nullable=True, comment="来源条款正文指纹")
    parent_concept_uid: Mapped[str | None] = mapped_column(String(36), nullable=True, comment="父概念唯一标识")
    relation_kind: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default=ConceptRelationType.IS_A.value,
        comment="层级关系类型（is_a/part_of）",
    )
    attributes_schema_json: Mapped[dict[str, Any]] = mapped_column(
        JSON_VARIANT,
        nullable=False,
        default=dict,
        comment="概念属性类型约束定义",
    )
    review_status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default=OntologyReviewStatus.CANDIDATE.value,
        comment="本体审核状态",
    )


class KbEntity(CustomBaseModel):
    """领域本体资产实体身份模型。"""

    __table_name__ = "entities"
    __table_args__ = (
        UniqueConstraint("entity_uid", name="uq_kb_entities_entity_uid"),
        UniqueConstraint("tenant_id", "kb_id", "namespace", "external_asset_code", name="uq_kb_entities_scope_ns_asset"),
        Index("idx_kb_entities_scope_concept", "tenant_id", "kb_id", "concept_uid"),
        {
            "comment": "领域本体资产实体身份表",
        },
    )

    entity_uid: Mapped[str] = mapped_column(String(36), nullable=False, comment="实体全局唯一标识（UUIDv7）")
    tenant_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="租户标识")
    kb_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="知识库标识")
    concept_uid: Mapped[str] = mapped_column(String(36), nullable=False, comment="所属受控概念唯一标识")
    namespace: Mapped[str] = mapped_column(String(128), nullable=False, comment="实体命名空间（如站所或业务域）")
    external_asset_code: Mapped[str] = mapped_column(String(128), nullable=False, comment="外部资产唯一编码")
    entity_name: Mapped[str] = mapped_column(String(256), nullable=False, comment="实体展示名称")
    site_code: Mapped[str | None] = mapped_column(String(64), nullable=True, comment="所属站点编码")
    attributes_json: Mapped[dict[str, Any]] = mapped_column(JSON_VARIANT, nullable=False, default=dict, comment="实体属性键值对")


class KbOntologyModule(CustomBaseModel):
    """可执行本体业务模块分片模型（支持按模块导入导出与只读继承）。"""

    __table_name__ = "ontology_modules"
    __table_args__ = (
        UniqueConstraint("module_uid", name="uq_kb_ontology_modules_module_uid"),
        UniqueConstraint("tenant_id", "kb_id", "module_code", name="uq_kb_ontology_modules_scope_code"),
        {
            "comment": "可执行本体业务模块分片表",
        },
    )

    module_uid: Mapped[str] = mapped_column(String(36), nullable=False, comment="模块全局唯一标识（UUIDv7）")
    tenant_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="租户标识")
    kb_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="知识库标识")
    module_code: Mapped[str] = mapped_column(String(128), nullable=False, comment="模块编码")
    name: Mapped[str] = mapped_column(String(256), nullable=False, comment="模块展示名称")
    description: Mapped[str | None] = mapped_column(Text, nullable=True, comment="模块业务职责说明")
    inherited_kb_ids_json: Mapped[list[str]] = mapped_column(
        JSON_VARIANT,
        nullable=False,
        default=list,
        comment="显式只读继承的公共基础库标识列表",
    )
    yaml_digest: Mapped[str | None] = mapped_column(String(64), nullable=True, comment="模块 YAML 快照 SHA-256 摘要")
    review_status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default=OntologyReviewStatus.ADVISORY.value,
        comment="模块生效档位状态（ADVISORY/ENFORCED/REJECTED/SUPERSEDED）",
    )
    revision: Mapped[int] = mapped_column(Integer, nullable=False, default=1, comment="模块乐观锁修订号")


class KbOntologyLink(CustomBaseModel):
    """可执行本体强类型业务关联边与合法表连接键模型。"""

    __table_name__ = "ontology_links"
    __table_args__ = (
        UniqueConstraint("link_uid", name="uq_kb_ontology_links_link_uid"),
        Index("idx_kb_ontology_links_scope_module", "tenant_id", "kb_id", "module_code"),
        {
            "comment": "可执行本体强类型业务关联边表",
        },
    )

    link_uid: Mapped[str] = mapped_column(String(36), nullable=False, comment="关联边全局唯一标识（UUIDv7）")
    tenant_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="租户标识")
    kb_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="知识库标识")
    module_code: Mapped[str] = mapped_column(String(128), nullable=False, default="default", comment="所属本体模块编码")
    source_type: Mapped[str] = mapped_column(String(128), nullable=False, comment="源概念或对象类型编码")
    relation: Mapped[str] = mapped_column(String(64), nullable=False, comment="业务关系名称")
    target_type: Mapped[str] = mapped_column(String(128), nullable=False, comment="目标概念或对象类型编码")
    cardinality: Mapped[str] = mapped_column(String(32), nullable=False, default="many_to_one", comment="关系基数约束")
    join_keys_json: Mapped[list[str]] = mapped_column(JSON_VARIANT, nullable=False, default=list, comment="合法跨表连接键列表")
    source_doc_uid: Mapped[str | None] = mapped_column(String(36), nullable=True, comment="来源文档唯一标识")
    review_status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default=OntologyReviewStatus.ADVISORY.value,
        comment="关联边生效档位状态",
    )


class KbOntologyProcess(CustomBaseModel):
    """可执行本体业务流程与多角色会签流转图模型。"""

    __table_name__ = "ontology_processes"
    __table_args__ = (
        UniqueConstraint("process_uid", name="uq_kb_ontology_processes_process_uid"),
        UniqueConstraint("tenant_id", "kb_id", "process_code", name="uq_kb_ontology_processes_scope_code"),
        Index("idx_kb_ontology_processes_scope_module", "tenant_id", "kb_id", "module_code"),
        {
            "comment": "可执行本体业务流程定义表",
        },
    )

    process_uid: Mapped[str] = mapped_column(String(36), nullable=False, comment="流程全局唯一标识（UUIDv7）")
    tenant_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="租户标识")
    kb_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="知识库标识")
    module_code: Mapped[str] = mapped_column(String(128), nullable=False, default="default", comment="所属本体模块编码")
    process_code: Mapped[str] = mapped_column(String(128), nullable=False, comment="业务流程唯一编码")
    name: Mapped[str] = mapped_column(String(256), nullable=False, comment="流程展示名称")
    stages_json: Mapped[list[dict[str, Any]]] = mapped_column(JSON_VARIANT, nullable=False, default=list, comment="流程阶段节点定义列表")
    transitions_json: Mapped[list[dict[str, Any]]] = mapped_column(
        JSON_VARIANT,
        nullable=False,
        default=list,
        comment="阶段动作流转边及前置会签定义列表",
    )
    actor_roles_json: Mapped[list[str]] = mapped_column(JSON_VARIANT, nullable=False, default=list, comment="允许参与执行的业务角色列表")
    required_slots_json: Mapped[list[str]] = mapped_column(JSON_VARIANT, nullable=False, default=list, comment="校验所需必填业务槽位列表")
    sub_process_refs_json: Mapped[list[str]] = mapped_column(JSON_VARIANT, nullable=False, default=list, comment="挂接的子流程编码列表")
    source_doc_uid: Mapped[str | None] = mapped_column(String(36), nullable=True, comment="来源文档唯一标识")
    source_doc_version: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="来源文档版本号")
    source_clause_fingerprint: Mapped[str | None] = mapped_column(String(64), nullable=True, comment="来源条款正文指纹")
    evidence_refs_json: Mapped[list[str]] = mapped_column(JSON_VARIANT, nullable=False, default=list, comment="支撑流程定义的原文证据引用列表")
    review_status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default=OntologyReviewStatus.ADVISORY.value,
        comment="流程生效档位状态（ADVISORY/ENFORCED/REJECTED/SUPERSEDED）",
    )
    revision: Mapped[int] = mapped_column(Integer, nullable=False, default=1, comment="流程乐观锁修订号")


class KbOntologyRule(CustomBaseModel):
    """可执行本体安全 AST 规则与双时态适用性约束模型（替代原 kb_assertions）。"""

    __table_name__ = "ontology_rules"
    __table_args__ = (
        UniqueConstraint("rule_uid", name="uq_kb_ontology_rules_rule_uid"),
        Index("idx_kb_ontology_rules_scope_module_review", "tenant_id", "kb_id", "module_code", "review_status"),
        Index("idx_kb_ontology_rules_scope_concept_review", "tenant_id", "kb_id", "target_concept_uid", "review_status"),
        Index("idx_kb_ontology_rules_scope_doc_ver", "tenant_id", "kb_id", "doc_uid", "doc_version"),
        {
            "comment": "可执行本体安全 AST 规则与适用性约束表",
        },
    )

    rule_uid: Mapped[str] = mapped_column(String(36), nullable=False, comment="规则全局唯一标识（UUIDv5/UUIDv7）")
    tenant_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="租户标识")
    kb_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="知识库标识")
    module_code: Mapped[str] = mapped_column(String(128), nullable=False, default="default", comment="所属本体模块编码")
    process_code: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="挂载的业务流程编码")
    rule_code: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="规则可读编码")
    doc_uid: Mapped[str] = mapped_column(String(36), nullable=False, comment="来源文档唯一标识")
    doc_version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, comment="来源文档版本号")
    build_uid: Mapped[str] = mapped_column(String(36), nullable=False, comment="来源构建唯一标识")
    node_id: Mapped[str | None] = mapped_column(String(64), nullable=True, comment="来源文档条款节点标识")
    subject_ref: Mapped[str] = mapped_column(String(256), nullable=False, comment="规则主语条款或对象引用")
    predicate: Mapped[str] = mapped_column(String(64), nullable=False, default="APPLIES_TO", comment="规则谓词")
    target_concept_uid: Mapped[str] = mapped_column(String(36), nullable=False, comment="目标受控概念唯一标识")
    expression_ast_json: Mapped[dict[str, Any] | None] = mapped_column(JSON_VARIANT, nullable=True, comment="受限安全 AST 表达式结构")
    all_of_json: Mapped[list[dict[str, Any]]] = mapped_column(
        JSON_VARIANT,
        nullable=False,
        default=list,
        comment="适用必要条件交集列表",
    )
    except_if_json: Mapped[list[dict[str, Any]]] = mapped_column(
        JSON_VARIANT,
        nullable=False,
        default=list,
        comment="显式例外排除条件列表",
    )
    evidence_refs_json: Mapped[list[str]] = mapped_column(
        JSON_VARIANT,
        nullable=False,
        default=list,
        comment="支撑规则的原文证据引用列表",
    )
    precedence: Mapped[int] = mapped_column(Integer, nullable=False, default=0, comment="规则效力层级优先级（数值越大越优先）")
    overrides_rule_uid: Mapped[str | None] = mapped_column(String(36), nullable=True, comment="被本规则细则覆盖的总则规则标识")
    verdict_on_violation: Mapped[str] = mapped_column(String(32), nullable=False, default="BLOCKED", comment="违反规则时的裁决码")
    source_clause_fingerprint: Mapped[str | None] = mapped_column(String(64), nullable=True, comment="来源条款正文指纹")
    review_status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default=OntologyReviewStatus.ADVISORY.value,
        comment="规则审核与生效档位状态",
    )
    valid_from: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="业务有效时间起点（左闭）")
    valid_to: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="业务有效时间终点（右开）")
    system_from: Mapped[datetime] = mapped_column(
        ShanghaiDateTime(),
        nullable=False,
        default=lambda: shanghai_now(naive=True),
        comment="系统记录时间起点（左闭）",
    )
    system_to: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="系统记录时间终点（右开）")


class KbOntologyAudit(CustomBaseModel):
    """可执行本体确定性校验审计轨迹与异议上报模型。"""

    __table_name__ = "ontology_audits"
    __table_args__ = (
        UniqueConstraint("audit_uid", name="uq_kb_ontology_audits_audit_uid"),
        Index("idx_kb_ontology_audits_scope_process", "tenant_id", "kb_id", "process_code"),
        {
            "comment": "可执行本体校验审计与异议上报记录表",
        },
    )

    audit_uid: Mapped[str] = mapped_column(String(36), nullable=False, comment="校验审计全局唯一标识（UUIDv7）")
    tenant_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="租户标识")
    kb_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="知识库标识")
    process_code: Mapped[str] = mapped_column(String(128), nullable=False, comment="被校验的流程编码")
    proposed_action: Mapped[str] = mapped_column(String(128), nullable=False, comment="拟执行动作标识")
    actor_role: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="执行人角色")
    facts_json: Mapped[dict[str, Any]] = mapped_column(JSON_VARIANT, nullable=False, default=dict, comment="本次校验传入业务事实快照")
    verdict: Mapped[str] = mapped_column(String(32), nullable=False, comment="机器确定性裁决码")
    explain_json: Mapped[list[dict[str, Any]]] = mapped_column(JSON_VARIANT, nullable=False, default=list, comment="逐条规则求值解释轨迹")
    advisory_warnings_json: Mapped[list[dict[str, Any]]] = mapped_column(
        JSON_VARIANT,
        nullable=False,
        default=list,
        comment="ADVISORY 影子审计告警列表",
    )
    dispute_status: Mapped[str] = mapped_column(String(32), nullable=False, default="NONE", comment="异议纠偏状态")
    dispute_reason: Mapped[str | None] = mapped_column(Text, nullable=True, comment="业务侧上报异议原因")
    trace_id: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="请求链路追踪标识")


class KbOntologyGoldenCase(CustomBaseModel):
    """可执行本体防退化 Golden 回归测试用例模型。"""

    __table_name__ = "ontology_golden_cases"
    __table_args__ = (
        UniqueConstraint("case_uid", name="uq_kb_ontology_golden_cases_case_uid"),
        Index("idx_kb_ontology_golden_cases_scope_process", "tenant_id", "kb_id", "process_code"),
        {
            "comment": "可执行本体 Golden 回归测试用例表",
        },
    )

    case_uid: Mapped[str] = mapped_column(String(36), nullable=False, comment="回归用例全局唯一标识（UUIDv7）")
    tenant_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="租户标识")
    kb_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="知识库标识")
    module_code: Mapped[str] = mapped_column(String(128), nullable=False, default="default", comment="所属本体模块编码")
    process_code: Mapped[str] = mapped_column(String(128), nullable=False, comment="目标业务流程编码")
    source_audit_uid: Mapped[str | None] = mapped_column(String(36), nullable=True, comment="来源校验审计标识")
    input_facts_json: Mapped[dict[str, Any]] = mapped_column(JSON_VARIANT, nullable=False, default=dict, comment="回归输入事实字典")
    expected_verdict: Mapped[str] = mapped_column(String(32), nullable=False, comment="期望机器裁决码")
    expected_missing_slots_json: Mapped[list[str]] = mapped_column(
        JSON_VARIANT,
        nullable=False,
        default=list,
        comment="期望缺失槽位列表",
    )
    expected_rule_uids_json: Mapped[list[str]] = mapped_column(
        JSON_VARIANT,
        nullable=False,
        default=list,
        comment="期望命中的规则标识列表",
    )
    enabled: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=True,
        server_default=sa.true(),
        comment="是否启用该回归用例",
    )


__all__ = [
    "KbConcept",
    "KbEntity",
    "KbOntologyAudit",
    "KbOntologyGoldenCase",
    "KbOntologyLink",
    "KbOntologyModule",
    "KbOntologyProcess",
    "KbOntologyRule",
]
