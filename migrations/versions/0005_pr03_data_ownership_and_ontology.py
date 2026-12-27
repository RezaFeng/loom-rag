# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 18:20:00
# @Author  : yangyuexiong
# @File    : 0005_pr03_data_ownership_and_ontology.py
"""PR03 数据所有权与持久化拆分：新增 14 张领域表、扩展既有表约束、迁移存量数据并退场 3 张旧表。"""

import hashlib
import json
import time
import uuid
from datetime import UTC, datetime
from typing import Any

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0005"
down_revision = "0004"
branch_labels = None
depends_on = None

_JSON_VARIANT = sa.JSON().with_variant(postgresql.JSONB(astext_type=sa.Text()), "postgresql")
_UUID5_NS = uuid.UUID("6ba7b810-9dad-11d1-80b4-00c04fd430c8")


def _audit_columns() -> list[sa.Column[Any]]:
    """返回 CustomBaseModel 统一的审计列定义。"""
    return [
        sa.Column("create_time", sa.DateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", sa.DateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("create_timestamp", sa.BigInteger(), nullable=False, comment="创建时间戳"),
        sa.Column("update_timestamp", sa.BigInteger(), nullable=False, comment="更新时间戳"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识（0未删除，1已删除）"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="通用状态（1启用，0停用）"),
    ]


def _parse_json_value(value: Any, default: Any) -> Any:
    """将数据库返回的 JSON 字段安全解析为 Python 对象。"""
    if value is None:
        return default
    if isinstance(value, (dict, list)):
        return value
    if isinstance(value, str):
        try:
            return json.loads(value)
        except json.JSONDecodeError:
            return default
    return default


def _to_json_param(conn: sa.Connection, value: Any) -> Any:
    """按数据库方言将 Python 对象序列化为 JSON 插入参数。"""
    if conn.dialect.name == "postgresql":
        return json.dumps(value, ensure_ascii=False)
    return json.dumps(value, ensure_ascii=False)


def _deterministic_uid(prefix: str, *parts: object) -> str:
    """生成幂等可重放的 UUIDv5 标识。"""
    joined = "|".join([prefix, *(str(p) for p in parts)])
    return str(uuid.uuid5(_UUID5_NS, joined))


def _make_tag_concept_code(dimension: str, canonical_name: str) -> str:
    """将旧标签维度与规范名映射为长度 <= 128 的唯一 concept_code。"""
    raw = f"tag:{dimension}:{canonical_name}"
    if len(raw) <= 128:
        return raw
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]
    return f"tag:{dimension[:20]}:{canonical_name[:70]}:{digest}"


def _create_new_tables() -> None:
    """创建 PR03 新增的 14 张领域表及索引。"""
    op.create_table(
        "kb_credentials",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("credential_uid", sa.String(length=36), nullable=False, comment="凭证全局唯一标识"),
        sa.Column("tenant_id", sa.String(length=64), nullable=False, comment="租户标识"),
        sa.Column("name", sa.String(length=128), nullable=False, comment="凭证名称"),
        sa.Column("token_prefix", sa.String(length=32), nullable=False, comment="令牌脱敏前缀展示串"),
        sa.Column("token_sha256", sa.String(length=64), nullable=False, comment="令牌 SHA-256 摘要（唯一索引）"),
        sa.Column("scope", sa.String(length=32), nullable=False, comment="凭证权限范围（retrieve_only/read_write/admin）"),
        sa.Column("kb_id", sa.String(length=64), nullable=True, comment="凭证默认绑定的知识库标识"),
        sa.Column("authorized_kb_ids_json", _JSON_VARIANT, nullable=False, comment="凭证授权可访问的知识库标识集合"),
        sa.Column("allow_historical", sa.Boolean(), nullable=False, server_default=sa.false(), comment="是否允许检索与读取历史版本内容"),
        sa.Column("revoked", sa.Boolean(), nullable=False, server_default=sa.false(), comment="是否已吊销（吊销后立即失效）"),
        sa.Column("revoked_at", sa.DateTime(timezone=True), nullable=True, comment="凭证吊销时间"),
        sa.Column("creator", sa.String(length=128), nullable=True, comment="凭证创建人标识"),
        sa.Column("revision", sa.Integer(), nullable=False, comment="凭证乐观锁修订号"),
        *_audit_columns(),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("credential_uid", name="uq_kb_credentials_credential_uid"),
        sa.UniqueConstraint("token_sha256", name="uq_kb_credentials_token_sha256"),
        comment="租户开放接入服务凭证表",
    )
    op.create_index("idx_kb_credentials_tenant_revoked", "kb_credentials", ["tenant_id", "revoked"], unique=False)

    op.create_table(
        "kb_audit_logs",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("audit_uid", sa.String(length=36), nullable=False, comment="审计记录全局唯一标识（UUIDv7）"),
        sa.Column("tenant_id", sa.String(length=64), nullable=False, comment="租户标识"),
        sa.Column("kb_id", sa.String(length=64), nullable=True, comment="关联知识库标识"),
        sa.Column("domain", sa.String(length=32), nullable=False, comment="发起审计的业务域名称"),
        sa.Column("command", sa.String(length=64), nullable=False, comment="执行的命令或操作名称"),
        sa.Column("actor", sa.String(length=128), nullable=False, comment="操作主体标识"),
        sa.Column("resource_type", sa.String(length=64), nullable=False, comment="受影响资源类型"),
        sa.Column("resource_uid", sa.String(length=128), nullable=False, comment="受影响资源唯一标识"),
        sa.Column("idempotency_key", sa.String(length=128), nullable=True, comment="关联幂等键"),
        sa.Column("before_state_json", _JSON_VARIANT, nullable=True, comment="变更前状态快照"),
        sa.Column("after_state_json", _JSON_VARIANT, nullable=True, comment="变更后状态快照"),
        sa.Column("reason", sa.Text(), nullable=True, comment="操作原因或审计说明"),
        sa.Column("trace_id", sa.String(length=128), nullable=True, comment="请求链路追踪标识"),
        *_audit_columns(),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("audit_uid", name="uq_kb_audit_logs_audit_uid"),
        comment="受审计管理命令与状态转换审计日志表",
    )
    op.create_index("idx_kb_audit_logs_scope_domain_cmd", "kb_audit_logs", ["tenant_id", "kb_id", "domain", "command"], unique=False)
    op.create_index("idx_kb_audit_logs_resource", "kb_audit_logs", ["tenant_id", "resource_type", "resource_uid"], unique=False)
    op.create_index("idx_kb_audit_logs_trace_id", "kb_audit_logs", ["trace_id"], unique=False)

    op.create_table(
        "kb_catalogs",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.String(length=64), nullable=False, comment="租户标识"),
        sa.Column("kb_id", sa.String(length=64), nullable=False, comment="知识库标识"),
        sa.Column("name", sa.String(length=256), nullable=False, comment="知识库展示名称"),
        sa.Column("template_name", sa.String(length=128), nullable=False, comment="初始化解析模板名称"),
        sa.Column("embedding_model", sa.String(length=128), nullable=False, comment="知识库默认向量模型名称"),
        sa.Column("ontology_enabled", sa.Boolean(), nullable=False, server_default=sa.true(), comment="是否启用可执行本体能力"),
        sa.Column("revision", sa.Integer(), nullable=False, comment="目录元数据 CAS 乐观锁修订号"),
        *_audit_columns(),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("tenant_id", "kb_id", name="uq_kb_catalogs_scope"),
        comment="知识库目录元数据表",
        postgresql_with={
            "fillfactor": "80",
        },
    )

    op.create_table(
        "kb_directories",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.String(length=64), nullable=False, comment="租户标识"),
        sa.Column("kb_id", sa.String(length=64), nullable=False, comment="知识库标识"),
        sa.Column("directory_uid", sa.String(length=64), nullable=False, comment="目录节点唯一标识"),
        sa.Column("parent_directory_uid", sa.String(length=64), nullable=True, comment="父目录节点唯一标识（根节点为空）"),
        sa.Column("name", sa.String(length=128), nullable=False, comment="目录展示名称"),
        sa.Column("default_tags_json", _JSON_VARIANT, nullable=False, comment="目录下文档继承的默认标准标签列表"),
        sa.Column("sort_order", sa.Integer(), nullable=False, comment="同级目录排序序号"),
        sa.Column("revision", sa.Integer(), nullable=False, comment="目录节点 CAS 乐观锁修订号"),
        *_audit_columns(),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("tenant_id", "kb_id", "directory_uid", name="uq_kb_directories_scope_uid"),
        comment="知识库受控树形目录节点表",
    )
    op.create_index("idx_kb_directories_scope_parent", "kb_directories", ["tenant_id", "kb_id", "parent_directory_uid"], unique=False)

    op.create_table(
        "kb_doc_versions",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.String(length=64), nullable=False, comment="租户标识"),
        sa.Column("kb_id", sa.String(length=64), nullable=False, comment="知识库标识"),
        sa.Column("doc_uid", sa.String(length=36), nullable=False, comment="关联文档唯一标识"),
        sa.Column("doc_version", sa.Integer(), nullable=False, comment="文档单调递增源版本号"),
        sa.Column("raw_sha256", sa.String(length=64), nullable=False, comment="原件 SHA-256 摘要"),
        sa.Column("raw_object_key", sa.Text(), nullable=False, comment="原件对象存储键"),
        sa.Column("byte_size", sa.BigInteger(), nullable=False, comment="原件字节大小"),
        sa.Column("mime_type", sa.String(length=128), nullable=False, comment="原件 MIME 类型"),
        sa.Column("title", sa.Text(), nullable=False, comment="该版本提交标题"),
        sa.Column("effective_date", sa.Date(), nullable=True, comment="该版本生效日期"),
        sa.Column("caller_tags_json", _JSON_VARIANT, nullable=False, comment="调用方显式传入标签列表"),
        sa.Column("directory_snapshot_json", _JSON_VARIANT, nullable=True, comment="受理时刻所属目录及默认标签快照"),
        sa.Column("source_meta_json", _JSON_VARIANT, nullable=False, comment="受理时刻来源扩展元数据快照"),
        *_audit_columns(),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("tenant_id", "kb_id", "doc_uid", "doc_version", name="uq_kb_doc_versions_scope_doc_ver"),
        comment="文档不可变源版本与受理元数据快照表",
    )
    op.create_index("idx_kb_doc_versions_scope_sha", "kb_doc_versions", ["tenant_id", "kb_id", "raw_sha256"], unique=False)

    op.create_table(
        "kb_ingest_submissions",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.String(length=64), nullable=False, comment="租户标识"),
        sa.Column("kb_id", sa.String(length=64), nullable=False, comment="知识库标识"),
        sa.Column("submission_key", sa.String(length=128), nullable=False, comment="调用方或服务端生成的提交幂等键"),
        sa.Column("request_digest", sa.String(length=64), nullable=False, comment="规范化提交请求摘要 SHA-256"),
        sa.Column("intent", sa.String(length=32), nullable=False, comment="提交意图（upload/replace/reparse/rebuild）"),
        sa.Column("doc_uid", sa.String(length=36), nullable=False, comment="关联文档唯一标识"),
        sa.Column("doc_version", sa.Integer(), nullable=False, comment="关联文档源版本号"),
        sa.Column("run_uid", sa.String(length=36), nullable=False, comment="关联入库任务唯一标识"),
        *_audit_columns(),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("tenant_id", "kb_id", "submission_key", name="uq_kb_ingest_submissions_scope_key"),
        comment="入库提交幂等键与请求摘要表",
    )
    op.create_index("idx_kb_ingest_submissions_run_uid", "kb_ingest_submissions", ["run_uid"], unique=False)

    op.create_table(
        "kb_active_pointers",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.String(length=64), nullable=False, comment="租户标识"),
        sa.Column("kb_id", sa.String(length=64), nullable=False, comment="知识库标识"),
        sa.Column("doc_uid", sa.String(length=36), nullable=False, comment="关联文档唯一标识"),
        sa.Column("generation", sa.Integer(), nullable=False, comment="索引代际号"),
        sa.Column("active_build_uid", sa.String(length=36), nullable=False, comment="当前生效构建唯一标识"),
        sa.Column("active_doc_version", sa.Integer(), nullable=False, comment="当前生效文档版本号"),
        sa.Column("expected_doc_version", sa.Integer(), nullable=True, comment="期望目标文档版本号"),
        sa.Column("release_code", sa.String(length=128), nullable=True, comment="生效构建对应发布编码"),
        sa.Column("published_at", sa.DateTime(timezone=True), nullable=True, comment="生效指针发布时间"),
        sa.Column("revision", sa.Integer(), nullable=False, comment="指针乐观锁修订号"),
        *_audit_columns(),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("tenant_id", "kb_id", "doc_uid", "generation", name="uq_kb_active_pointers_scope_doc_gen"),
        comment="文档代际生效构建指针表",
        postgresql_with={
            "fillfactor": "80",
        },
    )
    op.create_index("idx_kb_active_pointers_build_uid", "kb_active_pointers", ["active_build_uid"], unique=False)

    op.create_table(
        "kb_ontology_modules",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("module_uid", sa.String(length=36), nullable=False, comment="模块全局唯一标识（UUIDv7）"),
        sa.Column("tenant_id", sa.String(length=64), nullable=False, comment="租户标识"),
        sa.Column("kb_id", sa.String(length=64), nullable=False, comment="知识库标识"),
        sa.Column("module_code", sa.String(length=128), nullable=False, comment="模块编码"),
        sa.Column("name", sa.String(length=256), nullable=False, comment="模块展示名称"),
        sa.Column("description", sa.Text(), nullable=True, comment="模块业务职责说明"),
        sa.Column("inherited_kb_ids_json", _JSON_VARIANT, nullable=False, comment="显式只读继承的公共基础库标识列表"),
        sa.Column("yaml_digest", sa.String(length=64), nullable=True, comment="模块 YAML 快照 SHA-256 摘要"),
        sa.Column("review_status", sa.String(length=32), nullable=False, comment="模块生效档位状态（ADVISORY/ENFORCED/REJECTED/SUPERSEDED）"),
        sa.Column("revision", sa.Integer(), nullable=False, comment="模块乐观锁修订号"),
        *_audit_columns(),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("module_uid", name="uq_kb_ontology_modules_module_uid"),
        sa.UniqueConstraint("tenant_id", "kb_id", "module_code", name="uq_kb_ontology_modules_scope_code"),
        comment="可执行本体业务模块分片表",
    )

    op.create_table(
        "kb_ontology_links",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("link_uid", sa.String(length=36), nullable=False, comment="关联边全局唯一标识（UUIDv7）"),
        sa.Column("tenant_id", sa.String(length=64), nullable=False, comment="租户标识"),
        sa.Column("kb_id", sa.String(length=64), nullable=False, comment="知识库标识"),
        sa.Column("module_code", sa.String(length=128), nullable=False, comment="所属本体模块编码"),
        sa.Column("source_type", sa.String(length=128), nullable=False, comment="源概念或对象类型编码"),
        sa.Column("relation", sa.String(length=64), nullable=False, comment="业务关系名称"),
        sa.Column("target_type", sa.String(length=128), nullable=False, comment="目标概念或对象类型编码"),
        sa.Column("cardinality", sa.String(length=32), nullable=False, comment="关系基数约束"),
        sa.Column("join_keys_json", _JSON_VARIANT, nullable=False, comment="合法跨表连接键列表"),
        sa.Column("source_doc_uid", sa.String(length=36), nullable=True, comment="来源文档唯一标识"),
        sa.Column("review_status", sa.String(length=32), nullable=False, comment="关联边生效档位状态"),
        *_audit_columns(),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("link_uid", name="uq_kb_ontology_links_link_uid"),
        comment="可执行本体强类型业务关联边表",
    )
    op.create_index("idx_kb_ontology_links_scope_module", "kb_ontology_links", ["tenant_id", "kb_id", "module_code"], unique=False)

    op.create_table(
        "kb_ontology_processes",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("process_uid", sa.String(length=36), nullable=False, comment="流程全局唯一标识（UUIDv7）"),
        sa.Column("tenant_id", sa.String(length=64), nullable=False, comment="租户标识"),
        sa.Column("kb_id", sa.String(length=64), nullable=False, comment="知识库标识"),
        sa.Column("module_code", sa.String(length=128), nullable=False, comment="所属本体模块编码"),
        sa.Column("process_code", sa.String(length=128), nullable=False, comment="业务流程唯一编码"),
        sa.Column("name", sa.String(length=256), nullable=False, comment="流程展示名称"),
        sa.Column("stages_json", _JSON_VARIANT, nullable=False, comment="流程阶段节点定义列表"),
        sa.Column("transitions_json", _JSON_VARIANT, nullable=False, comment="阶段动作流转边及前置会签定义列表"),
        sa.Column("actor_roles_json", _JSON_VARIANT, nullable=False, comment="允许参与执行的业务角色列表"),
        sa.Column("required_slots_json", _JSON_VARIANT, nullable=False, comment="校验所需必填业务槽位列表"),
        sa.Column("sub_process_refs_json", _JSON_VARIANT, nullable=False, comment="挂接的子流程编码列表"),
        sa.Column("source_doc_uid", sa.String(length=36), nullable=True, comment="来源文档唯一标识"),
        sa.Column("source_doc_version", sa.Integer(), nullable=True, comment="来源文档版本号"),
        sa.Column("source_clause_fingerprint", sa.String(length=64), nullable=True, comment="来源条款正文指纹"),
        sa.Column("evidence_refs_json", _JSON_VARIANT, nullable=False, comment="支撑流程定义的原文证据引用列表"),
        sa.Column("review_status", sa.String(length=32), nullable=False, comment="流程生效档位状态（ADVISORY/ENFORCED/REJECTED/SUPERSEDED）"),
        sa.Column("revision", sa.Integer(), nullable=False, comment="流程乐观锁修订号"),
        *_audit_columns(),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("process_uid", name="uq_kb_ontology_processes_process_uid"),
        sa.UniqueConstraint("tenant_id", "kb_id", "process_code", name="uq_kb_ontology_processes_scope_code"),
        comment="可执行本体业务流程定义表",
    )
    op.create_index("idx_kb_ontology_processes_scope_module", "kb_ontology_processes", ["tenant_id", "kb_id", "module_code"], unique=False)

    op.create_table(
        "kb_ontology_rules",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("rule_uid", sa.String(length=36), nullable=False, comment="规则全局唯一标识（UUIDv5/UUIDv7）"),
        sa.Column("tenant_id", sa.String(length=64), nullable=False, comment="租户标识"),
        sa.Column("kb_id", sa.String(length=64), nullable=False, comment="知识库标识"),
        sa.Column("module_code", sa.String(length=128), nullable=False, comment="所属本体模块编码"),
        sa.Column("process_code", sa.String(length=128), nullable=True, comment="挂载的业务流程编码"),
        sa.Column("rule_code", sa.String(length=128), nullable=True, comment="规则可读编码"),
        sa.Column("doc_uid", sa.String(length=36), nullable=False, comment="来源文档唯一标识"),
        sa.Column("doc_version", sa.Integer(), nullable=False, comment="来源文档版本号"),
        sa.Column("build_uid", sa.String(length=36), nullable=False, comment="来源构建唯一标识"),
        sa.Column("node_id", sa.String(length=64), nullable=True, comment="来源文档条款节点标识"),
        sa.Column("subject_ref", sa.String(length=256), nullable=False, comment="规则主语条款或对象引用"),
        sa.Column("predicate", sa.String(length=64), nullable=False, comment="规则谓词"),
        sa.Column("target_concept_uid", sa.String(length=36), nullable=False, comment="目标受控概念唯一标识"),
        sa.Column("expression_ast_json", _JSON_VARIANT, nullable=True, comment="受限安全 AST 表达式结构"),
        sa.Column("all_of_json", _JSON_VARIANT, nullable=False, comment="适用必要条件交集列表"),
        sa.Column("except_if_json", _JSON_VARIANT, nullable=False, comment="显式例外排除条件列表"),
        sa.Column("evidence_refs_json", _JSON_VARIANT, nullable=False, comment="支撑规则的原文证据引用列表"),
        sa.Column("precedence", sa.Integer(), nullable=False, comment="规则效力层级优先级（数值越大越优先）"),
        sa.Column("overrides_rule_uid", sa.String(length=36), nullable=True, comment="被本规则细则覆盖的总则规则标识"),
        sa.Column("verdict_on_violation", sa.String(length=32), nullable=False, comment="违反规则时的裁决码"),
        sa.Column("source_clause_fingerprint", sa.String(length=64), nullable=True, comment="来源条款正文指纹"),
        sa.Column("review_status", sa.String(length=32), nullable=False, comment="规则审核与生效档位状态"),
        sa.Column("valid_from", sa.DateTime(timezone=True), nullable=True, comment="业务有效时间起点（左闭）"),
        sa.Column("valid_to", sa.DateTime(timezone=True), nullable=True, comment="业务有效时间终点（右开）"),
        sa.Column("system_from", sa.DateTime(timezone=True), nullable=False, comment="系统记录时间起点（左闭）"),
        sa.Column("system_to", sa.DateTime(timezone=True), nullable=True, comment="系统记录时间终点（右开）"),
        *_audit_columns(),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("rule_uid", name="uq_kb_ontology_rules_rule_uid"),
        comment="可执行本体安全 AST 规则与适用性约束表",
    )
    op.create_index("idx_kb_ontology_rules_scope_module_review", "kb_ontology_rules", ["tenant_id", "kb_id", "module_code", "review_status"], unique=False)
    op.create_index(
        "idx_kb_ontology_rules_scope_concept_review",
        "kb_ontology_rules",
        ["tenant_id", "kb_id", "target_concept_uid", "review_status"],
        unique=False,
    )
    op.create_index("idx_kb_ontology_rules_scope_doc_ver", "kb_ontology_rules", ["tenant_id", "kb_id", "doc_uid", "doc_version"], unique=False)

    op.create_table(
        "kb_ontology_audits",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("audit_uid", sa.String(length=36), nullable=False, comment="校验审计全局唯一标识（UUIDv7）"),
        sa.Column("tenant_id", sa.String(length=64), nullable=False, comment="租户标识"),
        sa.Column("kb_id", sa.String(length=64), nullable=False, comment="知识库标识"),
        sa.Column("process_code", sa.String(length=128), nullable=False, comment="被校验的流程编码"),
        sa.Column("proposed_action", sa.String(length=128), nullable=False, comment="拟执行动作标识"),
        sa.Column("actor_role", sa.String(length=128), nullable=True, comment="执行人角色"),
        sa.Column("facts_json", _JSON_VARIANT, nullable=False, comment="本次校验传入业务事实快照"),
        sa.Column("verdict", sa.String(length=32), nullable=False, comment="机器确定性裁决码"),
        sa.Column("explain_json", _JSON_VARIANT, nullable=False, comment="逐条规则求值解释轨迹"),
        sa.Column("advisory_warnings_json", _JSON_VARIANT, nullable=False, comment="ADVISORY 影子审计告警列表"),
        sa.Column("dispute_status", sa.String(length=32), nullable=False, comment="异议纠偏状态"),
        sa.Column("dispute_reason", sa.Text(), nullable=True, comment="业务侧上报异议原因"),
        sa.Column("trace_id", sa.String(length=128), nullable=True, comment="请求链路追踪标识"),
        *_audit_columns(),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("audit_uid", name="uq_kb_ontology_audits_audit_uid"),
        comment="可执行本体校验审计与异议上报记录表",
    )
    op.create_index("idx_kb_ontology_audits_scope_process", "kb_ontology_audits", ["tenant_id", "kb_id", "process_code"], unique=False)

    op.create_table(
        "kb_ontology_golden_cases",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("case_uid", sa.String(length=36), nullable=False, comment="回归用例全局唯一标识（UUIDv7）"),
        sa.Column("tenant_id", sa.String(length=64), nullable=False, comment="租户标识"),
        sa.Column("kb_id", sa.String(length=64), nullable=False, comment="知识库标识"),
        sa.Column("module_code", sa.String(length=128), nullable=False, comment="所属本体模块编码"),
        sa.Column("process_code", sa.String(length=128), nullable=False, comment="目标业务流程编码"),
        sa.Column("source_audit_uid", sa.String(length=36), nullable=True, comment="来源校验审计标识"),
        sa.Column("input_facts_json", _JSON_VARIANT, nullable=False, comment="回归输入事实字典"),
        sa.Column("expected_verdict", sa.String(length=32), nullable=False, comment="期望机器裁决码"),
        sa.Column("expected_missing_slots_json", _JSON_VARIANT, nullable=False, comment="期望缺失槽位列表"),
        sa.Column("expected_rule_uids_json", _JSON_VARIANT, nullable=False, comment="期望命中的规则标识列表"),
        sa.Column("enabled", sa.Boolean(), nullable=False, server_default=sa.true(), comment="是否启用该回归用例"),
        *_audit_columns(),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("case_uid", name="uq_kb_ontology_golden_cases_case_uid"),
        comment="可执行本体 Golden 回归测试用例表",
    )
    op.create_index("idx_kb_ontology_golden_cases_scope_process", "kb_ontology_golden_cases", ["tenant_id", "kb_id", "process_code"], unique=False)

    op.create_table(
        "kb_qos_policies",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.String(length=64), nullable=False, comment="租户标识"),
        sa.Column("policy_scope", sa.String(length=64), nullable=False, comment="策略作用范围标识"),
        sa.Column("day_bulk_quota", sa.Integer(), nullable=False, comment="日间批量任务并发配额上限"),
        sa.Column("night_bulk_quota", sa.Integer(), nullable=False, comment="夜间批量任务并发配额上限"),
        sa.Column("pause_bulk", sa.Boolean(), nullable=False, server_default=sa.false(), comment="是否暂停低优先级批量入库任务"),
        sa.Column("total_weight_capacity", sa.Integer(), nullable=False, comment="总加权并发容量上限"),
        sa.Column("reserved_p0_weight", sa.Integer(), nullable=False, comment="为在线 P0 检索预留的权重容量"),
        sa.Column("reserved_p1_weight", sa.Integer(), nullable=False, comment="为高优 P1 入库预留的权重容量"),
        sa.Column("updated_by", sa.String(length=128), nullable=True, comment="最近更新人标识"),
        sa.Column("revision", sa.Integer(), nullable=False, comment="策略乐观锁修订号"),
        *_audit_columns(),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("tenant_id", "policy_scope", name="uq_kb_qos_policies_scope"),
        comment="跨实例持久化 QoS 配额与限流策略表",
    )


def _alter_existing_tables() -> None:
    """扩展既有业务表字段与并发约束（兼容 SQLite 与 PostgreSQL 16）。"""
    with op.batch_alter_table("kb_documents") as batch_op:
        batch_op.add_column(sa.Column("directory_uid", sa.String(length=64), nullable=True, comment="所属目录唯一标识"))
        batch_op.add_column(sa.Column("revision", sa.Integer(), nullable=False, server_default="1", comment="文档元数据乐观锁修订号"))
    with op.batch_alter_table("kb_documents") as batch_op:
        batch_op.alter_column("revision", server_default=None)

    with op.batch_alter_table("kb_doc_references") as batch_op:
        batch_op.add_column(sa.Column("target_max_year", sa.SmallInteger(), nullable=True, comment="隔代缺环拦截高水位年份"))
        batch_op.add_column(sa.Column("effective_date", sa.Date(), nullable=True, comment="替代或修订血缘生效日期"))

    with op.batch_alter_table("kb_ingest_runs") as batch_op:
        batch_op.alter_column(
            "build_uid",
            existing_type=sa.String(length=36),
            nullable=True,
            comment="本次隔离写入构建标识（受理态可为空）",
        )
        batch_op.add_column(sa.Column("plan_digest", sa.String(length=128), nullable=False, server_default="", comment="执行计划与编译定义摘要"))
        batch_op.add_column(sa.Column("worker_owner", sa.String(length=128), nullable=True, comment="当前认领租约的 Worker 持有者标识"))
        batch_op.add_column(sa.Column("heartbeat_time", sa.DateTime(timezone=True), nullable=True, comment="任务持有者最近心跳时间"))
        batch_op.add_column(sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=True, comment="任务租约截止时间"))
        batch_op.add_column(sa.Column("next_retry_at", sa.DateTime(timezone=True), nullable=True, comment="退避重试到期时间"))
        batch_op.add_column(sa.Column("crash_count", sa.SmallInteger(), nullable=False, server_default="0", comment="任务连续失联崩溃计数"))
        batch_op.add_column(sa.Column("outcome", sa.String(length=32), nullable=True, comment="任务完成质量结果（NORMAL/DEGRADED）"))
        batch_op.add_column(sa.Column("warnings_json", _JSON_VARIANT, nullable=True, comment="任务执行告警列表"))
        batch_op.add_column(sa.Column("superseded_by_run_uid", sa.String(length=36), nullable=True, comment="取代本任务的新任务唯一标识"))
        batch_op.add_column(sa.Column("parent_run_uid", sa.String(length=36), nullable=True, comment="人工重试关联的原任务唯一标识"))
        batch_op.add_column(sa.Column("revision", sa.Integer(), nullable=False, server_default="1", comment="任务状态乐观锁修订号"))
    with op.batch_alter_table("kb_ingest_runs") as batch_op:
        batch_op.alter_column("plan_digest", server_default=None)
        batch_op.alter_column("crash_count", server_default=None)
        batch_op.alter_column("revision", server_default=None)

    op.create_index(
        "uq_kb_ingest_runs_active_target",
        "kb_ingest_runs",
        ["tenant_id", "kb_id", "doc_uid", "doc_version", "generation", "plan_digest"],
        unique=True,
        postgresql_where=sa.text("run_status IN ('QUEUED', 'PENDING', 'RUNNING', 'RETRY_WAIT')"),
        sqlite_where=sa.text("run_status IN ('QUEUED', 'PENDING', 'RUNNING', 'RETRY_WAIT')"),
    )

    with op.batch_alter_table("kb_doc_builds") as batch_op:
        batch_op.drop_constraint("uq_kb_doc_builds_scope_doc_ver_gen", type_="unique")
        batch_op.add_column(sa.Column("run_uid", sa.String(length=36), nullable=True, comment="关联入库任务唯一标识"))
        batch_op.add_column(sa.Column("run_epoch", sa.BigInteger(), nullable=False, server_default="1", comment="构建对应的任务执行围栏代数"))
        batch_op.add_column(sa.Column("release_code", sa.String(length=128), nullable=True, comment="构建绑定的发布编码"))
        batch_op.add_column(sa.Column("build_status", sa.String(length=32), nullable=False, server_default="STAGING", comment="构建生命周期状态"))
        batch_op.create_unique_constraint("uq_kb_doc_builds_run_epoch", ["run_uid", "run_epoch"])
    with op.batch_alter_table("kb_doc_builds") as batch_op:
        batch_op.alter_column("run_epoch", server_default=None)
        batch_op.alter_column("build_status", server_default=None)
    op.create_index(
        "idx_kb_doc_builds_scope_doc_ver_gen",
        "kb_doc_builds",
        ["tenant_id", "kb_id", "doc_uid", "doc_version", "generation"],
        unique=False,
    )

    with op.batch_alter_table("kb_outbox_events") as batch_op:
        batch_op.add_column(
            sa.Column(
                "target_status",
                sa.String(length=32),
                nullable=False,
                server_default="PENDING",
                comment="发件箱目标投递状态（PENDING/IN_FLIGHT/RETRY_WAIT/DELIVERED/DEAD）",
            ),
        )
        batch_op.add_column(sa.Column("next_retry_at", sa.DateTime(timezone=True), nullable=True, comment="下次投递重试到期时间"))
        batch_op.add_column(sa.Column("last_error", sa.Text(), nullable=True, comment="最近一次投递失败原因"))
    # 回填存量 Outbox 事件的目标投递状态，防止历史已完成或已死信事件被误置为 PENDING 触发重复投递风暴。
    conn = op.get_bind()
    conn.execute(
        sa.text(
            "UPDATE kb_outbox_events SET target_status = 'DELIVERED' WHERE target_mask > 0 AND (done_mask & target_mask) = target_mask",
        ),
    )
    conn.execute(
        sa.text(
            "UPDATE kb_outbox_events "
            "SET target_status = 'DEAD' "
            "WHERE target_status = 'PENDING' AND ("
            "  retry_count >= 5 "
            '  OR (payload_json IS NOT NULL AND CAST(payload_json AS TEXT) LIKE \'%"status": "FAILED"%\')'
            '  OR (payload_json IS NOT NULL AND CAST(payload_json AS TEXT) LIKE \'%"status":"FAILED"%\')'
            ")",
        ),
    )
    conn.execute(
        sa.text(
            "UPDATE kb_outbox_events SET target_status = 'RETRY_WAIT' WHERE target_status = 'PENDING' AND retry_count > 0",
        ),
    )
    with op.batch_alter_table("kb_outbox_events") as batch_op:
        batch_op.alter_column("target_status", server_default=None)
    op.create_index("idx_kb_outbox_target_status_retry", "kb_outbox_events", ["target_status", "next_retry_at", "id"], unique=False)

    with op.batch_alter_table("kb_concepts") as batch_op:
        batch_op.add_column(sa.Column("dimension", sa.String(length=32), nullable=True, comment="标签或词库维度"))
        batch_op.add_column(sa.Column("aliases_json", _JSON_VARIANT, nullable=False, server_default="[]", comment="受控同义别名列表"))
        batch_op.add_column(sa.Column("doc_freq", sa.Integer(), nullable=False, server_default="1", comment="文档出现频次"))
        batch_op.add_column(sa.Column("merged_into_concept_uid", sa.String(length=36), nullable=True, comment="同义归并目标概念唯一标识"))
        batch_op.add_column(sa.Column("module_code", sa.String(length=128), nullable=True, comment="所属本体业务模块编码"))
        batch_op.add_column(sa.Column("source_doc_uid", sa.String(length=36), nullable=True, comment="来源文档唯一标识"))
        batch_op.add_column(sa.Column("source_clause_fingerprint", sa.String(length=64), nullable=True, comment="来源条款正文指纹"))
    with op.batch_alter_table("kb_concepts") as batch_op:
        batch_op.alter_column("aliases_json", server_default=None)
        batch_op.alter_column("doc_freq", server_default=None)
    op.create_index("idx_kb_concepts_scope_dim_freq", "kb_concepts", ["tenant_id", "kb_id", "dimension", "doc_freq"], unique=False)


def _migrate_stateful_data() -> None:
    """将存量数据幂等迁移至新所有权表结构，无法核实的构建不自动激活。"""
    conn = op.get_bind()
    now_dt = datetime.now(UTC)
    now_ts = int(time.time())

    # 1. kb_pending_lineage_tombstones -> kb_doc_references
    tombstones = (
        conn.execute(
            sa.text(
                "SELECT id, tenant_id, kb_id, target_std_key, target_max_year, declared_by_doc_uid, "
                "rel_type, effective_date, create_time, update_time, create_timestamp, update_timestamp, is_deleted, status "
                "FROM kb_pending_lineage_tombstones",
            ),
        )
        .mappings()
        .all()
    )
    for row in tombstones:
        exists = conn.execute(
            sa.text(
                "SELECT id FROM kb_doc_references WHERE tenant_id = :tenant_id AND kb_id = :kb_id "
                "AND src_doc_uid = :src_doc_uid AND dst_std_key = :dst_std_key AND rel_type = :rel_type",
            ),
            {
                "tenant_id": row["tenant_id"],
                "kb_id": row["kb_id"],
                "src_doc_uid": row["declared_by_doc_uid"],
                "dst_std_key": row["target_std_key"],
                "rel_type": row["rel_type"],
            },
        ).first()
        if exists is None:
            conn.execute(
                sa.text(
                    "INSERT INTO kb_doc_references ("
                    "tenant_id, kb_id, src_doc_uid, src_build_uid, src_node_id, rel_type, dst_doc_uid, "
                    "dst_std_key, dst_clause, target_max_year, effective_date, ref_status, "
                    "create_time, update_time, create_timestamp, update_timestamp, is_deleted, status"
                    ") VALUES ("
                    ":tenant_id, :kb_id, :src_doc_uid, NULL, NULL, :rel_type, NULL, "
                    ":dst_std_key, NULL, :target_max_year, :effective_date, 'ACTIVE', "
                    ":create_time, :update_time, :create_timestamp, :update_timestamp, :is_deleted, :status"
                    ")",
                ),
                {
                    "tenant_id": row["tenant_id"],
                    "kb_id": row["kb_id"],
                    "src_doc_uid": row["declared_by_doc_uid"],
                    "rel_type": row["rel_type"],
                    "dst_std_key": row["target_std_key"],
                    "target_max_year": row["target_max_year"],
                    "effective_date": row["effective_date"],
                    "create_time": row["create_time"] or now_dt,
                    "update_time": row["update_time"] or now_dt,
                    "create_timestamp": row["create_timestamp"] or now_ts,
                    "update_timestamp": row["update_timestamp"] or now_ts,
                    "is_deleted": row["is_deleted"],
                    "status": row["status"],
                },
            )

    # 2. kb_canonical_tags -> kb_concepts
    tags = (
        conn.execute(
            sa.text(
                "SELECT id, tenant_id, kb_id, dimension, canonical_name, aliases_json, doc_freq, merged_into_id, "
                "create_time, update_time, create_timestamp, update_timestamp, is_deleted, status "
                "FROM kb_canonical_tags",
            ),
        )
        .mappings()
        .all()
    )
    tag_id_to_uid: dict[int, str] = {}
    for row in tags:
        c_uid = _deterministic_uid("canonical-tag", row["tenant_id"], row["kb_id"], row["dimension"], row["canonical_name"])
        tag_id_to_uid[int(row["id"])] = c_uid
        c_code = _make_tag_concept_code(str(row["dimension"]), str(row["canonical_name"]))
        exists = conn.execute(
            sa.text(
                "SELECT concept_uid FROM kb_concepts WHERE tenant_id = :tenant_id AND kb_id = :kb_id AND concept_code = :concept_code",
            ),
            {
                "tenant_id": row["tenant_id"],
                "kb_id": row["kb_id"],
                "concept_code": c_code,
            },
        ).first()
        if exists is None:
            aliases_val = _parse_json_value(row["aliases_json"], [])
            conn.execute(
                sa.text(
                    "INSERT INTO kb_concepts ("
                    "concept_uid, tenant_id, kb_id, concept_code, canonical_label, dimension, aliases_json, doc_freq, "
                    "merged_into_concept_uid, module_code, source_doc_uid, source_clause_fingerprint, parent_concept_uid, "
                    "relation_kind, attributes_schema_json, review_status, "
                    "create_time, update_time, create_timestamp, update_timestamp, is_deleted, status"
                    ") VALUES ("
                    ":concept_uid, :tenant_id, :kb_id, :concept_code, :canonical_label, :dimension, :aliases_json, :doc_freq, "
                    "NULL, 'lexicon', NULL, NULL, NULL, "
                    "'is_a', :attributes_schema_json, 'ADVISORY', "
                    ":create_time, :update_time, :create_timestamp, :update_timestamp, :is_deleted, :status"
                    ")",
                ),
                {
                    "concept_uid": c_uid,
                    "tenant_id": row["tenant_id"],
                    "kb_id": row["kb_id"],
                    "concept_code": c_code,
                    "canonical_label": row["canonical_name"],
                    "dimension": row["dimension"],
                    "aliases_json": _to_json_param(conn, aliases_val),
                    "doc_freq": int(row["doc_freq"] or 1),
                    "attributes_schema_json": _to_json_param(conn, {}),
                    "create_time": row["create_time"] or now_dt,
                    "update_time": row["update_time"] or now_dt,
                    "create_timestamp": row["create_timestamp"] or now_ts,
                    "update_timestamp": row["update_timestamp"] or now_ts,
                    "is_deleted": row["is_deleted"],
                    "status": row["status"],
                },
            )
        else:
            tag_id_to_uid[int(row["id"])] = str(exists[0])

    for row in tags:
        merged_id = row["merged_into_id"]
        if merged_id is not None and int(merged_id) in tag_id_to_uid:
            src_uid = tag_id_to_uid[int(row["id"])]
            dst_uid = tag_id_to_uid[int(merged_id)]
            conn.execute(
                sa.text("UPDATE kb_concepts SET merged_into_concept_uid = :dst_uid WHERE concept_uid = :src_uid"),
                {
                    "dst_uid": dst_uid,
                    "src_uid": src_uid,
                },
            )

    # 3. kb_assertions -> kb_ontology_modules + kb_ontology_rules
    assertions = (
        conn.execute(
            sa.text(
                "SELECT assertion_uid, tenant_id, kb_id, doc_uid, doc_version, build_uid, node_id, subject_ref, predicate, "
                "target_concept_uid, all_of_json, except_if_json, evidence_refs_json, review_status, "
                "valid_from, valid_to, system_from, system_to, "
                "create_time, update_time, create_timestamp, update_timestamp, is_deleted, status "
                "FROM kb_assertions",
            ),
        )
        .mappings()
        .all()
    )
    created_modules: set[tuple[str, str]] = set()
    for row in assertions:
        scope_key = (str(row["tenant_id"]), str(row["kb_id"]))
        if scope_key not in created_modules:
            mod_exists = conn.execute(
                sa.text(
                    "SELECT id FROM kb_ontology_modules WHERE tenant_id = :tenant_id AND kb_id = :kb_id AND module_code = 'default'",
                ),
                {
                    "tenant_id": row["tenant_id"],
                    "kb_id": row["kb_id"],
                },
            ).first()
            if mod_exists is None:
                conn.execute(
                    sa.text(
                        "INSERT INTO kb_ontology_modules ("
                        "module_uid, tenant_id, kb_id, module_code, name, description, inherited_kb_ids_json, "
                        "yaml_digest, review_status, revision, "
                        "create_time, update_time, create_timestamp, update_timestamp, is_deleted, status"
                        ") VALUES ("
                        ":module_uid, :tenant_id, :kb_id, 'default', '默认本体模块', '由 PR03 迁移自动初始化', :inherited_kb_ids_json, "
                        "NULL, 'ADVISORY', 1, "
                        ":create_time, :update_time, :create_timestamp, :update_timestamp, 0, 1"
                        ")",
                    ),
                    {
                        "module_uid": _deterministic_uid("ontology-module", row["tenant_id"], row["kb_id"], "default"),
                        "tenant_id": row["tenant_id"],
                        "kb_id": row["kb_id"],
                        "inherited_kb_ids_json": _to_json_param(conn, []),
                        "create_time": now_dt,
                        "update_time": now_dt,
                        "create_timestamp": now_ts,
                        "update_timestamp": now_ts,
                    },
                )
            created_modules.add(scope_key)

        rule_exists = conn.execute(
            sa.text("SELECT id FROM kb_ontology_rules WHERE rule_uid = :rule_uid"),
            {
                "rule_uid": row["assertion_uid"],
            },
        ).first()
        if rule_exists is None:
            all_of_val = _parse_json_value(row["all_of_json"], [])
            except_if_val = _parse_json_value(row["except_if_json"], [])
            evidence_val = _parse_json_value(row["evidence_refs_json"], [])
            conn.execute(
                sa.text(
                    "INSERT INTO kb_ontology_rules ("
                    "rule_uid, tenant_id, kb_id, module_code, process_code, rule_code, doc_uid, doc_version, build_uid, "
                    "node_id, subject_ref, predicate, target_concept_uid, expression_ast_json, all_of_json, except_if_json, "
                    "evidence_refs_json, precedence, overrides_rule_uid, verdict_on_violation, source_clause_fingerprint, "
                    "review_status, valid_from, valid_to, system_from, system_to, "
                    "create_time, update_time, create_timestamp, update_timestamp, is_deleted, status"
                    ") VALUES ("
                    ":rule_uid, :tenant_id, :kb_id, 'default', NULL, NULL, :doc_uid, :doc_version, :build_uid, "
                    ":node_id, :subject_ref, :predicate, :target_concept_uid, NULL, :all_of_json, :except_if_json, "
                    ":evidence_refs_json, 0, NULL, 'BLOCKED', NULL, "
                    ":review_status, :valid_from, :valid_to, :system_from, :system_to, "
                    ":create_time, :update_time, :create_timestamp, :update_timestamp, :is_deleted, :status"
                    ")",
                ),
                {
                    "rule_uid": row["assertion_uid"],
                    "tenant_id": row["tenant_id"],
                    "kb_id": row["kb_id"],
                    "doc_uid": row["doc_uid"],
                    "doc_version": int(row["doc_version"] or 1),
                    "build_uid": row["build_uid"],
                    "node_id": row["node_id"],
                    "subject_ref": row["subject_ref"],
                    "predicate": row["predicate"],
                    "target_concept_uid": row["target_concept_uid"],
                    "all_of_json": _to_json_param(conn, all_of_val),
                    "except_if_json": _to_json_param(conn, except_if_val),
                    "evidence_refs_json": _to_json_param(conn, evidence_val),
                    "review_status": row["review_status"],
                    "valid_from": row["valid_from"],
                    "valid_to": row["valid_to"],
                    "system_from": row["system_from"] or now_dt,
                    "system_to": row["system_to"],
                    "create_time": row["create_time"] or now_dt,
                    "update_time": row["update_time"] or now_dt,
                    "create_timestamp": row["create_timestamp"] or now_ts,
                    "update_timestamp": row["update_timestamp"] or now_ts,
                    "is_deleted": row["is_deleted"],
                    "status": row["status"],
                },
            )

    # 4. 回填 kb_catalogs
    scope_rows = conn.execute(
        sa.text(
            "SELECT DISTINCT tenant_id, kb_id FROM kb_bindings "
            "UNION SELECT DISTINCT tenant_id, kb_id FROM kb_releases "
            "UNION SELECT DISTINCT tenant_id, kb_id FROM kb_documents",
        ),
    ).all()
    for tenant_id, kb_id in scope_rows:
        cat_exists = conn.execute(
            sa.text("SELECT id FROM kb_catalogs WHERE tenant_id = :tenant_id AND kb_id = :kb_id"),
            {
                "tenant_id": tenant_id,
                "kb_id": kb_id,
            },
        ).first()
        if cat_exists is not None:
            continue
        rel_row = conn.execute(
            sa.text(
                "SELECT dependency_lock_json FROM kb_releases WHERE tenant_id = :tenant_id AND kb_id = :kb_id ORDER BY release_version DESC, id DESC LIMIT 1",
            ),
            {
                "tenant_id": tenant_id,
                "kb_id": kb_id,
            },
        ).first()
        dep_lock = _parse_json_value(rel_row[0], {}) if rel_row else {}
        console_meta = dep_lock.get("console_meta") if isinstance(dep_lock, dict) else {}
        if not isinstance(console_meta, dict):
            console_meta = {}
        conn.execute(
            sa.text(
                "INSERT INTO kb_catalogs ("
                "tenant_id, kb_id, name, template_name, embedding_model, ontology_enabled, revision, "
                "create_time, update_time, create_timestamp, update_timestamp, is_deleted, status"
                ") VALUES ("
                ":tenant_id, :kb_id, :name, :template_name, :embedding_model, :ontology_enabled, 1, "
                ":create_time, :update_time, :create_timestamp, :update_timestamp, 0, 1"
                ")",
            ),
            {
                "tenant_id": tenant_id,
                "kb_id": kb_id,
                "name": str(console_meta.get("name") or kb_id),
                "template_name": str(console_meta.get("template_name") or "制度标准解析模板"),
                "embedding_model": str(console_meta.get("embedding_model") or "sparse_local_v1"),
                "ontology_enabled": bool(console_meta.get("ontology_enabled", True)),
                "create_time": now_dt,
                "update_time": now_dt,
                "create_timestamp": now_ts,
                "update_timestamp": now_ts,
            },
        )

    # 5. 回填 kb_doc_versions 与可核实的 kb_active_pointers
    docs = (
        conn.execute(
            sa.text(
                "SELECT tenant_id, kb_id, doc_uid, latest_version, active_version, active_build_uid, lifecycle_status, "
                "doc_sha256, raw_object_key, mime_type, title, effective_date, "
                "create_time, update_time, create_timestamp, update_timestamp, is_deleted, status "
                "FROM kb_documents",
            ),
        )
        .mappings()
        .all()
    )
    for doc in docs:
        ver_exists = conn.execute(
            sa.text(
                "SELECT id FROM kb_doc_versions WHERE tenant_id = :tenant_id AND kb_id = :kb_id AND doc_uid = :doc_uid AND doc_version = :doc_version",
            ),
            {
                "tenant_id": doc["tenant_id"],
                "kb_id": doc["kb_id"],
                "doc_uid": doc["doc_uid"],
                "doc_version": int(doc["latest_version"] or 1),
            },
        ).first()
        if ver_exists is None:
            conn.execute(
                sa.text(
                    "INSERT INTO kb_doc_versions ("
                    "tenant_id, kb_id, doc_uid, doc_version, raw_sha256, raw_object_key, byte_size, mime_type, "
                    "title, effective_date, caller_tags_json, directory_snapshot_json, source_meta_json, "
                    "create_time, update_time, create_timestamp, update_timestamp, is_deleted, status"
                    ") VALUES ("
                    ":tenant_id, :kb_id, :doc_uid, :doc_version, :raw_sha256, :raw_object_key, 0, :mime_type, "
                    ":title, :effective_date, :caller_tags_json, NULL, :source_meta_json, "
                    ":create_time, :update_time, :create_timestamp, :update_timestamp, :is_deleted, :status"
                    ")",
                ),
                {
                    "tenant_id": doc["tenant_id"],
                    "kb_id": doc["kb_id"],
                    "doc_uid": doc["doc_uid"],
                    "doc_version": int(doc["latest_version"] or 1),
                    "raw_sha256": doc["doc_sha256"],
                    "raw_object_key": doc["raw_object_key"],
                    "mime_type": doc["mime_type"],
                    "title": doc["title"],
                    "effective_date": doc["effective_date"],
                    "caller_tags_json": _to_json_param(conn, []),
                    "source_meta_json": _to_json_param(conn, {}),
                    "create_time": doc["create_time"] or now_dt,
                    "update_time": doc["update_time"] or now_dt,
                    "create_timestamp": doc["create_timestamp"] or now_ts,
                    "update_timestamp": doc["update_timestamp"] or now_ts,
                    "is_deleted": doc["is_deleted"],
                    "status": doc["status"],
                },
            )

        # 同时从 kb_doc_builds 回填缺失的历史源版本（如 active_version=1 而 latest_version=2 场景）
        build_versions = (
            conn.execute(
                sa.text(
                    "SELECT DISTINCT doc_version, raw_object_key FROM kb_doc_builds WHERE tenant_id = :tenant_id AND kb_id = :kb_id AND doc_uid = :doc_uid",
                ),
                {
                    "tenant_id": doc["tenant_id"],
                    "kb_id": doc["kb_id"],
                    "doc_uid": doc["doc_uid"],
                },
            )
            .mappings()
            .all()
        )
        for bv in build_versions:
            bv_num = int(bv["doc_version"] or 1)
            bv_exists = conn.execute(
                sa.text(
                    "SELECT id FROM kb_doc_versions WHERE tenant_id = :tenant_id AND kb_id = :kb_id AND doc_uid = :doc_uid AND doc_version = :doc_version",
                ),
                {
                    "tenant_id": doc["tenant_id"],
                    "kb_id": doc["kb_id"],
                    "doc_uid": doc["doc_uid"],
                    "doc_version": bv_num,
                },
            ).first()
            if bv_exists is None:
                conn.execute(
                    sa.text(
                        "INSERT INTO kb_doc_versions ("
                        "tenant_id, kb_id, doc_uid, doc_version, raw_sha256, raw_object_key, byte_size, mime_type, "
                        "title, effective_date, caller_tags_json, directory_snapshot_json, source_meta_json, "
                        "create_time, update_time, create_timestamp, update_timestamp, is_deleted, status"
                        ") VALUES ("
                        ":tenant_id, :kb_id, :doc_uid, :doc_version, :raw_sha256, :raw_object_key, 0, :mime_type, "
                        ":title, :effective_date, :caller_tags_json, NULL, :source_meta_json, "
                        ":create_time, :update_time, :create_timestamp, :update_timestamp, :is_deleted, :status"
                        ")",
                    ),
                    {
                        "tenant_id": doc["tenant_id"],
                        "kb_id": doc["kb_id"],
                        "doc_uid": doc["doc_uid"],
                        "doc_version": bv_num,
                        "raw_sha256": doc["doc_sha256"],
                        "raw_object_key": bv["raw_object_key"] or doc["raw_object_key"],
                        "mime_type": doc["mime_type"],
                        "title": doc["title"],
                        "effective_date": doc["effective_date"],
                        "caller_tags_json": _to_json_param(conn, []),
                        "source_meta_json": _to_json_param(conn, {}),
                        "create_time": doc["create_time"] or now_dt,
                        "update_time": doc["update_time"] or now_dt,
                        "create_timestamp": doc["create_timestamp"] or now_ts,
                        "update_timestamp": doc["update_timestamp"] or now_ts,
                        "is_deleted": doc["is_deleted"],
                        "status": doc["status"],
                    },
                )

        if int(doc["active_version"] or 0) <= 0 or not doc["active_build_uid"] or doc["lifecycle_status"] == "DELETED":
            continue

        build_row = (
            conn.execute(
                sa.text(
                    "SELECT generation, raw_object_key, docpack_object_key, chunk_count FROM kb_doc_builds "
                    "WHERE tenant_id = :tenant_id AND kb_id = :kb_id AND doc_uid = :doc_uid AND build_uid = :build_uid",
                ),
                {
                    "tenant_id": doc["tenant_id"],
                    "kb_id": doc["kb_id"],
                    "doc_uid": doc["doc_uid"],
                    "build_uid": doc["active_build_uid"],
                },
            )
            .mappings()
            .first()
        )
        if build_row is None:
            continue
        has_raw = bool(str(build_row["raw_object_key"] or "").strip())
        has_artifact = int(build_row["chunk_count"] or 0) > 0 or bool(str(build_row["docpack_object_key"] or "").strip())
        if not (has_raw and has_artifact):
            continue

        conn.execute(
            sa.text("UPDATE kb_doc_builds SET build_status = 'PUBLISHED' WHERE build_uid = :build_uid"),
            {
                "build_uid": doc["active_build_uid"],
            },
        )
        ptr_exists = conn.execute(
            sa.text(
                "SELECT id FROM kb_active_pointers WHERE tenant_id = :tenant_id AND kb_id = :kb_id AND doc_uid = :doc_uid AND generation = :generation",
            ),
            {
                "tenant_id": doc["tenant_id"],
                "kb_id": doc["kb_id"],
                "doc_uid": doc["doc_uid"],
                "generation": int(build_row["generation"] or 1),
            },
        ).first()
        if ptr_exists is None:
            conn.execute(
                sa.text(
                    "INSERT INTO kb_active_pointers ("
                    "tenant_id, kb_id, doc_uid, generation, active_build_uid, active_doc_version, expected_doc_version, "
                    "release_code, published_at, revision, "
                    "create_time, update_time, create_timestamp, update_timestamp, is_deleted, status"
                    ") VALUES ("
                    ":tenant_id, :kb_id, :doc_uid, :generation, :active_build_uid, :active_doc_version, :expected_doc_version, "
                    "NULL, :published_at, 1, "
                    ":create_time, :update_time, :create_timestamp, :update_timestamp, 0, 1"
                    ")",
                ),
                {
                    "tenant_id": doc["tenant_id"],
                    "kb_id": doc["kb_id"],
                    "doc_uid": doc["doc_uid"],
                    "generation": int(build_row["generation"] or 1),
                    "active_build_uid": doc["active_build_uid"],
                    "active_doc_version": int(doc["active_version"]),
                    "expected_doc_version": int(doc["latest_version"] or doc["active_version"]),
                    "published_at": doc["update_time"] or now_dt,
                    "create_time": doc["create_time"] or now_dt,
                    "update_time": doc["update_time"] or now_dt,
                    "create_timestamp": doc["create_timestamp"] or now_ts,
                    "update_timestamp": doc["update_timestamp"] or now_ts,
                },
            )


def upgrade() -> None:
    """执行 PR03 增量迁移：建表、扩展约束、迁移存量数据并退场 3 张旧表。"""
    _create_new_tables()
    _alter_existing_tables()
    _migrate_stateful_data()

    op.drop_table("kb_pending_lineage_tombstones")
    op.drop_table("kb_canonical_tags")
    op.drop_table("kb_assertions")


def downgrade() -> None:
    """回滚 PR03 结构变更并重建 3 张旧表骨架（数据恢复须使用升级前备份快照）。"""
    op.create_table(
        "kb_assertions",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("assertion_uid", sa.String(length=36), nullable=False, comment="断言全局唯一标识（UUIDv5）"),
        sa.Column("tenant_id", sa.String(length=64), nullable=False, comment="租户标识"),
        sa.Column("kb_id", sa.String(length=64), nullable=False, comment="知识库标识"),
        sa.Column("doc_uid", sa.String(length=36), nullable=False, comment="来源文档唯一标识"),
        sa.Column("doc_version", sa.Integer(), nullable=False, comment="来源文档版本号"),
        sa.Column("build_uid", sa.String(length=36), nullable=False, comment="来源构建唯一标识"),
        sa.Column("node_id", sa.String(length=64), nullable=True, comment="来源文档条款节点标识"),
        sa.Column("subject_ref", sa.String(length=256), nullable=False, comment="断言主语条款或对象引用"),
        sa.Column("predicate", sa.String(length=64), nullable=False, comment="断言谓词（如 APPLIES_TO）"),
        sa.Column("target_concept_uid", sa.String(length=36), nullable=False, comment="目标受控概念唯一标识"),
        sa.Column("all_of_json", _JSON_VARIANT, nullable=False, comment="适用必要条件交集列表"),
        sa.Column("except_if_json", _JSON_VARIANT, nullable=False, comment="显式例外排除条件列表"),
        sa.Column("evidence_refs_json", _JSON_VARIANT, nullable=False, comment="支撑断言的原文证据引用列表"),
        sa.Column("review_status", sa.String(length=32), nullable=False, comment="断言审核状态"),
        sa.Column("valid_from", sa.DateTime(timezone=True), nullable=True, comment="业务有效时间起点（左闭）"),
        sa.Column("valid_to", sa.DateTime(timezone=True), nullable=True, comment="业务有效时间终点（右开）"),
        sa.Column("system_from", sa.DateTime(timezone=True), nullable=False, comment="系统记录时间起点（左闭）"),
        sa.Column("system_to", sa.DateTime(timezone=True), nullable=True, comment="系统记录时间终点（右开）"),
        *_audit_columns(),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("assertion_uid", name="uq_kb_assertions_assertion_uid"),
        comment="领域本体条件适用性断言与双时态版本表",
    )
    op.create_index("idx_kb_assertions_scope_concept_review", "kb_assertions", ["tenant_id", "kb_id", "target_concept_uid", "review_status"], unique=False)
    op.create_index("idx_kb_assertions_scope_doc_ver", "kb_assertions", ["tenant_id", "kb_id", "doc_uid", "doc_version"], unique=False)

    op.create_table(
        "kb_canonical_tags",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.String(length=64), nullable=False, comment="租户标识"),
        sa.Column("kb_id", sa.String(length=64), nullable=False, comment="知识库标识"),
        sa.Column("dimension", sa.String(length=32), nullable=False, comment="标签维度"),
        sa.Column("canonical_name", sa.String(length=128), nullable=False, comment="标准标签规范名"),
        sa.Column("aliases_json", _JSON_VARIANT, nullable=False, comment="同义别名列表"),
        sa.Column("doc_freq", sa.Integer(), nullable=False, comment="文档出现频次"),
        sa.Column("merged_into_id", sa.BigInteger(), nullable=True, comment="异步同义归并目标标签主键 ID"),
        *_audit_columns(),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("tenant_id", "kb_id", "dimension", "canonical_name", name="uq_kb_canonical_tags_scope_dim_name"),
        comment="动态标准标签池表",
    )
    op.create_index("idx_kb_canonical_tags_scope_dim_freq", "kb_canonical_tags", ["tenant_id", "kb_id", "dimension", "doc_freq"], unique=False)

    op.create_table(
        "kb_pending_lineage_tombstones",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.String(length=64), nullable=False, comment="租户标识"),
        sa.Column("kb_id", sa.String(length=64), nullable=False, comment="知识库标识"),
        sa.Column("target_std_key", sa.String(length=128), nullable=False, comment="被废止或修订的旧标准归一化键"),
        sa.Column("target_max_year", sa.SmallInteger(), nullable=True, comment="隔代缺环拦截高水位年份"),
        sa.Column("declared_by_doc_uid", sa.String(length=36), nullable=False, comment="声明废止或修订的新文档唯一标识"),
        sa.Column("rel_type", sa.String(length=24), nullable=False, comment="血缘关系类型（SUPERSEDES/AMENDS）"),
        sa.Column("effective_date", sa.Date(), nullable=True, comment="废止或修订生效日期"),
        *_audit_columns(),
        sa.PrimaryKeyConstraint("id"),
        comment="待决废止与修订墓碑表",
    )
    op.create_index("idx_kb_pending_tombstones_lookup", "kb_pending_lineage_tombstones", ["tenant_id", "kb_id", "target_std_key"], unique=False)

    op.drop_index("idx_kb_concepts_scope_dim_freq", table_name="kb_concepts")
    with op.batch_alter_table("kb_concepts") as batch_op:
        batch_op.drop_column("source_clause_fingerprint")
        batch_op.drop_column("source_doc_uid")
        batch_op.drop_column("module_code")
        batch_op.drop_column("merged_into_concept_uid")
        batch_op.drop_column("doc_freq")
        batch_op.drop_column("aliases_json")
        batch_op.drop_column("dimension")

    op.drop_index("idx_kb_outbox_target_status_retry", table_name="kb_outbox_events")
    with op.batch_alter_table("kb_outbox_events") as batch_op:
        batch_op.drop_column("last_error")
        batch_op.drop_column("next_retry_at")
        batch_op.drop_column("target_status")

    conn = op.get_bind()
    # 回滚前先清理多构建历史重复行并补齐 NULL build_uid，确保约束恢复不因脏数据崩溃。
    conn.execute(
        sa.text(
            "DELETE FROM kb_doc_builds WHERE id NOT IN (  SELECT MAX(id) FROM kb_doc_builds   GROUP BY tenant_id, kb_id, doc_uid, doc_version, generation)",
        ),
    )
    conn.execute(
        sa.text(
            "UPDATE kb_ingest_runs SET build_uid = 'legacy-' || SUBSTR(run_uid, 1, 29) WHERE build_uid IS NULL",
        ),
    )

    op.drop_index("idx_kb_doc_builds_scope_doc_ver_gen", table_name="kb_doc_builds")
    with op.batch_alter_table("kb_doc_builds") as batch_op:
        batch_op.drop_constraint("uq_kb_doc_builds_run_epoch", type_="unique")
        batch_op.drop_column("build_status")
        batch_op.drop_column("release_code")
        batch_op.drop_column("run_epoch")
        batch_op.drop_column("run_uid")
        batch_op.create_unique_constraint("uq_kb_doc_builds_scope_doc_ver_gen", ["tenant_id", "kb_id", "doc_uid", "doc_version", "generation"])

    op.drop_index("uq_kb_ingest_runs_active_target", table_name="kb_ingest_runs")
    with op.batch_alter_table("kb_ingest_runs") as batch_op:
        batch_op.drop_column("revision")
        batch_op.drop_column("parent_run_uid")
        batch_op.drop_column("superseded_by_run_uid")
        batch_op.drop_column("warnings_json")
        batch_op.drop_column("outcome")
        batch_op.drop_column("crash_count")
        batch_op.drop_column("next_retry_at")
        batch_op.drop_column("lease_expires_at")
        batch_op.drop_column("heartbeat_time")
        batch_op.drop_column("worker_owner")
        batch_op.drop_column("plan_digest")
        batch_op.alter_column("build_uid", existing_type=sa.String(length=36), nullable=False)

    with op.batch_alter_table("kb_doc_references") as batch_op:
        batch_op.drop_column("effective_date")
        batch_op.drop_column("target_max_year")

    with op.batch_alter_table("kb_documents") as batch_op:
        batch_op.drop_column("revision")
        batch_op.drop_column("directory_uid")

    for table_name in (
        "kb_qos_policies",
        "kb_ontology_golden_cases",
        "kb_ontology_audits",
        "kb_ontology_rules",
        "kb_ontology_processes",
        "kb_ontology_links",
        "kb_ontology_modules",
        "kb_active_pointers",
        "kb_ingest_submissions",
        "kb_doc_versions",
        "kb_directories",
        "kb_catalogs",
        "kb_audit_logs",
        "kb_credentials",
    ):
        op.drop_table(table_name)
