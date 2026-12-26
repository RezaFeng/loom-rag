# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:10:00
# @Author  : yangyuexiong
# @File    : ontology.py
"""领域本体受控概念、资产实体与双时态适用性断言 ORM 模型定义。"""

from datetime import datetime
from typing import Any

from sqlalchemy import JSON, Index, Integer, String, UniqueConstraint
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.core.enums import ConceptRelationType, OntologyReviewStatus
from app.models.base import CustomBaseModel, ShanghaiDateTime, shanghai_now

JSON_VARIANT = JSON().with_variant(JSONB(), "postgresql")


class KbConcept(CustomBaseModel):
    """领域本体受控概念与层级模型。"""

    __table_name__ = "concepts"
    __table_args__ = (
        UniqueConstraint("concept_uid", name="uq_kb_concepts_concept_uid"),
        UniqueConstraint("tenant_id", "kb_id", "concept_code", name="uq_kb_concepts_scope_code"),
        Index("idx_kb_concepts_scope_parent", "tenant_id", "kb_id", "parent_concept_uid"),
        {
            "comment": "领域本体受控概念与层级表",
        },
    )

    concept_uid: Mapped[str] = mapped_column(String(36), nullable=False, comment="概念全局唯一标识（UUIDv7）")
    tenant_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="租户标识")
    kb_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="知识库标识")
    concept_code: Mapped[str] = mapped_column(String(128), nullable=False, comment="概念编码")
    canonical_label: Mapped[str] = mapped_column(String(256), nullable=False, comment="概念规范名称")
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


class KbAssertion(CustomBaseModel):
    """领域本体条件适用性断言与双时态版本模型。"""

    __table_name__ = "assertions"
    __table_args__ = (
        UniqueConstraint("assertion_uid", name="uq_kb_assertions_assertion_uid"),
        Index("idx_kb_assertions_scope_concept_review", "tenant_id", "kb_id", "target_concept_uid", "review_status"),
        Index("idx_kb_assertions_scope_doc_ver", "tenant_id", "kb_id", "doc_uid", "doc_version"),
        {
            "comment": "领域本体条件适用性断言与双时态版本表",
        },
    )

    assertion_uid: Mapped[str] = mapped_column(String(36), nullable=False, comment="断言全局唯一标识（UUIDv5）")
    tenant_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="租户标识")
    kb_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="知识库标识")
    doc_uid: Mapped[str] = mapped_column(String(36), nullable=False, comment="来源文档唯一标识")
    doc_version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, comment="来源文档版本号")
    build_uid: Mapped[str] = mapped_column(String(36), nullable=False, comment="来源构建唯一标识")
    node_id: Mapped[str | None] = mapped_column(String(64), nullable=True, comment="来源文档条款节点标识")
    subject_ref: Mapped[str] = mapped_column(String(256), nullable=False, comment="断言主语条款或对象引用")
    predicate: Mapped[str] = mapped_column(String(64), nullable=False, comment="断言谓词（如 APPLIES_TO）")
    target_concept_uid: Mapped[str] = mapped_column(String(36), nullable=False, comment="目标受控概念唯一标识")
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
        comment="支撑断言的原文证据引用列表",
    )
    review_status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default=OntologyReviewStatus.CANDIDATE.value,
        comment="断言审核状态",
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
