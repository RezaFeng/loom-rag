# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:10:00
# @Author  : yangyuexiong
# @File    : lineage.py
"""跨文档引用关系边与待决废止墓碑 ORM 模型定义。"""

from datetime import date

from sqlalchemy import Date, Index, SmallInteger, String
from sqlalchemy.orm import Mapped, mapped_column

from app.core.enums import DocReferenceStatus
from app.models.base import CustomBaseModel


class KbDocReference(CustomBaseModel):
    """跨文档与跨条款强类型关系边模型。"""

    __table_name__ = "doc_references"
    __table_args__ = (
        Index("idx_kb_doc_references_src", "tenant_id", "kb_id", "src_doc_uid", "rel_type", "ref_status"),
        Index("idx_kb_doc_references_dst", "tenant_id", "kb_id", "dst_doc_uid", "rel_type", "ref_status"),
        Index("idx_kb_doc_references_dst_std_key", "tenant_id", "kb_id", "dst_std_key"),
        {
            "comment": "跨文档与跨条款强类型关系边表",
        },
    )

    tenant_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="租户标识")
    kb_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="知识库标识")
    src_doc_uid: Mapped[str] = mapped_column(String(36), nullable=False, comment="源文档唯一标识")
    src_build_uid: Mapped[str | None] = mapped_column(String(36), nullable=True, comment="源文档构建唯一标识")
    src_node_id: Mapped[str | None] = mapped_column(String(64), nullable=True, comment="源文档条款节点标识")
    rel_type: Mapped[str] = mapped_column(String(24), nullable=False, comment="关系类型（CITES/AMENDS/SUPERSEDES）")
    dst_doc_uid: Mapped[str | None] = mapped_column(String(36), nullable=True, comment="目标文档唯一标识（已入库时绑定）")
    dst_std_key: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="目标标准号归一化键（支持延迟解析）")
    dst_clause: Mapped[str | None] = mapped_column(String(64), nullable=True, comment="目标条款号")
    ref_status: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        default=DocReferenceStatus.ACTIVE.value,
        comment="关系状态（ACTIVE/INACTIVE）",
    )


class KbPendingLineageTombstone(CustomBaseModel):
    """待决废止与修订墓碑模型（防止乱序入库复活旧版文档）。"""

    __table_name__ = "pending_lineage_tombstones"
    __table_args__ = (
        Index("idx_kb_pending_tombstones_lookup", "tenant_id", "kb_id", "target_std_key"),
        {
            "comment": "待决废止与修订墓碑表",
        },
    )

    tenant_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="租户标识")
    kb_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="知识库标识")
    target_std_key: Mapped[str] = mapped_column(String(128), nullable=False, comment="被废止或修订的旧标准归一化键")
    target_max_year: Mapped[int | None] = mapped_column(SmallInteger, nullable=True, comment="隔代缺环拦截高水位年份")
    declared_by_doc_uid: Mapped[str] = mapped_column(String(36), nullable=False, comment="声明废止或修订的新文档唯一标识")
    rel_type: Mapped[str] = mapped_column(String(24), nullable=False, comment="血缘关系类型（SUPERSEDES/AMENDS）")
    effective_date: Mapped[date | None] = mapped_column(Date, nullable=True, comment="废止或修订生效日期")
