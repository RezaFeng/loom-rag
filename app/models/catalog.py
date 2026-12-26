# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 18:15:00
# @Author  : yangyuexiong
# @File    : catalog.py
"""知识库目录元数据与树形目录结构 ORM 模型定义。"""

import sqlalchemy as sa
from sqlalchemy import JSON, Boolean, Index, Integer, String, UniqueConstraint
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import CustomBaseModel

JSON_VARIANT = JSON().with_variant(JSONB(), "postgresql")


class KbCatalog(CustomBaseModel):
    """知识库目录元数据与配置归属模型。"""

    __table_name__ = "catalogs"
    __table_args__ = (
        UniqueConstraint("tenant_id", "kb_id", name="uq_kb_catalogs_scope"),
        {
            "comment": "知识库目录元数据表",
            "postgresql_with": {
                "fillfactor": "80",
            },
        },
    )

    tenant_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="租户标识")
    kb_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="知识库标识")
    name: Mapped[str] = mapped_column(String(256), nullable=False, comment="知识库展示名称")
    template_name: Mapped[str] = mapped_column(String(128), nullable=False, default="制度标准解析模板", comment="初始化解析模板名称")
    embedding_model: Mapped[str] = mapped_column(String(128), nullable=False, default="sparse_local_v1", comment="知识库默认向量模型名称")
    ontology_enabled: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=True,
        server_default=sa.true(),
        comment="是否启用可执行本体能力",
    )
    revision: Mapped[int] = mapped_column(Integer, nullable=False, default=1, comment="目录元数据 CAS 乐观锁修订号")


class KbDirectory(CustomBaseModel):
    """知识库受控树形目录节点模型（支持 revision CAS 并发保护与无环校验）。"""

    __table_name__ = "directories"
    __table_args__ = (
        UniqueConstraint("tenant_id", "kb_id", "directory_uid", name="uq_kb_directories_scope_uid"),
        Index("idx_kb_directories_scope_parent", "tenant_id", "kb_id", "parent_directory_uid"),
        {
            "comment": "知识库受控树形目录节点表",
        },
    )

    tenant_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="租户标识")
    kb_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="知识库标识")
    directory_uid: Mapped[str] = mapped_column(String(64), nullable=False, comment="目录节点唯一标识")
    parent_directory_uid: Mapped[str | None] = mapped_column(String(64), nullable=True, comment="父目录节点唯一标识（根节点为空）")
    name: Mapped[str] = mapped_column(String(128), nullable=False, comment="目录展示名称")
    default_tags_json: Mapped[list[str]] = mapped_column(
        JSON_VARIANT,
        nullable=False,
        default=list,
        comment="目录下文档继承的默认标准标签列表",
    )
    sort_order: Mapped[int] = mapped_column(Integer, nullable=False, default=0, comment="同级目录排序序号")
    revision: Mapped[int] = mapped_column(Integer, nullable=False, default=1, comment="目录节点 CAS 乐观锁修订号")


__all__ = [
    "KbCatalog",
    "KbDirectory",
]
