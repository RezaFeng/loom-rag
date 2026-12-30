# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:10:00
# @Author  : yangyuexiong
# @File    : taxonomy.py
"""结构化表格元数据 ORM 模型定义。"""

from typing import Any

from sqlalchemy import JSON, Index, Integer, String, Text, UniqueConstraint
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import CustomBaseModel

JSON_VARIANT = JSON().with_variant(JSONB(), "postgresql")


class KbTableMeta(CustomBaseModel):
    """结构化表格目录与 Parquet 明细索引元数据模型。"""

    __table_name__ = "tables_meta"
    __table_args__ = (
        UniqueConstraint("table_uid", name="uq_kb_tables_meta_table_uid"),
        Index("idx_kb_tables_meta_scope_doc_ver", "tenant_id", "kb_id", "doc_uid", "doc_version"),
        Index("idx_kb_tables_meta_build_uid", "build_uid"),
        Index("idx_kb_tables_meta_scope_build", "tenant_id", "kb_id", "build_uid"),
        Index("idx_kb_tables_meta_parquet_key", "parquet_object_key"),
        {
            "comment": "结构化表格目录与 Parquet 索引元数据表",
        },
    )

    table_uid: Mapped[str] = mapped_column(String(36), nullable=False, comment="表格全局唯一标识（UUIDv7）")
    tenant_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="租户标识")
    kb_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="知识库标识")
    doc_uid: Mapped[str] = mapped_column(String(36), nullable=False, comment="所属文档唯一标识")
    doc_version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, comment="所属文档版本号")
    build_uid: Mapped[str] = mapped_column(String(36), nullable=False, comment="所属构建唯一标识")
    table_title: Mapped[str | None] = mapped_column(Text, nullable=True, comment="表格标题")
    kv_context_json: Mapped[dict[str, Any] | None] = mapped_column(
        JSON_VARIANT,
        nullable=True,
        comment="表格上方剥离的设备或站所 KV 上下文",
    )
    schema_json: Mapped[dict[str, Any]] = mapped_column(
        JSON_VARIANT,
        nullable=False,
        default=dict,
        comment="表格列名、清洗类型与原始中文列名映射",
    )
    row_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0, comment="表格有效数据行数")
    parquet_object_key: Mapped[str] = mapped_column(Text, nullable=False, comment="Parquet 明细对象存储键")


__all__ = [
    "KbTableMeta",
]
