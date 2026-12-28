# -*- coding: utf-8 -*-
# @Time    : 2026-12-28 12:00:00
# @Author  : yangyuexiong
# @File    : 0008_pr14_drop_kb_doc_chunks.py
"""PR14 退役 PostgreSQL kb_doc_chunks 全文切块表（冷原文统一由 RustFS DocPack 承载，热检索统一由 OpenSearch 承载）。"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0008"
down_revision = "0007"
branch_labels = None
depends_on = None

JSON_VARIANT = sa.JSON().with_variant(postgresql.JSONB(), "postgresql")


def upgrade() -> None:
    """删除 kb_doc_chunks 索引及数据表。"""
    op.drop_index("idx_kb_doc_chunks_tenant_chunk", table_name="kb_doc_chunks")
    op.drop_index("idx_kb_doc_chunks_doc_build", table_name="kb_doc_chunks")
    op.drop_index("idx_kb_doc_chunks_scope_build", table_name="kb_doc_chunks")
    op.drop_table("kb_doc_chunks")


def downgrade() -> None:
    """按 0001 基线重建 kb_doc_chunks 表与索引（供极端回退恢复使用）。"""
    op.create_table(
        "kb_doc_chunks",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False, comment="主键ID"),
        sa.Column("tenant_id", sa.String(length=64), nullable=False, comment="租户标识"),
        sa.Column("kb_id", sa.String(length=64), nullable=False, comment="知识库标识"),
        sa.Column("doc_uid", sa.String(length=36), nullable=False, comment="关联文档唯一标识"),
        sa.Column("doc_version", sa.Integer(), nullable=False, comment="文档版本号"),
        sa.Column("build_uid", sa.String(length=36), nullable=False, comment="构建唯一标识"),
        sa.Column("chunk_uid", sa.String(length=36), nullable=False, comment="切块全局唯一标识（UUIDv5）"),
        sa.Column("chunk_index", sa.Integer(), nullable=False, comment="文档内切块顺序索引"),
        sa.Column("node_id", sa.String(length=64), nullable=False, comment="来源 DOM 节点标识"),
        sa.Column("parent_node_id", sa.String(length=64), nullable=True, comment="来源 DOM 父节点标识"),
        sa.Column("doc_title", sa.Text(), nullable=False, comment="所属文档标题"),
        sa.Column("doc_series", sa.String(length=128), nullable=True, comment="所属文档标准或系列编号"),
        sa.Column("doc_year", sa.SmallInteger(), nullable=True, comment="所属文档发布年份"),
        sa.Column("heading_path", JSON_VARIANT, nullable=False, comment="祖先章节标题路径列表"),
        sa.Column("page_no", sa.Integer(), nullable=False, comment="切块起始页码（从 1 开始）"),
        sa.Column("bbox_precision", sa.String(length=32), nullable=False, comment="版面坐标定位精度等级"),
        sa.Column("bbox_json", JSON_VARIANT, nullable=True, comment="版面边界框坐标及溯源信息"),
        sa.Column("content_layer", sa.String(length=32), nullable=False, comment="切块所属统一文档内容层级"),
        sa.Column("content_text", sa.Text(), nullable=False, comment="用于检索与展示的标准化切块正文"),
        sa.Column("raw_text", sa.Text(), nullable=True, comment="未拼接标题路径的原始文本"),
        sa.Column("kv_header", sa.Text(), nullable=True, comment="表格或结构化段落前置 KV 上下文头"),
        sa.Column("tags_json", JSON_VARIANT, nullable=False, comment="切块关联标准标签列表"),
        sa.Column("token_count", sa.Integer(), nullable=False, comment="切块估算 Token 数量"),
        sa.Column("token_vector_json", JSON_VARIANT, nullable=False, comment="切块轻量稀疏词项权重向量"),
        sa.Column("content_hash", sa.String(length=64), nullable=False, comment="切块内容 SHA-256 摘要"),
        sa.Column("create_time", sa.DateTime(), nullable=False, comment="创建时间"),
        sa.Column("update_time", sa.DateTime(), nullable=False, comment="更新时间"),
        sa.Column("remark", sa.String(length=255), nullable=True, comment="备注"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("chunk_uid", name="uq_kb_doc_chunks_chunk_uid"),
        comment="文档多代际构建切块持久化表",
    )
    op.create_index("idx_kb_doc_chunks_scope_build", "kb_doc_chunks", ["tenant_id", "kb_id", "build_uid"])
    op.create_index("idx_kb_doc_chunks_doc_build", "kb_doc_chunks", ["tenant_id", "doc_uid", "build_uid"])
    op.create_index("idx_kb_doc_chunks_tenant_chunk", "kb_doc_chunks", ["tenant_id", "chunk_uid"])
