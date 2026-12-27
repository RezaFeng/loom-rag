# -*- coding: utf-8 -*-
# @Time    : 2026-12-27 00:50:00
# @Author  : yangyuexiong
# @File    : 0007_pr09_binding_backfill_fields.py
"""PR09 为 kb_bindings 增加双代际回填与安全回滚追踪字段。"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0007"
down_revision = "0006"
branch_labels = None
depends_on = None

JSON_VARIANT = sa.JSON().with_variant(postgresql.JSONB(), "postgresql")


def upgrade() -> None:
    """为 kb_bindings 新增 previous_generation、backfill_generation、target_release_code 与 backfill_watermark_json。"""
    op.add_column(
        "kb_bindings",
        sa.Column("previous_generation", sa.Integer(), nullable=True, comment="上一生效索引代际号（用于安全回滚）"),
    )
    op.add_column(
        "kb_bindings",
        sa.Column("backfill_generation", sa.Integer(), nullable=True, comment="正在后台回填的目标索引代际号"),
    )
    op.add_column(
        "kb_bindings",
        sa.Column("target_release_code", sa.String(length=128), nullable=True, comment="正在回填的目标发布编码"),
    )
    op.add_column(
        "kb_bindings",
        sa.Column("backfill_watermark_json", JSON_VARIANT, nullable=True, comment="代际回填源快照与增量水位记录"),
    )


def downgrade() -> None:
    """移除 kb_bindings 双代际回填追踪列。"""
    op.drop_column("kb_bindings", "backfill_watermark_json")
    op.drop_column("kb_bindings", "target_release_code")
    op.drop_column("kb_bindings", "backfill_generation")
    op.drop_column("kb_bindings", "previous_generation")
