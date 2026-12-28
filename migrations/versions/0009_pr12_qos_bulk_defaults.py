# -*- coding: utf-8 -*-
# @Time    : 2026-12-28 18:00:00
# @Author  : yangyuexiong
# @File    : 0009_pr12_qos_bulk_defaults.py
"""PR12 将系统默认 QoS 批量配额从硬编码 1/4 收敛为实际空闲容量 idle_quota。"""

import sqlalchemy as sa
from alembic import op

revision = "0009"
down_revision = "0008"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """仅更新未被人工修改过的旧系统默认行，使其日夜配额等于 total - reserved_p0 - reserved_p1。"""
    op.execute(
        sa.text(
            """
            UPDATE kb_qos_policies
            SET day_bulk_quota = total_weight_capacity - reserved_p0_weight - reserved_p1_weight,
                night_bulk_quota = total_weight_capacity - reserved_p0_weight - reserved_p1_weight
            WHERE updated_by = 'system'
              AND revision = 1
              AND day_bulk_quota = 1
              AND night_bulk_quota = 4
            """,
        ),
    )


def downgrade() -> None:
    """恢复旧版本系统默认配额数值，仅作用于仍保持系统默认标识的行。"""
    op.execute(
        sa.text(
            """
            UPDATE kb_qos_policies
            SET day_bulk_quota = 1,
                night_bulk_quota = 4
            WHERE updated_by = 'system'
              AND revision = 1
              AND day_bulk_quota = total_weight_capacity - reserved_p0_weight - reserved_p1_weight
              AND night_bulk_quota = total_weight_capacity - reserved_p0_weight - reserved_p1_weight
            """,
        ),
    )
