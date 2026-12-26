# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 19:15:00
# @Author  : yangyuexiong
# @File    : 0006_pr04_canonical_state_defaults.py
"""PR04 规范状态默认值与存量旧状态收敛迁移：退役 INGESTING/PENDING/DEGRADED 并收紧活动任务唯一索引。"""

import sqlalchemy as sa
from alembic import op

revision = "0006"
down_revision = "0005"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """将存量旧状态收敛为规范状态，并重建不含 PENDING 的活动任务部分唯一索引。"""
    conn = op.get_bind()

    # 1. 收敛存量文档生命周期 INGESTING -> ACTIVE（已有生效版本）或 DRAFT（尚未发布）。
    conn.execute(
        sa.text(
            "UPDATE kb_documents SET lifecycle_status = 'ACTIVE' WHERE lifecycle_status = 'INGESTING' AND active_version > 0",
        ),
    )
    conn.execute(
        sa.text(
            "UPDATE kb_documents SET lifecycle_status = 'DRAFT' WHERE lifecycle_status = 'INGESTING'",
        ),
    )

    # 2. 收敛存量任务运行态 PENDING -> QUEUED，DEGRADED -> SUCCEEDED（独立记录 outcome='DEGRADED'）。
    conn.execute(
        sa.text(
            "UPDATE kb_ingest_runs SET run_status = 'QUEUED' WHERE run_status = 'PENDING'",
        ),
    )
    conn.execute(
        sa.text(
            "UPDATE kb_ingest_runs SET run_status = 'SUCCEEDED', outcome = COALESCE(outcome, 'DEGRADED') WHERE run_status = 'DEGRADED'",
        ),
    )

    # 3. 重建活动任务部分唯一索引，彻底移除已退役的 PENDING 状态。
    op.drop_index("uq_kb_ingest_runs_active_target", table_name="kb_ingest_runs")
    op.create_index(
        "uq_kb_ingest_runs_active_target",
        "kb_ingest_runs",
        ["tenant_id", "kb_id", "doc_uid", "doc_version", "generation", "plan_digest"],
        unique=True,
        postgresql_where=sa.text("run_status IN ('QUEUED', 'RUNNING', 'RETRY_WAIT')"),
        sqlite_where=sa.text("run_status IN ('QUEUED', 'RUNNING', 'RETRY_WAIT')"),
    )


def downgrade() -> None:
    """回退活动任务部分唯一索引至 PR03 过渡定义（已收敛的数据保留规范状态，避免破坏既有记录）。"""
    op.drop_index("uq_kb_ingest_runs_active_target", table_name="kb_ingest_runs")
    op.create_index(
        "uq_kb_ingest_runs_active_target",
        "kb_ingest_runs",
        ["tenant_id", "kb_id", "doc_uid", "doc_version", "generation", "plan_digest"],
        unique=True,
        postgresql_where=sa.text("run_status IN ('QUEUED', 'PENDING', 'RUNNING', 'RETRY_WAIT')"),
        sqlite_where=sa.text("run_status IN ('QUEUED', 'PENDING', 'RUNNING', 'RETRY_WAIT')"),
    )
