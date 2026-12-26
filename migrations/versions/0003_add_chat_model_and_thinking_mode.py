# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 13:30:00
# @Author  : yangyuexiong
# @File    : 0003_add_chat_model_and_thinking_mode.py
"""为个人对话会话表与轮次表新增模型选择（llm_model）与六档思考模式（thinking_mode）字段。"""

import sqlalchemy as sa
from alembic import op

revision = "0003"
down_revision = "0002"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """在 kb_chat_sessions 与 kb_chat_turns 上补充 llm_model 与 thinking_mode 列。"""
    op.add_column(
        "kb_chat_sessions",
        sa.Column("llm_model", sa.String(length=128), nullable=True, comment="会话选定的大模型标识"),
    )
    op.add_column(
        "kb_chat_sessions",
        sa.Column("thinking_mode", sa.String(length=16), nullable=False, server_default="auto", comment="思考模式"),
    )
    op.add_column(
        "kb_chat_turns",
        sa.Column("thinking_mode", sa.String(length=16), nullable=False, server_default="auto", comment="本轮思考模式快照"),
    )


def downgrade() -> None:
    """回滚移除 llm_model 与 thinking_mode 列。"""
    with op.batch_alter_table("kb_chat_turns") as batch_op:
        batch_op.drop_column("thinking_mode")
    with op.batch_alter_table("kb_chat_sessions") as batch_op:
        batch_op.drop_column("thinking_mode")
        batch_op.drop_column("llm_model")
