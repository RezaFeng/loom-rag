# -*- coding: utf-8 -*-
# @Time    : 2026-12-25 17:02:00
# @Author  : yangyuexiong
# @File    : 0002_add_chat_sessions_and_turns.py
"""新增个人知识库对话会话表（kb_chat_sessions）与轮次表（kb_chat_turns）。"""

import sqlalchemy as sa
from alembic import op

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """创建 kb_chat_sessions 与 kb_chat_turns 及其索引。"""
    op.create_table(
        "kb_chat_sessions",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("session_uid", sa.String(length=36), nullable=False, comment="会话全局唯一标识（UUIDv7）"),
        sa.Column("tenant_id", sa.String(length=64), nullable=False, comment="租户标识"),
        sa.Column("kb_id", sa.String(length=64), nullable=False, comment="当前绑定的知识库标识"),
        sa.Column("title", sa.String(length=256), nullable=False, server_default="新对话", comment="会话标题"),
        sa.Column("engine_mode", sa.String(length=32), nullable=False, server_default="mcp_agent", comment="默认问答引擎模式（mcp_agent/rag）"),
        sa.Column("profile", sa.String(length=64), nullable=False, server_default="default", comment="默认检索 Profile"),
        sa.Column("thinking_enabled", sa.Boolean(), nullable=False, server_default=sa.true(), comment="是否开启深度思考"),
        sa.Column("include_abolished", sa.Boolean(), nullable=False, server_default=sa.false(), comment="是否允许检索已废止文档"),
        sa.Column("archived", sa.Boolean(), nullable=False, server_default=sa.false(), comment="是否已归档"),
        sa.Column("create_time", sa.DateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", sa.DateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("create_timestamp", sa.BigInteger(), nullable=False, comment="创建时间戳"),
        sa.Column("update_timestamp", sa.BigInteger(), nullable=False, comment="更新时间戳"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识（0未删除，1已删除）"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="通用状态（1启用，0停用）"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("session_uid", name="uq_kb_chat_sessions_session_uid"),
        comment="个人知识库对话会话表",
    )
    op.create_index("idx_kb_chat_sessions_session_uid", "kb_chat_sessions", ["session_uid"], unique=False)
    op.create_index("idx_kb_chat_sessions_tenant_archived_updated", "kb_chat_sessions", ["tenant_id", "archived", "update_time"], unique=False)

    op.create_table(
        "kb_chat_turns",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("turn_uid", sa.String(length=36), nullable=False, comment="轮次全局唯一标识（UUIDv7）"),
        sa.Column("session_uid", sa.String(length=36), nullable=False, comment="所属会话唯一标识"),
        sa.Column("tenant_id", sa.String(length=64), nullable=False, comment="租户标识"),
        sa.Column("kb_id", sa.String(length=64), nullable=False, comment="本轮执行时的知识库标识"),
        sa.Column("turn_index", sa.Integer(), nullable=False, server_default="1", comment="会话内轮次序号（从 1 开始）"),
        sa.Column("question", sa.Text(), nullable=False, comment="用户提问正文"),
        sa.Column("answer", sa.Text(), nullable=False, server_default="", comment="助手最终回答正文"),
        sa.Column("reasoning", sa.Text(), nullable=False, server_default="", comment="大模型思考过程全文"),
        sa.Column("state", sa.String(length=32), nullable=False, server_default="running", comment="执行状态（running/completed/cancelled/failed）"),
        sa.Column("engine_mode", sa.String(length=32), nullable=False, server_default="mcp_agent", comment="本轮引擎模式"),
        sa.Column("profile", sa.String(length=64), nullable=False, server_default="default", comment="本轮检索 Profile"),
        sa.Column("llm_model", sa.String(length=128), nullable=False, server_default="", comment="本轮使用的大模型名称"),
        sa.Column("llm_used", sa.Boolean(), nullable=False, server_default=sa.false(), comment="本轮是否实际调用大模型生成"),
        sa.Column("degraded_reason", sa.Text(), nullable=True, comment="降级原因说明"),
        sa.Column("steps_json", sa.Text(), nullable=False, server_default="[]", comment="白盒执行步骤 JSON 序列化文本"),
        sa.Column("citations_json", sa.Text(), nullable=False, server_default="[]", comment="可溯源引用列表 JSON 序列化文本"),
        sa.Column("amendment_alert", sa.Text(), nullable=True, comment="修订单联动提示"),
        sa.Column("total_tokens", sa.Integer(), nullable=True, comment="本次回答消耗总 Token 数"),
        sa.Column("elapsed_ms", sa.Integer(), nullable=False, server_default="0", comment="端到端耗时（毫秒）"),
        sa.Column("feedback", sa.String(length=16), nullable=True, comment="用户反馈（up/down/null）"),
        sa.Column("error_message", sa.Text(), nullable=True, comment="失败错误信息"),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True, comment="轮次完成时间"),
        sa.Column("create_time", sa.DateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", sa.DateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("create_timestamp", sa.BigInteger(), nullable=False, comment="创建时间戳"),
        sa.Column("update_timestamp", sa.BigInteger(), nullable=False, comment="更新时间戳"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识（0未删除，1已删除）"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="通用状态（1启用，0停用）"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("turn_uid", name="uq_kb_chat_turns_turn_uid"),
        comment="个人知识库对话轮次明细表",
    )
    op.create_index("idx_kb_chat_turns_turn_uid", "kb_chat_turns", ["turn_uid"], unique=False)
    op.create_index("idx_kb_chat_turns_session_uid", "kb_chat_turns", ["session_uid"], unique=False)
    op.create_index("idx_kb_chat_turns_session_turn_index", "kb_chat_turns", ["session_uid", "turn_index"], unique=False)
    op.create_index("idx_kb_chat_turns_tenant_session", "kb_chat_turns", ["tenant_id", "session_uid"], unique=False)


def downgrade() -> None:
    """回滚删除 kb_chat_turns 与 kb_chat_sessions。"""
    op.drop_index("idx_kb_chat_turns_tenant_session", table_name="kb_chat_turns")
    op.drop_index("idx_kb_chat_turns_session_turn_index", table_name="kb_chat_turns")
    op.drop_index("idx_kb_chat_turns_session_uid", table_name="kb_chat_turns")
    op.drop_index("idx_kb_chat_turns_turn_uid", table_name="kb_chat_turns")
    op.drop_table("kb_chat_turns")

    op.drop_index("idx_kb_chat_sessions_tenant_archived_updated", table_name="kb_chat_sessions")
    op.drop_index("idx_kb_chat_sessions_session_uid", table_name="kb_chat_sessions")
    op.drop_table("kb_chat_sessions")
