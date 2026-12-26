# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 17:00:00
# @Author  : yangyuexiong
# @File    : 0004_drop_chat_tables.py
"""移除内置个人对话表（kb_chat_turns、kb_chat_sessions），由 Loom 统一承载智能对话与 MCP 调用。"""

import sqlalchemy as sa
from alembic import op

revision = "0004"
down_revision = "0003"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """删除 kb_chat_turns 与 kb_chat_sessions 及其索引。"""
    op.drop_table("kb_chat_turns")
    op.drop_table("kb_chat_sessions")


def downgrade() -> None:
    """回滚重建 kb_chat_sessions 与 kb_chat_turns（与 0003 结构一致）。"""
    op.create_table(
        "kb_chat_sessions",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("session_uid", sa.String(length=36), nullable=False, comment="会话全局唯一标识（UUIDv7）"),
        sa.Column("tenant_id", sa.String(length=64), nullable=False, comment="租户标识"),
        sa.Column("kb_id", sa.String(length=64), nullable=False, comment="当前绑定的知识库标识"),
        sa.Column("title", sa.String(length=256), nullable=False, server_default="新对话", comment="会话标题"),
        sa.Column("engine_mode", sa.String(length=32), nullable=False, server_default="mcp_agent", comment="默认问答引擎模式"),
        sa.Column("profile", sa.String(length=64), nullable=False, server_default="default", comment="默认检索 Profile"),
        sa.Column("llm_model", sa.String(length=128), nullable=True, comment="会话选定的大模型标识"),
        sa.Column("thinking_mode", sa.String(length=16), nullable=False, server_default="auto", comment="思考模式"),
        sa.Column("thinking_enabled", sa.Boolean(), nullable=False, server_default=sa.true(), comment="是否开启深度思考"),
        sa.Column("include_abolished", sa.Boolean(), nullable=False, server_default=sa.false(), comment="是否允许检索已废止文档"),
        sa.Column("archived", sa.Boolean(), nullable=False, server_default=sa.false(), comment="是否已归档"),
        sa.Column("create_time", sa.DateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", sa.DateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("create_timestamp", sa.BigInteger(), nullable=False, comment="创建时间戳"),
        sa.Column("update_timestamp", sa.BigInteger(), nullable=False, comment="更新时间戳"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="通用状态"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("session_uid", name="uq_kb_chat_sessions_session_uid"),
    )
    op.create_table(
        "kb_chat_turns",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("turn_uid", sa.String(length=36), nullable=False, comment="轮次全局唯一标识（UUIDv7）"),
        sa.Column("session_uid", sa.String(length=36), nullable=False, comment="所属会话唯一标识"),
        sa.Column("tenant_id", sa.String(length=64), nullable=False, comment="租户标识"),
        sa.Column("kb_id", sa.String(length=64), nullable=False, comment="本轮执行时的知识库标识"),
        sa.Column("turn_index", sa.Integer(), nullable=False, server_default="1", comment="会话内轮次序号"),
        sa.Column("question", sa.Text(), nullable=False, comment="用户提问正文"),
        sa.Column("answer", sa.Text(), nullable=False, server_default="", comment="助手最终回答正文"),
        sa.Column("reasoning", sa.Text(), nullable=False, server_default="", comment="大模型思考过程全文"),
        sa.Column("state", sa.String(length=32), nullable=False, server_default="running", comment="执行状态"),
        sa.Column("engine_mode", sa.String(length=32), nullable=False, server_default="mcp_agent", comment="本轮引擎模式"),
        sa.Column("profile", sa.String(length=64), nullable=False, server_default="default", comment="本轮检索 Profile"),
        sa.Column("llm_model", sa.String(length=128), nullable=False, server_default="", comment="本轮使用的大模型名称"),
        sa.Column("thinking_mode", sa.String(length=16), nullable=False, server_default="auto", comment="本轮思考模式快照"),
        sa.Column("llm_used", sa.Boolean(), nullable=False, server_default=sa.false(), comment="本轮是否实际调用大模型生成"),
        sa.Column("degraded_reason", sa.Text(), nullable=True, comment="降级原因说明"),
        sa.Column("steps_json", sa.Text(), nullable=False, server_default="[]", comment="白盒执行步骤 JSON"),
        sa.Column("citations_json", sa.Text(), nullable=False, server_default="[]", comment="可溯源引用列表 JSON"),
        sa.Column("amendment_alert", sa.Text(), nullable=True, comment="修订单联动提示"),
        sa.Column("total_tokens", sa.Integer(), nullable=True, comment="本次回答消耗总 Token 数"),
        sa.Column("elapsed_ms", sa.Integer(), nullable=False, server_default="0", comment="端到端耗时（毫秒）"),
        sa.Column("feedback", sa.String(length=16), nullable=True, comment="用户反馈"),
        sa.Column("error_message", sa.Text(), nullable=True, comment="失败错误信息"),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True, comment="轮次完成时间"),
        sa.Column("create_time", sa.DateTime(timezone=True), nullable=False, comment="创建时间"),
        sa.Column("update_time", sa.DateTime(timezone=True), nullable=False, comment="更新时间"),
        sa.Column("create_timestamp", sa.BigInteger(), nullable=False, comment="创建时间戳"),
        sa.Column("update_timestamp", sa.BigInteger(), nullable=False, comment="更新时间戳"),
        sa.Column("is_deleted", sa.BigInteger(), nullable=True, comment="逻辑删除标识"),
        sa.Column("status", sa.BigInteger(), nullable=True, comment="通用状态"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("turn_uid", name="uq_kb_chat_turns_turn_uid"),
    )
