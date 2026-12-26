# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 18:15:00
# @Author  : yangyuexiong
# @File    : access.py
"""接入鉴权凭证与跨领域受审计操作日志 ORM 模型定义。"""

from datetime import datetime
from typing import Any

import sqlalchemy as sa
from sqlalchemy import JSON, Boolean, Index, Integer, String, Text, UniqueConstraint
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import CustomBaseModel, ShanghaiDateTime

JSON_VARIANT = JSON().with_variant(JSONB(), "postgresql")


class KbCredential(CustomBaseModel):
    """租户开放接入服务凭证持久化模型（支持跨实例实时吊销）。"""

    __table_name__ = "credentials"
    __table_args__ = (
        UniqueConstraint("credential_uid", name="uq_kb_credentials_credential_uid"),
        UniqueConstraint("token_sha256", name="uq_kb_credentials_token_sha256"),
        Index("idx_kb_credentials_tenant_revoked", "tenant_id", "revoked"),
        {
            "comment": "租户开放接入服务凭证表",
        },
    )

    credential_uid: Mapped[str] = mapped_column(String(36), nullable=False, comment="凭证全局唯一标识")
    tenant_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="租户标识")
    name: Mapped[str] = mapped_column(String(128), nullable=False, comment="凭证名称")
    token_prefix: Mapped[str] = mapped_column(String(32), nullable=False, comment="令牌脱敏前缀展示串")
    token_sha256: Mapped[str] = mapped_column(String(64), nullable=False, comment="令牌 SHA-256 摘要（唯一索引）")
    scope: Mapped[str] = mapped_column(String(32), nullable=False, default="retrieve_only", comment="凭证权限范围（retrieve_only/read_write/admin）")
    kb_id: Mapped[str | None] = mapped_column(String(64), nullable=True, comment="凭证默认绑定的知识库标识")
    authorized_kb_ids_json: Mapped[list[str]] = mapped_column(
        JSON_VARIANT,
        nullable=False,
        default=list,
        comment="凭证授权可访问的知识库标识集合",
    )
    allow_historical: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=False,
        server_default=sa.false(),
        comment="是否允许检索与读取历史版本内容",
    )
    revoked: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=False,
        server_default=sa.false(),
        comment="是否已吊销（吊销后立即失效）",
    )
    revoked_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="凭证吊销时间")
    creator: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="凭证创建人标识")
    revision: Mapped[int] = mapped_column(Integer, nullable=False, default=1, comment="凭证乐观锁修订号")


class KbAuditLog(CustomBaseModel):
    """受审计管理命令与状态转换统一审计日志模型。"""

    __table_name__ = "audit_logs"
    __table_args__ = (
        UniqueConstraint("audit_uid", name="uq_kb_audit_logs_audit_uid"),
        Index("idx_kb_audit_logs_scope_domain_cmd", "tenant_id", "kb_id", "domain", "command"),
        Index("idx_kb_audit_logs_resource", "tenant_id", "resource_type", "resource_uid"),
        Index("idx_kb_audit_logs_trace_id", "trace_id"),
        {
            "comment": "受审计管理命令与状态转换审计日志表",
        },
    )

    audit_uid: Mapped[str] = mapped_column(String(36), nullable=False, comment="审计记录全局唯一标识（UUIDv7）")
    tenant_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="租户标识")
    kb_id: Mapped[str | None] = mapped_column(String(64), nullable=True, comment="关联知识库标识")
    domain: Mapped[str] = mapped_column(String(32), nullable=False, comment="发起审计的业务域名称")
    command: Mapped[str] = mapped_column(String(64), nullable=False, comment="执行的命令或操作名称")
    actor: Mapped[str] = mapped_column(String(128), nullable=False, comment="操作主体标识")
    resource_type: Mapped[str] = mapped_column(String(64), nullable=False, comment="受影响资源类型")
    resource_uid: Mapped[str] = mapped_column(String(128), nullable=False, comment="受影响资源唯一标识")
    idempotency_key: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="关联幂等键")
    before_state_json: Mapped[dict[str, Any] | None] = mapped_column(JSON_VARIANT, nullable=True, comment="变更前状态快照")
    after_state_json: Mapped[dict[str, Any] | None] = mapped_column(JSON_VARIANT, nullable=True, comment="变更后状态快照")
    reason: Mapped[str | None] = mapped_column(Text, nullable=True, comment="操作原因或审计说明")
    trace_id: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="请求链路追踪标识")


__all__ = [
    "KbAuditLog",
    "KbCredential",
]
