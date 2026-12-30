# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:10:00
# @Author  : yangyuexiong
# @File    : outbox.py
"""跨存储一致性事务发件箱 ORM 模型定义。"""

from datetime import datetime
from typing import Any

import sqlalchemy as sa
from sqlalchemy import JSON, Index, Integer, SmallInteger, String, Text, UniqueConstraint
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.core.enums import OutboxTargetStatus
from app.models.base import CustomBaseModel, ShanghaiDateTime

JSON_VARIANT = JSON().with_variant(JSONB(), "postgresql")


class KbOutboxEvent(CustomBaseModel):
    """跨存储一致性事务发件箱模型（驱动索引同步、任务派发与 Webhook 通知）。"""

    __table_name__ = "outbox_events"
    __table_args__ = (
        UniqueConstraint("dedup_key", name="uq_kb_outbox_events_dedup_key"),
        Index("idx_kb_outbox_dispatch_run", "dispatch_run_uid", "id"),
        Index("idx_kb_outbox_pending", "done_mask", "target_mask", "id"),
        Index("idx_kb_outbox_scope_doc", "tenant_id", "kb_id", "doc_uid"),
        Index("idx_kb_outbox_target_status_retry", "target_status", "next_retry_at", "id"),
        Index("idx_kb_outbox_scope_id", "tenant_id", "kb_id", "id"),
        Index("idx_kb_outbox_tenant_id", "tenant_id", "id"),
        Index(
            "idx_kb_outbox_update_tenant_dispatch",
            "update_time",
            "tenant_id",
            "dispatch_run_uid",
            postgresql_where=sa.text("dispatch_run_uid IS NOT NULL"),
        ),
        {
            "comment": "跨存储一致性事务发件箱表",
        },
    )

    tenant_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="租户标识")
    kb_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="知识库标识")
    doc_uid: Mapped[str] = mapped_column(String(36), nullable=False, comment="关联文档唯一标识")
    doc_version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, comment="关联文档版本号")
    build_uid: Mapped[str | None] = mapped_column(String(36), nullable=True, comment="关联构建唯一标识")
    dedup_key: Mapped[str] = mapped_column(String(256), nullable=False, comment="事件幂等去重键")
    event_type: Mapped[str] = mapped_column(String(32), nullable=False, comment="发件箱事件类型")
    payload_json: Mapped[dict[str, Any]] = mapped_column(JSON_VARIANT, nullable=False, default=dict, comment="事件负载 JSON")
    target_mask: Mapped[int] = mapped_column(Integer, nullable=False, default=1, comment="目标消费位图掩码（单目标默认 Bit0=1）")
    done_mask: Mapped[int] = mapped_column(Integer, nullable=False, default=0, comment="已完成目标位图掩码")
    target_status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default=OutboxTargetStatus.PENDING.value,
        comment="发件箱目标投递状态（PENDING/IN_FLIGHT/RETRY_WAIT/DELIVERED/DEAD）",
    )
    dispatch_run_uid: Mapped[str | None] = mapped_column(String(36), nullable=True, comment="待派发入库任务标识")
    dispatch_token: Mapped[str | None] = mapped_column(String(36), nullable=True, comment="单次派发认领凭证")
    locked_until: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="消费租约锁定截止时间")
    next_retry_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="下次投递重试到期时间")
    retry_count: Mapped[int] = mapped_column(SmallInteger, nullable=False, default=0, comment="失败重试次数")
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True, comment="最近一次投递失败原因")


__all__ = [
    "KbOutboxEvent",
]
