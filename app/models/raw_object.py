# -*- coding: utf-8 -*-
"""原件写入与回收的持久协调记录。"""

from datetime import datetime

from sqlalchemy import Index, String, Text
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import CustomBaseModel, ShanghaiDateTime


class KbRawObject(CustomBaseModel):
    """每个内容键一条记录，保留已经换代的物理键边界。"""

    __table_name__ = "raw_objects"
    __enable_auto_id__ = False
    __enable_audit_columns__ = False
    __table_args__ = (Index("idx_kb_raw_objects_reclaim_due", "reclaim_after", "content_key"), {"comment": "原件写入与回收协调表"})

    content_key: Mapped[str] = mapped_column(Text, primary_key=True, comment="内容寻址键")
    object_key: Mapped[str] = mapped_column(Text, nullable=False, comment="当前物理键")
    writer_token: Mapped[str | None] = mapped_column(String(36), comment="写入令牌")
    writer_until: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), comment="写入保护截止时间")
    reclaim_after: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), comment="下次允许回收时间")
    reclaim_key: Mapped[str | None] = mapped_column(Text, comment="待回收物理键")
    reclaim_token: Mapped[str | None] = mapped_column(String(36), comment="回收令牌")
    reclaim_until: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), comment="回收认领截止时间")
