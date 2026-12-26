# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 18:15:00
# @Author  : yangyuexiong
# @File    : operations.py
"""运行治理跨进程 QoS 配额策略 ORM 模型定义。"""

import sqlalchemy as sa
from sqlalchemy import Boolean, Integer, String, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import CustomBaseModel


class KbQosPolicy(CustomBaseModel):
    """跨实例持久化 QoS 配额、分时段限流与批量暂停策略模型。"""

    __table_name__ = "qos_policies"
    __table_args__ = (
        UniqueConstraint("tenant_id", "policy_scope", name="uq_kb_qos_policies_scope"),
        {
            "comment": "跨实例持久化 QoS 配额与限流策略表",
        },
    )

    tenant_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="租户标识")
    policy_scope: Mapped[str] = mapped_column(String(64), nullable=False, default="default", comment="策略作用范围标识")
    day_bulk_quota: Mapped[int] = mapped_column(Integer, nullable=False, default=1, comment="日间批量任务并发配额上限")
    night_bulk_quota: Mapped[int] = mapped_column(Integer, nullable=False, default=4, comment="夜间批量任务并发配额上限")
    pause_bulk: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=False,
        server_default=sa.false(),
        comment="是否暂停低优先级批量入库任务",
    )
    total_weight_capacity: Mapped[int] = mapped_column(Integer, nullable=False, default=8, comment="总加权并发容量上限")
    reserved_p0_weight: Mapped[int] = mapped_column(Integer, nullable=False, default=3, comment="为在线 P0 检索预留的权重容量")
    reserved_p1_weight: Mapped[int] = mapped_column(Integer, nullable=False, default=2, comment="为高优 P1 入库预留的权重容量")
    updated_by: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="最近更新人标识")
    revision: Mapped[int] = mapped_column(Integer, nullable=False, default=1, comment="策略乐观锁修订号")


__all__ = [
    "KbQosPolicy",
]
