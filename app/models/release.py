# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:10:00
# @Author  : yangyuexiong
# @File    : release.py
"""知识库不可变发布版本与代际绑定 ORM 模型定义。"""

from typing import Any

from sqlalchemy import JSON, Index, Integer, String, UniqueConstraint
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.core.enums import ReleaseStatus
from app.models.base import CustomBaseModel

JSON_VARIANT = JSON().with_variant(JSONB(), "postgresql")


class KbRelease(CustomBaseModel):
    """知识库不可变发布版本模型。"""

    __table_name__ = "releases"
    __table_args__ = (
        UniqueConstraint("tenant_id", "kb_id", "release_code", name="uq_kb_releases_scope_code"),
        Index("idx_kb_releases_scope_status", "tenant_id", "kb_id", "release_status"),
        {
            "comment": "知识库不可变发布版本表",
        },
    )

    tenant_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="租户标识")
    kb_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="知识库标识")
    release_code: Mapped[str] = mapped_column(String(128), nullable=False, comment="发布版本唯一编码")
    release_version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, comment="发布版本号")
    release_status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default=ReleaseStatus.DRAFT.value,
        comment="发布状态（DRAFT/PUBLISHED/DEPRECATED）",
    )
    compiled_digest: Mapped[str] = mapped_column(String(128), nullable=False, comment="编译产物摘要哈希")
    dependency_lock_json: Mapped[dict[str, Any] | None] = mapped_column(
        JSON_VARIANT,
        nullable=True,
        comment="依赖模型与算子锁定清单",
    )
    definition_json: Mapped[dict[str, Any]] = mapped_column(
        JSON_VARIANT,
        nullable=False,
        default=dict,
        comment="发布流水线定义快照",
    )
    index_contract_json: Mapped[dict[str, Any]] = mapped_column(
        JSON_VARIANT,
        nullable=False,
        default=dict,
        comment="索引契约与向量空间配置",
    )
    creator: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="发布创建人")


class KbBinding(CustomBaseModel):
    """知识库当前生效发布与索引代际绑定模型（支持 CAS 原子切换）。"""

    __table_name__ = "bindings"
    __table_args__ = (
        UniqueConstraint("tenant_id", "kb_id", name="uq_kb_bindings_scope"),
        {
            "comment": "知识库当前生效发布与索引代际绑定表",
            "postgresql_with": {
                "fillfactor": "80",
            },
        },
    )

    tenant_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="租户标识")
    kb_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="知识库标识")
    active_release_code: Mapped[str] = mapped_column(String(128), nullable=False, comment="当前生效发布编码")
    active_generation: Mapped[int] = mapped_column(Integer, nullable=False, default=1, comment="当前生效索引代际号")
    revision: Mapped[int] = mapped_column(Integer, nullable=False, default=1, comment="CAS 乐观锁修订号")
    previous_release_code: Mapped[str | None] = mapped_column(
        String(128),
        nullable=True,
        comment="上一生效发布编码（用于快速回滚）",
    )
    previous_generation: Mapped[int | None] = mapped_column(
        Integer,
        nullable=True,
        comment="上一生效索引代际号（用于安全回滚）",
    )
    backfill_generation: Mapped[int | None] = mapped_column(
        Integer,
        nullable=True,
        comment="正在后台回填的目标索引代际号",
    )
    target_release_code: Mapped[str | None] = mapped_column(
        String(128),
        nullable=True,
        comment="正在回填的目标发布编码",
    )
    backfill_watermark_json: Mapped[dict[str, Any] | None] = mapped_column(
        JSON_VARIANT,
        nullable=True,
        comment="代际回填源快照与增量水位记录",
    )
