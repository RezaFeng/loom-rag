# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:10:00
# @Author  : yangyuexiong
# @File    : document.py
"""文档热状态、入库执行、多代际构建及导航 DOM 目录树 ORM 模型定义。"""

from datetime import date, datetime
from typing import Any

from sqlalchemy import JSON, BigInteger, Date, Index, Integer, SmallInteger, String, Text, UniqueConstraint
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.core.enums import DocumentIngestStatus, DocumentLifecycleStatus, IngestRunStatus
from app.models.base import CustomBaseModel, ShanghaiDateTime

JSON_VARIANT = JSON().with_variant(JSONB(), "postgresql")


class KbDocument(CustomBaseModel):
    """文档热状态与版本围栏主表模型。"""

    __table_name__ = "documents"
    __table_args__ = (
        UniqueConstraint("doc_uid", name="uq_kb_documents_doc_uid"),
        UniqueConstraint("tenant_id", "kb_id", "client_doc_id", name="uq_kb_documents_scope_client_doc_id"),
        Index("idx_kb_documents_reconcile", "ingest_status", "heartbeat_time"),
        Index("idx_kb_documents_series", "tenant_id", "kb_id", "std_series_key", "std_year"),
        Index("idx_kb_documents_scope_lifecycle", "tenant_id", "kb_id", "lifecycle_status"),
        {
            "comment": "文档热状态与版本围栏主表",
            "postgresql_with": {
                "fillfactor": "80",
            },
        },
    )

    doc_uid: Mapped[str] = mapped_column(String(36), nullable=False, comment="文档全局唯一标识（UUIDv7）")
    tenant_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="租户标识")
    kb_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="知识库标识")
    client_doc_id: Mapped[str | None] = mapped_column(String(256), nullable=True, comment="上游业务系统幂等文档标识")
    title: Mapped[str] = mapped_column(Text, nullable=False, comment="文档标题")
    mime_type: Mapped[str] = mapped_column(String(128), nullable=False, comment="文档 MIME 类型")
    std_series_key: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="归一化标准系列号（保留分册）")
    std_year: Mapped[int | None] = mapped_column(SmallInteger, nullable=True, comment="标准发布年份")
    doc_sha256: Mapped[str] = mapped_column(String(64), nullable=False, comment="原件 SHA-256 摘要")
    latest_version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, comment="最新写入版本号（写栅栏）")
    active_version: Mapped[int] = mapped_column(Integer, nullable=False, default=0, comment="当前读可见版本号（0 表示尚未发布）")
    active_build_uid: Mapped[str | None] = mapped_column(String(36), nullable=True, comment="当前生效构建唯一标识")
    lifecycle_status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default=DocumentLifecycleStatus.INGESTING.value,
        comment="文档业务生命周期状态",
    )
    effective_date: Mapped[date | None] = mapped_column(Date, nullable=True, comment="文档生效日期")
    superseded_by_doc_uid: Mapped[str | None] = mapped_column(String(36), nullable=True, comment="替代本文档的新文档唯一标识")
    ingest_status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default=DocumentIngestStatus.QUEUED.value,
        comment="文档入库流水线状态",
    )
    processing_epoch: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0, comment="单调递增执行围栏令牌")
    crash_count: Mapped[int] = mapped_column(SmallInteger, nullable=False, default=0, comment="连续崩溃计数（达到阈值触发毒丸熔断）")
    heartbeat_time: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="执行节点最近心跳时间")
    raw_object_key: Mapped[str] = mapped_column(Text, nullable=False, comment="原件对象存储键")
    docpack_object_key: Mapped[str | None] = mapped_column(Text, nullable=True, comment="归档包对象存储键")


class KbIngestRun(CustomBaseModel):
    """单次文档入库执行记录与断点恢复模型。"""

    __table_name__ = "ingest_runs"
    __table_args__ = (
        UniqueConstraint("run_uid", name="uq_kb_ingest_runs_run_uid"),
        Index("idx_kb_ingest_runs_scope_doc_ver", "tenant_id", "kb_id", "doc_uid", "doc_version"),
        Index("idx_kb_ingest_runs_status", "run_status"),
        {
            "comment": "文档入库执行记录与断点恢复表",
        },
    )

    run_uid: Mapped[str] = mapped_column(String(36), nullable=False, comment="入库执行唯一标识（UUIDv7）")
    tenant_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="租户标识")
    kb_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="知识库标识")
    doc_uid: Mapped[str] = mapped_column(String(36), nullable=False, comment="关联文档唯一标识")
    doc_version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, comment="目标文档版本号")
    generation: Mapped[int] = mapped_column(Integer, nullable=False, default=1, comment="目标索引代际号")
    release_code: Mapped[str] = mapped_column(String(128), nullable=False, comment="本次执行绑定的发布编码")
    build_uid: Mapped[str] = mapped_column(String(36), nullable=False, comment="本次隔离写入构建标识")
    run_epoch: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0, comment="本次执行围栏令牌")
    run_status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default=IngestRunStatus.PENDING.value,
        comment="执行运行状态",
    )
    current_stage: Mapped[str] = mapped_column(String(64), nullable=False, default="init", comment="当前执行阶段名称")
    checkpoint_json: Mapped[dict[str, Any] | None] = mapped_column(JSON_VARIANT, nullable=True, comment="断点续跑检查点快照")
    error_code: Mapped[str | None] = mapped_column(String(64), nullable=True, comment="失败错误码")
    error_detail: Mapped[str | None] = mapped_column(Text, nullable=True, comment="失败错误详情")


class KbDocBuild(CustomBaseModel):
    """文档多代际构建产物清单模型。"""

    __table_name__ = "doc_builds"
    __table_args__ = (
        UniqueConstraint("build_uid", name="uq_kb_doc_builds_build_uid"),
        UniqueConstraint("tenant_id", "kb_id", "doc_uid", "doc_version", "generation", name="uq_kb_doc_builds_scope_doc_ver_gen"),
        {
            "comment": "文档多代际构建产物清单表",
        },
    )

    tenant_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="租户标识")
    kb_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="知识库标识")
    doc_uid: Mapped[str] = mapped_column(String(36), nullable=False, comment="关联文档唯一标识")
    doc_version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, comment="文档版本号")
    generation: Mapped[int] = mapped_column(Integer, nullable=False, default=1, comment="索引代际号")
    build_uid: Mapped[str] = mapped_column(String(36), nullable=False, comment="构建唯一标识（UUIDv7）")
    raw_object_key: Mapped[str] = mapped_column(Text, nullable=False, comment="构建对应的原件对象键")
    docpack_object_key: Mapped[str | None] = mapped_column(Text, nullable=True, comment="构建产出的归档包对象键")
    chunk_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0, comment="本次构建产出的切块总数")
    manifest_json: Mapped[dict[str, Any]] = mapped_column(JSON_VARIANT, nullable=False, default=dict, comment="构建产物校验清单")


class KbDocTree(CustomBaseModel):
    """文档冷表：导航 DOM 目录树与解析告警模型。"""

    __table_name__ = "doc_trees"
    __table_args__ = (
        UniqueConstraint("doc_uid", "doc_version", "build_uid", name="uq_kb_doc_trees_doc_ver_build"),
        Index("idx_kb_doc_trees_scope_doc", "tenant_id", "kb_id", "doc_uid"),
        {
            "comment": "文档冷表：导航 DOM 目录树与解析告警表",
        },
    )

    tenant_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="租户标识")
    kb_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="知识库标识")
    doc_uid: Mapped[str] = mapped_column(String(36), nullable=False, comment="关联文档唯一标识")
    doc_version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, comment="文档版本号")
    build_uid: Mapped[str] = mapped_column(String(36), nullable=False, comment="构建唯一标识")
    tree_json: Mapped[dict[str, Any]] = mapped_column(JSON_VARIANT, nullable=False, default=dict, comment="轻量化文档导航 DOM 目录树")
    total_tokens: Mapped[int] = mapped_column(Integer, nullable=False, default=0, comment="文档总 Token 数估算")
    warnings_json: Mapped[list[dict[str, Any]] | None] = mapped_column(JSON_VARIANT, nullable=True, comment="解析与质检告警列表")
