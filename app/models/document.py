# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:10:00
# @Author  : yangyuexiong
# @File    : document.py
"""文档热状态、入库执行、多代际构建、切块持久化及导航 DOM 目录树 ORM 模型定义。"""

from datetime import date, datetime
from typing import Any

from sqlalchemy import JSON, BigInteger, Date, Index, Integer, SmallInteger, String, Text, UniqueConstraint
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.core.enums import BBoxPrecision, ContentLayer, DocumentIngestStatus, DocumentLifecycleStatus, IngestRunStatus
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


class KbDocChunk(CustomBaseModel):
    """文档多代际构建切块持久化模型。"""

    __table_name__ = "doc_chunks"
    __table_args__ = (
        UniqueConstraint("chunk_uid", name="uq_kb_doc_chunks_chunk_uid"),
        Index("idx_kb_doc_chunks_scope_build", "tenant_id", "kb_id", "build_uid"),
        Index("idx_kb_doc_chunks_doc_build", "tenant_id", "doc_uid", "build_uid"),
        Index("idx_kb_doc_chunks_tenant_chunk", "tenant_id", "chunk_uid"),
        {
            "comment": "文档多代际构建切块持久化表",
        },
    )

    tenant_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="租户标识")
    kb_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="知识库标识")
    doc_uid: Mapped[str] = mapped_column(String(36), nullable=False, comment="关联文档唯一标识")
    doc_version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, comment="文档版本号")
    build_uid: Mapped[str] = mapped_column(String(36), nullable=False, comment="构建唯一标识")
    chunk_uid: Mapped[str] = mapped_column(String(36), nullable=False, comment="切块全局唯一标识（UUIDv5）")
    chunk_index: Mapped[int] = mapped_column(Integer, nullable=False, default=0, comment="文档内切块顺序索引")
    node_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="来源 DOM 节点标识")
    parent_node_id: Mapped[str | None] = mapped_column(String(64), nullable=True, comment="来源 DOM 父节点标识")
    doc_title: Mapped[str] = mapped_column(Text, nullable=False, comment="所属文档标题")
    doc_series: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="所属文档标准或系列编号")
    doc_year: Mapped[int | None] = mapped_column(SmallInteger, nullable=True, comment="所属文档发布年份")
    heading_path: Mapped[list[str]] = mapped_column(JSON_VARIANT, nullable=False, default=list, comment="祖先章节标题路径列表")
    page_no: Mapped[int] = mapped_column(Integer, nullable=False, default=1, comment="切块起始页码（从 1 开始）")
    bbox_precision: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default=BBoxPrecision.PAGE_ANCHOR.value,
        comment="版面坐标定位精度等级",
    )
    bbox_json: Mapped[list[dict[str, Any]] | dict[str, Any] | None] = mapped_column(JSON_VARIANT, nullable=True, comment="版面边界框坐标及溯源信息")
    content_layer: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default=ContentLayer.BODY.value,
        comment="切块所属统一文档内容层级",
    )
    content_text: Mapped[str] = mapped_column(Text, nullable=False, comment="用于检索与展示的标准化切块正文")
    raw_text: Mapped[str | None] = mapped_column(Text, nullable=True, comment="未拼接标题路径的原始文本")
    kv_header: Mapped[str | None] = mapped_column(Text, nullable=True, comment="表格或结构化段落前置 KV 上下文头")
    tags_json: Mapped[list[str]] = mapped_column(JSON_VARIANT, nullable=False, default=list, comment="切块关联标准标签列表")
    token_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0, comment="切块估算 Token 数量")
    token_vector_json: Mapped[dict[str, float]] = mapped_column(JSON_VARIANT, nullable=False, default=dict, comment="切块轻量稀疏词项权重向量")
    content_hash: Mapped[str] = mapped_column(String(64), nullable=False, comment="切块内容 SHA-256 摘要")


__all__ = [
    "KbDocBuild",
    "KbDocChunk",
    "KbDocTree",
    "KbDocument",
    "KbIngestRun",
]
