# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:10:00
# @Author  : yangyuexiong
# @File    : document.py
"""文档热状态、源版本、提交幂等、入库执行、多代际构建、生效指针及导航 DOM 目录树 ORM 模型定义。"""

from datetime import date, datetime
from typing import Any

import sqlalchemy as sa
from sqlalchemy import JSON, BigInteger, Date, Index, Integer, SmallInteger, String, Text, UniqueConstraint
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.core.enums import (
    BuildStatus,
    DocumentIngestStatus,
    DocumentLifecycleStatus,
    IngestRunStatus,
    QoSPriority,
)
from app.models.base import CustomBaseModel, ShanghaiDateTime
from app.utils.evidence_text import resolve_evidence_raw_text

JSON_VARIANT = JSON().with_variant(JSONB(), "postgresql")


class KbDocument(CustomBaseModel):
    """文档热状态与版本围栏主表模型。"""

    __table_name__ = "documents"
    __table_args__ = (
        UniqueConstraint("doc_uid", name="uq_kb_documents_doc_uid"),
        UniqueConstraint("tenant_id", "kb_id", "client_doc_id", name="uq_kb_documents_scope_client_doc_id"),
        Index("idx_kb_documents_raw_key", "raw_object_key"),
        Index("idx_kb_documents_reconcile", "ingest_status", "heartbeat_time"),
        Index("idx_kb_documents_series", "tenant_id", "kb_id", "std_series_key", "std_year"),
        Index("idx_kb_documents_scope_lifecycle", "tenant_id", "kb_id", "lifecycle_status"),
        Index("idx_kb_documents_scope_doc_uid", "tenant_id", "kb_id", "doc_uid"),
        Index("idx_kb_documents_scope_id", "tenant_id", "kb_id", "id"),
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
    directory_uid: Mapped[str | None] = mapped_column(String(64), nullable=True, comment="所属目录唯一标识")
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
        default=DocumentLifecycleStatus.DRAFT.value,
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
    revision: Mapped[int] = mapped_column(Integer, nullable=False, default=1, comment="文档元数据乐观锁修订号")


class KbDocVersion(CustomBaseModel):
    """文档不可变源版本记录与受理时刻元数据快照模型。"""

    __table_name__ = "doc_versions"
    __table_args__ = (
        UniqueConstraint("tenant_id", "kb_id", "doc_uid", "doc_version", name="uq_kb_doc_versions_scope_doc_ver"),
        Index("idx_kb_doc_versions_raw_key", "raw_object_key"),
        Index("idx_kb_doc_versions_scope_sha", "tenant_id", "kb_id", "raw_sha256"),
        {
            "comment": "文档不可变源版本与受理元数据快照表",
        },
    )

    tenant_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="租户标识")
    kb_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="知识库标识")
    doc_uid: Mapped[str] = mapped_column(String(36), nullable=False, comment="关联文档唯一标识")
    doc_version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, comment="文档单调递增源版本号")
    raw_sha256: Mapped[str] = mapped_column(String(64), nullable=False, comment="原件 SHA-256 摘要")
    raw_object_key: Mapped[str] = mapped_column(Text, nullable=False, comment="原件对象存储键")
    byte_size: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0, comment="原件字节大小")
    mime_type: Mapped[str] = mapped_column(String(128), nullable=False, comment="原件 MIME 类型")
    title: Mapped[str] = mapped_column(Text, nullable=False, comment="该版本提交标题")
    effective_date: Mapped[date | None] = mapped_column(Date, nullable=True, comment="该版本生效日期")
    caller_tags_json: Mapped[list[str]] = mapped_column(JSON_VARIANT, nullable=False, default=list, comment="调用方显式传入标签列表")
    directory_snapshot_json: Mapped[dict[str, Any] | None] = mapped_column(
        JSON_VARIANT,
        nullable=True,
        comment="受理时刻所属目录及默认标签快照",
    )
    source_meta_json: Mapped[dict[str, Any]] = mapped_column(
        JSON_VARIANT,
        nullable=False,
        default=dict,
        comment="受理时刻来源扩展元数据快照",
    )


class KbIngestSubmission(CustomBaseModel):
    """入库提交幂等键与请求摘要关联模型。"""

    __table_name__ = "ingest_submissions"
    __table_args__ = (
        UniqueConstraint("tenant_id", "kb_id", "submission_key", name="uq_kb_ingest_submissions_scope_key"),
        Index("idx_kb_ingest_submissions_run_uid", "run_uid"),
        Index("idx_kb_ingest_submissions_tenant_key", "tenant_id", "submission_key"),
        {
            "comment": "入库提交幂等键与请求摘要表",
        },
    )

    tenant_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="租户标识")
    kb_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="知识库标识")
    submission_key: Mapped[str] = mapped_column(String(128), nullable=False, comment="调用方或服务端生成的提交幂等键")
    request_digest: Mapped[str] = mapped_column(String(64), nullable=False, comment="规范化提交请求摘要 SHA-256")
    intent: Mapped[str] = mapped_column(String(32), nullable=False, default="upload", comment="提交意图（upload/replace/reparse/rebuild）")
    doc_uid: Mapped[str] = mapped_column(String(36), nullable=False, comment="关联文档唯一标识")
    doc_version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, comment="关联文档源版本号")
    run_uid: Mapped[str] = mapped_column(String(36), nullable=False, comment="关联入库任务唯一标识")


class KbBulkAdmission(CustomBaseModel):
    """租户新增批量原件写入的有期受理名额。"""

    __table_name__ = "bulk_admissions"
    __table_comment__ = "租户批量原件写入有期受理名额"
    __enable_audit_columns__ = False
    __table_args__ = (
        UniqueConstraint("admission_uid", name="uq_kb_bulk_admissions_uid"),
        Index("idx_kb_bulk_admissions_tenant_expiry", "tenant_id", "expires_at"),
        {"comment": "租户批量原件写入有期受理名额"},
    )

    admission_uid: Mapped[str] = mapped_column(String(36), nullable=False, comment="批量受理名额唯一标识")
    tenant_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="租户标识")
    byte_size: Mapped[int] = mapped_column(BigInteger, nullable=False, comment="原件字节数")
    expires_at: Mapped[datetime] = mapped_column(ShanghaiDateTime(), nullable=False, comment="名额过期时间")


class KbIngestRun(CustomBaseModel):
    """单次文档入库执行记录、租约围栏与断点恢复模型。"""

    __table_name__ = "ingest_runs"
    __table_args__ = (
        UniqueConstraint("run_uid", name="uq_kb_ingest_runs_run_uid"),
        Index("idx_kb_ingest_runs_scope_doc_ver", "tenant_id", "kb_id", "doc_uid", "doc_version"),
        Index("idx_kb_ingest_runs_status", "run_status"),
        Index("idx_kb_ingest_runs_priority_status_tenant", "priority", "run_status", "tenant_id"),
        sa.CheckConstraint(
            "(priority = 'p1_fasttrack' AND batch_uid IS NULL) OR (priority = 'p2_bulk' AND batch_uid IS NOT NULL)",
            name="ck_kb_ingest_runs_priority_batch",
        ),
        Index("idx_kb_ingest_runs_recover_lease", "run_status", "lease_expires_at", "id"),
        Index("idx_kb_ingest_runs_recover_retry", "run_status", "next_retry_at", "id"),
        Index("idx_kb_ingest_runs_recover_queued", "run_status", "update_time", "id"),
        Index(
            "idx_kb_ingest_runs_scope_parent",
            "tenant_id",
            "kb_id",
            "parent_run_uid",
            postgresql_where=sa.text("parent_run_uid IS NOT NULL"),
        ),
        Index("idx_kb_ingest_runs_tenant_id", "tenant_id", "id"),
        Index("idx_kb_ingest_runs_tenant_doc_id", "tenant_id", "doc_uid", "id"),
        Index(
            "uq_kb_ingest_runs_active_target",
            "tenant_id",
            "kb_id",
            "doc_uid",
            "doc_version",
            "generation",
            "plan_digest",
            unique=True,
            postgresql_where=sa.text("run_status IN ('QUEUED', 'RUNNING', 'RETRY_WAIT')"),
            sqlite_where=sa.text("run_status IN ('QUEUED', 'RUNNING', 'RETRY_WAIT')"),
        ),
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
    build_uid: Mapped[str | None] = mapped_column(String(36), nullable=True, comment="本次隔离写入构建标识（受理态可为空）")
    priority: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        default=QoSPriority.P1_FASTTRACK.value,
        server_default=QoSPriority.P1_FASTTRACK.value,
        comment="受理时固定的调度类别",
    )
    batch_uid: Mapped[str | None] = mapped_column(String(36), nullable=True, comment="多选上传批次标识")
    plan_digest: Mapped[str] = mapped_column(String(128), nullable=False, default="", comment="执行计划与编译定义摘要")
    run_epoch: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0, comment="本次执行围栏令牌")
    run_status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default=IngestRunStatus.QUEUED.value,
        comment="执行运行状态",
    )
    current_stage: Mapped[str] = mapped_column(String(64), nullable=False, default="init", comment="当前执行阶段名称")
    worker_owner: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="当前认领租约的 Worker 持有者标识")
    heartbeat_time: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="任务持有者最近心跳时间")
    lease_expires_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="任务租约截止时间")
    next_retry_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="退避重试到期时间")
    crash_count: Mapped[int] = mapped_column(SmallInteger, nullable=False, default=0, comment="任务连续失联崩溃计数")
    redrive_generation: Mapped[int] = mapped_column(BigInteger, nullable=False, default=0, server_default="0", comment="滞留任务补投代次")
    next_redrive_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="下次允许补投时间")
    outcome: Mapped[str | None] = mapped_column(String(32), nullable=True, comment="任务完成质量结果（NORMAL/DEGRADED）")
    warnings_json: Mapped[list[dict[str, Any]] | None] = mapped_column(JSON_VARIANT, nullable=True, comment="任务执行告警列表")
    superseded_by_run_uid: Mapped[str | None] = mapped_column(String(36), nullable=True, comment="取代本任务的新任务唯一标识")
    parent_run_uid: Mapped[str | None] = mapped_column(String(36), nullable=True, comment="人工重试关联的原任务唯一标识")
    checkpoint_json: Mapped[dict[str, Any] | None] = mapped_column(JSON_VARIANT, nullable=True, comment="断点续跑检查点快照")
    error_code: Mapped[str | None] = mapped_column(String(64), nullable=True, comment="失败错误码")
    error_detail: Mapped[str | None] = mapped_column(Text, nullable=True, comment="失败错误详情")
    revision: Mapped[int] = mapped_column(Integer, nullable=False, default=1, comment="任务状态乐观锁修订号")


class KbDocBuild(CustomBaseModel):
    """文档多代际隔离构建产物清单模型（允许同源同代际多次尝试并存）。"""

    __table_name__ = "doc_builds"
    __table_args__ = (
        Index("idx_kb_doc_builds_raw_key", "raw_object_key"),
        UniqueConstraint("build_uid", name="uq_kb_doc_builds_build_uid"),
        UniqueConstraint("run_uid", "run_epoch", name="uq_kb_doc_builds_run_epoch"),
        Index("idx_kb_doc_builds_scope_doc_ver_gen", "tenant_id", "kb_id", "doc_uid", "doc_version", "generation"),
        Index(
            "idx_kb_doc_builds_docpack_key",
            "docpack_object_key",
            postgresql_where=sa.text("docpack_object_key IS NOT NULL"),
        ),
        Index("idx_kb_doc_builds_status", "build_status"),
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
    run_uid: Mapped[str | None] = mapped_column(String(36), nullable=True, comment="关联入库任务唯一标识")
    run_epoch: Mapped[int] = mapped_column(BigInteger, nullable=False, default=1, comment="构建对应的任务执行围栏代数")
    release_code: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="构建绑定的发布编码")
    build_status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default=BuildStatus.STAGING.value,
        comment="构建生命周期状态",
    )
    raw_object_key: Mapped[str] = mapped_column(Text, nullable=False, comment="构建对应的原件对象键")
    docpack_object_key: Mapped[str | None] = mapped_column(Text, nullable=True, comment="构建产出的归档包对象键")
    chunk_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0, comment="本次构建产出的切块总数")
    manifest_json: Mapped[dict[str, Any]] = mapped_column(JSON_VARIANT, nullable=False, default=dict, comment="构建产物校验清单")


class KbActivePointer(CustomBaseModel):
    """文档按索引代际维护的唯一生效构建指针模型。"""

    __table_name__ = "active_pointers"
    __table_args__ = (
        UniqueConstraint("tenant_id", "kb_id", "doc_uid", "generation", name="uq_kb_active_pointers_scope_doc_gen"),
        Index("idx_kb_active_pointers_build_uid", "active_build_uid"),
        {
            "comment": "文档代际生效构建指针表",
            "postgresql_with": {
                "fillfactor": "80",
            },
        },
    )

    tenant_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="租户标识")
    kb_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="知识库标识")
    doc_uid: Mapped[str] = mapped_column(String(36), nullable=False, comment="关联文档唯一标识")
    generation: Mapped[int] = mapped_column(Integer, nullable=False, default=1, comment="索引代际号")
    active_build_uid: Mapped[str] = mapped_column(String(36), nullable=False, comment="当前生效构建唯一标识")
    active_doc_version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, comment="当前生效文档版本号")
    expected_doc_version: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="期望目标文档版本号")
    release_code: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="生效构建对应发布编码")
    published_at: Mapped[datetime | None] = mapped_column(ShanghaiDateTime(), nullable=True, comment="生效指针发布时间")
    revision: Mapped[int] = mapped_column(Integer, nullable=False, default=1, comment="指针乐观锁修订号")


class KbDocTree(CustomBaseModel):
    """文档冷表：导航 DOM 目录树与解析告警模型。"""

    __table_name__ = "doc_trees"
    __table_args__ = (
        UniqueConstraint("doc_uid", "doc_version", "build_uid", name="uq_kb_doc_trees_doc_ver_build"),
        Index("idx_kb_doc_trees_scope_doc", "tenant_id", "kb_id", "doc_uid"),
        Index("idx_kb_doc_trees_build_uid", "build_uid"),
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


class KbChunkEvidence(CustomBaseModel):
    """构建强隔离的在线切块证据与标准文号锚点表模型（publication 域独占写，evidence 域只读）。"""

    __table_name__ = "chunk_evidences"
    __enable_audit_columns__ = False
    __table_args__ = (
        UniqueConstraint("build_uid", "chunk_uid", name="uq_kb_chunk_evidences_build_chunk"),
        UniqueConstraint("point_id", name="uq_kb_chunk_evidences_point_id"),
        Index("idx_kb_chunk_evidences_scope_anchor", "tenant_id", "kb_id", "generation", "std_code", "clause_no"),
        Index("idx_kb_chunk_evidences_scope_doc_build", "tenant_id", "kb_id", "doc_uid", "build_uid"),
        Index("idx_kb_chunk_evidences_scope_chunk_uid", "tenant_id", "kb_id", "chunk_uid"),
        Index(
            "idx_kb_chunk_evidences_scope_gen_clause",
            "tenant_id",
            "kb_id",
            "generation",
            "clause_no",
            postgresql_where=sa.text("clause_no IS NOT NULL"),
        ),
        Index("idx_kb_chunk_evidences_scope_build_node", "tenant_id", "kb_id", "build_uid", "node_id"),
        Index("idx_kb_chunk_evidences_scope_build_page", "tenant_id", "kb_id", "build_uid", "page_start"),
        Index(
            "idx_kb_chunk_evidences_tag_facets_gin",
            "tag_facets_json",
            postgresql_using="gin",
            postgresql_ops={"tag_facets_json": "jsonb_path_ops"},
        ),
        {
            "comment": "构建隔离在线切块证据与标准文号锚点表",
        },
    )

    tenant_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="租户标识")
    kb_id: Mapped[str] = mapped_column(String(64), nullable=False, comment="知识库标识")
    doc_uid: Mapped[str] = mapped_column(String(36), nullable=False, comment="关联文档唯一标识")
    doc_version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, comment="文档版本号")
    generation: Mapped[int] = mapped_column(Integer, nullable=False, default=1, comment="索引代际号")
    build_uid: Mapped[str] = mapped_column(String(36), nullable=False, comment="构建唯一标识")
    point_id: Mapped[str] = mapped_column(String(36), nullable=False, comment="向量引擎确定性点标识")
    chunk_uid: Mapped[str] = mapped_column(String(64), nullable=False, comment="切块确定性唯一标识")
    chunk_index: Mapped[int] = mapped_column(Integer, nullable=False, default=0, comment="构建内切块顺序号")
    node_id: Mapped[str] = mapped_column(String(128), nullable=False, default="", comment="所属语法树节点标识")
    parent_node_id: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="父级语法树节点标识")
    doc_title: Mapped[str] = mapped_column(Text, nullable=False, default="", comment="文档标题")
    heading_path: Mapped[str] = mapped_column(Text, nullable=False, default="", comment="章节标题层级路径")
    chunk_text: Mapped[str] = mapped_column(Text, nullable=False, default="", comment="用于展示与重排的切块正文")
    raw_text: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
        default=None,
        comment="仅当无法由 chunk_text 偏移还原时的独立原始切块文本",
    )
    raw_text_offset: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        server_default="0",
        comment="原始切块正文在 chunk_text 中的起始字符偏移",
    )
    page_start: Mapped[int] = mapped_column(Integer, nullable=False, default=1, comment="起始页码")
    std_code: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="规范化标准文号锚点")
    clause_no: Mapped[str | None] = mapped_column(String(128), nullable=True, comment="规范化条款号锚点")
    doc_year: Mapped[int | None] = mapped_column(Integer, nullable=True, comment="文档年份属性")
    tag_facets_json: Mapped[list[str]] = mapped_column(JSON_VARIANT, nullable=False, default=list, comment="受控标签分面列表")
    prov_boxes_json: Mapped[list[dict[str, Any]]] = mapped_column(JSON_VARIANT, nullable=False, default=list, comment="版面精确出处坐标框列表")
    token_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0, comment="切块估算 Token 数")

    @property
    def resolved_raw_text(self) -> str:
        """从在线证据行无损还原原始未加标题前缀的切块正文。"""
        return resolve_evidence_raw_text(self.chunk_text, self.raw_text, self.raw_text_offset)


__all__ = [
    "KbActivePointer",
    "KbBulkAdmission",
    "KbChunkEvidence",
    "KbDocBuild",
    "KbDocTree",
    "KbDocVersion",
    "KbDocument",
    "KbIngestRun",
    "KbIngestSubmission",
]
