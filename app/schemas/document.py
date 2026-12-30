# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:25:00
# @Author  : yangyuexiong
# @File    : document.py
"""文档提交、详情、DOM 目录树、切块分页、执行记录与增量事件契约。"""

import base64
import binascii
from datetime import date
from typing import Any, Literal

from pydantic import BaseModel, Field, PrivateAttr, model_validator


class DocumentCreateIn(BaseModel):
    """文档入库提交请求契约。"""

    title: str = Field(
        ...,
        min_length=1,
        max_length=512,
        description="文档标题",
        examples=["ISO/IEC 27001-2022 信息安全管理体系要求"],
    )
    content: str | None = Field(
        default=None,
        min_length=1,
        max_length=10_000_000,
        description="文档原始内容（支持 Markdown、纯文本或内联 PDF 文本流，与 content_base64 二选一）",
        examples=["# 第1章 总则\n本规范代替 ISO/IEC 27001-2013。"],
    )
    content_base64: str | None = Field(
        default=None,
        min_length=1,
        max_length=14_000_000,
        description=(
            "内联二进制文件的 Base64 编码（仅限约 10 MB 以内小文件，与 content 二选一；"
            "超过 10 MB 至 100 MB 的大文件请使用 POST /v1/documents/upload 二进制表单流式接口）"
        ),
        examples=["IyDnrKwx56ugIOaAu+WImeOAgg=="],
    )
    mime_type: str = Field(
        default="text/markdown",
        min_length=1,
        max_length=128,
        description="文档 MIME 类型",
        examples=["text/markdown"],
    )
    client_doc_id: str | None = Field(
        default=None,
        min_length=1,
        max_length=256,
        description="上游业务系统幂等文档标识（用于同文档幂等短路与蓝绿升版）",
        examples=["iso-27001-2022"],
    )
    effective_date: date | None = Field(
        default=None,
        description="文档生效日期",
        examples=["2025-05-01"],
    )
    vision_policy: Literal["strict", "allow_partial"] = Field(
        default="strict",
        description="无视觉模型时遇到混合扫描页的策略（strict 拒收 / allow_partial 降级跳过）",
        examples=["strict"],
    )
    caller_tags: list[str] = Field(
        default_factory=list,
        max_length=64,
        description="调用方附加的业务标签列表",
        examples=[["org_domain:信息安全", "doc_type:管理规范"]],
    )
    directory_id: str | None = Field(
        default=None,
        max_length=128,
        description="可选控制台归属目录标识",
    )
    mode: Literal["auto", "create", "replace"] = Field(
        default="auto",
        description="提交意图模式（auto 自动兼容 / create 显式新增 / replace 显式换版）",
    )
    target_doc_uid: str | None = Field(
        default=None,
        min_length=1,
        max_length=36,
        description="显式换版目标文档全局唯一标识（mode=replace 时使用）",
    )
    expected_version: int | None = Field(
        default=None,
        ge=1,
        description="显式换版期望当前最新版本号（不匹配返回 409/40914）",
    )
    _decoded_raw_bytes: bytes | None = PrivateAttr(default=None)

    @model_validator(mode="after")
    def validate_content_source(self) -> "DocumentCreateIn":
        """校验文档至少提供文本内容或合法的非空 Base64 原始字节并缓存解码结果。"""
        if self.content is None and self.content_base64 is None:
            raise ValueError("content 与 content_base64 至少需提供一项")
        if self.content_base64 is not None:
            compact = "".join(self.content_base64.split())
            if not compact:
                raise ValueError("content_base64 不能为空白字符串")
            try:
                decoded = base64.b64decode(compact, validate=True)
            except (binascii.Error, ValueError) as exc:
                raise ValueError("content_base64 不是合法的 Base64 编码") from exc
            if not decoded:
                raise ValueError("content_base64 解码后的内容不能为空")
            self._decoded_raw_bytes = decoded
        return self

    def decode_raw_bytes(self) -> bytes:
        """将请求中的 Base64 或 UTF-8 文本解码为原始字节流（复用校验阶段已缓存结果）。"""
        if self._decoded_raw_bytes is not None:
            return self._decoded_raw_bytes
        if self.content_base64 is not None:
            compact = "".join(self.content_base64.split())
            decoded = base64.b64decode(compact, validate=True)
            self._decoded_raw_bytes = decoded
            return decoded
        if self.content is not None:
            return self.content.encode("utf-8")
        raise ValueError("content 与 content_base64 至少需提供一项")


class UploadCapabilitiesOut(BaseModel):
    """服务端实时下发的上传能力、限额与观察等待配置契约。"""

    max_concurrent_uploads: int = Field(..., ge=1, description="多选上传并发上限")
    max_upload_bytes: int = Field(..., ge=1, description="单文件 multipart 上传上限字节数（含上界）")
    multipart_overhead_bytes: int = Field(..., ge=0, description="multipart 表单字段与边界额外预算字节数")
    max_request_body_bytes: int = Field(..., ge=1, description="multipart 请求体总字节上限")
    max_inline_json_bytes: int = Field(..., ge=1, description="POST /v1/documents 内联 JSON 载荷字节上限")
    temp_disk_budget_bytes: int = Field(..., ge=1, description="服务端在途上传临时盘总预算字节数")
    default_wait_timeout_ms: int = Field(..., ge=0, description="默认等待超时毫秒数（0 表示直接 202 异步受理）")
    max_wait_timeout_ms: int = Field(..., ge=0, description="允许的最大只读观察等待毫秒数")
    min_bandwidth_bps: int = Field(..., ge=1, description="传输超时计算所依据的最低支持带宽（字节/秒）")
    vision_available: bool = Field(..., description="当前服务端是否已配置可用视觉解析能力")
    supported_formats: list[str] = Field(default_factory=list, description="支持上传解析的文档格式扩展名列表")
    allow_replace: bool = Field(default=True, description="是否允许通过 target_doc_uid / expected_version 显式换版")


class DocumentSubmitOut(BaseModel):
    """文档提交与蓝绿构建结果响应契约。"""

    doc_uid: str = Field(
        ...,
        min_length=1,
        max_length=36,
        description="文档全局唯一标识（UUIDv7）",
        examples=["0194b1a0-0000-7000-8000-000000000001"],
    )
    run_uid: str = Field(
        ...,
        min_length=1,
        max_length=36,
        description="本次入库执行唯一标识（UUIDv7）",
        examples=["0194b1a0-0000-7000-8000-000000000002"],
    )
    build_uid: str | None = Field(
        default=None,
        min_length=1,
        max_length=36,
        description="本次隔离写入构建唯一标识（认领前为空，认领后由 Worker 分配）",
        examples=["0194b1a0-0000-7000-8000-000000000003"],
    )
    release_code: str = Field(
        ...,
        min_length=1,
        max_length=128,
        description="本次入库使用的知识库发布编码",
        examples=["default-enterprise@1"],
    )
    doc_version: int = Field(
        ...,
        ge=1,
        description="本次提交对应的文档源版本号",
        examples=[1],
    )
    active_version: int = Field(
        ...,
        ge=0,
        description="当前对外检索可见的生效版本号",
        examples=[1],
    )
    lifecycle_status: str = Field(
        ...,
        min_length=1,
        max_length=32,
        description="文档业务生命周期状态",
        examples=["ACTIVE"],
    )
    ingest_status: str = Field(
        ...,
        min_length=1,
        max_length=32,
        description="文档入库流水线执行状态",
        examples=["COMPLETED"],
    )
    chunk_count: int = Field(
        ...,
        ge=0,
        description="本次构建产出的有效切块数量",
        examples=[12],
    )
    warnings: list[dict[str, Any]] = Field(
        default_factory=list,
        description="预检与解析阶段产生的告警列表",
        examples=[[]],
    )
    idempotent_hit: bool = Field(
        default=False,
        description="是否命中同内容幂等短路",
        examples=[False],
    )


class DocumentDetailOut(BaseModel):
    """文档热状态详情响应契约。"""

    doc_uid: str = Field(
        ...,
        min_length=1,
        max_length=36,
        description="文档全局唯一标识",
        examples=["0194b1a0-0000-7000-8000-000000000001"],
    )
    tenant_id: str = Field(
        ...,
        min_length=1,
        max_length=64,
        description="租户标识",
        examples=["default-tenant"],
    )
    kb_id: str = Field(
        ...,
        min_length=1,
        max_length=64,
        description="知识库标识",
        examples=["default-kb"],
    )
    client_doc_id: str | None = Field(
        default=None,
        max_length=256,
        description="上游业务系统幂等文档标识",
        examples=["iso-27001-2022"],
    )
    title: str = Field(
        ...,
        min_length=1,
        max_length=512,
        description="文档标题",
        examples=["ISO/IEC 27001-2022 信息安全管理体系要求"],
    )
    mime_type: str = Field(
        ...,
        min_length=1,
        max_length=128,
        description="文档 MIME 类型",
        examples=["text/markdown"],
    )
    std_series_key: str | None = Field(
        default=None,
        max_length=128,
        description="归一化文档系列号",
        examples=["ISO/IEC_27001"],
    )
    std_year: int | None = Field(
        default=None,
        ge=1900,
        le=2999,
        description="标准发布年份",
        examples=[2025],
    )
    doc_sha256: str = Field(
        ...,
        min_length=1,
        max_length=64,
        description="原件 SHA-256 摘要",
        examples=["e3b0c44298fc1c149afbf4c8996fb924"],
    )
    latest_version: int = Field(
        ...,
        ge=1,
        description="最新写入版本号",
        examples=[1],
    )
    active_version: int = Field(
        ...,
        ge=0,
        description="当前读可见版本号",
        examples=[1],
    )
    active_build_uid: str | None = Field(
        default=None,
        max_length=36,
        description="当前生效构建唯一标识",
        examples=["0194b1a0-0000-7000-8000-000000000003"],
    )
    lifecycle_status: str = Field(
        ...,
        min_length=1,
        max_length=32,
        description="文档业务生命周期状态",
        examples=["ACTIVE"],
    )
    effective_date: date | None = Field(
        default=None,
        description="文档生效日期",
        examples=["2025-05-01"],
    )
    superseded_by_doc_uid: str | None = Field(
        default=None,
        max_length=36,
        description="替代本文档的新文档唯一标识",
        examples=[None],
    )
    ingest_status: str = Field(
        ...,
        min_length=1,
        max_length=32,
        description="文档入库状态",
        examples=["COMPLETED"],
    )
    processing_epoch: int = Field(
        ...,
        ge=0,
        description="当前执行围栏令牌代数",
        examples=[1],
    )
    crash_count: int = Field(
        ...,
        ge=0,
        description="连续崩溃次数",
        examples=[0],
    )
    docpack_object_key: str | None = Field(
        default=None,
        max_length=512,
        description="归档包对象存储键",
        examples=["ab/cd/0194b1a0-0000-7000-8000-000000000001_v1.zip"],
    )
    latest_run_uid: str | None = Field(
        default=None,
        max_length=36,
        description="最近一次入库执行唯一标识（只读投影）",
    )
    visible: bool = Field(
        default=False,
        description="当前文档在生效代际下是否对读侧可见",
    )
    latest_run: dict[str, Any] | None = Field(
        default=None,
        description="最近一次入库任务结构化状态摘要（与生效版本解耦）",
    )
    pipeline_name: str | None = Field(
        default=None,
        max_length=128,
        description="实际执行的入库流水线名称",
    )
    compiled_digest: str | None = Field(
        default=None,
        max_length=128,
        description="编译流水线摘要哈希",
    )
    operator_traces: list[dict[str, Any]] = Field(
        default_factory=list,
        description="按序执行的流水线算子耗时与输出摘要明细",
    )
    vision_metrics: dict[str, Any] = Field(
        default_factory=dict,
        description="视觉解析阶段统计指标",
    )
    repair_metrics: dict[str, Any] = Field(
        default_factory=dict,
        description="结构修复阶段统计指标",
    )
    ontology_metrics: dict[str, Any] = Field(
        default_factory=dict,
        description="本体挂载阶段统计指标",
    )


class DocumentDomOut(BaseModel):
    """文档统一 DOM 导航目录树与告警响应契约。"""

    doc_uid: str = Field(
        ...,
        min_length=1,
        max_length=36,
        description="文档全局唯一标识",
        examples=["0194b1a0-0000-7000-8000-000000000001"],
    )
    doc_version: int = Field(
        ...,
        ge=1,
        description="文档版本号",
        examples=[1],
    )
    build_uid: str = Field(
        ...,
        min_length=1,
        max_length=36,
        description="构建唯一标识",
        examples=["0194b1a0-0000-7000-8000-000000000003"],
    )
    total_tokens: int = Field(
        ...,
        ge=0,
        description="文档总 Token 估算值",
        examples=[1280],
    )
    tree: dict[str, Any] = Field(
        default_factory=dict,
        description="统一 DOM 目录树与页级探针详情",
        examples=[
            {
                "doc_title": "ISO/IEC 27001-2022",
                "root_nodes": [],
            },
        ],
    )
    warnings: list[dict[str, Any]] = Field(
        default_factory=list,
        description="解析与降级告警列表",
        examples=[[]],
    )


class DocumentDocPackOut(BaseModel):
    """文档 Indexed ZIP64 归档包目录索引与单条目随机读取响应契约。"""

    doc_uid: str = Field(
        ...,
        min_length=1,
        max_length=36,
        description="文档全局唯一标识",
        examples=["0194b1a0-0000-7000-8000-000000000001"],
    )
    doc_version: int = Field(
        ...,
        ge=1,
        description="当前生效文档版本号",
        examples=[1],
    )
    build_uid: str | None = Field(
        default=None,
        max_length=36,
        description="当前生效构建唯一标识",
        examples=["0194b1a0-0000-7000-8000-000000000003"],
    )
    docpack_object_key: str = Field(
        ...,
        min_length=1,
        max_length=512,
        description="归档包对象存储键",
        examples=["ab/cd/0194b1a0-0000-7000-8000-000000000001_v1.zip"],
    )
    entries: list[dict[str, Any]] = Field(
        default_factory=list,
        description="Indexed ZIP64 归档包内全部条目的偏移与压缩元数据列表",
        examples=[[]],
    )
    entry_name: str | None = Field(
        default=None,
        max_length=256,
        description="本次随机读取的归档条目名称（未指定 entry 参数时为空）",
        examples=["dom.json"],
    )
    content_type: str | None = Field(
        default=None,
        max_length=128,
        description="目标条目的媒体类型",
        examples=["application/json"],
    )
    content_encoding: str | None = Field(
        default=None,
        max_length=32,
        description="返回内容解码方式（json / utf-8 / base64）",
        examples=["json"],
    )
    size_bytes: int | None = Field(
        default=None,
        ge=0,
        description="目标条目解压后的字节长度",
        examples=[2048],
    )
    sha256: str | None = Field(
        default=None,
        max_length=64,
        description="目标条目解压后的 SHA-256 摘要",
        examples=["e3b0c44298fc1c149afbf4c8996fb924"],
    )
    content: Any = Field(
        default=None,
        description="目标条目的解码内容（JSON 对象/列表、UTF-8 文本或 Base64 字节串）",
        examples=[None],
    )


class DocumentChunkOut(BaseModel):
    """单个文档检索切块响应契约。"""

    chunk_uid: str = Field(
        ...,
        min_length=1,
        max_length=36,
        description="切块确定性唯一标识（UUIDv5）",
        examples=["9a7b3c4d-0000-5000-8000-000000000001"],
    )
    doc_uid: str = Field(
        ...,
        min_length=1,
        max_length=36,
        description="所属文档唯一标识",
        examples=["0194b1a0-0000-7000-8000-000000000001"],
    )
    doc_version: int = Field(
        ...,
        ge=1,
        description="所属文档版本号",
        examples=[1],
    )
    build_uid: str = Field(
        ...,
        min_length=1,
        max_length=36,
        description="所属构建唯一标识",
        examples=["0194b1a0-0000-7000-8000-000000000003"],
    )
    chunk_index: int = Field(
        ...,
        ge=0,
        description="文档内切块顺序索引（从 0 开始）",
        examples=[0],
    )
    node_id: str = Field(
        ...,
        min_length=1,
        max_length=64,
        description="对应 DOM 节点标识",
        examples=["n-1"],
    )
    parent_node_id: str | None = Field(
        default=None,
        max_length=64,
        description="父级 DOM 节点标识",
        examples=["n-0"],
    )
    doc_title: str = Field(
        ...,
        min_length=1,
        max_length=512,
        description="所属文档标题",
        examples=["ISO/IEC 27001-2022 信息安全管理体系要求"],
    )
    heading_path: str = Field(
        ...,
        max_length=1024,
        description="祖先章节路径前缀",
        examples=["ISO/IEC 27001-2022 > 第1章 总则"],
    )
    chunk_text: str = Field(
        ...,
        min_length=1,
        description="带祖先路径上下文的检索切块正文",
        examples=["[路径: ISO/IEC 27001-2022 > 第1章 总则]\n本规范适用于企业信息安全管理体系建设与评审。"],
    )
    page_start: int = Field(
        ...,
        ge=1,
        description="切块起始页码（从 1 开始）",
        examples=[1],
    )
    std_code: str | None = Field(
        default=None,
        max_length=128,
        description="所属文档系列号",
        examples=["ISO/IEC_27001"],
    )
    doc_year: int | None = Field(
        default=None,
        ge=1900,
        le=2999,
        description="所属文档年份",
        examples=[2022],
    )
    tag_facets: list[str] = Field(
        default_factory=list,
        description="切块携带的标签分面列表",
        examples=[["doc_type:管理规范", "org_domain:信息安全"]],
    )
    prov_boxes: list[dict[str, Any]] = Field(
        default_factory=list,
        description="版面溯源坐标边界框列表",
        examples=[[]],
    )
    token_count: int = Field(
        ...,
        ge=0,
        description="切块估算 Token 数",
        examples=[120],
    )
    concept_uids: list[str] = Field(
        default_factory=list,
        description="切块关联的受控本体概念标识列表",
        examples=[[]],
    )
    entity_uids: list[str] = Field(
        default_factory=list,
        description="切块关联的受控资产实体标识列表",
        examples=[[]],
    )
    assertions: list[dict[str, Any]] = Field(
        default_factory=list,
        description="切块抽取或绑定的候选断言载荷列表",
        examples=[[]],
    )


class DocumentChunkPageOut(BaseModel):
    """文档切块分页响应契约。"""

    records: list[DocumentChunkOut] = Field(
        default_factory=list,
        description="当前页切块列表",
        examples=[[]],
    )
    now_page: int = Field(
        ...,
        ge=1,
        description="当前页码",
        examples=[1],
    )
    total: int = Field(
        ...,
        ge=0,
        description="切块总条数",
        examples=[12],
    )


class DocumentDeleteOut(BaseModel):
    """文档逻辑删除响应契约。"""

    doc_uid: str = Field(
        ...,
        min_length=1,
        max_length=36,
        description="被删除的文档唯一标识",
        examples=["0194b1a0-0000-7000-8000-000000000001"],
    )
    lifecycle_status: str = Field(
        ...,
        min_length=1,
        max_length=32,
        description="删除后的文档生命周期状态",
        examples=["DELETED"],
    )
    deleted: bool = Field(
        default=True,
        description="是否删除成功",
        examples=[True],
    )


class IngestRunOut(BaseModel):
    """单次文档入库执行详情响应契约。"""

    run_uid: str = Field(
        ...,
        min_length=1,
        max_length=36,
        description="入库执行唯一标识",
        examples=["0194b1a0-0000-7000-8000-000000000002"],
    )
    tenant_id: str = Field(
        ...,
        min_length=1,
        max_length=64,
        description="租户标识",
        examples=["default-tenant"],
    )
    kb_id: str = Field(
        ...,
        min_length=1,
        max_length=64,
        description="知识库标识",
        examples=["default-kb"],
    )
    doc_uid: str = Field(
        ...,
        min_length=1,
        max_length=36,
        description="关联文档唯一标识",
        examples=["0194b1a0-0000-7000-8000-000000000001"],
    )
    doc_version: int = Field(
        ...,
        ge=1,
        description="目标文档版本号",
        examples=[1],
    )
    generation: int = Field(
        ...,
        ge=1,
        description="目标索引代际号",
        examples=[1],
    )
    release_code: str = Field(
        ...,
        min_length=1,
        max_length=128,
        description="执行绑定的发布编码",
        examples=["default-enterprise@1"],
    )
    build_uid: str | None = Field(
        default=None,
        min_length=1,
        max_length=36,
        description="隔离写入构建唯一标识（认领前为空，认领后由 Worker 分配）",
        examples=["0194b1a0-0000-7000-8000-000000000003"],
    )
    run_epoch: int = Field(
        ...,
        ge=0,
        description="执行围栏令牌代数",
        examples=[1],
    )
    run_status: str = Field(
        ...,
        min_length=1,
        max_length=32,
        description="执行运行状态",
        examples=["SUCCEEDED"],
    )
    outcome: str | None = Field(
        default=None,
        max_length=32,
        description="任务完成质量结果（NORMAL/DEGRADED）",
        examples=["NORMAL"],
    )
    current_stage: str = Field(
        ...,
        min_length=1,
        max_length=64,
        description="当前执行阶段名称",
        examples=["completed"],
    )
    stage: str | None = Field(
        default=None,
        max_length=64,
        description="当前或失败阶段标识",
        examples=["parsing"],
    )
    checkpoint: dict[str, Any] | None = Field(
        default=None,
        description="断点续跑检查点快照",
        examples=[
            {
                "chunk_count": 12,
            },
        ],
    )
    error_code: str | None = Field(
        default=None,
        max_length=64,
        description="失败错误码",
        examples=[None],
    )
    error_detail: str | None = Field(
        default=None,
        max_length=2000,
        description="失败错误详情",
        examples=[None],
    )
    progress_pct: int = Field(
        default=0,
        ge=0,
        le=100,
        description="当前入库执行进度百分比（0–100）",
        examples=[100],
    )
    warnings: list[dict[str, Any]] = Field(
        default_factory=list,
        description="预检与解析阶段产生的告警列表",
        examples=[[]],
    )
    retryable: bool = Field(
        default=False,
        description="当前执行失败或取消后是否允许重试",
        examples=[False],
    )
    trace_id: str | None = Field(
        default=None,
        max_length=128,
        description="关联请求或任务链路追踪标识",
        examples=[None],
    )
    ingest_status: str | None = Field(
        default=None,
        max_length=32,
        description="关联文档当前入库状态",
        examples=["COMPLETED"],
    )


class IngestRunCancelOut(BaseModel):
    """入库执行协作取消结果响应契约。"""

    run_uid: str = Field(
        ...,
        min_length=1,
        max_length=36,
        description="入库执行唯一标识",
        examples=["0194b1a0-0000-7000-8000-000000000002"],
    )
    tenant_id: str = Field(
        ...,
        min_length=1,
        max_length=64,
        description="租户标识",
        examples=["default-tenant"],
    )
    kb_id: str = Field(
        ...,
        min_length=1,
        max_length=64,
        description="知识库标识",
        examples=["default-kb"],
    )
    doc_uid: str = Field(
        ...,
        min_length=1,
        max_length=36,
        description="关联文档唯一标识",
        examples=["0194b1a0-0000-7000-8000-000000000001"],
    )
    run_status: str = Field(
        ...,
        min_length=1,
        max_length=32,
        description="取消后的入库执行状态",
        examples=["CANCELLED"],
    )
    current_stage: str = Field(
        ...,
        min_length=1,
        max_length=64,
        description="取消后的执行阶段标识",
        examples=["cancelled"],
    )
    cancelled: bool = Field(
        default=True,
        description="是否处于已取消状态",
        examples=[True],
    )
    already_terminal: bool = Field(
        default=False,
        description="请求前是否已处于取消终态（幂等命中）",
        examples=[False],
    )


class OutboxEventOut(BaseModel):
    """增量事件游标单条发件箱事件契约。"""

    seq: int = Field(
        ...,
        ge=1,
        description="全局单调递增事件序号",
        examples=[1],
    )
    kb_id: str | None = Field(
        default=None,
        max_length=64,
        description="事件所属知识库标识",
        examples=["default-kb"],
    )
    dedup_key: str | None = Field(
        default=None,
        max_length=128,
        description="稳定幂等去重键（重投保持不变）",
        examples=["upsert:0194b1a0:v1:build1"],
    )
    doc_uid: str = Field(
        ...,
        min_length=1,
        max_length=36,
        description="关联文档唯一标识",
        examples=["0194b1a0-0000-7000-8000-000000000001"],
    )
    doc_version: int = Field(
        ...,
        ge=1,
        description="关联文档版本号",
        examples=[1],
    )
    build_uid: str | None = Field(
        default=None,
        max_length=36,
        description="关联构建唯一标识",
        examples=["0194b1a0-0000-7000-8000-000000000003"],
    )
    event_type: str = Field(
        ...,
        min_length=1,
        max_length=32,
        description="发件箱事件类型",
        examples=["UPSERT_INDEX"],
    )
    payload: dict[str, Any] = Field(
        default_factory=dict,
        description="事件负载 JSON 字典",
        examples=[
            {
                "chunk_count": 12,
            },
        ],
    )
    target_mask: int = Field(
        ...,
        ge=1,
        description="目标消费位图掩码",
        examples=[1],
    )
    done_mask: int = Field(
        ...,
        ge=0,
        description="已完成目标位图掩码",
        examples=[0],
    )
    retry_count: int = Field(
        ...,
        ge=0,
        description="重试次数",
        examples=[0],
    )


class OutboxEventListOut(BaseModel):
    """增量拉取事件游标响应契约。"""

    events: list[OutboxEventOut] = Field(
        default_factory=list,
        description="增量事件列表（按 seq 升序）",
        examples=[[]],
    )
    next_seq: int = Field(
        ...,
        ge=0,
        description="下一次增量拉取使用的游标序号",
        examples=[1],
    )
    has_more: bool = Field(
        default=False,
        description="是否仍有更多未拉取事件",
        examples=[False],
    )


class DocumentMetadataUpdateIn(BaseModel):
    """更新文档标签与归属目录请求契约。"""

    tags: list[str] | None = Field(default=None, max_length=64, description="替换后的业务标签列表")
    directory_id: str | None = Field(default=None, max_length=128, description="更新后的归属目录标识")


class DocumentListItemOut(BaseModel):
    """文档分页列表单条记录契约。"""

    doc_uid: str
    kb_id: str
    title: str
    mime_type: str
    std_series_key: str | None = None
    std_year: int | None = None
    active_version: int = 0
    active_build_uid: str | None = None
    visible: bool = False
    latest_version: int = 1
    lifecycle_status: str
    ingest_status: str
    chunk_count: int = 0
    table_count: int = 0
    page_count: int = 1
    total_tokens: int = 0
    tags: list[str] = Field(default_factory=list)
    directory_id: str = ""
    run_uid: str | None = None
    run_status: str | None = None
    current_stage: str | None = None
    ingest_progress: int | None = None
    error_code: str | None = None
    error_detail: str | None = None
    warnings_count: int = 0
    retryable: bool = False
    latest_run: dict[str, Any] | None = None
    amendment_note: str | None = None
    docpack_object_key: str | None = None
    updated_at: str


class DocumentListPageOut(BaseModel):
    """文档分页列表响应契约。"""

    records: list[DocumentListItemOut] = Field(default_factory=list)
    now_page: int = 1
    total: int = 0
