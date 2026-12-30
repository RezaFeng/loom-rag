# -*- coding: utf-8 -*-
"""入库解析算子共享运行时依赖容器与基础输入规范化辅助函数。"""

from __future__ import annotations

import inspect
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from typing import Any

from app.core.custom_exception import CustomException
from app.core.enums import QoSPriority
from app.documents.decoders import DocumentFormat, bind_document_ir_source, decode_document
from app.documents.tagging import ChatCompletionsGateway, TaxonomyTagSpec
from app.documents.window_runner import (
    CancelCheckCallback,
    PageVisionResolver,
    WindowBudgetConfig,
    WindowCheckpointLoader,
    WindowCheckpointSaver,
    WindowCheckpointSink,
)
from app.integrations.vision_spi import VisionProviderRegistry
from app.pipelines.contracts import SourceRef, UnifiedDOM

TaxonomyPoolPort = Callable[[dict[str, Any]], Awaitable[Sequence[TaxonomyTagSpec]] | Sequence[TaxonomyTagSpec]]

IMAGE_FORMATS: frozenset[DocumentFormat] = frozenset(
    {
        DocumentFormat.PNG,
        DocumentFormat.JPEG,
        DocumentFormat.TIFF,
        DocumentFormat.GIF,
        DocumentFormat.WEBP,
    },
)
OFFICE_FORMATS: frozenset[DocumentFormat] = frozenset(
    {
        DocumentFormat.DOCX,
        DocumentFormat.DOC,
        DocumentFormat.PPTX,
        DocumentFormat.PPT,
    },
)
SPREADSHEET_FORMATS: frozenset[DocumentFormat] = frozenset(
    {
        DocumentFormat.XLSX,
        DocumentFormat.XLSB,
        DocumentFormat.XLS,
        DocumentFormat.ODS,
        DocumentFormat.CSV,
    },
)
MARKUP_TEXT_FORMATS: frozenset[DocumentFormat] = frozenset(
    {
        DocumentFormat.HTML,
        DocumentFormat.MARKDOWN,
        DocumentFormat.TEXT,
    },
)
IMAGE_MIME_BY_FORMAT: dict[DocumentFormat, str] = {
    DocumentFormat.PNG: "image/png",
    DocumentFormat.JPEG: "image/jpeg",
    DocumentFormat.TIFF: "image/tiff",
    DocumentFormat.GIF: "image/gif",
    DocumentFormat.WEBP: "image/webp",
}


@dataclass(frozen=True, slots=True)
class IngestRuntimeDeps:
    """入库解析算子共享的只读运行时依赖上下文（替代巨石闭包捕获）。"""

    doc_title: str
    tenant_id: str
    kb_id: str
    doc_uid: str
    doc_version: int
    build_uid: str
    vision_policy: str = "strict"
    caller_tags: list[str] | None = None
    vision_resolver: PageVisionResolver | None = None
    vision_registry: VisionProviderRegistry | None = None
    window_budget: WindowBudgetConfig | None = None
    on_window_checkpoint: WindowCheckpointSink | None = None
    save_window_checkpoint: WindowCheckpointSaver | None = None
    load_latest_window_checkpoint: WindowCheckpointLoader | None = None
    is_cancelled: CancelCheckCallback | None = None
    taxonomy_pool_port: TaxonomyPoolPort | None = None
    tag_gateway: ChatCompletionsGateway | None = None
    qos_priority: QoSPriority = QoSPriority.P1_FASTTRACK


def family_for_format(doc_format: DocumentFormat) -> str:
    """将统一文档格式枚举映射为五大输入族标识。"""
    if doc_format in (DocumentFormat.PDF, DocumentFormat.OFD):
        return "pdf_ofd"
    if doc_format in IMAGE_FORMATS:
        return "image"
    if doc_format in OFFICE_FORMATS:
        return "office_doc"
    if doc_format in SPREADSHEET_FORMATS:
        return "spreadsheet"
    return "markup_text"


def document_format_from_dom(dom: UnifiedDOM) -> DocumentFormat:
    """从原始 IR 的格式标识安全还原 ``DocumentFormat`` 枚举。"""
    try:
        return DocumentFormat(dom.doc_format)
    except ValueError:
        return DocumentFormat.TEXT


def finalize_raw_dom(
    source: SourceRef,
    dom: UnifiedDOM,
    *,
    input_family: str,
    max_pages: int | None = None,
    extra_warnings: list[dict[str, Any]] | None = None,
) -> UnifiedDOM:
    """绑定来源与解码出处并统一校验页数预算，产出跨算子传递的 ``document_ir/v1`` 原始 IR。"""
    if max_pages is not None and len(dom.pages) > max_pages:
        raise CustomException(
            status_code=413,
            detail=f"文档页数 {len(dom.pages)} 超出算子上限 {max_pages}",
            custom_code=41301,
        )
    if extra_warnings:
        dom.warnings.extend(extra_warnings)
    return bind_document_ir_source(dom, source=source, input_family=input_family)


def coerce_source_ref(node_input: Any) -> SourceRef:
    """从算子输入中提取只读 ``SourceRef``。"""
    if isinstance(node_input, SourceRef):
        return node_input
    if isinstance(node_input, dict) and isinstance(node_input.get("source"), SourceRef):
        return node_input["source"]
    raise CustomException(
        status_code=500,
        detail="解码算子缺少合法的 SourceRef 输入",
        custom_code=50023,
    )


def coerce_document_dom(node_input: Any) -> UnifiedDOM:
    """从算子输入中提取 ``UnifiedDOM`` 原始 IR；仅在明确传入 ``SourceRef`` 时执行通用解码。"""
    if isinstance(node_input, UnifiedDOM):
        return node_input
    source = coerce_source_ref(node_input)
    dom = decode_document(source.filename, source.raw_bytes, mime_type=source.mime_type)
    return finalize_raw_dom(
        source,
        dom,
        input_family=family_for_format(document_format_from_dom(dom)),
    )


async def invoke_heartbeat_callback(
    callback: Callable[..., Any] | None,
    checkpoint: dict[str, Any],
) -> None:
    """在窗口或批次边界安全触发租约心跳续期或检查点回调。"""
    if callback is None:
        return
    accepts_arg = True
    try:
        sig = inspect.signature(callback)
        positional_params = [
            param for param in sig.parameters.values() if param.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
        ]
        has_varargs = any(param.kind == inspect.Parameter.VAR_POSITIONAL for param in sig.parameters.values())
        if not positional_params and not has_varargs:
            accepts_arg = False
    except (TypeError, ValueError):
        accepts_arg = True

    result = callback(checkpoint) if accepts_arg else callback()
    if inspect.isawaitable(result):
        await result


__all__ = [
    "IMAGE_FORMATS",
    "IMAGE_MIME_BY_FORMAT",
    "MARKUP_TEXT_FORMATS",
    "OFFICE_FORMATS",
    "SPREADSHEET_FORMATS",
    "IngestRuntimeDeps",
    "TaxonomyPoolPort",
    "coerce_document_dom",
    "coerce_source_ref",
    "document_format_from_dom",
    "family_for_format",
    "finalize_raw_dom",
    "invoke_heartbeat_callback",
]
