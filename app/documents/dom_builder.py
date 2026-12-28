# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 20:20:00
# @Author  : yangyuexiong
# @File    : dom_builder.py
"""统一文档结构（Unified DOM）多格式解析器与窗口化五层结构构建入口。"""

from app.core.enums import BBoxPrecision
from app.documents.decoders import DocumentFormat, bind_document_ir_source, decode_document
from app.documents.window_runner import WindowBudgetConfig, WindowedPassRunner
from app.pipelines.contracts import SourceRef, UnifiedDOM


def _family_for_dom(dom: UnifiedDOM) -> str:
    """按文档格式标识推导五大输入族名称。"""
    try:
        doc_format = DocumentFormat(dom.doc_format)
    except ValueError:
        return "markup_text"
    if doc_format in (DocumentFormat.PDF, DocumentFormat.OFD):
        return "pdf_ofd"
    if doc_format in (DocumentFormat.PNG, DocumentFormat.JPEG, DocumentFormat.TIFF, DocumentFormat.GIF, DocumentFormat.WEBP):
        return "image"
    if doc_format in (DocumentFormat.DOCX, DocumentFormat.DOC, DocumentFormat.PPTX, DocumentFormat.PPT):
        return "office_doc"
    if doc_format in (DocumentFormat.XLSX, DocumentFormat.XLSB, DocumentFormat.XLS, DocumentFormat.ODS, DocumentFormat.CSV):
        return "spreadsheet"
    return "markup_text"


def build_unified_dom(
    source: SourceRef,
    doc_title: str | None = None,
    allow_partial_vision: bool = False,
    vision_texts: dict[int, str] | None = None,
    vision_precisions: dict[int, BBoxPrecision] | None = None,
    window_budget: WindowBudgetConfig | None = None,
) -> UnifiedDOM:
    """将多格式源文档同步解码并构建为五层统一文档结构（Unified DOM）。

    底层复用 ``WindowedPassRunner.run_sync``，在不依赖异步事件循环的前提下提供跨窗标题栈、
    跨页续表拼接与视觉定位精度透传。

    Args:
        source: 只读源文件引用。
        doc_title: 可选文档标题，缺省时从首个一级标题或文件名推导。
        allow_partial_vision: 为 ``True`` 时在无 OCR 的扫描页位置插入 ``NodeVisionSkip`` 占位并记录告警。
        vision_texts: 可选页码（1 基）到视觉 OCR 文本的映射，用于为扫描页或乱码页注入正文内容。
        vision_precisions: 可选页码（1 基）到边界框定位精度的映射。
        window_budget: 可选窗口预算配置。

    Returns:
        构建完成的 ``UnifiedDOM`` 对象。
    """
    raw_dom = decode_document(source.filename, source.raw_bytes, mime_type=source.mime_type)
    bind_document_ir_source(raw_dom, source=source, input_family=_family_for_dom(raw_dom))
    runner = WindowedPassRunner(budget=window_budget)
    dom, _checkpoints = runner.run_sync(
        raw_dom,
        source=source,
        doc_title=doc_title,
        allow_partial_vision=allow_partial_vision,
        vision_texts=vision_texts,
        vision_precisions=vision_precisions,
    )
    return dom


__all__ = [
    "WindowBudgetConfig",
    "build_unified_dom",
]
