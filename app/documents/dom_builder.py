# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 20:20:00
# @Author  : yangyuexiong
# @File    : dom_builder.py
"""统一文档结构（Unified DOM）多格式解析器与窗口化五层结构构建入口。"""

from typing import Any

from app.core.enums import BBoxPrecision
from app.documents.decoders import decode_document
from app.documents.window_runner import (
    PageVisionResolver,
    VisionResolvedPage,
    WindowBudgetConfig,
    WindowCheckpointSink,
    WindowedPassRunner,
)
from app.pipelines.contracts import SourceRef, UnifiedDOM


async def build_unified_dom_windowed(
    source: SourceRef,
    *,
    doc_title: str | None = None,
    allow_partial_vision: bool = False,
    vision_texts: dict[int, str] | None = None,
    vision_precisions: dict[int, BBoxPrecision] | None = None,
    vision_resolver: PageVisionResolver | None = None,
    window_budget: WindowBudgetConfig | None = None,
    on_window_checkpoint: WindowCheckpointSink | None = None,
) -> tuple[UnifiedDOM, list[dict[str, Any]]]:
    """异步执行多格式解码与 32 页窗口化五层统一文档结构（Unified DOM）构建。

    通过 ``WindowedPassRunner`` 支持按页数/字节/像素预算动态收缩窗口、跨窗标题栈延续、
    跨页续表拼接、连续扫描页视觉回调以及每窗口检查点持久化。

    Args:
        source: 只读源文件引用。
        doc_title: 可选文档标题，缺省时从首个一级标题或文件名推导。
        allow_partial_vision: 为 ``True`` 时在无视觉结果的扫描页位置插入 ``NodeVisionSkip`` 占位并记录告警。
        vision_texts: 可选页码（1 基）到预置视觉 OCR 文本的映射。
        vision_precisions: 可选页码（1 基）到边界框定位精度的映射。
        vision_resolver: 可选异步单页视觉解析回调。
        window_budget: 可选窗口预算配置，缺省使用 32 页 / 8 MiB / 64M 像素默认上限。
        on_window_checkpoint: 可选异步窗口检查点回调。

    Returns:
        二元组 ``(unified_dom, window_checkpoints)``。
    """
    decoded = decode_document(source.filename, source.raw_bytes, mime_type=source.mime_type)
    runner = WindowedPassRunner(budget=window_budget)
    return await runner.run(
        decoded,
        source=source,
        doc_title=doc_title,
        allow_partial_vision=allow_partial_vision,
        vision_texts=vision_texts,
        vision_precisions=vision_precisions,
        vision_resolver=vision_resolver,
        on_window_checkpoint=on_window_checkpoint,
    )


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
    跨页续表拼接与视觉定位精度透传，保持对既有同步调用方的完全向后兼容。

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
    decoded = decode_document(source.filename, source.raw_bytes, mime_type=source.mime_type)
    runner = WindowedPassRunner(budget=window_budget)
    dom, _checkpoints = runner.run_sync(
        decoded,
        source=source,
        doc_title=doc_title,
        allow_partial_vision=allow_partial_vision,
        vision_texts=vision_texts,
        vision_precisions=vision_precisions,
    )
    return dom


__all__ = [
    "PageVisionResolver",
    "VisionResolvedPage",
    "WindowBudgetConfig",
    "WindowCheckpointSink",
    "build_unified_dom",
    "build_unified_dom_windowed",
]
