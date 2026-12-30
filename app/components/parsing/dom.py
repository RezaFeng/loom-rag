# -*- coding: utf-8 -*-
"""统一五层 DOM 窗口化归并算子实现（dom.assemble@1.0.0）。"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from app.components.parsing.context import IngestRuntimeDeps, coerce_document_dom, invoke_heartbeat_callback
from app.components.parsing.vision_common import format_vision_tables_markdown
from app.core.custom_exception import CustomException
from app.core.enums import BBoxPrecision, TagDimension
from app.documents.window_runner import (
    VisionResolvedPage,
    WindowBudgetConfig,
    WindowCheckpointSink,
    WindowedPassRunner,
    check_run_cancelled,
)
from app.pipelines.contracts import UnifiedDOM


def merge_caller_tags(dom: UnifiedDOM, caller_tags: list[str] | None) -> None:
    """将调用方透传的动态维度标签合入 UnifiedDOM 标签字典。"""
    if not caller_tags:
        return
    for raw_tag in caller_tags:
        cleaned = raw_tag.strip()
        if not cleaned:
            continue
        if ":" in cleaned:
            raw_dim, raw_val = cleaned.split(":", 1)
            dimension = raw_dim.strip() or TagDimension.ORG_DOMAIN.value
            value = raw_val.strip()
        else:
            dimension = TagDimension.ORG_DOMAIN.value
            value = cleaned
        if not value:
            continue
        bucket = dom.tags.setdefault(dimension, [])
        if value not in bucket:
            bucket.append(value)


def make_dom_assemble_handler(deps: IngestRuntimeDeps) -> Callable[..., Any]:
    """构造 ``dom.assemble@1.0.0`` 算子处理函数。"""

    async def _handle_dom_assemble(
        node_input: Any,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> UnifiedDOM:
        effective_is_cancelled = deps.is_cancelled if deps.is_cancelled is not None else context.get("is_cancelled")
        effective_saver = deps.save_window_checkpoint if deps.save_window_checkpoint is not None else context.get("save_window_checkpoint")
        effective_loader = (
            deps.load_latest_window_checkpoint if deps.load_latest_window_checkpoint is not None else context.get("load_latest_window_checkpoint")
        )
        await check_run_cancelled(effective_is_cancelled, stage="dom.assemble.start")

        raw_dom = coerce_document_dom(node_input)
        source = raw_dom.source
        if source is None:
            raise CustomException(
                status_code=500,
                detail="dom.assemble@1.0.0 缺少合法的 SourceRef 来源",
                custom_code=50023,
            )

        effective_budget = (
            deps.window_budget
            if deps.window_budget is not None
            else WindowBudgetConfig(
                max_window_pages=int(params.get("window_pages", 32)),
                max_window_bytes=int(params.get("max_window_bytes", 8_388_608)),
                max_window_pixels=int(params.get("max_window_pixels", 64_000_000)),
            )
        )
        effective_policy = str(context.get("vision_policy") or deps.vision_policy or "strict")
        allow_partial = (
            bool(params.get("allow_partial_vision", False)) or effective_policy == "allow_partial" or any(page.vision_skipped for page in raw_dom.pages)
        )
        runner = WindowedPassRunner(budget=effective_budget)
        raw_checkpoint_cb = deps.on_window_checkpoint or context.get("on_window_checkpoint") or context.get("on_heartbeat")
        effective_checkpoint_sink: WindowCheckpointSink | None = None
        if raw_checkpoint_cb is not None and callable(raw_checkpoint_cb):

            async def _effective_checkpoint_sink(checkpoint: dict[str, Any]) -> None:
                await invoke_heartbeat_callback(raw_checkpoint_cb, checkpoint)

            effective_checkpoint_sink = _effective_checkpoint_sink

        if raw_dom.vision_resolved:
            vision_texts: dict[int, str] = {}
            vision_precisions: dict[int, BBoxPrecision] = {}
            vision_providers: dict[int, str] = {}
            vision_resolved_pages: dict[int, VisionResolvedPage] = {}
            for page in raw_dom.pages:
                if page.vision_nodes:
                    vision_resolved_pages[page.page_no] = VisionResolvedPage(
                        page_no=page.page_no,
                        text=page.vision_text or "",
                        tables=list(page.vision_tables),
                        nodes=list(page.vision_nodes),
                        bbox_precision=page.vision_precision or BBoxPrecision.EXACT_ELEMENT,
                        degraded=page.vision_degraded,
                        provider_kind=page.vision_provider or "",
                        cached=page.vision_cached,
                        confidence=page.vision_confidence,
                    )
                    continue
                parts: list[str] = []
                if page.vision_text and page.vision_text.strip():
                    parts.append(page.vision_text.strip())
                if page.vision_tables:
                    rendered_tables = format_vision_tables_markdown(page.vision_tables)
                    if rendered_tables:
                        parts.append(rendered_tables)
                if parts:
                    vision_texts[page.page_no] = "\n\n".join(parts)
                    vision_precisions[page.page_no] = page.vision_precision or BBoxPrecision.PAGE_ANCHOR
                    if page.vision_provider:
                        vision_providers[page.page_no] = page.vision_provider

            dom, _checkpoints = await runner.run(
                raw_dom,
                source=source,
                doc_title=deps.doc_title,
                allow_partial_vision=allow_partial,
                vision_texts=vision_texts,
                vision_precisions=vision_precisions,
                vision_providers=vision_providers,
                vision_resolved_pages=vision_resolved_pages or None,
                vision_resolver=None,
                on_window_checkpoint=effective_checkpoint_sink,
                save_window_checkpoint=effective_saver,
                load_latest_window_checkpoint=effective_loader,
                is_cancelled=effective_is_cancelled,
            )
        else:
            dom, _checkpoints = await runner.run(
                raw_dom,
                source=source,
                doc_title=deps.doc_title,
                allow_partial_vision=allow_partial,
                vision_resolver=deps.vision_resolver,
                on_window_checkpoint=effective_checkpoint_sink,
                save_window_checkpoint=effective_saver,
                load_latest_window_checkpoint=effective_loader,
                is_cancelled=effective_is_cancelled,
            )

        if not bool(params.get("extract_relations", True)):
            dom.relations = []
        if not bool(params.get("extract_rule_tags", True)):
            dom.tags = {}

        merge_caller_tags(dom, deps.caller_tags)
        if raw_dom.outline and not dom.outline:
            dom.outline = list(raw_dom.outline)
        if dom.assets:
            context["_stream_assets"] = dict(dom.assets)

        for key in ("probe", "vision", "vision_page", "vision_figure", "decoder", "signatures"):
            if key in raw_dom.metrics and key not in dom.metrics:
                dom.metrics[key] = raw_dom.metrics[key]

        if isinstance(dom.metrics.get("vision"), dict) and "_vision_metrics" not in context:
            context["_vision_metrics"] = dict(dom.metrics["vision"])
        if isinstance(dom.metrics.get("decoder"), dict):
            context["_decoder_provenance"] = dict(dom.metrics["decoder"])
        if dom.signature_metadata:
            context["_signature_metadata"] = list(dom.signature_metadata)
        elif isinstance(dom.metrics.get("signatures"), list):
            context["_signature_metadata"] = list(dom.metrics["signatures"])
        return dom

    return _handle_dom_assemble


__all__ = [
    "make_dom_assemble_handler",
    "merge_caller_tags",
]
