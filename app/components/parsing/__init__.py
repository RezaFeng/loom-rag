# -*- coding: utf-8 -*-
"""模块化文档解析算子包统一导出入口（15 个版本化入库算子）。"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from app.components.parsing.bundle import make_index_prepare_handler
from app.components.parsing.chunking import make_chunk_hybrid_handler
from app.components.parsing.context import IngestRuntimeDeps, TaxonomyPoolPort
from app.components.parsing.decoders import make_decode_handlers
from app.components.parsing.dom import make_dom_assemble_handler
from app.components.parsing.probe import make_probe_handler
from app.components.parsing.specs import PARSING_OPERATOR_SPECS
from app.components.parsing.structure import make_structure_repair_handler, make_table_normalize_handler
from app.components.parsing.tagging import make_tag_skeleton_handler
from app.components.parsing.vision_figure import make_vision_figure_handler
from app.components.parsing.vision_page import make_vision_page_handler
from app.core.enums import QoSPriority
from app.documents.tagging import ChatCompletionsGateway
from app.documents.window_runner import (
    CancelCheckCallback,
    PageVisionResolver,
    WindowBudgetConfig,
    WindowCheckpointLoader,
    WindowCheckpointSaver,
    WindowCheckpointSink,
)
from app.integrations.vision_spi import VisionProviderRegistry


def build_ingest_handlers(
    *,
    doc_title: str,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    doc_version: int,
    build_uid: str,
    vision_policy: str = "strict",
    caller_tags: list[str] | None = None,
    vision_resolver: PageVisionResolver | None = None,
    vision_registry: VisionProviderRegistry | None = None,
    window_budget: WindowBudgetConfig | None = None,
    on_window_checkpoint: WindowCheckpointSink | None = None,
    save_window_checkpoint: WindowCheckpointSaver | None = None,
    load_latest_window_checkpoint: WindowCheckpointLoader | None = None,
    is_cancelled: CancelCheckCallback | None = None,
    taxonomy_pool_port: TaxonomyPoolPort | None = None,
    tag_gateway: ChatCompletionsGateway | None = None,
    qos_priority: QoSPriority = QoSPriority.P1_FASTTRACK,
) -> dict[str, Callable[..., Any]]:
    """构造全部 15 个版本化入库解析算子的可执行处理函数映射表。"""
    deps = IngestRuntimeDeps(
        doc_title=doc_title,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=doc_uid,
        doc_version=doc_version,
        build_uid=build_uid,
        vision_policy=vision_policy,
        caller_tags=caller_tags,
        vision_resolver=vision_resolver,
        vision_registry=vision_registry,
        window_budget=window_budget,
        on_window_checkpoint=on_window_checkpoint,
        save_window_checkpoint=save_window_checkpoint,
        load_latest_window_checkpoint=load_latest_window_checkpoint,
        is_cancelled=is_cancelled,
        taxonomy_pool_port=taxonomy_pool_port,
        tag_gateway=tag_gateway,
        qos_priority=qos_priority,
    )
    handlers: dict[str, Callable[..., Any]] = make_decode_handlers(deps)
    handlers.update(
        {
            "page.probe@1.0.0": make_probe_handler(deps),
            "vision.page_parse@1.0.0": make_vision_page_handler(deps),
            "vision.figure_parse@1.0.0": make_vision_figure_handler(deps),
            "dom.assemble@1.0.0": make_dom_assemble_handler(deps),
            "table.normalize@1.0.0": make_table_normalize_handler(),
            "structure.repair@1.0.0": make_structure_repair_handler(),
            "chunk.hybrid@1.0.0": make_chunk_hybrid_handler(deps),
            "tag.skeleton@1.0.0": make_tag_skeleton_handler(deps),
            "index.prepare@1.0.0": make_index_prepare_handler(),
        },
    )
    return handlers


__all__ = [
    "PARSING_OPERATOR_SPECS",
    "IngestRuntimeDeps",
    "TaxonomyPoolPort",
    "build_ingest_handlers",
]
