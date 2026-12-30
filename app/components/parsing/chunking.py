# -*- coding: utf-8 -*-
"""树感知自适应混合切块算子实现（chunk.hybrid@1.0.0，暴露全部 8 个切块控制参数）。"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import Any

from app.components.parsing.context import IngestRuntimeDeps
from app.documents.chunker import chunk_unified_dom
from app.pipelines.contracts import ChunkRecord, UnifiedDOM


def make_chunk_hybrid_handler(deps: IngestRuntimeDeps) -> Callable[..., Any]:
    """构造 ``chunk.hybrid@1.0.0`` 算子处理函数。"""

    async def _handle_chunk_hybrid(
        node_input: UnifiedDOM,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> list[ChunkRecord]:
        del context
        target_tokens = int(params.get("target_tokens", 640))
        max_table_rows = int(params.get("max_table_rows_per_chunk", 12))
        raw_min_tokens = params.get("min_chunk_tokens")
        min_chunk_tokens = int(raw_min_tokens) if raw_min_tokens is not None else None
        raw_overlap_tokens = params.get("overlap_tokens")
        overlap_tokens = int(raw_overlap_tokens) if raw_overlap_tokens is not None else None
        max_heading_tokens = int(params.get("max_heading_tokens", 64))
        profile = str(params.get("profile", "auto"))
        always_emit_headings = bool(params.get("always_emit_headings", False))
        table_str_augment = bool(params.get("table_str_augment", False))

        return await asyncio.to_thread(
            chunk_unified_dom,
            node_input,
            tenant_id=deps.tenant_id,
            kb_id=deps.kb_id,
            doc_uid=deps.doc_uid,
            doc_version=deps.doc_version,
            build_uid=deps.build_uid,
            target_tokens=target_tokens,
            max_table_rows_per_chunk=max_table_rows,
            min_chunk_tokens=min_chunk_tokens,
            overlap_tokens=overlap_tokens,
            max_heading_tokens=max_heading_tokens,
            profile=profile,
            always_emit_headings=always_emit_headings,
            table_str_augment=table_str_augment,
        )

    return _handle_chunk_hybrid


__all__ = ["make_chunk_hybrid_handler"]
