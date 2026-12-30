# -*- coding: utf-8 -*-
"""索引构建包封装算子实现（index.prepare@1.0.0）。"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Sequence
from typing import Any

from app.core.custom_exception import CustomException
from app.pipelines.contracts import ChunkRecord, IndexBundle, UnifiedDOM


def compute_bundle_sha256(dom: UnifiedDOM, chunks: Sequence[ChunkRecord]) -> str:
    """基于规范化 DOM 元数据与有序切块摘要计算确定性索引包 SHA-256。"""
    payload = {
        "doc_title": dom.doc_title,
        "std_series_key": dom.std_series_key,
        "std_year": dom.std_year,
        "total_tokens": int(dom.total_tokens),
        "chunks": [
            {
                "chunk_uid": chunk.chunk_uid,
                "chunk_index": chunk.chunk_index,
                "node_id": chunk.node_id,
                "text_sha256": hashlib.sha256(chunk.chunk_text.encode("utf-8")).hexdigest(),
            }
            for chunk in chunks
        ],
    }
    canonical = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def make_index_prepare_handler() -> Callable[..., Any]:
    """构造 ``index.prepare@1.0.0`` 索引包打包算子。"""

    def _handle_index_prepare(
        node_input: Any,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> IndexBundle:
        del params
        if not (isinstance(node_input, (list, tuple)) and len(node_input) >= 2 and isinstance(node_input[0], UnifiedDOM) and isinstance(node_input[1], list)):
            raise CustomException(
                status_code=500,
                detail="index.prepare@1.0.0 缺少上游 UnifiedDOM 或切块集合输入",
                custom_code=50023,
            )

        dom: UnifiedDOM = node_input[0]
        chunks: list[ChunkRecord] = list(node_input[1])
        bundle_sha256 = compute_bundle_sha256(dom, chunks)

        operator_metrics: dict[str, Any] = {}
        for metric_key, ctx_key in (
            ("probe", "_probe_metrics"),
            ("vision", "_vision_metrics"),
            ("vision_page", None),
            ("vision_figure", "_vision_figure_metrics"),
            ("table_normalize", "_table_normalize_metrics"),
            ("repair", "_repair_metrics"),
            ("tagging", "_tagging_metrics"),
            ("ontology", "_ontology_metrics"),
        ):
            dom_val = dom.metrics.get(metric_key)
            if isinstance(dom_val, dict):
                operator_metrics[metric_key] = dict(dom_val)
            elif ctx_key is not None and isinstance(context.get(ctx_key), dict):
                operator_metrics[metric_key] = dict(context[ctx_key])

        return IndexBundle(
            dom=dom,
            chunks=chunks,
            chunk_count=len(chunks),
            total_tokens=int(dom.total_tokens),
            bundle_sha256=bundle_sha256,
            schema_version="index_bundle/v1",
            write_prepared=False,
            operator_metrics=operator_metrics,
        )

    return _handle_index_prepare


__all__ = [
    "compute_bundle_sha256",
    "make_index_prepare_handler",
]
