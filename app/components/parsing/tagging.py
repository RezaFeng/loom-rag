# -*- coding: utf-8 -*-
"""声明式文档与一级章节骨架打标算子实现（tag.skeleton@1.0.0）。"""

from __future__ import annotations

import inspect
from collections.abc import Callable, Sequence
from dataclasses import replace
from typing import Any

from app.components.parsing.context import IngestRuntimeDeps
from app.core.custom_exception import CustomException
from app.documents.tagging import TaxonomyTagSpec, tag_document_with_llm_skeleton
from app.pipelines.contracts import ChunkRecord, DOMNode, UnifiedDOM


def _map_section_descendants(node_obj: DOMNode, root_sec_id: str, mapping: dict[str, str]) -> None:
    """将一级章节根节点及其全部子节点映射至章节 ID，便于为切片写入章节级分面标签。"""
    if node_obj.node_id:
        mapping[str(node_obj.node_id)] = root_sec_id
    for child in node_obj.children:
        _map_section_descendants(child, root_sec_id, mapping)


def make_tag_skeleton_handler(deps: IngestRuntimeDeps) -> Callable[..., Any]:
    """构造 ``tag.skeleton@1.0.0`` 声明式打标算子。"""

    async def _handle_tag_skeleton(
        node_input: Any,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> list[ChunkRecord]:
        if not (isinstance(node_input, (list, tuple)) and len(node_input) >= 2 and isinstance(node_input[0], UnifiedDOM) and isinstance(node_input[1], list)):
            raise CustomException(
                status_code=500,
                detail="tag.skeleton@1.0.0 缺少上游 UnifiedDOM 与切块集合输入",
                custom_code=50023,
            )
        dom: UnifiedDOM = node_input[0]
        chunks: list[ChunkRecord] = list(node_input[1])

        port = deps.taxonomy_pool_port or context.get("taxonomy_pool_port")
        raw_pool = context.get("taxonomy_pool")
        taxonomy_pool: Sequence[TaxonomyTagSpec] | None = None
        if port is not None and callable(port):
            loaded = port(context)
            taxonomy_pool = await loaded if inspect.isawaitable(loaded) else loaded
        elif isinstance(raw_pool, (list, tuple)):
            taxonomy_pool = raw_pool

        if taxonomy_pool is None:
            metrics = {
                "applied": False,
                "reason": "no_taxonomy_pool",
                "model_name": None,
                "document_tag_count": 0,
                "tagged_sections": 0,
            }
            dom.metrics["tagging"] = metrics
            context["_tagging_metrics"] = metrics
            return chunks

        enable_llm = bool(params.get("enable_llm", False)) or bool(context.get("llm_tagging_enabled", False))
        raw_model_name = str(params.get("model_name") or "").strip()
        if raw_model_name == "llm-tagging-default":
            raw_model_name = ""
        ctx_model_name = str(context.get("llm_tagging_model_name") or "").strip()
        if ctx_model_name == "llm-tagging-default":
            ctx_model_name = ""
        model_name = raw_model_name or ctx_model_name
        sample_chunks = max(1, int(params.get("sample_chunks", 3)))
        max_excerpt_chars = max(100, int(params.get("max_excerpt_chars", 1_200)))
        gateway = (deps.tag_gateway or context.get("tag_gateway")) if (enable_llm and model_name) else None

        headings = [node.title for node in dom.root_nodes if node.title]
        sample_excerpt = "\n".join(c.raw_text for c in chunks[:sample_chunks] if c.raw_text)[:max_excerpt_chars]
        tag_res = await tag_document_with_llm_skeleton(
            title=dom.doc_title or deps.doc_title,
            headings=headings,
            sample_excerpt=sample_excerpt,
            tenant_id=deps.tenant_id,
            kb_id=deps.kb_id,
            sections=dom.root_nodes,
            std_series_key=dom.std_series_key,
            taxonomy_pool=taxonomy_pool,
            model_gateway=gateway,
            priority=deps.qos_priority,
            model_name=model_name,
        )

        for dim, vals in tag_res.document_tags.items():
            existing = dom.tags.setdefault(dim, [])
            for val in vals:
                if val not in existing:
                    existing.append(val)

        caller_tags = list(deps.caller_tags or [])
        doc_facets = [f"{dim}:{val}" for dim, vals in tag_res.document_tags.items() for val in vals]
        section_tags_by_id = {sec.node_id: sec.tags for sec in tag_res.sections}
        node_to_section_id: dict[str, str] = {}
        for root_node in dom.root_nodes:
            if root_node.kind == "heading" and root_node.node_id in section_tags_by_id:
                _map_section_descendants(root_node, root_node.node_id, node_to_section_id)

        updated_chunks: list[ChunkRecord] = []
        for chunk in chunks:
            sec_id = node_to_section_id.get(chunk.node_id) or node_to_section_id.get(chunk.parent_node_id or "") or ""
            sec_tags = section_tags_by_id.get(sec_id) or {}
            sec_facets = [f"{dim}:{val}" for dim, vals in sec_tags.items() for val in vals]
            merged = list(dict.fromkeys([*caller_tags, *sec_facets])) if sec_facets else list(dict.fromkeys([*chunk.tag_facets, *doc_facets]))
            updated_chunks.append(replace(chunk, tag_facets=merged))

        metrics = {
            "applied": True,
            "llm_used": tag_res.source in {"llm_skeleton", "llm_skeleton_cache"},
            "source": tag_res.source,
            "cache_hit": tag_res.cache_hit,
            "degraded": tag_res.degraded,
            "fallback_reason": tag_res.fallback_reason,
            "model_name": tag_res.model_name,
            "prompt_tokens": tag_res.prompt_tokens,
            "document_tag_count": len(doc_facets),
            "tagged_sections": len(section_tags_by_id),
        }
        dom.metrics["tagging"] = metrics
        context["_tagging_metrics"] = metrics
        return updated_chunks

    return _handle_tag_skeleton


__all__ = ["make_tag_skeleton_handler"]
