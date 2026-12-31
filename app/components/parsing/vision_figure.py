# -*- coding: utf-8 -*-
"""元素级多模态图表/公式解析算子（vision.figure_parse@1.0.0）。"""

from __future__ import annotations

import asyncio
import contextlib
import io
import re
from collections.abc import Callable
from typing import Any

from PIL import Image

from app.components.parsing.context import IngestRuntimeDeps
from app.components.parsing.vision_common import table_grid_from_rows
from app.core.custom_exception import CustomException, QoSDeferred, QoSWeightError
from app.core.enums import ContentLayer
from app.documents.figure_triage import (
    FigureCandidate,
    FigureTier,
    build_figure_prompt,
    extract_emf_embedded_png,
    extract_vector_metafile_text,
    is_attachment_filename_text,
    is_wmf_or_emf_asset,
    plan_document_figure_budget,
    prepare_vlm_image_bytes,
    render_metafile_to_png,
)
from app.documents.window_runner import check_run_cancelled
from app.integrations.vision_spi import VisionProviderRegistry
from app.pipelines.contracts import DOMNode, UnifiedDOM

_CAPTION_PREFIX_RE = re.compile(r"^(?:图|表|附图|示意图|Figure|Fig\.?)\s*[\dA-Za-z一二三四五六七八九十.-]+", re.IGNORECASE)


def _flatten_body_nodes_by_page(nodes: list[DOMNode]) -> dict[int, list[DOMNode]]:
    """按 DFS 阅读顺序将扁平或树形 DOM 的正文节点按页聚合，便于检索图注与上下文。"""
    by_page: dict[int, list[DOMNode]] = {}

    def _walk(items: list[DOMNode]) -> None:
        for node in items:
            if node.layer == ContentLayer.BODY:
                by_page.setdefault(node.page_no, []).append(node)
            if node.children:
                _walk(node.children)

    _walk(nodes)
    return by_page


def _prune_nodes_by_id(nodes: list[DOMNode], removed_ids: set[int]) -> list[DOMNode]:
    """递归过滤扁平或树形 DOM 中命中被删集合的装饰性微图节点。"""
    kept: list[DOMNode] = []
    for node in nodes:
        if id(node) in removed_ids:
            continue
        if node.children:
            node.children = _prune_nodes_by_id(node.children, removed_ids)
        kept.append(node)
    return kept


def _iter_all_nodes(nodes: list[DOMNode]) -> list[DOMNode]:
    """深度优先枚举 DOM 全部节点（兼容扁平与树形结构）。"""
    out: list[DOMNode] = []

    def _walk(items: list[DOMNode]) -> None:
        for node in items:
            out.append(node)
            if node.children:
                _walk(node.children)

    _walk(nodes)
    return out


async def run_vision_figure_parse(
    dom: UnifiedDOM,
    params: dict[str, Any],
    context: dict[str, Any],
    deps: IngestRuntimeDeps,
) -> dict[str, Any]:
    """执行元素级内嵌图表/公式分诊与视觉增强，兼容扁平 ``document_ir/v1`` 与树形 ``dom_ref/v1``。"""
    effective_is_cancelled = deps.is_cancelled if deps.is_cancelled is not None else context.get("is_cancelled")
    await check_run_cancelled(effective_is_cancelled, stage="vision.figure_parse.start")

    skip_decorative = bool(params.get("skip_decorative", True))
    enable_zero_cost_xml = bool(params.get("enable_zero_cost_xml", True))
    model_ver = str(context.get("vision_model_ver") or context.get("model_ver") or "")

    element_candidates: list[FigureCandidate] = []
    figure_caption_by_node: dict[int, str] = {}
    active_heading = deps.doc_title or dom.doc_title
    body_nodes_by_page = _flatten_body_nodes_by_page(dom.root_nodes)

    vector_asset_ids: set[str] = set()
    wmf_emf_rasterized_ids: set[str] = set()
    wmf_emf_failed_ids: set[str] = set()
    processed_vector_assets: set[str] = set()
    wmf_converted_count = 0
    wmf_failed_count = 0
    wmf_vision_resolved_count = 0
    wmf_vision_unresolved_count = 0

    page_nos = [page.page_no for page in dom.pages] if dom.pages else sorted(body_nodes_by_page.keys())
    for page_no in page_nos:
        page_nodes = body_nodes_by_page.get(page_no, [])
        for node_idx, node in enumerate(page_nodes):
            if node.kind == "heading":
                heading_text = (node.title or node.text).strip()
                if heading_text:
                    active_heading = heading_text
                continue
            if node.kind != "figure":
                continue
            asset_id = str(node.meta.get("asset_id") or "").strip()
            if not asset_id:
                continue
            asset = dom.assets.get(asset_id)
            if asset is None:
                continue
            prev_text = ""
            for back_i in range(node_idx - 1, max(-1, node_idx - 3), -1):
                prev_node = page_nodes[back_i]
                if prev_node.kind in ("paragraph", "caption") and prev_node.text.strip():
                    prev_text = prev_node.text.strip()[:240]
                    break
            next_caption = str(node.meta.get("caption") or node.title or "").strip()
            if not next_caption and node_idx + 1 < len(page_nodes):
                nxt = page_nodes[node_idx + 1]
                if nxt.kind in ("caption", "paragraph"):
                    nxt_txt = nxt.text.strip()
                    if _CAPTION_PREFIX_RE.match(nxt_txt):
                        next_caption = nxt_txt[:160]
            if next_caption:
                figure_caption_by_node[id(node)] = next_caption

            is_wmf_emf = is_wmf_or_emf_asset(asset.image_bytes, asset.mime_type, asset.filename)
            if asset.is_vector_metafile or is_wmf_emf:
                vector_asset_ids.add(asset_id)

            if is_wmf_emf and asset_id not in processed_vector_assets:
                processed_vector_assets.add(asset_id)
                vec_text = extract_vector_metafile_text(asset.image_bytes, asset.mime_type)
                # 保留零成本 OLE 附件图标文件名直提，不对其做光栅化
                if not is_attachment_filename_text(vec_text):
                    rendered_png: bytes = b""
                    try:
                        rendered_png = await asyncio.to_thread(render_metafile_to_png, asset.image_bytes)
                    except CustomException as exc:
                        if exc.status_code == 413 or exc.custom_code == 41302:
                            raise
                        rendered_png = extract_emf_embedded_png(asset.image_bytes)
                    except Exception:  # noqa: BLE001
                        rendered_png = extract_emf_embedded_png(asset.image_bytes)

                    if rendered_png:
                        png_w, png_h = 0, 0
                        with contextlib.suppress(Exception), Image.open(io.BytesIO(rendered_png)) as png_img:
                            png_w, png_h = png_img.size
                        asset.image_bytes = rendered_png
                        asset.mime_type = "image/png"
                        asset.width = png_w
                        asset.height = png_h
                        asset.is_vector_metafile = False
                        if asset.filename.lower().endswith((".wmf", ".emf")):
                            asset.filename = f"{asset.filename[:-4]}.png"
                        elif not asset.filename:
                            asset.filename = f"{asset.asset_id}.png"
                        wmf_emf_rasterized_ids.add(asset_id)
                        wmf_converted_count += 1
                    else:
                        wmf_emf_failed_ids.add(asset_id)
                        wmf_failed_count += 1

            if asset_id in wmf_emf_rasterized_ids:
                asset_ref = f"assets/{asset.filename}" if asset.filename else node.asset_ref
                if asset_ref:
                    node.asset_ref = asset_ref
                    node.meta["asset_path"] = asset_ref
                node.meta["is_vector_metafile"] = False
                node.meta["mime_type"] = "image/png"
                node.meta["content_type"] = "image/png"
                node.meta["rasterized_from_metafile"] = True

            cand_bytes = asset.image_bytes
            cand_mime = asset.mime_type
            element_candidates.append(
                FigureCandidate(
                    asset_id=asset.asset_id,
                    sha256=asset.sha256,
                    mime_type=cand_mime,
                    image_bytes=cand_bytes,
                    page_no=page_no,
                    caption=next_caption,
                    surrounding_text=prev_text,
                    heading_path=active_heading,
                    in_furniture_layer=asset.in_furniture_layer,
                    occurrence_count=asset.occurrence_count,
                    native_chart_rows=asset.native_chart_rows if enable_zero_cost_xml else None,
                    math_latex=asset.math_latex if enable_zero_cost_xml else "",
                ),
            )

    element_candidates_total = len(element_candidates)
    element_resolved_total = 0
    element_cache_hits = 0
    element_provider_calls = 0
    element_filtered_decorative = 0
    element_zero_cost_xml = 0
    element_degraded_placeholders = 0
    element_tier_breakdown: dict[str, int] = {}
    truly_resolved_vector_asset_ids: set[str] = set()

    if element_candidates:
        max_vis_elems = int(context.get("max_vision_elements", params.get("max_vision_elements", 48)))
        max_vlm_elems = int(context.get("max_vlm_elements", params.get("max_vlm_elements", 24)))
        is_bulk_mode = bool(context.get("is_bulk", False))
        decisions_by_asset, triage_stats = await asyncio.to_thread(
            plan_document_figure_budget,
            element_candidates,
            max_vision_elements=max_vis_elems,
            max_vlm_elements=max_vlm_elems,
            is_bulk=is_bulk_mode,
        )
        element_filtered_decorative = int(triage_stats.get("skipped_decorative_total", 0)) if skip_decorative else 0
        element_zero_cost_xml = int(triage_stats.get("zero_cost_xml_total", 0))
        element_tier_breakdown = dict(triage_stats.get("tier_counts") or {})

        ctx_registry = context.get("vision_registry")
        elem_registry: VisionProviderRegistry | None = (
            deps.vision_registry if deps.vision_registry is not None else (ctx_registry if isinstance(ctx_registry, VisionProviderRegistry) else None)
        )
        has_elem_vision = elem_registry is not None and elem_registry.is_available()

        resolved_text_by_asset: dict[str, str] = {}
        resolved_rows_by_asset: dict[str, list[list[str]] | None] = {}
        unique_tasks: list[tuple[str, FigureCandidate, Any]] = []
        seen_asset_ids: set[str] = set()

        for cand in element_candidates:
            if cand.asset_id in seen_asset_ids:
                continue
            seen_asset_ids.add(cand.asset_id)
            if cand.asset_id in wmf_emf_failed_ids:
                placeholder_label = cand.caption or f"内嵌图示 {cand.asset_id}"
                resolved_text_by_asset[cand.asset_id] = f"[附图占位: {placeholder_label}（矢量图元光栅化失败）]"
                element_degraded_placeholders += 1
                continue
            decision = decisions_by_asset.get(cand.asset_id)
            if decision is None:
                continue
            if decision.tier == FigureTier.SKIP_DECORATIVE:
                if skip_decorative:
                    if cand.asset_id in vector_asset_ids:
                        truly_resolved_vector_asset_ids.add(cand.asset_id)
                    continue
                placeholder_label = cand.caption or f"内嵌图示 {cand.asset_id}"
                resolved_text_by_asset[cand.asset_id] = f"[附图: {placeholder_label}]"
                element_degraded_placeholders += 1
                if cand.asset_id in wmf_emf_rasterized_ids:
                    wmf_vision_unresolved_count += 1
                continue
            if decision.tier == FigureTier.ZERO_COST_XML:
                if cand.native_chart_rows:
                    md_rows = "\n".join(" | ".join(r) for r in cand.native_chart_rows)
                    prefix = f"图表《{cand.caption}》\n" if cand.caption else ""
                    resolved_text_by_asset[cand.asset_id] = f"{prefix}{md_rows}"
                    resolved_rows_by_asset[cand.asset_id] = cand.native_chart_rows
                elif cand.math_latex:
                    resolved_text_by_asset[cand.asset_id] = f"公式: {cand.math_latex}"
                else:
                    vec_text = extract_vector_metafile_text(cand.image_bytes, cand.mime_type)
                    if vec_text:
                        if is_attachment_filename_text(vec_text):
                            resolved_text_by_asset[cand.asset_id] = f"[内嵌附件: {vec_text}]"
                        elif "\n" in vec_text:
                            resolved_text_by_asset[cand.asset_id] = f"[矢量图文字]\n{vec_text}"
                        else:
                            resolved_text_by_asset[cand.asset_id] = f"[矢量图文字] {vec_text}"
                if resolved_text_by_asset.get(cand.asset_id, "").strip():
                    element_resolved_total += 1
                    if cand.asset_id in vector_asset_ids:
                        truly_resolved_vector_asset_ids.add(cand.asset_id)
                else:
                    placeholder_label = cand.caption or f"内嵌图示 {cand.asset_id}"
                    resolved_text_by_asset[cand.asset_id] = f"[附图: {placeholder_label}]"
                    element_degraded_placeholders += 1
                continue
            if decision.preferred_provider in (None, "none"):
                placeholder_label = cand.caption or f"内嵌图示 {cand.asset_id}"
                resolved_text_by_asset[cand.asset_id] = f"[附图: {placeholder_label}]"
                element_degraded_placeholders += 1
                if cand.asset_id in wmf_emf_rasterized_ids:
                    wmf_vision_unresolved_count += 1
                continue
            unique_tasks.append((cand.asset_id, cand, decision))

        if unique_tasks and has_elem_vision and elem_registry is not None:

            async def _resolve_one_element(
                asset_id: str,
                cand: FigureCandidate,
                decision: Any,
            ) -> None:
                nonlocal element_resolved_total, element_cache_hits, element_provider_calls, element_degraded_placeholders
                nonlocal wmf_vision_resolved_count, wmf_vision_unresolved_count
                await check_run_cancelled(effective_is_cancelled, stage="vision.figure_parse.element")
                img_bytes = cand.image_bytes
                img_mime = cand.mime_type
                if decision.tier in (FigureTier.VLM_DIAGRAM, FigureTier.PHOTO_CAPTION):
                    img_bytes, img_mime = await asyncio.to_thread(prepare_vlm_image_bytes, img_bytes)
                prompt = build_figure_prompt(
                    decision.tier,
                    caption=cand.caption,
                    heading_path=cand.heading_path,
                    surrounding_text=cand.surrounding_text,
                )
                try:
                    res = await elem_registry.parse_element_with_fallback(
                        img_bytes,
                        page_no=cand.page_no,
                        mime_type=img_mime,
                        tenant_id=deps.tenant_id,
                        kb_id=deps.kb_id,
                        tier=decision.tier.value,
                        preferred_provider=decision.preferred_provider,
                        prompt=prompt,
                        max_tokens=decision.max_tokens,
                        model_ver=model_ver,
                        batch_backpressure=True,
                    )
                    element_provider_calls += 1
                    if res.cached:
                        element_cache_hits += 1
                    rendered = res.to_markdown().strip()
                    if rendered:
                        cap_prefix = f"【图注】{cand.caption}\n" if cand.caption and cand.caption not in rendered else ""
                        resolved_text_by_asset[asset_id] = f"{cap_prefix}{rendered}"
                        element_resolved_total += 1
                        if asset_id in wmf_emf_rasterized_ids:
                            truly_resolved_vector_asset_ids.add(asset_id)
                            wmf_vision_resolved_count += 1
                    else:
                        placeholder_label = cand.caption or f"内嵌图示 {asset_id}"
                        resolved_text_by_asset[asset_id] = f"[附图占位: {placeholder_label}（视觉返回为空）]"
                        element_degraded_placeholders += 1
                        if asset_id in wmf_emf_rasterized_ids:
                            wmf_vision_unresolved_count += 1
                except (QoSDeferred, QoSWeightError):
                    raise
                except Exception:  # noqa: BLE001
                    placeholder_label = cand.caption or f"内嵌图示 {asset_id}"
                    resolved_text_by_asset[asset_id] = f"[附图占位: {placeholder_label}（视觉解析降级）]"
                    element_degraded_placeholders += 1
                    if asset_id in wmf_emf_rasterized_ids:
                        wmf_vision_unresolved_count += 1

            await asyncio.gather(*(_resolve_one_element(aid, c, d) for aid, c, d in unique_tasks))
        elif unique_tasks:
            for aid, cand, _decision in unique_tasks:
                placeholder_label = cand.caption or f"内嵌图示 {aid}"
                resolved_text_by_asset[aid] = f"[附图占位: {placeholder_label}（未配置视觉模型）]"
                element_degraded_placeholders += 1
                if aid in wmf_emf_rasterized_ids:
                    wmf_vision_unresolved_count += 1

        removed_figure_ids: set[int] = set()
        for node in _iter_all_nodes(dom.root_nodes):
            if node.kind != "figure" or node.layer != ContentLayer.BODY:
                continue
            asset_id = str(node.meta.get("asset_id") or "").strip()
            if not asset_id or asset_id not in dom.assets:
                continue
            decision = decisions_by_asset.get(asset_id)
            if skip_decorative and asset_id not in wmf_emf_failed_ids and decision is not None and decision.tier == FigureTier.SKIP_DECORATIVE:
                removed_figure_ids.add(id(node))
                continue
            node.text = resolved_text_by_asset.get(asset_id, node.text)
            resolved_rows = resolved_rows_by_asset.get(asset_id)
            if resolved_rows:
                grid = table_grid_from_rows(resolved_rows, page_no=node.page_no, title=node.title)
                if grid is not None:
                    node.table_grid = grid
            caption = figure_caption_by_node.get(id(node), "")
            if caption:
                if not node.title:
                    node.title = caption
                if "caption" not in node.meta:
                    node.meta["caption"] = caption
        if removed_figure_ids:
            dom.root_nodes = _prune_nodes_by_id(dom.root_nodes, removed_figure_ids)

        if dom.warnings:
            remaining_warnings: list[dict[str, Any]] = []
            has_unresolved_vector_warning = False
            for warning in dom.warnings:
                if warning.get("code") == "OFFICE_VECTOR_METAFILE":
                    warn_asset_id = str(warning.get("asset_id") or "").strip()
                    if warn_asset_id:
                        if warn_asset_id in truly_resolved_vector_asset_ids:
                            continue
                        has_unresolved_vector_warning = True
                        remaining_warnings.append(warning)
                    else:
                        remaining_warnings.append(warning)
                else:
                    remaining_warnings.append(warning)
            any_unresolved_vector = has_unresolved_vector_warning or bool(vector_asset_ids - truly_resolved_vector_asset_ids)
            if not any_unresolved_vector:
                remaining_warnings = [
                    w for w in remaining_warnings if not (w.get("code") == "OFFICE_VECTOR_METAFILE" and not str(w.get("asset_id") or "").strip())
                ]
                degraded_reasons = getattr(dom, "degraded_reasons", None)
                if isinstance(degraded_reasons, list):
                    degraded_reasons[:] = [r for r in degraded_reasons if r != "OFFICE_VECTOR_METAFILE"]
            dom.warnings = remaining_warnings

        if element_degraded_placeholders > 0 and not has_elem_vision:
            dom.warnings.append(
                {
                    "code": "FIGURE_VISION_PLACEHOLDER",
                    "degraded_figures": element_degraded_placeholders,
                    "message": f"文档包含 {element_degraded_placeholders} 张待识别内嵌图表，当前未配置视觉模型，已原位保留题注与资产占位",
                },
            )

    await check_run_cancelled(effective_is_cancelled, stage="vision.figure_parse.end")
    figure_metrics: dict[str, Any] = {
        "element_candidates_total": element_candidates_total,
        "element_resolved_total": element_resolved_total,
        "element_cache_hits": element_cache_hits,
        "element_provider_calls": element_provider_calls,
        "element_filtered_decorative": element_filtered_decorative,
        "element_zero_cost_xml": element_zero_cost_xml,
        "element_degraded_placeholders": element_degraded_placeholders,
        "element_tier_breakdown": element_tier_breakdown,
        "wmf_converted_count": wmf_converted_count,
        "wmf_failed_count": wmf_failed_count,
        "wmf_vision_resolved_count": wmf_vision_resolved_count,
        "wmf_vision_unresolved_count": wmf_vision_unresolved_count,
    }
    dom.metrics["vision_figure"] = dict(figure_metrics)
    return figure_metrics


def make_vision_figure_handler(deps: IngestRuntimeDeps) -> Callable[..., Any]:
    """构造 ``vision.figure_parse@1.0.0`` 独立元素级多模态图表算子。"""

    async def _handle_vision_figure_parse(
        node_input: UnifiedDOM,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> UnifiedDOM:
        if not isinstance(node_input, UnifiedDOM):
            raise CustomException(
                status_code=500,
                detail="vision.figure_parse@1.0.0 缺少合法的 UnifiedDOM 输入",
                custom_code=50023,
            )
        fig_metrics = await run_vision_figure_parse(node_input, params, context, deps)
        context["_vision_figure_metrics"] = dict(fig_metrics)
        return node_input

    return _handle_vision_figure_parse


__all__ = [
    "make_vision_figure_handler",
    "run_vision_figure_parse",
]
