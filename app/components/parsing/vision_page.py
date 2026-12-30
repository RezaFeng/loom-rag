# -*- coding: utf-8 -*-
"""页级视觉解析算子实现（vision.page_parse@1.0.0）：扫描页/乱码页分窗批处理与并发回退。"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from typing import Any, cast

from app.components.parsing.context import IngestRuntimeDeps, coerce_document_dom, invoke_heartbeat_callback
from app.components.parsing.probe import probe_document_dom
from app.components.parsing.vision_common import (
    build_page_vision_payload,
    build_vision_resolver_kwargs,
    crop_vision_page_figures,
    rasterize_pdf_page_png,
    vision_page_result_to_resolved,
)
from app.core.custom_exception import CustomException, QoSDeferred, QoSWeightError
from app.documents.decoders import DocumentFormat, slice_sub_pdf
from app.documents.window_runner import (
    RunCancelledError,
    VisionResolvedPage,
    WindowBudgetConfig,
    check_run_cancelled,
    coalesce_page_ranges,
    plan_page_windows,
)
from app.integrations.vision_spi import (
    MinerUProvider,
    PaddleOCRProvider,
    VisionProviderError,
    VisionProviderRegistry,
    compute_image_sha256,
)
from app.pipelines.contracts import DOMNode, UnifiedDOM


async def run_vision_page_parse(
    dom: UnifiedDOM,
    params: dict[str, Any],
    context: dict[str, Any],
    deps: IngestRuntimeDeps,
    *,
    stage_prefix: str = "vision.page_parse",
) -> dict[str, Any]:
    """对 ``dom`` 中需要视觉识别的扫描页与乱码页执行分窗批处理与并发回退，返回页级视觉指标。"""
    effective_is_cancelled = deps.is_cancelled if deps.is_cancelled is not None else context.get("is_cancelled")
    await check_run_cancelled(effective_is_cancelled, stage=f"{stage_prefix}.start")
    if not dom.probed:
        probe_document_dom(dom)

    effective_budget = (
        deps.window_budget
        if deps.window_budget is not None
        else WindowBudgetConfig(
            max_window_pages=int(params.get("window_pages", 32)),
            max_window_bytes=int(params.get("max_window_bytes", 8_388_608)),
            max_window_pixels=int(params.get("max_window_pixels", 64_000_000)),
        )
    )
    nodes_by_page: dict[int, list[DOMNode]] = {}
    for raw_node in dom.root_nodes:
        nodes_by_page.setdefault(raw_node.page_no, []).append(raw_node)
    plans = plan_page_windows(dom.pages, effective_budget, nodes_by_page=nodes_by_page)
    dom.window_plans = [
        {
            "window_index": plan.window_index,
            "page_start": plan.page_start,
            "page_end": plan.page_end,
            "page_nos": list(plan.page_nos),
            "est_bytes": plan.est_bytes,
            "est_pixels": plan.est_pixels,
            "shrink_reason": plan.shrink_reason,
        }
        for plan in plans
    ]

    resumed_page_end = 0
    effective_loader = deps.load_latest_window_checkpoint if deps.load_latest_window_checkpoint is not None else context.get("load_latest_window_checkpoint")
    if effective_loader is not None and callable(effective_loader):
        loaded_cp = await effective_loader()
        if isinstance(loaded_cp, dict):
            parsed_page_end = int(loaded_cp.get("page_end", 0) or 0)
            if parsed_page_end > 0:
                resumed_page_end = parsed_page_end

    vision_needed_pages = [page for page in dom.pages if page.is_scan_page or (page.probe is not None and page.probe.needs_vision)]
    vision_needed_set = {page.page_no for page in vision_needed_pages}
    pages_by_no = {page.page_no: page for page in dom.pages}

    effective_policy = str(context.get("vision_policy") or deps.vision_policy or "strict")
    mixed_missing = str(params.get("mixed_missing", "strict"))
    prefer_layout = bool(params.get("prefer_layout", False))
    model_ver = str(context.get("vision_model_ver") or context.get("model_ver") or "")
    allow_partial = effective_policy == "allow_partial" or mixed_missing in ("mark", "allow_partial")
    heartbeat_cb = context.get("on_heartbeat") or context.get("on_window_checkpoint") or deps.on_window_checkpoint

    active_resolver: Callable[..., Awaitable[VisionResolvedPage | None]] | None = None
    effective_registry: VisionProviderRegistry | None = None
    if deps.vision_resolver is not None:
        active_resolver = cast(Callable[..., Awaitable[VisionResolvedPage | None]], deps.vision_resolver)
    else:
        ctx_registry = context.get("vision_registry")
        active_registry = (
            deps.vision_registry if deps.vision_registry is not None else (ctx_registry if isinstance(ctx_registry, VisionProviderRegistry) else None)
        )
        effective_registry = active_registry
        if active_registry is not None and active_registry.is_available():

            async def _registry_resolver(
                target_page_no: int,
                target_page_bytes: bytes,
                target_page_mime: str,
                *,
                prefer_layout: bool = False,
                model_ver: str = "",
                fade_red_seal: bool = False,
                has_red_seal: bool = False,
                needs_deskew: bool = False,
            ) -> VisionResolvedPage | None:
                vision_result = await active_registry.parse_page_with_fallback(
                    target_page_bytes,
                    page_no=target_page_no,
                    mime_type=target_page_mime,
                    prefer_layout=prefer_layout,
                    model_ver=model_ver,
                    fade_red_seal=fade_red_seal,
                    has_red_seal=has_red_seal,
                    needs_deskew=needs_deskew,
                )
                return vision_page_result_to_resolved(vision_result)

            active_resolver = _registry_resolver

    vision_pages_total = len(vision_needed_pages)
    resolved_pages = 0
    provider_calls = 0
    cache_hits = 0
    degraded_pages = 0
    skipped_pages = 0
    resumed_skipped_windows = 0
    resumed_skipped_pages = 0
    window_count = len(plans)

    raw_page_budget = context.get("max_vision_pages", params.get("max_vision_pages"))
    max_vision_pages: int | None = int(raw_page_budget) if raw_page_budget is not None else None

    if vision_pages_total > 0:
        is_pure_scan = len(dom.pages) > 0 and vision_pages_total == len(dom.pages)
        if max_vision_pages is not None and max_vision_pages <= 0:
            if is_pure_scan and not allow_partial:
                raise CustomException(
                    status_code=422,
                    detail="ERR_VISION_BUDGET_EXHAUSTED: 视觉页预算为 0，无法解析纯扫描文档",
                    custom_code=42201,
                )
            if allow_partial:
                for page in vision_needed_pages:
                    page.vision_skipped = True
                    skipped_pages += 1
                dom.warnings.append(
                    {
                        "code": "PARTIAL_VISION_SKIPPED",
                        "reason": "vision_budget_exhausted",
                        "skipped_pages": [page.page_no for page in vision_needed_pages],
                        "message": f"视觉页预算为 0（零调用），已按 allow_partial 策略跳过 {skipped_pages} 个扫描或乱码页",
                    },
                )
            else:
                raise CustomException(
                    status_code=422,
                    detail="ERR_PARTIAL_VISION_REQUIRED: 视觉页预算为 0，严格模式阻止缺页发布",
                    custom_code=42205,
                )
        elif active_resolver is None:
            if is_pure_scan:
                raise CustomException(
                    status_code=422,
                    detail="ERR_NO_VISION_PROVIDER: 检测到纯扫描文档且未配置可用视觉解析服务",
                    custom_code=42201,
                )
            if allow_partial:
                for page in vision_needed_pages:
                    page.vision_skipped = True
                    skipped_pages += 1
                dom.warnings.append(
                    {
                        "code": "PARTIAL_VISION_SKIPPED",
                        "reason": "no_vision_provider",
                        "skipped_pages": [page.page_no for page in vision_needed_pages],
                        "message": f"文档包含 {skipped_pages} 个扫描或乱码页，未配置视觉服务已按降级策略跳过",
                    },
                )
            else:
                raise CustomException(
                    status_code=422,
                    detail="ERR_PARTIAL_VISION_REQUIRED: 混合文档包含扫描页或乱码页，请配置视觉服务或显式指定 allow_partial",
                    custom_code=42205,
                )
        else:
            skipped_page_nos: list[int] = []
            outage_page_nos: list[int] = []
            budget_exhausted_pages: list[int] = []
            precomputed_source_sha256: str | None = None
            if dom.source is not None and dom.source.raw_bytes:
                precomputed_source_sha256 = (dom.source.sha256 or "").strip().lower() or compute_image_sha256(dom.source.raw_bytes)

            for plan in plans:
                await check_run_cancelled(
                    effective_is_cancelled,
                    stage=f"{stage_prefix}.window",
                    window_index=plan.window_index,
                )
                if resumed_page_end > 0 and plan.page_end <= resumed_page_end:
                    resumed_skipped_windows += 1
                    resumed_skipped_pages += sum(1 for page_no in plan.page_nos if page_no in vision_needed_set)
                    continue
                window_vision_nos = [page_no for page_no in plan.page_nos if page_no in vision_needed_set and page_no > resumed_page_end]
                if resumed_page_end > 0:
                    resumed_skipped_pages += sum(1 for page_no in plan.page_nos if page_no in vision_needed_set and page_no <= resumed_page_end)
                coalesced_ranges = coalesce_page_ranges(window_vision_nos)
                can_use_pdf_batch = (
                    deps.vision_resolver is None
                    and effective_registry is not None
                    and dom.doc_format == DocumentFormat.PDF.value
                    and dom.source is not None
                    and bool(dom.source.raw_bytes)
                    and b"%PDF-" in ((dom.source.raw_bytes if dom.source is not None else b"")[:1024])
                    and any(isinstance(effective_registry.get(k), (PaddleOCRProvider, MinerUProvider)) for k in effective_registry.list_kinds())
                )
                for range_start, range_end in coalesced_ranges:
                    range_pages = list(range(range_start, range_end + 1))
                    batch_resolved: dict[int, VisionResolvedPage] = {}

                    if can_use_pdf_batch and effective_registry is not None:
                        if max_vision_pages is not None:
                            remaining_budget = max(0, max_vision_pages - provider_calls)
                            batch_target_pages = range_pages[:remaining_budget]
                        else:
                            batch_target_pages = list(range_pages)
                        if batch_target_pages:
                            try:
                                red_seal_set = {pno for pno in batch_target_pages if pages_by_no[pno].has_red_seal}
                                deskew_set = {pno for pno in batch_target_pages if pages_by_no[pno].needs_deskew}
                                raw_batch = await effective_registry.parse_pdf_batch_with_fallback(
                                    (dom.source.raw_bytes if dom.source is not None else b""),
                                    page_nos=batch_target_pages,
                                    slice_fn=slice_sub_pdf,
                                    render_page_fn=lambda raw_b, pno: rasterize_pdf_page_png(raw_b, pno, dpi=150),
                                    prefer_layout=prefer_layout,
                                    model_ver=model_ver,
                                    red_seal_pages=red_seal_set or None,
                                    deskew_pages=deskew_set or None,
                                    content_sha256=precomputed_source_sha256,
                                )
                                for pno, vres in raw_batch.items():
                                    batch_resolved[pno] = vision_page_result_to_resolved(vres)
                            except (RunCancelledError, QoSDeferred, QoSWeightError):
                                raise
                            except (CustomException, VisionProviderError, TimeoutError, ConnectionError, OSError, RuntimeError) as exc:
                                if allow_partial:
                                    for pno in batch_target_pages:
                                        pages_by_no[pno].vision_skipped = True
                                        skipped_pages += 1
                                        provider_calls += 1
                                        outage_page_nos.append(pno)
                                        dom.warnings.append(
                                            {
                                                "code": "VISION_OUTAGE_PAGE_SKIPPED",
                                                "page_no": pno,
                                                "reason": str(exc)[:300],
                                                "message": f"第 {pno} 页视觉服务中断，已按 allow_partial 策略跳过并标出缺页",
                                            },
                                        )
                                    range_pages = range_pages[len(batch_target_pages) :]
                                else:
                                    raise CustomException(
                                        status_code=502,
                                        detail=(
                                            f"ERR_VISION_OUTAGE_STRICT: 第 {batch_target_pages[0]}..{batch_target_pages[-1]} 页视觉批解析中断，"
                                            f"严格模式阻止缺页发布: {exc}"
                                        ),
                                        custom_code=50201,
                                    ) from exc

                    if max_vision_pages is not None:
                        remaining_for_range = max(0, max_vision_pages - provider_calls)
                        eligible_for_concurrent = [pno for pno in range_pages[:remaining_for_range] if pno not in batch_resolved]
                    else:
                        eligible_for_concurrent = [pno for pno in range_pages if pno not in batch_resolved]

                    concurrent_outcomes: dict[int, tuple[VisionResolvedPage | None, Exception | None]] = {}
                    if deps.vision_resolver is None and len(eligible_for_concurrent) > 1:
                        page_sem = asyncio.Semaphore(8)

                        async def _resolve_single_page(
                            target_pno: int,
                            *,
                            sem: asyncio.Semaphore = page_sem,
                            resolver_fn: Callable[..., Awaitable[VisionResolvedPage | None]] = active_resolver,
                        ) -> tuple[int, VisionResolvedPage | None, Exception | None]:
                            async with sem:
                                target_page = pages_by_no[target_pno]
                                p_bytes, p_mime = await asyncio.to_thread(build_page_vision_payload, target_page, dom)
                                p_kwargs = build_vision_resolver_kwargs(
                                    resolver_fn,
                                    prefer_layout=prefer_layout,
                                    model_ver=model_ver,
                                    has_red_seal=target_page.has_red_seal,
                                    needs_deskew=target_page.needs_deskew,
                                )
                                try:
                                    res = await resolver_fn(target_pno, p_bytes, p_mime, **p_kwargs)
                                except (RunCancelledError, QoSDeferred, QoSWeightError):
                                    raise
                                except (CustomException, VisionProviderError, TimeoutError, ConnectionError, OSError, RuntimeError) as exc:
                                    return target_pno, None, exc
                                return target_pno, res, None

                        raw_outcomes = await asyncio.gather(*(_resolve_single_page(pno) for pno in eligible_for_concurrent))
                        concurrent_outcomes.update({target_pno: (res, err) for target_pno, res, err in raw_outcomes})

                    for page_no in range_pages:
                        page = pages_by_no[page_no]
                        if max_vision_pages is not None and provider_calls >= max_vision_pages:
                            if allow_partial:
                                page.vision_skipped = True
                                skipped_pages += 1
                                budget_exhausted_pages.append(page_no)
                                continue
                            raise CustomException(
                                status_code=422,
                                detail=f"ERR_PARTIAL_VISION_REQUIRED: 第 {page_no} 页触发视觉页预算上限 ({max_vision_pages})，严格模式阻止缺页发布",
                                custom_code=42205,
                            )

                        if page_no in batch_resolved:
                            resolved: VisionResolvedPage | None = batch_resolved[page_no]
                        elif page_no in concurrent_outcomes:
                            resolved, err = concurrent_outcomes[page_no]
                            if err is not None:
                                provider_calls += 1
                                if allow_partial:
                                    page.vision_skipped = True
                                    skipped_pages += 1
                                    outage_page_nos.append(page_no)
                                    dom.warnings.append(
                                        {
                                            "code": "VISION_OUTAGE_PAGE_SKIPPED",
                                            "page_no": page_no,
                                            "reason": str(err)[:300],
                                            "message": f"第 {page_no} 页视觉服务中断，已按 allow_partial 策略跳过并标出缺页",
                                        },
                                    )
                                    continue
                                raise CustomException(
                                    status_code=502,
                                    detail=f"ERR_VISION_OUTAGE_STRICT: 第 {page_no} 页视觉服务中断，严格模式阻止缺页发布: {err}",
                                    custom_code=50201,
                                ) from err
                        else:
                            page_bytes, page_mime = build_page_vision_payload(page, dom)
                            page_resolver_kwargs = build_vision_resolver_kwargs(
                                active_resolver,
                                prefer_layout=prefer_layout,
                                model_ver=model_ver,
                                has_red_seal=page.has_red_seal,
                                needs_deskew=page.needs_deskew,
                            )
                            try:
                                resolved = await active_resolver(page_no, page_bytes, page_mime, **page_resolver_kwargs)
                            except (RunCancelledError, QoSDeferred, QoSWeightError):
                                raise
                            except (CustomException, VisionProviderError, TimeoutError, ConnectionError, OSError, RuntimeError) as exc:
                                provider_calls += 1
                                if allow_partial:
                                    page.vision_skipped = True
                                    skipped_pages += 1
                                    outage_page_nos.append(page_no)
                                    dom.warnings.append(
                                        {
                                            "code": "VISION_OUTAGE_PAGE_SKIPPED",
                                            "page_no": page_no,
                                            "reason": str(exc)[:300],
                                            "message": f"第 {page_no} 页视觉服务中断，已按 allow_partial 策略跳过并标出缺页",
                                        },
                                    )
                                    continue
                                raise CustomException(
                                    status_code=502,
                                    detail=f"ERR_VISION_OUTAGE_STRICT: 第 {page_no} 页视觉服务中断，严格模式阻止缺页发布: {exc}",
                                    custom_code=50201,
                                ) from exc

                        provider_calls += 1
                        if resolved is not None:
                            page.vision_text = resolved.text
                            page.vision_tables = list(resolved.tables)
                            page.vision_nodes = list(resolved.nodes)
                            page.vision_precision = resolved.bbox_precision
                            page.vision_provider = resolved.provider_kind
                            page.vision_confidence = getattr(resolved, "confidence", None)
                            page.vision_degraded = resolved.degraded
                            page.vision_cached = resolved.cached
                            crop_vision_page_figures(page, dom)
                            page.image_bytes = None
                            resolved_pages += 1
                            if resolved.cached:
                                cache_hits += 1
                            if resolved.degraded:
                                degraded_pages += 1
                                dom.warnings.append(
                                    {
                                        "code": "VISION_DEGRADED",
                                        "page_no": page_no,
                                        "provider": resolved.provider_kind,
                                        "precision": resolved.bbox_precision.value,
                                        "message": (
                                            f"第 {page_no} 页视觉解析发生降级"
                                            f"（provider={resolved.provider_kind or 'unknown'}, "
                                            f"precision={resolved.bbox_precision.value}）"
                                        ),
                                    },
                                )
                        elif allow_partial:
                            page.vision_skipped = True
                            page.image_bytes = None
                            skipped_pages += 1
                            skipped_page_nos.append(page_no)
                        elif is_pure_scan:
                            raise CustomException(
                                status_code=422,
                                detail=f"ERR_NO_VISION_PROVIDER: 第 {page_no} 页视觉解析未返回有效结果",
                                custom_code=42201,
                            )
                        else:
                            raise CustomException(
                                status_code=422,
                                detail=f"ERR_PARTIAL_VISION_REQUIRED: 第 {page_no} 页视觉解析未返回有效结果",
                                custom_code=42205,
                            )

                if heartbeat_cb is not None and callable(heartbeat_cb):
                    await invoke_heartbeat_callback(
                        heartbeat_cb,
                        {
                            "stage": stage_prefix,
                            "window_index": plan.window_index,
                            "page_start": plan.page_start,
                            "page_end": plan.page_end,
                            "page_count": len(plan.page_nos),
                            "shrink_reason": plan.shrink_reason,
                            "coalesced_vision_ranges": [[start, end] for start, end in coalesced_ranges],
                            "resolved_pages": resolved_pages,
                            "provider_calls": provider_calls,
                        },
                    )

            if skipped_page_nos:
                dom.warnings.append(
                    {
                        "code": "PARTIAL_VISION_SKIPPED",
                        "reason": "empty_vision_result",
                        "skipped_pages": skipped_page_nos,
                        "message": f"第 {skipped_page_nos} 页视觉解析为空，已按降级策略跳过",
                    },
                )
            if budget_exhausted_pages:
                dom.warnings.append(
                    {
                        "code": "PARTIAL_VISION_SKIPPED",
                        "reason": "vision_budget_exhausted",
                        "skipped_pages": budget_exhausted_pages,
                        "message": f"第 {budget_exhausted_pages} 页超出视觉页预算，已按 allow_partial 策略跳过",
                    },
                )
            if outage_page_nos:
                dom.warnings.append(
                    {
                        "code": "PARTIAL_VISION_SKIPPED",
                        "reason": "vision_service_outage",
                        "skipped_pages": outage_page_nos,
                        "message": f"第 {outage_page_nos} 页视觉服务中断，已按 allow_partial 策略跳过",
                    },
                )

    page_metrics: dict[str, Any] = {
        "vision_pages_total": vision_pages_total,
        "resolved_pages": resolved_pages,
        "provider_calls": provider_calls,
        "cache_hits": cache_hits,
        "degraded_pages": degraded_pages,
        "skipped_pages": skipped_pages,
        "resumed_skipped_windows": resumed_skipped_windows,
        "window_count": window_count,
    }
    if resumed_page_end > 0:
        page_metrics["resumed_skipped_pages"] = resumed_skipped_pages
        page_metrics["resumed_page_end"] = resumed_page_end

    dom.vision_resolved = True
    dom.metrics["vision_page"] = dict(page_metrics)
    return page_metrics


def make_vision_page_handler(deps: IngestRuntimeDeps) -> Callable[..., Any]:
    """构造 ``vision.page_parse@1.0.0`` 算子处理函数。"""

    async def _handle_vision_page_parse(
        node_input: Any,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> UnifiedDOM:
        dom = coerce_document_dom(node_input)
        metrics = await run_vision_page_parse(dom, params, context, deps, stage_prefix="vision.page_parse")
        dom.metrics["vision"] = dict(metrics)
        context["_vision_metrics"] = dict(metrics)
        return dom

    return _handle_vision_page_parse


__all__ = [
    "make_vision_page_handler",
    "run_vision_page_parse",
]
