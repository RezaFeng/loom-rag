# -*- coding: utf-8 -*-
"""页级质量与扫描探针算子实现（page.probe@1.0.0）。"""

from __future__ import annotations

import re
from collections.abc import Callable
from typing import Any

from app.components.parsing.context import IngestRuntimeDeps, coerce_document_dom
from app.core.enums import ContentLayer
from app.documents.precheck import probe_text_garbled
from app.pipelines.contracts import PageProbeReport, UnifiedDOM

_WHITESPACE_PATTERN = re.compile(r"\s+")


def probe_document_dom(
    dom: UnifiedDOM,
    *,
    bad_char_threshold: float = 0.03,
    min_cjk_coverage: float = 0.55,
    shell_scan_min_chars: int = 30,
) -> UnifiedDOM:
    """对原始 2D IR 逐页执行 CMap 乱码检测与壳套图扫描页识别并写入页探针报告。"""
    total_pages = len(dom.pages)
    digital_pages = 0
    scan_pages = 0
    garbled_pages = 0
    total_doc_visible_chars = sum(len(_WHITESPACE_PATTERN.sub("", page.raw_text)) for page in dom.pages)
    pages_with_figures = {
        node.page_no for node in dom.root_nodes if node.kind == "figure" and node.layer == ContentLayer.BODY and str(node.meta.get("asset_id") or "").strip()
    }

    for page in dom.pages:
        visible_chars = len(_WHITESPACE_PATTERN.sub("", page.raw_text))
        page.visible_char_count = visible_chars
        _, bad_ratio, cjk_cov = probe_text_garbled(page.raw_text)
        cjk_count = sum(1 for ch in page.raw_text if 0x4E00 <= ord(ch) <= 0x9FFF)
        is_garbled = bad_ratio >= bad_char_threshold or (cjk_count >= 6 and cjk_cov < min_cjk_coverage)

        has_extracted_figures = page.page_no in pages_with_figures
        is_digital_office_figure_page = (
            dom.input_family == "office_doc" and total_doc_visible_chars >= shell_scan_min_chars and (has_extracted_figures or page.image_bytes is None)
        )

        if (
            not page.is_scan_page
            and not is_digital_office_figure_page
            and dom.input_family in ("office_doc", "pdf_ofd")
            and visible_chars < shell_scan_min_chars
            and (dom.media_count > 0 or page.image_bytes is not None)
        ):
            page.is_scan_page = True

        needs_vision = page.is_scan_page or is_garbled
        page.probe = PageProbeReport(
            page_no=page.page_no,
            visible_chars=visible_chars,
            bad_char_ratio=bad_ratio,
            cjk_coverage=cjk_cov,
            is_garbled=is_garbled,
            needs_vision=needs_vision,
            has_red_seal=page.has_red_seal,
        )

        if page.is_scan_page:
            scan_pages += 1
        elif is_garbled:
            garbled_pages += 1
        else:
            digital_pages += 1

    probe_summary = {
        "total_pages": total_pages,
        "digital_pages": digital_pages,
        "scan_pages": scan_pages,
        "garbled_pages": garbled_pages,
    }
    dom.probed = True
    dom.metrics["total_pages"] = total_pages
    dom.metrics["digital_pages"] = digital_pages
    dom.metrics["scan_pages"] = scan_pages
    dom.metrics["garbled_pages"] = garbled_pages
    dom.metrics["probe"] = probe_summary
    return dom


def make_probe_handler(deps: IngestRuntimeDeps) -> Callable[..., Any]:
    """构造 ``page.probe@1.0.0`` 算子处理函数。"""
    del deps

    def _handle_page_probe(
        node_input: Any,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> UnifiedDOM:
        dom = coerce_document_dom(node_input)
        probed_dom = probe_document_dom(
            dom,
            bad_char_threshold=float(params.get("bad_char_threshold", 0.03)),
            min_cjk_coverage=float(params.get("min_cjk_coverage", 0.55)),
            shell_scan_min_chars=int(params.get("shell_scan_min_chars", 30)),
        )
        context["_probe_metrics"] = dict(probed_dom.metrics["probe"])
        return probed_dom

    return _handle_page_probe


__all__ = [
    "make_probe_handler",
    "probe_document_dom",
]
