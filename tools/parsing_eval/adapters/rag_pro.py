# -*- coding: utf-8 -*-
"""唯一允许导入 ``app.*`` 的薄适配器：将 rag-pro 入库流水线转换为评测中立结构。"""

from __future__ import annotations

import base64
import hashlib
import inspect
import re
from dataclasses import asdict
from typing import Any, Literal

from app.components.builtin import build_ingest_handlers, ensure_builtin_operators_registered
from app.core.config import get_config
from app.core.custom_exception import CustomException
from app.core.enums import BBoxPrecision, ContentLayer, VisionProviderKind
from app.documents.decoders import DocumentFormat, detect_document_format, render_pdf_page_png
from app.documents.window_runner import VisionResolvedPage
from app.integrations.model_gateway import ModelGatewayClient
from app.integrations.vision_spi import (
    MinerUProvider,
    QwenVlmFallbackProvider,
    VisionBlock,
    VisionPageResult,
    VisionProviderRegistry,
)
from app.pipelines.compiler import compile_pipeline
from app.pipelines.contracts import ChunkRecord, DocumentPage, DOMNode, PageProbeReport, SourceRef, UnifiedDOM
from app.pipelines.executor import execute_pipeline
from app.pipelines.templates import (
    DEFAULT_IMAGE_INGEST_PIPELINE,
    DEFAULT_OFFICE_INGEST_PIPELINE,
    DEFAULT_PDF_INGEST_PIPELINE,
    DEFAULT_SPREADSHEET_INGEST_PIPELINE,
    DEFAULT_TEXT_INGEST_PIPELINE,
)
from app.utils.html_table import TableGrid, parse_html_table_to_grid
from tools.parsing_eval.cassette import IntermediateCache, VisionCassette
from tools.parsing_eval.schema import (
    CanonicalParseOutput,
    EvalChunkItem,
    EvalHeadingNode,
    EvalLayoutBox,
    EvalTableBlock,
)

_HTML_TABLE_RE = re.compile(r"<table\b.*?</table>", re.IGNORECASE | re.DOTALL)

_FORMAT_TO_PIPELINE: dict[DocumentFormat, tuple[dict[str, Any], str]] = {
    DocumentFormat.PDF: (DEFAULT_PDF_INGEST_PIPELINE, "application/pdf"),
    DocumentFormat.OFD: (DEFAULT_PDF_INGEST_PIPELINE, "application/ofd"),
    DocumentFormat.PNG: (DEFAULT_IMAGE_INGEST_PIPELINE, "image/png"),
    DocumentFormat.JPEG: (DEFAULT_IMAGE_INGEST_PIPELINE, "image/jpeg"),
    DocumentFormat.TIFF: (DEFAULT_IMAGE_INGEST_PIPELINE, "image/tiff"),
    DocumentFormat.GIF: (DEFAULT_IMAGE_INGEST_PIPELINE, "image/gif"),
    DocumentFormat.WEBP: (DEFAULT_IMAGE_INGEST_PIPELINE, "image/webp"),
    DocumentFormat.DOCX: (DEFAULT_OFFICE_INGEST_PIPELINE, "application/vnd.openxmlformats-officedocument.wordprocessingml.document"),
    DocumentFormat.DOC: (DEFAULT_OFFICE_INGEST_PIPELINE, "application/msword"),
    DocumentFormat.PPTX: (DEFAULT_OFFICE_INGEST_PIPELINE, "application/vnd.openxmlformats-officedocument.presentationml.presentation"),
    DocumentFormat.PPT: (DEFAULT_OFFICE_INGEST_PIPELINE, "application/vnd.ms-powerpoint"),
    DocumentFormat.XLSX: (DEFAULT_SPREADSHEET_INGEST_PIPELINE, "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"),
    DocumentFormat.XLSB: (DEFAULT_SPREADSHEET_INGEST_PIPELINE, "application/vnd.ms-excel.sheet.binary.macroenabled.12"),
    DocumentFormat.XLS: (DEFAULT_SPREADSHEET_INGEST_PIPELINE, "application/vnd.ms-excel"),
    DocumentFormat.ODS: (DEFAULT_SPREADSHEET_INGEST_PIPELINE, "application/vnd.oasis.opendocument.spreadsheet"),
    DocumentFormat.CSV: (DEFAULT_SPREADSHEET_INGEST_PIPELINE, "text/csv"),
    DocumentFormat.HTML: (DEFAULT_TEXT_INGEST_PIPELINE, "text/html"),
    DocumentFormat.MARKDOWN: (DEFAULT_TEXT_INGEST_PIPELINE, "text/markdown"),
    DocumentFormat.TEXT: (DEFAULT_TEXT_INGEST_PIPELINE, "text/plain"),
}

_DOWNSTREAM_PIPELINE_DEF: dict[str, Any] = {
    "kind": "ingest",
    "name": "eval-downstream-replay",
    "version": 1,
    "input": "document_ir/v1",
    "nodes": [
        {"id": "tree", "op": "dom.assemble@1.0.0", "from": "input"},
        {"id": "repaired", "op": "structure.repair@1.0.0", "from": "tree"},
        {"id": "tables", "op": "table.normalize@1.0.0", "from": "repaired"},
        {
            "id": "chunks",
            "op": "chunk.hybrid@1.0.0",
            "from": "tables",
            "with": {"target_tokens": 640, "max_table_rows_per_chunk": 12},
        },
        {"id": "bundle", "op": "index.prepare@1.0.0", "from": ["tables", "chunks"]},
    ],
    "output": "bundle",
}


class _PaddleOCRVlmChatProvider:
    """评测专用 OpenAI ``/v1/chat/completions`` 适配（用于 GPUStack 上的 ``paddleocr-vl-1.8`` 对比）。"""

    kind = VisionProviderKind.PADDLEOCR

    def __init__(self, *, gateway: ModelGatewayClient, model_name: str = "paddleocr-vl-1.8") -> None:
        self._gateway = gateway
        self.model_name = model_name
        self.model_ver = model_name

    async def parse_page(
        self,
        image_bytes: bytes,
        *,
        page_no: int,
        mime_type: str = "image/png",
        element_tier: str | None = None,
        prefer_layout: bool = False,
        prompt: str | None = None,
        max_tokens: int | None = None,
        bypass_qos: bool = False,
    ) -> VisionPageResult:
        del prefer_layout
        task_prompt = prompt or ("Formula Recognition:" if element_tier == "layout_formula" else "OCR:")
        b64 = base64.b64encode(image_bytes).decode("ascii")
        resp = await self._gateway.post_json(
            path="/v1/chat/completions",
            payload={
                "model": self.model_name,
                "messages": [
                    {
                        "role": "user",
                        "content": [
                            {"type": "image_url", "image_url": {"url": f"data:{mime_type};base64,{b64}"}},
                            {"type": "text", "text": task_prompt},
                        ],
                    },
                ],
                "max_tokens": int(max_tokens or 4096),
                "temperature": 0.0,
            },
            timeout_seconds=120.0,
            bypass_qos=bypass_qos,
        )
        choices = resp.get("choices") or []
        content = ""
        if choices and isinstance(choices[0], dict):
            msg = choices[0].get("message") or {}
            content = str(msg.get("content") or "").strip()

        blocks: list[VisionBlock] = []
        cursor = 0
        for match in _HTML_TABLE_RE.finditer(content):
            before = content[cursor : match.start()].strip()
            if before:
                blocks.append(VisionBlock(kind="paragraph", text=before, bbox=[0, 0, 1000, 1000]))
            tbl_html = match.group(0)
            grid = parse_html_table_to_grid(tbl_html)
            blocks.append(
                VisionBlock(
                    kind="table",
                    text="\n".join(" | ".join(r) for r in grid.to_expanded_rows()) if grid is not None else tbl_html,
                    bbox=[0, 0, 1000, 1000],
                    table_rows=grid.to_expanded_rows() if grid is not None else [],
                ),
            )
            cursor = match.end()
        tail = content[cursor:].strip()
        if tail:
            block_kind: Literal["formula", "paragraph"] = "formula" if element_tier == "layout_formula" else "paragraph"
            blocks.append(VisionBlock(kind=block_kind, text=tail, bbox=[0, 0, 1000, 1000]))

        return VisionPageResult(
            page_no=page_no,
            blocks=blocks,
            bbox_precision=BBoxPrecision.PAGE_ANCHOR,
            confidence=0.9 if blocks else 0.0,
            degraded=False,
            provider_kind=VisionProviderKind.PADDLEOCR,
            cached=False,
        )


def _to_bbox_tuple(raw: Any) -> tuple[int, int, int, int]:
    if isinstance(raw, (list, tuple)) and len(raw) == 4:
        return (int(raw[0]), int(raw[1]), int(raw[2]), int(raw[3]))
    return (0, 0, 1000, 1000)


def _deserialize_dom_node(payload: dict[str, Any]) -> DOMNode:
    """将序列化字典无损恢复为 ``DOMNode``。"""
    try:
        layer = ContentLayer(str(payload.get("layer") or ContentLayer.BODY.value))
    except ValueError:
        layer = ContentLayer.BODY
    try:
        precision = BBoxPrecision(str(payload.get("precision") or BBoxPrecision.EXACT_ELEMENT.value))
    except ValueError:
        precision = BBoxPrecision.PAGE_ANCHOR
    raw_body = payload.get("body_bbox")
    raw_group = payload.get("group_bbox")
    raw_poly = payload.get("polygon")
    raw_kv = payload.get("kv_header")
    raw_fs = payload.get("font_size_pt")
    return DOMNode(
        node_id=str(payload.get("node_id") or ""),
        parent_id=str(payload["parent_id"]) if payload.get("parent_id") is not None else None,
        kind=str(payload.get("kind") or "paragraph"),
        title=str(payload.get("title") or ""),
        text=str(payload.get("text") or ""),
        level=int(payload.get("level", 0)),
        layer=layer,
        page_no=max(1, int(payload.get("page_no", 1))),
        bbox=list(_to_bbox_tuple(payload.get("bbox"))),
        body_bbox=list(_to_bbox_tuple(raw_body)) if isinstance(raw_body, list) and len(raw_body) == 4 else None,
        group_bbox=list(_to_bbox_tuple(raw_group)) if isinstance(raw_group, list) and len(raw_group) == 4 else None,
        polygon=[[int(pt[0]), int(pt[1])] for pt in raw_poly if isinstance(pt, list) and len(pt) == 2] if isinstance(raw_poly, list) else None,
        precision=precision,
        table_grid=TableGrid.from_dict(payload.get("table_grid")),
        kv_header={str(k): str(v) for k, v in raw_kv.items()} if isinstance(raw_kv, dict) else None,
        asset_ref=str(payload["asset_ref"]) if payload.get("asset_ref") else None,
        style_name=str(payload.get("style_name") or ""),
        font_size_pt=float(raw_fs) if isinstance(raw_fs, (int, float)) else None,
        is_bold=bool(payload.get("is_bold", False)),
        meta=dict(payload.get("meta") or {}),
        children=[_deserialize_dom_node(c) for c in (payload.get("children") or []) if isinstance(c, dict)],
    )


def _serialize_raw_ir(dom: UnifiedDOM) -> dict[str, Any]:
    """将解码/视觉解析后的原始 ``document_ir/v1`` 序列化为可缓存 JSON 字典。"""
    pages_payload: list[dict[str, Any]] = [
        {
            "page_no": pg.page_no,
            "raw_text": pg.raw_text,
            "is_scan_page": pg.is_scan_page,
            "has_red_seal": pg.has_red_seal,
            "skew_angle": pg.skew_angle,
            "needs_deskew": pg.needs_deskew,
            "visible_char_count": pg.visible_char_count,
            "image_mime_type": pg.image_mime_type,
            "probe": asdict(pg.probe) if pg.probe is not None else None,
            "vision_text": pg.vision_text,
            "vision_tables": pg.vision_tables,
            "vision_nodes": [n.to_tree_dict() for n in pg.vision_nodes],
            "vision_precision": str(pg.vision_precision) if pg.vision_precision is not None else None,
            "vision_provider": pg.vision_provider,
            "vision_confidence": pg.vision_confidence,
            "vision_degraded": pg.vision_degraded,
            "vision_cached": pg.vision_cached,
            "vision_skipped": pg.vision_skipped,
            "width": pg.width,
            "height": pg.height,
            "vector_path_count": pg.vector_path_count,
            "vector_oom_guard_triggered": pg.vector_oom_guard_triggered,
            "meta": dict(pg.meta),
        }
        for pg in dom.pages
    ]
    return {
        "doc_title": dom.doc_title,
        "std_series_key": dom.std_series_key,
        "std_year": dom.std_year,
        "is_draft": dom.is_draft,
        "root_nodes": [n.to_tree_dict() for n in dom.root_nodes],
        "page_probes": [asdict(p) for p in dom.page_probes],
        "warnings": list(dom.warnings),
        "outline": list(dom.outline),
        "input_family": dom.input_family,
        "doc_format": dom.doc_format,
        "pages": pages_payload,
        "media_count": dom.media_count,
        "has_signatures": dom.has_signatures,
        "is_encrypted": dom.is_encrypted,
        "probed": dom.probed,
        "vision_resolved": dom.vision_resolved,
        "metrics": dict(dom.metrics),
        "decoder_tool": dom.decoder_tool,
        "decoder_version": dom.decoder_version,
    }


def _deserialize_raw_ir(payload: dict[str, Any], *, source: SourceRef) -> UnifiedDOM:
    """将缓存的 JSON 字典还原为 ``UnifiedDOM`` 原始 IR 并绑定 ``SourceRef``。"""
    pages: list[DocumentPage] = []
    for p in payload.get("pages") or []:
        probe_raw = p.get("probe")
        probe = PageProbeReport(**probe_raw) if isinstance(probe_raw, dict) else None
        prec_raw = p.get("vision_precision")
        vis_prec: BBoxPrecision | None = None
        if prec_raw:
            try:
                vis_prec = BBoxPrecision(str(prec_raw))
            except ValueError:
                vis_prec = BBoxPrecision.PAGE_ANCHOR
        pages.append(
            DocumentPage(
                page_no=int(p.get("page_no", 1)),
                raw_text=str(p.get("raw_text") or ""),
                is_scan_page=bool(p.get("is_scan_page", False)),
                has_red_seal=bool(p.get("has_red_seal", False)),
                skew_angle=float(p.get("skew_angle", 0.0)),
                needs_deskew=bool(p.get("needs_deskew", False)),
                visible_char_count=int(p.get("visible_char_count", 0)),
                image_bytes=None,
                image_mime_type=str(p.get("image_mime_type") or "image/png"),
                probe=probe,
                vision_text=p.get("vision_text"),
                vision_tables=list(p.get("vision_tables") or []),
                vision_nodes=[_deserialize_dom_node(n) for n in (p.get("vision_nodes") or []) if isinstance(n, dict)],
                vision_precision=vis_prec,
                vision_provider=p.get("vision_provider"),
                vision_confidence=p.get("vision_confidence"),
                vision_degraded=bool(p.get("vision_degraded", False)),
                vision_cached=bool(p.get("vision_cached", False)),
                vision_skipped=bool(p.get("vision_skipped", False)),
                width=int(p.get("width", 0)),
                height=int(p.get("height", 0)),
                vector_path_count=int(p.get("vector_path_count", 0)),
                vector_oom_guard_triggered=bool(p.get("vector_oom_guard_triggered", False)),
                meta=dict(p.get("meta") or {}),
            ),
        )
    return UnifiedDOM(
        doc_title=str(payload.get("doc_title") or source.filename),
        std_series_key=payload.get("std_series_key"),
        std_year=payload.get("std_year"),
        is_draft=bool(payload.get("is_draft", False)),
        root_nodes=[_deserialize_dom_node(n) for n in (payload.get("root_nodes") or []) if isinstance(n, dict)],
        page_probes=[PageProbeReport(**p) for p in (payload.get("page_probes") or []) if isinstance(p, dict)],
        warnings=list(payload.get("warnings") or []),
        outline=list(payload.get("outline") or []),
        source=source,
        input_family=str(payload.get("input_family") or ""),
        doc_format=str(payload.get("doc_format") or ""),
        pages=pages,
        media_count=int(payload.get("media_count", 0)),
        has_signatures=bool(payload.get("has_signatures", False)),
        is_encrypted=bool(payload.get("is_encrypted", False)),
        probed=bool(payload.get("probed", False)),
        vision_resolved=bool(payload.get("vision_resolved", False)),
        metrics=dict(payload.get("metrics") or {}),
        decoder_tool=str(payload.get("decoder_tool") or ""),
        decoder_version=str(payload.get("decoder_version") or ""),
    )


def _build_front_pipeline_def(full_def: dict[str, Any]) -> dict[str, Any]:
    """从完整入库 YAML 截取前置解码/探针/视觉子图，输出 ``document_ir/v1``。"""
    front_nodes: list[dict[str, Any]] = []
    for node in full_def.get("nodes") or []:
        if node.get("op") == "dom.assemble@1.0.0":
            break
        front_nodes.append(dict(node))
    return {
        "kind": "ingest",
        "name": f"{full_def.get('name', 'ingest')}-front",
        "version": int(full_def.get("version", 1)),
        "input": str(full_def.get("input", "source_ref/v1")),
        "nodes": front_nodes,
        "output": str(front_nodes[-1]["id"]),
    }


def _convert_cassette_payload_to_resolved_page(page_no: int, payload: dict[str, Any]) -> VisionResolvedPage:
    """将 ``VisionCassette`` 中立字典载荷转为 ``VisionResolvedPage``。"""
    try:
        prec = BBoxPrecision(str(payload.get("bbox_precision") or BBoxPrecision.EXACT_ELEMENT.value))
    except ValueError:
        prec = BBoxPrecision.PAGE_ANCHOR
    nodes: list[DOMNode] = []
    for idx, raw_n in enumerate(payload.get("nodes") or []):
        if not isinstance(raw_n, dict):
            continue
        box = list(_to_bbox_tuple(raw_n.get("bbox")))
        try:
            n_prec = BBoxPrecision(str(raw_n.get("precision") or prec.value))
        except ValueError:
            n_prec = prec
        nodes.append(
            DOMNode(
                node_id=str(raw_n.get("node_id") or f"cassette_p{page_no}_n{idx}"),
                parent_id=None,
                kind=str(raw_n.get("kind") or "paragraph"),
                title=str(raw_n.get("title") or ""),
                text=str(raw_n.get("text") or ""),
                level=int(raw_n.get("level", 0)),
                layer=ContentLayer.BODY,
                page_no=page_no,
                bbox=box,
                body_bbox=list(box),
                precision=n_prec,
                table_grid=TableGrid.from_dict(raw_n.get("table_grid")),
            ),
        )
    return VisionResolvedPage(
        page_no=page_no,
        text=str(payload.get("text") or ""),
        tables=list(payload.get("tables") or []),
        nodes=nodes,
        bbox_precision=prec,
        degraded=bool(payload.get("degraded", False)),
        provider_kind=str(payload.get("provider_kind") or "cassette"),
        cached=True,
        confidence=payload.get("confidence"),
    )


def _extract_canonical_output(
    *,
    doc_id: str,
    filename: str,
    detected_format: str,
    dom: UnifiedDOM,
    chunks: list[ChunkRecord],
    stage_timings_ms: dict[str, float],
) -> CanonicalParseOutput:
    """将 ``UnifiedDOM`` 与 ``ChunkRecord[]`` 转换为零业务依赖的 ``CanonicalParseOutput``。"""
    outline: list[EvalHeadingNode] = []
    tables: list[EvalTableBlock] = []
    boxes: list[EvalLayoutBox] = []
    body_text_parts: list[str] = []
    order_counter = 0

    def _walk(nodes: list[DOMNode]) -> None:
        nonlocal order_counter
        for node in nodes:
            order_counter += 1
            raw_box = node.body_bbox if node.body_bbox is not None else node.bbox
            boxes.append(
                EvalLayoutBox(
                    kind=str(node.kind),
                    bbox=_to_bbox_tuple(raw_box),
                    page_no=max(1, int(node.page_no)),
                    order=order_counter,
                    text=(node.title or node.text or "")[:240],
                    precision=str(node.precision),
                ),
            )
            if node.layer == ContentLayer.BODY:
                if node.kind == "heading":
                    heading_title = (node.title or node.text).strip()
                    if heading_title:
                        outline.append(
                            EvalHeadingNode(
                                level=max(1, int(node.level or 1)),
                                title=heading_title,
                                page_no=max(1, int(node.page_no)),
                                node_id=str(node.node_id),
                            ),
                        )
                        body_text_parts.append(heading_title)
                elif node.kind == "table":
                    if node.table_grid is not None:
                        html_str = node.table_grid.to_html()
                        tables.append(
                            EvalTableBlock(
                                html=html_str,
                                page_no=max(1, int(node.page_no)),
                                title=(node.title or "").strip(),
                                rows=node.table_grid.num_rows,
                                cols=node.table_grid.num_cols,
                            ),
                        )
                    if node.text.strip():
                        body_text_parts.append(node.text.strip())
                elif node.text.strip():
                    body_text_parts.append(node.text.strip())
            if node.children:
                _walk(node.children)

    _walk(dom.root_nodes)

    eval_chunks: list[EvalChunkItem] = []
    for chk in chunks:
        first_box = chk.prov_boxes[0] if chk.prov_boxes else {}
        eval_chunks.append(
            EvalChunkItem(
                index=int(chk.chunk_index),
                text=chk.chunk_text,
                raw_text=chk.raw_text,
                heading_path=chk.heading_path,
                page_start=max(1, int(chk.page_start)),
                token_count=int(chk.token_count),
                bbox=_to_bbox_tuple(first_box.get("bbox")),
                precision=str(first_box.get("precision") or "page_anchor"),
            ),
        )

    warnings_out = [f"{w.get('code', 'WARN')}: {w.get('message', str(w))}" if isinstance(w, dict) else str(w) for w in dom.warnings]
    max_page_seen = max(
        [len(dom.pages)] + [n.page_no for n in outline] + [b.page_no for b in boxes] + [c.page_start for c in eval_chunks],
        default=1,
    )
    meta_out: dict[str, Any] = {
        "decoder_tool": dom.decoder_tool,
        "decoder_version": dom.decoder_version,
    }
    for mkey in ("vision_page", "vision_figure", "vision", "table_normalize", "repair"):
        if isinstance(dom.metrics.get(mkey), dict):
            meta_out[mkey] = dict(dom.metrics[mkey])

    return CanonicalParseOutput(
        doc_id=doc_id,
        filename=filename,
        detected_format=detected_format,
        page_count=max(1, max_page_seen),
        full_text="\n".join(body_text_parts),
        outline=outline,
        tables=tables,
        boxes=boxes,
        chunks=eval_chunks,
        stage_timings_ms=stage_timings_ms,
        warnings=warnings_out,
        meta=meta_out,
    )


class RagProPipelineAdapter:
    """基于 rag-pro 现有 Haystack 入库流水线的无数据库评测适配器。"""

    def __init__(
        self,
        *,
        vision_policy: str = "allow_partial",
        vision_mode: str = "off",
        force_page_vision: bool = False,
    ) -> None:
        """初始化适配器并确保内置解析算子已注册。"""
        self._vision_policy = vision_policy
        self._vision_mode = str(vision_mode or "off").strip().lower()
        self._force_page_vision = bool(force_page_vision)
        ensure_builtin_operators_registered()

    @property
    def name(self) -> str:
        """返回适配器名称。"""
        if self._vision_mode == "off":
            return "rag-pro-ingest"
        suffix = "-force-scan" if self._force_page_vision else ""
        return f"rag-pro-{self._vision_mode}{suffix}"

    def _build_live_vision_registry(self) -> tuple[VisionProviderRegistry | None, ModelGatewayClient | None]:
        """按 ``vision_mode`` 构造实连 GPUStack 的视觉提供方注册中心。"""
        if self._vision_mode == "off":
            return None, None
        cfg = get_config()
        base_url = str(cfg.MODEL_GATEWAY_BASE_URL or "").strip()
        api_key = str(cfg.MODEL_GATEWAY_API_KEY or "").strip()
        if not base_url:
            raise RuntimeError("启用实连视觉评测前请设置 ENV=development 或 MODEL_GATEWAY_BASE_URL")
        gateway = ModelGatewayClient.from_settings(cfg)
        if self._vision_mode == "auto":
            return VisionProviderRegistry.from_settings(cfg, gateway=gateway), gateway
        vlm_model = str(cfg.VISION_QWEN_VLM_MODEL or cfg.MODEL_LLM_NAME or "qwen4-35b-a3b-fp8").strip()
        vlm_provider = QwenVlmFallbackProvider(
            base_url=base_url,
            api_key=api_key,
            model_name=vlm_model,
            model_ver=vlm_model,
            gateway=gateway,
        )
        if self._vision_mode == "mineru_vlm":
            mineru_model = str(cfg.VISION_MINERU_MODEL or "mineru2.5-pro-2605-1.2b").strip()
            mineru_provider = MinerUProvider(
                base_url=base_url,
                api_key=api_key,
                model_name=mineru_model,
                model_ver=mineru_model,
            )
            return VisionProviderRegistry(providers=[mineru_provider, vlm_provider]), gateway
        if self._vision_mode == "paddle_vlm":
            paddle_model = str(cfg.VISION_PADDLEOCR_MODEL or "paddleocr-vl-1.8").strip()
            paddle_provider = _PaddleOCRVlmChatProvider(gateway=gateway, model_name=paddle_model)
            return VisionProviderRegistry(providers=[paddle_provider, vlm_provider]), gateway
        raise ValueError(f"不支持的 vision_mode: {self._vision_mode}")

    async def parse_bytes(
        self,
        *,
        doc_id: str,
        filename: str,
        raw_bytes: bytes,
        vision_cassette: VisionCassette | None = None,
        ir_cache: IntermediateCache | None = None,
        hot_replay_from_ir: bool = False,
    ) -> CanonicalParseOutput:
        """按真实文件格式路由编译并执行入库流水线，支持实连视觉、视觉磁带回放与 IR 跳步热回放。"""
        doc_fmt = detect_document_format(filename, raw_bytes)
        pipeline_def, mime_type = _FORMAT_TO_PIPELINE.get(doc_fmt, (DEFAULT_TEXT_INGEST_PIPELINE, "text/plain"))
        doc_sha = hashlib.sha256(raw_bytes).hexdigest()
        source = SourceRef(
            filename=filename,
            mime_type=mime_type,
            sha256=doc_sha,
            size_bytes=len(raw_bytes),
            raw_bytes=raw_bytes,
            object_key=f"eval://{doc_id}",
        )

        async def _cassette_vision_resolver(page_no: int, img_bytes: bytes, img_mime: str) -> VisionResolvedPage | None:
            if vision_cassette is None:
                return None
            rec = await vision_cassette.resolve_page(page_no, img_bytes, img_mime)
            if rec is None:
                return None
            return _convert_cassette_payload_to_resolved_page(page_no, rec)

        vision_registry, gateway = self._build_live_vision_registry()
        try:
            handlers = build_ingest_handlers(
                doc_title=filename,
                tenant_id="eval_tenant",
                kb_id="eval_kb",
                doc_uid=doc_id,
                doc_version=1,
                build_uid=f"eval_{doc_sha[:12]}",
                vision_policy=self._vision_policy,
                vision_resolver=_cassette_vision_resolver if vision_cassette is not None else None,
                vision_registry=vision_registry,
            )

            if self._force_page_vision and doc_fmt == DocumentFormat.PDF:
                orig_pdf_decode = handlers["pdf.decode@1.0.0"]

                async def _forced_scan_pdf_decode(node_input: Any, params: dict[str, Any], context: dict[str, Any]) -> UnifiedDOM:
                    res = orig_pdf_decode(node_input, params, context)
                    decoded: UnifiedDOM = await res if inspect.isawaitable(res) else res
                    decoded.root_nodes = []
                    decoded.assets = {}
                    for page in decoded.pages:
                        page.raw_text = ""
                        page.visible_char_count = 0
                        page.is_scan_page = True
                        page.image_bytes = render_pdf_page_png(raw_bytes, page.page_no, dpi=150)
                        page.image_mime_type = "image/png"
                    return decoded

                handlers["pdf.decode@1.0.0"] = _forced_scan_pdf_decode

            exec_context: dict[str, Any] = {"vision_policy": self._vision_policy}
            stage_timings_ms: dict[str, float] = {}

            try:
                if hot_replay_from_ir and ir_cache is not None:
                    cached_ir = ir_cache.load(doc_sha, "post_front_ir")
                    if cached_ir is not None:
                        raw_dom = _deserialize_raw_ir(cached_ir, source=source)
                    else:
                        front_compiled = compile_pipeline(_build_front_pipeline_def(pipeline_def))
                        raw_dom, front_traces = await execute_pipeline(
                            compiled=front_compiled,
                            initial_input=source,
                            handlers=handlers,
                            context=exec_context,
                        )
                        for tr in front_traces:
                            stage_timings_ms[tr.node_id] = round(tr.duration_ms, 2)
                        ir_cache.save(doc_sha, "post_front_ir", _serialize_raw_ir(raw_dom))

                    down_compiled = compile_pipeline(_DOWNSTREAM_PIPELINE_DEF)
                    bundle, down_traces = await execute_pipeline(
                        compiled=down_compiled,
                        initial_input=raw_dom,
                        handlers=handlers,
                        context=exec_context,
                    )
                    for tr in down_traces:
                        stage_timings_ms[tr.node_id] = round(tr.duration_ms, 2)
                else:
                    compiled = compile_pipeline(pipeline_def)
                    bundle, traces = await execute_pipeline(
                        compiled=compiled,
                        initial_input=source,
                        handlers=handlers,
                        context=exec_context,
                    )
                    for tr in traces:
                        stage_timings_ms[tr.node_id] = round(tr.duration_ms, 2)
            except CustomException as exc:
                msg = f"[{exc.custom_code}] {exc.detail}"
                raise RuntimeError(msg) from exc

            dom: UnifiedDOM = bundle["dom"]
            chunks: list[ChunkRecord] = list(bundle["chunks"])
            return _extract_canonical_output(
                doc_id=doc_id,
                filename=filename,
                detected_format=doc_fmt.value,
                dom=dom,
                chunks=chunks,
                stage_timings_ms=stage_timings_ms,
            )
        finally:
            if vision_registry is not None:
                await vision_registry.aclose()
            if gateway is not None:
                await gateway.close()
