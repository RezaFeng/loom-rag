# -*- coding: utf-8 -*-
"""单文件离线 2D 画框 HTML 诊断报告生成器（零外部 CDN、零业务依赖）。"""

from __future__ import annotations

import base64
import html
import io
from typing import Any

import pypdfium2
from PIL import Image

from tools.parsing_eval.schema import CanonicalParseOutput, DocumentEvalScore, EvalLayoutBox

_KIND_COLORS: dict[str, str] = {
    "heading": "#2563eb",
    "table": "#16a34a",
    "figure": "#ea580c",
    "caption": "#d97706",
    "furniture": "#6b7280",
    "notes": "#7c3aed",
    "paragraph": "#0f172a",
}


def _render_pages_as_data_uris(
    raw_bytes: bytes | None,
    detected_format: str,
    *,
    max_pages: int = 12,
    render_scale: float = 1.5,
) -> dict[int, tuple[str, int, int]]:
    """将 PDF 或图像原件渲染为内嵌 ``data:image/webp;base64,...`` 字典（页码从 1 开始）。"""
    if not raw_bytes:
        return {}
    rendered: dict[int, tuple[str, int, int]] = {}
    fmt = detected_format.lower()

    if fmt == "pdf" or raw_bytes[:5] == b"%PDF-":
        pdf_doc = pypdfium2.PdfDocument(raw_bytes)
        try:
            total = min(len(pdf_doc), max(1, max_pages))
            for idx in range(total):
                page = pdf_doc[idx]
                try:
                    bitmap = page.render(scale=render_scale)
                    pil_img = bitmap.to_pil()
                    buf = io.BytesIO()
                    pil_img.save(buf, format="WEBP", quality=78)
                    b64 = base64.b64encode(buf.getvalue()).decode("ascii")
                    rendered[idx + 1] = (f"data:image/webp;base64,{b64}", pil_img.width, pil_img.height)
                finally:
                    page.close()
        finally:
            pdf_doc.close()
        return rendered

    if fmt in {"png", "jpeg", "jpg", "tiff", "gif", "webp"}:
        with Image.open(io.BytesIO(raw_bytes)) as img:
            rgb = img.convert("RGB")
            buf = io.BytesIO()
            rgb.save(buf, format="WEBP", quality=80)
            b64 = base64.b64encode(buf.getvalue()).decode("ascii")
            rendered[1] = (f"data:image/webp;base64,{b64}", rgb.width, rgb.height)
    return rendered


def _render_svg_overlay(boxes: list[EvalLayoutBox]) -> str:
    """将归一化 [0..1000] 坐标框渲染为 SVG 叠加层（带类型配色与阅读顺序编号）。"""
    elems: list[str] = []
    for box in boxes:
        x0, y0, x1, y1 = box.bbox
        w = max(2, x1 - x0)
        h = max(2, y1 - y0)
        color = _KIND_COLORS.get(box.kind, "#334155")
        tip = html.escape(f"#{box.order} [{box.kind}/{box.precision}] {box.text[:120]}")
        elems.append(
            f"<g><title>{tip}</title>"
            f'<rect x="{x0}" y="{y0}" width="{w}" height="{h}" '
            f'fill="{color}" fill-opacity="0.10" stroke="{color}" stroke-width="2.2" />'
            f'<rect x="{x0}" y="{max(0, y0 - 16)}" width="36" height="16" fill="{color}" fill-opacity="0.88" rx="2" />'
            f'<text x="{x0 + 3}" y="{max(12, y0 - 4)}" fill="#ffffff" font-size="11" font-family="monospace">#{box.order}</text>'
            f"</g>",
        )
    return '<svg class="bbox-svg" viewBox="0 0 1000 1000" preserveAspectRatio="none">' + "".join(elems) + "</svg>"


def _render_metrics_bar(score: DocumentEvalScore | None) -> str:
    """渲染单文档四维指标概览卡片条。"""
    if score is None:
        return ""
    items: list[tuple[str, str]] = [
        ("格式", score.detected_format),
        ("页数", str(score.page_count)),
        ("标题", str(score.heading_count)),
        ("表格", str(score.table_count)),
        ("切片", str(score.chunk_count)),
        ("耗时", f"{score.elapsed_ms:.1f} ms"),
        ("文本 NED", f"{score.text_ned:.4f}" if score.text_ned is not None else "-"),
        ("目录 F1", f"{score.outline_f1:.4f}" if score.outline_f1 is not None else "-"),
        ("目录 TEDS", f"{score.outline_teds:.4f}" if score.outline_teds is not None else "-"),
        ("表格结构 TEDS", f"{score.table_teds_struct:.4f}" if score.table_teds_struct is not None else "-"),
        ("表格全文 TEDS", f"{score.table_teds_full:.4f}" if score.table_teds_full is not None else "-"),
        ("切块契约分", f"{score.chunk_contract_score:.4f}"),
        ("精确框占比", f"{score.exact_bbox_ratio:.2%}"),
        ("乱码命中", str(score.garbled_hits)),
    ]
    cards = "".join(
        f'<div class="metric-card"><div class="metric-k">{html.escape(k)}</div><div class="metric-v">{html.escape(v)}</div></div>' for k, v in items
    )
    return f'<section class="metrics-grid">{cards}</section>'


def render_visual_diagnostic_html(
    output: CanonicalParseOutput,
    raw_bytes: bytes | None = None,
    *,
    score: DocumentEvalScore | None = None,
    snapshot_diff: str = "",
    max_pages: int = 12,
) -> str:
    """生成单文件零外链离线 2D 视觉诊断 HTML。

    左侧展示原件渲染页与 SVG 彩色 BBox 叠加框，右侧展示目录树、HTML 合并表格、切块列表与 Diff。
    """
    rendered_pages = _render_pages_as_data_uris(raw_bytes, output.detected_format, max_pages=max_pages)
    boxes_by_page: dict[int, list[EvalLayoutBox]] = {}
    for box in output.boxes:
        boxes_by_page.setdefault(box.page_no, []).append(box)

    page_cards: list[str] = []
    if rendered_pages:
        for page_no, (data_uri, width, height) in sorted(rendered_pages.items()):
            svg = _render_svg_overlay(boxes_by_page.get(page_no, []))
            page_cards.append(
                f'<div class="page-frame">'
                f'<div class="page-title">第 {page_no} 页 ({width}x{height}px, 框数={len(boxes_by_page.get(page_no, []))})</div>'
                f'<div class="page-canvas">'
                f'<img src="{data_uri}" alt="page-{page_no}" />'
                f"{svg}"
                f"</div></div>",
            )
    else:
        page_cards.append(
            '<div class="empty-note">当前文档为非 PDF/图像格式（如 Office/表格/文本），左侧无位图画布；可在右侧直接核对目录树、HTML 表格、切块与 Diff。</div>',
        )

    outline_html = (
        "".join(
            f'<div class="outline-row" style="padding-left:{max(0, node.level - 1) * 16}px">'
            f'<span class="badge">L{node.level}</span> '
            f'<span class="pg">p.{node.page_no}</span> '
            f"{html.escape(node.title)}</div>"
            for node in output.outline
        )
        or '<div class="empty-note">未提取到目录标题</div>'
    )

    tables_html = (
        "".join(
            f'<div class="table-card">'
            f'<div class="sub-hdr">表 #{idx} · 第 {tbl.page_no} 页 · {tbl.rows}x{tbl.cols} {html.escape(tbl.title)}</div>'
            f'<div class="table-wrap">{tbl.html}</div></div>'
            for idx, tbl in enumerate(output.tables)
        )
        or '<div class="empty-note">无结构化表格</div>'
    )

    chunks_html = (
        "".join(
            f'<div class="chunk-card">'
            f'<div class="sub-hdr">#{chk.index:04d} · {chk.token_count} tok · p.{chk.page_start} · {html.escape(chk.precision)} '
            f"· bbox={list(chk.bbox)} · {html.escape(chk.heading_path or '(root)')}</div>"
            f"<pre>{html.escape(chk.raw_text or chk.text)}</pre></div>"
            for chk in output.chunks[:200]
        )
        or '<div class="empty-note">无切块输出</div>'
    )

    diff_block = f'<section class="panel"><h3>快照 Diff</h3><pre class="diff-box">{html.escape(snapshot_diff)}</pre></section>' if snapshot_diff.strip() else ""

    legend = "".join(f'<span class="legend-item"><i style="background:{color}"></i>{html.escape(kind)}</span>' for kind, color in _KIND_COLORS.items())

    title_esc = html.escape(f"{output.doc_id} · {output.filename}")
    warnings_list = "".join(f"<li>{html.escape(w)}</li>" for w in output.warnings)
    warnings_html = f'<section class="panel"><h3>告警 ({len(output.warnings)})</h3><ul>{warnings_list}</ul></section>' if output.warnings else ""

    css = (
        "*{box-sizing:border-box}body{margin:0;font-family:system-ui,-apple-system,sans-serif;background:#f8fafc;color:#0f172a}"
        "header{background:#0f172a;color:#fff;padding:12px 20px;display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:8px}"
        ".legend{display:flex;gap:10px;font-size:12px}.legend-item{display:inline-flex;align-items:center;gap:4px}"
        ".legend-item i{display:inline-block;width:10px;height:10px;border-radius:2px}"
        ".metrics-grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(125px,1fr));gap:8px;"
        "padding:12px 20px;background:#fff;border-bottom:1px solid #e2e8f0}"
        ".metric-card{background:#f1f5f9;border-radius:6px;padding:6px 10px}.metric-k{font-size:11px;color:#475569}.metric-v{font-size:15px;font-weight:600}"
        ".split{display:grid;grid-template-columns:1fr 1fr;gap:16px;padding:16px 20px;align-items:start}"
        "@media(max-width:1080px){.split{grid-template-columns:1fr}}"
        ".page-frame{background:#fff;border:1px solid #cbd5e1;border-radius:8px;margin-bottom:16px;overflow:hidden}"
        ".page-title{padding:6px 12px;background:#e2e8f0;font-size:12px;font-weight:600}"
        ".page-canvas{position:relative;width:100%}.page-canvas img{display:block;width:100%;height:auto}"
        ".bbox-svg{position:absolute;inset:0;width:100%;height:100%;pointer-events:auto}"
        ".panel{background:#fff;border:1px solid #cbd5e1;border-radius:8px;padding:12px;margin-bottom:14px}"
        ".panel h3{margin:0 0 10px;font-size:14px;border-bottom:1px solid #e2e8f0;padding-bottom:6px}"
        ".outline-row{font-size:13px;padding:3px 0;border-bottom:1px dashed #f1f5f9}"
        ".badge{background:#dbeafe;color:#1d4ed8;padding:1px 5px;border-radius:4px;font-size:11px}"
        ".pg{color:#64748b;font-size:11px;margin:0 4px}.table-card,.chunk-card{border:1px solid #e2e8f0;border-radius:6px;margin-bottom:10px;overflow:hidden}"
        ".sub-hdr{background:#f8fafc;padding:5px 10px;font-size:12px;color:#334155;border-bottom:1px solid #e2e8f0}"
        ".table-wrap{overflow:auto;padding:8px}.table-wrap table{border-collapse:collapse;width:100%;font-size:12px}"
        ".table-wrap td,.table-wrap th{border:1px solid #94a3b8;padding:4px 6px;vertical-align:top}"
        ".chunk-card pre,.diff-box{margin:0;padding:8px 10px;font-size:12px;white-space:pre-wrap;"
        "word-break:break-word;max-height:240px;overflow:auto;background:#fff}"
        ".empty-note{padding:14px;color:#64748b;font-size:13px;background:#f8fafc;border-radius:6px}"
    )

    return (
        '<!DOCTYPE html><html lang="zh-CN"><head><meta charset="utf-8"/>'
        f"<title>解析诊断 · {title_esc}</title><style>{css}</style></head><body>"
        f'<header><div><strong>解析 2D 诊断报告</strong> · {title_esc}</div><div class="legend">{legend}</div></header>'
        f"{_render_metrics_bar(score)}"
        '<main class="split">'
        f'<div class="col-left">{"".join(page_cards)}</div>'
        f'<div class="col-right">'
        f'<section class="panel"><h3>目录树 ({len(output.outline)})</h3>{outline_html}</section>'
        f'<section class="panel"><h3>HTML 表格 ({len(output.tables)})</h3>{tables_html}</section>'
        f"{diff_block}"
        f'<section class="panel"><h3>切块预览 (显示前 {min(len(output.chunks), 200)} / 共 {len(output.chunks)})</h3>{chunks_html}</section>'
        f"{warnings_html}"
        "</div></main></body></html>"
    )


def build_index_html(report_dict: dict[str, Any], html_links: dict[str, str]) -> str:
    """生成批量评测总览索引页（零外链）。"""
    rows: list[str] = []
    for doc in report_dict.get("documents") or []:
        doc_id = str(doc.get("doc_id") or "")
        link = html_links.get(doc_id)
        name_cell = f'<a href="{html.escape(link)}">{html.escape(doc_id)}</a>' if link else html.escape(doc_id)
        rows.append(
            "<tr>"
            f"<td>{name_cell}</td>"
            f"<td>{html.escape(str(doc.get('dataset') or ''))}</td>"
            f"<td>{html.escape(str(doc.get('detected_format') or ''))}</td>"
            f"<td>{doc.get('page_count', 0)}</td>"
            f"<td>{doc.get('heading_count', 0)}</td>"
            f"<td>{doc.get('table_count', 0)}</td>"
            f"<td>{doc.get('chunk_count', 0)}</td>"
            f"<td>{doc.get('text_ned') if doc.get('text_ned') is not None else '-'}</td>"
            f"<td>{doc.get('outline_f1') if doc.get('outline_f1') is not None else '-'}</td>"
            f"<td>{doc.get('outline_teds') if doc.get('outline_teds') is not None else '-'}</td>"
            f"<td>{doc.get('table_teds_struct') if doc.get('table_teds_struct') is not None else '-'}</td>"
            f"<td>{doc.get('table_teds_full') if doc.get('table_teds_full') is not None else '-'}</td>"
            f"<td>{doc.get('chunk_contract_score', 0.0)}</td>"
            f"<td>{doc.get('elapsed_ms', 0.0)}</td>"
            "</tr>",
        )
    css = (
        "body{font-family:system-ui,-apple-system,sans-serif;margin:20px;background:#f8fafc;color:#0f172a}"
        "table{border-collapse:collapse;width:100%;background:#fff;font-size:13px}"
        "th,td{border:1px solid #cbd5e1;padding:6px 8px;text-align:left}th{background:#e2e8f0}"
    )
    return (
        '<!DOCTYPE html><html lang="zh-CN"><head><meta charset="utf-8"/><title>文档解析评测总览</title>'
        f"<style>{css}</style></head><body><h2>文档解析评测总览</h2>"
        "<table><thead><tr><th>文档 ID</th><th>数据集</th><th>格式</th><th>页数</th><th>标题</th><th>表格</th>"
        "<th>切块</th><th>文本 NED</th><th>目录 F1</th><th>目录 TEDS</th><th>表结构 TEDS</th><th>表全文 TEDS</th>"
        "<th>切块分</th><th>耗时 ms</th></tr></thead>"
        f"<tbody>{''.join(rows)}</tbody></table></body></html>"
    )
