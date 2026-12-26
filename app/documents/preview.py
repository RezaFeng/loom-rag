# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 23:10:00
# @Author  : yangyuexiong
# @File    : preview.py
"""文档单页预览渲染器（支持缓存 PNG、进程内 PDFium 光栅化、可选 CLI 及 100% 离线确定性 SVG 回退）。"""

from __future__ import annotations

import hashlib
import html
import re
import shutil
import subprocess
import tempfile
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from app.documents.decoders import render_pdf_page_png

PNG_MAGIC = b"\x89PNG\r\n\x1a\n"
_DEFAULT_SVG_WIDTH = 840
_DEFAULT_SVG_HEIGHT = 1188
_DEFAULT_MAX_LINES = 28
_DEFAULT_MAX_COLS = 64
_XML10_ILLEGAL_CTRL_PATTERN = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f]")


def _sanitize_xml10_text(text: str) -> str:
    """移除 XML 1.0 非法控制字符（保留 TAB/LF/CR），防止 SVG 解析失败。"""
    if not text:
        return ""
    return _XML10_ILLEGAL_CTRL_PATTERN.sub("", text)


ExternalPngRenderer = Callable[[bytes, int, int], bytes | None]


@dataclass(frozen=True)
class RenderedPagePreview:
    """单页预览渲染产物（包含原始字节流、媒体类型、渲染源及确定性 ETag）。"""

    content: bytes
    media_type: str
    page_no: int
    renderer: str
    etag: str


def is_valid_png(data: bytes | None) -> bool:
    """校验字节流是否具备合法的 PNG 文件魔数头。"""
    return isinstance(data, bytes) and len(data) >= 16 and data.startswith(PNG_MAGIC)


def _compute_etag(content: bytes) -> str:
    """计算预览内容的确定性短 SHA-256 ETag。"""
    return hashlib.sha256(content).hexdigest()[:24]


def _char_display_width(ch: str) -> int:
    """粗略估算字符在等宽/中文混排下的视觉显示宽度（CJK 计 2 列，ASCII 计 1 列）。"""
    return 2 if ord(ch) > 0x7F else 1


def _truncate_by_cols(text: str, max_cols: int) -> str:
    """按视觉列宽截断单行文本并附加省略号。"""
    if max_cols < 4:
        return text[:max_cols]
    cols = 0
    out: list[str] = []
    for ch in text:
        w = _char_display_width(ch)
        if cols + w > max_cols - 3:
            out.append("...")
            return "".join(out)
        out.append(ch)
        cols += w
    return "".join(out)


def _wrap_text_lines(text: str, *, max_cols: int = _DEFAULT_MAX_COLS, max_lines: int = _DEFAULT_MAX_LINES) -> list[str]:
    """将多段页面文本按列宽整齐折行并限制最大行数，确保 SVG 版面不溢出。"""
    cleaned = text.replace("\r\n", "\n").replace("\r", "\n").strip()
    if not cleaned:
        return ["（该页暂无可提取正文摘要，可通过原件或视觉解析查看完整版面）"]

    wrapped: list[str] = []
    truncated = False

    for raw_line in cleaned.split("\n"):
        line = raw_line.strip()
        if not line:
            if wrapped and wrapped[-1] != "":
                wrapped.append("")
            if len(wrapped) >= max_lines:
                truncated = True
                break
            continue

        cur_chars: list[str] = []
        cur_cols = 0
        for ch in line:
            ch_w = _char_display_width(ch)
            if cur_cols + ch_w > max_cols and cur_chars:
                wrapped.append("".join(cur_chars))
                if len(wrapped) >= max_lines:
                    truncated = True
                    break
                cur_chars = [ch]
                cur_cols = ch_w
            else:
                cur_chars.append(ch)
                cur_cols += ch_w
        if truncated:
            break
        if cur_chars:
            wrapped.append("".join(cur_chars))
            if len(wrapped) >= max_lines:
                truncated = True
                break

    if truncated and wrapped:
        wrapped[-1] = _truncate_by_cols(wrapped[-1], max_cols)
    return wrapped[:max_lines]


def extract_page_excerpt_from_tree(
    tree_json: dict[str, Any] | None,
    page_no: int,
    *,
    max_chars: int = 1600,
) -> tuple[str, int | None]:
    """从文档导航 DOM 树 JSON 中提取指定页码的可见正文摘要与总页数估算。

    Args:
        tree_json: ``KbDocTree.tree_json`` 字典。
        page_no: 目标页码（1 基）。
        max_chars: 摘录字符上限。

    Returns:
        二元组 ``(excerpt_text, total_pages)``。
    """
    if not isinstance(tree_json, dict):
        return "", None

    fragments: list[str] = []
    max_seen_page = 0

    raw_probes = tree_json.get("page_probes")
    if isinstance(raw_probes, list):
        for probe in raw_probes:
            if isinstance(probe, dict):
                pno = int(probe.get("page_no") or 0)
                max_seen_page = max(max_seen_page, pno)

    def _walk(nodes: Any) -> None:
        nonlocal max_seen_page
        if not isinstance(nodes, list):
            return
        for node in nodes:
            if not isinstance(node, dict):
                continue
            node_page = int(node.get("page_no") or 0)
            if node_page > max_seen_page:
                max_seen_page = node_page
            layer = str(node.get("layer") or "BODY")
            if node_page == page_no and layer != "INVISIBLE":
                title = str(node.get("title") or "").strip()
                text = str(node.get("text") or "").strip()
                if node.get("kind") == "heading" and title:
                    fragments.append(title)
                elif text:
                    fragments.append(text)
                elif title:
                    fragments.append(title)
            _walk(node.get("children"))

    _walk(tree_json.get("root_nodes"))
    combined = "\n".join(fragments).strip()
    if len(combined) > max_chars:
        combined = combined[:max_chars].rstrip() + "..."
    total_pages = max_seen_page if max_seen_page > 0 else None
    return combined, total_pages


def render_pdf_page_via_cli(
    pdf_bytes: bytes,
    page_no: int,
    *,
    dpi: int = 144,
    timeout_seconds: float = 10.0,
) -> tuple[bytes, str] | None:
    """使用系统可选安装的 ``pdftoppm`` 或 ``pdfium_cli`` 将 PDF 指定页渲染为 PNG。

    未安装外部工具或输入非标准 PDF 字节流时静默返回 ``None``，不中断主流程。

    Args:
        pdf_bytes: PDF 原始字节流。
        page_no: 目标页码（1 基）。
        dpi: 渲染分辨率（DPI）。
        timeout_seconds: 子进程执行超时秒数。

    Returns:
        成功时返回 ``(png_bytes, tool_name)``，不可用或失败时返回 ``None``。
    """
    if page_no < 1 or not pdf_bytes or b"%PDF-" not in pdf_bytes[:1024]:
        return None

    pdftoppm_bin = shutil.which("pdftoppm")
    pdfium_bin = shutil.which("pdfium_cli") if pdftoppm_bin is None else None
    if pdftoppm_bin is None and pdfium_bin is None:
        return None

    safe_dpi = max(72, min(int(dpi), 300))
    with tempfile.TemporaryDirectory(prefix="loom_preview_") as tmp_dir:
        tmp_root = Path(tmp_dir)
        pdf_path = tmp_root / "source.pdf"
        pdf_path.write_bytes(pdf_bytes)

        if pdftoppm_bin is not None:
            out_prefix = tmp_root / "page"
            cmd = [
                pdftoppm_bin,
                "-png",
                "-r",
                str(safe_dpi),
                "-f",
                str(page_no),
                "-l",
                str(page_no),
                "-singlefile",
                str(pdf_path),
                str(out_prefix),
            ]
            try:
                completed = subprocess.run(  # noqa: S603
                    cmd,
                    check=False,
                    capture_output=True,
                    timeout=timeout_seconds,
                )
            except (OSError, subprocess.SubprocessError):
                return None
            out_png = tmp_root / "page.png"
            if completed.returncode == 0 and out_png.is_file():
                png_bytes = out_png.read_bytes()
                if is_valid_png(png_bytes):
                    return png_bytes, "pdftoppm"
            return None

        if pdfium_bin is not None:
            out_png = tmp_root / f"page_{page_no}.png"
            cmd = [
                pdfium_bin,
                "--page",
                str(page_no),
                "--dpi",
                str(safe_dpi),
                "--output",
                str(out_png),
                str(pdf_path),
            ]
            try:
                completed = subprocess.run(  # noqa: S603
                    cmd,
                    check=False,
                    capture_output=True,
                    timeout=timeout_seconds,
                )
            except (OSError, subprocess.SubprocessError):
                return None
            if completed.returncode == 0 and out_png.is_file():
                png_bytes = out_png.read_bytes()
                if is_valid_png(png_bytes):
                    return png_bytes, "pdfium"
    return None


def render_svg_page_preview(
    *,
    doc_title: str,
    page_no: int,
    excerpt: str = "",
    total_pages: int | None = None,
    width: int = _DEFAULT_SVG_WIDTH,
    height: int = _DEFAULT_SVG_HEIGHT,
) -> bytes:
    """生成 100% 离线、确定性的文档单页 ``image/svg+xml`` 预览图。

    Args:
        doc_title: 文档标题。
        page_no: 当前页码（1 基）。
        excerpt: 当前页正文文本摘录。
        total_pages: 可选文档总页数。
        width: 画布像素宽度。
        height: 画布像素高度。

    Returns:
        UTF-8 编码的合法 SVG 字节流。
    """
    cleaned_title = _sanitize_xml10_text(doc_title)
    safe_title = html.escape(_truncate_by_cols(cleaned_title.strip() or "Untitled Document", 54), quote=True)
    page_badge = f"Page {page_no} / {total_pages}" if total_pages is not None and total_pages >= page_no else f"Page {page_no}"
    safe_badge = html.escape(_sanitize_xml10_text(page_badge), quote=True)
    lines = _wrap_text_lines(_sanitize_xml10_text(excerpt))

    body_tspans: list[str] = []
    start_y = 168
    line_height = 32
    for idx, line in enumerate(lines):
        y_pos = start_y + idx * line_height
        if not line:
            continue
        escaped_line = html.escape(_sanitize_xml10_text(line), quote=True)
        body_tspans.append(
            f'  <text x="64" y="{y_pos}" font-family="Noto Sans CJK SC, PingFang SC, Microsoft YaHei, sans-serif" '
            f'font-size="16" fill="#1F2937">{escaped_line}</text>',
        )

    body_markup = "\n".join(body_tspans)
    svg = (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}">\n'
        '  <rect x="0" y="0" width="100%" height="100%" fill="#F8FAFC"/>\n'
        f'  <rect x="24" y="24" width="{width - 48}" height="{height - 48}" rx="12" fill="#FFFFFF" stroke="#CBD5E1" stroke-width="2"/>\n'
        f'  <rect x="24" y="24" width="{width - 48}" height="88" rx="12" fill="#0F172A"/>\n'
        f'  <rect x="24" y="96" width="{width - 48}" height="16" fill="#0F172A"/>\n'
        '  <text x="64" y="76" font-family="Noto Sans CJK SC, PingFang SC, Microsoft YaHei, sans-serif" '
        f'font-size="22" font-weight="600" fill="#F8FAFC">{safe_title}</text>\n'
        f'  <rect x="{width - 196}" y="46" width="132" height="38" rx="19" fill="#1E293B" stroke="#475569" stroke-width="1"/>\n'
        f'  <text x="{width - 130}" y="70" text-anchor="middle" '
        'font-family="ui-monospace, SFMono-Regular, Menlo, monospace" '
        f'font-size="14" font-weight="600" fill="#E2E8F0">{safe_badge}</text>\n'
        f"{body_markup}\n"
        f'  <line x1="64" y1="{height - 84}" x2="{width - 64}" y2="{height - 84}" stroke="#E2E8F0" stroke-width="1"/>\n'
        f'  <text x="64" y="{height - 54}" font-family="ui-monospace, SFMono-Regular, Menlo, monospace" '
        f'font-size="12" fill="#64748B">loom-rag offline page preview · {safe_badge}</text>\n'
        "</svg>\n"
    )
    return svg.encode("utf-8")


def render_page_preview(
    *,
    doc_title: str,
    page_no: int,
    excerpt: str = "",
    total_pages: int | None = None,
    cached_png: bytes | None = None,
    cached_source: str = "cache",
    raw_bytes: bytes | None = None,
    mime_type: str = "",
    enable_cli_renderer: bool = True,
    external_renderer: ExternalPngRenderer | None = None,
    dpi: int = 144,
) -> RenderedPagePreview:
    """按优先级渲染文档单页预览图（缓存 PNG -> 原图 PNG -> 外部适配器 -> CLI -> 离线 SVG）。

    Args:
        doc_title: 文档标题。
        page_no: 目标页码（1 基）。
        excerpt: 当前页正文文本摘录。
        total_pages: 可选文档总页数。
        cached_png: 可选已从 RustFS 或 DocPack 命中的 PNG 缓存字节流。
        cached_source: 缓存命中来源标识（如 ``rustfs_cache`` 或 ``docpack_cache``）。
        raw_bytes: 可选文档原始字节流（用于单页 PNG 原图或 PDF 光栅化）。
        mime_type: 文档 MIME 类型。
        enable_cli_renderer: 是否允许调用本机可选安装的 ``pdftoppm`` / ``pdfium_cli``。
        external_renderer: 可选注入的外部 PNG 渲染适配器回调 ``(raw_bytes, page_no, dpi) -> bytes | None``。
        dpi: PNG 光栅化分辨率。

    Returns:
        包含预览内容、媒体类型、渲染源与 ETag 的 ``RenderedPagePreview``。
    """
    if page_no < 1:
        raise ValueError("page_no 必须大于等于 1")

    if is_valid_png(cached_png):
        assert_bytes = cached_png if cached_png is not None else b""
        return RenderedPagePreview(
            content=assert_bytes,
            media_type="image/png",
            page_no=page_no,
            renderer=cached_source,
            etag=_compute_etag(assert_bytes),
        )

    if page_no == 1 and is_valid_png(raw_bytes):
        png_data = raw_bytes if raw_bytes is not None else b""
        return RenderedPagePreview(
            content=png_data,
            media_type="image/png",
            page_no=page_no,
            renderer="raw_image",
            etag=_compute_etag(png_data),
        )

    if external_renderer is not None and raw_bytes:
        rendered_png = external_renderer(raw_bytes, page_no, dpi)
        if is_valid_png(rendered_png) and rendered_png is not None:
            return RenderedPagePreview(
                content=rendered_png,
                media_type="image/png",
                page_no=page_no,
                renderer="external_renderer",
                etag=_compute_etag(rendered_png),
            )

    normalized_mime = mime_type.lower().strip()
    is_pdf = raw_bytes is not None and len(raw_bytes) > 0 and (normalized_mime == "application/pdf" or b"%PDF-" in raw_bytes[:1024])
    if is_pdf and raw_bytes is not None:
        try:
            pdfium_png = render_pdf_page_png(raw_bytes, page_no, dpi=dpi)
        except Exception:  # noqa: BLE001
            pdfium_png = None
        if is_valid_png(pdfium_png) and pdfium_png is not None:
            return RenderedPagePreview(
                content=pdfium_png,
                media_type="image/png",
                page_no=page_no,
                renderer="pypdfium2",
                etag=_compute_etag(pdfium_png),
            )

    if enable_cli_renderer and is_pdf and raw_bytes is not None:
        cli_result = render_pdf_page_via_cli(raw_bytes, page_no, dpi=dpi)
        if cli_result is not None:
            png_bytes, tool_name = cli_result
            return RenderedPagePreview(
                content=png_bytes,
                media_type="image/png",
                page_no=page_no,
                renderer=tool_name,
                etag=_compute_etag(png_bytes),
            )

    svg_bytes = render_svg_page_preview(
        doc_title=doc_title,
        page_no=page_no,
        excerpt=excerpt,
        total_pages=total_pages,
    )
    return RenderedPagePreview(
        content=svg_bytes,
        media_type="image/svg+xml",
        page_no=page_no,
        renderer="svg_fallback",
        etag=_compute_etag(svg_bytes),
    )


__all__ = [
    "PNG_MAGIC",
    "ExternalPngRenderer",
    "RenderedPagePreview",
    "extract_page_excerpt_from_tree",
    "is_valid_png",
    "render_page_preview",
    "render_pdf_page_via_cli",
    "render_svg_page_preview",
]
