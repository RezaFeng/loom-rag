# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:24:00
# @Author  : yangyuexiong
# @File    : dom_builder.py
"""统一文档结构（Unified DOM）解析器与结构修复器。"""

import re
from html import unescape
from typing import Any

from app.core.enums import BBoxPrecision, ContentLayer, TagDimension
from app.documents.precheck import probe_text_garbled
from app.pipelines.contracts import DOMNode, PageProbeReport, SourceRef, UnifiedDOM
from app.profiles.policies import extract_doc_series_metadata, extract_document_relations

_PDF_TJ_PATTERN = re.compile(rb"\((?P<text>(?:\\.|[^\\()])*)\)\s*Tj")
_PDF_TJ_ARRAY_PATTERN = re.compile(rb"\[(?P<array>[^\]]*)\]\s*TJ")
_PDF_INNER_STR_PATTERN = re.compile(rb"\((?P<text>(?:\\.|[^\\()])*)\)")

_HTML_TABLE_PATTERN = re.compile(r"<table\b[^>]*>(.*?)</table>", re.IGNORECASE | re.DOTALL)
_HTML_ROW_PATTERN = re.compile(r"<tr\b[^>]*>(.*?)</tr>", re.IGNORECASE | re.DOTALL)
_HTML_CELL_PATTERN = re.compile(r"<t[hd]\b[^>]*>(.*?)</t[hd]>", re.IGNORECASE | re.DOTALL)
_HTML_TAG_PATTERN = re.compile(r"<[^>]+>")

_MD_HEADING_PATTERN = re.compile(r"^(?P<hashes>#{1,6})\s+(?P<title>.+?)\s*$")
_CN_PART_CHAPTER_PATTERN = re.compile(r"^第[一二三四五六七八九十百千\d]+[篇章]\s*.*$")
_CN_SECTION_PATTERN = re.compile(r"^第[一二三四五六七八九十百千\d]+节\s*.*$")
_CN_CLAUSE_PATTERN = re.compile(r"^第[\d.一二三四五六七八九十百千]+条\s*.*$")
_NUM_CLAUSE_L3_PATTERN = re.compile(r"^\d+\.\d+\.\d+(?:\.\d+)*\s+\S+.*$")
_NUM_CLAUSE_L2_PATTERN = re.compile(r"^\d+\.\d+\s+\S+.*$")
_TABLE_SEP_PATTERN = re.compile(r"^\|?\s*:?-{2,}:?\s*(?:\|\s*:?-{2,}:?\s*)+\|?$")

_SPEC_TAG_PATTERN = re.compile(
    r"\b\d+(?:\.\d+)?\s*(?:TB|GB|MB|KB|ms|mm|cm|kg|Hz|MHz|GHz)\b|\bv\d+(?:\.\d+)*\b",
    re.IGNORECASE,
)
_TOKEN_ESTIMATE_PATTERN = re.compile(r"[\u4e00-\u9fff]|[A-Za-z0-9_./-]+")


def _unescape_pdf_literal(raw_fragment: bytes) -> str:
    """反转义 PDF 字面量字符串并按 UTF-8 解码。"""
    text = raw_fragment.decode("utf-8", errors="replace")
    replacements = (
        ("\\(", "("),
        ("\\)", ")"),
        ("\\\\", "\\"),
        ("\\n", "\n"),
        ("\\r", "\r"),
        ("\\t", "\t"),
    )
    for src, dst in replacements:
        text = text.replace(src, dst)
    return text


def _decode_pdf_bytes(raw_bytes: bytes) -> str:
    """从原生 PDF 文本流中提取页面文本及分页/扫描页标记。"""
    if b"---PAGE---" in raw_bytes or b"---SCAN_PAGE---" in raw_bytes:
        raw_text = raw_bytes.decode("utf-8", errors="replace")
        pages: list[str] = []
        for segment in raw_text.split("---PAGE---"):
            if "---SCAN_PAGE---" in segment:
                pages.append("---SCAN_PAGE---")
                continue
            seg_bytes = segment.encode("utf-8", errors="replace")
            extracted = _extract_pdf_tj_text(seg_bytes)
            pages.append(extracted if extracted else segment.strip())
        return "\n---PAGE---\n".join(pages)

    extracted = _extract_pdf_tj_text(raw_bytes)
    if extracted:
        return extracted
    return raw_bytes.decode("utf-8", errors="replace")


def _extract_pdf_tj_text(raw_bytes: bytes) -> str:
    """提取 PDF 字节流中的 Tj 与 TJ 文本算子内容。"""
    fragments: list[tuple[int, str]] = [(match.start(), _unescape_pdf_literal(match.group("text"))) for match in _PDF_TJ_PATTERN.finditer(raw_bytes)]
    for match in _PDF_TJ_ARRAY_PATTERN.finditer(raw_bytes):
        parts = [_unescape_pdf_literal(inner.group("text")) for inner in _PDF_INNER_STR_PATTERN.finditer(match.group("array"))]
        if parts:
            fragments.append((match.start(), "".join(parts)))
    fragments.sort(key=lambda item: item[0])
    return "\n".join(frag for _, frag in fragments if frag.strip())


def _convert_html_tables_to_markdown(text: str) -> str:
    """将文本中的 HTML 表格片段规范化为管道分隔表格行。"""
    if "<table" not in text.lower():
        return text

    def _replace_table(match: re.Match[str]) -> str:
        table_html = match.group(1)
        md_lines: list[str] = []
        for row_match in _HTML_ROW_PATTERN.finditer(table_html):
            cells: list[str] = []
            for cell_match in _HTML_CELL_PATTERN.finditer(row_match.group(1)):
                cell_text = unescape(_HTML_TAG_PATTERN.sub("", cell_match.group(1)))
                cells.append(" ".join(cell_text.split()))
            if cells:
                md_lines.append("| " + " | ".join(cells) + " |")
        return "\n" + "\n".join(md_lines) + "\n"

    return _HTML_TABLE_PATTERN.sub(_replace_table, text)


def _decode_source_text(source: SourceRef) -> str:
    """按 MIME 类型与文件头解码源文件为统一文本。"""
    normalized_mime = source.mime_type.lower().strip()
    if normalized_mime == "application/pdf" or source.raw_bytes.startswith(b"%PDF-"):
        decoded = _decode_pdf_bytes(source.raw_bytes)
    else:
        try:
            decoded = source.raw_bytes.decode("utf-8")
        except UnicodeDecodeError:
            decoded = source.raw_bytes.decode("gb18030", errors="replace")
    return _convert_html_tables_to_markdown(decoded)


def _detect_heading(line: str) -> tuple[int, str] | None:
    """识别 Markdown 标题及中英文规范条款标题，返回 ``(level, title)``。"""
    md_match = _MD_HEADING_PATTERN.match(line)
    if md_match is not None:
        return len(md_match.group("hashes")), md_match.group("title").strip()

    if len(line) <= 80:
        if _CN_PART_CHAPTER_PATTERN.match(line):
            return 1, line
        if _CN_SECTION_PATTERN.match(line):
            return 2, line
        if _CN_CLAUSE_PATTERN.match(line):
            return 3, line
        if _NUM_CLAUSE_L3_PATTERN.match(line):
            return 3, line
        if _NUM_CLAUSE_L2_PATTERN.match(line):
            return 2, line

    return None


def _parse_table_row(line: str) -> list[str]:
    """解析单行管道分隔表格为单元格列表。"""
    stripped = line.strip()
    if stripped.startswith("|"):
        stripped = stripped[1:]
    if stripped.endswith("|"):
        stripped = stripped[:-1]
    return [cell.strip() for cell in stripped.split("|")]


def _split_kv_header_and_detail(
    rows: list[list[str]],
) -> tuple[dict[str, str] | None, list[list[str]]]:
    """检测结构化表单的 KV 表头与多列明细表变点并解耦。

    当表格顶部为连续的 2 列 ``Key | Value`` 行，其后紧跟至少 2 行
    ``>= 3`` 列明细行时，将顶部 KV 行抽取为 ``kv_header`` 字典并挂载到明细表节点。

    Args:
        rows: 原始解析出的二维表格行。

    Returns:
        二元组 ``(kv_header, detail_rows)``。
    """
    kv_end = 0
    for row in rows:
        if len(row) == 2 and row[0].strip():
            kv_end += 1
        else:
            break

    remaining = rows[kv_end:]
    if kv_end >= 1 and len(remaining) >= 2 and all(len(row) >= 3 for row in remaining):
        kv_header: dict[str, str] = {}
        for key, value in rows[:kv_end]:
            clean_key = key.strip().rstrip(":：")
            if clean_key:
                kv_header[clean_key] = value.strip()
        return kv_header, remaining

    return None, rows


def _extract_rule_tags(
    doc_title: str,
    full_text: str,
    std_series_key: str | None,
) -> dict[str, list[str]]:
    """基于零预置行业词表的通用规则提取五维文档标签。"""
    tags: dict[str, list[str]] = {}

    doc_types: list[str] = []
    if any(kw in full_text for kw in ("修订单", "局部修订", "补遗")):
        doc_types.append("修订单")
    elif any(kw in full_text for kw in ("检测报告", "测试报告", "审计报告")):
        doc_types.append("检测报告")
    elif any(kw in doc_title or kw in full_text[:300] for kw in ("操作手册", "作业指导书", "SOP")):
        doc_types.append("操作手册")
    elif any(kw in doc_title or kw in full_text[:300] for kw in ("管理规范", "管理制度", "政策")):
        doc_types.append("管理制度")
    elif std_series_key is not None:
        doc_types.append("技术标准")
    else:
        doc_types.append("技术文档")
    tags[TagDimension.DOC_TYPE.value] = doc_types

    spec_params: list[str] = []
    for match in _SPEC_TAG_PATTERN.finditer(full_text):
        normalized = re.sub(r"\s+", "", match.group(0))
        if normalized not in spec_params:
            spec_params.append(normalized)
    if spec_params:
        tags[TagDimension.SPEC_PARAM.value] = spec_params

    org_domains: list[str] = []
    for kw in ("信息安全", "数据合规", "质量管理", "运维管理", "财务内控", "研发工程"):
        if kw in full_text and kw not in org_domains:
            org_domains.append(kw)
    if org_domains:
        tags[TagDimension.ORG_DOMAIN.value] = org_domains

    return tags


def _estimate_tokens(text: str) -> int:
    """估算文本 Token 数量。"""
    return len(_TOKEN_ESTIMATE_PATTERN.findall(text))


def build_unified_dom(
    source: SourceRef,
    doc_title: str | None = None,
    allow_partial_vision: bool = False,
) -> UnifiedDOM:
    """将源文档解码并构建为统一文档结构（Unified DOM）。

    支持 Markdown、TXT、HTML/Markdown 表格及原生 PDF 文本流，构建自然层级条款树，
    处理 ``---PAGE---`` 分页与 ``---SCAN_PAGE---`` 扫描页占位，识别 KV 表头与明细表变点，
    并执行逐页乱码探针、标准元数据/关系抽取及五维规则打标。

    Args:
        source: 只读源文件引用。
        doc_title: 可选文档标题，缺省时从首个一级标题或文件名推导。
        allow_partial_vision: 为 ``True`` 时在扫描页位置插入 ``NodeVisionSkip`` 占位并记录告警。

    Returns:
        构建完成的 ``UnifiedDOM`` 对象。
    """
    decoded_text = _decode_source_text(source)
    pages = decoded_text.split("---PAGE---")

    root_nodes: list[DOMNode] = []
    heading_stack: list[DOMNode] = []
    page_probes: list[PageProbeReport] = []
    warnings: list[dict[str, Any]] = []
    node_counter = 0
    inferred_title = doc_title

    def _next_node_id() -> str:
        nonlocal node_counter
        node_counter += 1
        return f"n{node_counter}"

    def _attach_node(node: DOMNode) -> None:
        if heading_stack:
            parent = heading_stack[-1]
            node.parent_id = parent.node_id
            parent.children.append(node)
        else:
            node.parent_id = None
            root_nodes.append(node)

    for page_index, raw_page in enumerate(pages, start=1):
        page_text = raw_page.strip()
        if "---SCAN_PAGE---" in page_text:
            page_probes.append(
                PageProbeReport(
                    page_no=page_index,
                    visible_chars=0,
                    bad_char_ratio=0.0,
                    cjk_coverage=1.0,
                    is_garbled=False,
                    needs_vision=True,
                    has_red_seal=False,
                ),
            )
            if allow_partial_vision:
                skip_node = DOMNode(
                    node_id=_next_node_id(),
                    parent_id=None,
                    kind="NodeVisionSkip",
                    title=f"第{page_index}页扫描页占位",
                    text=f"[第{page_index}页为扫描页，当前无可用视觉解析服务，已跳过该页识别]",
                    level=1,
                    layer=ContentLayer.BODY,
                    page_no=page_index,
                    precision=BBoxPrecision.PAGE_ANCHOR,
                )
                _attach_node(skip_node)
                warnings.append(
                    {
                        "code": "VISION_SKIP_PAGE",
                        "page_no": page_index,
                        "node_id": skip_node.node_id,
                        "message": f"第 {page_index} 页为扫描页，已插入 NodeVisionSkip 占位符",
                    },
                )
            continue

        is_garbled, bad_ratio, cjk_cov = probe_text_garbled(page_text)
        visible_chars = len(re.sub(r"\s+", "", page_text))
        page_probes.append(
            PageProbeReport(
                page_no=page_index,
                visible_chars=visible_chars,
                bad_char_ratio=bad_ratio,
                cjk_coverage=cjk_cov,
                is_garbled=is_garbled,
                needs_vision=is_garbled,
                has_red_seal=False,
            ),
        )
        if is_garbled:
            warnings.append(
                {
                    "code": "GARBLED_TEXT_DETECTED",
                    "page_no": page_index,
                    "bad_char_ratio": bad_ratio,
                    "cjk_coverage": cjk_cov,
                    "message": f"第 {page_index} 页检测到乱码特征，建议启用视觉 OCR 复核",
                },
            )

        lines = page_text.splitlines()
        idx = 0
        paragraph_buffer: list[str] = []

        def _flush_paragraph(buf: list[str], current_page: int) -> None:
            if not buf:
                return
            merged = "\n".join(buf).strip()
            buf.clear()
            if not merged:
                return
            para_node = DOMNode(
                node_id=_next_node_id(),
                parent_id=None,
                kind="paragraph",
                title="",
                text=merged,
                level=(heading_stack[-1].level + 1) if heading_stack else 1,
                layer=ContentLayer.BODY,
                page_no=current_page,
                precision=BBoxPrecision.EXACT_ELEMENT,
            )
            _attach_node(para_node)

        while idx < len(lines):
            stripped = lines[idx].strip()
            if not stripped:
                _flush_paragraph(paragraph_buffer, page_index)
                idx += 1
                continue

            if "|" in stripped and stripped.count("|") >= 2:
                _flush_paragraph(paragraph_buffer, page_index)
                raw_table_rows: list[list[str]] = []
                while idx < len(lines):
                    row_line = lines[idx].strip()
                    if not row_line or "|" not in row_line:
                        break
                    if not _TABLE_SEP_PATTERN.match(row_line):
                        parsed_row = _parse_table_row(row_line)
                        if any(cell for cell in parsed_row):
                            raw_table_rows.append(parsed_row)
                    idx += 1

                if raw_table_rows:
                    kv_header, detail_rows = _split_kv_header_and_detail(raw_table_rows)
                    table_text = "\n".join(" | ".join(row) for row in detail_rows)
                    table_node = DOMNode(
                        node_id=_next_node_id(),
                        parent_id=None,
                        kind="table",
                        title=heading_stack[-1].title if heading_stack else "表格",
                        text=table_text,
                        level=(heading_stack[-1].level + 1) if heading_stack else 1,
                        layer=ContentLayer.BODY,
                        page_no=page_index,
                        precision=BBoxPrecision.EXACT_ELEMENT,
                        table_rows=detail_rows,
                        kv_header=kv_header,
                    )
                    _attach_node(table_node)
                continue

            heading_info = _detect_heading(stripped)
            if heading_info is not None:
                _flush_paragraph(paragraph_buffer, page_index)
                level, heading_title = heading_info
                if inferred_title is None and level == 1:
                    inferred_title = heading_title
                while heading_stack and heading_stack[-1].level >= level:
                    heading_stack.pop()
                heading_node = DOMNode(
                    node_id=_next_node_id(),
                    parent_id=None,
                    kind="heading",
                    title=heading_title,
                    text="",
                    level=level,
                    layer=ContentLayer.BODY,
                    page_no=page_index,
                    precision=BBoxPrecision.EXACT_ELEMENT,
                )
                _attach_node(heading_node)
                heading_stack.append(heading_node)
                idx += 1
                continue

            paragraph_buffer.append(stripped)
            idx += 1

        _flush_paragraph(paragraph_buffer, page_index)

    final_title = inferred_title or source.filename or "未命名文档"
    metadata_text = f"{final_title}\n{decoded_text}"
    std_series_key, std_year, is_draft = extract_doc_series_metadata(metadata_text)
    relations = extract_document_relations(decoded_text, std_series_key, std_year)
    tags = _extract_rule_tags(final_title, decoded_text, std_series_key)
    total_tokens = _estimate_tokens(decoded_text)

    return UnifiedDOM(
        doc_title=final_title,
        std_series_key=std_series_key,
        std_year=std_year,
        is_draft=is_draft,
        root_nodes=root_nodes,
        relations=relations,
        tags=tags,
        page_probes=page_probes,
        warnings=warnings,
        total_tokens=total_tokens,
    )


__all__ = [
    "build_unified_dom",
]
