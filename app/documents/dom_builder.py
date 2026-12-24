# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 18:14:00
# @Author  : yangyuexiong
# @File    : dom_builder.py
"""统一文档结构（Unified DOM）多格式解析器与五层结构构建器。"""

import re
from typing import Any

from app.core.enums import BBoxPrecision, ContentLayer, TagDimension
from app.documents.decoders import DecodedBlock, DocumentFormat, decode_document
from app.documents.precheck import probe_text_garbled
from app.pipelines.contracts import DOMNode, PageProbeReport, SourceRef, UnifiedDOM
from app.profiles.policies import extract_doc_series_metadata, extract_document_relations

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
    vision_texts: dict[int, str] | None = None,
) -> UnifiedDOM:
    """将多格式源文档解码并构建为五层统一文档结构（Unified DOM）。

    通过 ``app.documents.decoders`` 支持 DOCX、XLSX、PPTX、OFD、HTML、CSV、PDF、
    Markdown 与纯文本解码，构建自然层级条款树，保留 ``ContentLayer.INVISIBLE``（PDF 3/7 Tr）
    与 ``ContentLayer.NOTES``（PPTX 演讲备注）隔离层，处理扫描页占位或 ``vision_texts``
    OCR 结果注入，并执行逐页乱码探针、标准元数据/关系抽取及五维规则打标。

    Args:
        source: 只读源文件引用。
        doc_title: 可选文档标题，缺省时从首个一级标题或文件名推导。
        allow_partial_vision: 为 ``True`` 时在无 OCR 的扫描页位置插入 ``NodeVisionSkip`` 占位并记录告警。
        vision_texts: 可选页码（1 基）到视觉 OCR 文本的映射，用于为扫描页或乱码页注入正文内容。

    Returns:
        构建完成的 ``UnifiedDOM`` 对象。
    """
    decoded = decode_document(source.filename, source.raw_bytes, mime_type=source.mime_type)

    root_nodes: list[DOMNode] = []
    heading_stack: list[DOMNode] = []
    page_probes: list[PageProbeReport] = []
    warnings: list[dict[str, Any]] = list(decoded.warnings)
    body_text_parts: list[str] = []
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

    def _push_heading(level: int, heading_title: str, page_no: int) -> None:
        nonlocal inferred_title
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
            page_no=page_no,
            precision=BBoxPrecision.EXACT_ELEMENT,
        )
        _attach_node(heading_node)
        heading_stack.append(heading_node)

    def _attach_table(raw_table_rows: list[list[str]], page_no: int, explicit_title: str = "") -> None:
        if not raw_table_rows:
            return
        kv_header, detail_rows = _split_kv_header_and_detail(raw_table_rows)
        table_text = "\n".join(" | ".join(row) for row in detail_rows)
        fallback_title = heading_stack[-1].title if heading_stack else "表格"
        table_node = DOMNode(
            node_id=_next_node_id(),
            parent_id=None,
            kind="table",
            title=explicit_title or fallback_title,
            text=table_text,
            level=(heading_stack[-1].level + 1) if heading_stack else 1,
            layer=ContentLayer.BODY,
            page_no=page_no,
            precision=BBoxPrecision.EXACT_ELEMENT,
            table_rows=detail_rows,
            kv_header=kv_header,
        )
        _attach_node(table_node)

    def _attach_paragraph(text: str, page_no: int) -> None:
        cleaned = text.strip()
        if not cleaned:
            return
        para_node = DOMNode(
            node_id=_next_node_id(),
            parent_id=None,
            kind="paragraph",
            title="",
            text=cleaned,
            level=(heading_stack[-1].level + 1) if heading_stack else 1,
            layer=ContentLayer.BODY,
            page_no=page_no,
            precision=BBoxPrecision.EXACT_ELEMENT,
        )
        _attach_node(para_node)

    def _parse_lines_into_dom(page_text: str, page_no: int) -> None:
        lines = page_text.splitlines()
        idx = 0
        paragraph_buffer: list[str] = []

        def _flush_paragraph() -> None:
            if not paragraph_buffer:
                return
            merged = "\n".join(paragraph_buffer).strip()
            paragraph_buffer.clear()
            if merged:
                _attach_paragraph(merged, page_no)

        while idx < len(lines):
            stripped = lines[idx].strip()
            if not stripped:
                _flush_paragraph()
                idx += 1
                continue

            if "|" in stripped and stripped.count("|") >= 2:
                _flush_paragraph()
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
                _attach_table(raw_table_rows, page_no)
                continue

            heading_info = _detect_heading(stripped)
            if heading_info is not None:
                _flush_paragraph()
                level, heading_title = heading_info
                _push_heading(level, heading_title, page_no)
                idx += 1
                continue

            paragraph_buffer.append(stripped)
            idx += 1

        _flush_paragraph()

    def _attach_structured_blocks(blocks: list[DecodedBlock], page_no: int) -> None:
        for block in blocks:
            if block.kind == "heading":
                heading_title = (block.title or block.text).strip()
                if heading_title:
                    _push_heading(block.level, heading_title, page_no)
            elif block.kind == "table" and block.table_rows:
                _attach_table(block.table_rows, page_no, explicit_title=block.title)
            else:
                para_text = block.text.strip()
                if not para_text:
                    continue
                if "\n" not in para_text:
                    heading_info = _detect_heading(para_text)
                    if heading_info is not None:
                        _push_heading(heading_info[0], heading_info[1], page_no)
                        continue
                _attach_paragraph(para_text, page_no)

    for page in decoded.pages:
        page_index = page.page_no
        ocr_text = vision_texts.get(page_index, "").strip() if vision_texts else ""

        if page.is_scan_page:
            if ocr_text:
                is_garbled, bad_ratio, cjk_cov = probe_text_garbled(ocr_text)
                visible_chars = len(re.sub(r"\s+", "", ocr_text))
                page_probes.append(
                    PageProbeReport(
                        page_no=page_index,
                        visible_chars=visible_chars,
                        bad_char_ratio=bad_ratio,
                        cjk_coverage=cjk_cov,
                        is_garbled=is_garbled,
                        needs_vision=is_garbled,
                        has_red_seal=page.has_red_seal,
                    ),
                )
                body_text_parts.append(ocr_text)
                _parse_lines_into_dom(ocr_text, page_index)
            else:
                page_probes.append(
                    PageProbeReport(
                        page_no=page_index,
                        visible_chars=0,
                        bad_char_ratio=0.0,
                        cjk_coverage=1.0,
                        is_garbled=False,
                        needs_vision=True,
                        has_red_seal=page.has_red_seal,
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
        else:
            page_text = page.raw_text
            is_garbled, bad_ratio, cjk_cov = probe_text_garbled(page_text)
            if is_garbled and ocr_text:
                ocr_garbled, ocr_bad_ratio, ocr_cjk_cov = probe_text_garbled(ocr_text)
                page_probes.append(
                    PageProbeReport(
                        page_no=page_index,
                        visible_chars=len(re.sub(r"\s+", "", ocr_text)),
                        bad_char_ratio=ocr_bad_ratio,
                        cjk_coverage=ocr_cjk_cov,
                        is_garbled=ocr_garbled,
                        needs_vision=ocr_garbled,
                        has_red_seal=page.has_red_seal,
                    ),
                )
                body_text_parts.append(ocr_text)
                _parse_lines_into_dom(ocr_text, page_index)
            else:
                visible_chars = len(re.sub(r"\s+", "", page_text))
                page_probes.append(
                    PageProbeReport(
                        page_no=page_index,
                        visible_chars=visible_chars,
                        bad_char_ratio=bad_ratio,
                        cjk_coverage=cjk_cov,
                        is_garbled=is_garbled,
                        needs_vision=is_garbled,
                        has_red_seal=page.has_red_seal,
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

                if page_text.strip():
                    body_text_parts.append(page_text)

                if page.blocks and decoded.doc_format not in (DocumentFormat.MARKDOWN, DocumentFormat.TEXT, DocumentFormat.PDF):
                    _attach_structured_blocks(page.blocks, page_index)
                else:
                    _parse_lines_into_dom(page_text, page_index)

        # 隔离挂载非正文层（PDF 3/7 Tr 不可见层与 PPTX 备注层），避免污染正文标题栈与切块
        for inv_block in page.invisible_blocks:
            if not inv_block.text.strip():
                continue
            root_nodes.append(
                DOMNode(
                    node_id=_next_node_id(),
                    parent_id=None,
                    kind="invisible_text",
                    title=f"第{page_index}页不可见文本层",
                    text=inv_block.text.strip(),
                    level=1,
                    layer=ContentLayer.INVISIBLE,
                    page_no=page_index,
                    precision=BBoxPrecision.PAGE_ANCHOR,
                ),
            )

        for note_block in page.notes_blocks:
            if not note_block.text.strip():
                continue
            root_nodes.append(
                DOMNode(
                    node_id=_next_node_id(),
                    parent_id=None,
                    kind="notes",
                    title=note_block.title or f"第{page_index}页备注",
                    text=note_block.text.strip(),
                    level=1,
                    layer=ContentLayer.NOTES,
                    page_no=page_index,
                    precision=BBoxPrecision.PAGE_ANCHOR,
                ),
            )

    body_full_text = "\n".join(part for part in body_text_parts if part)
    final_title = inferred_title or source.filename or "未命名文档"
    metadata_text = f"{final_title}\n{body_full_text}"
    std_series_key, std_year, is_draft = extract_doc_series_metadata(metadata_text)
    relations = extract_document_relations(body_full_text, std_series_key, std_year)
    tags = _extract_rule_tags(final_title, body_full_text, std_series_key)
    total_tokens = _estimate_tokens(body_full_text)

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
