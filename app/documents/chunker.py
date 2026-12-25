# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:24:00
# @Author  : yangyuexiong
# @File    : chunker.py
"""树感知统一混合切块器（HybridChunker）。"""

import math
import re
from typing import Any

from app.core.enums import ContentLayer
from app.pipelines.contracts import ChunkRecord, DOMNode, UnifiedDOM
from app.utils.uuid_tools import deterministic_uuid5

_STD_TOKEN_PATTERN = re.compile(r"[A-Za-z]{2,6}/[A-Za-z]{1,4}\s*[-_]?\s*\d+(?:\.\d+)*(?:-\d{4})?")
_ASCII_TOKEN_PATTERN = re.compile(r"#?\d+(?:\.\d+)*[A-Za-z]*|[A-Za-z][A-Za-z0-9_./-]*")
_CJK_RUN_PATTERN = re.compile(r"[\u4e00-\u9fff]+")
_SENTENCE_BREAK_PATTERN = re.compile(r"(?<=[。！？；\n])")


def _tokenize_for_vector(text: str) -> list[str]:
    """提取标准号、英文/数字词元及中文单字/二元组用于稀疏向量计算。"""
    tokens: list[str] = []
    for match in _STD_TOKEN_PATTERN.finditer(text):
        normalized = re.sub(r"\s+", "_", match.group(0).strip()).lower()
        tokens.append(normalized)
    tokens.extend(match.group(0).lower() for match in _ASCII_TOKEN_PATTERN.finditer(text))
    for match in _CJK_RUN_PATTERN.finditer(text):
        run = match.group(0)
        tokens.extend(run)
        if len(run) >= 2:
            tokens.extend(run[i : i + 2] for i in range(len(run) - 1))
    return tokens


def _compute_normalized_vector(text: str) -> dict[str, float]:
    """计算 L2 归一化的轻量稀疏词频向量。"""
    counts: dict[str, float] = {}
    for token in _tokenize_for_vector(text):
        counts[token] = counts.get(token, 0.0) + 1.0
    if not counts:
        return {}
    norm = math.sqrt(sum(val * val for val in counts.values()))
    if norm <= 0.0:
        return {}
    return {token: round(val / norm, 6) for token, val in counts.items()}


def _estimate_token_count(text: str) -> int:
    """估算文本块 Token 数量。"""
    cjk_count = sum(len(m.group(0)) for m in _CJK_RUN_PATTERN.finditer(text))
    ascii_count = len(_ASCII_TOKEN_PATTERN.findall(text))
    return max(cjk_count + ascii_count, 1)


def _group_table_rows_safecut(data_rows: list[list[str]]) -> list[list[list[str]]]:
    """按 ``^`` 跨行合并续行标记执行 safeCut 分组，确保 rowspan 不跨块切断。"""
    groups: list[list[list[str]]] = []
    for row in data_rows:
        is_continuation = any(cell.strip() == "^" for cell in row)
        if is_continuation and groups:
            groups[-1].append(row)
        else:
            groups.append([row])
    return groups


def _format_table_chunk(
    header_row: list[str],
    rows: list[list[str]],
    kv_header: dict[str, str] | None,
) -> str:
    """格式化表格片段，克隆表头与 KV 上下文元数据。"""
    lines: list[str] = []
    if kv_header:
        kv_pairs = [f"{key}: {val}" for key, val in kv_header.items()]
        lines.append("表格上下文: " + " | ".join(kv_pairs))
    lines.append("| " + " | ".join(header_row) + " |")
    lines.append("| " + " | ".join("---" for _ in header_row) + " |")
    lines.extend("| " + " | ".join(row) + " |" for row in rows)
    return "\n".join(lines)


def _split_long_text(text: str, target_tokens: int) -> list[str]:
    """按句末边界切分超出目标窗口的超长文本。"""
    if _estimate_token_count(text) <= target_tokens:
        return [text]

    sentences = [seg.strip() for seg in _SENTENCE_BREAK_PATTERN.split(text) if seg.strip()]
    if len(sentences) <= 1:
        max_chars = max(target_tokens * 2, 120)
        return [text[i : i + max_chars] for i in range(0, len(text), max_chars)]

    parts: list[str] = []
    current: list[str] = []
    current_tokens = 0
    for sentence in sentences:
        sent_tokens = _estimate_token_count(sentence)
        if current and current_tokens + sent_tokens > target_tokens:
            parts.append("".join(current))
            current = [sentence]
            current_tokens = sent_tokens
        else:
            current.append(sentence)
            current_tokens += sent_tokens
    if current:
        parts.append("".join(current))
    return parts


def _flatten_tag_facets(tags: dict[str, list[str]]) -> list[str]:
    """将五维标签字典展平为 ``dimension:value`` 规范分面标签列表。"""
    facets: list[str] = []
    for dimension, values in tags.items():
        dim = dimension.strip()
        for raw_value in values:
            val = raw_value.strip()
            if not val:
                continue
            facet = val if ":" in val or not dim else f"{dim}:{val}"
            if facet not in facets:
                facets.append(facet)
    return facets


def chunk_unified_dom(
    dom: UnifiedDOM,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    doc_version: int,
    build_uid: str,
    target_tokens: int = 640,
    max_table_rows_per_chunk: int = 12,
) -> list[ChunkRecord]:
    """沿统一 DOM 正文层执行树感知混合切块。

    前置注入祖先标题路径，针对大表执行 ``safeCut`` 行合并保护切分并克隆表头与
    ``kv_header`` 上下文，为每片生成确定性 ``chunk_uid`` 及轻量稀疏向量。

    Args:
        dom: 解析生成的统一文档结构。
        tenant_id: 租户 ID。
        kb_id: 知识库 ID。
        doc_uid: 文档唯一标识。
        doc_version: 文档版本号。
        build_uid: 本次构建唯一标识。
        target_tokens: 单个文本块的目标 Token 窗口。
        max_table_rows_per_chunk: 单个表格块最多承载的数据行数。

    Returns:
        有序的 ``ChunkRecord`` 切块列表。
    """
    tag_facets = _flatten_tag_facets(dom.tags)
    chunks: list[ChunkRecord] = []

    def _emit_chunk(
        node: DOMNode,
        heading_path: str,
        raw_text: str,
        *,
        override_bbox: list[int] | None = None,
    ) -> None:
        chunk_index = len(chunks)
        chunk_text = f"{heading_path}\n{raw_text}" if heading_path else raw_text
        prov_box: dict[str, Any] = {
            "page_no": node.page_no,
            "bbox": list(override_bbox) if override_bbox is not None else list(node.bbox),
            "precision": node.precision.value,
        }
        chunks.append(
            ChunkRecord(
                chunk_uid=deterministic_uuid5("chunk", build_uid, chunk_index),
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_uid,
                doc_version=doc_version,
                build_uid=build_uid,
                chunk_index=chunk_index,
                node_id=node.node_id,
                parent_node_id=node.parent_id,
                doc_title=dom.doc_title,
                heading_path=heading_path,
                chunk_text=chunk_text,
                raw_text=raw_text,
                page_start=node.page_no,
                std_code=dom.std_series_key,
                doc_year=dom.std_year,
                tag_facets=list(tag_facets),
                prov_boxes=[prov_box],
                token_count=_estimate_token_count(chunk_text),
                token_vector=_compute_normalized_vector(chunk_text),
            ),
        )

    def _emit_table_node(node: DOMNode, heading_path: str) -> None:
        rows = node.table_rows or []
        if not rows:
            return
        header_row = rows[0]
        data_rows = rows[1:]
        if not data_rows:
            formatted = _format_table_chunk(header_row, [], node.kv_header)
            _emit_chunk(node, heading_path, formatted)
            return

        row_groups = _group_table_rows_safecut(data_rows)
        current_rows: list[list[str]] = []
        for group in row_groups:
            if current_rows and len(current_rows) + len(group) > max_table_rows_per_chunk:
                formatted = _format_table_chunk(header_row, current_rows, node.kv_header)
                _emit_chunk(node, heading_path, formatted)
                current_rows = list(group)
            else:
                current_rows.extend(group)
        if current_rows:
            formatted = _format_table_chunk(header_row, current_rows, node.kv_header)
            _emit_chunk(node, heading_path, formatted)

    def _traverse(nodes: list[DOMNode], heading_stack: list[str]) -> None:
        pending_paras: list[DOMNode] = []
        pending_tokens = 0

        def _flush_pending_paras() -> None:
            nonlocal pending_tokens
            if not pending_paras:
                return
            anchor_node = pending_paras[0]
            valid_boxes = [
                list(item.bbox)
                for item in pending_paras
                if item.page_no == anchor_node.page_no
                and len(item.bbox) == 4
                and not (item.bbox[0] == 0 and item.bbox[1] == 0 and item.bbox[2] == 1000 and item.bbox[3] == 1000)
            ]
            union_bbox: list[int] | None = None
            if valid_boxes:
                union_bbox = [
                    min(b[0] for b in valid_boxes),
                    min(b[1] for b in valid_boxes),
                    max(b[2] for b in valid_boxes),
                    max(b[3] for b in valid_boxes),
                ]
            merged_raw = "\n".join(item.text for item in pending_paras if item.text.strip())
            pending_paras.clear()
            pending_tokens = 0
            if not merged_raw:
                return
            heading_path = " > ".join(heading_stack)
            for piece in _split_long_text(merged_raw, target_tokens):
                _emit_chunk(anchor_node, heading_path, piece, override_bbox=union_bbox)

        for node in nodes:
            if node.layer != ContentLayer.BODY:
                continue

            if node.kind == "heading":
                _flush_pending_paras()
                next_stack = [*heading_stack, node.title] if node.title and node.title != heading_stack[-1] else list(heading_stack)
                if node.text.strip():
                    heading_path = " > ".join(next_stack)
                    for piece in _split_long_text(node.text.strip(), target_tokens):
                        _emit_chunk(node, heading_path, piece)
                body_children = [child for child in node.children if child.layer == ContentLayer.BODY]
                if body_children:
                    _traverse(body_children, next_stack)
                elif not node.text.strip() and node.title:
                    _emit_chunk(node, " > ".join(next_stack), node.title)
                continue

            if node.kind == "table":
                _flush_pending_paras()
                _emit_table_node(node, " > ".join(heading_stack))
                continue

            if node.kind == "NodeVisionSkip":
                _flush_pending_paras()
                _emit_chunk(node, " > ".join(heading_stack), node.text)
                continue

            para_text = node.text.strip()
            if not para_text:
                continue
            para_tokens = _estimate_token_count(para_text)
            if pending_paras and (pending_paras[-1].page_no != node.page_no or pending_tokens + para_tokens > target_tokens):
                _flush_pending_paras()
            pending_paras.append(node)
            pending_tokens += para_tokens

        _flush_pending_paras()

    _traverse(dom.root_nodes, [dom.doc_title])
    return chunks


__all__ = [
    "chunk_unified_dom",
]
