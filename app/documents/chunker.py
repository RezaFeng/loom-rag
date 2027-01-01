# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:24:00
# @Author  : yangyuexiong
# @File    : chunker.py
"""树感知统一混合切块器（HybridChunker v2：跨页语义连续、引导语内聚、紧凑标题预算、同级合并与逻辑表格前向填充）。"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from app.core.enums import BBoxPrecision, ContentLayer
from app.documents.table_span import (
    compile_logical_table,
    format_table_markdown,
    partition_table_rows_safecut,
)
from app.pipelines.contracts import ChunkRecord, DOMNode, UnifiedDOM
from app.utils.uuid_tools import deterministic_uuid5

_ASCII_TOKEN_PATTERN = re.compile(r"#?\d+(?:\.\d+)*[A-Za-z]*|[A-Za-z][A-Za-z0-9_./-]*")
_CJK_RUN_PATTERN = re.compile(r"[\u4e00-\u9fff]+")
_EN_ABBREVIATIONS: frozenset[str] = frozenset(
    {
        "mr",
        "mrs",
        "ms",
        "dr",
        "prof",
        "sr",
        "jr",
        "st",
        "vs",
        "etc",
        "fig",
        "figs",
        "tab",
        "eq",
        "eqs",
        "sec",
        "ch",
        "vol",
        "no",
        "nos",
        "al",
        "inc",
        "ltd",
        "corp",
        "co",
        "dept",
        "gov",
        "est",
        "approx",
        "min",
        "max",
        "ref",
        "refs",
        "pp",
        "ed",
        "eds",
        "jan",
        "feb",
        "mar",
        "apr",
        "jun",
        "jul",
        "aug",
        "sep",
        "sept",
        "oct",
        "nov",
        "dec",
    },
)
_SENTENCE_CANDIDATE_PATTERN = re.compile(
    r"(?:(?P<cjk_p>[。！？；])(?P<cjk_q>[”’\"」』）)\]]*)(?P<cjk_ws>\s*)|(?P<asc_p>[!?;]|\.)(?P<asc_q>[”’\"」』）)\]]*)(?P<asc_ws>\s+|(?=[\u4e00-\u9fff])))",
)
_SUBCLAUSE_CANDIDATE_PATTERN = re.compile(r"([，、：:,])(\s*)")
_WHITESPACE_STRIP_PATTERN = re.compile(r"\s+")

_LEAD_IN_PATTERN = re.compile(
    r"(?:[:：]|如下|包括|符合下列规定|满足下列要求|采取以下措施[^。！？]*[:：]?|见下表|如下表|如下图|见图\s*[\d.-]+|如图\s*[\d.-]+\s*所示[^。！？]*)\s*$",
)
_LIST_ITEM_PATTERN = re.compile(
    r"^\s*(?:[（(\[]?\d{1,3}[）)\].、]|[a-zA-Z][）).、]|[①-⑳]|[一二三四五六七八九十]+[、.)）]|[-•·—―]+)",
)
_SEMICOLON_TAIL_PATTERN = re.compile(r"[；;]\s*$")
_CLAUSE_ARTICLE_PATTERN = re.compile(r"^第[\d.一二三四五六七八九十百千]+条\b")
_CLAUSE_PREFIX_SPLIT_PATTERN = re.compile(
    r"^(?P<prefix>第[\d.一二三四五六七八九十百千]+条|\d+(?:\.\d+){1,4})(?:\s+|(?=[A-Za-z\u4e00-\u9fff（(]))(?P<body>.+)$",
)
_SENTENCE_PUNCT_PATTERN = re.compile(r"[。；！？]")

_DEFAULT_BBOX: list[int] = [0, 0, 1000, 1000]
_PRECISION_RANK: dict[str, int] = {
    BBoxPrecision.EXACT_ELEMENT.value: 3,
    BBoxPrecision.REGION_BAND.value: 2,
    BBoxPrecision.PAGE_ANCHOR.value: 1,
}
_FIGURE_NODE_KINDS: frozenset[str] = frozenset(
    {
        "figure",
        "image",
        "caption",
    },
)


@dataclass(frozen=True, slots=True)
class _ProfileParams:
    """按文档类型自适应派生的切块控制参数。"""

    name: str
    min_chunk_tokens: int
    overlap_tokens: int
    elastic_ratio: float
    coalesce_sibling_headings: bool


@dataclass
class _ChunkDraft:
    """第一遍 DOM 遍历生成的待合并切块草稿。"""

    kind: str
    nodes: list[DOMNode]
    heading_stack: list[str]
    raw_text: str
    section_heading: DOMNode | None = None
    is_clause_atomic: bool = False
    override_bbox: list[int] | None = None
    inline_labelled: bool = False
    extra_asset_refs: list[str] = field(default_factory=list)


@dataclass(frozen=True, slots=True)
class _SentenceAtom:
    """带来源 DOM 节点追踪的最小句子切分单元。"""

    node: DOMNode
    text: str
    tokens: int
    separator: str = ""


def _estimate_token_count(text: str) -> int:
    """估算文本块 Token 数量。"""
    cjk_count = sum(len(m.group(0)) for m in _CJK_RUN_PATTERN.finditer(text))
    ascii_count = len(_ASCII_TOKEN_PATTERN.findall(text))
    return max(cjk_count + ascii_count, 1)


def _norm_compact(text: str) -> str:
    """去除全部空白字符后用于标题与正文重复性比对。"""
    return _WHITESPACE_STRIP_PATTERN.sub("", text).strip()


def _truncate_segment_tokens(segment: str, max_seg_tokens: int) -> str:
    """将超长单级标题片段裁剪至指定 Token 预算内并附加省略号。"""
    cleaned = segment.strip()
    if _estimate_token_count(cleaned) <= max_seg_tokens:
        return cleaned
    acc: list[str] = []
    acc_tokens = 0
    for ch in cleaned:
        ch_tok = 1 if ("\u4e00" <= ch <= "\u9fff" or ch.isalnum()) else 0
        if acc_tokens + ch_tok > max(4, max_seg_tokens - 1):
            break
        acc.append(ch)
        acc_tokens += ch_tok
    trimmed = "".join(acc).rstrip(" >:：，、")
    return f"{trimmed}…" if trimmed else cleaned[: max(8, max_seg_tokens)]


def _compact_heading_prefix(heading_stack: Sequence[str], max_heading_tokens: int) -> str:
    """在 ``chunk_text`` 内将超预算深层标题栈折叠为首尾保留的紧凑前缀，抑制前缀膨胀。"""
    cleaned_stack = [seg.strip() for seg in heading_stack if seg and seg.strip()]
    if not cleaned_stack:
        return ""
    full_path = " > ".join(cleaned_stack)
    budget = max(16, int(max_heading_tokens))
    if _estimate_token_count(full_path) <= budget:
        return full_path

    seg_cap = max(12, min(32, budget // 2))
    trimmed = [_truncate_segment_tokens(seg, seg_cap) for seg in cleaned_stack]
    candidate = " > ".join(trimmed)
    if _estimate_token_count(candidate) <= budget or len(trimmed) <= 2:
        return candidate

    if len(trimmed) >= 4:
        collapsed_two = f"{trimmed[0]} > … > {trimmed[-2]} > {trimmed[-1]}"
        if _estimate_token_count(collapsed_two) <= budget:
            return collapsed_two

    collapsed_one = f"{trimmed[0]} > … > {trimmed[-1]}"
    if _estimate_token_count(collapsed_one) <= budget:
        return collapsed_one

    leaf_budget = max(8, budget // 2)
    root_budget = max(8, budget - leaf_budget - 2)
    return f"{_truncate_segment_tokens(trimmed[0], root_budget)} > … > {_truncate_segment_tokens(trimmed[-1], leaf_budget)}"


def _resolve_profile_params(
    dom: UnifiedDOM,
    *,
    requested_profile: str,
    target_tokens: int,
    min_chunk_tokens: int | None,
    overlap_tokens: int | None,
) -> _ProfileParams:
    """结合文档元数据与 DOM 节点分布自动选择切块策略模板（对齐 laws / manual / table / general）。"""
    normalized = requested_profile.strip().lower() if requested_profile else "auto"
    if normalized not in {"auto", "laws", "standard", "manual", "proposal", "book", "table", "general"}:
        normalized = "auto"

    if normalized in {"standard"}:
        normalized = "laws"
    elif normalized in {"proposal", "book"}:
        normalized = "manual"

    if normalized == "auto":
        table_nodes = 0
        figure_nodes = 0
        clause_headings = 0
        body_nodes = 0

        def _inspect(nodes: Sequence[DOMNode]) -> None:
            nonlocal table_nodes, figure_nodes, clause_headings, body_nodes
            for item in nodes:
                if item.layer == ContentLayer.BODY:
                    body_nodes += 1
                    if item.kind == "table":
                        table_nodes += 1
                    elif item.kind in _FIGURE_NODE_KINDS:
                        figure_nodes += 1
                    elif item.kind == "heading" and _CLAUSE_ARTICLE_PATTERN.match(item.title.strip()):
                        clause_headings += 1
                if item.children:
                    _inspect(item.children)

        _inspect(dom.root_nodes)

        if body_nodes > 0 and table_nodes >= 1 and (table_nodes / max(1, body_nodes)) >= 0.6:
            normalized = "table"
        elif dom.std_series_key is not None or clause_headings >= 3:
            normalized = "laws"
        elif figure_nodes >= 2:
            normalized = "manual"
        else:
            normalized = "general"

    if normalized == "laws":
        base_min, base_overlap, elastic, coalesce_siblings = 80, 48, 1.40, False
    elif normalized == "manual":
        base_min, base_overlap, elastic, coalesce_siblings = 140, 64, 1.35, True
    elif normalized == "table":
        base_min, base_overlap, elastic, coalesce_siblings = 80, 32, 1.25, False
    else:
        base_min, base_overlap, elastic, coalesce_siblings = 110, 64, 1.35, True

    scaled_min_cap = max(16, target_tokens // 3)
    resolved_min = min_chunk_tokens if min_chunk_tokens is not None else min(base_min, scaled_min_cap)
    resolved_min = max(0, min(int(resolved_min), max(1, target_tokens - 16)))

    scaled_overlap_cap = max(0, target_tokens // 5)
    resolved_overlap = overlap_tokens if overlap_tokens is not None else min(base_overlap, scaled_overlap_cap)
    resolved_overlap = max(0, min(int(resolved_overlap), max(0, target_tokens // 3)))

    return _ProfileParams(
        name=normalized,
        min_chunk_tokens=resolved_min,
        overlap_tokens=resolved_overlap,
        elastic_ratio=elastic,
        coalesce_sibling_headings=coalesce_siblings,
    )


def _extract_node_asset_ref(node: DOMNode) -> str | None:
    """提取图件或多媒体节点上挂载的资产引用标识（兼容 Wave 2 ``asset_ref`` / ``meta`` 扩展字段）。"""
    direct_ref = getattr(node, "asset_ref", None)
    if isinstance(direct_ref, str) and direct_ref.strip():
        return direct_ref.strip()
    node_meta = getattr(node, "meta", None)
    if isinstance(node_meta, Mapping):
        meta_ref = node_meta.get("asset_ref") or node_meta.get("asset_id")
        if isinstance(meta_ref, str) and meta_ref.strip():
            return meta_ref.strip()
    return None


def _format_figure_node_text(node: DOMNode) -> str:
    """将 ``figure`` / ``image`` / ``caption`` 节点的题注、资产标识与视觉描述整合为紧凑检索文本。"""
    title = node.title.strip()
    body = node.text.strip()
    asset_ref = _extract_node_asset_ref(node)

    parts: list[str] = []
    if title and (not body or _norm_compact(title) not in _norm_compact(body)):
        parts.append(f"[图件: {title}]" if node.kind in {"figure", "image"} else title)
    if body:
        parts.append(body)
    if asset_ref and asset_ref not in body and asset_ref not in title:
        parts.append(f"(资产引用: {asset_ref})")
    return "\n".join(parts).strip()


def _classify_childless_heading(title: str) -> tuple[str | None, str] | None:
    """区分未修复 DOM 中的无子节点“实质条款长句伪标题”与“纯空结构标题”。

    若无子节点的 ``heading`` 实际包含完整句子标点或长条款正文（如 ``第1.1条 核心系统访问控制应遵循...。``），
    返回 ``(short_clause_anchor, full_clause_body)`` 以避免整句在 ``heading_path`` 与正文中双重重复；
    若仅为纯空章节标题（如 ``1.3.1质量目标``），返回 ``None`` 以便在 ``always_emit_headings=False`` 时抑制空块。
    """
    cleaned = title.strip()
    if not cleaned:
        return None

    has_sentence_punct = bool(_SENTENCE_PUNCT_PATTERN.search(cleaned))
    has_kv_colon = False
    if "：" in cleaned or ":" in cleaned:
        sep = "：" if "：" in cleaned else ":"
        left, right = cleaned.split(sep, 1)
        if left.strip() and len(right.strip()) >= 2 and not cleaned.endswith((":", "：")):
            has_kv_colon = True

    is_long_prose = len(cleaned) > 36 or ("，" in cleaned and len(cleaned) >= 18)
    if not (has_sentence_punct or has_kv_colon or is_long_prose):
        return None

    clause_match = _CLAUSE_PREFIX_SPLIT_PATTERN.match(cleaned)
    if clause_match is not None:
        prefix = clause_match.group("prefix").strip()
        return prefix, cleaned

    return None, cleaned


def _is_clause_heading_title(title: str) -> bool:
    """判断标题是否为具有独立法条边界的『第X条』条款标题。"""
    return bool(_CLAUSE_ARTICLE_PATTERN.match(title.strip()))


def _build_prov_boxes(
    nodes: Sequence[DOMNode],
    *,
    override_bbox: list[int] | None = None,
    extra_asset_refs: Sequence[str] = (),
) -> list[dict[str, Any]]:
    """按阅读页序聚合跨页或多段来源 DOM 节点的版面边界框列表（支持多页 ``prov_boxes`` 溯源）。"""
    if not nodes:
        return []

    if override_bbox is not None and len(nodes) == 1:
        single_box: dict[str, Any] = {
            "page_no": nodes[0].page_no,
            "bbox": list(override_bbox),
            "precision": nodes[0].precision.value,
        }
        if extra_asset_refs:
            single_box["asset_refs"] = list(dict.fromkeys(extra_asset_refs))
        return [single_box]

    ordered_pages: list[int] = []
    nodes_by_page: dict[int, list[DOMNode]] = {}
    for item in nodes:
        pno = int(item.page_no)
        if pno not in nodes_by_page:
            ordered_pages.append(pno)
            nodes_by_page[pno] = []
        nodes_by_page[pno].append(item)

    prov_boxes: list[dict[str, Any]] = []
    for pno in ordered_pages:
        page_nodes = nodes_by_page[pno]
        non_default_boxes = [list(n.bbox) for n in page_nodes if len(n.bbox) == 4 and list(n.bbox) != _DEFAULT_BBOX]
        if non_default_boxes:
            merged_bbox = [
                min(box[0] for box in non_default_boxes),
                min(box[1] for box in non_default_boxes),
                max(box[2] for box in non_default_boxes),
                max(box[3] for box in non_default_boxes),
            ]
        else:
            first_bbox = page_nodes[0].bbox
            merged_bbox = list(first_bbox) if len(first_bbox) == 4 else list(_DEFAULT_BBOX)

        best_precision = max(
            (n.precision.value for n in page_nodes),
            key=lambda val: _PRECISION_RANK.get(val, 0),
        )
        page_assets = [ref for n in page_nodes if (ref := _extract_node_asset_ref(n)) is not None]
        entry: dict[str, Any] = {
            "page_no": pno,
            "bbox": merged_bbox,
            "precision": best_precision,
        }
        if page_assets:
            entry["asset_refs"] = list(dict.fromkeys(page_assets))
        prov_boxes.append(entry)

    if extra_asset_refs and prov_boxes and "asset_refs" not in prov_boxes[0]:
        prov_boxes[0]["asset_refs"] = list(dict.fromkeys(extra_asset_refs))
    return prov_boxes


_CLOSING_BEFORE_DOT_CHARS: frozenset[str] = frozenset(')]}”’"」』')
_OPENING_AFTER_DOT_CHARS: frozenset[str] = frozenset("\"'(\u201c\u2018\uff08\u3010\u300c\u300e[")


def _is_english_sentence_dot(line: str, dot_start: int, next_idx: int) -> bool:
    """判断 ASCII 句点是否为真实句末边界（排除小数、版本号、编号、缩写及小写续写）。"""
    if next_idx >= len(line):
        return False
    next_ch = line[next_idx]
    is_cjk_next = "\u4e00" <= next_ch <= "\u9fff"
    is_upper_next = next_ch.isascii() and next_ch.isupper()
    is_digit_next = next_ch.isascii() and next_ch.isdigit()
    is_open_next = next_ch in _OPENING_AFTER_DOT_CHARS
    if not (is_upper_next or is_cjk_next or is_digit_next or is_open_next):
        return False

    # 省略号（.. / ...）仅在后续为大写或中文时断句
    if dot_start > 0 and line[dot_start - 1] == ".":
        return is_upper_next or is_cjk_next

    if dot_start > 0 and line[dot_start - 1] in _CLOSING_BEFORE_DOT_CHARS:
        return True

    tok_start = dot_start
    while tok_start > 0 and line[tok_start - 1].isascii() and line[tok_start - 1].isalnum():
        tok_start -= 1
    prev_token = line[tok_start:dot_start]
    if not prev_token:
        return False
    if prev_token.isdigit():
        return len(prev_token) > 3 and not (tok_start > 0 and line[tok_start - 1] == ".")
    if len(prev_token) == 1 and prev_token.isalpha():
        return False
    return prev_token.lower() not in _EN_ABBREVIATIONS


def _split_sentences_with_sep(text: str) -> list[tuple[str, str]]:
    """按中英文句末标点与换行切分句子，并为每句记录与前一句的安全连接分隔符。"""
    results: list[tuple[str, str]] = []
    for raw_line in text.split("\n"):
        line = raw_line.strip()
        if not line:
            continue
        cursor = 0
        next_sep = "\n"
        for match in _SENTENCE_CANDIDATE_PATTERN.finditer(line):
            cjk_p = match.group("cjk_p")
            punct = cjk_p or match.group("asc_p")
            ws = match.group("cjk_ws") if cjk_p else match.group("asc_ws")
            seg_end = match.end("cjk_q") if cjk_p else match.end("asc_q")
            punct_start = match.start("cjk_p") if cjk_p else match.start("asc_p")
            after_idx = match.end()
            if punct == "." and not _is_english_sentence_dot(line, punct_start, after_idx):
                continue
            seg = line[cursor:seg_end].strip()
            if seg:
                results.append((seg, next_sep))
                next_char = line[after_idx] if after_idx < len(line) else ""
                needs_space = bool(ws) and (punct in {"!", "?", ";", "."} or (bool(next_char) and next_char.isascii() and next_char.isalnum()))
                next_sep = " " if needs_space else ""
            cursor = after_idx
        tail = line[cursor:].strip()
        if tail:
            results.append((tail, next_sep))
    return results


def _split_subclauses_with_sep(sentence: str, first_sep: str) -> list[tuple[str, str]]:
    """按中英文子句标点切分超长句，保留英文逗号/冒号后的空格分隔符。"""
    results: list[tuple[str, str]] = []
    cursor = 0
    next_sep = first_sep
    for match in _SUBCLAUSE_CANDIDATE_PATTERN.finditer(sentence):
        punct = match.group(1)
        ws = match.group(2)
        seg = sentence[cursor : match.end(1)].strip()
        if seg:
            results.append((seg, next_sep))
            next_sep = " " if (punct in {",", ":"} and bool(ws)) else ""
        cursor = match.end()
    tail = sentence[cursor:].strip()
    if tail:
        results.append((tail, next_sep))
    return results


def _slice_long_text_with_sep(text: str, max_chars: int, first_sep: str) -> list[tuple[str, str]]:
    """对无标点超长文本执行定长切窗，并在英文单词边界优先回退空格切分。"""
    pieces: list[tuple[str, str]] = []
    length = len(text)
    offset = 0
    next_sep = first_sep
    step = max(1, max_chars)
    while offset < length:
        end = min(offset + step, length)
        used_space_break = False
        if end < length and text[end].isascii() and text[end].isalnum():
            space_idx = text.rfind(" ", offset + step // 2, end)
            if space_idx > offset:
                end = space_idx
                used_space_break = True
        piece = text[offset:end].rstrip() if used_space_break else text[offset:end]
        if piece:
            pieces.append((piece, next_sep))
        if used_space_break:
            while end < length and text[end] == " ":
                end += 1
            next_sep = " "
        else:
            next_sep = ""
        if end <= offset:
            end = min(offset + step, length)
        offset = end
    return pieces


def _decompose_unit_to_atoms(
    node: DOMNode,
    text: str,
    max_atom_tokens: int,
) -> list[_SentenceAtom]:
    """将单个段落按中英文句号/分号/换行（超长句回退至子句及词边界窗口）拆解为带节点归属的句子原子。"""
    cleaned = text.strip()
    if not cleaned:
        return []
    tok = _estimate_token_count(cleaned)
    if tok <= max_atom_tokens:
        return [_SentenceAtom(node=node, text=cleaned, tokens=tok, separator="\n")]

    raw_sentences = _split_sentences_with_sep(cleaned)
    atoms: list[_SentenceAtom] = []
    cap = max(24, int(max_atom_tokens))

    for sent, sep in raw_sentences:
        sent_tok = _estimate_token_count(sent)
        if sent_tok <= cap:
            atoms.append(_SentenceAtom(node=node, text=sent, tokens=sent_tok, separator=sep))
            continue

        sub_clauses = _split_subclauses_with_sep(sent, sep)
        if len(sub_clauses) > 1:
            for sub, sub_sep in sub_clauses:
                sub_tok = _estimate_token_count(sub)
                if sub_tok <= cap:
                    atoms.append(_SentenceAtom(node=node, text=sub, tokens=sub_tok, separator=sub_sep))
                else:
                    max_chars = max(cap * 2, 120)
                    for piece, piece_sep in _slice_long_text_with_sep(sub, max_chars, sub_sep):
                        atoms.append(
                            _SentenceAtom(
                                node=node,
                                text=piece,
                                tokens=_estimate_token_count(piece),
                                separator=piece_sep,
                            ),
                        )
        else:
            max_chars = max(cap * 2, 120)
            for piece, piece_sep in _slice_long_text_with_sep(sent, max_chars, sep):
                atoms.append(
                    _SentenceAtom(
                        node=node,
                        text=piece,
                        tokens=_estimate_token_count(piece),
                        separator=piece_sep,
                    ),
                )
    return atoms


def _render_atoms(atoms: Sequence[_SentenceAtom]) -> tuple[str, list[DOMNode]]:
    """拼接句子原子序列并按出现顺序去重返回贡献文本的 DOM 节点列表。"""
    if not atoms:
        return "", []
    parts: list[str] = []
    ordered_nodes: list[DOMNode] = []
    seen_node_ids: set[int] = set()

    for idx, atom in enumerate(atoms):
        if idx > 0 and atom.separator:
            parts.append(atom.separator)
        parts.append(atom.text)
        obj_key = id(atom.node)
        if obj_key not in seen_node_ids:
            seen_node_ids.add(obj_key)
            ordered_nodes.append(atom.node)

    return "".join(parts).strip(), ordered_nodes


def _split_units_with_overlap(
    units: Sequence[tuple[DOMNode, str]],
    *,
    body_budget: int,
    overlap_tokens: int,
    min_chunk_tokens: int,
) -> list[tuple[str, list[DOMNode]]]:
    """按完整句边界切分超长连续正文，施加受控滑窗重叠并吸收末尾孤儿短碎片。"""
    valid_units = [(node, txt.strip()) for node, txt in units if txt and txt.strip()]
    if not valid_units:
        return []

    combined_fast = "\n".join(txt for _, txt in valid_units)
    cap = max(32, int(body_budget))
    if _estimate_token_count(combined_fast) <= cap:
        dedup_nodes: list[DOMNode] = []
        seen_ids: set[int] = set()
        for node, _ in valid_units:
            if id(node) not in seen_ids:
                seen_ids.add(id(node))
                dedup_nodes.append(node)
        return [(combined_fast, dedup_nodes)]

    all_atoms: list[_SentenceAtom] = []
    for unit_idx, (node, txt) in enumerate(valid_units):
        unit_atoms = _decompose_unit_to_atoms(node, txt, cap)
        if unit_atoms and unit_idx > 0 and not unit_atoms[0].separator:
            first = unit_atoms[0]
            unit_atoms[0] = _SentenceAtom(
                node=first.node,
                text=first.text,
                tokens=first.tokens,
                separator="\n",
            )
        all_atoms.extend(unit_atoms)

    if not all_atoms:
        return []

    windows: list[tuple[list[_SentenceAtom], int]] = []
    cursor = 0
    total_atoms = len(all_atoms)
    eff_overlap = max(0, min(int(overlap_tokens), cap // 3))

    while cursor < total_atoms:
        win_atoms: list[_SentenceAtom] = []
        win_tokens = 0
        overlap_prefix_count = 0

        if windows and eff_overlap > 0:
            prev_atoms, _ = windows[-1]
            carry: list[_SentenceAtom] = []
            carry_tokens = 0
            for prev_atom in reversed(prev_atoms):
                if carry_tokens + prev_atom.tokens > eff_overlap:
                    break
                carry.append(prev_atom)
                carry_tokens += prev_atom.tokens
            if carry:
                carry.reverse()
                win_atoms.extend(carry)
                win_tokens += carry_tokens
                overlap_prefix_count = len(carry)

        start_cursor = cursor
        while cursor < total_atoms:
            atom = all_atoms[cursor]
            prev_ends_colon = bool(win_atoms) and bool(_LEAD_IN_PATTERN.search(win_atoms[-1].text))
            dynamic_cap = int(cap * 1.25) if prev_ends_colon else cap
            if len(win_atoms) > overlap_prefix_count and win_tokens + atom.tokens > dynamic_cap:
                break
            win_atoms.append(atom)
            win_tokens += atom.tokens
            cursor += 1
            if win_tokens >= cap and not bool(_LEAD_IN_PATTERN.search(atom.text)):
                break

        if cursor == start_cursor:
            win_atoms.append(all_atoms[cursor])
            cursor += 1

        windows.append((win_atoms, overlap_prefix_count))

    if len(windows) >= 2 and min_chunk_tokens > 0:
        last_atoms, last_overlap_cnt = windows[-1]
        unique_tail_atoms = last_atoms[last_overlap_cnt:]
        unique_tail_tokens = sum(a.tokens for a in unique_tail_atoms)
        prev_atoms, prev_overlap_cnt = windows[-2]
        prev_tokens = sum(a.tokens for a in prev_atoms)
        if unique_tail_tokens < min_chunk_tokens and prev_tokens + unique_tail_tokens <= int(cap * 1.28):
            windows[-2] = ([*prev_atoms, *unique_tail_atoms], prev_overlap_cnt)
            windows.pop()

    results: list[tuple[str, list[DOMNode]]] = []
    for win_atoms, _ in windows:
        rendered_text, contributing_nodes = _render_atoms(win_atoms)
        if rendered_text:
            results.append((rendered_text, contributing_nodes))
    return results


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


def _is_cohesive_continuation(prev_text: str, next_text: str) -> bool:
    """判断相邻两段是否存在冒号引导语与列表项/分号并列项的强语义内聚关系。"""
    if not prev_text or not next_text:
        return False
    if _LEAD_IN_PATTERN.search(prev_text):
        return True
    next_is_list = bool(_LIST_ITEM_PATTERN.match(next_text))
    if next_is_list and (bool(_LIST_ITEM_PATTERN.match(prev_text)) or bool(_SEMICOLON_TAIL_PATTERN.search(prev_text))):
        return True
    return bool(_SEMICOLON_TAIL_PATTERN.search(prev_text)) and len(next_text) <= 180


def _format_inline_subsection(sub_titles: Sequence[str], raw_text: str) -> str:
    """在合并同父级短小节时，将子标题以内联小节标头嵌入正文以零损保留层级语义。"""
    label = " / ".join(t.strip() for t in sub_titles if t.strip())
    if not label:
        return raw_text
    if raw_text.lstrip().startswith((f"【{label}】", label)):
        return raw_text
    return f"【{label}】\n{raw_text}"


def _coalesce_drafts(
    drafts: list[_ChunkDraft],
    *,
    profile: _ProfileParams,
    target_tokens: int,
    max_heading_tokens: int,
) -> list[_ChunkDraft]:
    """执行第二遍同级碎片与短子节受控合并（绝对隔离表格与扫描占位块，且不跨独立法条合并）。"""
    if len(drafts) <= 1 or profile.min_chunk_tokens <= 0:
        return drafts

    merged: list[_ChunkDraft] = []
    for draft in drafts:
        if not merged or draft.kind != "text" or merged[-1].kind != "text":
            merged.append(draft)
            continue

        prev = merged[-1]
        prev_body_tok = _estimate_token_count(prev.raw_text)
        curr_body_tok = _estimate_token_count(draft.raw_text)

        # 1) 完全相同标题路径下的短碎片合并（如段间穿插或跨页残留短尾片）
        if prev.heading_stack == draft.heading_stack:
            prefix = _compact_heading_prefix(prev.heading_stack, max_heading_tokens)
            prefix_tok = _estimate_token_count(prefix) if prefix else 0
            same_cap = max(target_tokens - prefix_tok, target_tokens // 2)
            either_small = prev_body_tok < profile.min_chunk_tokens or curr_body_tok < profile.min_chunk_tokens
            cohesive_pair = _is_cohesive_continuation(prev.raw_text, draft.raw_text)
            allowed = int(same_cap * profile.elastic_ratio) if cohesive_pair else same_cap
            if (either_small or cohesive_pair) and (prev_body_tok + curr_body_tok <= allowed):
                prev.raw_text = f"{prev.raw_text}\n{draft.raw_text}"
                prev.nodes.extend(draft.nodes)
                prev.override_bbox = None
                prev.extra_asset_refs.extend(draft.extra_asset_refs)
                continue

        # 2) manual / general 模式下：同一上级章节（len >= 2）下的过短非条款兄弟子节合并
        if (
            profile.coalesce_sibling_headings
            and not prev.is_clause_atomic
            and not draft.is_clause_atomic
            and (prev_body_tok < profile.min_chunk_tokens or curr_body_tok < profile.min_chunk_tokens)
        ):
            common_stack: list[str] | None = None
            prev_rel: list[str] = []
            curr_rel: list[str] = []

            if len(prev.heading_stack) >= 3 and len(draft.heading_stack) == len(prev.heading_stack) and prev.heading_stack[:-1] == draft.heading_stack[:-1]:
                common_stack = list(prev.heading_stack[:-1])
                prev_rel = [prev.heading_stack[-1]]
                curr_rel = [draft.heading_stack[-1]]
            elif (
                len(prev.heading_stack) >= 2
                and len(draft.heading_stack) > len(prev.heading_stack)
                and draft.heading_stack[: len(prev.heading_stack)] == prev.heading_stack
            ):
                common_stack = list(prev.heading_stack)
                prev_rel = []
                curr_rel = list(draft.heading_stack[len(prev.heading_stack) :])

            if common_stack is not None:
                prev_formatted = _format_inline_subsection(prev_rel, prev.raw_text) if (prev_rel and not prev.inline_labelled) else prev.raw_text
                curr_formatted = _format_inline_subsection(curr_rel, draft.raw_text) if curr_rel else draft.raw_text
                candidate_body = f"{prev_formatted}\n{curr_formatted}"
                prefix = _compact_heading_prefix(common_stack, max_heading_tokens)
                total_tok = _estimate_token_count(f"{prefix}\n{candidate_body}" if prefix else candidate_body)
                if total_tok <= target_tokens:
                    prev.heading_stack = common_stack
                    prev.raw_text = candidate_body
                    prev.nodes.extend(draft.nodes)
                    prev.override_bbox = None
                    prev.inline_labelled = True
                    prev.extra_asset_refs.extend(draft.extra_asset_refs)
                    if prev.section_heading is not None and prev_rel and prev.section_heading.parent_id:
                        # 标题栈已上卷至父节，保持节点父引用与上卷后章节一致
                        pass
                    continue

        merged.append(draft)

    return merged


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
    min_chunk_tokens: int | None = None,
    overlap_tokens: int | None = None,
    max_heading_tokens: int = 64,
    profile: str = "auto",
    always_emit_headings: bool = False,
    table_str_augment: bool = False,
) -> list[ChunkRecord]:
    """沿统一 DOM 正文层执行树感知自适应混合切块。

    核心特性：
    1. **跨页语义连续**：取消跨页强制切断，支持单块聚合跨页多框 ``prov_boxes``，并通过冒号引导语/列表内聚守卫防止条款腰斩；
    2. **反膨胀与反碎片**：抑制空标题与重复标题块（``always_emit_headings=False``），约束标题路径前缀预算，同级过短碎片自动合并，超长切分保留句级滑窗重叠；
    3. **表格逻辑前向填充**：通过 ``compile_logical_table`` 保持 ``rowspan`` 的 ``safeCut`` 完整性，同时将 ``^`` 前向填充为真实逻辑值，杜绝 ``^`` 泄露；
    4. **父子锚点对齐**：多片章节首块锚定章节标题 ``node_id``，后续子块 ``parent_node_id`` 指向章节 ``node_id``，原生激活检索端 ``hierarchy_parent`` 上卷召回。

    Args:
        dom: 解析生成的统一文档结构。
        tenant_id: 租户 ID。
        kb_id: 知识库 ID。
        doc_uid: 文档唯一标识。
        doc_version: 文档版本号。
        build_uid: 本次构建唯一标识。
        target_tokens: 单个文本块的目标 Token 窗口（含紧凑标题前缀）。
        max_table_rows_per_chunk: 单个表格块最多承载的数据行数。
        min_chunk_tokens: 同级短块合并下限（``None`` 时按文档类型自适应推导）。
        overlap_tokens: 超长连续文本切分时的句级滑窗重叠预算（``None`` 时自适应推导）。
        max_heading_tokens: ``chunk_text`` 中前置标题路径的最大 Token 预算。
        profile: 切块策略模板（``auto`` / ``laws`` / ``manual`` / ``table`` / ``general``）。
        always_emit_headings: 是否为无正文的纯空结构标题单独产出切块，默认 ``False``。
        table_str_augment: 是否在表格 Markdown 下方附加 ``列名=值`` STR 行记录摘要。

    Returns:
        有序的 ``ChunkRecord`` 切块列表。
    """
    eff_target_tokens = max(64, int(target_tokens))
    profile_cfg = _resolve_profile_params(
        dom,
        requested_profile=profile,
        target_tokens=eff_target_tokens,
        min_chunk_tokens=min_chunk_tokens,
        overlap_tokens=overlap_tokens,
    )
    tag_facets = _flatten_tag_facets(dom.tags)
    drafts: list[_ChunkDraft] = []
    first_heading_fallback: tuple[DOMNode, list[str]] | None = None

    def _effective_body_budget(heading_stack: Sequence[str]) -> int:
        compact_prefix = _compact_heading_prefix(heading_stack, max_heading_tokens)
        prefix_tok = _estimate_token_count(compact_prefix) if compact_prefix else 0
        return max(eff_target_tokens - prefix_tok, max(48, eff_target_tokens // 2))

    def _append_table_drafts(
        node: DOMNode,
        heading_stack: list[str],
        section_heading: DOMNode | None,
    ) -> None:
        grid = node.table_grid
        if grid is None:
            return
        raw_rows, explicit_hdr, vmerge_set, allow_caret = grid.compile_inputs()
        if not raw_rows:
            return

        compiled = compile_logical_table(
            raw_rows,
            max_header_rows=3,
            explicit_header_rows=explicit_hdr,
            vmerge_coords=vmerge_set,
            allow_caret_sentinel=allow_caret,
        )
        if compiled is None:
            return

        if not compiled.logical_rows:
            formatted_empty = format_table_markdown(
                compiled.header_row,
                [],
                kv_header=node.kv_header,
                include_str_lines=False,
                allow_caret_sentinel=allow_caret,
            )
            drafts.append(
                _ChunkDraft(
                    kind="table",
                    nodes=[node],
                    heading_stack=list(heading_stack),
                    raw_text=formatted_empty,
                    section_heading=section_heading,
                    is_clause_atomic=True,
                ),
            )
            return

        data_row_pages: list[int] = (
            [int(page_no) for page_no in grid.row_pages[compiled.header_row_count :]]
            if len(grid.row_pages) >= grid.num_rows and len(grid.row_pages) > compiled.header_row_count
            else []
        )

        batches = partition_table_rows_safecut(compiled, max_rows_per_chunk=max_table_rows_per_chunk)
        row_cursor = 1
        data_offset = 0
        for batch_rows in batches:
            formatted = format_table_markdown(
                compiled.header_row,
                batch_rows,
                kv_header=node.kv_header,
                include_str_lines=table_str_augment,
                row_offset=row_cursor,
                allow_caret_sentinel=allow_caret,
            )
            batch_len = len(batch_rows)
            batch_page_slice = data_row_pages[data_offset : data_offset + batch_len] if data_row_pages else []
            distinct_pages = sorted(set(batch_page_slice))
            page_bboxes = node.meta.get("page_bboxes") if isinstance(node.meta, dict) else None

            def _bbox_for_page(pno: int, _page_bboxes: Any = page_bboxes, _default_bbox: Sequence[int] = node.bbox) -> list[int]:
                if isinstance(_page_bboxes, dict):
                    raw_box = _page_bboxes.get(str(pno))
                    if isinstance(raw_box, (list, tuple)) and len(raw_box) == 4:
                        return [int(raw_box[0]), int(raw_box[1]), int(raw_box[2]), int(raw_box[3])]
                return list(_default_bbox)

            if len(distinct_pages) > 1:
                batch_nodes = [
                    DOMNode(
                        node_id=node.node_id,
                        parent_id=node.parent_id,
                        kind=node.kind,
                        title=node.title,
                        text=node.text,
                        level=node.level,
                        layer=node.layer,
                        page_no=pno,
                        bbox=_bbox_for_page(pno),
                        precision=node.precision,
                    )
                    for pno in distinct_pages
                ]
            elif len(distinct_pages) == 1 and distinct_pages[0] != node.page_no:
                batch_nodes = [
                    DOMNode(
                        node_id=node.node_id,
                        parent_id=node.parent_id,
                        kind=node.kind,
                        title=node.title,
                        text=node.text,
                        level=node.level,
                        layer=node.layer,
                        page_no=distinct_pages[0],
                        bbox=_bbox_for_page(distinct_pages[0]),
                        precision=node.precision,
                    ),
                ]
            else:
                batch_nodes = [node]
            row_cursor += batch_len
            data_offset += batch_len
            drafts.append(
                _ChunkDraft(
                    kind="table",
                    nodes=batch_nodes,
                    heading_stack=list(heading_stack),
                    raw_text=formatted,
                    section_heading=section_heading,
                    is_clause_atomic=True,
                ),
            )

    def _traverse(
        nodes: Sequence[DOMNode],
        heading_stack: list[str],
        section_heading: DOMNode | None,
    ) -> None:
        nonlocal first_heading_fallback
        pending_units: list[tuple[DOMNode, str]] = []
        pending_tokens = 0
        pending_stack: list[str] = list(heading_stack)
        pending_section_heading: DOMNode | None = section_heading

        def _flush_pending_units() -> None:
            nonlocal pending_tokens, pending_stack, pending_section_heading
            if not pending_units:
                return
            units_snapshot = list(pending_units)
            stack_snapshot = list(pending_stack)
            sec_heading_snapshot = pending_section_heading
            pending_units.clear()
            pending_tokens = 0

            body_budget = _effective_body_budget(stack_snapshot)
            is_atomic = bool(sec_heading_snapshot and _is_clause_heading_title(sec_heading_snapshot.title)) or (
                profile_cfg.name == "laws" and len(stack_snapshot) >= 2
            )
            split_pieces = _split_units_with_overlap(
                units_snapshot,
                body_budget=body_budget,
                overlap_tokens=profile_cfg.overlap_tokens,
                min_chunk_tokens=profile_cfg.min_chunk_tokens,
            )
            for piece_text, piece_nodes in split_pieces:
                drafts.append(
                    _ChunkDraft(
                        kind="text",
                        nodes=piece_nodes,
                        heading_stack=list(stack_snapshot),
                        raw_text=piece_text,
                        section_heading=sec_heading_snapshot,
                        is_clause_atomic=is_atomic,
                    ),
                )

        def _buffer_text_unit(
            unit_node: DOMNode,
            unit_text: str,
            target_stack: list[str],
            target_sec_heading: DOMNode | None,
        ) -> None:
            nonlocal pending_tokens, pending_stack, pending_section_heading
            cleaned = unit_text.strip()
            if not cleaned:
                return
            unit_tok = _estimate_token_count(cleaned)

            if pending_units and pending_stack != target_stack:
                _flush_pending_units()

            if not pending_units:
                pending_stack = list(target_stack)
                pending_section_heading = target_sec_heading
                pending_units.append((unit_node, cleaned))
                pending_tokens = unit_tok
                return

            body_budget = _effective_body_budget(pending_stack)
            prev_text = pending_units[-1][1]
            cohesive = _is_cohesive_continuation(prev_text, cleaned)

            # 若当前缓冲区已满 72% 以上且新段落是冒号引导语，提前刷出前序缓冲，确保引导语与其后续列表项同块
            if not cohesive and bool(_LEAD_IN_PATTERN.search(cleaned)) and pending_tokens >= int(body_budget * 0.72):
                _flush_pending_units()
                pending_stack = list(target_stack)
                pending_section_heading = target_sec_heading
                pending_units.append((unit_node, cleaned))
                pending_tokens = unit_tok
                return

            allowed_budget = int(body_budget * profile_cfg.elastic_ratio) if cohesive else body_budget
            if pending_tokens + unit_tok > allowed_budget:
                _flush_pending_units()
                pending_stack = list(target_stack)
                pending_section_heading = target_sec_heading

            pending_units.append((unit_node, cleaned))
            pending_tokens += unit_tok

        for node in nodes:
            if node.layer != ContentLayer.BODY:
                continue

            if node.kind == "heading":
                raw_title = node.title.strip()
                raw_body = node.text.strip()
                if raw_body and raw_title and _norm_compact(raw_body) == _norm_compact(raw_title):
                    raw_body = ""

                body_children = [child for child in node.children if child.layer == ContentLayer.BODY]

                # 无子节点且无独立正文的叶级节点：区分“误标为标题的条款长句”与“纯空结构标题”
                if not body_children and not raw_body:
                    classified = _classify_childless_heading(raw_title)
                    if classified is not None:
                        clause_anchor, clause_prose = classified
                        if clause_anchor:
                            _flush_pending_units()
                            clause_stack = [*heading_stack, clause_anchor] if clause_anchor != heading_stack[-1] else list(heading_stack)
                            _buffer_text_unit(node, clause_prose, clause_stack, node)
                            _flush_pending_units()
                        else:
                            # 普通句子被 Word outlineLvl 误标为标题：直接并入当前章节段落流，不污染 heading_stack
                            _buffer_text_unit(node, clause_prose, heading_stack, section_heading)
                        continue

                    next_stack = [*heading_stack, raw_title] if raw_title and raw_title != heading_stack[-1] else list(heading_stack)
                    if first_heading_fallback is None and raw_title:
                        first_heading_fallback = (node, next_stack)
                    if always_emit_headings and raw_title:
                        _flush_pending_units()
                        drafts.append(
                            _ChunkDraft(
                                kind="text",
                                nodes=[node],
                                heading_stack=next_stack,
                                raw_text=raw_title,
                                section_heading=node,
                                is_clause_atomic=_is_clause_heading_title(raw_title),
                            ),
                        )
                    continue

                _flush_pending_units()
                next_stack = [*heading_stack, raw_title] if raw_title and raw_title != heading_stack[-1] else list(heading_stack)
                if first_heading_fallback is None and raw_title:
                    first_heading_fallback = (node, next_stack)

                if body_children:
                    if raw_body:
                        synthetic_lead = DOMNode(
                            node_id=node.node_id,
                            parent_id=node.parent_id,
                            kind="paragraph",
                            title="",
                            text=raw_body,
                            level=node.level,
                            layer=node.layer,
                            page_no=node.page_no,
                            bbox=list(node.bbox),
                            precision=node.precision,
                        )
                        _traverse([synthetic_lead, *body_children], next_stack, node)
                    else:
                        _traverse(body_children, next_stack, node)
                elif raw_body:
                    _buffer_text_unit(node, raw_body, next_stack, node)
                    _flush_pending_units()
                continue

            if node.kind == "table":
                _flush_pending_units()
                _append_table_drafts(node, heading_stack, section_heading)
                continue

            if node.kind == "NodeVisionSkip":
                _flush_pending_units()
                if node.text.strip():
                    drafts.append(
                        _ChunkDraft(
                            kind="vision_skip",
                            nodes=[node],
                            heading_stack=list(heading_stack),
                            raw_text=node.text.strip(),
                            section_heading=section_heading,
                            is_clause_atomic=True,
                        ),
                    )
                continue

            if node.kind in _FIGURE_NODE_KINDS:
                if node.table_grid is not None:
                    _flush_pending_units()
                    _append_table_drafts(node, heading_stack, section_heading)
                    continue
                fig_text = _format_figure_node_text(node)
                if not fig_text:
                    continue
                fig_tok = _estimate_token_count(fig_text)
                body_budget = _effective_body_budget(heading_stack)
                prev_has_fig_lead = bool(pending_units) and bool(_LEAD_IN_PATTERN.search(pending_units[-1][1]))
                if fig_tok <= max(220, body_budget // 2) or prev_has_fig_lead:
                    _buffer_text_unit(node, fig_text, heading_stack, section_heading)
                else:
                    _flush_pending_units()
                    _buffer_text_unit(node, fig_text, heading_stack, section_heading)
                    _flush_pending_units()
                continue

            para_text = node.text.strip()
            if not para_text:
                continue
            article_match = _CLAUSE_ARTICLE_PATTERN.match(para_text)
            if article_match is not None:
                article_anchor = article_match.group(0).strip()
                clause_stack = [*heading_stack, article_anchor] if article_anchor != heading_stack[-1] else list(heading_stack)
                _flush_pending_units()
                _buffer_text_unit(node, para_text, clause_stack, section_heading)
                _flush_pending_units()
                continue
            _buffer_text_unit(node, para_text, heading_stack, section_heading)

        _flush_pending_units()

    _traverse(dom.root_nodes, [dom.doc_title], None)

    if not drafts and first_heading_fallback is not None:
        fb_node, fb_stack = first_heading_fallback
        drafts.append(
            _ChunkDraft(
                kind="text",
                nodes=[fb_node],
                heading_stack=fb_stack,
                raw_text=fb_node.title.strip() or dom.doc_title,
                section_heading=fb_node,
                is_clause_atomic=False,
            ),
        )

    coalesced_drafts = _coalesce_drafts(
        drafts,
        profile=profile_cfg,
        target_tokens=eff_target_tokens,
        max_heading_tokens=max_heading_tokens,
    )

    # 统计每个章节标题下的直接切块数与被子标题引用的情况，构建 section_anchor 父子回溯拓扑
    direct_count_by_sec_id: dict[str, int] = {}
    referenced_parent_sec_ids: set[str] = set()
    claimed_primary_node_ids: set[str] = set()

    for draft in coalesced_drafts:
        primary_node = draft.nodes[0]
        claimed_primary_node_ids.add(primary_node.node_id)
        if draft.section_heading is not None:
            sec_id = draft.section_heading.node_id
            direct_count_by_sec_id[sec_id] = direct_count_by_sec_id.get(sec_id, 0) + 1
            if draft.section_heading.parent_id:
                referenced_parent_sec_ids.add(draft.section_heading.parent_id)
        if primary_node.parent_id:
            referenced_parent_sec_ids.add(primary_node.parent_id)

    anchored_sec_ids: set[str] = set()
    chunks: list[ChunkRecord] = []

    for chunk_index, draft in enumerate(coalesced_drafts):
        anchor_node = draft.nodes[0]
        sec_heading = draft.section_heading

        emit_node_id = anchor_node.node_id
        emit_parent_node_id = anchor_node.parent_id

        if sec_heading is not None:
            sec_id = sec_heading.node_id
            needs_section_anchor = direct_count_by_sec_id.get(sec_id, 0) >= 2 or sec_id in referenced_parent_sec_ids
            if needs_section_anchor and sec_id not in anchored_sec_ids and sec_id not in claimed_primary_node_ids:
                emit_node_id = sec_id
                emit_parent_node_id = sec_heading.parent_id
                anchored_sec_ids.add(sec_id)
            elif sec_id in anchored_sec_ids and emit_node_id != sec_id:
                emit_parent_node_id = sec_id

        full_heading_path = " > ".join(seg for seg in draft.heading_stack if seg)
        compact_prefix = _compact_heading_prefix(draft.heading_stack, max_heading_tokens)
        chunk_text = f"{compact_prefix}\n{draft.raw_text}" if compact_prefix else draft.raw_text
        prov_boxes = _build_prov_boxes(
            draft.nodes,
            override_bbox=draft.override_bbox,
            extra_asset_refs=draft.extra_asset_refs,
        )
        page_start = int(prov_boxes[0]["page_no"]) if prov_boxes else anchor_node.page_no

        chunks.append(
            ChunkRecord(
                chunk_uid=deterministic_uuid5("chunk", build_uid, chunk_index),
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_uid,
                doc_version=doc_version,
                build_uid=build_uid,
                chunk_index=chunk_index,
                node_id=emit_node_id,
                parent_node_id=emit_parent_node_id,
                doc_title=dom.doc_title,
                heading_path=full_heading_path,
                chunk_text=chunk_text,
                raw_text=draft.raw_text,
                page_start=page_start,
                std_code=dom.std_series_key,
                doc_year=dom.std_year,
                tag_facets=list(tag_facets),
                prov_boxes=prov_boxes,
                token_count=_estimate_token_count(chunk_text),
            ),
        )

    return chunks


__all__ = [
    "chunk_unified_dom",
]
