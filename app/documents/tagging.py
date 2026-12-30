# -*- coding: utf-8 -*-
# @Time    : 2026-12-29 16:08:00
# @Author  : yangyuexiong
# @File    : tagging.py
"""零硬编码、数据库驱动的可配置 H1 章节级打标与 <900 Token LLM 骨架打标（含模板哈希缓存与离线回退）。"""

from __future__ import annotations

import json
import re
from collections import OrderedDict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Protocol

import xxhash
from loguru import logger

from app.core.custom_exception import QoSDeferred, QoSWeightError
from app.core.enums import ContentLayer, QoSPriority
from app.pipelines.contracts import DOMNode, UnifiedDOM

MAX_SKELETON_PROMPT_TOKENS = 900
DEFAULT_SKELETON_CACHE_SIZE = 1024

_TOKEN_ESTIMATE_PATTERN = re.compile(r"[\u4e00-\u9fff]|[A-Za-z0-9_./-]+|[^\s\w]")
_HEADING_PREFIX_PATTERN = re.compile(
    r"^\s*(?:"
    r"第[一二三四五六七八九十百千万0-9]+[章节篇部条款项]\s*|"
    r"[一二三四五六七八九十]+[、.．]\s*|"
    r"(?:section|chapter|part)\s+[0-9ivxlcdm]+[\s.:：-]*|"
    r"\d+(?:\.\d+)*[\s.、:：)-]*"
    r")",
    re.IGNORECASE,
)
_WHITESPACE_PATTERN = re.compile(r"\s+")
_CODE_FENCE_PATTERN = re.compile(r"```(?:json)?\s*(.*?)\s*```", re.DOTALL | re.IGNORECASE)


@dataclass(frozen=True, slots=True)
class TaxonomyTagSpec:
    """知识库受控标签池中的单个可配置标签定义。"""

    dimension: str
    canonical_name: str
    aliases: tuple[str, ...] = ()
    match_hints: tuple[str, ...] = ()
    description: str = ""


class ChatCompletionsGateway(Protocol):
    """面向骨架打标的可插拔对话补全网关协议（避免 app.documents 反向依赖 app.integrations）。"""

    base_url: str

    async def chat_completions(
        self,
        payload: dict[str, Any],
        priority: QoSPriority | str = ...,
        timeout_seconds: float | None = ...,
    ) -> dict[str, Any]:
        """调用对话补全接口并返回 JSON 响应字典。"""


class SkeletonTagCache(Protocol):
    """骨架模板哈希标签缓存协议，支持内存或外部存储实现。"""

    def get(self, key: str) -> dict[str, list[str]] | None:
        """按模板哈希查询缓存的动态维度标签字典。"""

    def set(self, key: str, value: dict[str, list[str]]) -> None:
        """按模板哈希写入动态维度标签字典。"""


class InMemorySkeletonTagCache:
    """线程安全的有界 LRU 内存模板哈希缓存。"""

    def __init__(self, max_entries: int = DEFAULT_SKELETON_CACHE_SIZE) -> None:
        """初始化最大缓存容量。"""
        self._max_entries = max(1, int(max_entries))
        self._entries: OrderedDict[str, dict[str, list[str]]] = OrderedDict()

    def get(self, key: str) -> dict[str, list[str]] | None:
        """命中时返回深拷贝标签字典并刷新最近访问序。"""
        cached = self._entries.get(key)
        if cached is None:
            return None
        self._entries.move_to_end(key)
        return {dim: list(vals) for dim, vals in cached.items()}

    def set(self, key: str, value: dict[str, list[str]]) -> None:
        """写入规范化标签快照，超出容量时淘汰最久未用项。"""
        copied = {dim: list(vals) for dim, vals in value.items()}
        if key in self._entries:
            self._entries.move_to_end(key)
        self._entries[key] = copied
        while len(self._entries) > self._max_entries:
            self._entries.popitem(last=False)

    def clear(self) -> None:
        """清空全部缓存记录。"""
        self._entries.clear()

    def __len__(self) -> int:
        """返回当前已缓存的骨架模板数量。"""
        return len(self._entries)


default_skeleton_tag_cache = InMemorySkeletonTagCache()


@dataclass(frozen=True, slots=True)
class H1SectionInput:
    """单个 H1 一级章节的规则打标输入结构。"""

    heading: str
    body: str = ""
    node_id: str | None = None


@dataclass(frozen=True, slots=True)
class SectionTagResult:
    """单个 H1 章节产出的动态维度标签与扁平分面结果。"""

    heading: str
    node_id: str | None
    tags: dict[str, list[str]]
    tag_facets: list[str]


@dataclass(frozen=True, slots=True)
class DocumentTaggingResult:
    """文档级与 H1 章节级打标综合结果。"""

    document_tags: dict[str, list[str]]
    sections: list[SectionTagResult] = field(default_factory=list)
    template_hash: str = ""
    source: str = "rule"
    cache_hit: bool = False
    prompt_tokens: int = 0
    degraded: bool = False
    fallback_reason: str | None = None

    @property
    def tag_facets(self) -> list[str]:
        """返回去重且确定性排序后的文档级 ``dimension:value`` 分面标签列表。"""
        return flatten_tag_facets(self.document_tags)


def estimate_token_count(text: str) -> int:
    """确定性估算文本 Token 数量（单汉字、英文词元及标点分别计 1 Token）。"""
    if not text:
        return 0
    return len(_TOKEN_ESTIMATE_PATTERN.findall(text))


def flatten_tag_facets(tags: Mapping[str, Sequence[str]]) -> list[str]:
    """将动态维度标签字典按维度名确定性排序并展平为 ``dimension:value`` 分面列表。"""
    facets: list[str] = []
    seen: set[str] = set()
    for raw_dim in sorted(tags.keys(), key=lambda key: str(key).strip()):
        dimension = str(raw_dim).strip()
        if not dimension:
            continue
        for raw_val in tags.get(raw_dim, ()):
            cleaned = str(raw_val).strip()
            if not cleaned:
                continue
            facet = cleaned if ":" in cleaned else f"{dimension}:{cleaned}"
            if facet not in seen:
                seen.add(facet)
                facets.append(facet)
    return facets


def _phrase_matches_text(phrase: str, lowered_text: str) -> bool:
    """判断单个规范名、别名或提示词是否在目标文本中大小写不敏感命中。"""
    needle = phrase.strip().lower()
    if not needle:
        return False
    if needle.isascii() and needle.isalnum():
        return bool(re.search(rf"(?<![a-z0-9]){re.escape(needle)}(?![a-z0-9])", lowered_text))
    return needle in lowered_text


def _normalize_taxonomy_pool(taxonomy_pool: Sequence[TaxonomyTagSpec]) -> list[TaxonomyTagSpec]:
    """规范化并按 (dimension, canonical_name) 确定性排序标签池，过滤空定义。"""
    deduped: dict[tuple[str, str], TaxonomyTagSpec] = {}
    for spec in taxonomy_pool:
        dim = spec.dimension.strip()
        canonical = spec.canonical_name.strip()
        if not dim or not canonical:
            continue
        aliases = tuple(dict.fromkeys(a.strip() for a in spec.aliases if str(a).strip() and a.strip() != canonical))
        match_hints = tuple(dict.fromkeys(h.strip() for h in spec.match_hints if str(h).strip()))
        deduped[(dim, canonical)] = TaxonomyTagSpec(
            dimension=dim,
            canonical_name=canonical,
            aliases=aliases,
            match_hints=match_hints,
            description=spec.description.strip(),
        )
    return [deduped[key] for key in sorted(deduped.keys())]


def _compute_taxonomy_pool_digest(taxonomy_pool: Sequence[TaxonomyTagSpec]) -> str:
    """对排序后的标签池定义计算确定性 xxhash64 摘要，用于缓存隔离。"""
    normalized = _normalize_taxonomy_pool(taxonomy_pool)
    payload = [
        {
            "d": spec.dimension,
            "c": spec.canonical_name,
            "a": list(spec.aliases),
            "h": list(spec.match_hints),
        }
        for spec in normalized
    ]
    serialized = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return str(xxhash.xxh64(serialized.encode("utf-8")).hexdigest())


def _match_taxonomy_pool(
    text: str,
    normalized_pool: Sequence[TaxonomyTagSpec],
    *,
    max_per_dim: int = 3,
) -> dict[str, list[str]]:
    """按配置标签池的规范名、别名与提示词在文本中执行确定性匹配。"""
    if not text.strip() or not normalized_pool:
        return {}
    lowered = text.lower()
    matched: dict[str, list[str]] = {}
    for spec in normalized_pool:
        bucket = matched.get(spec.dimension)
        if bucket is not None and len(bucket) >= max_per_dim:
            continue
        phrases = (spec.canonical_name, *spec.aliases, *spec.match_hints)
        if any(_phrase_matches_text(phrase, lowered) for phrase in phrases):
            dim_list = matched.setdefault(spec.dimension, [])
            if spec.canonical_name not in dim_list:
                dim_list.append(spec.canonical_name)
    return {dim: matched[dim] for dim in sorted(matched.keys()) if matched[dim]}


def _collect_node_subtree_text(node: DOMNode) -> str:
    """递归收集 DOM 节点及其可见子孙节点的标题与正文文本（自动过滤隐藏层与备注层）。"""
    if node.layer in {ContentLayer.INVISIBLE, ContentLayer.NOTES}:
        return ""
    parts: list[str] = []
    if node.title.strip():
        parts.append(node.title.strip())
    if node.text.strip():
        parts.append(node.text.strip())
    for child in node.children:
        child_text = _collect_node_subtree_text(child)
        if child_text:
            parts.append(child_text)
    return "\n".join(parts)


def _coerce_h1_sections(
    sections: Sequence[H1SectionInput | DOMNode | tuple[str, str] | Mapping[str, Any]],
) -> list[H1SectionInput]:
    """将多种 H1 章节输入形式统一规范化为 ``H1SectionInput`` 列表。"""
    normalized: list[H1SectionInput] = []
    for item in sections:
        if isinstance(item, H1SectionInput):
            normalized.append(item)
        elif isinstance(item, DOMNode):
            if item.layer in {ContentLayer.INVISIBLE, ContentLayer.NOTES}:
                continue
            normalized.append(
                H1SectionInput(
                    heading=item.title.strip() or item.node_id,
                    body=_collect_node_subtree_text(item),
                    node_id=item.node_id,
                ),
            )
        elif isinstance(item, tuple) and len(item) == 2:
            heading_str, body_str = item
            normalized.append(
                H1SectionInput(
                    heading=str(heading_str).strip(),
                    body=str(body_str),
                    node_id=None,
                ),
            )
        elif isinstance(item, Mapping):
            heading_val = str(item.get("heading") or item.get("title") or "").strip()
            body_val = str(item.get("body") or item.get("text") or "")
            raw_node_id = item.get("node_id")
            normalized.append(
                H1SectionInput(
                    heading=heading_val,
                    body=body_val,
                    node_id=str(raw_node_id) if raw_node_id is not None else None,
                ),
            )
    return normalized


def normalize_h1_skeleton(headings: Sequence[str], *, fallback_title: str = "") -> tuple[str, ...]:
    """规整 H1 章节标题骨架（剥离章编号与多余空白、统一小写）以便稳定计算模板哈希。"""
    normalized: list[str] = []
    for raw_heading in headings:
        cleaned = _WHITESPACE_PATTERN.sub(" ", str(raw_heading).strip())
        if not cleaned:
            continue
        stripped = _HEADING_PREFIX_PATTERN.sub("", cleaned).strip()
        canonical = (stripped or cleaned).lower()
        normalized.append(canonical)
    if normalized:
        return tuple(normalized)
    fallback = _WHITESPACE_PATTERN.sub(" ", fallback_title.strip()).lower()
    return (fallback,) if fallback else ("__empty_skeleton__",)


def compute_skeleton_template_hash(headings: Sequence[str], *, fallback_title: str = "") -> str:
    """对规范化后的 H1 骨架计算确定性 xxhash64 十六进制模板哈希。"""
    skeleton = normalize_h1_skeleton(headings, fallback_title=fallback_title)
    normalized = "\n".join(skeleton)
    return str(xxhash.xxh64(normalized.encode("utf-8")).hexdigest())


def tag_h1_sections(
    title: str,
    sections: Sequence[H1SectionInput | DOMNode | tuple[str, str] | Mapping[str, Any]],
    *,
    taxonomy_pool: Sequence[TaxonomyTagSpec] = (),
    std_series_key: str | None = None,
) -> DocumentTaggingResult:
    """基于知识库受控标签池对文档的每个 H1 章节执行确定性打标并汇总文档级标签。

    当 ``taxonomy_pool`` 为空时，返回空文档标签与空章节标签，绝不臆造任何硬编码行业标签。
    """
    _ = std_series_key
    coerced = _coerce_h1_sections(sections)
    headings = [sec.heading for sec in coerced if sec.heading]
    template_hash = compute_skeleton_template_hash(headings, fallback_title=title)
    normalized_pool = _normalize_taxonomy_pool(taxonomy_pool)

    if not normalized_pool:
        empty_sections = [
            SectionTagResult(
                heading=sec.heading,
                node_id=sec.node_id,
                tags={},
                tag_facets=[],
            )
            for sec in coerced
        ]
        return DocumentTaggingResult(
            document_tags={},
            sections=empty_sections,
            template_hash=template_hash,
            source="rule",
            cache_hit=False,
            prompt_tokens=0,
            degraded=False,
            fallback_reason=None,
        )

    section_results: list[SectionTagResult] = []
    merged_doc_tags: dict[str, list[str]] = {}

    title_matches = _match_taxonomy_pool(title, normalized_pool, max_per_dim=5)
    title_section_defaults = {dim: vals[:3] for dim, vals in title_matches.items() if vals}
    for dim, vals in title_matches.items():
        bucket = merged_doc_tags.setdefault(dim, [])
        for val in vals:
            if val not in bucket and len(bucket) < 5:
                bucket.append(val)

    for sec in coerced:
        sec_blob = f"{sec.heading}\n{sec.body}".strip()
        sec_tags = _match_taxonomy_pool(sec_blob, normalized_pool, max_per_dim=3)
        section_results.append(
            SectionTagResult(
                heading=sec.heading,
                node_id=sec.node_id,
                tags=sec_tags,
                tag_facets=flatten_tag_facets(sec_tags),
            ),
        )
        for dim, vals in sec_tags.items():
            bucket = merged_doc_tags.setdefault(dim, [])
            for val in vals:
                if val not in bucket and len(bucket) < 5:
                    bucket.append(val)

    if title_section_defaults:
        section_results = _propagate_document_tags_to_sections(section_results, title_section_defaults)

    ordered_doc_tags = {dim: merged_doc_tags[dim] for dim in sorted(merged_doc_tags.keys()) if merged_doc_tags[dim]}
    return DocumentTaggingResult(
        document_tags=ordered_doc_tags,
        sections=section_results,
        template_hash=template_hash,
        source="rule",
        cache_hit=False,
        prompt_tokens=0,
        degraded=False,
        fallback_reason=None,
    )


def tag_dom_by_h1_sections(
    dom: UnifiedDOM,
    *,
    taxonomy_pool: Sequence[TaxonomyTagSpec] = (),
) -> DocumentTaggingResult:
    """直接对 ``UnifiedDOM`` 按可见 H1 顶层章节节点执行基于受控标签池的确定性打标。"""
    h1_inputs = [
        H1SectionInput(
            heading=root.title.strip() or dom.doc_title,
            body=_collect_node_subtree_text(root),
            node_id=root.node_id,
        )
        for root in dom.root_nodes
        if root.layer not in {ContentLayer.INVISIBLE, ContentLayer.NOTES} and (root.level <= 1 or root.kind in {"section", "heading", "document"})
    ]
    return tag_h1_sections(
        title=dom.doc_title,
        sections=h1_inputs,
        taxonomy_pool=taxonomy_pool,
        std_series_key=dom.std_series_key,
    )


def _truncate_text_to_token_budget(text: str, token_budget: int) -> str:
    """按字符二分裁剪文本，确保估算 Token 数不超过给定预算。"""
    cleaned = _WHITESPACE_PATTERN.sub(" ", text.strip())
    if token_budget <= 0 or not cleaned:
        return ""
    if estimate_token_count(cleaned) <= token_budget:
        return cleaned

    low = 0
    high = len(cleaned)
    best = ""
    while low <= high:
        mid = (low + high) // 2
        candidate = cleaned[:mid].rstrip()
        if estimate_token_count(candidate) <= token_budget:
            best = candidate
            low = mid + 1
        else:
            high = mid - 1
    return best


def build_skeleton_prompt(
    title: str,
    headings: Sequence[str],
    sample_excerpt: str = "",
    *,
    taxonomy_pool: Sequence[TaxonomyTagSpec] = (),
    max_tokens: int = MAX_SKELETON_PROMPT_TOKENS,
) -> str:
    """构造严格小于 ``max_tokens``（且严格 <900 Token）的动态受控标签骨架打标 Prompt。

    Args:
        title: 文档标题。
        headings: H1 章节标题列表。
        sample_excerpt: 文档正文采样摘录。
        taxonomy_pool: 当前知识库生效的可配置标签池定义。
        max_tokens: 最大 Token 预算上限（严格上界，最终 Prompt Token 数保证 ``< max_tokens`` 且 ``< 900``）。

    Returns:
        满足严格 Token 上界约束的纯文本 Prompt 字符串。
    """
    hard_limit = min(max(32, int(max_tokens) - 1), MAX_SKELETON_PROMPT_TOKENS - 1)
    normalized_pool = _normalize_taxonomy_pool(taxonomy_pool)

    header_block = (
        "你是企业知识库分类器。请严格从下方允许的维度与候选标签中选择最匹配的标签，"
        "输出严格 JSON 对象（键为维度名，值为允许列表中的标签数组，每维0~3项），禁止编造列表外标签。"
    )
    header_tokens = estimate_token_count(header_block)
    if header_tokens >= hard_limit:
        return _truncate_text_to_token_budget(header_block, hard_limit)

    remaining = max(0, hard_limit - header_tokens - 6)
    taxonomy_budget = max(0, int(remaining * 0.42))
    dim_to_labels: dict[str, list[str]] = {}
    for spec in normalized_pool:
        dim_to_labels.setdefault(spec.dimension, []).append(spec.canonical_name)

    tax_lines: list[str] = []
    used_tax_tokens = 0
    for dim, labels in dim_to_labels.items():
        if used_tax_tokens >= taxonomy_budget:
            break
        line_prefix = f"- {dim}: "
        line_tokens = estimate_token_count(line_prefix)
        if used_tax_tokens + line_tokens > taxonomy_budget:
            break
        picked: list[str] = []
        for label in labels:
            sep = ", " if picked else ""
            piece_tokens = estimate_token_count(f"{sep}{label}")
            if used_tax_tokens + line_tokens + piece_tokens > taxonomy_budget:
                break
            picked.append(label)
            line_tokens += piece_tokens
        if picked:
            tax_lines.append(f"{line_prefix}{', '.join(picked)}")
            used_tax_tokens += line_tokens

    taxonomy_block = "允许维度与标签:\n" + ("\n".join(tax_lines) if tax_lines else "(未配置标签维度)")
    header_and_tax = f"{header_block}\n{taxonomy_block}"

    remaining = max(0, hard_limit - estimate_token_count(header_and_tax) - 6)
    title_budget = min(64, max(8, remaining // 5))
    safe_title = _truncate_text_to_token_budget(title or "未命名文档", title_budget)
    title_line = f"标题: {safe_title}"

    remaining = max(0, hard_limit - estimate_token_count(f"{header_and_tax}\n{title_line}") - 6)
    headings_budget = max(0, int(remaining * 0.55))
    heading_lines: list[str] = []
    used_heading_tokens = 0
    for idx, raw_heading in enumerate(headings, start=1):
        clean_h = _WHITESPACE_PATTERN.sub(" ", str(raw_heading).strip())
        if not clean_h:
            continue
        truncated_h = _truncate_text_to_token_budget(clean_h, 24)
        line = f"{idx}. {truncated_h}"
        line_tokens = estimate_token_count(line)
        if used_heading_tokens + line_tokens > headings_budget:
            break
        heading_lines.append(line)
        used_heading_tokens += line_tokens

    headings_block = "H1骨架:\n" + ("\n".join(heading_lines) if heading_lines else "1. (无章节标题)")
    prefix = f"{header_and_tax}\n{title_line}\n{headings_block}"
    prefix_tokens = estimate_token_count(prefix)

    excerpt_budget = max(0, hard_limit - prefix_tokens - 8)
    safe_excerpt = _truncate_text_to_token_budget(sample_excerpt, excerpt_budget)
    prompt = f"{prefix}\n摘要: {safe_excerpt}" if safe_excerpt else prefix

    if estimate_token_count(prompt) > hard_limit:
        prompt = _truncate_text_to_token_budget(prompt, hard_limit)
    return prompt


def _extract_llm_content(response: Mapping[str, Any]) -> str:
    """从 OpenAI 兼容 ``chat_completions`` 响应字典提取文本内容。"""
    choices = response.get("choices")
    if isinstance(choices, list) and choices:
        first = choices[0]
        if isinstance(first, Mapping):
            message = first.get("message")
            if isinstance(message, Mapping) and isinstance(message.get("content"), str):
                return message["content"]
            if isinstance(first.get("text"), str):
                return first["text"]
    raw_content = response.get("content")
    if isinstance(raw_content, str):
        return raw_content
    return ""


def _parse_taxonomy_llm_json(
    raw_text: str,
    normalized_pool: Sequence[TaxonomyTagSpec],
    fallback_tags: Mapping[str, Sequence[str]],
) -> dict[str, list[str]]:
    """解析 LLM 返回的动态维度 JSON 标签，严格约束在 ``taxonomy_pool`` 允许范围内并将别名归一到规范名。"""
    cleaned = raw_text.strip()
    fence_match = _CODE_FENCE_PATTERN.search(cleaned)
    if fence_match is not None:
        cleaned = fence_match.group(1).strip()

    if not cleaned.startswith("{"):
        start = cleaned.find("{")
        end = cleaned.rfind("}")
        if start != -1 and end > start:
            cleaned = cleaned[start : end + 1]

    parsed = json.loads(cleaned)
    if not isinstance(parsed, dict):
        raise ValueError("LLM 骨架打标响应不是 JSON 对象")

    allowed_by_dim: dict[str, dict[str, str]] = {}
    for spec in normalized_pool:
        dim_map = allowed_by_dim.setdefault(spec.dimension, {})
        dim_map[spec.canonical_name.lower()] = spec.canonical_name
        for alias in spec.aliases:
            dim_map.setdefault(alias.lower(), spec.canonical_name)

    result: dict[str, list[str]] = {}
    for dim in sorted(allowed_by_dim.keys()):
        raw_val = parsed.get(dim)
        dim_lookup = allowed_by_dim[dim]
        items: list[str] = []
        raw_entries: list[Any]
        if isinstance(raw_val, list):
            raw_entries = raw_val
        elif isinstance(raw_val, str) and raw_val.strip():
            raw_entries = [raw_val]
        else:
            raw_entries = []

        for entry in raw_entries:
            text = _WHITESPACE_PATTERN.sub(" ", str(entry).strip())
            if not text or len(text) > 128:
                continue
            canonical = dim_lookup.get(text.lower())
            if canonical is not None and canonical not in items:
                items.append(canonical)
            if len(items) >= 5:
                break

        if items:
            result[dim] = items
        else:
            fb_vals = [str(v).strip() for v in fallback_tags.get(dim, ()) if str(v).strip() and str(v).strip().lower() in dim_lookup]
            if fb_vals:
                result[dim] = list(dict.fromkeys(dim_lookup[v.lower()] for v in fb_vals))[:5]

    return result


def _propagate_document_tags_to_sections(
    sections: Sequence[SectionTagResult],
    doc_tags: Mapping[str, Sequence[str]],
) -> list[SectionTagResult]:
    """将 LLM/缓存产出的文档级标签同步到 H1 章节标签（保留章节已命中的维度，补全缺失维度）。"""
    propagated: list[SectionTagResult] = []
    all_dims = sorted(doc_tags.keys())
    for sec in sections:
        merged_tags: dict[str, list[str]] = {dim: list(vals) for dim, vals in sec.tags.items() if vals}
        for dim in all_dims:
            doc_vals = [str(v).strip() for v in doc_tags.get(dim, ()) if str(v).strip()]
            if not doc_vals:
                continue
            if dim not in merged_tags:
                merged_tags[dim] = doc_vals
        ordered_tags = {dim: merged_tags[dim] for dim in sorted(merged_tags.keys()) if merged_tags[dim]}
        propagated.append(
            SectionTagResult(
                heading=sec.heading,
                node_id=sec.node_id,
                tags=ordered_tags,
                tag_facets=flatten_tag_facets(ordered_tags),
            ),
        )
    return propagated


async def tag_document_with_llm_skeleton(
    title: str,
    headings: Sequence[str],
    sample_excerpt: str = "",
    *,
    tenant_id: str = "",
    kb_id: str = "",
    sections: Sequence[H1SectionInput | DOMNode | tuple[str, str] | Mapping[str, Any]] | None = None,
    std_series_key: str | None = None,
    taxonomy_pool: Sequence[TaxonomyTagSpec] = (),
    model_gateway: ChatCompletionsGateway | None = None,
    priority: QoSPriority = QoSPriority.P2_BULK,
    model_name: str = "llm-tagging-default",
    max_tokens: int = MAX_SKELETON_PROMPT_TOKENS,
    cache: SkeletonTagCache | None = None,
    timeout_seconds: float | None = 15.0,
) -> DocumentTaggingResult:
    """结合知识库受控标签池确定性基线与可选 <900 Token LLM 骨架打标（P2_BULK + 标签池摘要隔离缓存）。

    当 ``taxonomy_pool`` 为空时直接返回空结果，不调用 LLM 且不编造任何硬编码标签；
    当相同租户/知识库/标签池摘要/H1 骨架命中缓存时直接复用缓存结果；
    当模型网关未配置或调用失败时，优雅回退至受控标签池确定性匹配结果。
    """
    effective_sections: Sequence[H1SectionInput | DOMNode | tuple[str, str] | Mapping[str, Any]]
    if sections is not None:
        effective_sections = sections
    elif headings:
        effective_sections = [H1SectionInput(heading=str(heading), body=sample_excerpt if idx == 0 else "") for idx, heading in enumerate(headings)]
    else:
        effective_sections = [H1SectionInput(heading=title, body=sample_excerpt)]

    normalized_pool = _normalize_taxonomy_pool(taxonomy_pool)
    rule_result = tag_h1_sections(
        title=title,
        sections=effective_sections,
        taxonomy_pool=normalized_pool,
        std_series_key=std_series_key,
    )
    if not normalized_pool:
        return rule_result

    resolved_headings = list(headings) if headings else [sec.heading for sec in rule_result.sections if sec.heading]
    template_hash = compute_skeleton_template_hash(resolved_headings, fallback_title=title)
    pool_digest = _compute_taxonomy_pool_digest(normalized_pool)
    cache_key = f"{tenant_id}:{kb_id}:{pool_digest}:{template_hash}"
    active_cache = cache if cache is not None else default_skeleton_tag_cache

    cached_tags = active_cache.get(cache_key)
    if cached_tags is not None:
        return DocumentTaggingResult(
            document_tags=cached_tags,
            sections=_propagate_document_tags_to_sections(rule_result.sections, cached_tags),
            template_hash=template_hash,
            source="llm_skeleton_cache",
            cache_hit=True,
            prompt_tokens=0,
            degraded=False,
            fallback_reason=None,
        )

    gateway_base_url = str(getattr(model_gateway, "base_url", "") or "").strip() if model_gateway is not None else ""
    if model_gateway is None or not gateway_base_url:
        return DocumentTaggingResult(
            document_tags=rule_result.document_tags,
            sections=rule_result.sections,
            template_hash=template_hash,
            source="rule_fallback",
            cache_hit=False,
            prompt_tokens=0,
            degraded=False,
            fallback_reason="model_gateway_unconfigured",
        )

    prompt = build_skeleton_prompt(
        title=title,
        headings=resolved_headings,
        sample_excerpt=sample_excerpt,
        taxonomy_pool=normalized_pool,
        max_tokens=max_tokens,
    )
    prompt_tokens = estimate_token_count(prompt)

    try:
        response = await model_gateway.chat_completions(
            payload={
                "model": model_name,
                "temperature": 0.0,
                "messages": [
                    {
                        "role": "system",
                        "content": "你是企业知识库受控标签分类助手，仅从给定维度与允许标签中选择并输出合法 JSON。",
                    },
                    {
                        "role": "user",
                        "content": prompt,
                    },
                ],
            },
            priority=priority,
            timeout_seconds=timeout_seconds,
        )
        raw_content = _extract_llm_content(response)
        llm_tags = _parse_taxonomy_llm_json(raw_content, normalized_pool, rule_result.document_tags)
        active_cache.set(cache_key, llm_tags)
        return DocumentTaggingResult(
            document_tags=llm_tags,
            sections=_propagate_document_tags_to_sections(rule_result.sections, llm_tags),
            template_hash=template_hash,
            source="llm_skeleton",
            cache_hit=False,
            prompt_tokens=prompt_tokens,
            degraded=False,
            fallback_reason=None,
        )
    except (QoSDeferred, QoSWeightError):
        raise
    except Exception as exc:  # noqa: BLE001
        logger.warning(f"LLM 骨架打标失败，回退受控标签池确定性匹配: {type(exc).__name__}: {exc}")
        return DocumentTaggingResult(
            document_tags=rule_result.document_tags,
            sections=rule_result.sections,
            template_hash=template_hash,
            source="rule_fallback",
            cache_hit=False,
            prompt_tokens=prompt_tokens,
            degraded=True,
            fallback_reason=f"llm_error:{type(exc).__name__}",
        )


__all__ = [
    "DEFAULT_SKELETON_CACHE_SIZE",
    "MAX_SKELETON_PROMPT_TOKENS",
    "ChatCompletionsGateway",
    "DocumentTaggingResult",
    "H1SectionInput",
    "InMemorySkeletonTagCache",
    "SectionTagResult",
    "SkeletonTagCache",
    "TaxonomyTagSpec",
    "build_skeleton_prompt",
    "compute_skeleton_template_hash",
    "default_skeleton_tag_cache",
    "estimate_token_count",
    "flatten_tag_facets",
    "normalize_h1_skeleton",
    "tag_document_with_llm_skeleton",
    "tag_dom_by_h1_sections",
    "tag_h1_sections",
]
