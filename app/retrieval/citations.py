# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:28:00
# @Author  : yangyuexiong
# @File    : citations.py
"""双通道证据与溯源引用装配器（可见性门控、出处完整性、Token 预算与短锚点打包）。"""

import re
from collections.abc import Mapping
from dataclasses import replace
from typing import Any

from app.core.enums import BBoxPrecision, DocumentLifecycleStatus
from app.pipelines.contracts import ChunkRecord, DocVisibilitySnapshot, EvidenceSet, RecallHit

_CJK_RUN_PATTERN = re.compile(r"[\u4e00-\u9fff]+")
_ASCII_TOKEN_PATTERN = re.compile(r"[A-Za-z0-9_./-]+")
_SINGLE_TOKEN_PATTERN = re.compile(r"[\u4e00-\u9fff]|[A-Za-z0-9_./-]+")


def _estimate_text_tokens(text: str) -> int:
    """基于中英文词元估算文本 Token 数。"""
    if not text:
        return 0
    cjk_count = sum(len(match.group(0)) for match in _CJK_RUN_PATTERN.finditer(text))
    ascii_count = len(_ASCII_TOKEN_PATTERN.findall(text))
    return max(cjk_count + ascii_count, 1)


def _estimate_hit_tokens(hit: RecallHit) -> int:
    """优先使用切块记录的 Token 数，缺失时基于中英文词元估算。"""
    if hit.chunk.token_count > 0:
        return hit.chunk.token_count
    return max(_estimate_text_tokens(hit.chunk.chunk_text or ""), 1)


def _truncate_text_to_token_budget(text: str, max_tokens: int) -> tuple[str, int]:
    """按词元边界干净截断文本，使其估算 Token 数严格不超过 ``max_tokens``。"""
    budget = max(1, int(max_tokens))
    if not text:
        return ("", 0)

    count = 0
    end_pos = 0
    for match in _SINGLE_TOKEN_PATTERN.finditer(text):
        count += 1
        end_pos = match.end()
        if count >= budget:
            break

    if count == 0:
        trimmed = text[:budget].rstrip()
        return (trimmed, min(max(_estimate_text_tokens(trimmed), 1), budget))

    trimmed = text[:end_pos].rstrip()
    return (trimmed, min(count, budget))


def _normalize_prov_boxes(page_start: int, prov_boxes: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """规范化溯源坐标框列表，缺失时回落为整页锚点定位框。"""
    normalized = [dict(box) for box in prov_boxes if isinstance(box, dict)]
    if normalized:
        return normalized
    return [
        {
            "page_no": max(page_start, 1),
            "bbox": [0, 0, 1000, 1000],
            "precision": BBoxPrecision.PAGE_ANCHOR.value,
        },
    ]


def _build_preview_url(
    doc_uid: str,
    page_start: int | None,
    prov_boxes: list[dict[str, Any]] | None = None,
) -> str | None:
    """根据文档标识与页码构造标准页预览端点路径（缺省回退至第 1 页）。"""
    clean_uid = doc_uid.strip()
    if not clean_uid:
        return None

    resolved_page = 0
    if isinstance(page_start, int) and page_start >= 1:
        resolved_page = page_start
    elif prov_boxes:
        for box in prov_boxes:
            if isinstance(box, dict):
                raw_page = box.get("page_no")
                if isinstance(raw_page, int) and raw_page >= 1:
                    resolved_page = raw_page
                    break

    page_no = resolved_page if resolved_page >= 1 else 1
    return f"/v1/documents/{clean_uid}/pages/{page_no}/preview"


def pack_dual_citations(hits: list[RecallHit], top_k: int = 8) -> dict[str, Any]:
    """将最终候选命中装配为精简 LLM 证据列表与完整旁路溯源元数据。

    每条证据正文前置 ``[ref:c1]`` 等短锚点，同时在 ``_meta.citations`` 中保留
    ``doc_uid``、``doc_version``、``build_uid``、``node_id``、``page_start`` 与
    ``prov_boxes`` 高亮坐标，供前端与调用方精确溯源。

    Args:
        hits: 排序并完成门控校验后的候选命中列表。
        top_k: 输出证据上限。

    Returns:
        包含 ``evidences`` 与 ``_meta.citations`` 的字典结构。
    """
    selected = hits[: max(top_k, 0)]
    evidences: list[dict[str, Any]] = []
    citations: list[dict[str, Any]] = []

    for idx, hit in enumerate(selected, start=1):
        ref_id = f"c{idx}"
        anchor = f"[ref:{ref_id}]"
        chunk = hit.chunk

        evidences.append(
            {
                "ref_id": ref_id,
                "anchor": anchor,
                "chunk_uid": chunk.chunk_uid,
                "doc_uid": chunk.doc_uid,
                "doc_title": chunk.doc_title,
                "heading_path": chunk.heading_path,
                "content": f"{anchor} {chunk.chunk_text}",
                "raw_text": chunk.raw_text,
                "score": round(hit.score, 6),
                "rank": idx,
                "channel": hit.channel,
                "protected": hit.protected,
                "is_amendment": hit.is_amendment,
                "amendment_of_doc_uid": hit.amendment_of_doc_uid,
                "is_ref_walk": hit.is_ref_walk,
                "tag_facets": list(chunk.tag_facets),
            },
        )
        citations.append(
            {
                "ref_id": ref_id,
                "anchor": anchor,
                "chunk_uid": chunk.chunk_uid,
                "doc_uid": chunk.doc_uid,
                "doc_version": chunk.doc_version,
                "build_uid": chunk.build_uid,
                "node_id": chunk.node_id,
                "page_start": chunk.page_start,
                "preview_url": _build_preview_url(chunk.doc_uid, chunk.page_start, list(chunk.prov_boxes)),
                "prov_boxes": list(chunk.prov_boxes),
                "doc_title": chunk.doc_title,
                "heading_path": chunk.heading_path,
                "std_code": chunk.std_code,
                "doc_year": chunk.doc_year,
                "is_amendment": hit.is_amendment,
                "amendment_of_doc_uid": hit.amendment_of_doc_uid,
            },
        )

    return {
        "evidences": evidences,
        "_meta": {
            "citations": citations,
        },
    }


def validate_and_pack_evidence(
    hits: list[RecallHit],
    *,
    top_k: int = 8,
    max_tokens: int = 3500,
    visibility_map: dict[str, DocVisibilitySnapshot] | None = None,
    enforce_current_version: bool = True,
    enforce_source_required: bool = True,
    include_abolished: bool = False,
    allow_historical: bool = False,
) -> EvidenceSet:
    """执行版本可见性、出处完整性与 Token 预算校验，打包标准化 ``EvidenceSet``。

    Args:
        hits: 待打包候选命中列表。
        top_k: 最终输出证据条数上限。
        max_tokens: 证据正文总 Token 预算上限（至少放行 1 条合法证据）。
        visibility_map: 可选文档当前可见性快照映射表（键为 ``doc_uid``）。
        enforce_current_version: 是否强制校验文档当前有效版本、生效构建及生命周期状态。
        enforce_source_required: 是否强制校验 ``doc_uid``、``build_uid``、``chunk_uid`` 与 ``page_start >= 1``。
        include_abolished: 是否请求包含已废止文档。
        allow_historical: 调用方是否持有历史模式授权。

    Returns:
        包含 1-to-1 ``[ref:cN]`` 证据、溯源引用、严格分面统计与校验摘要的 ``EvidenceSet``。
    """
    allowed_statuses = {DocumentLifecycleStatus.ACTIVE.value}
    if include_abolished and allow_historical:
        allowed_statuses.add(DocumentLifecycleStatus.ABOLISHED.value)

    dropped_missing_doc = 0
    dropped_version_mismatch = 0
    dropped_build_mismatch = 0
    dropped_lifecycle_status = 0
    dropped_missing_source = 0
    dropped_duplicate = 0

    validated: list[tuple[RecallHit, str, list[dict[str, Any]], int]] = []
    seen_keys: set[tuple[str, int, str, str]] = set()

    for hit in hits:
        chunk = hit.chunk
        lifecycle_status = DocumentLifecycleStatus.ACTIVE.value

        if visibility_map is not None:
            snapshot = visibility_map.get(chunk.doc_uid)
            if snapshot is None:
                dropped_missing_doc += 1
                continue
            lifecycle_status = snapshot.lifecycle_status
            if snapshot.lifecycle_status == DocumentLifecycleStatus.DELETED.value:
                dropped_lifecycle_status += 1
                continue
            if enforce_current_version:
                if snapshot.active_version != chunk.doc_version:
                    dropped_version_mismatch += 1
                    continue
                if snapshot.active_build_uid is None or snapshot.active_build_uid != chunk.build_uid:
                    dropped_build_mismatch += 1
                    continue
                if snapshot.lifecycle_status not in allowed_statuses:
                    dropped_lifecycle_status += 1
                    continue

        if enforce_source_required:
            has_valid_source = bool(chunk.doc_uid.strip()) and bool(chunk.build_uid.strip()) and bool(chunk.chunk_uid.strip()) and chunk.page_start >= 1
            if not has_valid_source:
                dropped_missing_source += 1
                continue

        dedup_key = (chunk.doc_uid, chunk.doc_version, chunk.build_uid, chunk.chunk_uid)
        if dedup_key in seen_keys:
            dropped_duplicate += 1
            continue
        seen_keys.add(dedup_key)

        norm_boxes = _normalize_prov_boxes(chunk.page_start, chunk.prov_boxes)
        hit_tokens = _estimate_hit_tokens(hit)
        validated.append((hit, lifecycle_status, norm_boxes, hit_tokens))

    amendment_tier = [entry for entry in validated if entry[0].is_amendment]
    protected_tier = [entry for entry in validated if entry[0].protected and not entry[0].is_amendment]
    ordinary_tier = [entry for entry in validated if not entry[0].is_amendment and not entry[0].protected]

    # 将每条修订块与其配对的受保护宿主块紧邻成对排列，避免多修订单场景在 top_k/预算裁剪时出现孤立修订单。
    paired_protected_indices: set[int] = set()
    paired_priority: list[tuple[RecallHit, str, list[dict[str, Any]], int]] = []
    for amend_entry in amendment_tier:
        paired_priority.append(amend_entry)
        host_uid = amend_entry[0].amendment_of_doc_uid
        if host_uid:
            for p_idx, prot_entry in enumerate(protected_tier):
                if p_idx not in paired_protected_indices and prot_entry[0].chunk.doc_uid == host_uid:
                    paired_priority.append(prot_entry)
                    paired_protected_indices.add(p_idx)
                    break

    remaining_protected = [entry for idx, entry in enumerate(protected_tier) if idx not in paired_protected_indices]
    prioritized = [*paired_priority, *remaining_protected, *ordinary_tier]

    effective_top_k = max(top_k, 0)
    effective_max_tokens = max(max_tokens, 1)

    selected_entries: list[tuple[RecallHit, str, list[dict[str, Any]], int]] = []
    total_tokens = 0
    truncated_by_budget = False
    dropped_by_budget = 0
    dropped_by_top_k = 0

    for entry in prioritized:
        if len(selected_entries) >= effective_top_k:
            dropped_by_top_k += 1
            continue
        hit, lifecycle_status, norm_boxes, entry_tokens = entry
        if not selected_entries and entry_tokens > effective_max_tokens:
            trimmed_text, trimmed_tokens = _truncate_text_to_token_budget(hit.chunk.chunk_text, effective_max_tokens)
            effective_tokens = max(1, min(trimmed_tokens, effective_max_tokens)) if trimmed_text else effective_max_tokens
            trimmed_chunk = replace(
                hit.chunk,
                chunk_text=trimmed_text,
                token_count=effective_tokens,
            )
            trimmed_hit = RecallHit(
                chunk=trimmed_chunk,
                score=hit.score,
                channel=hit.channel,
                rank=hit.rank,
                protected=hit.protected,
                is_amendment=hit.is_amendment,
                amendment_of_doc_uid=hit.amendment_of_doc_uid,
                is_ref_walk=hit.is_ref_walk,
                channel_scores=dict(hit.channel_scores),
            )
            selected_entries.append((trimmed_hit, lifecycle_status, norm_boxes, effective_tokens))
            total_tokens += effective_tokens
            truncated_by_budget = True
            continue
        if selected_entries and (total_tokens + entry_tokens) > effective_max_tokens:
            truncated_by_budget = True
            dropped_by_budget += 1
            continue
        selected_entries.append(entry)
        total_tokens += entry_tokens

    evidences: list[dict[str, Any]] = []
    citations: list[dict[str, Any]] = []
    selected_hits: list[RecallHit] = []
    facets: dict[str, int] = {}

    for idx, (hit, lifecycle_status, norm_boxes, entry_tokens) in enumerate(selected_entries, start=1):
        ref_id = f"c{idx}"
        anchor = f"[ref:{ref_id}]"
        chunk = hit.chunk

        selected_hit = RecallHit(
            chunk=chunk,
            score=hit.score,
            channel=hit.channel,
            rank=idx,
            protected=hit.protected,
            is_amendment=hit.is_amendment,
            amendment_of_doc_uid=hit.amendment_of_doc_uid,
            is_ref_walk=hit.is_ref_walk,
            channel_scores=dict(hit.channel_scores),
        )
        selected_hits.append(selected_hit)

        for facet in chunk.tag_facets:
            facets[facet] = facets.get(facet, 0) + 1

        evidences.append(
            {
                "ref_id": ref_id,
                "anchor": anchor,
                "chunk_uid": chunk.chunk_uid,
                "doc_uid": chunk.doc_uid,
                "doc_title": chunk.doc_title,
                "heading_path": chunk.heading_path,
                "content": f"{anchor} {chunk.chunk_text}",
                "raw_text": chunk.raw_text,
                "score": round(hit.score, 6),
                "rank": idx,
                "channel": hit.channel,
                "protected": hit.protected,
                "is_amendment": hit.is_amendment,
                "amendment_of_doc_uid": hit.amendment_of_doc_uid,
                "is_ref_walk": hit.is_ref_walk,
                "lifecycle_status": lifecycle_status,
                "token_count": entry_tokens,
                "tag_facets": list(chunk.tag_facets),
            },
        )
        citations.append(
            {
                "ref_id": ref_id,
                "anchor": anchor,
                "chunk_uid": chunk.chunk_uid,
                "doc_uid": chunk.doc_uid,
                "doc_version": chunk.doc_version,
                "build_uid": chunk.build_uid,
                "node_id": chunk.node_id,
                "page_start": chunk.page_start,
                "preview_url": _build_preview_url(chunk.doc_uid, chunk.page_start, norm_boxes),
                "prov_boxes": norm_boxes,
                "doc_title": chunk.doc_title,
                "heading_path": chunk.heading_path,
                "std_code": chunk.std_code,
                "doc_year": chunk.doc_year,
                "lifecycle_status": lifecycle_status,
                "is_amendment": hit.is_amendment,
                "amendment_of_doc_uid": hit.amendment_of_doc_uid,
            },
        )

    validation_summary: dict[str, Any] = {
        "input_count": len(hits),
        "selected_count": len(selected_hits),
        "dropped_missing_doc": dropped_missing_doc,
        "dropped_version_mismatch": dropped_version_mismatch,
        "dropped_build_mismatch": dropped_build_mismatch,
        "dropped_lifecycle_status": dropped_lifecycle_status,
        "dropped_missing_source": dropped_missing_source,
        "dropped_duplicate": dropped_duplicate,
        "dropped_by_budget": dropped_by_budget,
        "dropped_by_top_k": dropped_by_top_k,
        "enforce_current_version": enforce_current_version,
        "enforce_source_required": enforce_source_required,
        "include_abolished": include_abolished,
        "allow_historical": allow_historical,
    }

    return EvidenceSet(
        evidences=evidences,
        citations=citations,
        facets=facets,
        hits=selected_hits,
        total_evidence_tokens=total_tokens,
        truncated_by_budget=truncated_by_budget,
        degraded=False,
        degradation_reasons=[],
        validation_summary=validation_summary,
    )


def _is_same_section_neighbor(hit_chunk: ChunkRecord, candidate: ChunkRecord) -> bool:
    """校验候选邻块是否与命中块同文档、同构建且归属同一章节边界。"""
    if candidate.doc_uid != hit_chunk.doc_uid or candidate.build_uid != hit_chunk.build_uid:
        return False
    hit_heading = (hit_chunk.heading_path or "").strip()
    cand_heading = (candidate.heading_path or "").strip()
    if hit_heading and cand_heading == hit_heading:
        return True
    hit_parent = (hit_chunk.parent_node_id or "").strip()
    cand_parent = (candidate.parent_node_id or "").strip()
    hit_node = (hit_chunk.node_id or "").strip()
    cand_node = (candidate.node_id or "").strip()
    if hit_parent and cand_parent == hit_parent:
        return True
    if hit_parent and cand_node == hit_parent:
        return True
    if hit_node and cand_parent == hit_node:
        return True
    return bool(hit_node and cand_node == hit_node)


def _resolve_context_chunk_text(chunk: ChunkRecord) -> str:
    """提取用于邻块或章节导言附着的纯文本内容（优先使用还原后的原始文本）。"""
    return (chunk.raw_text or chunk.chunk_text or "").strip()


def _trim_context_triple(
    context_before: str,
    context_after: str,
    section_preamble: str,
    max_tokens: int,
) -> tuple[str, str, str]:
    """将前邻、后邻与章节导言三段上下文总 Token 数严格裁剪在预算上限内。"""
    budget = max(0, int(max_tokens))
    if budget <= 0:
        return ("", "", "")

    t_before = _estimate_text_tokens(context_before)
    t_after = _estimate_text_tokens(context_after)
    t_preamble = _estimate_text_tokens(section_preamble)
    if (t_before + t_after + t_preamble) <= budget:
        return (context_before, context_after, section_preamble)

    alloc_before = 0
    alloc_after = 0
    alloc_preamble = 0

    has_before = t_before > 0
    has_after = t_after > 0
    has_preamble = t_preamble > 0

    if has_preamble:
        if not has_before and not has_after:
            alloc_preamble = min(t_preamble, budget)
        elif has_before and has_after:
            alloc_preamble = min(t_preamble, budget // 4)
        else:
            alloc_preamble = min(t_preamble, budget // 3)

    remaining = budget - alloc_preamble
    if has_before and has_after:
        half = remaining // 2
        alloc_before = min(t_before, half)
        alloc_after = min(t_after, remaining - half)
        spare = remaining - alloc_before - alloc_after
        if spare > 0 and alloc_before < t_before:
            extra_b = min(spare, t_before - alloc_before)
            alloc_before += extra_b
            spare -= extra_b
        if spare > 0 and alloc_after < t_after:
            extra_a = min(spare, t_after - alloc_after)
            alloc_after += extra_a
            spare -= extra_a
    elif has_before:
        alloc_before = min(t_before, remaining)
        spare = remaining - alloc_before
    elif has_after:
        alloc_after = min(t_after, remaining)
        spare = remaining - alloc_after
    else:
        spare = remaining

    if spare > 0 and has_preamble and alloc_preamble < t_preamble:
        extra_p = min(spare, t_preamble - alloc_preamble)
        alloc_preamble += extra_p

    def _fit(text: str, raw_tokens: int, alloc: int) -> str:
        if not text or alloc <= 0:
            return ""
        if raw_tokens <= alloc:
            return text
        trimmed, _ = _truncate_text_to_token_budget(text, alloc)
        return trimmed

    return (
        _fit(context_before, t_before, alloc_before),
        _fit(context_after, t_after, alloc_after),
        _fit(section_preamble, t_preamble, alloc_preamble),
    )


def attach_neighbor_context_to_evidence_set(
    evidence_set: EvidenceSet,
    *,
    neighbor_chunks_by_build: Mapping[str, Mapping[int, ChunkRecord]],
    preamble_chunks_by_build_node: Mapping[tuple[str, str], ChunkRecord],
    attach_neighbors: bool = True,
    neighbor_window: int = 1,
    attach_section_preamble: bool = True,
    max_context_tokens_per_hit: int = 240,
) -> EvidenceSet:
    """为已入选证据按同章节边界、去重与 Token 预算附着前后邻块与章节导言。"""
    window = max(0, int(neighbor_window))
    token_budget = max(0, int(max_context_tokens_per_hit))
    if not evidence_set.evidences or not evidence_set.hits or token_budget <= 0:
        return evidence_set
    if not attach_neighbors and not attach_section_preamble:
        return evidence_set

    selected_chunk_uids = {hit.chunk.chunk_uid for hit in evidence_set.hits}

    for ev, hit in zip(evidence_set.evidences, evidence_set.hits, strict=False):
        chunk = hit.chunk
        used_neighbor_uids: set[str] = set()
        raw_before = ""
        raw_after = ""
        raw_preamble = ""

        if attach_neighbors and window > 0:
            build_neighbors = neighbor_chunks_by_build.get(chunk.build_uid, {})
            before_parts: list[str] = []
            for idx in range(max(0, chunk.chunk_index - window), chunk.chunk_index):
                cand = build_neighbors.get(idx)
                if (
                    cand is not None
                    and cand.chunk_uid != chunk.chunk_uid
                    and cand.chunk_uid not in selected_chunk_uids
                    and _is_same_section_neighbor(chunk, cand)
                ):
                    text = _resolve_context_chunk_text(cand)
                    if text:
                        before_parts.append(text)
                        used_neighbor_uids.add(cand.chunk_uid)

            after_parts: list[str] = []
            for idx in range(chunk.chunk_index + 1, chunk.chunk_index + window + 1):
                cand = build_neighbors.get(idx)
                if (
                    cand is not None
                    and cand.chunk_uid != chunk.chunk_uid
                    and cand.chunk_uid not in selected_chunk_uids
                    and _is_same_section_neighbor(chunk, cand)
                ):
                    text = _resolve_context_chunk_text(cand)
                    if text:
                        after_parts.append(text)
                        used_neighbor_uids.add(cand.chunk_uid)

            raw_before = "\n".join(before_parts).strip()
            raw_after = "\n".join(after_parts).strip()

        if attach_section_preamble and chunk.parent_node_id:
            preamble_cand = preamble_chunks_by_build_node.get((chunk.build_uid, chunk.parent_node_id))
            if (
                preamble_cand is not None
                and preamble_cand.doc_uid == chunk.doc_uid
                and preamble_cand.build_uid == chunk.build_uid
                and preamble_cand.chunk_uid != chunk.chunk_uid
                and preamble_cand.chunk_uid not in selected_chunk_uids
                and preamble_cand.chunk_uid not in used_neighbor_uids
            ):
                raw_preamble = _resolve_context_chunk_text(preamble_cand)

        ctx_before, ctx_after, ctx_preamble = _trim_context_triple(
            raw_before,
            raw_after,
            raw_preamble,
            token_budget,
        )
        if ctx_before:
            ev["context_before"] = ctx_before
        if ctx_after:
            ev["context_after"] = ctx_after
        if ctx_preamble:
            ev["section_preamble"] = ctx_preamble

    return evidence_set


def index_citations_by_ref_id(
    raw_citations: Any,
    *,
    copy_items: bool = False,
) -> dict[str, dict[str, Any]]:
    """将 ``_meta.citations`` 列表标准化为按 ``ref_id`` 索引的映射字典。

    Args:
        raw_citations: 原始引用条目列表（非列表值或缺少有效 ``ref_id`` 的项将被忽略）。
        copy_items: 为 ``True`` 时浅拷贝每条引用字典，避免调用方修改污染原始列表。

    Returns:
        以 ``ref_id`` 字符串为键、对应引用字典为值的映射表。
    """
    if not isinstance(raw_citations, list):
        return {}
    return {str(item["ref_id"]): (dict(item) if copy_items else item) for item in raw_citations if isinstance(item, dict) and item.get("ref_id")}


__all__ = [
    "attach_neighbor_context_to_evidence_set",
    "index_citations_by_ref_id",
    "pack_dual_citations",
    "validate_and_pack_evidence",
]
