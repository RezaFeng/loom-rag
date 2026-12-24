# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:28:00
# @Author  : yangyuexiong
# @File    : citations.py
"""双通道证据与溯源引用装配器（可见性门控、出处完整性、Token 预算与短锚点打包）。"""

import re
from typing import Any

from app.core.enums import BBoxPrecision, DocumentLifecycleStatus
from app.pipelines.contracts import DocVisibilitySnapshot, EvidenceSet, RecallHit

_CJK_RUN_PATTERN = re.compile(r"[\u4e00-\u9fff]+")
_ASCII_TOKEN_PATTERN = re.compile(r"[A-Za-z0-9_./-]+")


def _estimate_hit_tokens(hit: RecallHit) -> int:
    """优先使用切块记录的 Token 数，缺失时基于中英文词元估算。"""
    if hit.chunk.token_count > 0:
        return hit.chunk.token_count
    text = hit.chunk.chunk_text or ""
    cjk_count = sum(len(match.group(0)) for match in _CJK_RUN_PATTERN.finditer(text))
    ascii_count = len(_ASCII_TOKEN_PATTERN.findall(text))
    return max(cjk_count + ascii_count, 1)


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
    prioritized = [*amendment_tier, *protected_tier, *ordinary_tier]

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
        entry_tokens = entry[3]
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


__all__ = [
    "pack_dual_citations",
    "validate_and_pack_evidence",
]
