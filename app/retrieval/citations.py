# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:28:00
# @Author  : yangyuexiong
# @File    : citations.py
"""双通道证据与溯源引用装配器（短锚点 + 旁路坐标元数据）。"""

from typing import Any

from app.pipelines.contracts import RecallHit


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


__all__ = [
    "pack_dual_citations",
]
