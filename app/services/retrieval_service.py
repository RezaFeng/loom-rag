# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:30:00
# @Author  : yangyuexiong
# @File    : retrieval_service.py
"""在线混合检索编排、PG 主键可见性门控、策略驱动 AMENDS 置顶与双层引用打包服务。"""

import asyncio
import time
from datetime import date
from typing import Any

from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.components.builtin import build_retrieve_handlers, ensure_builtin_operators_registered
from app.core.config import BaseConfig, get_config
from app.core.custom_exception import CustomException
from app.core.enums import DocReferenceStatus, DocRelationType, DocumentLifecycleStatus
from app.integrations.model_gateway import ModelGatewayClient
from app.integrations.opensearch import OpenSearchGateway
from app.models.base import shanghai_now
from app.models.document import KbDocChunk, KbDocument
from app.models.lineage import KbDocReference
from app.pipelines.compiler import compile_pipeline
from app.pipelines.contracts import (
    ChunkRecord,
    DocVisibilitySnapshot,
    EvidenceSet,
    PipelineStageTrace,
    QueryPlan,
    RecallHit,
)
from app.pipelines.executor import execute_pipeline
from app.pipelines.templates import DEFAULT_HYBRID_RETRIEVE_PIPELINE, resolve_pipeline_reference
from app.profiles.policies import (
    POLICY_AMENDS_CO_RECALL,
    POLICY_CURRENT_VERSION,
    POLICY_SOURCE_REQUIRED,
)
from app.retrieval.citations import validate_and_pack_evidence
from app.retrieval.index_backend import HybridChunkIndexStore, chunk_index_store, chunk_record_from_orm
from app.services.release_service import ensure_default_binding


def _matches_tag_filters(chunk_facets: list[str], tag_filters: list[str]) -> bool:
    """校验切块标签分面是否满足全部显式标签过滤条件。"""
    if not tag_filters:
        return True
    for expected in tag_filters:
        cleaned = expected.strip()
        if not cleaned:
            continue
        if not any(facet == cleaned or facet.endswith(f":{cleaned}") for facet in chunk_facets):
            return False
    return True


def _is_doc_visible(
    doc: KbDocument,
    *,
    include_abolished: bool,
    today: date,
) -> bool:
    """校验文档在当前检索模式下是否满足生效构建、生命周期状态与生效日期约束。"""
    if doc.active_version <= 0 or doc.active_build_uid is None:
        return False

    allowed_statuses = {DocumentLifecycleStatus.ACTIVE.value}
    if include_abolished:
        allowed_statuses.add(DocumentLifecycleStatus.ABOLISHED.value)
    if doc.lifecycle_status not in allowed_statuses:
        return False

    return not (not include_abolished and doc.effective_date is not None and doc.effective_date > today)


def _doc_to_visibility_snapshot(doc: KbDocument) -> DocVisibilitySnapshot:
    """将 ORM 文档记录转换为只读可见性快照。"""
    return DocVisibilitySnapshot(
        doc_uid=doc.doc_uid,
        active_version=int(doc.active_version),
        active_build_uid=doc.active_build_uid,
        lifecycle_status=doc.lifecycle_status,
        std_series_key=doc.std_series_key,
        std_year=doc.std_year,
        effective_date=doc.effective_date.isoformat() if doc.effective_date is not None else None,
        superseded_by=doc.superseded_by_doc_uid,
    )


async def _query_visible_documents(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    include_abolished: bool,
    today: date,
) -> list[KbDocument]:
    """查询目标知识库中所有满足生命周期与生效日期约束的可见文档。"""
    allowed_statuses = [DocumentLifecycleStatus.ACTIVE.value]
    if include_abolished:
        allowed_statuses.append(DocumentLifecycleStatus.ABOLISHED.value)

    rows = list(
        (
            await db.execute(
                select(KbDocument)
                .where(
                    KbDocument.tenant_id == tenant_id,
                    KbDocument.kb_id == kb_id,
                    KbDocument.active_version > 0,
                    KbDocument.active_build_uid.is_not(None),
                    KbDocument.lifecycle_status.in_(allowed_statuses),
                )
                .order_by(KbDocument.doc_uid.asc()),
            )
        )
        .scalars()
        .all(),
    )
    return [doc for doc in rows if _is_doc_visible(doc, include_abolished=include_abolished, today=today)]


async def _ensure_active_builds_hydrated(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    include_abolished: bool,
    index_store: HybridChunkIndexStore,
    visible_docs: list[KbDocument] | None = None,
    today: date | None = None,
) -> int:
    """检查当前知识库全部可见生效文档，对内存索引缺失的构建自动从 kb_doc_chunks 回填。"""
    resolved_today = today or shanghai_now().date()
    docs = (
        visible_docs
        if visible_docs is not None
        else await _query_visible_documents(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            include_abolished=include_abolished,
            today=resolved_today,
        )
    )

    missing_pairs: list[tuple[str, str]] = []
    for doc in docs:
        build_uid = doc.active_build_uid
        if build_uid is None:
            continue
        if not index_store.has_build(tenant_id, kb_id, doc.doc_uid, build_uid):
            missing_pairs.append((doc.doc_uid, build_uid))

    if not missing_pairs:
        return 0

    missing_build_uids = [build_uid for _, build_uid in missing_pairs]
    chunk_rows = list(
        (
            await db.execute(
                select(KbDocChunk)
                .where(
                    KbDocChunk.tenant_id == tenant_id,
                    KbDocChunk.kb_id == kb_id,
                    KbDocChunk.build_uid.in_(missing_build_uids),
                )
                .order_by(KbDocChunk.doc_uid.asc(), KbDocChunk.chunk_index.asc()),
            )
        )
        .scalars()
        .all(),
    )

    grouped: dict[tuple[str, str], list[KbDocChunk]] = {}
    for row in chunk_rows:
        grouped.setdefault((row.doc_uid, row.build_uid), []).append(row)

    hydrated_count = 0
    for doc_uid, build_uid in missing_pairs:
        rows = grouped.get((doc_uid, build_uid), [])
        if rows:
            hydrated_count += index_store.hydrate_build_from_rows(
                tenant_id,
                kb_id,
                doc_uid,
                build_uid,
                rows,
            )
    return hydrated_count


async def _apply_pg_visibility_gate(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    hits: list[RecallHit],
    include_abolished: bool,
    tag_filters: list[str],
    today: date | None = None,
) -> tuple[list[RecallHit], dict[str, DocVisibilitySnapshot]]:
    """通过 PG 主键强一致可见性门控过滤已删除、旧构建尾块或未授权历史废止文档。"""
    if not hits:
        return ([], {})

    resolved_today = today or shanghai_now().date()
    doc_uids = {hit.chunk.doc_uid for hit in hits}
    docs = list(
        (
            await db.execute(
                select(KbDocument).where(
                    KbDocument.tenant_id == tenant_id,
                    KbDocument.kb_id == kb_id,
                    KbDocument.doc_uid.in_(doc_uids),
                ),
            )
        )
        .scalars()
        .all(),
    )
    doc_map = {doc.doc_uid: doc for doc in docs}

    verified_hits: list[RecallHit] = []
    verified_snapshots: dict[str, DocVisibilitySnapshot] = {}
    for hit in hits:
        doc = doc_map.get(hit.chunk.doc_uid)
        if doc is None:
            continue
        if doc.active_version != hit.chunk.doc_version or doc.active_build_uid != hit.chunk.build_uid:
            continue
        if not _is_doc_visible(doc, include_abolished=include_abolished, today=resolved_today):
            continue
        if not _matches_tag_filters(hit.chunk.tag_facets, tag_filters):
            continue
        verified_hits.append(hit)
        verified_snapshots[doc.doc_uid] = _doc_to_visibility_snapshot(doc)

    return (verified_hits, verified_snapshots)


async def _load_doc_chunks_with_db_fallback(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    build_uid: str,
    index_store: HybridChunkIndexStore,
) -> list[ChunkRecord]:
    """优先从内存索引读取文档生效切块，缺失时从 kb_doc_chunks 按构建主键回补读取。"""
    doc_chunks = index_store.list_doc_chunks(
        tenant_id,
        kb_id,
        doc_uid,
        build_uid=build_uid,
    )
    if doc_chunks:
        return doc_chunks

    chunk_rows = list(
        (
            await db.execute(
                select(KbDocChunk)
                .where(
                    KbDocChunk.tenant_id == tenant_id,
                    KbDocChunk.kb_id == kb_id,
                    KbDocChunk.doc_uid == doc_uid,
                    KbDocChunk.build_uid == build_uid,
                )
                .order_by(KbDocChunk.chunk_index.asc()),
            )
        )
        .scalars()
        .all(),
    )
    return [chunk_record_from_orm(row) for row in chunk_rows]


async def _collect_amends_pins(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    verified_hits: list[RecallHit],
    visibility_map: dict[str, DocVisibilitySnapshot],
    index_store: HybridChunkIndexStore,
    today: date | None = None,
) -> list[RecallHit]:
    """检索指向已验证命中文档的活跃 AMENDS 修订文档，并构造强制置顶命中项。"""
    target_doc_uids = {hit.chunk.doc_uid for hit in verified_hits}
    if not target_doc_uids:
        return []

    resolved_today = today or shanghai_now().date()
    verified_std_keys = {snap.std_series_key for uid in target_doc_uids if (snap := visibility_map.get(uid)) is not None and snap.std_series_key}

    conditions: list[Any] = [KbDocReference.dst_doc_uid.in_(target_doc_uids)]
    if verified_std_keys:
        conditions.append(
            (KbDocReference.dst_doc_uid.is_(None)) & (KbDocReference.dst_std_key.in_(verified_std_keys)),
        )

    amend_refs = list(
        (
            await db.execute(
                select(KbDocReference).where(
                    KbDocReference.tenant_id == tenant_id,
                    KbDocReference.kb_id == kb_id,
                    KbDocReference.rel_type == DocRelationType.AMENDS.value,
                    KbDocReference.ref_status == DocReferenceStatus.ACTIVE.value,
                    or_(*conditions),
                ),
            )
        )
        .scalars()
        .all(),
    )
    if not amend_refs:
        return []

    src_uids = {ref.src_doc_uid for ref in amend_refs}
    amend_docs = list(
        (
            await db.execute(
                select(KbDocument).where(
                    KbDocument.tenant_id == tenant_id,
                    KbDocument.kb_id == kb_id,
                    KbDocument.doc_uid.in_(src_uids),
                    KbDocument.lifecycle_status == DocumentLifecycleStatus.ACTIVE.value,
                ),
            )
        )
        .scalars()
        .all(),
    )
    amend_doc_map = {doc.doc_uid: doc for doc in amend_docs if _is_doc_visible(doc, include_abolished=False, today=resolved_today)}
    if not amend_doc_map:
        return []

    std_key_to_doc_uid = {snap.std_series_key: uid for uid, snap in visibility_map.items() if uid in target_doc_uids and snap.std_series_key}
    base_score = max((hit.score for hit in verified_hits), default=1.0)
    existing_by_doc: dict[str, RecallHit] = {}
    for hit in verified_hits:
        existing_by_doc.setdefault(hit.chunk.doc_uid, hit)

    pinned_hits: list[RecallHit] = []
    seen_amend_docs: set[str] = set()

    for ref in amend_refs:
        amend_doc = amend_doc_map.get(ref.src_doc_uid)
        if amend_doc is None or amend_doc.doc_uid in seen_amend_docs or not amend_doc.active_build_uid:
            continue
        seen_amend_docs.add(amend_doc.doc_uid)

        target_doc_uid = ref.dst_doc_uid or (std_key_to_doc_uid.get(ref.dst_std_key) if ref.dst_std_key else None)
        existing_hit = existing_by_doc.get(amend_doc.doc_uid)
        if existing_hit is not None:
            chosen_chunk = existing_hit.chunk
        else:
            doc_chunks = await _load_doc_chunks_with_db_fallback(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=amend_doc.doc_uid,
                build_uid=amend_doc.active_build_uid,
                index_store=index_store,
            )
            if not doc_chunks:
                continue
            chosen_chunk = doc_chunks[0]

        visibility_map[amend_doc.doc_uid] = _doc_to_visibility_snapshot(amend_doc)
        pin_score = round(base_score + 0.05, 6)
        pinned_hits.append(
            RecallHit(
                chunk=chosen_chunk,
                score=pin_score,
                channel="amends_pin",
                rank=len(pinned_hits) + 1,
                protected=True,
                is_amendment=True,
                amendment_of_doc_uid=target_doc_uid,
                is_ref_walk=False,
                channel_scores={
                    "amends_pin": pin_score,
                },
            ),
        )

    return pinned_hits


async def _collect_parent_preamble_hits(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    hits: list[RecallHit],
    visibility_map: dict[str, DocVisibilitySnapshot],
    existing_chunk_uids: set[str],
    index_store: HybridChunkIndexStore,
    max_extra: int,
) -> list[RecallHit]:
    """按父节点标识回溯同文档生效构建内的上级章节前导切块。"""
    if max_extra <= 0 or not hits:
        return []

    parent_hits: list[RecallHit] = []
    seen_parent_nodes: set[tuple[str, str, str]] = set()
    chunks_cache: dict[tuple[str, str], list[ChunkRecord]] = {}

    for hit in hits:
        if len(parent_hits) >= max_extra:
            break
        parent_node_id = hit.chunk.parent_node_id
        if not parent_node_id:
            continue
        snap = visibility_map.get(hit.chunk.doc_uid)
        if snap is not None and snap.active_build_uid != hit.chunk.build_uid:
            continue

        parent_key = (hit.chunk.doc_uid, hit.chunk.build_uid, parent_node_id)
        if parent_key in seen_parent_nodes:
            continue
        seen_parent_nodes.add(parent_key)

        doc_key = (hit.chunk.doc_uid, hit.chunk.build_uid)
        if doc_key not in chunks_cache:
            chunks_cache[doc_key] = await _load_doc_chunks_with_db_fallback(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=hit.chunk.doc_uid,
                build_uid=hit.chunk.build_uid,
                index_store=index_store,
            )

        parent_chunk = next(
            (chunk for chunk in chunks_cache[doc_key] if chunk.node_id == parent_node_id and chunk.chunk_uid not in existing_chunk_uids),
            None,
        )
        if parent_chunk is None:
            continue

        existing_chunk_uids.add(parent_chunk.chunk_uid)
        parent_score = round(max(0.2, min(hit.score * 0.85, 0.45)), 6)
        parent_hits.append(
            RecallHit(
                chunk=parent_chunk,
                score=parent_score,
                channel="hierarchy_parent",
                rank=0,
                protected=False,
                is_amendment=False,
                amendment_of_doc_uid=None,
                is_ref_walk=True,
                channel_scores={
                    "hierarchy_parent": parent_score,
                },
            ),
        )

    return parent_hits


def _select_chunk_for_clause(chunks: list[ChunkRecord], dst_clause: str | None) -> ChunkRecord:
    """优先选择匹配目标条款号的切块，未命中时回退首块。"""
    if dst_clause:
        needle = dst_clause.strip()
        if needle:
            for chunk in chunks:
                if needle in chunk.heading_path or needle in chunk.chunk_text:
                    return chunk
    return chunks[0]


async def _collect_cites_closure_hits(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    hits: list[RecallHit],
    visibility_map: dict[str, DocVisibilitySnapshot],
    existing_chunk_uids: set[str],
    index_store: HybridChunkIndexStore,
    max_hops: int,
    max_extra: int,
    today: date,
) -> list[RecallHit]:
    """执行 1~2 跳 CITES 引用图闭包扩展，并对每个目标文档强制复核 PG 生效态。"""
    if max_extra <= 0 or not hits:
        return []

    hops = max(1, min(int(max_hops), 2))
    visited_doc_uids: set[str] = {hit.chunk.doc_uid for hit in hits} | set(visibility_map.keys())
    frontier_doc_uids: set[str] = {hit.chunk.doc_uid for hit in hits}
    cites_hits: list[RecallHit] = []

    for hop in range(1, hops + 1):
        if not frontier_doc_uids or len(cites_hits) >= max_extra:
            break

        cite_refs = list(
            (
                await db.execute(
                    select(KbDocReference).where(
                        KbDocReference.tenant_id == tenant_id,
                        KbDocReference.kb_id == kb_id,
                        KbDocReference.src_doc_uid.in_(frontier_doc_uids),
                        KbDocReference.rel_type == DocRelationType.CITES.value,
                        KbDocReference.ref_status == DocReferenceStatus.ACTIVE.value,
                    ),
                )
            )
            .scalars()
            .all(),
        )
        if not cite_refs:
            break

        direct_target_uids: set[str] = set()
        unresolved_std_keys: set[str] = set()
        clause_by_doc_uid: dict[str, str] = {}
        clause_by_std_key: dict[str, str] = {}

        for ref in cite_refs:
            if ref.dst_doc_uid:
                if ref.dst_doc_uid not in visited_doc_uids:
                    direct_target_uids.add(ref.dst_doc_uid)
                    if ref.dst_clause and ref.dst_doc_uid not in clause_by_doc_uid:
                        clause_by_doc_uid[ref.dst_doc_uid] = ref.dst_clause
            elif ref.dst_std_key:
                unresolved_std_keys.add(ref.dst_std_key)
                if ref.dst_clause and ref.dst_std_key not in clause_by_std_key:
                    clause_by_std_key[ref.dst_std_key] = ref.dst_clause

        target_conditions: list[Any] = []
        if direct_target_uids:
            target_conditions.append(KbDocument.doc_uid.in_(direct_target_uids))
        if unresolved_std_keys:
            target_conditions.append(KbDocument.std_series_key.in_(unresolved_std_keys))
        if not target_conditions:
            break

        target_docs = list(
            (
                await db.execute(
                    select(KbDocument)
                    .where(
                        KbDocument.tenant_id == tenant_id,
                        KbDocument.kb_id == kb_id,
                        KbDocument.lifecycle_status == DocumentLifecycleStatus.ACTIVE.value,
                        KbDocument.active_version > 0,
                        KbDocument.active_build_uid.is_not(None),
                        or_(*target_conditions),
                    )
                    .order_by(KbDocument.doc_uid.asc()),
                )
            )
            .scalars()
            .all(),
        )

        next_frontier: set[str] = set()
        hop_score = round(0.25 / hop, 6)
        for doc in target_docs:
            if len(cites_hits) >= max_extra:
                break
            if doc.doc_uid in visited_doc_uids:
                continue
            if not _is_doc_visible(doc, include_abolished=False, today=today) or not doc.active_build_uid:
                continue

            visited_doc_uids.add(doc.doc_uid)
            next_frontier.add(doc.doc_uid)
            visibility_map[doc.doc_uid] = _doc_to_visibility_snapshot(doc)

            chunks = await _load_doc_chunks_with_db_fallback(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc.doc_uid,
                build_uid=doc.active_build_uid,
                index_store=index_store,
            )
            if not chunks:
                continue

            dst_clause = clause_by_doc_uid.get(doc.doc_uid) or (clause_by_std_key.get(doc.std_series_key) if doc.std_series_key else None)
            chosen = _select_chunk_for_clause(chunks, dst_clause)
            if chosen.chunk_uid in existing_chunk_uids:
                fallback_chunk = next((c for c in chunks if c.chunk_uid not in existing_chunk_uids), None)
                if fallback_chunk is None:
                    continue
                chosen = fallback_chunk

            existing_chunk_uids.add(chosen.chunk_uid)
            cites_hits.append(
                RecallHit(
                    chunk=chosen,
                    score=hop_score,
                    channel="ref_walk",
                    rank=0,
                    protected=False,
                    is_amendment=False,
                    amendment_of_doc_uid=None,
                    is_ref_walk=True,
                    channel_scores={
                        "ref_walk": hop_score,
                    },
                ),
            )

        frontier_doc_uids = next_frontier

    return cites_hits


def _merge_balanced_expansions(
    parent_hits: list[RecallHit],
    cites_hits: list[RecallHit],
    max_extra: int,
) -> list[RecallHit]:
    """在 max_extra 预算内均衡合并父节点前导切块与 CITES 引用扩展结果。"""
    if max_extra <= 0:
        return []
    if len(parent_hits) + len(cites_hits) <= max_extra:
        return [*parent_hits, *cites_hits]

    merged: list[RecallHit] = []
    seen_uids: set[str] = set()
    p_idx = 0
    c_idx = 0
    while len(merged) < max_extra and (p_idx < len(parent_hits) or c_idx < len(cites_hits)):
        if p_idx < len(parent_hits):
            candidate = parent_hits[p_idx]
            p_idx += 1
            if candidate.chunk.chunk_uid not in seen_uids:
                seen_uids.add(candidate.chunk.chunk_uid)
                merged.append(candidate)
                if len(merged) >= max_extra:
                    break
        if c_idx < len(cites_hits):
            candidate = cites_hits[c_idx]
            c_idx += 1
            if candidate.chunk.chunk_uid not in seen_uids:
                seen_uids.add(candidate.chunk.chunk_uid)
                merged.append(candidate)
    return merged


async def _collect_hierarchy_and_ref_walk(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    hits: list[RecallHit],
    visibility_map: dict[str, DocVisibilitySnapshot],
    index_store: HybridChunkIndexStore,
    max_hops: int,
    max_extra: int,
    expand_parent: bool,
    today: date | None = None,
) -> list[RecallHit]:
    """组合执行父节点前导上下文扩展与 1~2 跳 CITES 引用图扩展。"""
    if max_extra <= 0 or not hits:
        return []

    resolved_today = today or shanghai_now().date()
    existing_chunk_uids = {hit.chunk.chunk_uid for hit in hits}
    parent_hits: list[RecallHit] = []
    if expand_parent:
        parent_hits = await _collect_parent_preamble_hits(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            hits=hits,
            visibility_map=visibility_map,
            existing_chunk_uids=existing_chunk_uids,
            index_store=index_store,
            max_extra=max_extra,
        )

    cites_hits = await _collect_cites_closure_hits(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        hits=hits,
        visibility_map=visibility_map,
        existing_chunk_uids=existing_chunk_uids,
        index_store=index_store,
        max_hops=max_hops,
        max_extra=max_extra,
        today=resolved_today,
    )
    return _merge_balanced_expansions(parent_hits, cites_hits, max_extra=max_extra)


def _extract_candidate_hits(raw_output: Any) -> list[RecallHit]:
    """从流水线原始输出中提取候选 RecallHit 列表。"""
    if isinstance(raw_output, EvidenceSet):
        return list(raw_output.hits)
    if isinstance(raw_output, dict) and isinstance(raw_output.get("hits"), list):
        return [item for item in raw_output["hits"] if isinstance(item, RecallHit)]
    if isinstance(raw_output, list):
        return [item for item in raw_output if isinstance(item, RecallHit)]
    return []


def _collect_degradation_signals(
    traces: list[PipelineStageTrace],
    exec_context: dict[str, Any],
    evidence_set: EvidenceSet,
) -> tuple[bool, list[str]]:
    """汇总执行追踪中的降级/跳过节点与上下文降级原因。"""
    reasons: list[str] = []

    def _append_reason(text: str) -> None:
        cleaned = text.strip()
        if cleaned and cleaned not in reasons:
            reasons.append(cleaned)

    for raw_reason in exec_context.get("_degradation_reasons", []):
        _append_reason(str(raw_reason))

    for stage in traces:
        if stage.status in ("fallback", "skipped"):
            if stage.detail.get("degraded") is False:
                continue
            detail_reason = str(stage.detail.get("reason") or f"{stage.node_id}:{stage.status}")
            _append_reason(f"{stage.node_id}({stage.op}):{stage.status}:{detail_reason}")

    for ev_reason in evidence_set.degradation_reasons:
        _append_reason(str(ev_reason))

    degraded = bool(reasons) or bool(evidence_set.degraded)
    return (degraded, reasons)


async def execute_retrieval(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    query: str,
    profile: str = "default",
    top_k: int = 8,
    include_abolished: bool = False,
    allow_historical: bool = False,
    tag_filters: list[str] | None = None,
    debug_trace: bool = False,
    store: HybridChunkIndexStore | None = None,
    opensearch_gateway: OpenSearchGateway | None = None,
    model_gateway: ModelGatewayClient | None = None,
    settings: BaseConfig | None = None,
) -> dict[str, Any]:
    """执行知识库绑定检索流水线、PG 可见性门控、策略驱动修订置顶与双层引用打包。

    Args:
        db: 异步数据库会话。
        tenant_id: 租户标识。
        kb_id: 知识库标识。
        query: 用户检索问句。
        profile: 检索流水线 Profile 名称。
        top_k: 期望返回证据条目上限。
        include_abolished: 是否包含已废止的历史文档。
        allow_historical: 调用方是否持有历史检索模式授权。
        tag_filters: 可选显式标签过滤列表。
        debug_trace: 是否输出逐算子耗时与追踪明细。
        store: 可选混合切块索引存储实例。
        opensearch_gateway: 可选 OpenSearch 异步网关实例；为空且启用 OpenSearch 时按配置构造。
        model_gateway: 可选内网模型网关客户端实例，用于 Cross-Encoder 精排调用。
        settings: 可选应用配置实例。

    Returns:
        包含 evidences、facets、_meta 及可选 trace 的检索结果字典。

    Raises:
        CustomException: 未获历史模式授权却请求废止文档时抛出 403 异常，PG 门控不可用时抛出 503 异常。
    """
    if include_abolished and not allow_historical:
        raise CustomException(
            status_code=403,
            detail="查询历史废止文档需要历史模式授权",
            custom_code=40302,
        )

    cfg = settings or get_config()
    index_store = store or chunk_index_store
    owns_gateway = False
    gateway: OpenSearchGateway | None = opensearch_gateway
    if gateway is None and cfg.OPENSEARCH_ENABLED:
        gateway = OpenSearchGateway.from_settings(cfg)
        owns_gateway = True

    owns_model_gateway = False
    active_model_gateway: ModelGatewayClient | None = model_gateway
    if active_model_gateway is None and cfg.MODEL_GATEWAY_BASE_URL:
        active_model_gateway = ModelGatewayClient.from_settings(cfg)
        owns_model_gateway = True

    try:
        today = shanghai_now().date()
        visible_docs = await _query_visible_documents(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            include_abolished=include_abolished,
            today=today,
        )
        allowed_build_uids: tuple[str, ...] = tuple(
            sorted({doc.active_build_uid for doc in visible_docs if doc.active_build_uid}),
        )

        if gateway is None:
            await _ensure_active_builds_hydrated(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                include_abolished=include_abolished,
                index_store=index_store,
                visible_docs=visible_docs,
                today=today,
            )

        binding, release = await ensure_default_binding(db, tenant_id, kb_id)

        retrieve_profiles = release.definition_json.get("retrieve_profiles", {})
        if isinstance(retrieve_profiles, dict) and profile in retrieve_profiles:
            resolved_profile = profile
            profile_definition = retrieve_profiles[profile]
        elif isinstance(retrieve_profiles, dict) and "default" in retrieve_profiles:
            resolved_profile = "default"
            profile_definition = retrieve_profiles["default"]
        else:
            resolved_profile = "default"
            profile_definition = DEFAULT_HYBRID_RETRIEVE_PIPELINE

        raw_policies = release.definition_json.get("policies")
        if isinstance(raw_policies, list):
            active_policies = tuple(str(item) for item in raw_policies if isinstance(item, str))
        else:
            active_policies = (
                POLICY_CURRENT_VERSION,
                POLICY_SOURCE_REQUIRED,
            )
        amends_enabled = POLICY_AMENDS_CO_RECALL in active_policies
        enforce_current_version = POLICY_CURRENT_VERSION in active_policies
        enforce_source_required = POLICY_SOURCE_REQUIRED in active_policies

        ensure_builtin_operators_registered()
        compiled = compile_pipeline(resolve_pipeline_reference(profile_definition, expected_kind="retrieve"))

        normalized_tag_filters = list(tag_filters or [])
        db_lock = asyncio.Lock()
        hydrated_locally = gateway is None
        known_visibility_map: dict[str, DocVisibilitySnapshot] = {}

        async def _visibility_gate_callback(
            hits: list[RecallHit],
        ) -> tuple[list[RecallHit], dict[str, DocVisibilitySnapshot]]:
            async with db_lock:
                verified_hits, verified_snapshots = await _apply_pg_visibility_gate(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    hits=hits,
                    include_abolished=include_abolished,
                    tag_filters=normalized_tag_filters,
                    today=today,
                )
            known_visibility_map.update(verified_snapshots)
            return (verified_hits, verified_snapshots)

        async def _amends_callback(
            verified_hits: list[RecallHit],
            visibility_map: dict[str, DocVisibilitySnapshot],
        ) -> list[RecallHit]:
            async with db_lock:
                pinned_hits = await _collect_amends_pins(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    verified_hits=verified_hits,
                    visibility_map=visibility_map,
                    index_store=index_store,
                    today=today,
                )
            known_visibility_map.update(visibility_map)
            return pinned_hits

        async def _hierarchy_ref_walk_callback(
            hits: list[RecallHit],
            visibility_map: dict[str, DocVisibilitySnapshot],
            max_hops: int,
            max_extra: int,
            expand_parent: bool,
        ) -> list[RecallHit]:
            async with db_lock:
                extra_hits = await _collect_hierarchy_and_ref_walk(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    hits=hits,
                    visibility_map=visibility_map,
                    index_store=index_store,
                    max_hops=max_hops,
                    max_extra=max_extra,
                    expand_parent=expand_parent,
                    today=today,
                )
            known_visibility_map.update(visibility_map)
            return extra_hits

        async def _local_hydration_callback() -> int:
            nonlocal hydrated_locally
            async with db_lock:
                if hydrated_locally:
                    return 0
                count = await _ensure_active_builds_hydrated(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    include_abolished=include_abolished,
                    index_store=index_store,
                    visible_docs=visible_docs,
                    today=today,
                )
                hydrated_locally = True
                return count

        reranker_model = str(getattr(cfg, "MODEL_RERANKER_NAME", "") or "")
        handlers = build_retrieve_handlers(
            index_store,
            opensearch_gateway=gateway,
            model_gateway=active_model_gateway,
            reranker_model=reranker_model,
            visibility_gate_callback=_visibility_gate_callback,
            amends_callback=_amends_callback,
            hierarchy_ref_walk_callback=_hierarchy_ref_walk_callback,
            local_hydration_callback=_local_hydration_callback,
            active_policies=active_policies,
        )

        exec_context: dict[str, Any] = {
            "tenant_id": tenant_id,
            "kb_id": kb_id,
            "top_k": top_k,
            "dpp_top_k": max(top_k * 2, 16),
            "mmr_top_k": max(top_k * 2, 16),
            "tag_filters": normalized_tag_filters,
            "include_abolished": include_abolished,
            "allow_historical": allow_historical,
            "allowed_build_uids": allowed_build_uids,
            "active_policies": active_policies,
            "store": index_store,
        }
        raw_output, traces = await execute_pipeline(
            compiled=compiled,
            initial_input=query,
            handlers=handlers,
            context=exec_context,
        )

        pg_gate_applied = bool(exec_context.get("_pg_gate_applied"))
        amends_applied = bool(exec_context.get("_amends_applied"))
        evidence_set: EvidenceSet

        if pg_gate_applied and isinstance(raw_output, EvidenceSet) and (not amends_enabled or amends_applied):
            evidence_set = raw_output
        else:
            # 安全兜底网：防止自定义发布的检索 DAG 绕过 PG 可见性门控、AMENDS 联带或引用打包校验。
            candidate_hits = _extract_candidate_hits(raw_output)
            visibility_map: dict[str, DocVisibilitySnapshot] = dict(
                exec_context.get("_visibility_map") or known_visibility_map,
            )

            if not pg_gate_applied:
                gate_started = time.perf_counter()
                try:
                    verified_hits, gate_snapshots = await _visibility_gate_callback(candidate_hits)
                except CustomException:
                    raise
                except Exception as exc:
                    raise CustomException(
                        status_code=503,
                        detail=f"PG 可见性门控校验不可用: {exc}",
                        custom_code=50311,
                    ) from exc
                visibility_map.update(gate_snapshots)
                traces.append(
                    PipelineStageTrace(
                        node_id="pg_visibility_gate",
                        op="gate.pg_visibility@1.0.0",
                        duration_ms=round((time.perf_counter() - gate_started) * 1000.0, 3),
                        status="ok",
                        detail={
                            "safety_net": True,
                            "input_count": len(candidate_hits),
                            "verified_count": len(verified_hits),
                            "include_abolished": include_abolished,
                        },
                    ),
                )
            else:
                verified_hits = candidate_hits

            if amends_enabled and not amends_applied:
                amends_started = time.perf_counter()
                pinned_hits = await _amends_callback(verified_hits, visibility_map)
                pinned_uids = {hit.chunk.chunk_uid for hit in pinned_hits}
                verified_hits = [
                    *pinned_hits,
                    *(hit for hit in verified_hits if hit.chunk.chunk_uid not in pinned_uids),
                ]
                traces.append(
                    PipelineStageTrace(
                        node_id="amends_co_recall",
                        op="policy.amends_co_recall@1.0.0",
                        duration_ms=round((time.perf_counter() - amends_started) * 1000.0, 3),
                        status="ok",
                        detail={
                            "safety_net": True,
                            "enabled": True,
                            "pinned_count": len(pinned_hits),
                        },
                    ),
                )

            evidence_set = validate_and_pack_evidence(
                verified_hits,
                top_k=top_k,
                visibility_map=visibility_map,
                enforce_current_version=enforce_current_version,
                enforce_source_required=enforce_source_required,
                include_abolished=include_abolished,
                allow_historical=allow_historical,
            )

        degraded, degradation_reasons = _collect_degradation_signals(
            traces=traces,
            exec_context=exec_context,
            evidence_set=evidence_set,
        )
        retrieval_backend = str(
            exec_context.get("_retrieval_backend") or ("opensearch" if gateway is not None else "local_hybrid_store"),
        )
        meta_payload: dict[str, Any] = {
            "citations": list(evidence_set.citations),
            "retrieval_backend": retrieval_backend,
            "degraded": degraded,
            "degradation_reasons": degradation_reasons,
            "validation": dict(evidence_set.validation_summary),
        }

        query_plan = exec_context.get("_query_plan")
        intent = query_plan.intent if isinstance(query_plan, QueryPlan) else "StandardHybrid"

        response: dict[str, Any] = {
            "query": query,
            "profile": resolved_profile,
            "release_code": binding.active_release_code,
            "intent": intent,
            "evidences": list(evidence_set.evidences),
            "facets": dict(evidence_set.facets),
            "_meta": meta_payload,
        }
        if debug_trace:
            response["trace"] = {
                "stages": [stage.to_dict() for stage in traces],
            }
        return response
    finally:
        if owns_gateway and gateway is not None:
            await gateway.close()
        if owns_model_gateway and active_model_gateway is not None:
            await active_model_gateway.close()
