# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 23:02:00
# @Author  : yangyuexiong
# @File    : search.py
"""证据域纯只读在线混合检索、三重可见性门控、策略驱动 AMENDS 置顶与双层引用打包服务。"""

import asyncio
import math
import re
import time
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
from typing import Any

from loguru import logger
from sqlalchemy import or_, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from app.components.builtin import build_retrieve_handlers, ensure_builtin_operators_registered
from app.core.config import BaseConfig, get_config
from app.core.custom_exception import CustomException
from app.core.enums import DocReferenceStatus, DocRelationType, DocumentLifecycleStatus, QoSPriority
from app.integrations.model_gateway import (
    ModelGatewayClient,
    ModelGatewayError,
)
from app.integrations.qdrant import QdrantHybridVectorStore
from app.integrations.storage import RustFSClient
from app.integrations.vector_store import (
    DEFAULT_DENSE_VECTOR_DIM,
    HybridSearchBatchResult,
    HybridVectorStore,
    VectorCollectionTarget,
    resolve_vector_target,
)
from app.models.access import KbCredential
from app.models.base import shanghai_now
from app.models.document import KbActivePointer, KbChunkEvidence, KbDocument
from app.models.lineage import KbDocReference
from app.models.release import KbBinding, KbRelease
from app.ontology.applicability import ClauseApplicabilityRule
from app.pipelines.compiler import CompiledPipeline, compile_pipeline
from app.pipelines.contracts import (
    ChunkRecord,
    DocVisibilitySnapshot,
    EvidenceSet,
    PipelineStageTrace,
    QueryPlan,
    RecallHit,
)
from app.pipelines.executor import execute_pipeline
from app.pipelines.templates import (
    DEFAULT_HYBRID_RETRIEVE_PIPELINE,
    DEFAULT_RELEASE_CODE,
    DEFAULT_RELEASE_DEFINITION,
    RETRIEVE_PIPELINE_TEMPLATES,
    resolve_pipeline_reference,
)
from app.profiles.policies import (
    POLICY_AMENDS_CO_RECALL,
    POLICY_CURRENT_VERSION,
    POLICY_FORBID_REMOTE_RERANK,
    POLICY_REQUIRE_REMOTE_RERANK,
    POLICY_SOURCE_REQUIRED,
)
from app.retrieval.citations import index_citations_by_ref_id, validate_and_pack_evidence
from app.retrieval.hybrid_recall import hydrate_chunk_from_mapping, run_hybrid_vector_batch_search
from app.retrieval.query_ops import analyze_query
from app.retrieval.rerank_multihop import (
    compute_global_lexical_interaction_scores,
    rerank_cross_encoder,
    select_global_rerank_window,
)
from app.services.evidence.visibility import (
    intersect_authorized_kbs,
    query_visible_documents_batch,
    raise_pg_unavailable,
)
from app.services.publication.chunk_loader import load_build_chunks
from app.services.vocabulary import (
    load_kb_synonyms,
    match_certified_terms_for_query,
)
from app.services.vocabulary.concepts import (
    load_applicability_rules_for_hits,
    load_concept_nodes_and_seeds,
    recall_chunks_by_concepts,
)
from app.utils.deadline import RequestDeadline
from app.utils.tag_filter_ops import matches_boolean_tag_filters


def _merge_synonym_maps(*sources: dict[str, list[str]] | None) -> dict[str, list[str]]:
    """合并多来源（配置、发布快照、数据库与调用方注入）同义词映射并按原序去重。"""
    merged: dict[str, list[str]] = {}
    for source in sources:
        if not isinstance(source, dict):
            continue
        for raw_term, raw_aliases in source.items():
            term = str(raw_term).strip()
            if not term or not isinstance(raw_aliases, list):
                continue
            bucket = merged.setdefault(term, [])
            for raw_alias in raw_aliases:
                alias = str(raw_alias).strip()
                if alias and alias != term and alias not in bucket:
                    bucket.append(alias)
    return merged


def _matches_tag_filters(chunk_facets: list[str], tag_filters: list[str]) -> bool:
    """校验切块标签分面是否满足同维度多值 OR、跨维度 AND 布尔过滤语义（与向量引擎标量过滤严格一致）。"""
    return matches_boolean_tag_filters(chunk_facets, tag_filters)


_IN_CLAUSE_BATCH_SIZE = 5000
_MAX_FALLBACK_DOC_CHUNKS = 2000
_MAX_RETRY_EXCLUDE_BUILDS = 64


async def _load_active_build_pointer_map(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uids: set[str] | None = None,
    active_generation: int | None = None,
) -> dict[str, str]:
    """从权威 kb_active_pointers 表读取文档指定生效代际的 build_uid 映射（纯只读，分批防超参）。"""
    pointer_map: dict[str, str] = {}
    if doc_uids is not None:
        ordered_uids = sorted(doc_uids)
        if not ordered_uids:
            return {}
        for start in range(0, len(ordered_uids), _IN_CLAUSE_BATCH_SIZE):
            batch_uids = ordered_uids[start : start + _IN_CLAUSE_BATCH_SIZE]
            stmt = select(KbActivePointer.doc_uid, KbActivePointer.active_build_uid).where(
                KbActivePointer.tenant_id == tenant_id,
                KbActivePointer.kb_id == kb_id,
                KbActivePointer.doc_uid.in_(batch_uids),
            )
            if active_generation is not None:
                stmt = stmt.where(KbActivePointer.generation == int(active_generation))
            stmt = stmt.order_by(KbActivePointer.generation.desc(), KbActivePointer.id.desc())
            for row_doc_uid, row_build_uid in (await db.execute(stmt)).all():
                if row_doc_uid not in pointer_map and row_build_uid:
                    pointer_map[str(row_doc_uid)] = str(row_build_uid)
        return pointer_map

    stmt = select(KbActivePointer.doc_uid, KbActivePointer.active_build_uid).where(
        KbActivePointer.tenant_id == tenant_id,
        KbActivePointer.kb_id == kb_id,
    )
    if active_generation is not None:
        stmt = stmt.where(KbActivePointer.generation == int(active_generation))
    stmt = stmt.order_by(KbActivePointer.generation.desc(), KbActivePointer.id.desc())
    for row_doc_uid, row_build_uid in (await db.execute(stmt)).all():
        if row_doc_uid not in pointer_map and row_build_uid:
            pointer_map[str(row_doc_uid)] = str(row_build_uid)
    return pointer_map


def _is_doc_visible(
    doc: KbDocument,
    *,
    include_abolished: bool,
    today: date,
    resolved_build_uid: str | None = None,
) -> bool:
    """校验文档在当前检索模式下是否满足生效构建、生命周期状态与生效日期约束。"""
    effective_build = resolved_build_uid if resolved_build_uid is not None else doc.active_build_uid
    if doc.active_version <= 0 or effective_build is None:
        return False

    allowed_statuses = {DocumentLifecycleStatus.ACTIVE.value}
    if include_abolished:
        allowed_statuses.add(DocumentLifecycleStatus.ABOLISHED.value)
    if doc.lifecycle_status not in allowed_statuses:
        return False

    return not (not include_abolished and doc.effective_date is not None and doc.effective_date > today)


def _doc_to_visibility_snapshot(
    doc: KbDocument,
    *,
    resolved_build_uid: str | None = None,
) -> DocVisibilitySnapshot:
    """将 ORM 文档记录转换为只读可见性快照。"""
    return DocVisibilitySnapshot(
        doc_uid=doc.doc_uid,
        active_version=int(doc.active_version),
        active_build_uid=resolved_build_uid if resolved_build_uid is not None else doc.active_build_uid,
        lifecycle_status=doc.lifecycle_status,
        std_series_key=doc.std_series_key,
        std_year=doc.std_year,
        effective_date=doc.effective_date.isoformat() if doc.effective_date is not None else None,
        superseded_by=doc.superseded_by_doc_uid,
    )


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
    """经 evidence.visibility 共享三重门控过滤已删除、旧构建尾块或未授权历史废止文档。"""
    if not hits:
        return ([], {})

    resolved_today = today or shanghai_now().date()
    doc_uids = {hit.chunk.doc_uid for hit in hits}
    visible_map = await query_visible_documents_batch(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        include_abolished=include_abolished,
        allow_historical=include_abolished,
        doc_uids=doc_uids,
        today=resolved_today,
    )

    verified_hits: list[RecallHit] = []
    verified_snapshots: dict[str, DocVisibilitySnapshot] = {}
    for hit in hits:
        visible = visible_map.get(hit.chunk.doc_uid)
        if visible is None:
            continue
        if visible.active_version != hit.chunk.doc_version or visible.active_build_uid != hit.chunk.build_uid:
            continue
        if not _matches_tag_filters(hit.chunk.tag_facets, tag_filters):
            continue
        verified_hits.append(hit)
        verified_snapshots[visible.doc_uid] = DocVisibilitySnapshot(
            doc_uid=visible.doc_uid,
            active_version=int(visible.active_version),
            active_build_uid=visible.active_build_uid,
            lifecycle_status=visible.lifecycle_status,
            std_series_key=visible.doc.std_series_key,
            std_year=visible.doc.std_year,
            effective_date=visible.doc.effective_date.isoformat() if visible.doc.effective_date is not None else None,
            superseded_by=visible.doc.superseded_by_doc_uid,
        )

    return (verified_hits, verified_snapshots)


def _row_to_chunk_record(row: KbChunkEvidence) -> ChunkRecord | None:
    """将只读查询得到的 KbChunkEvidence ORM 行转换为 ChunkRecord。"""
    return hydrate_chunk_from_mapping(
        {
            "tenant_id": row.tenant_id,
            "kb_id": row.kb_id,
            "doc_uid": row.doc_uid,
            "doc_version": row.doc_version,
            "build_uid": row.build_uid,
            "chunk_uid": row.chunk_uid,
            "chunk_index": row.chunk_index,
            "node_id": row.node_id,
            "parent_node_id": row.parent_node_id,
            "doc_title": row.doc_title,
            "heading_path": row.heading_path,
            "chunk_text": row.chunk_text,
            "raw_text": row.raw_text,
            "raw_text_offset": row.raw_text_offset,
            "page_start": row.page_start,
            "std_code": row.std_code,
            "doc_year": row.doc_year,
            "tag_facets_json": list(row.tag_facets_json or []),
            "prov_boxes_json": list(row.prov_boxes_json or []),
            "token_count": row.token_count,
        },
        fallback_tenant_id=row.tenant_id,
        fallback_kb_id=row.kb_id,
        fallback_chunk_uid=row.chunk_uid,
    )


async def _hydrate_evidences_from_pg(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    point_ids: Sequence[str],
) -> dict[str, ChunkRecord]:
    """按 Qdrant 候选点 ID 批量从 PG kb_chunk_evidences 回读切块正文与出处坐标。"""
    clean_ids = [str(pid).strip() for pid in point_ids if str(pid).strip()]
    if not clean_ids:
        return {}
    try:
        rows = list(
            (
                await db.execute(
                    select(KbChunkEvidence).where(
                        KbChunkEvidence.tenant_id == tenant_id,
                        KbChunkEvidence.kb_id == kb_id,
                        or_(
                            KbChunkEvidence.point_id.in_(clean_ids),
                            KbChunkEvidence.chunk_uid.in_(clean_ids),
                        ),
                    ),
                )
            )
            .scalars()
            .all(),
        )
    except SQLAlchemyError as exc:
        raise_pg_unavailable(exc, stage="evidence_hydrate")

    hydrated: dict[str, ChunkRecord] = {}
    for row in rows:
        chunk = _row_to_chunk_record(row)
        if chunk is None:
            continue
        hydrated[str(row.point_id)] = chunk
        hydrated[str(row.chunk_uid)] = chunk
    return hydrated


async def _load_build_chunks_cold(
    db: AsyncSession,
    *,
    storage: RustFSClient,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    build_uid: str,
    max_chunks: int = _MAX_FALLBACK_DOC_CHUNKS,
) -> list[ChunkRecord]:
    """优先从 PG kb_chunk_evidences 在线批读指定构建切块，缺失时回退至 RustFS DocPack。"""
    stmt = (
        select(KbChunkEvidence)
        .where(
            KbChunkEvidence.tenant_id == tenant_id,
            KbChunkEvidence.kb_id == kb_id,
            KbChunkEvidence.doc_uid == doc_uid,
            KbChunkEvidence.build_uid == build_uid,
        )
        .order_by(KbChunkEvidence.chunk_index.asc())
    )
    if max_chunks > 0:
        stmt = stmt.limit(max_chunks)
    rows = list((await db.execute(stmt)).scalars().all())
    if rows:
        loaded = [chunk for row in rows if (chunk := _row_to_chunk_record(row)) is not None]
        if loaded:
            return loaded

    chunks = await load_build_chunks(
        db,
        storage=storage,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=doc_uid,
        build_uid=build_uid,
    )
    return chunks[:max_chunks] if max_chunks > 0 else chunks


async def _collect_amends_pins(
    db: AsyncSession,
    *,
    storage: RustFSClient,
    tenant_id: str,
    kb_id: str,
    verified_hits: list[RecallHit],
    visibility_map: dict[str, DocVisibilitySnapshot],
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
    amend_pointer_map = await _load_active_build_pointer_map(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uids={doc.doc_uid for doc in amend_docs},
    )
    amend_doc_map = {
        doc.doc_uid: doc
        for doc in amend_docs
        if _is_doc_visible(
            doc,
            include_abolished=False,
            today=resolved_today,
            resolved_build_uid=amend_pointer_map.get(doc.doc_uid) or doc.active_build_uid,
        )
    }
    if not amend_doc_map:
        return []

    std_key_to_doc_uid = {snap.std_series_key: uid for uid, snap in visibility_map.items() if uid in target_doc_uids and snap.std_series_key}
    base_score = max((hit.score for hit in verified_hits), default=1.0)
    existing_hits_by_doc: dict[str, list[RecallHit]] = {}
    for hit in verified_hits:
        existing_hits_by_doc.setdefault(hit.chunk.doc_uid, []).append(hit)

    pinned_hits: list[RecallHit] = []
    seen_amend_keys: set[tuple[str, str]] = set()
    doc_chunks_cache: dict[tuple[str, str], list[ChunkRecord]] = {}

    for ref in amend_refs:
        amend_doc = amend_doc_map.get(ref.src_doc_uid)
        amend_build_uid = (amend_pointer_map.get(amend_doc.doc_uid) or amend_doc.active_build_uid) if amend_doc is not None else None
        if amend_doc is None or not amend_build_uid:
            continue

        target_doc_uid = ref.dst_doc_uid or (std_key_to_doc_uid.get(ref.dst_std_key) if ref.dst_std_key else None)
        dst_clause = ref.dst_clause.strip() if isinstance(ref.dst_clause, str) and ref.dst_clause.strip() else None

        chosen_chunk: ChunkRecord | None = None
        existing_amend_hits = existing_hits_by_doc.get(amend_doc.doc_uid, [])
        if dst_clause is None and existing_amend_hits:
            chosen_chunk = existing_amend_hits[0].chunk
        elif dst_clause is not None and existing_amend_hits:
            for existing_hit in existing_amend_hits:
                if _chunk_matches_clause(existing_hit.chunk, dst_clause):
                    chosen_chunk = existing_hit.chunk
                    break

        if chosen_chunk is None:
            cache_key = (amend_doc.doc_uid, amend_build_uid)
            if cache_key not in doc_chunks_cache:
                doc_chunks_cache[cache_key] = await _load_build_chunks_cold(
                    db,
                    storage=storage,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=amend_doc.doc_uid,
                    build_uid=amend_build_uid,
                )
            doc_chunks = doc_chunks_cache[cache_key]
            if not doc_chunks:
                continue
            if ref.src_node_id:
                node_chunks = [chunk for chunk in doc_chunks if chunk.node_id == ref.src_node_id]
                if node_chunks:
                    chosen_chunk = _select_chunk_for_clause(node_chunks, dst_clause)
            if chosen_chunk is None:
                chosen_chunk = _select_chunk_for_clause(doc_chunks, dst_clause)

        amend_dedup_key = (amend_doc.doc_uid, chosen_chunk.chunk_uid)
        if amend_dedup_key in seen_amend_keys:
            continue
        seen_amend_keys.add(amend_dedup_key)

        # 同时保护配对宿主条款（优先保护匹配 dst_clause 的宿主块，否则保护宿主最高分块），避免精排/预算裁剪出现孤立修订单。
        if target_doc_uid:
            host_hits = existing_hits_by_doc.get(target_doc_uid, [])
            if host_hits:
                clause_matched_hosts = [hit for hit in host_hits if dst_clause is not None and _chunk_matches_clause(hit.chunk, dst_clause)]
                if clause_matched_hosts:
                    for host_hit in clause_matched_hosts:
                        host_hit.protected = True
                else:
                    top_host = max(host_hits, key=lambda item: (item.score, -item.rank))
                    top_host.protected = True

        visibility_map[amend_doc.doc_uid] = _doc_to_visibility_snapshot(amend_doc, resolved_build_uid=amend_build_uid)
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
    storage: RustFSClient,
    tenant_id: str,
    kb_id: str,
    hits: list[RecallHit],
    visibility_map: dict[str, DocVisibilitySnapshot],
    existing_chunk_uids: set[str],
    max_extra: int,
) -> list[RecallHit]:
    """按父节点标识单次批量 SQL 回溯同文档生效构建内的上级章节前导切块（仅对 PG 无记录的冷构建回退 DocPack）。"""
    if max_extra <= 0 or not hits:
        return []

    target_entries: list[tuple[RecallHit, str, str, str]] = []
    seen_parent_nodes: set[tuple[str, str, str]] = set()
    for hit in hits:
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
        target_entries.append((hit, hit.chunk.doc_uid, hit.chunk.build_uid, parent_node_id))

    if not target_entries:
        return []

    pair_conditions = [
        (KbChunkEvidence.build_uid == build_uid) & (KbChunkEvidence.node_id == parent_node_id) for _hit, _doc_uid, build_uid, parent_node_id in target_entries
    ]
    pg_parent_map: dict[tuple[str, str], list[ChunkRecord]] = {}
    try:
        rows = list(
            (
                await db.execute(
                    select(KbChunkEvidence)
                    .where(
                        KbChunkEvidence.tenant_id == tenant_id,
                        KbChunkEvidence.kb_id == kb_id,
                        or_(*pair_conditions),
                    )
                    .order_by(KbChunkEvidence.chunk_index.asc()),
                )
            )
            .scalars()
            .all(),
        )
        for row in rows:
            chunk = _row_to_chunk_record(row)
            if chunk is not None:
                pg_parent_map.setdefault((str(row.build_uid), str(row.node_id)), []).append(chunk)
    except SQLAlchemyError as exc:
        raise_pg_unavailable(exc, stage="hierarchy_parent_batch")

    missing_build_uids = sorted({b_uid for _h, _d, b_uid, p_nid in target_entries if (b_uid, p_nid) not in pg_parent_map})
    warm_build_uids: set[str] = set()
    if missing_build_uids:
        try:
            present_rows = (
                (
                    await db.execute(
                        select(KbChunkEvidence.build_uid)
                        .where(
                            KbChunkEvidence.tenant_id == tenant_id,
                            KbChunkEvidence.kb_id == kb_id,
                            KbChunkEvidence.build_uid.in_(missing_build_uids),
                        )
                        .distinct(),
                    )
                )
                .scalars()
                .all()
            )
            warm_build_uids = {str(uid) for uid in present_rows}
        except SQLAlchemyError as exc:
            raise_pg_unavailable(exc, stage="hierarchy_parent_warm_check")

    cold_chunks_cache: dict[tuple[str, str], list[ChunkRecord]] = {}
    parent_hits: list[RecallHit] = []
    for hit, doc_uid, build_uid, parent_node_id in target_entries:
        if len(parent_hits) >= max_extra:
            break
        candidates = pg_parent_map.get((build_uid, parent_node_id))
        parent_chunk = next((chunk for chunk in (candidates or ()) if chunk.chunk_uid not in existing_chunk_uids), None)
        if parent_chunk is None and build_uid not in warm_build_uids and (build_uid, parent_node_id) not in pg_parent_map:
            doc_key = (doc_uid, build_uid)
            if doc_key not in cold_chunks_cache:
                cold_chunks_cache[doc_key] = await _load_build_chunks_cold(
                    db,
                    storage=storage,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=doc_uid,
                    build_uid=build_uid,
                )
            parent_chunk = next(
                (chunk for chunk in cold_chunks_cache[doc_key] if chunk.node_id == parent_node_id and chunk.chunk_uid not in existing_chunk_uids),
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


def _chunk_matches_clause(chunk: ChunkRecord, dst_clause: str | None) -> bool:
    """判断单个切块标题路径或正文是否精确命中目标条款号（强制数字点号边界，杜绝 ``1.1`` 误配 ``11.1``/``1.10``）。"""
    if not dst_clause:
        return False
    needle = dst_clause.strip()
    if not needle:
        return False
    heading = chunk.heading_path or ""
    body = chunk.chunk_text or ""
    escaped = re.escape(needle)
    if needle.isdigit():
        clause_re = re.compile(rf"第\s*{escaped}\s*条")
        if clause_re.search(heading) or clause_re.search(body):
            return True
        heading_exact_re = re.compile(rf"(?:^|[\s>第]){escaped}(?:[\s条.、]|$)")
        return bool(heading_exact_re.search(heading))
    boundary_re = re.compile(rf"(?<![0-9.]){escaped}(?![0-9.])")
    return bool(boundary_re.search(heading) or boundary_re.search(body))


def _select_chunk_for_clause(chunks: list[ChunkRecord], dst_clause: str | None) -> ChunkRecord:
    """优先选择匹配目标条款号的切块，未命中时回退首块。"""
    if dst_clause:
        needle = dst_clause.strip()
        if needle:
            for chunk in chunks:
                if _chunk_matches_clause(chunk, needle):
                    return chunk
    return chunks[0]


async def _collect_cites_closure_hits(
    db: AsyncSession,
    *,
    storage: RustFSClient,
    tenant_id: str,
    kb_id: str,
    hits: list[RecallHit],
    visibility_map: dict[str, DocVisibilitySnapshot],
    existing_chunk_uids: set[str],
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
                        or_(*target_conditions),
                    )
                    .order_by(KbDocument.doc_uid.asc()),
                )
            )
            .scalars()
            .all(),
        )
        target_pointer_map = await _load_active_build_pointer_map(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uids={doc.doc_uid for doc in target_docs},
        )

        next_frontier: set[str] = set()
        hop_score = round(0.25 / hop, 6)
        for doc in target_docs:
            if len(cites_hits) >= max_extra:
                break
            if doc.doc_uid in visited_doc_uids:
                continue
            eff_build = target_pointer_map.get(doc.doc_uid) or doc.active_build_uid
            if not eff_build or not _is_doc_visible(doc, include_abolished=False, today=today, resolved_build_uid=eff_build):
                continue

            visited_doc_uids.add(doc.doc_uid)
            next_frontier.add(doc.doc_uid)
            visibility_map[doc.doc_uid] = _doc_to_visibility_snapshot(doc, resolved_build_uid=eff_build)

            chunks = await _load_build_chunks_cold(
                db,
                storage=storage,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc.doc_uid,
                build_uid=eff_build,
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
    storage: RustFSClient,
    tenant_id: str,
    kb_id: str,
    hits: list[RecallHit],
    visibility_map: dict[str, DocVisibilitySnapshot],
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
            storage=storage,
            tenant_id=tenant_id,
            kb_id=kb_id,
            hits=hits,
            visibility_map=visibility_map,
            existing_chunk_uids=existing_chunk_uids,
            max_extra=max_extra,
        )

    cites_hits = await _collect_cites_closure_hits(
        db,
        storage=storage,
        tenant_id=tenant_id,
        kb_id=kb_id,
        hits=hits,
        visibility_map=visibility_map,
        existing_chunk_uids=existing_chunk_uids,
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


def _parse_single_embedding_response(response: dict[str, Any]) -> list[float] | None:
    """从模型网关 ``/v1/embeddings`` 响应中提取单条查询浮点稠密向量。"""
    raw_data = response.get("data")
    if isinstance(raw_data, list) and raw_data:
        first = raw_data[0]
        if isinstance(first, dict):
            vec = first.get("embedding")
            if isinstance(vec, list) and vec and all(isinstance(val, int | float) and not isinstance(val, bool) for val in vec):
                return [float(val) for val in vec]

    return None


async def _resolve_online_query_dense_vector(
    *,
    query: str,
    model_gateway: ModelGatewayClient | None,
    embedding_model: str,
    query_instruction: str = "",
    expected_dim: int = DEFAULT_DENSE_VECTOR_DIM,
    request_deadline: RequestDeadline | None = None,
    reserve_delivery_ms: float = 0.0,
) -> tuple[list[float] | None, str | None]:
    """以 P0_ONLINE 优先级生成查询稠密向量，遵循统一请求级 ``RequestDeadline``（零 1.5s 硬封顶）。

    当剩余预算耗尽、向量接口超时、熔断、异常或返回维度与契约不符时记录降级原因并返回 ``None``，
    使在线检索在方案允许时平滑降级为 Qdrant 稀疏词法召回。
    """
    if model_gateway is None or not model_gateway.base_url.strip():
        return (None, None)

    cleaned_query = query.strip()
    if not cleaned_query:
        return (None, None)

    read_cap = max(0.05, float(model_gateway.read_timeout_seconds))
    if request_deadline is not None:
        remaining = request_deadline.remaining_seconds(reserve_ms=reserve_delivery_ms)
        if remaining <= 0.0:
            return (None, "query_embedding_skipped:deadline_exhausted")
        online_timeout = min(remaining, read_cap)
    else:
        online_timeout = read_cap

    embedding_input = f"{query_instruction}{cleaned_query}" if query_instruction.strip() else cleaned_query
    try:
        response = await asyncio.wait_for(
            model_gateway.embeddings(
                payload={
                    "model": embedding_model or "embedding-default",
                    "input": [embedding_input],
                },
                priority=QoSPriority.P0_ONLINE,
                timeout_seconds=online_timeout,
            ),
            timeout=online_timeout,
        )
        vector = _parse_single_embedding_response(response)
        if vector is None:
            return (None, "query_embedding_empty_response")
        if expected_dim > 0 and len(vector) != expected_dim:
            logger.warning(
                f"在线查询向量维度不匹配（expected={expected_dim}, actual={len(vector)}），降级为 BM25 词法召回",
            )
            return (None, f"query_embedding_dimension_mismatch:expected={expected_dim},actual={len(vector)}")
        return (vector, None)
    except Exception as exc:  # noqa: BLE001
        logger.warning(f"在线查询向量化失败，尝试降级为 Qdrant 稀疏词法召回: {type(exc).__name__}: {exc}")
        return (None, f"query_embedding_fallback:{type(exc).__name__}")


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
    profile: str | None = None,
    top_k: int = 8,
    max_tokens: int = 3500,
    include_abolished: bool = False,
    allow_historical: bool = False,
    authorized_kb_ids: frozenset[str] | None = None,
    principal_id: str | None = None,
    tag_filters: list[str] | None = None,
    debug_trace: bool = False,
    synonyms: dict[str, list[str]] | None = None,
    include_advisory_synonyms: bool = False,
    query_facts: dict[str, Any] | None = None,
    caller_timeout_ms: int | float | None = None,
    request_deadline: RequestDeadline | None = None,
    storage_client: RustFSClient | None = None,
    vector_store: HybridVectorStore | None = None,
    model_gateway: ModelGatewayClient | None = None,
    settings: BaseConfig | None = None,
) -> dict[str, Any]:
    """执行 Qdrant 单引擎双路检索、PG kb_chunk_evidences 锚点/回读与 O(K) 可见性门控、策略驱动修订置顶与双层引用打包。"""
    request_started_at = time.monotonic()
    if authorized_kb_ids is not None:
        intersect_authorized_kbs(authorized_kb_ids=authorized_kb_ids, default_kb_id=kb_id)

    if include_abolished and not allow_historical:
        raise CustomException(
            status_code=403,
            detail="查询历史废止文档需要历史模式授权",
            custom_code=40302,
        )

    cfg = settings or get_config()
    owns_store = False
    store: HybridVectorStore | None = vector_store
    if store is None and (getattr(cfg, "QDRANT_ENABLED", False) or str(getattr(cfg, "QDRANT_URL", "")).strip()):
        store = QdrantHybridVectorStore.from_settings(cfg)
        owns_store = True

    if store is None:
        raise CustomException(
            status_code=503,
            detail="Qdrant 混合检索引擎未启用或不可用，拒绝降级至本地内存检索",
            custom_code=50310,
        )

    owns_model_gateway = False
    active_model_gateway: ModelGatewayClient | None = model_gateway
    if active_model_gateway is None and cfg.MODEL_GATEWAY_BASE_URL:
        active_model_gateway = ModelGatewayClient.from_settings(cfg)
        owns_model_gateway = True

    owns_storage = False
    active_storage: RustFSClient | None = storage_client

    def _get_storage() -> RustFSClient:
        nonlocal active_storage, owns_storage
        if active_storage is None:
            active_storage = RustFSClient.from_settings(cfg)
            owns_storage = True
        return active_storage

    try:
        today = shanghai_now().date()
        # 纯只读加载知识库绑定与发布定义；未初始化时回退内存默认定义，绝不写入数据库。
        binding_row = (
            await db.execute(
                select(KbBinding).where(
                    KbBinding.tenant_id == tenant_id,
                    KbBinding.kb_id == kb_id,
                ),
            )
        ).scalar_one_or_none()
        active_generation = int(binding_row.active_generation) if binding_row is not None and int(binding_row.active_generation) >= 1 else 1
        release_code = binding_row.active_release_code if binding_row is not None else DEFAULT_RELEASE_CODE

        release_row = (
            await db.execute(
                select(KbRelease).where(
                    KbRelease.tenant_id == tenant_id,
                    KbRelease.kb_id == kb_id,
                    KbRelease.release_code == release_code,
                ),
            )
        ).scalar_one_or_none()
        release_definition: dict[str, Any] = (
            dict(release_row.definition_json) if release_row is not None and isinstance(release_row.definition_json, dict) else dict(DEFAULT_RELEASE_DEFINITION)
        )

        effective_contract = (
            dict(release_row.index_contract_json)
            if release_row is not None and isinstance(release_row.index_contract_json, dict)
            else dict(DEFAULT_RELEASE_DEFINITION["index_contract"])
        )
        vector_target = resolve_vector_target(
            effective_contract,
            tenant_id=tenant_id,
            kb_id=kb_id,
            generation=active_generation,
        )
        explicit_embedding_model, embedding_dim, query_instruction = _resolve_kb_embedding_contract(
            vector_target=vector_target,
            index_contract=effective_contract,
            cfg=cfg,
        )

        retrieve_profiles = release_definition.get("retrieve_profiles", {})
        if profile is not None:
            if isinstance(retrieve_profiles, dict) and profile in retrieve_profiles:
                resolved_profile = profile
                profile_definition = retrieve_profiles[profile]
            elif profile in RETRIEVE_PIPELINE_TEMPLATES:
                resolved_profile = profile
                profile_definition = RETRIEVE_PIPELINE_TEMPLATES[profile]
            elif profile == "default" and (not isinstance(retrieve_profiles, dict) or not retrieve_profiles):
                resolved_profile = "default"
                profile_definition = DEFAULT_HYBRID_RETRIEVE_PIPELINE
            else:
                raise CustomException(
                    status_code=400,
                    detail=f"知识库 {kb_id} 不存在请求的检索 Profile: {profile}",
                    custom_code=40020,
                    data={"error_code": "PROFILE_NOT_FOUND", "kb_id": kb_id, "profile": profile},
                )
        elif isinstance(retrieve_profiles, dict) and "default" in retrieve_profiles:
            resolved_profile = "default"
            profile_definition = retrieve_profiles["default"]
        else:
            resolved_profile = "default"
            profile_definition = DEFAULT_HYBRID_RETRIEVE_PIPELINE

        raw_policies = release_definition.get("policies")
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

        allow_remote_rerank, require_remote_rerank, has_ce_node, node_rerank_model, _ = _resolve_kb_rerank_flags(
            release_definition=release_definition,
            compiled=compiled,
            active_policies=active_policies,
        )
        if require_remote_rerank and not allow_remote_rerank:
            raise CustomException(
                status_code=400,
                detail=f"知识库 {kb_id} 检索策略冲突：同时声明强制远端精排与禁止正文外发远端精排",
                custom_code=40024,
                data={"error_code": "INCOMPATIBLE_RERANK_POLICY", "kb_id": kb_id},
            )
        if require_remote_rerank and not has_ce_node:
            raise CustomException(
                status_code=400,
                detail=f"知识库 {kb_id} 策略强制要求远端精排，与所选 Profile ({resolved_profile}) 不兼容",
                custom_code=40024,
                data={"error_code": "INCOMPATIBLE_RERANK_POLICY", "kb_id": kb_id, "profile": resolved_profile},
            )
        remote_gateway_ready = active_model_gateway is not None and bool(active_model_gateway.base_url.strip())
        if require_remote_rerank and not remote_gateway_ready:
            raise CustomException(
                status_code=503,
                detail=f"知识库 {kb_id} 策略强制要求远端精排，但模型网关未配置或不可用",
                custom_code=50312,
                data={"error_code": "REQUIRED_REMOTE_RERANK_UNAVAILABLE", "kb_id": kb_id},
            )
        effective_max_tokens = max(1, int(max_tokens))

        service_budget_ms = max(1, int(getattr(cfg, "RETRIEVE_REQUEST_BUDGET_MS", 3000)))
        reserve_delivery_ms = max(0, int(getattr(cfg, "RETRIEVE_DELIVERY_RESERVE_MS", 120)))
        cfg_rerank_timeout_ms = max(1, int(getattr(cfg, "MODEL_RERANK_TIMEOUT_MS", 1500)))
        rerank_window_size = max(1, min(64, int(getattr(cfg, "MODEL_RERANK_WINDOW_SIZE", 24))))
        rerank_max_pair_tokens = max(69, int(getattr(cfg, "MODEL_RERANK_MAX_PAIR_TOKENS", 512)))
        rerank_max_query_tokens = max(1, int(getattr(cfg, "MODEL_RERANK_MAX_QUERY_TOKENS", 128)))
        gw_rerank_timeout_ms = getattr(active_model_gateway, "rerank_timeout_ms", None)
        effective_rerank_timeout_ms = (
            min(cfg_rerank_timeout_ms, max(1, int(gw_rerank_timeout_ms)))
            if isinstance(gw_rerank_timeout_ms, int) and not isinstance(gw_rerank_timeout_ms, bool) and gw_rerank_timeout_ms > 0
            else cfg_rerank_timeout_ms
        )
        rerank_node_timeouts = [node.timeout_ms for node in compiled.nodes.values() if node.op == "rank.cross_encoder@1.0.0" and node.timeout_ms is not None]
        if rerank_node_timeouts:
            effective_rerank_timeout_ms = min(effective_rerank_timeout_ms, min(rerank_node_timeouts))

        if request_deadline is not None:
            active_deadline = request_deadline.tighten(
                service_budget_ms=float(service_budget_ms),
                profile_budget_ms=float(compiled.timeout_ms) if compiled.timeout_ms is not None else None,
                caller_timeout_ms=float(caller_timeout_ms) if caller_timeout_ms is not None else None,
            )
        else:
            active_deadline = RequestDeadline.from_budgets(
                service_budget_ms=float(service_budget_ms),
                profile_budget_ms=float(compiled.timeout_ms) if compiled.timeout_ms is not None else None,
                caller_timeout_ms=float(caller_timeout_ms) if caller_timeout_ms is not None else None,
                started_at=request_started_at,
            )

        normalized_tag_filters = list(tag_filters or [])
        db_lock = asyncio.Lock()
        known_visibility_map: dict[str, DocVisibilitySnapshot] = {}
        rejected_build_uids: set[str] = set()

        async def _visibility_gate_callback(
            hits: list[RecallHit],
        ) -> tuple[list[RecallHit], dict[str, DocVisibilitySnapshot]]:
            async with db_lock:
                try:
                    verified_hits, verified_snapshots = await _apply_pg_visibility_gate(
                        db,
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        hits=hits,
                        include_abolished=include_abolished,
                        tag_filters=normalized_tag_filters,
                        today=today,
                    )
                finally:
                    if db.in_transaction():
                        await db.rollback()
            kept_chunk_uids = {hit.chunk.chunk_uid for hit in verified_hits}
            for hit in hits:
                if hit.chunk.chunk_uid not in kept_chunk_uids and hit.chunk.build_uid:
                    rejected_build_uids.add(hit.chunk.build_uid)
            known_visibility_map.update(verified_snapshots)
            return (verified_hits, verified_snapshots)

        async def _amends_callback(
            verified_hits: list[RecallHit],
            visibility_map: dict[str, DocVisibilitySnapshot],
        ) -> list[RecallHit]:
            async with db_lock:
                try:
                    pinned_hits = await _collect_amends_pins(
                        db,
                        storage=_get_storage(),
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        verified_hits=verified_hits,
                        visibility_map=visibility_map,
                        today=today,
                    )
                finally:
                    if db.in_transaction():
                        await db.rollback()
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
                try:
                    extra_hits = await _collect_hierarchy_and_ref_walk(
                        db,
                        storage=_get_storage(),
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        hits=hits,
                        visibility_map=visibility_map,
                        max_hops=max_hops,
                        max_extra=max_extra,
                        expand_parent=expand_parent,
                        today=today,
                    )
                finally:
                    if db.in_transaction():
                        await db.rollback()
            known_visibility_map.update(visibility_map)
            return extra_hits

        async def _evidence_hydrate_callback(
            point_ids: Sequence[str],
        ) -> dict[str, ChunkRecord]:
            async with db_lock:
                try:
                    return await _hydrate_evidences_from_pg(
                        db,
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        point_ids=point_ids,
                    )
                finally:
                    if db.in_transaction():
                        await db.rollback()

        async def _concept_recall_port(
            query_plan: QueryPlan,
            expanded_concept_uids: list[str],
            context: dict[str, Any],
        ) -> list[RecallHit]:
            async with db_lock:
                try:
                    return await recall_chunks_by_concepts(
                        db,
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        query_plan=query_plan,
                        expanded_concept_uids=expanded_concept_uids,
                        storage=_get_storage(),
                        vector_store=store,
                        vector_target=vector_target,
                        active_generation=active_generation,
                        limit=max(int(context.get("top_k", top_k)) * 4, 20),
                    )
                finally:
                    if db.in_transaction():
                        await db.rollback()

        applicability_annotated_hits: list[RecallHit] = []

        async def _applicability_rules_port(
            hits: list[RecallHit],
            context: dict[str, Any],
        ) -> dict[str, list[ClauseApplicabilityRule]]:
            del context
            applicability_annotated_hits.clear()
            applicability_annotated_hits.extend(hits)
            async with db_lock:
                try:
                    return await load_applicability_rules_for_hits(
                        db,
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        hits=hits,
                        include_abolished=include_abolished,
                    )
                finally:
                    if db.in_transaction():
                        await db.rollback()

        uses_ontology_ops = any(node.op.startswith(("recall.concept@", "evidence.applicability@", "ontology.")) for node in compiled.nodes.values())
        concept_nodes: list[Any] = []
        seed_concept_uids: list[str] = []
        if uses_ontology_ops:
            concept_nodes, seed_concept_uids = await load_concept_nodes_and_seeds(
                db,
                tenant_id,
                kb_id,
                query,
            )

        reranker_model = node_rerank_model or str(getattr(cfg, "MODEL_RERANKER_NAME", "") or "")
        embedding_model = explicit_embedding_model or "embedding-default"
        db_synonyms = await load_kb_synonyms(
            db,
            tenant_id,
            kb_id,
            include_advisory=include_advisory_synonyms,
            inherited_kb_ids=None,
        )
        certified_terms = await match_certified_terms_for_query(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            query_text=query,
        )
        release_synonyms = release_definition.get("synonyms") if isinstance(release_definition, dict) else None
        config_synonyms = getattr(cfg, "KB_STATIC_SYNONYMS", None)
        merged_synonyms = _merge_synonym_maps(
            config_synonyms if isinstance(config_synonyms, dict) else None,
            release_synonyms if isinstance(release_synonyms, dict) else None,
            db_synonyms,
            synonyms,
        )
        # 在执行远端向量网关与 Qdrant 检索前释放前置只读事务，避免连接池长时间 idle in transaction
        if db.in_transaction():
            await db.rollback()
        has_dense_recall = any(node.op.startswith("recall.dense@") for node in compiled.nodes.values())
        has_sparse_recall = any(node.op.startswith("recall.bm25@") for node in compiled.nodes.values())
        query_dense_vector = None
        embedding_degradation = None
        if has_dense_recall:
            query_dense_vector, embedding_degradation = await _resolve_online_query_dense_vector(
                query=query,
                model_gateway=active_model_gateway,
                embedding_model=embedding_model,
                query_instruction=query_instruction,
                expected_dim=embedding_dim,
                request_deadline=active_deadline,
                reserve_delivery_ms=float(reserve_delivery_ms),
            )
            if query_dense_vector is None and not vector_target.allow_lexical_fallback:
                raise CustomException(
                    status_code=503,
                    detail="方案要求语义召回且禁止词法降级，查询向量不可用",
                    custom_code=50310,
                    data={
                        "error_code": "SEMANTIC_REQUIRED_EMBEDDING_UNAVAILABLE",
                        "fail_closed": True,
                        "reason": embedding_degradation or "embedding_unavailable",
                    },
                )

        handlers = build_retrieve_handlers(
            vector_store=store,
            model_gateway=active_model_gateway if allow_remote_rerank else None,
            reranker_model=reranker_model,
            evidence_hydrate_callback=_evidence_hydrate_callback,
            visibility_gate_callback=_visibility_gate_callback,
            amends_callback=_amends_callback,
            hierarchy_ref_walk_callback=_hierarchy_ref_walk_callback,
            active_policies=active_policies,
        )

        async def _execute_once(exclude_builds: list[str] | None = None) -> tuple[EvidenceSet, list[PipelineStageTrace], dict[str, Any]]:
            ctx: dict[str, Any] = {
                "tenant_id": tenant_id,
                "kb_id": kb_id,
                "active_generation": active_generation,
                "vector_target": vector_target,
                "embedding_dim": embedding_dim,
                "embedding_model": embedding_model,
                "_allow_lexical_fallback": vector_target.allow_lexical_fallback,
                "_coalesce_hybrid_batch": bool(has_dense_recall and has_sparse_recall),
                "_has_dense_recall": has_dense_recall,
                "_has_sparse_recall": has_sparse_recall,
                "top_k": top_k,
                "max_tokens": effective_max_tokens,
                "dpp_top_k": max(top_k * 2, 16),
                "mmr_top_k": max(top_k * 2, 16),
                "tag_filters": normalized_tag_filters,
                "include_abolished": include_abolished,
                "allow_historical": allow_historical,
                "active_policies": active_policies,
                "synonyms": merged_synonyms,
                "query_facts": dict(query_facts or {}),
                "concept_nodes": concept_nodes,
                "seed_concept_uids": seed_concept_uids,
                "concept_recall_port": _concept_recall_port,
                "applicability_rules_port": _applicability_rules_port,
                "request_deadline": active_deadline,
                "retrieve_delivery_reserve_ms": float(reserve_delivery_ms),
                "rerank_window_size": rerank_window_size,
                "rerank_max_pair_tokens": rerank_max_pair_tokens,
                "rerank_max_query_tokens": rerank_max_query_tokens,
                "rerank_operator_timeout_ms": float(effective_rerank_timeout_ms),
            }
            if exclude_builds:
                ctx["_exclude_build_uids"] = list(exclude_builds)
            if query_dense_vector is not None:
                ctx["query_vector"] = query_dense_vector
            if embedding_degradation is not None:
                ctx["_embedding_unavailable"] = True
                ctx["_degradation_reasons"] = [embedding_degradation]

            raw_out, stage_traces = await execute_pipeline(
                compiled=compiled,
                initial_input=query,
                handlers=handlers,
                context=ctx,
            )

            pg_gate_applied = bool(ctx.get("_pg_gate_applied"))
            amends_applied = bool(ctx.get("_amends_applied"))

            if pg_gate_applied and isinstance(raw_out, EvidenceSet) and (not amends_enabled or amends_applied):
                return (raw_out, stage_traces, ctx)

            # 安全兜底网：防止自定义发布的检索 DAG 绕过 PG 可见性门控、AMENDS 联带或引用打包校验。
            candidate_hits = _extract_candidate_hits(raw_out)
            visibility_map: dict[str, DocVisibilitySnapshot] = dict(
                ctx.get("_visibility_map") or known_visibility_map,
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
                stage_traces.append(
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
                amended_host_uids = {hit.amendment_of_doc_uid for hit in pinned_hits if hit.amendment_of_doc_uid}
                remaining_verified = [hit for hit in verified_hits if hit.chunk.chunk_uid not in pinned_uids]
                for host_doc_uid in amended_host_uids:
                    host_hits = [hit for hit in remaining_verified if hit.chunk.doc_uid == host_doc_uid]
                    if host_hits and not any(hit.protected for hit in host_hits):
                        host_hits[0].protected = True
                verified_hits = [
                    *pinned_hits,
                    *remaining_verified,
                ]
                stage_traces.append(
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

            packed_set = validate_and_pack_evidence(
                verified_hits,
                top_k=top_k,
                max_tokens=effective_max_tokens,
                visibility_map=visibility_map,
                enforce_current_version=enforce_current_version,
                enforce_source_required=enforce_source_required,
                include_abolished=include_abolished,
                allow_historical=allow_historical,
            )
            return (packed_set, stage_traces, ctx)

        try:
            evidence_set, traces, exec_context = await _execute_once(exclude_builds=None)
        except (ModelGatewayError, RuntimeError, TimeoutError) as exc:
            if require_remote_rerank:
                raise CustomException(
                    status_code=503,
                    detail=f"知识库 {kb_id} 策略强制要求远端精排，但远端精排失败: {exc}",
                    custom_code=50312,
                    data={"error_code": "REQUIRED_REMOTE_RERANK_FAILED", "kb_id": kb_id, "reason": type(exc).__name__},
                ) from exc
            raise

        # PR14-AC04: 当 PG O(K) 可见性门控淘汰过期/废止构建导致结果不足 top_k 时，最多执行 1 次带小集合 must_not 的重试。
        visibility_gate_retried = False
        excluded_stale_builds_count = 0
        if len(evidence_set.evidences) < top_k and rejected_build_uids:
            retry_exclude = sorted(rejected_build_uids)[:_MAX_RETRY_EXCLUDE_BUILDS]
            excluded_stale_builds_count = len(retry_exclude)
            retry_evidence_set, retry_traces, retry_ctx = await _execute_once(exclude_builds=retry_exclude)
            visibility_gate_retried = True
            if len(retry_evidence_set.evidences) >= len(evidence_set.evidences):
                evidence_set = retry_evidence_set
                traces = retry_traces
                exec_context = retry_ctx

        if require_remote_rerank:
            failed_ce = next((st for st in traces if st.op == "rank.cross_encoder@1.0.0" and st.status in ("fallback", "skipped", "error")), None)
            raw_ce_diag = exec_context.get("_rerank_diagnostics")
            diag_skip_reason = str(raw_ce_diag.get("skip_reason") or "").strip() if isinstance(raw_ce_diag, dict) else ""
            if failed_ce is not None or diag_skip_reason:
                fail_reason = str(failed_ce.detail.get("reason") or failed_ce.status) if failed_ce is not None else diag_skip_reason
                raise CustomException(
                    status_code=503,
                    detail=f"知识库 {kb_id} 策略强制要求远端精排，但远端精排失败或降级: {fail_reason}",
                    custom_code=50312,
                    data={
                        "error_code": "REQUIRED_REMOTE_RERANK_FAILED",
                        "kb_id": kb_id,
                        "reason": fail_reason,
                    },
                )

        # 交付前复核凭证吊销与单库实时授权边界，防止检索在途撤权泄漏结果
        if principal_id and principal_id.strip():
            if db.in_transaction():
                await db.rollback()
            db.expire_all()
            await _verify_live_principal_authorization(
                db,
                tenant_id=tenant_id,
                principal_id=principal_id,
                target_kb_ids=(kb_id,),
            )
            if db.in_transaction():
                await db.rollback()

        degraded, degradation_reasons = _collect_degradation_signals(
            traces=traces,
            exec_context=exec_context,
            evidence_set=evidence_set,
        )
        retrieval_backend = str(exec_context.get("_retrieval_backend") or "qdrant")
        normalized_citations: list[dict[str, Any]] = []
        for item in evidence_set.citations:
            cit = dict(item)
            if "active_build_uid" not in cit and cit.get("build_uid"):
                cit["active_build_uid"] = cit["build_uid"]
            if "page_end" not in cit and cit.get("page_start") is not None:
                cit["page_end"] = cit["page_start"]
            normalized_citations.append(cit)
        citation_by_ref = {str(cit.get("ref_id")): cit for cit in normalized_citations if cit.get("ref_id")}
        stage_latencies_ms = {stage.node_id: float(stage.duration_ms) for stage in traces}
        meta_payload: dict[str, Any] = {
            "citations": normalized_citations,
            "certified_terms": list(certified_terms),
            "retrieval_backend": retrieval_backend,
            "vector_provider": vector_target.provider,
            "active_generation": active_generation,
            "remote_rerank_skipped_by_policy": not allow_remote_rerank,
            "degraded": degraded,
            "degradation_reasons": degradation_reasons,
            "stage_latencies_ms": stage_latencies_ms,
            "request_budget_ms": round(active_deadline.budget_ms, 3),
            "validation": dict(evidence_set.validation_summary),
            "visibility_gate_retried": visibility_gate_retried,
            "excluded_stale_builds": excluded_stale_builds_count,
        }
        raw_rerank_diagnostics = exec_context.get("_rerank_diagnostics")
        if isinstance(raw_rerank_diagnostics, dict) and raw_rerank_diagnostics:
            meta_payload["rerank"] = dict(raw_rerank_diagnostics)
        raw_applicability_summary = exec_context.get("_applicability_summary")
        if isinstance(raw_applicability_summary, dict):
            meta_payload["applicability"] = dict(raw_applicability_summary)

        hit_applicability_by_chunk = {
            hit.chunk.chunk_uid: dict(hit.applicability) for hit in (*applicability_annotated_hits, *evidence_set.hits) if isinstance(hit.applicability, dict)
        }
        packed_evidences: list[dict[str, Any]] = []
        for ev in evidence_set.evidences:
            ev_copy = dict(ev)
            ev_chunk_uid = str(ev_copy.get("chunk_uid") or "")
            if ev_chunk_uid in hit_applicability_by_chunk and "applicability" not in ev_copy:
                ev_copy["applicability"] = hit_applicability_by_chunk[ev_chunk_uid]
            cit = citation_by_ref.get(str(ev_copy.get("ref_id") or ""), {})
            if "doc_version" not in ev_copy and cit.get("doc_version") is not None:
                ev_copy["doc_version"] = cit["doc_version"]
            if "active_build_uid" not in ev_copy and cit.get("build_uid"):
                ev_copy["active_build_uid"] = cit["build_uid"]
            if "page_end" not in ev_copy and ev_copy.get("page_start") is not None:
                ev_copy["page_end"] = ev_copy["page_start"]
            packed_evidences.append(ev_copy)

        query_plan = exec_context.get("_query_plan")
        intent = query_plan.intent if isinstance(query_plan, QueryPlan) else "StandardHybrid"

        response: dict[str, Any] = {
            "query": query,
            "profile": resolved_profile,
            "release_code": release_code,
            "intent": intent,
            "evidences": packed_evidences,
            "facets": dict(evidence_set.facets),
            "_meta": meta_payload,
        }
        if debug_trace:
            raw_fusion_metrics = exec_context.get("_fusion_metrics")
            raw_multihop_terms = exec_context.get("_multihop_terms")
            raw_ontology_metrics = exec_context.get("_ontology_metrics")
            response["trace"] = {
                "stages": [stage.to_dict() for stage in traces],
                "fusion_metrics": dict(raw_fusion_metrics) if isinstance(raw_fusion_metrics, dict) else {},
                "multihop_terms": [str(term) for term in raw_multihop_terms] if isinstance(raw_multihop_terms, list) else [],
                **({"rerank_diagnostics": dict(raw_rerank_diagnostics)} if isinstance(raw_rerank_diagnostics, dict) and raw_rerank_diagnostics else {}),
                **({"ontology_metrics": dict(raw_ontology_metrics)} if isinstance(raw_ontology_metrics, dict) else {}),
            }
        return response
    except (SQLAlchemyError, OSError) as exc:
        raise_pg_unavailable(exc, stage="execute_retrieval")
    finally:
        if owns_store and store is not None:
            await store.close()
        if owns_model_gateway and active_model_gateway is not None:
            await active_model_gateway.close()
        if owns_storage and active_storage is not None:
            await active_storage.close()


_GENERIC_EMBEDDING_PLACEHOLDERS: frozenset[str] = frozenset({"", "sparse_local_v1", "embedding-default"})


async def _verify_live_principal_authorization(
    db: AsyncSession,
    *,
    tenant_id: str,
    principal_id: str | None,
    target_kb_ids: Sequence[str],
) -> None:
    """交付前从数据库复核凭证未吊销且全部目标知识库仍在实时授权集合内（任一库被撤权整次 403/40301）。"""
    if not principal_id or not principal_id.strip():
        return
    cred_row = (
        await db.execute(
            select(KbCredential).where(
                KbCredential.tenant_id == tenant_id,
                KbCredential.credential_uid == principal_id.strip(),
            ),
        )
    ).scalar_one_or_none()
    if cred_row is None:
        return
    if bool(cred_row.revoked) or int(cred_row.is_deleted or 0) != 0:
        raise CustomException(
            status_code=403,
            detail="当前接入凭证在检索期间已被吊销，拒绝交付结果",
            custom_code=40301,
        )
    raw_live_kbs = [str(item).strip() for item in (cred_row.authorized_kb_ids_json or []) if str(item).strip()]
    if not raw_live_kbs and cred_row.kb_id and str(cred_row.kb_id).strip():
        raw_live_kbs = [str(cred_row.kb_id).strip()]
    if not raw_live_kbs:
        raise CustomException(
            status_code=403,
            detail="当前接入凭证在检索期间已无有效授权知识库，拒绝交付结果",
            custom_code=40301,
        )
    live_auth_kbs = frozenset(raw_live_kbs)
    if "*" not in live_auth_kbs and not all(kid in live_auth_kbs for kid in target_kb_ids):
        raise CustomException(
            status_code=403,
            detail="当前接入凭证的知识库授权范围在检索期间已被收回，拒绝交付结果",
            custom_code=40301,
        )


@dataclass(frozen=True, slots=True)
class _KbRetrievalPlan:
    """跨库检索阶段 1 解析得到的单库不可变检索快照计划。"""

    kb_id: str
    active_generation: int
    release_code: str
    vector_target: VectorCollectionTarget
    resolved_profile: str
    compiled_pipeline: CompiledPipeline
    active_policies: tuple[str, ...]
    allow_remote_rerank: bool
    require_remote_rerank: bool
    has_dense_recall: bool
    has_sparse_recall: bool
    recall_limit: int
    has_hierarchy_ref_walk: bool
    hierarchy_max_hops: int
    hierarchy_max_extra: int
    hierarchy_expand_parent: bool
    has_cross_encoder_node: bool
    embedding_model: str
    embedding_dim: int
    query_instruction: str
    reranker_model: str
    rerank_timeout_ms: int | None
    synonyms: dict[str, list[str]]


def _resolve_kb_embedding_contract(
    *,
    vector_target: VectorCollectionTarget,
    index_contract: dict[str, Any],
    cfg: BaseConfig,
) -> tuple[str, int, str]:
    """按索引代际契约优先、全局默认兜底的规则解析单库有效 Embedding 模型、维度与查询指令。"""
    raw_model = str(vector_target.model or "").strip()
    configured_model = str(getattr(cfg, "MODEL_EMBEDDING_NAME", "") or "").strip()
    if raw_model not in _GENERIC_EMBEDDING_PLACEHOLDERS:
        effective_model = raw_model
    elif configured_model:
        effective_model = configured_model
    else:
        effective_model = raw_model or "embedding-default"

    default_dim = max(
        1,
        int(getattr(cfg, "MODEL_EMBEDDING_DIMENSIONS", DEFAULT_DENSE_VECTOR_DIM) or DEFAULT_DENSE_VECTOR_DIM),
    )
    effective_dim = vector_target.dimensions or default_dim

    embedding_cfg = index_contract.get("embedding")
    contract_instruction = str(embedding_cfg.get("query_instruction") or "").strip() if isinstance(embedding_cfg, dict) else ""
    effective_instruction = contract_instruction or str(getattr(cfg, "MODEL_EMBEDDING_QUERY_INSTRUCTION", "") or "")
    return (effective_model, effective_dim, effective_instruction)


def _resolve_kb_rerank_flags(
    *,
    release_definition: dict[str, Any],
    compiled: CompiledPipeline,
    active_policies: tuple[str, ...],
) -> tuple[bool, bool, bool, str, int | None]:
    """按顶层发布声明与正式策略常量单调组合解析单库远端精排边界与强制策略，返回 ``(allow, require, has_node, model, timeout_ms)``。"""
    allow_remote = True
    require_remote = False

    if isinstance(release_definition.get("allow_remote_rerank"), bool):
        allow_remote = allow_remote and bool(release_definition["allow_remote_rerank"])
    if isinstance(release_definition.get("require_remote_rerank"), bool):
        require_remote = require_remote or bool(release_definition["require_remote_rerank"])

    if POLICY_FORBID_REMOTE_RERANK in active_policies:
        allow_remote = False
    if POLICY_REQUIRE_REMOTE_RERANK in active_policies:
        require_remote = True

    rerank_nodes = [node for node in compiled.nodes.values() if node.op == "rank.cross_encoder@1.0.0"]
    has_node = bool(rerank_nodes)
    if any(node.on_unavailable is None for node in rerank_nodes):
        require_remote = True

    explicit_model = next(
        (str(node.params.get("model") or "").strip() for node in rerank_nodes if str(node.params.get("model") or "").strip()),
        "",
    )
    node_timeouts = [int(node.timeout_ms) for node in rerank_nodes if node.timeout_ms is not None]
    timeout_ms = min(node_timeouts) if node_timeouts else None
    return (allow_remote, require_remote, has_node, explicit_model, timeout_ms)


def _chunk_matches_meta_filters(
    chunk: ChunkRecord,
    *,
    doc_year: int | None,
    std_code: str | None,
) -> bool:
    """校验候选切块是否满足可选的 ``doc_year`` 与 ``std_code`` 过滤条件。"""
    if doc_year is not None and chunk.doc_year != doc_year:
        return False
    if std_code is not None:
        needle = std_code.strip().lower()
        if needle and needle not in str(chunk.std_code or "").strip().lower():
            return False
    return True


def _assemble_kb_raw_hits(
    batch_res: HybridSearchBatchResult,
    hydrated: dict[str, ChunkRecord],
) -> list[RecallHit]:
    """合并单库 Qdrant 原始稠密与稀疏候选并保留未归一化原始稠密分 ``raw_dense``。"""
    dense_map: dict[str, float] = {}
    for pid, raw_score in batch_res.dense_hits:
        if pid not in dense_map:
            dense_map[pid] = float(raw_score)
    sparse_map: dict[str, float] = {}
    for pid, raw_score in batch_res.sparse_hits:
        if pid not in sparse_map:
            sparse_map[pid] = float(raw_score)

    ordered_ids: list[str] = []
    seen_ids: set[str] = set()
    for pid, _ in (*batch_res.dense_hits, *batch_res.sparse_hits):
        if pid not in seen_ids:
            seen_ids.add(pid)
            ordered_ids.append(pid)

    hits: list[RecallHit] = []
    seen_chunk_keys: set[tuple[str, str]] = set()
    for pid in ordered_ids:
        chunk = hydrated.get(pid)
        if chunk is None:
            continue
        ckey = (chunk.kb_id, chunk.chunk_uid)
        if ckey in seen_chunk_keys:
            continue
        seen_chunk_keys.add(ckey)

        c_scores: dict[str, float] = {}
        raw_dense = dense_map.get(pid)
        raw_sparse = sparse_map.get(pid)
        if raw_dense is not None:
            rounded_dense = round(raw_dense, 6)
            c_scores["raw_dense"] = rounded_dense
            c_scores["dense"] = rounded_dense
        if raw_sparse is not None:
            c_scores["bm25"] = round(raw_sparse, 6)

        channel = "hybrid" if (raw_dense is not None and raw_sparse is not None) else ("dense" if raw_dense is not None else "bm25")
        initial_score = round(raw_dense if raw_dense is not None else (raw_sparse or 0.0), 6)
        hits.append(
            RecallHit(
                chunk=chunk,
                score=initial_score,
                channel=channel,
                rank=len(hits) + 1,
                protected=False,
                is_amendment=False,
                amendment_of_doc_uid=None,
                is_ref_walk=False,
                channel_scores=c_scores,
            ),
        )
    return hits


def _filter_single_kb_retrieval_result(
    result: dict[str, Any],
    *,
    kb_id: str,
    doc_year: int | None,
    std_code: str | None,
    top_k: int,
) -> dict[str, Any]:
    """在单库委托模式下按复合键 ``(kb_id, doc_uid)`` 执行 ``doc_year`` / ``std_code`` 过滤并重编短锚点。"""
    meta = dict(result.get("_meta") or {})
    citation_map = index_citations_by_ref_id(meta.get("citations"), copy_items=True)
    raw_evidences = [dict(ev) for ev in (result.get("evidences") or []) if isinstance(ev, dict)]
    std_needle = std_code.strip().lower() if isinstance(std_code, str) and std_code.strip() else None

    surviving_host_keys: set[tuple[str, str]] = set()
    non_amend_kept: list[tuple[dict[str, Any], dict[str, Any]]] = []
    amend_candidates: list[tuple[dict[str, Any], dict[str, Any]]] = []

    for ev in raw_evidences:
        ref_id = str(ev.get("ref_id") or "")
        cit = dict(citation_map.get(ref_id, {}))
        ev_kb = str(ev.get("kb_id") or cit.get("kb_id") or kb_id)
        ev["kb_id"] = ev_kb
        cit["kb_id"] = ev_kb
        if bool(ev.get("is_amendment", False)):
            amend_candidates.append((ev, cit))
            continue
        if doc_year is not None and cit.get("doc_year") != doc_year:
            continue
        if std_needle is not None and std_needle not in str(cit.get("std_code") or "").strip().lower():
            continue
        non_amend_kept.append((ev, cit))
        doc_uid = str(ev.get("doc_uid") or cit.get("doc_uid") or "")
        if doc_uid:
            surviving_host_keys.add((ev_kb, doc_uid))

    amend_kept = [
        pair
        for pair in amend_candidates
        if not pair[0].get("amendment_of_doc_uid") or (str(pair[0].get("kb_id") or kb_id), str(pair[0].get("amendment_of_doc_uid"))) in surviving_host_keys
    ]
    kept_pairs = [*amend_kept, *non_amend_kept][: max(1, int(top_k))]

    new_evidences: list[dict[str, Any]] = []
    new_citations: list[dict[str, Any]] = []
    new_facets: dict[str, int] = {}
    for idx, (ev, cit) in enumerate(kept_pairs, start=1):
        new_ref = f"c{idx}"
        new_anchor = f"[ref:{new_ref}]"
        raw_content = str(ev.get("content") or "")
        cleaned = re.sub(r"^\[ref:c\d+\]\s*", "", raw_content)
        ev["ref_id"] = new_ref
        ev["anchor"] = new_anchor
        ev["rank"] = idx
        ev["content"] = f"{new_anchor} {cleaned}".strip()
        cit["ref_id"] = new_ref
        cit["anchor"] = new_anchor
        new_evidences.append(ev)
        new_citations.append(cit)
        for facet in ev.get("tag_facets") or []:
            facet_str = str(facet)
            new_facets[facet_str] = new_facets.get(facet_str, 0) + 1

    meta["citations"] = new_citations
    return {
        **result,
        "evidences": new_evidences,
        "facets": new_facets,
        "_meta": meta,
    }


async def _load_multi_kb_plans(
    db: AsyncSession,
    *,
    tenant_id: str,
    target_kb_ids: tuple[str, ...],
    explicit_profile: str | None,
    include_advisory_synonyms: bool,
    caller_synonyms: dict[str, list[str]] | None,
    cfg: BaseConfig,
) -> tuple[list[_KbRetrievalPlan], bool, bool, str]:
    """阶段 1：短只读 PG 批量读取各库绑定、发布与同义词，校验 Profile 存在性与远端精排兼容性。"""
    binding_rows = list(
        (
            await db.execute(
                select(KbBinding).where(
                    KbBinding.tenant_id == tenant_id,
                    KbBinding.kb_id.in_(list(target_kb_ids)),
                ),
            )
        )
        .scalars()
        .all(),
    )
    bindings_by_kb = {str(row.kb_id): row for row in binding_rows}

    kb_release_codes: dict[str, str] = {}
    kb_generations: dict[str, int] = {}
    for kb_id in target_kb_ids:
        binding = bindings_by_kb.get(kb_id)
        kb_generations[kb_id] = int(binding.active_generation) if binding is not None and int(binding.active_generation) >= 1 else 1
        kb_release_codes[kb_id] = str(binding.active_release_code) if binding is not None else DEFAULT_RELEASE_CODE

    distinct_release_codes = sorted(set(kb_release_codes.values()))
    release_rows = list(
        (
            await db.execute(
                select(KbRelease).where(
                    KbRelease.tenant_id == tenant_id,
                    KbRelease.kb_id.in_(list(target_kb_ids)),
                    KbRelease.release_code.in_(distinct_release_codes),
                ),
            )
        )
        .scalars()
        .all(),
    )
    releases_by_key: dict[tuple[str, str], tuple[dict[str, Any] | None, dict[str, Any] | None]] = {
        (str(row.kb_id), str(row.release_code)): (
            dict(row.definition_json) if isinstance(row.definition_json, dict) else None,
            dict(row.index_contract_json) if isinstance(row.index_contract_json, dict) else None,
        )
        for row in release_rows
    }

    # 串行加载各库同义词（严禁并发共享 AsyncSession）
    config_synonyms = getattr(cfg, "KB_STATIC_SYNONYMS", None)
    db_synonyms_by_kb: dict[str, dict[str, list[str]]] = {}
    for kb_id in target_kb_ids:
        db_synonyms_by_kb[kb_id] = await load_kb_synonyms(
            db,
            tenant_id,
            kb_id,
            include_advisory=include_advisory_synonyms,
            inherited_kb_ids=None,
        )

    # 读毕立即结束只读事务，禁止在后续远程 I/O 期间保持 idle in transaction
    if db.in_transaction():
        await db.rollback()

    ensure_builtin_operators_registered()
    plans: list[_KbRetrievalPlan] = []
    for kb_id in target_kb_ids:
        release_code = kb_release_codes[kb_id]
        active_generation = kb_generations[kb_id]
        raw_def, raw_contract = releases_by_key.get((kb_id, release_code), (None, None))
        release_definition: dict[str, Any] = dict(raw_def) if raw_def is not None else dict(DEFAULT_RELEASE_DEFINITION)
        effective_contract: dict[str, Any] = dict(raw_contract) if raw_contract is not None else dict(DEFAULT_RELEASE_DEFINITION["index_contract"])
        vector_target = resolve_vector_target(
            effective_contract,
            tenant_id=tenant_id,
            kb_id=kb_id,
            generation=active_generation,
        )
        embedding_model, embedding_dim, query_instruction = _resolve_kb_embedding_contract(
            vector_target=vector_target,
            index_contract=effective_contract,
            cfg=cfg,
        )

        retrieve_profiles = release_definition.get("retrieve_profiles", {})
        if explicit_profile is not None:
            if isinstance(retrieve_profiles, dict) and explicit_profile in retrieve_profiles:
                resolved_profile = explicit_profile
                profile_definition = retrieve_profiles[explicit_profile]
            elif explicit_profile in RETRIEVE_PIPELINE_TEMPLATES:
                resolved_profile = explicit_profile
                profile_definition = RETRIEVE_PIPELINE_TEMPLATES[explicit_profile]
            elif explicit_profile == "default" and (not isinstance(retrieve_profiles, dict) or not retrieve_profiles):
                resolved_profile = "default"
                profile_definition = DEFAULT_HYBRID_RETRIEVE_PIPELINE
            else:
                raise CustomException(
                    status_code=400,
                    detail=f"知识库 {kb_id} 不存在请求的检索 Profile: {explicit_profile}",
                    custom_code=40020,
                    data={"error_code": "PROFILE_NOT_FOUND", "kb_id": kb_id, "profile": explicit_profile},
                )
        elif isinstance(retrieve_profiles, dict) and "default" in retrieve_profiles:
            resolved_profile = "default"
            profile_definition = retrieve_profiles["default"]
        else:
            resolved_profile = "default"
            profile_definition = DEFAULT_HYBRID_RETRIEVE_PIPELINE

        raw_policies = release_definition.get("policies")
        if isinstance(raw_policies, list):
            active_policies = tuple(str(item) for item in raw_policies if isinstance(item, str))
        else:
            active_policies = (POLICY_CURRENT_VERSION, POLICY_SOURCE_REQUIRED)

        compiled = compile_pipeline(resolve_pipeline_reference(profile_definition, expected_kind="retrieve"))
        has_dense = any(node.op.startswith("recall.dense@") for node in compiled.nodes.values())
        has_sparse = any(node.op.startswith("recall.bm25@") for node in compiled.nodes.values())
        recall_limits = [int(node.params.get("limit", 60)) for node in compiled.nodes.values() if node.op.startswith(("recall.dense@", "recall.bm25@"))]
        recall_limit = max(recall_limits) if recall_limits else 60

        hierarchy_nodes = [node for node in compiled.nodes.values() if node.op == "graph.hierarchy_ref_walk@1.0.0"]
        has_hierarchy = bool(hierarchy_nodes)
        hierarchy_max_hops = int(hierarchy_nodes[0].params.get("max_hops", 1)) if hierarchy_nodes else 1
        hierarchy_max_extra = int(hierarchy_nodes[0].params.get("max_extra", 4)) if hierarchy_nodes else 0
        hierarchy_expand_parent = bool(hierarchy_nodes[0].params.get("expand_parent", True)) if hierarchy_nodes else False

        allow_remote, require_remote, has_ce_node, node_rerank_model, node_rerank_timeout = _resolve_kb_rerank_flags(
            release_definition=release_definition,
            compiled=compiled,
            active_policies=active_policies,
        )

        release_synonyms = release_definition.get("synonyms") if isinstance(release_definition, dict) else None
        merged_synonyms = _merge_synonym_maps(
            config_synonyms if isinstance(config_synonyms, dict) else None,
            release_synonyms if isinstance(release_synonyms, dict) else None,
            db_synonyms_by_kb.get(kb_id),
            caller_synonyms,
        )

        plans.append(
            _KbRetrievalPlan(
                kb_id=kb_id,
                active_generation=active_generation,
                release_code=release_code,
                vector_target=vector_target,
                resolved_profile=resolved_profile,
                compiled_pipeline=compiled,
                active_policies=active_policies,
                allow_remote_rerank=allow_remote,
                require_remote_rerank=require_remote,
                has_dense_recall=has_dense,
                has_sparse_recall=has_sparse,
                recall_limit=recall_limit,
                has_hierarchy_ref_walk=has_hierarchy,
                hierarchy_max_hops=hierarchy_max_hops,
                hierarchy_max_extra=hierarchy_max_extra,
                hierarchy_expand_parent=hierarchy_expand_parent,
                has_cross_encoder_node=has_ce_node,
                embedding_model=embedding_model,
                embedding_dim=embedding_dim,
                query_instruction=query_instruction,
                reranker_model=node_rerank_model,
                rerank_timeout_ms=node_rerank_timeout,
                synonyms=merged_synonyms,
            ),
        )

    required_kbs = [p.kb_id for p in plans if p.require_remote_rerank]
    forbidden_kbs = [p.kb_id for p in plans if not p.allow_remote_rerank]
    if required_kbs and forbidden_kbs:
        raise CustomException(
            status_code=400,
            detail=f"跨库检索计划冲突：知识库 {required_kbs} 强制要求远端精排，但知识库 {forbidden_kbs} 禁止正文外发远端精排",
            custom_code=40024,
            data={
                "error_code": "INCOMPATIBLE_MULTI_KB_RERANK_POLICY",
                "required_kb_ids": required_kbs,
                "forbidden_kb_ids": forbidden_kbs,
            },
        )
    if required_kbs and not any(p.has_cross_encoder_node for p in plans):
        raise CustomException(
            status_code=400,
            detail=f"跨库检索计划冲突：知识库 {required_kbs} 强制要求远端精排，与当前 Profile ({explicit_profile}) 不兼容",
            custom_code=40024,
            data={
                "error_code": "INCOMPATIBLE_MULTI_KB_RERANK_POLICY",
                "required_kb_ids": required_kbs,
            },
        )

    explicit_rerank_models = sorted({p.reranker_model for p in plans if p.reranker_model})
    if len(explicit_rerank_models) > 1 and required_kbs:
        raise CustomException(
            status_code=400,
            detail=f"跨库检索计划冲突：多个强制精排知识库绑定了不兼容的精排模型 {explicit_rerank_models}",
            custom_code=40024,
            data={"error_code": "INCOMPATIBLE_MULTI_KB_RERANK_MODEL", "models": explicit_rerank_models},
        )

    any_require_remote = bool(required_kbs)
    enable_global_remote_rerank = (not forbidden_kbs) and any(p.has_cross_encoder_node for p in plans)
    effective_reranker_model = explicit_rerank_models[0] if explicit_rerank_models else str(getattr(cfg, "MODEL_RERANKER_NAME", "") or "")
    return (plans, enable_global_remote_rerank, any_require_remote, effective_reranker_model)


async def execute_multi_kb_retrieval(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_ids: Sequence[str],
    query: str,
    profile: str | None = None,
    top_k: int = 8,
    max_tokens: int = 3500,
    include_abolished: bool = False,
    allow_historical: bool = False,
    authorized_kb_ids: frozenset[str] | None = None,
    principal_id: str | None = None,
    tag_filters: list[str] | None = None,
    doc_year: int | None = None,
    std_code: str | None = None,
    synonyms: dict[str, list[str]] | None = None,
    include_advisory_synonyms: bool = False,
    caller_timeout_ms: int | float | None = None,
    request_deadline: RequestDeadline | None = None,
    storage_client: RustFSClient | None = None,
    vector_store: HybridVectorStore | None = None,
    model_gateway: ModelGatewayClient | None = None,
    settings: BaseConfig | None = None,
) -> dict[str, Any]:
    """统一跨库检索应用用例：单目标直达原生单库流水线，多目标执行七阶段自治召回 + 单次全局精排 + 单次全局打包。"""
    request_started_at = time.monotonic()
    cleaned_kbs = [str(item).strip() for item in kb_ids if str(item).strip()]
    target_kb_ids = tuple(sorted(set(cleaned_kbs)))

    if include_abolished and not allow_historical:
        raise CustomException(
            status_code=403,
            detail="查询历史废止文档需要历史模式授权",
            custom_code=40302,
        )

    if not target_kb_ids:
        return {
            "query": query,
            "kb_ids": [],
            "profile": profile or "default",
            "evidences": [],
            "facets": {},
            "_meta": {
                "citations": [],
                "ranking_mode": "empty",
                "embedding_groups": 0,
                "rerank_calls": 0,
                "pack_calls": 0,
                "degraded": False,
                "degradation_reasons": [],
            },
        }

    if authorized_kb_ids is not None:
        intersect_authorized_kbs(authorized_kb_ids=authorized_kb_ids, requested_kb_ids=target_kb_ids)

    effective_top_k = max(1, int(top_k))
    effective_max_tokens = max(1, int(max_tokens))
    normalized_tag_filters = [str(tag).strip() for tag in (tag_filters or []) if str(tag).strip()]

    # 单目标直达原生单库流水线
    if len(target_kb_ids) == 1:
        single_kb_id = target_kb_ids[0]
        has_meta_filter = doc_year is not None or (isinstance(std_code, str) and bool(std_code.strip()))
        single_fetch_k = min(max(effective_top_k * 3, 20), 30) if has_meta_filter else effective_top_k
        single_result = await execute_retrieval(
            db,
            tenant_id=tenant_id,
            kb_id=single_kb_id,
            query=query,
            profile=profile,
            top_k=single_fetch_k,
            max_tokens=effective_max_tokens,
            include_abolished=include_abolished,
            allow_historical=allow_historical,
            authorized_kb_ids=authorized_kb_ids,
            principal_id=principal_id,
            tag_filters=normalized_tag_filters,
            synonyms=synonyms,
            include_advisory_synonyms=include_advisory_synonyms,
            caller_timeout_ms=caller_timeout_ms,
            request_deadline=request_deadline,
            storage_client=storage_client,
            vector_store=vector_store,
            model_gateway=model_gateway,
            settings=settings,
        )
        if has_meta_filter:
            single_result = _filter_single_kb_retrieval_result(
                single_result,
                kb_id=single_kb_id,
                doc_year=doc_year,
                std_code=std_code,
                top_k=effective_top_k,
            )
        else:
            for ev in single_result.get("evidences") or []:
                if isinstance(ev, dict) and not ev.get("kb_id"):
                    ev["kb_id"] = single_kb_id
            for cit in (single_result.get("_meta") or {}).get("citations") or []:
                if isinstance(cit, dict) and not cit.get("kb_id"):
                    cit["kb_id"] = single_kb_id
        single_result["kb_ids"] = [single_kb_id]
        return single_result

    cfg = settings or get_config()
    owns_store = False
    store: HybridVectorStore | None = vector_store
    if store is None and (getattr(cfg, "QDRANT_ENABLED", False) or str(getattr(cfg, "QDRANT_URL", "")).strip()):
        store = QdrantHybridVectorStore.from_settings(cfg)
        owns_store = True

    if store is None:
        raise CustomException(
            status_code=503,
            detail="Qdrant 混合检索引擎未启用或不可用，拒绝降级至本地内存检索",
            custom_code=50310,
        )

    owns_model_gateway = False
    active_model_gateway: ModelGatewayClient | None = model_gateway
    if active_model_gateway is None and cfg.MODEL_GATEWAY_BASE_URL:
        active_model_gateway = ModelGatewayClient.from_settings(cfg)
        owns_model_gateway = True

    owns_storage = False
    active_storage: RustFSClient | None = storage_client

    def _get_storage() -> RustFSClient:
        nonlocal active_storage, owns_storage
        if active_storage is None:
            active_storage = RustFSClient.from_settings(cfg)
            owns_storage = True
        return active_storage

    try:
        today = shanghai_now().date()
        # 阶段 1：短 PG 批量快照读 + 兼容性检查 + 立即释放只读事务
        plans, enable_global_remote_rerank, any_require_remote, effective_reranker_model = await _load_multi_kb_plans(
            db,
            tenant_id=tenant_id,
            target_kb_ids=target_kb_ids,
            explicit_profile=profile,
            include_advisory_synonyms=include_advisory_synonyms,
            caller_synonyms=synonyms,
            cfg=cfg,
        )

        service_budget_ms = max(1, int(getattr(cfg, "RETRIEVE_REQUEST_BUDGET_MS", 3000)))
        reserve_delivery_ms = max(0, int(getattr(cfg, "RETRIEVE_DELIVERY_RESERVE_MS", 120)))
        profile_budgets = [float(p.compiled_pipeline.timeout_ms) for p in plans if p.compiled_pipeline.timeout_ms is not None]
        profile_budget_ms = min(profile_budgets) if profile_budgets else None
        if request_deadline is not None:
            active_deadline = request_deadline.tighten(
                service_budget_ms=float(service_budget_ms),
                profile_budget_ms=profile_budget_ms,
                caller_timeout_ms=float(caller_timeout_ms) if caller_timeout_ms is not None else None,
            )
        else:
            active_deadline = RequestDeadline.from_budgets(
                service_budget_ms=float(service_budget_ms),
                profile_budget_ms=profile_budget_ms,
                caller_timeout_ms=float(caller_timeout_ms) if caller_timeout_ms is not None else None,
                started_at=request_started_at,
            )

        degradation_reasons: list[str] = []

        def _add_degradation(reason: str) -> None:
            cleaned_r = reason.strip()
            if cleaned_r and cleaned_r not in degradation_reasons:
                degradation_reasons.append(cleaned_r)

        # 阶段 2：按 (gateway_base_url, embedding_model, embedding_dim, query_instruction, normalized_query) 去重执行 G <= |T| 次查询编码
        normalized_query = query.strip()
        gateway_base = active_model_gateway.base_url.strip() if active_model_gateway is not None else ""
        embed_keys_by_kb: dict[str, tuple[str, str, int, str, str]] = {}
        unique_embed_keys: list[tuple[str, str, int, str, str]] = []
        seen_embed_keys: set[tuple[str, str, int, str, str]] = set()

        for plan in plans:
            if not plan.has_dense_recall:
                continue
            ekey = (gateway_base, plan.embedding_model, plan.embedding_dim, plan.query_instruction, normalized_query)
            embed_keys_by_kb[plan.kb_id] = ekey
            if ekey not in seen_embed_keys:
                seen_embed_keys.add(ekey)
                unique_embed_keys.append(ekey)

        async def _encode_group(ekey: tuple[str, str, int, str, str]) -> tuple[tuple[str, str, int, str, str], list[float] | None, str | None]:
            _gw, emb_model, emb_dim, q_inst, norm_q = ekey
            vec, err = await _resolve_online_query_dense_vector(
                query=norm_q,
                model_gateway=active_model_gateway,
                embedding_model=emb_model,
                query_instruction=q_inst,
                expected_dim=emb_dim,
                request_deadline=active_deadline,
                reserve_delivery_ms=float(reserve_delivery_ms),
            )
            return (ekey, vec, err)

        embed_results_list = await asyncio.gather(*(_encode_group(ekey) for ekey in unique_embed_keys)) if unique_embed_keys else []
        embed_vectors_by_key: dict[tuple[str, str, int, str, str], list[float] | None] = {}
        embed_errors_by_key: dict[tuple[str, str, int, str, str], str | None] = {}
        for ekey, vec, err in embed_results_list:
            embed_vectors_by_key[ekey] = vec
            embed_errors_by_key[ekey] = err

        for plan in plans:
            if not plan.has_dense_recall:
                continue
            ekey = embed_keys_by_kb[plan.kb_id]
            vec = embed_vectors_by_key.get(ekey)
            err = embed_errors_by_key.get(ekey)
            if vec is None and not plan.vector_target.allow_lexical_fallback:
                raise CustomException(
                    status_code=503,
                    detail=f"知识库 {plan.kb_id} 方案要求语义召回且禁止词法降级，查询向量不可用",
                    custom_code=50310,
                    data={
                        "error_code": "SEMANTIC_REQUIRED_EMBEDDING_UNAVAILABLE",
                        "fail_closed": True,
                        "kb_id": plan.kb_id,
                        "reason": err or "embedding_unavailable",
                    },
                )
            if err is not None:
                _add_degradation(f"{plan.kb_id}:{err}")

        # 阶段 3：有界并发库内自治 Qdrant 召回（零 PG 会话访问，保留原始稠密分与通道信号）
        max_concurrency = max(1, int(getattr(cfg, "RETRIEVE_MULTI_KB_MAX_CONCURRENCY", 4)))
        recall_semaphore = asyncio.Semaphore(max_concurrency)
        kb_query_plans: dict[str, QueryPlan] = {plan.kb_id: analyze_query(raw_query=query, synonyms=plan.synonyms) for plan in plans}

        async def _recall_single_kb(
            plan: _KbRetrievalPlan,
            exclude_builds: Sequence[str] = (),
        ) -> tuple[str, HybridSearchBatchResult]:
            async with recall_semaphore:
                q_plan = kb_query_plans[plan.kb_id]
                dense_vec = embed_vectors_by_key.get(embed_keys_by_kb[plan.kb_id]) if plan.has_dense_recall else None
                kb_limit = min(max(plan.recall_limit, effective_top_k * 2), 500)
                try:
                    batch_res = await run_hybrid_vector_batch_search(
                        store,
                        target=plan.vector_target,
                        query_plan=q_plan,
                        dense_vector=dense_vec if plan.has_dense_recall else None,
                        include_sparse=plan.has_sparse_recall,
                        limit=kb_limit,
                        tag_filters=normalized_tag_filters,
                        exclude_build_uids=exclude_builds,
                    )
                except CustomException:
                    raise
                except Exception as exc:
                    raise CustomException(
                        status_code=503,
                        detail=f"Qdrant 混合检索引擎不可用: {type(exc).__name__}",
                        custom_code=50310,
                        data={"fail_closed": True, "error_code": "VECTOR_STORE_UNAVAILABLE", "kb_id": plan.kb_id},
                    ) from exc
                return (plan.kb_id, batch_res)

        recall_pairs = await asyncio.gather(*(_recall_single_kb(plan) for plan in plans))
        recall_by_kb: dict[str, HybridSearchBatchResult] = dict(recall_pairs)

        # 阶段 4：严格串行 PG 批量水合、可见性门控、精排前过期构建重试与复合键库内政策扩展
        hits_by_kb: dict[str, list[RecallHit]] = {}
        kb_visibility_maps: dict[str, dict[str, DocVisibilitySnapshot]] = {}
        rejected_builds_by_kb: dict[str, set[str]] = {}
        has_meta_filter = doc_year is not None or (isinstance(std_code, str) and bool(std_code.strip()))

        async def _hydrate_and_gate_kb_serial(
            plan: _KbRetrievalPlan,
            batch_res: HybridSearchBatchResult,
        ) -> tuple[list[RecallHit], dict[str, DocVisibilitySnapshot], set[str]]:
            point_ids: list[str] = []
            seen_pids: set[str] = set()
            for pid, _ in (*batch_res.dense_hits, *batch_res.sparse_hits):
                if pid not in seen_pids:
                    seen_pids.add(pid)
                    point_ids.append(pid)
            if not point_ids:
                return ([], {}, set())
            hydrated = await _hydrate_evidences_from_pg(db, tenant_id=tenant_id, kb_id=plan.kb_id, point_ids=point_ids)
            raw_hits = _assemble_kb_raw_hits(batch_res, hydrated)
            verified_hits, verified_snaps = await _apply_pg_visibility_gate(
                db,
                tenant_id=tenant_id,
                kb_id=plan.kb_id,
                hits=raw_hits,
                include_abolished=include_abolished,
                tag_filters=normalized_tag_filters,
                today=today,
            )
            kept_chunk_keys = {(h.chunk.kb_id, h.chunk.chunk_uid) for h in verified_hits}
            rejected = {h.chunk.build_uid for h in raw_hits if (h.chunk.kb_id, h.chunk.chunk_uid) not in kept_chunk_keys and h.chunk.build_uid}
            if has_meta_filter:
                verified_hits = [h for h in verified_hits if _chunk_matches_meta_filters(h.chunk, doc_year=doc_year, std_code=std_code)]
            return (verified_hits, verified_snaps, rejected)

        for plan in plans:
            v_hits, v_snaps, rejected = await _hydrate_and_gate_kb_serial(plan, recall_by_kb[plan.kb_id])
            hits_by_kb[plan.kb_id] = v_hits
            kb_visibility_maps[plan.kb_id] = dict(v_snaps)
            if rejected:
                rejected_builds_by_kb[plan.kb_id] = rejected

        # 精排前单次小集合 must_not 过期构建重试（释放事务 -> 并发 Qdrant -> 串行 PG）
        visibility_gate_retried = False
        excluded_stale_builds_count = 0
        retry_plans = [plan for plan in plans if rejected_builds_by_kb.get(plan.kb_id) and len(hits_by_kb.get(plan.kb_id, [])) < effective_top_k]
        if retry_plans:
            if db.in_transaction():
                await db.rollback()
            retry_exclusions = {p.kb_id: sorted(rejected_builds_by_kb[p.kb_id])[:_MAX_RETRY_EXCLUDE_BUILDS] for p in retry_plans}
            excluded_stale_builds_count = sum(len(uids) for uids in retry_exclusions.values())
            retry_pairs = await asyncio.gather(*(_recall_single_kb(p, exclude_builds=retry_exclusions[p.kb_id]) for p in retry_plans))
            visibility_gate_retried = True
            retry_by_kb = dict(retry_pairs)
            for plan in retry_plans:
                r_hits, r_snaps, _ = await _hydrate_and_gate_kb_serial(plan, retry_by_kb[plan.kb_id])
                if len(r_hits) >= len(hits_by_kb.get(plan.kb_id, [])):
                    hits_by_kb[plan.kb_id] = r_hits
                kb_visibility_maps[plan.kb_id].update(r_snaps)

        # 各库自治 hierarchy_ref_walk 与 amends_co_recall（严格串行使用 PG，复合键隔离）
        expanded_pool: list[RecallHit] = []
        seen_global_chunks: set[tuple[str, str]] = set()
        for plan in plans:
            kb_hits = list(hits_by_kb.get(plan.kb_id, []))
            if not kb_hits:
                continue
            kb_vis_map = kb_visibility_maps[plan.kb_id]
            kb_chunk_keys = {(h.chunk.kb_id, h.chunk.chunk_uid) for h in kb_hits}

            if plan.has_hierarchy_ref_walk and plan.hierarchy_max_extra > 0:
                extra_hits = await _collect_hierarchy_and_ref_walk(
                    db,
                    storage=_get_storage(),
                    tenant_id=tenant_id,
                    kb_id=plan.kb_id,
                    hits=kb_hits,
                    visibility_map=kb_vis_map,
                    max_hops=plan.hierarchy_max_hops,
                    max_extra=plan.hierarchy_max_extra,
                    expand_parent=plan.hierarchy_expand_parent,
                    today=today,
                )
                for extra in extra_hits:
                    ekey_chunk = (extra.chunk.kb_id, extra.chunk.chunk_uid)
                    if ekey_chunk not in kb_chunk_keys:
                        kb_chunk_keys.add(ekey_chunk)
                        kb_hits.append(extra)

            pinned_hits: list[RecallHit] = []
            if POLICY_AMENDS_CO_RECALL in plan.active_policies:
                raw_pinned = await _collect_amends_pins(
                    db,
                    storage=_get_storage(),
                    tenant_id=tenant_id,
                    kb_id=plan.kb_id,
                    verified_hits=kb_hits,
                    visibility_map=kb_vis_map,
                    today=today,
                )
                pinned_keys: set[tuple[str, str]] = set()
                for pin in raw_pinned:
                    pkey = (pin.chunk.kb_id, pin.chunk.chunk_uid)
                    if pkey not in pinned_keys:
                        pinned_keys.add(pkey)
                        pinned_hits.append(pin)
                if pinned_keys:
                    kb_hits = [h for h in kb_hits if (h.chunk.kb_id, h.chunk.chunk_uid) not in pinned_keys]

            for candidate in (*pinned_hits, *kb_hits):
                gkey = (candidate.chunk.kb_id, candidate.chunk.chunk_uid)
                if gkey not in seen_global_chunks:
                    seen_global_chunks.add(gkey)
                    expanded_pool.append(candidate)

        # 结束阶段 4 只读事务并清空身份缓存，确保阶段 7 复核读取最新 PG 快照
        if db.in_transaction():
            await db.rollback()
        db.expire_all()

        # 阶段 5：全局可比基础预排序 S_base（零单库 DBSF 跨库比较）与单一全局送审选窗 W
        non_amend_raw = [h for h in expanded_pool if not h.is_amendment]
        amend_raw = [h for h in expanded_pool if h.is_amendment]
        lexical_scores = compute_global_lexical_interaction_scores(query, non_amend_raw)

        all_share_dense_space = (
            len(unique_embed_keys) == 1 and all(p.has_dense_recall for p in plans) and embed_vectors_by_key.get(unique_embed_keys[0]) is not None
        )
        raw_dense_values = [
            float(h.channel_scores["raw_dense"])
            for h in non_amend_raw
            if "raw_dense" in h.channel_scores and math.isfinite(float(h.channel_scores["raw_dense"]))
        ]

        scored_non_amend: list[RecallHit] = []
        if all_share_dense_space and raw_dense_values:
            g_ceil = max(1.0, max(raw_dense_values))
            base_ranking_mode = "global_hybrid_base"
            for hit, lex_score in zip(non_amend_raw, lexical_scores, strict=True):
                raw_d = hit.channel_scores.get("raw_dense")
                d_global = min(1.0, max(0.0, float(raw_d)) / g_ceil) if (raw_d is not None and math.isfinite(float(raw_d))) else 0.0
                s_base = round(0.60 * d_global + 0.40 * lex_score, 6)
                scored_non_amend.append(
                    RecallHit(
                        chunk=hit.chunk,
                        score=s_base,
                        channel="global_hybrid_base",
                        rank=0,
                        protected=hit.protected,
                        is_amendment=False,
                        amendment_of_doc_uid=None,
                        is_ref_walk=hit.is_ref_walk,
                        channel_scores={**hit.channel_scores, "global_dense": round(d_global, 6), "global_lexical": lex_score},
                    ),
                )
        else:
            base_ranking_mode = "global_lexical_base"
            for hit, lex_score in zip(non_amend_raw, lexical_scores, strict=True):
                scored_non_amend.append(
                    RecallHit(
                        chunk=hit.chunk,
                        score=lex_score,
                        channel="global_lexical_base",
                        rank=0,
                        protected=hit.protected,
                        is_amendment=False,
                        amendment_of_doc_uid=None,
                        is_ref_walk=hit.is_ref_walk,
                        channel_scores={**hit.channel_scores, "global_lexical": lex_score},
                    ),
                )

        max_non_amend = max((h.score for h in scored_non_amend), default=0.5)
        scored_amend = [
            RecallHit(
                chunk=hit.chunk,
                score=round(max_non_amend + 0.05, 6),
                channel="amends_pin",
                rank=0,
                protected=True,
                is_amendment=True,
                amendment_of_doc_uid=hit.amendment_of_doc_uid,
                is_ref_walk=False,
                channel_scores={**hit.channel_scores, "amends_pin": round(max_non_amend + 0.05, 6)},
            )
            for hit in amend_raw
        ]

        base_ranked_hits = [*scored_amend, *scored_non_amend]
        base_ranked_hits.sort(
            key=lambda item: (
                not item.is_amendment,
                not item.protected,
                -item.score,
                item.chunk.kb_id,
                item.chunk.doc_uid,
                item.chunk.chunk_uid,
            ),
        )
        base_ranked_hits = [
            RecallHit(
                chunk=hit.chunk,
                score=hit.score,
                channel=hit.channel,
                rank=idx,
                protected=hit.protected,
                is_amendment=hit.is_amendment,
                amendment_of_doc_uid=hit.amendment_of_doc_uid,
                is_ref_walk=hit.is_ref_walk,
                channel_scores=dict(hit.channel_scores),
            )
            for idx, hit in enumerate(base_ranked_hits, start=1)
        ]

        # 阶段 6：0 或 1 次全局 Cross-Encoder 精排（RequestDeadline + 方案 B 事前准入；失败全池原子回退 S_base）
        rerank_window_size = max(1, min(64, int(getattr(cfg, "MODEL_RERANK_WINDOW_SIZE", 24))))
        rerank_max_pair_tokens = max(69, int(getattr(cfg, "MODEL_RERANK_MAX_PAIR_TOKENS", 512)))
        rerank_max_query_tokens = max(1, int(getattr(cfg, "MODEL_RERANK_MAX_QUERY_TOKENS", 128)))
        cfg_rerank_timeout_ms = max(1, int(getattr(cfg, "MODEL_RERANK_TIMEOUT_MS", 1500)))
        gw_rerank_timeout_ms = getattr(active_model_gateway, "rerank_timeout_ms", None)
        timeout_caps_ms = [float(cfg_rerank_timeout_ms)]
        if isinstance(gw_rerank_timeout_ms, int) and not isinstance(gw_rerank_timeout_ms, bool) and gw_rerank_timeout_ms > 0:
            timeout_caps_ms.append(float(gw_rerank_timeout_ms))
        timeout_caps_ms.extend(float(p.rerank_timeout_ms) for p in plans if p.rerank_timeout_ms is not None)
        effective_rerank_timeout_ms = min(timeout_caps_ms)

        rerank_diagnostics: dict[str, Any] = {}
        rerank_calls = 0
        ranking_mode = base_ranking_mode if base_ranked_hits else "empty"
        final_ranked_hits: list[RecallHit] = list(base_ranked_hits)
        remote_gateway_ready = active_model_gateway is not None and bool(active_model_gateway.base_url.strip())

        if enable_global_remote_rerank and base_ranked_hits:
            if not remote_gateway_ready:
                if any_require_remote:
                    raise CustomException(
                        status_code=503,
                        detail="跨库策略强制要求远端精排，但模型网关未配置或不可用",
                        custom_code=50312,
                        data={"error_code": "REQUIRED_REMOTE_RERANK_UNAVAILABLE"},
                    )
            else:
                effective_window = min(len(base_ranked_hits), rerank_window_size, 64)
                window_entries, tail_entries = select_global_rerank_window(base_ranked_hits, effective_window)
                window_hits = [hit for _orig_idx, hit in window_entries]
                global_query_plan = QueryPlan(raw_query=normalized_query, expanded_terms=[])
                try:
                    rerank_calls = 1
                    reranked_window = await rerank_cross_encoder(
                        global_query_plan,
                        window_hits,
                        limit=len(window_hits),
                        model_gateway=active_model_gateway,
                        reranker_model=effective_reranker_model,
                        request_deadline=active_deadline,
                        window_size=len(window_hits),
                        max_pair_tokens=rerank_max_pair_tokens,
                        max_query_tokens=rerank_max_query_tokens,
                        reserve_delivery_ms=float(reserve_delivery_ms),
                        operator_timeout_ms=effective_rerank_timeout_ms,
                        diagnostics_sink=rerank_diagnostics,
                    )
                    min_remote_score = min((h.score for h in reranked_window), default=0.0)
                    tail_repacked: list[RecallHit] = []
                    for tail_offset, (_orig_idx, tail_hit) in enumerate(tail_entries, start=1):
                        tail_repacked.append(
                            RecallHit(
                                chunk=tail_hit.chunk,
                                score=round(min_remote_score - 1e-4 * tail_offset, 6),
                                channel=tail_hit.channel,
                                rank=0,
                                protected=tail_hit.protected,
                                is_amendment=tail_hit.is_amendment,
                                amendment_of_doc_uid=tail_hit.amendment_of_doc_uid,
                                is_ref_walk=tail_hit.is_ref_walk,
                                channel_scores=dict(tail_hit.channel_scores),
                            ),
                        )
                    merged_entries: list[tuple[bool, RecallHit]] = [
                        *((False, h) for h in reranked_window),
                        *((True, h) for h in tail_repacked),
                    ]
                    merged_entries.sort(
                        key=lambda pair: (
                            not pair[1].is_amendment,
                            not pair[1].protected,
                            pair[0],
                            -pair[1].score,
                            pair[1].chunk.kb_id,
                            pair[1].chunk.doc_uid,
                            pair[1].chunk.chunk_uid,
                        ),
                    )
                    final_ranked_hits = [
                        RecallHit(
                            chunk=hit.chunk,
                            score=hit.score,
                            channel=hit.channel,
                            rank=idx,
                            protected=hit.protected,
                            is_amendment=hit.is_amendment,
                            amendment_of_doc_uid=hit.amendment_of_doc_uid,
                            is_ref_walk=hit.is_ref_walk,
                            channel_scores=dict(hit.channel_scores),
                        )
                        for idx, (_is_tail, hit) in enumerate(merged_entries, start=1)
                    ]
                    ranking_mode = "global_cross_encoder"
                except (ModelGatewayError, RuntimeError, TimeoutError) as exc:
                    if any_require_remote:
                        raise CustomException(
                            status_code=503,
                            detail=f"跨库策略强制要求远端精排，但全局精排失败: {exc}",
                            custom_code=50312,
                            data={"error_code": "REQUIRED_REMOTE_RERANK_FAILED", "reason": str(rerank_diagnostics.get("skip_reason") or type(exc).__name__)},
                        ) from exc
                    skip_reason = str(rerank_diagnostics.get("skip_reason") or getattr(exc, "reason", "") or type(exc).__name__)
                    _add_degradation(f"global_rerank:fallback:{skip_reason}")
                    # 若事前准入零 HTTP 拒入（actual_ms == 0.0 且 skip_reason 属于事前拒入），将远端调用计数记为 0
                    if (
                        skip_reason in {"capacity_rejected", "deadline_exhausted", "circuit_open", "qos_rejected"}
                        and float(
                            rerank_diagnostics.get("actual_ms", 0.0) or 0.0,
                        )
                        == 0.0
                    ):
                        rerank_calls = 0
                    final_ranked_hits = list(base_ranked_hits)
                    ranking_mode = base_ranking_mode

        # 阶段 7：最终授权与版本/构建复核（串行 PG）+ 单次全局 evidence.pack
        if db.in_transaction():
            await db.rollback()
        db.expire_all()

        await _verify_live_principal_authorization(
            db,
            tenant_id=tenant_id,
            principal_id=principal_id,
            target_kb_ids=target_kb_ids,
        )

        doc_uids_by_kb: dict[str, set[str]] = {}
        for hit in final_ranked_hits:
            doc_uids_by_kb.setdefault(hit.chunk.kb_id, set()).add(hit.chunk.doc_uid)

        final_composite_visibility_map: dict[tuple[str, str, str], DocVisibilitySnapshot] = {}
        for kb_id in sorted(doc_uids_by_kb):
            fresh_visible = await query_visible_documents_batch(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                include_abolished=include_abolished,
                allow_historical=allow_historical,
                doc_uids=doc_uids_by_kb[kb_id],
                today=today,
            )
            for uid, vis in fresh_visible.items():
                final_composite_visibility_map[(tenant_id, kb_id, uid)] = DocVisibilitySnapshot(
                    doc_uid=vis.doc_uid,
                    active_version=int(vis.active_version),
                    active_build_uid=vis.active_build_uid,
                    lifecycle_status=vis.lifecycle_status,
                    std_series_key=vis.doc.std_series_key,
                    std_year=vis.doc.std_year,
                    effective_date=vis.doc.effective_date.isoformat() if vis.doc.effective_date is not None else None,
                    superseded_by=vis.doc.superseded_by_doc_uid,
                )
        if db.in_transaction():
            await db.rollback()

        surviving_non_amend: list[RecallHit] = []
        surviving_host_keys: set[tuple[str, str]] = set()
        amend_to_verify: list[RecallHit] = []
        for hit in final_ranked_hits:
            snap = final_composite_visibility_map.get((tenant_id, hit.chunk.kb_id, hit.chunk.doc_uid))
            if snap is None or snap.active_version != hit.chunk.doc_version or snap.active_build_uid != hit.chunk.build_uid:
                continue
            if hit.is_amendment:
                amend_to_verify.append(hit)
            else:
                surviving_non_amend.append(hit)
                surviving_host_keys.add((hit.chunk.kb_id, hit.chunk.doc_uid))

        surviving_amend = [hit for hit in amend_to_verify if not hit.amendment_of_doc_uid or (hit.chunk.kb_id, hit.amendment_of_doc_uid) in surviving_host_keys]
        reverified_hits = [*surviving_amend, *surviving_non_amend]

        enforce_current_version = any(POLICY_CURRENT_VERSION in p.active_policies for p in plans)
        enforce_source_required = any(POLICY_SOURCE_REQUIRED in p.active_policies for p in plans)
        evidence_set = validate_and_pack_evidence(
            reverified_hits,
            top_k=effective_top_k,
            max_tokens=effective_max_tokens,
            composite_visibility_map=final_composite_visibility_map,
            enforce_current_version=enforce_current_version,
            enforce_source_required=enforce_source_required,
            include_abolished=include_abolished,
            allow_historical=allow_historical,
        )

        normalized_citations: list[dict[str, Any]] = []
        for item in evidence_set.citations:
            cit = dict(item)
            if "active_build_uid" not in cit and cit.get("build_uid"):
                cit["active_build_uid"] = cit["build_uid"]
            if "page_end" not in cit and cit.get("page_start") is not None:
                cit["page_end"] = cit["page_start"]
            normalized_citations.append(cit)
        citation_by_ref = {str(cit.get("ref_id")): cit for cit in normalized_citations if cit.get("ref_id")}

        packed_evidences: list[dict[str, Any]] = []
        for ev in evidence_set.evidences:
            ev_copy = dict(ev)
            cit = citation_by_ref.get(str(ev_copy.get("ref_id") or ""), {})
            if "doc_version" not in ev_copy and cit.get("doc_version") is not None:
                ev_copy["doc_version"] = cit["doc_version"]
            if "active_build_uid" not in ev_copy and cit.get("build_uid"):
                ev_copy["active_build_uid"] = cit["build_uid"]
            if "page_end" not in ev_copy and ev_copy.get("page_start") is not None:
                ev_copy["page_end"] = ev_copy["page_start"]
            packed_evidences.append(ev_copy)

        meta_payload: dict[str, Any] = {
            "citations": normalized_citations,
            "retrieval_backend": "qdrant",
            "ranking_mode": ranking_mode,
            "embedding_groups": len(unique_embed_keys),
            "rerank_calls": rerank_calls,
            "pack_calls": 1,
            "remote_rerank_skipped_by_policy": not enable_global_remote_rerank and any(not p.allow_remote_rerank for p in plans),
            "degraded": bool(degradation_reasons) or bool(evidence_set.degraded),
            "degradation_reasons": degradation_reasons,
            "request_budget_ms": round(active_deadline.budget_ms, 3),
            "validation": dict(evidence_set.validation_summary),
            "visibility_gate_retried": visibility_gate_retried,
            "excluded_stale_builds": excluded_stale_builds_count,
        }
        if rerank_diagnostics:
            meta_payload["rerank"] = dict(rerank_diagnostics)

        return {
            "query": query,
            "kb_ids": list(target_kb_ids),
            "profile": profile or "default",
            "evidences": packed_evidences,
            "facets": dict(evidence_set.facets),
            "_meta": meta_payload,
        }
    except (SQLAlchemyError, OSError) as exc:
        raise_pg_unavailable(exc, stage="execute_multi_kb_retrieval")
    finally:
        if owns_store and store is not None:
            await store.close()
        if owns_model_gateway and active_model_gateway is not None:
            await active_model_gateway.close()
        if owns_storage and active_storage is not None:
            await active_storage.close()
