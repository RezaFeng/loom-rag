# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 23:02:00
# @Author  : yangyuexiong
# @File    : search.py
"""证据域纯只读在线混合检索、三重可见性门控、策略驱动 AMENDS 置顶与双层引用打包服务。"""

import asyncio
import time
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
from app.integrations.model_gateway import ModelGatewayClient
from app.integrations.opensearch import OpenSearchGateway
from app.integrations.storage import RustFSClient
from app.models.base import shanghai_now
from app.models.document import KbActivePointer, KbDocChunk, KbDocument
from app.models.lineage import KbDocReference
from app.models.release import KbBinding, KbRelease
from app.ontology.applicability import ClauseApplicabilityRule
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
    POLICY_SOURCE_REQUIRED,
)
from app.retrieval.citations import index_citations_by_ref_id, validate_and_pack_evidence
from app.retrieval.index_backend import (
    HybridChunkIndexStore,
    build_dense_vector_sidecar_key,
    chunk_index_store,
    chunk_record_from_orm,
    unpack_dense_vectors_payload,
)
from app.services.evidence.visibility import (
    intersect_authorized_kbs,
    query_visible_documents_batch,
    raise_pg_unavailable,
)
from app.services.vocabulary.concepts import (
    load_applicability_rules_for_hits,
    load_concept_nodes_and_seeds,
    recall_chunks_by_concepts,
)
from app.services.vocabulary.lexicon import load_kb_synonyms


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
    """校验切块标签分面是否满足全部显式标签过滤条件（与 OpenSearch 与本地索引 AND 语义一致）。"""
    if not tag_filters:
        return True
    for expected in tag_filters:
        cleaned = expected.strip()
        if not cleaned:
            continue
        if ":" in cleaned:
            matched = any(facet == cleaned for facet in chunk_facets)
        else:
            matched = any(facet == cleaned or facet.endswith(f":{cleaned}") for facet in chunk_facets)
        if not matched:
            return False
    return True


_IN_CLAUSE_BATCH_SIZE = 5000
_MAX_OPENSEARCH_BUILD_FILTER = 2000
_MAX_FALLBACK_DOC_CHUNKS = 2000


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


async def _load_bounded_allowed_build_uids(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    active_generation: int,
    include_abolished: bool,
    today: date,
    max_builds: int = _MAX_OPENSEARCH_BUILD_FILTER,
) -> tuple[str, ...] | None:
    """在 OpenSearch 在线路径下有界拉取生效 build_uid 白名单；超大规模知识库返回 None 交由代际过滤与 PG 门控兜底。"""
    allowed_statuses = [DocumentLifecycleStatus.ACTIVE.value]
    if include_abolished:
        allowed_statuses.extend(
            [
                DocumentLifecycleStatus.ABOLISHED.value,
                DocumentLifecycleStatus.SUPERSEDED_CASCADE.value,
            ],
        )

    doc_stmt = (
        select(
            KbDocument.doc_uid,
            KbDocument.active_version,
            KbDocument.active_build_uid,
        )
        .where(
            KbDocument.tenant_id == tenant_id,
            KbDocument.kb_id == kb_id,
            KbDocument.lifecycle_status.in_(allowed_statuses),
        )
        .limit(max_builds + 1)
    )
    if not include_abolished:
        doc_stmt = doc_stmt.where(
            or_(KbDocument.effective_date.is_(None), KbDocument.effective_date <= today),
        )

    doc_rows = (await db.execute(doc_stmt)).all()
    if len(doc_rows) > max_builds:
        return None
    if not doc_rows:
        return ()

    doc_uid_set = {str(row.doc_uid) for row in doc_rows}
    ptr_rows = (
        await db.execute(
            select(
                KbActivePointer.doc_uid,
                KbActivePointer.generation,
                KbActivePointer.active_build_uid,
                KbActivePointer.active_doc_version,
            ).where(
                KbActivePointer.tenant_id == tenant_id,
                KbActivePointer.kb_id == kb_id,
                KbActivePointer.doc_uid.in_(sorted(doc_uid_set)),
            ),
        )
    ).all()
    docs_with_any_ptr: set[str] = set()
    ptr_for_gen: dict[str, str] = {}
    for ptr in ptr_rows:
        p_uid = str(ptr.doc_uid)
        docs_with_any_ptr.add(p_uid)
        if int(ptr.generation) == active_generation and ptr.active_build_uid and int(ptr.active_doc_version or 0) > 0:
            ptr_for_gen[p_uid] = str(ptr.active_build_uid)

    allowed: set[str] = set()
    for row in doc_rows:
        d_uid = str(row.doc_uid)
        if d_uid in ptr_for_gen:
            allowed.add(ptr_for_gen[d_uid])
        elif d_uid not in docs_with_any_ptr and active_generation == 1 and row.active_build_uid and int(row.active_version or 0) > 0:
            allowed.add(str(row.active_build_uid))
    return tuple(sorted(allowed))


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


async def _query_visible_documents(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    include_abolished: bool,
    today: date,
    authorized_kb_ids: frozenset[str] | None = None,
    allow_historical: bool = False,
) -> list[KbDocument]:
    """经 evidence.visibility 共享三重门控查询目标知识库中所有当前生效且可见的文档。"""
    visible_map = await query_visible_documents_batch(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        authorized_kb_ids=authorized_kb_ids,
        include_abolished=include_abolished,
        allow_historical=allow_historical or include_abolished,
        today=today,
    )
    return [visible_map[uid].doc for uid in sorted(visible_map.keys())]


async def _load_build_dense_vectors(
    storage: RustFSClient | None,
    *,
    build_uid: str,
    embedding_model: str,
) -> dict[str, tuple[float, ...]] | None:
    """从对象存储旁路加载指定构建的 float32 稠密向量映射；缺失时返回 ``None``。"""
    clean_model = embedding_model.strip()
    if storage is None or not build_uid or not clean_model:
        return None
    sidecar_key = build_dense_vector_sidecar_key(build_uid, clean_model)
    try:
        raw = await storage.get_object(storage.bucket_docpack, sidecar_key)
    except Exception:  # noqa: BLE001
        return None
    _, mapping = unpack_dense_vectors_payload(raw)
    return mapping or None


async def _ensure_active_builds_hydrated(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    include_abolished: bool,
    index_store: HybridChunkIndexStore,
    visible_docs: list[KbDocument] | None = None,
    today: date | None = None,
    storage: RustFSClient | None = None,
    embedding_model: str = "",
) -> int:
    """检查当前知识库全部可见生效文档，对内存索引缺失的构建自动从 kb_doc_chunks 回填并加载稠密向量旁路。"""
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

    pointer_map = await _load_active_build_pointer_map(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uids={doc.doc_uid for doc in docs},
    )
    missing_pairs: list[tuple[str, str]] = []
    missing_dense_pairs: list[tuple[str, str]] = []
    clean_embed_model = embedding_model.strip()
    for doc in docs:
        build_uid = pointer_map.get(doc.doc_uid) or doc.active_build_uid
        if build_uid is None:
            continue
        if not index_store.has_build(tenant_id, kb_id, doc.doc_uid, build_uid):
            missing_pairs.append((doc.doc_uid, build_uid))
        elif storage is not None and clean_embed_model and not index_store.has_dense_vectors(tenant_id, kb_id, doc.doc_uid, build_uid):
            missing_dense_pairs.append((doc.doc_uid, build_uid))

    for doc_uid, build_uid in missing_dense_pairs:
        dense_map = await _load_build_dense_vectors(storage, build_uid=build_uid, embedding_model=clean_embed_model)
        if dense_map:
            index_store.attach_dense_vectors(tenant_id, kb_id, doc_uid, build_uid, dense_map)

    if not missing_pairs:
        return 0

    missing_build_uids = [build_uid for _, build_uid in missing_pairs]
    chunk_rows: list[KbDocChunk] = []
    for start in range(0, len(missing_build_uids), _IN_CLAUSE_BATCH_SIZE):
        batch_builds = missing_build_uids[start : start + _IN_CLAUSE_BATCH_SIZE]
        batch_rows = (
            (
                await db.execute(
                    select(KbDocChunk)
                    .where(
                        KbDocChunk.tenant_id == tenant_id,
                        KbDocChunk.kb_id == kb_id,
                        KbDocChunk.build_uid.in_(batch_builds),
                    )
                    .order_by(KbDocChunk.doc_uid.asc(), KbDocChunk.chunk_index.asc()),
                )
            )
            .scalars()
            .all()
        )
        chunk_rows.extend(batch_rows)

    grouped: dict[tuple[str, str], list[KbDocChunk]] = {}
    for row in chunk_rows:
        grouped.setdefault((row.doc_uid, row.build_uid), []).append(row)

    hydrated_count = 0
    for doc_uid, build_uid in missing_pairs:
        rows = grouped.get((doc_uid, build_uid), [])
        if rows:
            dense_map = await _load_build_dense_vectors(storage, build_uid=build_uid, embedding_model=clean_embed_model)
            hydrated_count += index_store.hydrate_build_from_rows(
                tenant_id,
                kb_id,
                doc_uid,
                build_uid,
                rows,
                dense_vectors=dense_map,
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


async def _load_doc_chunks_with_db_fallback(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    build_uid: str,
    index_store: HybridChunkIndexStore,
    max_chunks: int = _MAX_FALLBACK_DOC_CHUNKS,
) -> list[ChunkRecord]:
    """优先从内存索引读取文档生效切块，缺失时从 kb_doc_chunks 按构建主键有界回补读取。"""
    doc_chunks = index_store.list_doc_chunks(
        tenant_id,
        kb_id,
        doc_uid,
        build_uid=build_uid,
    )
    if doc_chunks:
        return doc_chunks[:max_chunks] if max_chunks > 0 else doc_chunks

    stmt = (
        select(KbDocChunk)
        .where(
            KbDocChunk.tenant_id == tenant_id,
            KbDocChunk.kb_id == kb_id,
            KbDocChunk.doc_uid == doc_uid,
            KbDocChunk.build_uid == build_uid,
        )
        .order_by(KbDocChunk.chunk_index.asc())
    )
    if max_chunks > 0:
        stmt = stmt.limit(max_chunks)
    chunk_rows = list((await db.execute(stmt)).scalars().all())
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
                doc_chunks_cache[cache_key] = await _load_doc_chunks_with_db_fallback(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=amend_doc.doc_uid,
                    build_uid=amend_build_uid,
                    index_store=index_store,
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


def _chunk_matches_clause(chunk: ChunkRecord, dst_clause: str | None) -> bool:
    """判断单个切块标题路径或正文是否命中目标条款号。"""
    if not dst_clause:
        return False
    needle = dst_clause.strip()
    if not needle:
        return False
    return needle in chunk.heading_path or f"第{needle}条" in chunk.chunk_text or needle in chunk.chunk_text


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

            chunks = await _load_doc_chunks_with_db_fallback(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc.doc_uid,
                build_uid=eff_build,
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


def _parse_single_embedding_response(response: dict[str, Any]) -> list[float] | None:
    """从模型网关 ``/v1/embeddings`` 响应中提取单条查询浮点稠密向量。"""
    raw_data = response.get("data")
    if isinstance(raw_data, list) and raw_data:
        first = raw_data[0]
        if isinstance(first, dict):
            vec = first.get("embedding")
            if isinstance(vec, list) and vec and all(isinstance(val, int | float) and not isinstance(val, bool) for val in vec):
                return [float(val) for val in vec]

    raw_embeddings = response.get("embeddings")
    if isinstance(raw_embeddings, list) and raw_embeddings:
        first_vec = raw_embeddings[0]
        if isinstance(first_vec, list) and first_vec and all(isinstance(val, int | float) and not isinstance(val, bool) for val in first_vec):
            return [float(val) for val in first_vec]

    single_vec = response.get("embedding")
    if isinstance(single_vec, list) and single_vec and all(isinstance(val, int | float) and not isinstance(val, bool) for val in single_vec):
        return [float(val) for val in single_vec]

    return None


async def _resolve_online_query_dense_vector(
    *,
    query: str,
    opensearch_gateway: OpenSearchGateway | None,
    model_gateway: ModelGatewayClient | None,
    embedding_model: str,
    allow_local_dense: bool = False,
) -> tuple[list[float] | None, str | None]:
    """在启用 OpenSearch 或本地稠密向量索引且配置模型网关时以 P0_ONLINE 优先级生成查询稠密向量。

    当向量接口超时、熔断或异常时记录降级原因并返回 ``None``，使检索自动平滑降级为词法/离线召回。
    """
    if (opensearch_gateway is None and not allow_local_dense) or model_gateway is None or not model_gateway.base_url.strip():
        return (None, None)

    cleaned_query = query.strip()
    if not cleaned_query:
        return (None, None)

    online_timeout = min(max(0.05, float(model_gateway.read_timeout_seconds)), 1.5)
    try:
        response = await model_gateway.embeddings(
            payload={
                "model": embedding_model or "embedding-default",
                "input": [cleaned_query],
            },
            priority=QoSPriority.P0_ONLINE,
            timeout_seconds=online_timeout,
        )
        return (_parse_single_embedding_response(response), None)
    except Exception as exc:  # noqa: BLE001
        logger.warning(f"在线查询向量化失败，降级为词法/离线召回: {type(exc).__name__}: {exc}")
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
    profile: str = "default",
    top_k: int = 8,
    include_abolished: bool = False,
    allow_historical: bool = False,
    authorized_kb_ids: frozenset[str] | None = None,
    tag_filters: list[str] | None = None,
    debug_trace: bool = False,
    synonyms: dict[str, list[str]] | None = None,
    query_facts: dict[str, Any] | None = None,
    store: HybridChunkIndexStore | None = None,
    opensearch_gateway: OpenSearchGateway | None = None,
    model_gateway: ModelGatewayClient | None = None,
    settings: BaseConfig | None = None,
) -> dict[str, Any]:
    """执行知识库绑定检索流水线、PG 可见性门控、策略驱动修订置顶与双层引用打包。"""
    if authorized_kb_ids is not None:
        intersect_authorized_kbs(authorized_kb_ids=authorized_kb_ids, default_kb_id=kb_id)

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
    storage_client: RustFSClient | None = None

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

        explicit_embedding_model = str(getattr(cfg, "MODEL_EMBEDDING_NAME", "") or "").strip()
        storage_client = RustFSClient.from_settings(cfg) if explicit_embedding_model else None

        allowed_build_uids: tuple[str, ...] | None
        if gateway is not None:
            allowed_build_uids = await _load_bounded_allowed_build_uids(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                active_generation=active_generation,
                include_abolished=include_abolished,
                today=today,
            )
        else:
            visible_docs = await _query_visible_documents(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                include_abolished=include_abolished,
                today=today,
            )
            visible_pointer_map = await _load_active_build_pointer_map(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uids={doc.doc_uid for doc in visible_docs},
                active_generation=active_generation,
            )
            allowed_build_uids = tuple(
                sorted(
                    {
                        eff_build
                        for doc in visible_docs
                        if (eff_build := (visible_pointer_map.get(doc.doc_uid) or (doc.active_build_uid if active_generation == 1 else None)))
                    },
                ),
            )
            await _ensure_active_builds_hydrated(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                include_abolished=include_abolished,
                index_store=index_store,
                visible_docs=visible_docs,
                today=today,
                storage=storage_client,
                embedding_model=explicit_embedding_model,
            )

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

        retrieve_profiles = release_definition.get("retrieve_profiles", {})
        if isinstance(retrieve_profiles, dict) and profile in retrieve_profiles:
            resolved_profile = profile
            profile_definition = retrieve_profiles[profile]
        elif profile in RETRIEVE_PIPELINE_TEMPLATES:
            resolved_profile = profile
            profile_definition = RETRIEVE_PIPELINE_TEMPLATES[profile]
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

        normalized_tag_filters = list(tag_filters or [])
        db_lock = asyncio.Lock()
        hydrated_locally = gateway is None
        known_visibility_map: dict[str, DocVisibilitySnapshot] = {}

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
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        verified_hits=verified_hits,
                        visibility_map=visibility_map,
                        index_store=index_store,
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
                finally:
                    if db.in_transaction():
                        await db.rollback()
            known_visibility_map.update(visibility_map)
            return extra_hits

        async def _local_hydration_callback() -> int:
            nonlocal hydrated_locally
            async with db_lock:
                if hydrated_locally:
                    return 0
                try:
                    count = await _ensure_active_builds_hydrated(
                        db,
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        include_abolished=include_abolished,
                        index_store=index_store,
                        visible_docs=None,
                        today=today,
                        storage=storage_client,
                        embedding_model=explicit_embedding_model,
                    )
                finally:
                    if db.in_transaction():
                        await db.rollback()
                hydrated_locally = True
                return count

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
                        index_store=index_store,
                        allowed_build_uids=allowed_build_uids,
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

        reranker_model = str(getattr(cfg, "MODEL_RERANKER_NAME", "") or "")
        embedding_model = explicit_embedding_model or "embedding-default"
        db_synonyms = await load_kb_synonyms(db, tenant_id, kb_id)
        release_synonyms = release_definition.get("synonyms") if isinstance(release_definition, dict) else None
        config_synonyms = getattr(cfg, "KB_STATIC_SYNONYMS", None)
        merged_synonyms = _merge_synonym_maps(
            config_synonyms if isinstance(config_synonyms, dict) else None,
            release_synonyms if isinstance(release_synonyms, dict) else None,
            db_synonyms,
            synonyms,
        )
        has_local_dense = (
            gateway is None
            and bool(explicit_embedding_model)
            and any(
                (eff := (visible_pointer_map.get(doc.doc_uid) or doc.active_build_uid)) is not None
                and index_store.has_dense_vectors(tenant_id, kb_id, doc.doc_uid, eff)
                for doc in visible_docs
            )
        )
        # 在执行远端向量网关与 OpenSearch 检索前释放前置只读事务，避免连接池长时间 idle in transaction
        if db.in_transaction():
            await db.rollback()
        query_dense_vector, embedding_degradation = await _resolve_online_query_dense_vector(
            query=query,
            opensearch_gateway=gateway,
            model_gateway=active_model_gateway,
            embedding_model=embedding_model,
            allow_local_dense=has_local_dense,
        )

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
            strict_integration=bool(getattr(cfg, "KB_STRICT_INTEGRATION", False)),
        )

        exec_context: dict[str, Any] = {
            "tenant_id": tenant_id,
            "kb_id": kb_id,
            "active_generation": active_generation,
            "top_k": top_k,
            "dpp_top_k": max(top_k * 2, 16),
            "mmr_top_k": max(top_k * 2, 16),
            "tag_filters": normalized_tag_filters,
            "include_abolished": include_abolished,
            "allow_historical": allow_historical,
            "allowed_build_uids": allowed_build_uids,
            "active_policies": active_policies,
            "synonyms": merged_synonyms,
            "store": index_store,
            "query_facts": dict(query_facts or {}),
            "concept_nodes": concept_nodes,
            "seed_concept_uids": seed_concept_uids,
            "concept_recall_port": _concept_recall_port,
            "applicability_rules_port": _applicability_rules_port,
        }
        if query_dense_vector is not None:
            exec_context["query_vector"] = query_dense_vector
        if embedding_degradation is not None:
            exec_context["_embedding_unavailable"] = True
            exec_context["_degradation_reasons"] = [embedding_degradation]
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
            "retrieval_backend": retrieval_backend,
            "active_generation": active_generation,
            "degraded": degraded,
            "degradation_reasons": degradation_reasons,
            "stage_latencies_ms": stage_latencies_ms,
            "validation": dict(evidence_set.validation_summary),
        }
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
                **({"ontology_metrics": dict(raw_ontology_metrics)} if isinstance(raw_ontology_metrics, dict) else {}),
            }
        return response
    except (SQLAlchemyError, OSError) as exc:
        raise_pg_unavailable(exc, stage="execute_retrieval")
    finally:
        if owns_gateway and gateway is not None:
            await gateway.close()
        if owns_model_gateway and active_model_gateway is not None:
            await active_model_gateway.close()
        if storage_client is not None:
            await storage_client.close()


def _normalize_dify_scores(raw_scores: list[float]) -> list[float]:
    """将检索原始分值单调归一化至 [0.0, 1.0] 区间，满足 Dify 阈值过滤契约。"""
    if not raw_scores:
        return []
    clamped = [max(0.0, float(val)) for val in raw_scores]
    max_score = max(clamped)
    if max_score > 1.0:
        return [round(min(1.0, max(0.0, val / max_score)), 6) for val in clamped]
    return [round(min(1.0, max(0.0, val)), 6) for val in clamped]


def _tag_value_matches(tag_facets: list[str], target: str, *, allow_substring: bool = False) -> bool:
    """判断标签列表是否命中目标标签值（支持完整前缀精确匹配、无前缀后缀匹配及可选子串匹配）。"""
    cleaned = target.strip()
    if not cleaned:
        return False
    if ":" in cleaned:
        if any(facet == cleaned for facet in tag_facets):
            return True
        return allow_substring and any(cleaned.lower() in facet.lower() for facet in tag_facets)
    if any(facet == cleaned or facet.endswith(f":{cleaned}") for facet in tag_facets):
        return True
    return allow_substring and any(cleaned.lower() in facet.lower() for facet in tag_facets)


def _evaluate_dify_field_operator(field_value: Any, operator: str, expected: Any) -> bool:
    """按 Dify 元数据过滤比较算子评估单个字段值是否匹配。"""
    op = operator.strip().lower().replace("_", " ")
    if op == "empty":
        return field_value is None or field_value == "" or field_value == []
    if op == "not empty":
        return not (field_value is None or field_value == "" or field_value == [])

    if op in {"is", "=", "eq"}:
        if isinstance(field_value, list):
            return _tag_value_matches([str(item) for item in field_value], str(expected or ""))
        if field_value is None:
            return expected is None
        return str(field_value) == str(expected)

    if op in {"is not", "!=", "ne"}:
        return not _evaluate_dify_field_operator(field_value, "is", expected)

    if op == "contains":
        target = str(expected or "")
        if isinstance(field_value, list):
            return _tag_value_matches([str(item) for item in field_value], target, allow_substring=True)
        if field_value is None:
            return False
        return target.lower() in str(field_value).lower()

    if op == "not contains":
        return not _evaluate_dify_field_operator(field_value, "contains", expected)

    if op == "in":
        if isinstance(expected, list | tuple | set):
            targets = [str(item).strip() for item in expected if str(item).strip()]
        elif expected is None:
            targets = []
        else:
            targets = [part.strip() for part in str(expected).split(",") if part.strip()]
        if not targets:
            return False
        if isinstance(field_value, list):
            str_items = [str(item) for item in field_value]
            return any(_tag_value_matches(str_items, target) for target in targets)
        if field_value is None:
            return False
        return str(field_value) in targets

    if op == "not in":
        return not _evaluate_dify_field_operator(field_value, "in", expected)

    if op in {"start with", "starts with"}:
        target = str(expected or "").lower()
        if isinstance(field_value, list):
            return any(str(item).lower().startswith(target) for item in field_value)
        return field_value is not None and str(field_value).lower().startswith(target)

    if op in {"end with", "ends with"}:
        target = str(expected or "").lower()
        if isinstance(field_value, list):
            return any(str(item).lower().endswith(target) for item in field_value)
        return field_value is not None and str(field_value).lower().endswith(target)

    if op in {">", ">=", "<", "<="}:
        try:
            left = float(field_value)
            right = float(expected)
        except (TypeError, ValueError):
            return False
        if op == ">":
            return left > right
        if op == ">=":
            return left >= right
        if op == "<":
            return left < right
        return left <= right

    return True


def _matches_dify_metadata_condition(
    field_map: dict[str, Any],
    metadata_condition: dict[str, Any] | None,
) -> bool:
    """按 Dify ``metadata_condition``（logical_operator + conditions）过滤候选记录。"""
    if not isinstance(metadata_condition, dict):
        return True
    raw_conditions = metadata_condition.get("conditions")
    if not isinstance(raw_conditions, list) or not raw_conditions:
        return True

    logical_op = str(metadata_condition.get("logical_operator") or "and").strip().lower()
    results: list[bool] = []
    for cond in raw_conditions:
        if not isinstance(cond, dict):
            continue
        raw_name = cond.get("name")
        if isinstance(raw_name, list):
            field_names = [str(name).strip() for name in raw_name if str(name).strip()]
        elif isinstance(raw_name, str) and raw_name.strip():
            field_names = [raw_name.strip()]
        else:
            continue

        operator = str(cond.get("comparison_operator") or cond.get("operator") or "is").strip()
        expected = cond.get("value")
        matched_any_name = False
        for field_name in field_names:
            normalized_key = field_name.lower()
            if normalized_key == "tags":
                field_val = field_map.get("tags")
            elif normalized_key in {"title", "doc_title"}:
                field_val = field_map.get("title")
            else:
                field_val = field_map.get(field_name, field_map.get(normalized_key))
            if _evaluate_dify_field_operator(field_val, operator, expected):
                matched_any_name = True
                break
        results.append(matched_any_name)

    if not results:
        return True
    if logical_op == "or":
        return any(results)
    return all(results)


async def execute_dify_retrieval(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    query: str,
    top_k: int = 5,
    score_threshold: float = 0.0,
    metadata_condition: dict[str, Any] | None = None,
    allow_historical: bool = False,
    authorized_kb_ids: frozenset[str] | None = None,
    store: HybridChunkIndexStore | None = None,
    opensearch_gateway: OpenSearchGateway | None = None,
    model_gateway: ModelGatewayClient | None = None,
    settings: BaseConfig | None = None,
) -> list[dict[str, Any]]:
    """执行 Dify 外部知识库标准检索、元数据条件过滤与 [0.0, 1.0] 分值归一化。"""
    has_conditions = isinstance(metadata_condition, dict) and isinstance(metadata_condition.get("conditions"), list) and bool(metadata_condition["conditions"])
    requested_top_k = max(1, int(top_k))
    fetch_top_k = min(max(requested_top_k * 4, 20), 50) if has_conditions else requested_top_k

    result = await execute_retrieval(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        query=query,
        profile="default",
        top_k=fetch_top_k,
        include_abolished=False,
        allow_historical=allow_historical,
        authorized_kb_ids=authorized_kb_ids,
        store=store,
        opensearch_gateway=opensearch_gateway,
        model_gateway=model_gateway,
        settings=settings,
    )

    evidences = list(result.get("evidences", []))
    if not evidences:
        return []

    citation_index = index_citations_by_ref_id(result.get("_meta", {}).get("citations"), copy_items=False)
    normalized_scores = _normalize_dify_scores([float(item.get("score", 0.0)) for item in evidences])
    threshold = float(score_threshold)

    records: list[dict[str, Any]] = []
    for item, norm_score in zip(evidences, normalized_scores, strict=True):
        if norm_score < threshold:
            continue
        ref_id = str(item.get("ref_id") or "")
        citation_meta = citation_index.get(ref_id, {})
        title = str(item.get("doc_title") or item.get("title") or kb_id)
        tag_facets = [str(tag) for tag in item.get("tag_facets") or []]
        page_start = item.get("page_start") or citation_meta.get("page_start", 1)
        page_end = item.get("page_end") or citation_meta.get("page_end", page_start)
        build_uid = citation_meta.get("build_uid")
        metadata: dict[str, Any] = {
            "doc_uid": item.get("doc_uid") or citation_meta.get("doc_uid"),
            "doc_version": citation_meta.get("doc_version"),
            "build_uid": build_uid,
            "active_build_uid": citation_meta.get("active_build_uid") or build_uid,
            "chunk_uid": item.get("chunk_uid") or citation_meta.get("chunk_uid"),
            "node_id": citation_meta.get("node_id"),
            "page_start": page_start,
            "page_end": page_end,
            "heading_path": item.get("heading_path") or citation_meta.get("heading_path", ""),
            "std_code": citation_meta.get("std_code"),
            "doc_year": citation_meta.get("doc_year"),
            "lifecycle_status": item.get("lifecycle_status") or citation_meta.get("lifecycle_status"),
            "is_amendment": bool(item.get("is_amendment", citation_meta.get("is_amendment", False))),
            "amendment_of_doc_uid": item.get("amendment_of_doc_uid") or citation_meta.get("amendment_of_doc_uid"),
            "is_ref_walk": bool(item.get("is_ref_walk", citation_meta.get("is_ref_walk", False))),
            "prov_boxes": list(citation_meta.get("prov_boxes") or []),
            "ref_id": ref_id,
            "tag_facets": tag_facets,
        }
        field_map: dict[str, Any] = {
            **metadata,
            "title": title,
            "doc_title": title,
            "tags": tag_facets,
        }
        if not _matches_dify_metadata_condition(field_map, metadata_condition):
            continue

        records.append(
            {
                "content": str(item.get("content") or item.get("text") or item.get("chunk_text") or ""),
                "score": norm_score,
                "title": title,
                "metadata": metadata,
            },
        )
        if len(records) >= requested_top_k:
            break

    return records
