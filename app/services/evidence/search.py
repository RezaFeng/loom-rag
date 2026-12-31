# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 23:02:00
# @Author  : yangyuexiong
# @File    : search.py
"""证据域纯只读在线混合检索、三重可见性门控、策略驱动 AMENDS 置顶与双层引用打包服务。"""

import asyncio
import contextlib
import hashlib
import json
import time
from collections import OrderedDict
from collections.abc import Callable, Coroutine, Sequence
from datetime import date
from typing import Any
from weakref import WeakKeyDictionary

from loguru import logger
from sqlalchemy import and_, or_, select, tuple_
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from app.components.builtin import build_ontology_retrieve_handlers, ensure_builtin_operators_registered
from app.components.retrieval import build_retrieve_handlers
from app.core.config import BaseConfig, get_config
from app.core.custom_exception import CustomException
from app.core.enums import DocReferenceStatus, DocRelationType, DocumentLifecycleStatus, QoSPriority
from app.integrations.model_gateway import ModelGatewayClient
from app.integrations.qdrant import QdrantHybridVectorStore
from app.integrations.storage import RustFSClient
from app.integrations.vector_store import (
    DEFAULT_DENSE_VECTOR_DIM,
    HybridVectorStore,
    resolve_vector_target,
)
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
    POLICY_SOURCE_REQUIRED,
)
from app.retrieval.citations import (
    attach_neighbor_context_to_evidence_set,
    index_citations_by_ref_id,
    validate_and_pack_evidence,
)
from app.retrieval.hybrid_recall import (
    hydrate_chunk_from_mapping,
    score_anchor_candidates,
)
from app.services.evidence.visibility import (
    intersect_authorized_kbs,
    query_visible_documents_batch,
    raise_pg_unavailable,
)
from app.services.publication.chunk_loader import load_build_chunks
from app.services.vocabulary.concepts import (
    load_applicability_rules_for_hits,
    load_concept_nodes_and_seeds,
    recall_chunks_by_concepts,
)
from app.services.vocabulary.packages import CompiledVocabulary, get_compiled_vocabulary
from app.utils.tag_filter_ops import matches_boolean_tag_filters

_PIPELINE_CACHE_MAX_SIZE = 128
_COMPILED_RETRIEVE_PIPELINE_CACHE: OrderedDict[tuple[str, str, str], CompiledPipeline] = OrderedDict()


def _get_compiled_retrieve_pipeline(
    *,
    release_code: str,
    release_version_key: str,
    profile_name: str,
    profile_definition: Any,
) -> CompiledPipeline:
    """按 (release_code, version_key, profile) LRU 缓存编译后的检索 DAG，避免每请求重复校验与编译。"""
    cache_key = (release_code, release_version_key, profile_name)
    cached = _COMPILED_RETRIEVE_PIPELINE_CACHE.get(cache_key)
    if cached is not None:
        _COMPILED_RETRIEVE_PIPELINE_CACHE.move_to_end(cache_key)
        return cached
    ensure_builtin_operators_registered()
    compiled = compile_pipeline(resolve_pipeline_reference(profile_definition, expected_kind="retrieve"))
    _COMPILED_RETRIEVE_PIPELINE_CACHE[cache_key] = compiled
    while len(_COMPILED_RETRIEVE_PIPELINE_CACHE) > _PIPELINE_CACHE_MAX_SIZE:
        _COMPILED_RETRIEVE_PIPELINE_CACHE.popitem(last=False)
    return compiled


def _match_certified_terms_from_compiled(
    compiled: CompiledVocabulary,
    query_text: str,
) -> list[dict[str, Any]]:
    """基于已编译词库的 Aho-Corasick 自动机单遍匹配查询中的已转正受控术语。"""
    if not query_text or not query_text.strip() or not compiled.certified_terms:
        return []
    query_lower = query_text.lower()
    first_hit_by_idx: dict[int, str] = {}
    for _start, _end, _needle, (term_idx, orig_token) in compiled.certified_term_automaton.iter_matches(
        query_lower,
        ascii_word_boundary=True,
    ):
        prev = first_hit_by_idx.get(term_idx)
        if prev is None or len(orig_token) > len(prev):
            first_hit_by_idx[term_idx] = orig_token

    matched_items: list[dict[str, Any]] = []
    for term_idx, hit_token in first_hit_by_idx.items():
        base = compiled.certified_terms[term_idx]
        matched_items.append(
            {
                "concept_uid": base["concept_uid"],
                "canonical_name": base["canonical_name"],
                "matched_text": hit_token,
                "aliases": list(base["aliases"]),
                "dimension": base["dimension"],
                "definition": base["definition"],
                "source_kb_id": base["source_kb_id"],
            },
        )
    matched_items.sort(key=lambda item: (-len(str(item["matched_text"])), str(item["canonical_name"])))
    return matched_items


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
_SHIELDED_DB_CANCEL_GRACE_SECONDS = 2.0
_MAX_POISONED_FALLBACK_SESSIONS = 256
_POISONED_DB_SESSIONS: WeakKeyDictionary[Any, str] = WeakKeyDictionary()
_POISONED_FALLBACK_SESSIONS: OrderedDict[int, tuple[Any, str]] = OrderedDict()


def _mark_db_session_poisoned(db: Any, reason: str, *, overwrite: bool = False) -> None:
    """标记发生未排空操作或失效清理失败的 DB 会话不可再复用（仅按会话隔离，不污染独立新会话）。"""
    try:
        if overwrite or db not in _POISONED_DB_SESSIONS:
            _POISONED_DB_SESSIONS[db] = reason
        return
    except TypeError:
        pass

    key = id(db)
    existing = _POISONED_FALLBACK_SESSIONS.get(key)
    if existing is not None and existing[0] is db and not overwrite:
        _POISONED_FALLBACK_SESSIONS.move_to_end(key)
        return
    _POISONED_FALLBACK_SESSIONS[key] = (db, reason)
    _POISONED_FALLBACK_SESSIONS.move_to_end(key)
    while len(_POISONED_FALLBACK_SESSIONS) > _MAX_POISONED_FALLBACK_SESSIONS:
        _POISONED_FALLBACK_SESSIONS.popitem(last=False)


def _get_db_session_poison_reason(db: Any) -> str | None:
    """查询指定 DB 会话是否已因未排空任务或连接作废失败被隔离。"""
    try:
        reason = _POISONED_DB_SESSIONS.get(db)
        if reason is not None:
            return reason
    except TypeError:
        pass

    entry = _POISONED_FALLBACK_SESSIONS.get(id(db))
    if entry is not None and entry[0] is db:
        return entry[1]
    return None


async def _run_shielded_db_query[T](
    db: AsyncSession,
    db_lock: asyncio.Lock,
    coro_factory: Callable[[], Coroutine[Any, Any, T]],
    *,
    cancel_grace_seconds: float | None = None,
) -> T:
    """在 db_lock 保护下串行执行异步 DB 查询，保证全生命周期护盾、有界清理、事务收敛与失败隔离。

    锁内保证：校验会话未中毒 -> acquire db_lock -> SQL 执行 -> 完成或有界收敛（超时取消并作废底层连接）
    -> 仅在 SQL 已终止且清理安全时执行有界护盾 rollback()（失败则作废连接；若任务未排空或作废失败则标记会话中毒，
       严禁并发 rollback 且拒绝后续回调复用该会话）
    -> release db_lock -> 按优先级重抛外层取消 / 主查询异常 / 清理异常。
    """
    grace_seconds = _SHIELDED_DB_CANCEL_GRACE_SECONDS if cancel_grace_seconds is None else max(0.0, float(cancel_grace_seconds))
    cleanup_timeout = max(0.2, grace_seconds)
    curr_task = asyncio.current_task()
    entry_cancelling = curr_task.cancelling() if curr_task is not None else 0
    outer_cancel: asyncio.CancelledError | None = None
    query_exc: BaseException | None = None
    cleanup_exc: BaseException | None = None
    result_box: list[T] = []

    def _consume_task_later(done_task: asyncio.Task[Any]) -> None:
        if not done_task.cancelled():
            with contextlib.suppress(BaseException):
                done_task.exception()

    async def _wait_bounded_shielded(
        task: asyncio.Task[Any],
        *,
        timeout_s: float,
        cancel_on_timeout: bool = True,
    ) -> None:
        nonlocal outer_cancel
        deadline = time.monotonic() + max(0.0, timeout_s)
        while not task.done():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            try:
                await asyncio.wait_for(asyncio.shield(task), timeout=remaining)
            except asyncio.CancelledError as repeat_cancel:
                if not task.cancelled():
                    outer_cancel = repeat_cancel
                else:
                    break
            except TimeoutError:
                break
            except BaseException:  # noqa: BLE001
                break

        if not task.done():
            if not cancel_on_timeout:
                return
            task.cancel()
            drain_deadline = time.monotonic() + min(0.5, max(0.05, timeout_s))
            while not task.done():
                rem = drain_deadline - time.monotonic()
                if rem <= 0:
                    break
                try:
                    await asyncio.wait_for(asyncio.shield(task), timeout=rem)
                except asyncio.CancelledError as repeat_cancel:
                    if not task.cancelled():
                        outer_cancel = repeat_cancel
                    else:
                        break
                except TimeoutError:
                    break
                except BaseException:  # noqa: BLE001
                    break
            if not task.done():
                task.add_done_callback(_consume_task_later)
                raise TimeoutError("shielded DB cleanup timed out")
            _consume_task_later(task)
            raise TimeoutError("shielded DB cleanup timed out")

        if task.cancelled():
            raise asyncio.CancelledError
        exc = task.exception()
        if exc is not None:
            raise exc

    async def _invalidate_connection() -> bool:
        conn_getter = getattr(db, "connection", None)
        if callable(conn_getter):
            conn = await conn_getter()
            inv_fn = getattr(conn, "invalidate", None)
            if callable(inv_fn):
                maybe_awaitable = inv_fn()
                if asyncio.iscoroutine(maybe_awaitable) or isinstance(maybe_awaitable, asyncio.Future):
                    await maybe_awaitable
                return True
        direct_inv = getattr(db, "invalidate", None)
        if callable(direct_inv):
            maybe_awaitable = direct_inv()
            if asyncio.iscoroutine(maybe_awaitable) or isinstance(maybe_awaitable, asyncio.Future):
                await maybe_awaitable
            return True
        return False

    async def _run_bounded_invalidate() -> tuple[bool, BaseException | None]:
        nonlocal outer_cancel
        inv_task: asyncio.Task[bool] = asyncio.create_task(_invalidate_connection())
        try:
            await _wait_bounded_shielded(inv_task, timeout_s=cleanup_timeout, cancel_on_timeout=True)
        except BaseException as inv_err:  # noqa: BLE001
            if not inv_task.done():
                _mark_db_session_poisoned(db, "undrained_invalidate_operation")
            if isinstance(inv_err, asyncio.CancelledError) and not inv_task.cancelled():
                outer_cancel = inv_err
            return (False, inv_err)
        if bool(inv_task.result()):
            return (True, None)
        return (False, RuntimeError("DB session connection invalidation unavailable"))

    async with db_lock:
        poison_reason = _get_db_session_poison_reason(db)
        if poison_reason is not None:
            raise RuntimeError(f"DB session poisoned after unsafe cleanup ({poison_reason}); refusing reuse")

        skip_rollback = False
        db_task: asyncio.Task[T] = asyncio.create_task(coro_factory())
        try:
            result_box.append(await asyncio.shield(db_task))
        except asyncio.CancelledError as cancel_exc:
            if db_task.cancelled() and (curr_task is None or curr_task.cancelling() <= entry_cancelling):
                query_exc = cancel_exc
            else:
                outer_cancel = cancel_exc
                if not db_task.done():
                    with contextlib.suppress(BaseException):
                        await _wait_bounded_shielded(db_task, timeout_s=grace_seconds, cancel_on_timeout=False)
                    if not db_task.done():
                        with contextlib.suppress(BaseException):
                            await _wait_bounded_shielded(db_task, timeout_s=0.0, cancel_on_timeout=True)
                        if not db_task.done():
                            # 底层 SQL 无视取消仍在活动：严禁并发 rollback，立刻隔离该会话防止后续回调复用。
                            _mark_db_session_poisoned(db, "undrained_cancelled_sql")
                            skip_rollback = True
                            inv_ok, inv_err = await _run_bounded_invalidate()
                            if not inv_ok and inv_err is not None:
                                _mark_db_session_poisoned(
                                    db,
                                    f"undrained_cancelled_sql_and_invalidate_failed:{type(inv_err).__name__}",
                                    overwrite=True,
                                )
                        else:
                            _consume_task_later(db_task)
                            inv_ok, inv_err = await _run_bounded_invalidate()
                            if not inv_ok:
                                _mark_db_session_poisoned(
                                    db,
                                    f"post_cancel_invalidate_failed:{type(inv_err).__name__ if inv_err else 'unavailable'}",
                                )
                                skip_rollback = True
                    else:
                        _consume_task_later(db_task)
        except BaseException as exc:  # noqa: BLE001
            query_exc = exc
        finally:
            if not skip_rollback and db_task.done() and db.in_transaction():
                rb_task: asyncio.Task[None] = asyncio.create_task(db.rollback())
                try:
                    await _wait_bounded_shielded(rb_task, timeout_s=cleanup_timeout, cancel_on_timeout=True)
                except BaseException as rb_err:  # noqa: BLE001
                    if not rb_task.done():
                        _mark_db_session_poisoned(db, "undrained_rollback_operation")
                    if isinstance(rb_err, asyncio.CancelledError) and not rb_task.cancelled():
                        outer_cancel = rb_err
                    else:
                        cleanup_exc = rb_err
                        inv_ok, inv_err = await _run_bounded_invalidate()
                        if not inv_ok:
                            _mark_db_session_poisoned(
                                db,
                                f"rollback_and_invalidate_failed:{type(rb_err).__name__}:{type(inv_err).__name__ if inv_err else 'unavailable'}",
                            )

    if outer_cancel is not None:
        raise outer_cancel
    if curr_task is not None and curr_task.cancelling() > entry_cancelling:
        await asyncio.sleep(0)
    if query_exc is not None:
        raise query_exc
    if cleanup_exc is not None:
        raise cleanup_exc
    return result_box[0]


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
    """按 Qdrant 候选点 ID 两步回读（先走 point_id 唯一索引，未命中者再走 chunk_uid 复合索引）。"""
    clean_ids = list(dict.fromkeys(str(pid).strip() for pid in point_ids if str(pid).strip()))
    if not clean_ids:
        return {}
    hydrated: dict[str, ChunkRecord] = {}
    try:
        # Step 1: 走 uq_kb_chunk_evidences_point_id 唯一索引
        rows = list(
            (
                await db.execute(
                    select(KbChunkEvidence).where(
                        KbChunkEvidence.tenant_id == tenant_id,
                        KbChunkEvidence.kb_id == kb_id,
                        KbChunkEvidence.point_id.in_(clean_ids),
                    ),
                )
            )
            .scalars()
            .all(),
        )
        for row in rows:
            chunk = _row_to_chunk_record(row)
            if chunk is None:
                continue
            hydrated[str(row.point_id)] = chunk
            hydrated[str(row.chunk_uid)] = chunk

        # Step 2: 仅对未命中 point_id 的标识回退查询 idx_kb_chunk_evidences_scope_chunk_uid
        missing_ids = [pid for pid in clean_ids if pid not in hydrated]
        if missing_ids:
            fallback_rows = list(
                (
                    await db.execute(
                        select(KbChunkEvidence).where(
                            KbChunkEvidence.tenant_id == tenant_id,
                            KbChunkEvidence.kb_id == kb_id,
                            KbChunkEvidence.chunk_uid.in_(missing_ids),
                        ),
                    )
                )
                .scalars()
                .all(),
            )
            for row in fallback_rows:
                chunk = _row_to_chunk_record(row)
                if chunk is None:
                    continue
                hydrated[str(row.point_id)] = chunk
                hydrated[str(row.chunk_uid)] = chunk
    except SQLAlchemyError as exc:
        raise_pg_unavailable(exc, stage="evidence_hydrate")

    return hydrated


async def _recall_anchors_from_pg(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    generation: int,
    query_plan: QueryPlan,
    limit: int,
    tag_filters: Sequence[str],
    exclude_build_uids: Sequence[str],
) -> list[RecallHit]:
    """基于 PG kb_chunk_evidences 与 kb_active_pointers 联查精确锚点（先走 B-Tree 精确索引，零命中时回退 ILIKE）。"""
    if not query_plan.std_code and not query_plan.clause_no:
        return []

    base_conditions: list[Any] = [
        KbChunkEvidence.tenant_id == tenant_id,
        KbChunkEvidence.kb_id == kb_id,
        KbChunkEvidence.generation == int(generation),
    ]
    clean_excludes = [str(uid).strip() for uid in exclude_build_uids if str(uid).strip()]
    if clean_excludes:
        base_conditions.append(KbChunkEvidence.build_uid.not_in(clean_excludes))

    fetch_limit = max(int(limit) * 4, 80)
    normalized_tags = [str(tag).strip() for tag in tag_filters if str(tag).strip()]

    def _build_anchor_stmt(extra_conds: Sequence[Any]) -> Any:
        return (
            select(KbChunkEvidence)
            .join(
                KbActivePointer,
                (KbActivePointer.tenant_id == KbChunkEvidence.tenant_id)
                & (KbActivePointer.kb_id == KbChunkEvidence.kb_id)
                & (KbActivePointer.doc_uid == KbChunkEvidence.doc_uid)
                & (KbActivePointer.generation == KbChunkEvidence.generation)
                & (KbActivePointer.active_build_uid == KbChunkEvidence.build_uid),
            )
            .where(*base_conditions, *extra_conds)
            .limit(fetch_limit)
        )

    def _filter_rows(raw_rows: Sequence[KbChunkEvidence]) -> list[ChunkRecord]:
        matched: list[ChunkRecord] = []
        for row in raw_rows:
            chunk = _row_to_chunk_record(row)
            if chunk is None:
                continue
            if normalized_tags and not _matches_tag_filters(chunk.tag_facets, normalized_tags):
                continue
            matched.append(chunk)
        return matched

    exact_conds: list[Any] = []
    fallback_or: list[Any] = []
    if query_plan.std_code:
        raw_std = query_plan.std_code.strip()
        std_upper = raw_std.upper()
        spaced_std = std_upper.replace("_", " ")
        hyphen_std = std_upper.replace("_", "-")
        std_variants = list(dict.fromkeys(v for v in (raw_std, std_upper) if v))
        if std_variants:
            exact_conds.append(KbChunkEvidence.std_code.in_(std_variants))
        fallback_or.extend(
            [
                KbChunkEvidence.doc_title.ilike(f"%{spaced_std}%"),
                KbChunkEvidence.doc_title.ilike(f"%{hyphen_std}%"),
                KbChunkEvidence.chunk_text.ilike(f"%{spaced_std}%"),
                KbChunkEvidence.chunk_text.ilike(f"%{hyphen_std}%"),
            ],
        )
        # 兼容中文红头发文字号（如 国网运检_18 -> %国网运检%18%）及多段标准系列
        parts = [part for part in std_upper.split("_") if part]
        if len(parts) >= 2:
            fuzzy_pattern = "%" + "%".join(parts) + "%"
            fallback_or.append(KbChunkEvidence.doc_title.ilike(fuzzy_pattern))
            fallback_or.append(KbChunkEvidence.chunk_text.ilike(fuzzy_pattern))
    elif query_plan.clause_no:
        clause = query_plan.clause_no.strip()
        exact_conds.append(KbChunkEvidence.clause_no == clause)
        fallback_or.extend(
            [
                KbChunkEvidence.heading_path.ilike(f"%{clause}%"),
                KbChunkEvidence.chunk_text.ilike(f"%第{clause}条%"),
                KbChunkEvidence.chunk_text.ilike(f"%{clause}%"),
            ],
        )

    candidates: list[ChunkRecord] = []
    try:
        # 阶段 1：优先走 idx_kb_chunk_evidences_scope_anchor B-Tree 精确索引
        if exact_conds:
            exact_rows = list((await db.execute(_build_anchor_stmt(exact_conds))).scalars().all())
            candidates = _filter_rows(exact_rows)
        # 阶段 2：仅当 B-Tree 精确召回为空时回退至 ILIKE 兜底扫描
        if not candidates and fallback_or:
            fallback_rows = list((await db.execute(_build_anchor_stmt([or_(*fallback_or)]))).scalars().all())
            candidates = _filter_rows(fallback_rows)
    except SQLAlchemyError as exc:
        raise_pg_unavailable(exc, stage="evidence_anchor")

    return score_anchor_candidates(candidates, query_plan, limit=limit)


async def _batch_load_chunks_by_build_node_pairs(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    pairs: Sequence[tuple[str, str]],
) -> dict[tuple[str, str], list[ChunkRecord]]:
    """按 (build_uid, node_id) 元组集合单次批量查询 PG 切块（复用 idx_kb_chunk_evidences_scope_build_node）。"""
    unique_pairs = list(dict.fromkeys((b, n) for b, n in pairs if b and n))
    if not unique_pairs:
        return {}
    grouped: dict[tuple[str, str], list[ChunkRecord]] = {}
    for start in range(0, len(unique_pairs), 1000):
        batch = unique_pairs[start : start + 1000]
        rows = list(
            (
                await db.execute(
                    select(KbChunkEvidence)
                    .where(
                        KbChunkEvidence.tenant_id == tenant_id,
                        KbChunkEvidence.kb_id == kb_id,
                        tuple_(KbChunkEvidence.build_uid, KbChunkEvidence.node_id).in_(batch),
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
                grouped.setdefault((str(row.build_uid), str(row.node_id)), []).append(chunk)
    return grouped


async def _batch_load_chunks_by_builds(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    build_uids: Sequence[str],
) -> dict[str, list[ChunkRecord]]:
    """按 build_uid 集合单次批量查询 PG 切块并按 chunk_index 排序分组。"""
    unique_builds = list(dict.fromkeys(str(b).strip() for b in build_uids if str(b).strip()))
    if not unique_builds:
        return {}
    grouped: dict[str, list[ChunkRecord]] = {}
    for start in range(0, len(unique_builds), _IN_CLAUSE_BATCH_SIZE):
        batch = unique_builds[start : start + _IN_CLAUSE_BATCH_SIZE]
        rows = list(
            (
                await db.execute(
                    select(KbChunkEvidence)
                    .where(
                        KbChunkEvidence.tenant_id == tenant_id,
                        KbChunkEvidence.kb_id == kb_id,
                        KbChunkEvidence.build_uid.in_(batch),
                    )
                    .order_by(KbChunkEvidence.build_uid.asc(), KbChunkEvidence.chunk_index.asc()),
                )
            )
            .scalars()
            .all(),
        )
        for row in rows:
            chunk = _row_to_chunk_record(row)
            if chunk is not None:
                grouped.setdefault(str(row.build_uid), []).append(chunk)
    return grouped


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

    # 预批量加载所有需要回表的修订切块（一次 tuple_(build_uid, node_id).in_ + 一次 build_uid.in_）
    needed_node_pairs: list[tuple[str, str]] = []
    needed_build_uids: list[str] = []
    for ref in amend_refs:
        amend_doc = amend_doc_map.get(ref.src_doc_uid)
        amend_build_uid = (amend_pointer_map.get(amend_doc.doc_uid) or amend_doc.active_build_uid) if amend_doc is not None else None
        if amend_doc is None or not amend_build_uid:
            continue
        if ref.src_node_id:
            needed_node_pairs.append((amend_build_uid, str(ref.src_node_id)))
        needed_build_uids.append(amend_build_uid)
    batched_amend_node_chunks = await _batch_load_chunks_by_build_node_pairs(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        pairs=needed_node_pairs,
    )
    batched_amend_build_chunks = await _batch_load_chunks_by_builds(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        build_uids=needed_build_uids,
    )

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
            if ref.src_node_id:
                node_chunks = batched_amend_node_chunks.get((amend_build_uid, str(ref.src_node_id)), [])
                if node_chunks:
                    chosen_chunk = _select_chunk_for_clause(node_chunks, dst_clause)
            if chosen_chunk is None:
                doc_chunks = batched_amend_build_chunks.get(amend_build_uid)
                if not doc_chunks:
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
    """按父节点标识一次批量 tuple_(build_uid, node_id).in_(...) 回溯上级章节前导切块。"""
    if max_extra <= 0 or not hits:
        return []

    candidate_requests: list[tuple[RecallHit, str]] = []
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
        candidate_requests.append((hit, parent_node_id))

    if not candidate_requests:
        return []

    batched_parent_chunks = await _batch_load_chunks_by_build_node_pairs(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        pairs=[(hit.chunk.build_uid, parent_node_id) for hit, parent_node_id in candidate_requests],
    )

    online_populated_builds: set[str] = {build_uid for (build_uid, _node_id) in batched_parent_chunks}
    unresolved_builds = list(
        dict.fromkeys(
            hit.chunk.build_uid
            for hit, parent_node_id in candidate_requests
            if (hit.chunk.build_uid, parent_node_id) not in batched_parent_chunks and hit.chunk.build_uid and hit.chunk.build_uid not in online_populated_builds
        ),
    )
    for start in range(0, len(unresolved_builds), _IN_CLAUSE_BATCH_SIZE):
        batch_builds = unresolved_builds[start : start + _IN_CLAUSE_BATCH_SIZE]
        rows = (
            (
                await db.execute(
                    select(KbChunkEvidence.build_uid)
                    .where(
                        KbChunkEvidence.tenant_id == tenant_id,
                        KbChunkEvidence.kb_id == kb_id,
                        KbChunkEvidence.build_uid.in_(batch_builds),
                    )
                    .distinct(),
                )
            )
            .scalars()
            .all()
        )
        for existing_build_uid in rows:
            if existing_build_uid:
                online_populated_builds.add(str(existing_build_uid))

    parent_hits: list[RecallHit] = []
    chunks_cache: dict[tuple[str, str], list[ChunkRecord]] = {}

    for hit, parent_node_id in candidate_requests:
        if len(parent_hits) >= max_extra:
            break
        pair_chunks = batched_parent_chunks.get((hit.chunk.build_uid, parent_node_id))
        parent_chunk: ChunkRecord | None = None
        if pair_chunks is not None:
            parent_chunk = next((chunk for chunk in pair_chunks if chunk.chunk_uid not in existing_chunk_uids), None)
        elif hit.chunk.build_uid in online_populated_builds:
            # 该构建已在 PG kb_chunk_evidences 在线落库；精确 (build_uid, node_id) 未命中说明不存在对应父块，无需回退全表扫描 2000 行
            continue
        else:
            doc_key = (hit.chunk.doc_uid, hit.chunk.build_uid)
            if doc_key not in chunks_cache:
                chunks_cache[doc_key] = await load_build_chunks(
                    db,
                    storage=storage,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=hit.chunk.doc_uid,
                    build_uid=hit.chunk.build_uid,
                    max_chunks=_MAX_FALLBACK_DOC_CHUNKS,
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
        eligible_hop_docs: list[tuple[KbDocument, str]] = []
        for doc in target_docs:
            if doc.doc_uid in visited_doc_uids:
                continue
            eff_build = target_pointer_map.get(doc.doc_uid) or doc.active_build_uid
            if not eff_build or not _is_doc_visible(doc, include_abolished=False, today=today, resolved_build_uid=eff_build):
                continue
            eligible_hop_docs.append((doc, eff_build))

        batched_cites_chunks = await _batch_load_chunks_by_builds(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            build_uids=[eff_build for _, eff_build in eligible_hop_docs],
        )

        for doc, eff_build in eligible_hop_docs:
            if len(cites_hits) >= max_extra:
                break
            if doc.doc_uid in visited_doc_uids:
                continue

            visited_doc_uids.add(doc.doc_uid)
            next_frontier.add(doc.doc_uid)
            visibility_map[doc.doc_uid] = _doc_to_visibility_snapshot(doc, resolved_build_uid=eff_build)

            chunks = batched_cites_chunks.get(eff_build)
            if not chunks:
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


async def _attach_neighbor_and_preamble_context(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    evidence_set: EvidenceSet,
    attach_neighbors: bool = True,
    neighbor_window: int = 1,
    attach_section_preamble: bool = True,
    max_context_tokens_per_hit: int = 240,
) -> EvidenceSet:
    """对最终入选证据执行单次 SQL 批量点查，附着同章节前后邻块与章节导言。"""
    window = max(0, min(int(neighbor_window), 3))
    token_budget = max(0, min(int(max_context_tokens_per_hit), 1024))
    if not evidence_set.hits or not evidence_set.evidences or token_budget <= 0:
        return evidence_set
    if not attach_section_preamble and (not attach_neighbors or window <= 0):
        return evidence_set

    indexes_by_build: dict[str, set[int]] = {}
    nodes_by_build: dict[str, set[str]] = {}
    for hit in evidence_set.hits:
        chunk = hit.chunk
        if not chunk.build_uid:
            continue
        if attach_neighbors and window > 0:
            idx_bucket = indexes_by_build.setdefault(chunk.build_uid, set())
            for delta in range(1, window + 1):
                prev_idx = chunk.chunk_index - delta
                if prev_idx >= 0:
                    idx_bucket.add(prev_idx)
                idx_bucket.add(chunk.chunk_index + delta)
        if attach_section_preamble and chunk.parent_node_id:
            nodes_by_build.setdefault(chunk.build_uid, set()).add(str(chunk.parent_node_id))

    all_builds = sorted(set(indexes_by_build) | set(nodes_by_build))
    build_clauses: list[Any] = []
    for build_uid in all_builds:
        sub_conds: list[Any] = []
        idxs = sorted(indexes_by_build.get(build_uid) or ())
        if idxs:
            sub_conds.append(KbChunkEvidence.chunk_index.in_(idxs))
        nids = sorted(nodes_by_build.get(build_uid) or ())
        if nids:
            sub_conds.append(KbChunkEvidence.node_id.in_(nids))
        if not sub_conds:
            continue
        if len(sub_conds) == 1:
            build_clauses.append(and_(KbChunkEvidence.build_uid == build_uid, sub_conds[0]))
        else:
            build_clauses.append(and_(KbChunkEvidence.build_uid == build_uid, or_(*sub_conds)))

    if not build_clauses:
        return evidence_set

    stmt = (
        select(KbChunkEvidence)
        .where(
            KbChunkEvidence.tenant_id == tenant_id,
            KbChunkEvidence.kb_id == kb_id,
            or_(*build_clauses),
        )
        .order_by(KbChunkEvidence.build_uid.asc(), KbChunkEvidence.chunk_index.asc())
    )
    try:
        rows = list((await db.execute(stmt)).scalars().all())
    except (SQLAlchemyError, OSError) as exc:
        logger.warning(
            f"在线检索邻块与章节导言批量点查失败，优雅降级返回原始证据: {type(exc).__name__}: {exc}",
        )
        return evidence_set

    if not rows:
        return evidence_set

    neighbor_chunks_by_build: dict[str, dict[int, ChunkRecord]] = {}
    preamble_chunks_by_build_node: dict[tuple[str, str], ChunkRecord] = {}
    for row in rows:
        row_chunk = _row_to_chunk_record(row)
        if row_chunk is None:
            continue
        b_uid = row_chunk.build_uid
        if b_uid in indexes_by_build and row_chunk.chunk_index in indexes_by_build[b_uid]:
            neighbor_chunks_by_build.setdefault(b_uid, {}).setdefault(row_chunk.chunk_index, row_chunk)
        if row_chunk.node_id and b_uid in nodes_by_build and row_chunk.node_id in nodes_by_build[b_uid]:
            preamble_chunks_by_build_node.setdefault((b_uid, row_chunk.node_id), row_chunk)

    return attach_neighbor_context_to_evidence_set(
        evidence_set,
        neighbor_chunks_by_build=neighbor_chunks_by_build,
        preamble_chunks_by_build_node=preamble_chunks_by_build_node,
        attach_neighbors=attach_neighbors,
        neighbor_window=window,
        attach_section_preamble=attach_section_preamble,
        max_context_tokens_per_hit=token_budget,
    )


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
) -> tuple[list[float] | None, str | None]:
    """以 P0_ONLINE 优先级生成查询稠密向量，支持非对称查询指令前缀与维度一致性校验（PR14-AC06）。

    当向量接口超时、熔断、异常或返回维度与契约不符时记录降级原因并返回 ``None``，
    使在线检索在方案允许时平滑降级为 Qdrant 稀疏向量与 PG 文号锚点词法召回。
    """
    if model_gateway is None or not model_gateway.base_url.strip():
        return (None, None)

    cleaned_query = query.strip()
    if not cleaned_query:
        return (None, None)

    embedding_input = f"{query_instruction}{cleaned_query}" if query_instruction.strip() else cleaned_query
    online_timeout = min(max(0.05, float(model_gateway.read_timeout_seconds)), 1.5)
    try:
        response = await model_gateway.embeddings(
            payload={
                "model": embedding_model or "embedding-default",
                "input": [embedding_input],
            },
            priority=QoSPriority.P0_ONLINE,
            timeout_seconds=online_timeout,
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


async def resolve_query_dense_vectors_batch(
    *,
    queries: Sequence[str],
    model_gateway: ModelGatewayClient | None,
    embedding_model: str,
    query_instruction: str = "",
    expected_dim: int = DEFAULT_DENSE_VECTOR_DIM,
    max_concurrency: int = 8,
) -> dict[str, tuple[list[float] | None, str | None]]:
    """通过 asyncio.gather 有界并发生成去重查询集合的稠密向量映射。"""
    unique_queries = list(dict.fromkeys(q.strip() for q in queries if q and q.strip()))
    if not unique_queries or model_gateway is None or not model_gateway.base_url.strip():
        return {}
    sem = asyncio.Semaphore(max(1, int(max_concurrency)))

    async def _embed_one(text: str) -> tuple[str, tuple[list[float] | None, str | None]]:
        async with sem:
            res = await _resolve_online_query_dense_vector(
                query=text,
                model_gateway=model_gateway,
                embedding_model=embedding_model,
                query_instruction=query_instruction,
                expected_dim=expected_dim,
            )
            return (text, res)

    pairs = await asyncio.gather(*(_embed_one(q) for q in unique_queries))
    return dict(pairs)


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
    include_advisory_synonyms: bool = False,
    query_facts: dict[str, Any] | None = None,
    storage_client: RustFSClient | None = None,
    vector_store: HybridVectorStore | None = None,
    model_gateway: ModelGatewayClient | None = None,
    settings: BaseConfig | None = None,
    precomputed_query_vector: Sequence[float] | None = None,
    precomputed_embedding_degradation: str | None = None,
) -> dict[str, Any]:
    """执行 Qdrant 单引擎双路检索、PG kb_chunk_evidences 锚点/回读与 O(K) 可见性门控、策略驱动修订置顶与双层引用打包。"""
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

        explicit_embedding_model = str(getattr(cfg, "MODEL_EMBEDDING_NAME", "") or "").strip()
        embedding_dim = max(
            1,
            int(getattr(cfg, "MODEL_EMBEDDING_DIMENSIONS", DEFAULT_DENSE_VECTOR_DIM) or DEFAULT_DENSE_VECTOR_DIM),
        )
        query_instruction = str(getattr(cfg, "MODEL_EMBEDDING_QUERY_INSTRUCTION", "") or "")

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
        explicit_embedding_model = explicit_embedding_model or vector_target.model
        embedding_dim = vector_target.dimensions or embedding_dim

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

        release_version_key = (
            f"id:{release_row.id}:{release_row.update_time.isoformat() if release_row.update_time else ''}"
            if release_row is not None
            else f"default:{hashlib.sha256(json.dumps(profile_definition, sort_keys=True, ensure_ascii=False, default=str).encode('utf-8')).hexdigest()[:16]}"
        )
        compiled = _get_compiled_retrieve_pipeline(
            release_code=release_code,
            release_version_key=release_version_key,
            profile_name=resolved_profile,
            profile_definition=profile_definition,
        )

        normalized_tag_filters = list(tag_filters or [])
        db_lock = asyncio.Lock()
        known_visibility_map: dict[str, DocVisibilitySnapshot] = {}
        rejected_build_uids: set[str] = set()

        async def _run_db_query[T](
            coro_factory: Callable[[], Coroutine[Any, Any, T]],
        ) -> T:
            return await _run_shielded_db_query(db, db_lock, coro_factory)

        async def _visibility_gate_callback(
            hits: list[RecallHit],
        ) -> tuple[list[RecallHit], dict[str, DocVisibilitySnapshot]]:
            verified_hits, verified_snapshots = await _run_db_query(
                lambda: _apply_pg_visibility_gate(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    hits=hits,
                    include_abolished=include_abolished,
                    tag_filters=normalized_tag_filters,
                    today=today,
                ),
            )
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
            pinned_hits = await _run_db_query(
                lambda: _collect_amends_pins(
                    db,
                    storage=_get_storage(),
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    verified_hits=verified_hits,
                    visibility_map=visibility_map,
                    today=today,
                ),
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
            extra_hits = await _run_db_query(
                lambda: _collect_hierarchy_and_ref_walk(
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
                ),
            )
            known_visibility_map.update(visibility_map)
            return extra_hits

        async def _evidence_hydrate_callback(
            point_ids: Sequence[str],
        ) -> dict[str, ChunkRecord]:
            return await _run_db_query(
                lambda: _hydrate_evidences_from_pg(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    point_ids=point_ids,
                ),
            )

        async def _anchor_recall_callback(
            query_plan: QueryPlan,
            limit: int,
            filter_tags: Sequence[str],
            exclude_builds: Sequence[str],
        ) -> list[RecallHit]:
            return await _run_db_query(
                lambda: _recall_anchors_from_pg(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    generation=active_generation,
                    query_plan=query_plan,
                    limit=limit,
                    tag_filters=filter_tags,
                    exclude_build_uids=exclude_builds,
                ),
            )

        async def _concept_recall_port(
            query_plan: QueryPlan,
            expanded_concept_uids: list[str],
            context: dict[str, Any],
        ) -> list[RecallHit]:
            return await _run_db_query(
                lambda: recall_chunks_by_concepts(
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
                ),
            )

        applicability_annotated_hits: list[RecallHit] = []

        async def _applicability_rules_port(
            hits: list[RecallHit],
            context: dict[str, Any],
        ) -> dict[str, list[ClauseApplicabilityRule]]:
            del context
            applicability_annotated_hits.clear()
            applicability_annotated_hits.extend(hits)
            return await _run_db_query(
                lambda: load_applicability_rules_for_hits(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    hits=hits,
                    include_abolished=include_abolished,
                ),
            )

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
        compiled_vocab = await get_compiled_vocabulary(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            inherited_kb_ids=None,
            include_advisory=include_advisory_synonyms,
        )
        db_synonyms = {src: list(dsts) for src, dsts in compiled_vocab.synonym_map.items()}
        if include_advisory_synonyms:
            certified_vocab = await get_compiled_vocabulary(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                inherited_kb_ids=None,
                include_advisory=False,
            )
            certified_terms = _match_certified_terms_from_compiled(certified_vocab, query)
        else:
            certified_terms = _match_certified_terms_from_compiled(compiled_vocab, query)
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
        query_dense_vector: list[float] | None = None
        embedding_degradation: str | None = None
        if has_dense_recall:
            if precomputed_query_vector is not None:
                vec_list = [float(v) for v in precomputed_query_vector]
                if embedding_dim > 0 and len(vec_list) != embedding_dim:
                    embedding_degradation = f"query_embedding_dimension_mismatch:expected={embedding_dim},actual={len(vec_list)}"
                else:
                    query_dense_vector = vec_list
            elif precomputed_embedding_degradation is not None:
                embedding_degradation = precomputed_embedding_degradation
            else:
                query_dense_vector, embedding_degradation = await _resolve_online_query_dense_vector(
                    query=query,
                    model_gateway=active_model_gateway,
                    embedding_model=embedding_model,
                    query_instruction=query_instruction,
                    expected_dim=embedding_dim,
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

        async def _neighbor_context_callback(
            evidence_set: EvidenceSet,
            params: dict[str, Any],
            context: dict[str, Any],
        ) -> EvidenceSet:
            del context
            return await _run_db_query(
                lambda: _attach_neighbor_and_preamble_context(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    evidence_set=evidence_set,
                    attach_neighbors=bool(params.get("attach_neighbors", True)),
                    neighbor_window=int(params.get("neighbor_window", 1)),
                    attach_section_preamble=bool(params.get("attach_section_preamble", True)),
                    max_context_tokens_per_hit=int(params.get("max_context_tokens_per_hit", 240)),
                ),
            )

        handlers = build_retrieve_handlers(
            vector_store=store,
            model_gateway=active_model_gateway,
            reranker_model=reranker_model,
            evidence_hydrate_callback=_evidence_hydrate_callback,
            anchor_recall_callback=_anchor_recall_callback,
            visibility_gate_callback=_visibility_gate_callback,
            amends_callback=_amends_callback,
            hierarchy_ref_walk_callback=_hierarchy_ref_walk_callback,
            neighbor_context_callback=_neighbor_context_callback,
            active_policies=active_policies,
        )
        handlers.update(build_ontology_retrieve_handlers())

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
                visibility_map=visibility_map,
                enforce_current_version=enforce_current_version,
                enforce_source_required=enforce_source_required,
                include_abolished=include_abolished,
                allow_historical=allow_historical,
            )
            packed_set = await _neighbor_context_callback(packed_set, {}, ctx)
            return (packed_set, stage_traces, ctx)

        evidence_set, traces, exec_context = await _execute_once(exclude_builds=None)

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
            "degraded": degraded,
            "degradation_reasons": degradation_reasons,
            "stage_latencies_ms": stage_latencies_ms,
            "validation": dict(evidence_set.validation_summary),
            "visibility_gate_retried": visibility_gate_retried,
            "excluded_stale_builds": excluded_stale_builds_count,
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
        if owns_store and store is not None:
            await store.close()
        if owns_model_gateway and active_model_gateway is not None:
            await active_model_gateway.close()
        if owns_storage and active_storage is not None:
            await active_storage.close()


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
    storage_client: RustFSClient | None = None,
    vector_store: HybridVectorStore | None = None,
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
        storage_client=storage_client,
        vector_store=vector_store,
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
