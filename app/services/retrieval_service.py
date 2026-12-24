# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:30:00
# @Author  : yangyuexiong
# @File    : retrieval_service.py
"""在线混合检索编排、PG 主键可见性门控、策略驱动 AMENDS 置顶与双层引用打包服务。"""

import time
from collections.abc import Callable
from typing import Any

from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.components.builtin import build_retrieve_handlers, ensure_builtin_operators_registered
from app.core.config import BaseConfig, get_config
from app.core.custom_exception import CustomException
from app.core.enums import DocReferenceStatus, DocRelationType, DocumentLifecycleStatus
from app.integrations.opensearch import OpenSearchGateway
from app.models.document import KbDocChunk, KbDocument
from app.models.lineage import KbDocReference
from app.pipelines.compiler import compile_pipeline
from app.pipelines.contracts import ChunkRecord, PipelineStageTrace, QueryPlan, RecallHit
from app.pipelines.executor import execute_pipeline
from app.pipelines.templates import DEFAULT_HYBRID_RETRIEVE_PIPELINE, resolve_pipeline_reference
from app.profiles.policies import POLICY_AMENDS_CO_RECALL
from app.retrieval.citations import pack_dual_citations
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


def _compute_facets(hits: list[RecallHit]) -> dict[str, int]:
    """统计最终命中证据的标签分面分布。"""
    facets: dict[str, int] = {}
    for hit in hits:
        for facet in hit.chunk.tag_facets:
            facets[facet] = facets.get(facet, 0) + 1
    return facets


async def _ensure_active_builds_hydrated(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    include_abolished: bool,
    index_store: HybridChunkIndexStore,
) -> int:
    """检查当前知识库全部可见生效文档，对内存索引缺失的构建自动从 kb_doc_chunks 回填。"""
    allowed_statuses = [DocumentLifecycleStatus.ACTIVE.value]
    if include_abolished:
        allowed_statuses.append(DocumentLifecycleStatus.ABOLISHED.value)

    visible_docs = list(
        (
            await db.execute(
                select(KbDocument).where(
                    KbDocument.tenant_id == tenant_id,
                    KbDocument.kb_id == kb_id,
                    KbDocument.active_version > 0,
                    KbDocument.active_build_uid.is_not(None),
                    KbDocument.lifecycle_status.in_(allowed_statuses),
                ),
            )
        )
        .scalars()
        .all(),
    )
    missing_pairs: list[tuple[str, str]] = []
    for doc in visible_docs:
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
) -> tuple[list[RecallHit], dict[str, KbDocument]]:
    """通过 PG 主键强一致可见性门控过滤已删除、旧构建尾块或未授权历史废止文档。"""
    if not hits:
        return ([], {})

    allowed_statuses = {DocumentLifecycleStatus.ACTIVE.value}
    if include_abolished:
        allowed_statuses.add(DocumentLifecycleStatus.ABOLISHED.value)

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
    verified_docs: dict[str, KbDocument] = {}
    for hit in hits:
        doc = doc_map.get(hit.chunk.doc_uid)
        if doc is None:
            continue
        if doc.active_version != hit.chunk.doc_version or doc.active_build_uid != hit.chunk.build_uid:
            continue
        if doc.lifecycle_status not in allowed_statuses:
            continue
        if not _matches_tag_filters(hit.chunk.tag_facets, tag_filters):
            continue
        verified_hits.append(hit)
        verified_docs[doc.doc_uid] = doc

    return (verified_hits, verified_docs)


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
    verified_docs: dict[str, KbDocument],
    index_store: HybridChunkIndexStore,
) -> tuple[list[RecallHit], set[str]]:
    """检索指向已验证命中文档的活跃 AMENDS 修订文档，并构造强制置顶命中项。"""
    if not verified_docs:
        return ([], set())

    verified_doc_uids = set(verified_docs.keys())
    verified_std_keys = {doc.std_series_key for doc in verified_docs.values() if doc.std_series_key}

    conditions: list[Any] = [KbDocReference.dst_doc_uid.in_(verified_doc_uids)]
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
        return ([], set())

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
    amend_doc_map = {doc.doc_uid: doc for doc in amend_docs if doc.active_build_uid}
    if not amend_doc_map:
        return ([], set())

    std_key_to_doc_uid = {doc.std_series_key: doc.doc_uid for doc in verified_docs.values() if doc.std_series_key}
    base_score = max((hit.score for hit in verified_hits), default=1.0)
    existing_by_doc: dict[str, RecallHit] = {}
    for hit in verified_hits:
        existing_by_doc.setdefault(hit.chunk.doc_uid, hit)

    pinned_hits: list[RecallHit] = []
    pinned_chunk_uids: set[str] = set()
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

        pinned_chunk_uids.add(chosen_chunk.chunk_uid)
        pinned_hits.append(
            RecallHit(
                chunk=chosen_chunk,
                score=round(base_score + 0.05, 6),
                channel="amends_pin",
                rank=len(pinned_hits) + 1,
                protected=True,
                is_amendment=True,
                amendment_of_doc_uid=target_doc_uid,
                is_ref_walk=False,
                channel_scores={
                    "amends_pin": round(base_score + 0.05, 6),
                },
            ),
        )

    return (pinned_hits, pinned_chunk_uids)


async def _collect_cites_ref_walk(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    verified_docs: dict[str, KbDocument],
    existing_chunk_uids: set[str],
    index_store: HybridChunkIndexStore,
    max_extra: int,
) -> list[RecallHit]:
    """执行 1-hop CITES 引用图扩展补召回。"""
    if max_extra <= 0 or not verified_docs:
        return []

    cite_refs = list(
        (
            await db.execute(
                select(KbDocReference).where(
                    KbDocReference.tenant_id == tenant_id,
                    KbDocReference.kb_id == kb_id,
                    KbDocReference.src_doc_uid.in_(set(verified_docs.keys())),
                    KbDocReference.rel_type == DocRelationType.CITES.value,
                    KbDocReference.ref_status == DocReferenceStatus.ACTIVE.value,
                    KbDocReference.dst_doc_uid.is_not(None),
                ),
            )
        )
        .scalars()
        .all(),
    )
    target_uids = {ref.dst_doc_uid for ref in cite_refs if ref.dst_doc_uid and ref.dst_doc_uid not in verified_docs}
    if not target_uids:
        return []

    target_docs = list(
        (
            await db.execute(
                select(KbDocument).where(
                    KbDocument.tenant_id == tenant_id,
                    KbDocument.kb_id == kb_id,
                    KbDocument.doc_uid.in_(target_uids),
                    KbDocument.lifecycle_status == DocumentLifecycleStatus.ACTIVE.value,
                ),
            )
        )
        .scalars()
        .all(),
    )

    ref_hits: list[RecallHit] = []
    for doc in target_docs:
        if len(ref_hits) >= max_extra or not doc.active_build_uid:
            break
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
        chosen = chunks[0]
        if chosen.chunk_uid in existing_chunk_uids:
            continue
        existing_chunk_uids.add(chosen.chunk_uid)
        ref_hits.append(
            RecallHit(
                chunk=chosen,
                score=0.25,
                channel="ref_walk",
                rank=0,
                protected=False,
                is_amendment=False,
                amendment_of_doc_uid=None,
                is_ref_walk=True,
                channel_scores={
                    "ref_walk": 0.25,
                },
            ),
        )
    return ref_hits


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
        settings: 可选应用配置实例。

    Returns:
        包含 evidences、facets、_meta 及可选 trace 的检索结果字典。

    Raises:
        CustomException: 未获历史模式授权却请求废止文档时抛出 403 异常。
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

    try:
        if gateway is None:
            await _ensure_active_builds_hydrated(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                include_abolished=include_abolished,
                index_store=index_store,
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

        ensure_builtin_operators_registered()
        compiled = compile_pipeline(resolve_pipeline_reference(profile_definition, expected_kind="retrieve"))

        raw_handlers = dict(
            build_retrieve_handlers(
                index_store,
                opensearch_gateway=gateway,
            ),
        )
        captured_plan: list[QueryPlan] = []
        captured_hits: list[RecallHit] = []

        if "query.analyze@1.0.0" in raw_handlers:
            orig_analyze: Callable[..., Any] = raw_handlers["query.analyze@1.0.0"]

            def _wrapped_analyze(node_input: Any, params: dict[str, Any], ctx: dict[str, Any]) -> Any:
                """捕获查询分析产出的 QueryPlan 以便输出路由意图。"""
                plan = orig_analyze(node_input, params, ctx)
                if isinstance(plan, QueryPlan):
                    captured_plan.append(plan)
                return plan

            raw_handlers["query.analyze@1.0.0"] = _wrapped_analyze

        if "evidence.pack@1.0.0" in raw_handlers:
            orig_pack: Callable[..., Any] = raw_handlers["evidence.pack@1.0.0"]

            def _wrapped_pack(node_input: Any, params: dict[str, Any], ctx: dict[str, Any]) -> Any:
                """捕获打包前的候选 RecallHit 列表以便执行 PG 可见性门控与修订置顶。"""
                if isinstance(node_input, list):
                    captured_hits.extend(item for item in node_input if isinstance(item, RecallHit))
                return orig_pack(node_input, params, ctx)

            raw_handlers["evidence.pack@1.0.0"] = _wrapped_pack

        exec_context: dict[str, Any] = {
            "tenant_id": tenant_id,
            "kb_id": kb_id,
            "top_k": max(top_k * 2, 16),
            "tag_filters": list(tag_filters or []),
            "store": index_store,
        }
        raw_output, traces = await execute_pipeline(
            compiled=compiled,
            initial_input=query,
            handlers=raw_handlers,
            context=exec_context,
        )

        candidate_hits: list[RecallHit]
        if captured_hits:
            candidate_hits = captured_hits
        elif isinstance(raw_output, list):
            candidate_hits = [item for item in raw_output if isinstance(item, RecallHit)]
        else:
            candidate_hits = []

        gate_started = time.perf_counter()
        verified_hits, verified_docs = await _apply_pg_visibility_gate(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            hits=candidate_hits,
            include_abolished=include_abolished,
            tag_filters=list(tag_filters or []),
        )
        traces.append(
            PipelineStageTrace(
                node_id="pg_visibility_gate",
                op="gate.pg_visibility@1.0.0",
                duration_ms=round((time.perf_counter() - gate_started) * 1000.0, 3),
                status="ok",
                detail={
                    "input_count": len(candidate_hits),
                    "verified_count": len(verified_hits),
                    "include_abolished": include_abolished,
                },
            ),
        )

        policies = release.definition_json.get("policies", [])
        amends_enabled = isinstance(policies, list) and POLICY_AMENDS_CO_RECALL in policies

        amends_started = time.perf_counter()
        pinned_hits: list[RecallHit] = []
        pinned_chunk_uids: set[str] = set()
        if amends_enabled:
            pinned_hits, pinned_chunk_uids = await _collect_amends_pins(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                verified_hits=verified_hits,
                verified_docs=verified_docs,
                index_store=index_store,
            )
        traces.append(
            PipelineStageTrace(
                node_id="amends_co_recall",
                op="policy.amends_co_recall@1.0.0",
                duration_ms=round((time.perf_counter() - amends_started) * 1000.0, 3),
                status="ok" if amends_enabled else "skipped",
                detail={
                    "enabled": amends_enabled,
                    "pinned_count": len(pinned_hits),
                },
            ),
        )

        remaining_verified = [hit for hit in verified_hits if hit.chunk.chunk_uid not in pinned_chunk_uids]
        combined_hits: list[RecallHit] = [*pinned_hits, *remaining_verified]

        existing_chunk_uids = {hit.chunk.chunk_uid for hit in combined_hits}
        ref_walk_hits = await _collect_cites_ref_walk(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            verified_docs=verified_docs,
            existing_chunk_uids=existing_chunk_uids,
            index_store=index_store,
            max_extra=max(0, top_k - len(combined_hits)),
        )
        if ref_walk_hits:
            combined_hits.extend(ref_walk_hits)

        final_hits = combined_hits[:top_k]
        packed = pack_dual_citations(final_hits, top_k=top_k)
        meta_payload = dict(
            packed.get(
                "_meta",
                {
                    "citations": [],
                },
            ),
        )
        meta_payload["retrieval_backend"] = "opensearch" if gateway is not None else "local_hybrid_store"

        facets = _compute_facets(final_hits)
        intent = captured_plan[0].intent if captured_plan else "StandardHybrid"

        response: dict[str, Any] = {
            "query": query,
            "profile": resolved_profile,
            "release_code": binding.active_release_code,
            "intent": intent,
            "evidences": packed.get("evidences", []),
            "facets": facets,
            "_meta": meta_payload,
        }
        if debug_trace:
            response["trace"] = {
                "stages": [
                    {
                        "node_id": stage.node_id,
                        "op": stage.op,
                        "duration_ms": stage.duration_ms,
                        "status": stage.status,
                        "detail": stage.detail,
                    }
                    for stage in traces
                ],
            }
        return response
    finally:
        if owns_gateway and gateway is not None:
            await gateway.close()
