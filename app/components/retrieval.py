# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 23:06:00
# @Author  : yangyuexiong
# @File    : retrieval.py
"""版本化在线检索算子规格与可执行处理句柄集合（15 个标准检索算子，Qdrant 单引擎 + PG 在线证据）。"""

import asyncio
import contextlib
import threading
from collections.abc import Awaitable, Callable, Collection
from typing import Any

from loguru import logger

from app.core.custom_exception import CustomException
from app.core.executor import run_in_sync_executor
from app.integrations.model_gateway import ModelGatewayClient
from app.integrations.vector_store import (
    DEFAULT_DENSE_VECTOR_DIM,
    HybridVectorStore,
    VectorCollectionTarget,
)
from app.pipelines.contracts import ChunkRecord, DocVisibilitySnapshot, EvidenceSet, QueryPlan, RecallHit
from app.pipelines.registry import OperatorResourceBudget, OperatorSpec
from app.profiles.policies import (
    POLICY_AMENDS_CO_RECALL,
    POLICY_CURRENT_VERSION,
    POLICY_SOURCE_REQUIRED,
)
from app.retrieval.citations import validate_and_pack_evidence
from app.retrieval.fusion_dpp import fuse_adaptive_dbsf, fuse_rrf, rerank_cholesky_dpp
from app.retrieval.hybrid_recall import (
    AnchorRecallCallback,
    EvidenceHydrateCallback,
    materialize_channel_hits,
    run_hybrid_vector_batch_search,
)
from app.retrieval.query_ops import analyze_query, route_query_intent
from app.retrieval.rerank_multihop import (
    extract_high_idf_expansion_terms,
    rerank_cross_encoder,
    rerank_mmr,
    should_trigger_stat_multihop,
)

_DIVERSITY_CPU_LOCK = threading.Lock()

VisibilityGateCallback = Callable[
    [list[RecallHit]],
    Awaitable[tuple[list[RecallHit], dict[str, DocVisibilitySnapshot]]],
]
AmendsCoRecallCallback = Callable[
    [list[RecallHit], dict[str, DocVisibilitySnapshot]],
    Awaitable[list[RecallHit]],
]
HierarchyRefWalkCallback = Callable[
    [list[RecallHit], dict[str, DocVisibilitySnapshot], int, int, bool],
    Awaitable[list[RecallHit]],
]
NeighborContextCallback = Callable[
    [EvidenceSet, dict[str, Any], dict[str, Any]],
    Awaitable[EvidenceSet],
]

_DEFAULT_ACTIVE_POLICIES: frozenset[str] = frozenset(
    {
        POLICY_CURRENT_VERSION,
        POLICY_SOURCE_REQUIRED,
        POLICY_AMENDS_CO_RECALL,
    },
)
_VALID_INTENTS: list[str] = [
    "ExactAnchor",
    "TabularQuery",
    "DeepMultiHop",
    "StandardHybrid",
]


RETRIEVAL_OPERATOR_SPECS: tuple[OperatorSpec, ...] = (
    OperatorSpec(
        op_id="query.analyze@1.0.0",
        kind="retrieve",
        input_types=("query/v1",),
        output_type="query_plan/v1",
        description="解析查询文号、条款、年份与受控同义词扩展",
        default_params={},
        allowed_params=(),
        param_schema={},
        failure_semantics="fail_fast",
        required_capabilities=(),
        resource_budget=OperatorResourceBudget(
            default_timeout_ms=2_000,
            max_timeout_ms=10_000,
            max_concurrency=16,
        ),
    ),
    OperatorSpec(
        op_id="query.route@1.0.0",
        kind="retrieve",
        input_types=("query_plan/v1",),
        output_type="query_plan/v1",
        description="零 LLM 四级查询意图路由（支持显式意图覆盖）",
        default_params={},
        allowed_params=("override_intent",),
        param_schema={
            "override_intent": {
                "type": "str",
                "enum": _VALID_INTENTS,
            },
        },
        failure_semantics="fail_fast",
        required_capabilities=(),
        resource_budget=OperatorResourceBudget(
            default_timeout_ms=1_000,
            max_timeout_ms=5_000,
            max_concurrency=16,
        ),
    ),
    OperatorSpec(
        op_id="recall.bm25@1.0.0",
        kind="retrieve",
        input_types=("query_plan/v1",),
        output_type="ranked_list/v1",
        description="基于 Qdrant 原生 IDF 稀疏向量的中文单双字、同义词与标题拼音词法召回",
        default_params={
            "limit": 60,
        },
        allowed_params=("limit",),
        param_schema={
            "limit": {
                "type": "int",
                "min": 1,
                "max": 500,
            },
        },
        failure_semantics="fail_fast",
        required_capabilities=("vector_store",),
        resource_budget=OperatorResourceBudget(
            default_timeout_ms=3_000,
            max_timeout_ms=15_000,
            max_concurrency=16,
        ),
    ),
    OperatorSpec(
        op_id="recall.dense@1.0.0",
        kind="retrieve",
        input_types=("query_plan/v1",),
        output_type="ranked_list/v1",
        description="基于 Qdrant 多租户局部子图 HNSW 的稠密向量语义召回",
        default_params={
            "limit": 60,
        },
        allowed_params=(
            "limit",
            "model",
            "dimensions",
        ),
        param_schema={
            "limit": {
                "type": "int",
                "min": 1,
                "max": 500,
            },
            "model": {
                "type": "str",
            },
            "dimensions": {
                "type": "int",
                "min": 1,
                "max": 8192,
            },
        },
        failure_semantics="degrade_or_skip",
        required_capabilities=("vector_store", "embedding"),
        resource_budget=OperatorResourceBudget(
            default_timeout_ms=3_000,
            max_timeout_ms=15_000,
            max_concurrency=16,
        ),
    ),
    OperatorSpec(
        op_id="recall.anchor@1.0.0",
        kind="retrieve",
        input_types=("query_plan/v1",),
        output_type="ranked_list/v1",
        description="基于 PostgreSQL kb_chunk_evidences 索引的精确文号与条款号锚点保送召回",
        default_params={
            "limit": 20,
        },
        allowed_params=("limit",),
        param_schema={
            "limit": {
                "type": "int",
                "min": 1,
                "max": 100,
            },
        },
        failure_semantics="degrade_or_skip",
        required_capabilities=("pg_visibility",),
        resource_budget=OperatorResourceBudget(
            default_timeout_ms=2_000,
            max_timeout_ms=10_000,
            max_concurrency=16,
        ),
    ),
    OperatorSpec(
        op_id="gate.pg_visibility@1.0.0",
        kind="retrieve",
        input_types=("ranked_list/v1",),
        output_type="ranked_list/v1",
        description="PG 主键强一致可见性门控（fail-closed，校验生效版本、构建与生命周期状态）",
        default_params={
            "deduplicate": True,
        },
        allowed_params=("deduplicate",),
        param_schema={
            "deduplicate": {
                "type": "bool",
            },
        },
        failure_semantics="fail_closed",
        required_capabilities=("pg_visibility",),
        resource_budget=OperatorResourceBudget(
            default_timeout_ms=2_000,
            max_timeout_ms=10_000,
            max_concurrency=16,
        ),
    ),
    OperatorSpec(
        op_id="fusion.rrf@1.0.0",
        kind="retrieve",
        input_types=("ranked_list/v1",),
        output_type="ranked_list/v1",
        description="倒数排名融合（RRF）",
        default_params={
            "k": 60,
        },
        allowed_params=("k",),
        param_schema={
            "k": {
                "type": "int",
                "min": 1,
                "max": 500,
            },
        },
        failure_semantics="fail_fast",
        required_capabilities=(),
        resource_budget=OperatorResourceBudget(
            default_timeout_ms=2_000,
            max_timeout_ms=10_000,
            max_concurrency=16,
        ),
    ),
    OperatorSpec(
        op_id="fusion.dbsf@1.0.0",
        kind="retrieve",
        input_types=("ranked_list/v1",),
        output_type="ranked_list/v1",
        description="自适应 DBSF 3-Sigma 归一化 + QuDAR 动态加权融合",
        default_params={
            "k": 60,
        },
        allowed_params=("k",),
        param_schema={
            "k": {
                "type": "int",
                "min": 1,
                "max": 500,
            },
        },
        failure_semantics="degrade_or_fallback",
        required_capabilities=(),
        resource_budget=OperatorResourceBudget(
            default_timeout_ms=2_000,
            max_timeout_ms=10_000,
            max_concurrency=16,
        ),
    ),
    OperatorSpec(
        op_id="policy.amends_co_recall@1.0.0",
        kind="retrieve",
        input_types=("ranked_list/v1",),
        output_type="ranked_list/v1",
        description="策略驱动的 AMENDS 修订文档强制联带置顶算子",
        default_params={
            "enabled": True,
        },
        allowed_params=("enabled",),
        param_schema={
            "enabled": {
                "type": "bool",
            },
        },
        failure_semantics="degrade_or_fallback",
        required_capabilities=("lineage",),
        resource_budget=OperatorResourceBudget(
            default_timeout_ms=2_000,
            max_timeout_ms=10_000,
            max_concurrency=16,
        ),
    ),
    OperatorSpec(
        op_id="graph.hierarchy_ref_walk@1.0.0",
        kind="retrieve",
        input_types=("ranked_list/v1",),
        output_type="ranked_list/v1",
        description="父级章节前导块回补与 1-2 跳 CITES 跨文档引用图扩展算子",
        default_params={
            "max_hops": 1,
            "max_extra": 4,
            "expand_parent": True,
        },
        allowed_params=(
            "max_hops",
            "max_extra",
            "expand_parent",
        ),
        param_schema={
            "max_hops": {
                "type": "int",
                "min": 1,
                "max": 2,
            },
            "max_extra": {
                "type": "int",
                "min": 0,
                "max": 20,
            },
            "expand_parent": {
                "type": "bool",
            },
        },
        failure_semantics="degrade_or_fallback",
        required_capabilities=("lineage",),
        resource_budget=OperatorResourceBudget(
            default_timeout_ms=2_000,
            max_timeout_ms=10_000,
            max_concurrency=16,
        ),
    ),
    OperatorSpec(
        op_id="recall.stat_multihop@1.0.0",
        kind="retrieve",
        input_types=("ranked_list/v1",),
        output_type="ranked_list/v1",
        description="统计高 IDF 伪相关反馈二跳词法补召回（支持可见性二次门控）",
        default_params={
            "max_terms": 4,
            "limit": 20,
            "confidence_threshold": 0.55,
            "force": False,
        },
        allowed_params=(
            "max_terms",
            "limit",
            "confidence_threshold",
            "force",
        ),
        param_schema={
            "max_terms": {
                "type": "int",
                "min": 1,
                "max": 8,
            },
            "limit": {
                "type": "int",
                "min": 1,
                "max": 100,
            },
            "confidence_threshold": {
                "type": "float",
                "min": 0.0,
                "max": 1.0,
            },
            "force": {
                "type": "bool",
            },
        },
        failure_semantics="degrade_or_fallback",
        required_capabilities=(),
        resource_budget=OperatorResourceBudget(
            default_timeout_ms=2_000,
            max_timeout_ms=10_000,
            max_concurrency=16,
        ),
    ),
    OperatorSpec(
        op_id="rank.cross_encoder@1.0.0",
        kind="retrieve",
        input_types=(
            "query_plan/v1",
            "ranked_list/v1",
        ),
        output_type="ranked_list/v1",
        description="交叉编码精排算子（450ms 默认预算，支持模型网关精排与超时回退）",
        default_params={
            "limit": 50,
            "model": "",
        },
        allowed_params=(
            "limit",
            "model",
        ),
        param_schema={
            "limit": {
                "type": "int",
                "min": 1,
                "max": 200,
            },
            "model": {
                "type": "str",
            },
        },
        failure_semantics="degrade_or_fallback",
        required_capabilities=("reranker",),
        resource_budget=OperatorResourceBudget(
            default_timeout_ms=450,
            max_timeout_ms=5_000,
            max_concurrency=16,
        ),
    ),
    OperatorSpec(
        op_id="rank.dpp@1.0.0",
        kind="retrieve",
        input_types=("ranked_list/v1",),
        output_type="ranked_list/v1",
        description="贪心 Cholesky DPP 多样性重排（保护锚点与修订项）",
        default_params={
            "top_k": 16,
            "relevance_weight": 0.75,
        },
        allowed_params=(
            "top_k",
            "relevance_weight",
        ),
        param_schema={
            "top_k": {
                "type": "int",
                "min": 1,
                "max": 100,
            },
            "relevance_weight": {
                "type": "float",
                "min": 0.1,
                "max": 1.0,
            },
        },
        failure_semantics="degrade_or_fallback",
        required_capabilities=(),
        resource_budget=OperatorResourceBudget(
            default_timeout_ms=450,
            max_timeout_ms=5_000,
            max_concurrency=16,
        ),
    ),
    OperatorSpec(
        op_id="rank.mmr@1.0.0",
        kind="retrieve",
        input_types=("ranked_list/v1",),
        output_type="ranked_list/v1",
        description="最大边际相关性（MMR）多样性重排（保护锚点与修订项）",
        default_params={
            "top_k": 16,
            "lambda_mult": 0.75,
        },
        allowed_params=(
            "top_k",
            "lambda_mult",
        ),
        param_schema={
            "top_k": {
                "type": "int",
                "min": 1,
                "max": 100,
            },
            "lambda_mult": {
                "type": "float",
                "min": 0.1,
                "max": 1.0,
            },
        },
        failure_semantics="degrade_or_fallback",
        required_capabilities=(),
        resource_budget=OperatorResourceBudget(
            default_timeout_ms=450,
            max_timeout_ms=5_000,
            max_concurrency=16,
        ),
    ),
    OperatorSpec(
        op_id="evidence.pack@1.0.0",
        kind="retrieve",
        input_types=("ranked_list/v1",),
        output_type="evidence_set/v1",
        description="双通道短锚点证据、现行版本与溯源策略复核、邻块与章节导言附着及 Token 预算装配",
        default_params={
            "top_k": 8,
            "max_tokens": 3_500,
            "attach_neighbors": True,
            "neighbor_window": 1,
            "attach_section_preamble": True,
            "max_context_tokens_per_hit": 240,
        },
        allowed_params=(
            "top_k",
            "max_tokens",
            "attach_neighbors",
            "neighbor_window",
            "attach_section_preamble",
            "max_context_tokens_per_hit",
        ),
        param_schema={
            "top_k": {
                "type": "int",
                "min": 1,
                "max": 50,
            },
            "max_tokens": {
                "type": "int",
                "min": 128,
                "max": 32_000,
            },
            "attach_neighbors": {
                "type": "bool",
            },
            "neighbor_window": {
                "type": "int",
                "min": 0,
                "max": 3,
            },
            "attach_section_preamble": {
                "type": "bool",
            },
            "max_context_tokens_per_hit": {
                "type": "int",
                "min": 0,
                "max": 1024,
            },
        },
        failure_semantics="fail_fast",
        required_capabilities=(),
        resource_budget=OperatorResourceBudget(
            default_timeout_ms=2_000,
            max_timeout_ms=10_000,
            max_concurrency=16,
        ),
    ),
)


def _normalize_ranked_lists(node_input: Any) -> list[list[RecallHit]]:
    """将上游单路或多路召回输出统一规整为二维命中列表。"""
    if not isinstance(node_input, list) or not node_input:
        return []
    if all(isinstance(item, RecallHit) for item in node_input):
        return [list(node_input)]
    return [[item for item in branch if isinstance(item, RecallHit)] for branch in node_input if isinstance(branch, list)]


def _flatten_ranked_hits(node_input: Any) -> list[RecallHit]:
    """将单路或多路命中输入展平为一维 RecallHit 列表。"""
    if not isinstance(node_input, list) or not node_input:
        return []
    if all(isinstance(item, RecallHit) for item in node_input):
        return list(node_input)
    flattened: list[RecallHit] = []
    for item in node_input:
        if isinstance(item, RecallHit):
            flattened.append(item)
        elif isinstance(item, list):
            flattened.extend(sub for sub in item if isinstance(sub, RecallHit))
    return flattened


def _hit_dedup_key(hit: RecallHit) -> tuple[str, str, int, str, str]:
    """构造候选命中去重复合主键。"""
    chunk = hit.chunk
    return (
        chunk.kb_id,
        chunk.doc_uid,
        chunk.doc_version,
        chunk.build_uid,
        chunk.chunk_uid,
    )


def _deduplicate_hits(hits: list[RecallHit]) -> list[RecallHit]:
    """按切块主键保序去重，并合并保护标记、修订标记与多通道分数。"""
    seen: dict[tuple[str, str, int, str, str], RecallHit] = {}
    ordered: list[RecallHit] = []
    for hit in hits:
        key = _hit_dedup_key(hit)
        existing = seen.get(key)
        if existing is None:
            seen[key] = hit
            ordered.append(hit)
            continue
        existing.protected = existing.protected or hit.protected
        existing.is_amendment = existing.is_amendment or hit.is_amendment
        if existing.amendment_of_doc_uid is None and hit.amendment_of_doc_uid is not None:
            existing.amendment_of_doc_uid = hit.amendment_of_doc_uid
        existing.is_ref_walk = existing.is_ref_walk or hit.is_ref_walk
        if hit.score > existing.score:
            existing.score = hit.score
        if hit.channel_scores:
            existing.channel_scores.update(hit.channel_scores)
        elif hit.channel:
            existing.channel_scores[hit.channel] = hit.score
    for idx, hit in enumerate(ordered, start=1):
        hit.rank = idx
    return ordered


def _record_degradation(context: dict[str, Any], reason: str) -> None:
    """将去重后的降级原因追加至执行上下文列表。"""
    reasons = context.setdefault("_degradation_reasons", [])
    if isinstance(reasons, list) and reason not in reasons:
        reasons.append(reason)


def _resolve_active_policies(
    active_policies: Collection[str] | None,
    context: dict[str, Any],
) -> frozenset[str]:
    """解析当前检索生效策略集合，默认启用现行版本、强制溯源与修订联带策略。"""
    if active_policies is not None:
        return frozenset(str(policy) for policy in active_policies)
    context_policies = context.get("active_policies")
    if isinstance(context_policies, list | tuple | set | frozenset):
        return frozenset(str(policy) for policy in context_policies)
    return _DEFAULT_ACTIVE_POLICIES


def _resolve_dense_vector(
    context: dict[str, Any],
    query_plan: QueryPlan,
) -> list[float] | None:
    """提取可用于 Qdrant 稠密检索的浮点向量。"""
    candidate = context.get("query_vector")
    if candidate is None:
        candidate = query_plan.query_vector
    if isinstance(candidate, list) and all(isinstance(val, int | float) and not isinstance(val, bool) for val in candidate):
        return [float(val) for val in candidate]
    return None


def _resolve_overfetch_limit(
    params: dict[str, Any],
    context: dict[str, Any],
    *,
    default_limit: int,
    max_limit: int = 500,
) -> int:
    """结合 top_k 与 2× 过召回系数计算单次混合召回上限。"""
    requested = int(params.get("limit", default_limit))
    top_k_hint = int(context.get("top_k", 0) or 0)
    multiplier = max(1, int(context.get("recall_overfetch_multiplier", 2)))
    return min(max(requested, top_k_hint * multiplier), max_limit)


def _get_mutable_visibility_map(context: dict[str, Any]) -> dict[str, DocVisibilitySnapshot]:
    """获取并保持上下文中的共享可见性快照字典，便于下游回调增量补充新文档快照。"""
    existing = context.get("_visibility_map")
    if isinstance(existing, dict):
        return existing
    created: dict[str, DocVisibilitySnapshot] = {}
    context["_visibility_map"] = created
    return created


def build_retrieve_handlers(
    vector_store: HybridVectorStore | None = None,
    *,
    model_gateway: ModelGatewayClient | None = None,
    reranker_model: str = "",
    evidence_hydrate_callback: EvidenceHydrateCallback | None = None,
    anchor_recall_callback: AnchorRecallCallback | None = None,
    visibility_gate_callback: VisibilityGateCallback | None = None,
    amends_callback: AmendsCoRecallCallback | None = None,
    hierarchy_ref_walk_callback: HierarchyRefWalkCallback | None = None,
    neighbor_context_callback: NeighborContextCallback | None = None,
    active_policies: Collection[str] | None = None,
) -> dict[str, Callable[..., Any]]:
    """构造在线检索流水线全部 15 个内置算子的可执行处理函数映射表（Qdrant 单引擎 + PG 在线证据）。"""

    def _require_vector_store() -> HybridVectorStore:
        if vector_store is None:
            raise CustomException(
                status_code=503,
                detail="Qdrant 混合检索引擎未配置，拒绝执行检索",
                custom_code=50310,
                data={"fail_closed": True, "error_code": "VECTOR_STORE_UNAVAILABLE"},
            )
        return vector_store

    def _resolve_target(context: dict[str, Any]) -> VectorCollectionTarget:
        existing = context.get("vector_target")
        if isinstance(existing, VectorCollectionTarget):
            return existing
        raw_gen = context.get("active_generation")
        gen = int(raw_gen) if isinstance(raw_gen, int) and not isinstance(raw_gen, bool) and raw_gen >= 1 else 1
        raw_dim = context.get("embedding_dim")
        dim = int(raw_dim) if isinstance(raw_dim, int) and not isinstance(raw_dim, bool) and raw_dim > 0 else DEFAULT_DENSE_VECTOR_DIM
        return VectorCollectionTarget(
            tenant_id=str(context["tenant_id"]),
            kb_id=str(context["kb_id"]),
            generation=gen,
            dimensions=dim,
            model=str(context.get("embedding_model") or "embedding-default"),
            allow_lexical_fallback=bool(context.get("_allow_lexical_fallback", True)),
        )

    async def _hydrate_point_ids(point_ids: list[str], context: dict[str, Any]) -> dict[str, ChunkRecord]:
        if not point_ids:
            return {}
        if evidence_hydrate_callback is not None:
            return await evidence_hydrate_callback(point_ids)
        fallback_cb = context.get("_evidence_hydrate_callback")
        if callable(fallback_cb):
            return await fallback_cb(point_ids)
        return {}

    async def _execute_coalesced_hybrid_batch(
        node_input: QueryPlan,
        limit: int,
        context: dict[str, Any],
        *,
        need_dense: bool,
        need_sparse: bool,
    ) -> tuple[list[RecallHit], list[RecallHit]]:
        """将并发执行的稠密与稀疏召回合并为单次 Qdrant 批查 + 单次 PG 证据批取。"""
        store = _require_vector_store()
        target = _resolve_target(context)
        tag_filters = list(context.get("tag_filters") or [])
        exclude_build_uids = list(context.get("_exclude_build_uids") or [])
        query_vector = _resolve_dense_vector(context, node_input)

        coalesce_enabled = bool(context.get("_coalesce_hybrid_batch", False))
        batch_key = "_hybrid_batch_task"

        async def _run_batch(run_dense: bool, run_sparse: bool, batch_limit: int) -> tuple[list[RecallHit], list[RecallHit]]:
            dense_vec = query_vector if (run_dense and query_vector is not None) else None
            try:
                batch_res = await run_hybrid_vector_batch_search(
                    store,
                    target=target,
                    query_plan=node_input,
                    dense_vector=dense_vec,
                    include_sparse=run_sparse,
                    limit=batch_limit,
                    tag_filters=tag_filters,
                    exclude_build_uids=exclude_build_uids,
                )
            except CustomException:
                raise
            except Exception as exc:
                raise CustomException(
                    status_code=503,
                    detail=f"Qdrant 混合检索引擎不可用: {type(exc).__name__}",
                    custom_code=50310,
                    data={"fail_closed": True, "error_code": "VECTOR_STORE_UNAVAILABLE"},
                ) from exc

            ordered_ids: list[str] = []
            seen: set[str] = set()
            for pid, _ in (*batch_res.sparse_hits, *batch_res.dense_hits):
                if pid not in seen:
                    seen.add(pid)
                    ordered_ids.append(pid)
            hydrated = await _hydrate_point_ids(ordered_ids, context)
            sparse_hits = materialize_channel_hits(batch_res.sparse_hits, hydrated, channel="bm25", limit=batch_limit)
            dense_hits = materialize_channel_hits(batch_res.dense_hits, hydrated, channel="dense", limit=batch_limit)
            return (sparse_hits, dense_hits)

        if coalesce_enabled:
            entry = context.get(batch_key)
            if not isinstance(entry, dict) or not isinstance(entry.get("task"), asyncio.Task) or entry["task"].cancelled():
                shared_limit = max(limit, int(context.get("_coalesce_hybrid_limit") or limit))
                task: asyncio.Task[tuple[list[RecallHit], list[RecallHit]]] = asyncio.create_task(
                    _run_batch(
                        run_dense=bool(context.get("_has_dense_recall", True)),
                        run_sparse=bool(context.get("_has_sparse_recall", True)),
                        batch_limit=shared_limit,
                    ),
                )
                entry = {"task": task, "waiters": 0}
                context[batch_key] = entry
            else:
                task = entry["task"]

            entry["waiters"] = int(entry.get("waiters", 0)) + 1
            decremented = False
            try:
                result = await asyncio.shield(task)
                entry["waiters"] = int(entry.get("waiters", 0)) - 1
                decremented = True
                return result
            except asyncio.CancelledError:
                entry["waiters"] = int(entry.get("waiters", 0)) - 1
                decremented = True
                if entry["waiters"] <= 0 and not task.done():
                    task.cancel()
                    with contextlib.suppress(BaseException):
                        await task
                    if context.get(batch_key) is entry:
                        context.pop(batch_key, None)
                raise
            finally:
                if not decremented:
                    entry["waiters"] = int(entry.get("waiters", 0)) - 1

        return await _run_batch(run_dense=need_dense, run_sparse=need_sparse, batch_limit=limit)

    def _handle_query_analyze(
        node_input: Any,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> QueryPlan:
        """执行在线查询解析并写入上下文共享的 QueryPlan。"""
        del params
        plan = node_input if isinstance(node_input, QueryPlan) else analyze_query(raw_query=str(node_input), synonyms=context.get("synonyms"))
        if plan.query_vector is None and context.get("query_vector") is not None:
            plan.query_vector = context.get("query_vector")
        context["_query_plan"] = plan
        return plan

    def _handle_query_route(
        node_input: QueryPlan,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> QueryPlan:
        """执行零 LLM 四级查询意图路由，支持通过 override_intent 显式覆写。"""
        override_intent = params.get("override_intent")
        if isinstance(override_intent, str) and override_intent.strip():
            node_input.intent = override_intent.strip()
        else:
            node_input.intent = route_query_intent(node_input)
        context["_query_plan"] = node_input
        return node_input

    async def _handle_recall_bm25(
        node_input: QueryPlan,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> list[RecallHit]:
        """基于 Qdrant 原生 IDF 稀疏向量执行中文词法、同义词与标题拼音召回。"""
        limit = _resolve_overfetch_limit(params, context, default_limit=60, max_limit=500)
        sparse_hits, _ = await _execute_coalesced_hybrid_batch(
            node_input,
            limit,
            context,
            need_dense=False,
            need_sparse=True,
        )
        context.setdefault("_retrieval_backend", "qdrant")
        return sparse_hits[:limit]

    async def _handle_recall_dense(
        node_input: QueryPlan,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> list[RecallHit]:
        """基于 Qdrant 多租户 HNSW 执行稠密语义召回（按方案契约决定是否允许纯词法降级）。"""
        _require_vector_store()
        limit = _resolve_overfetch_limit(params, context, default_limit=60, max_limit=500)
        query_vector = _resolve_dense_vector(context, node_input)
        target = _resolve_target(context)

        if query_vector is None:
            if not target.allow_lexical_fallback:
                raise CustomException(
                    status_code=503,
                    detail="方案要求语义召回且禁止词法降级，查询向量不可用",
                    custom_code=50310,
                    data={"fail_closed": True, "error_code": "SEMANTIC_REQUIRED_EMBEDDING_UNAVAILABLE"},
                )
            if context.get("_embedding_unavailable"):
                _record_degradation(context, "recall.dense_skipped:semantic_service_unavailable")
            return []

        _, dense_hits = await _execute_coalesced_hybrid_batch(
            node_input,
            limit,
            context,
            need_dense=True,
            need_sparse=False,
        )
        context.setdefault("_retrieval_backend", "qdrant")
        return dense_hits[:limit]

    async def _handle_recall_anchor(
        node_input: QueryPlan,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> list[RecallHit]:
        """基于 PostgreSQL kb_chunk_evidences 索引执行精确文号与条款号锚点召回。"""
        if not node_input.std_code and not node_input.clause_no:
            return []
        limit = _resolve_overfetch_limit(params, context, default_limit=20, max_limit=100)
        tag_filters = list(context.get("tag_filters") or [])
        exclude_build_uids = list(context.get("_exclude_build_uids") or [])
        callback = anchor_recall_callback or context.get("_anchor_recall_callback")
        if callback is None:
            return []
        try:
            hits = await callback(node_input, limit, tag_filters, exclude_build_uids)
        except CustomException:
            raise
        except Exception as exc:
            raise CustomException(
                status_code=503,
                detail=f"PG 精确文号锚点召回不可用: {type(exc).__name__}",
                custom_code=50310,
                data={"fail_closed": True, "error_code": "PG_ANCHOR_UNAVAILABLE"},
            ) from exc

        context.setdefault("_retrieval_backend", "qdrant")
        return hits

    async def _handle_gate_pg_visibility(
        node_input: Any,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> list[RecallHit]:
        """执行 PG 主键强一致可见性门控，任何回调缺失或异常一律 fail-closed 抛出 50311。"""
        hits = _flatten_ranked_hits(node_input)
        deduplicate = bool(params.get("deduplicate", True))
        if deduplicate:
            hits = _deduplicate_hits(hits)

        if visibility_gate_callback is None:
            raise CustomException(
                status_code=503,
                detail="PG 主键可见性门控回调未注入，拒绝未经核验的候选返回",
                custom_code=50311,
            )

        try:
            verified_hits, visibility_map = await visibility_gate_callback(hits)
        except CustomException as exc:
            if exc.status_code == 503 and exc.custom_code == 50311:
                raise
            raise CustomException(
                status_code=503,
                detail=f"PG 主键可见性门控不可用（fail-closed）: {exc.detail}",
                custom_code=50311,
            ) from exc
        except Exception as exc:
            logger.error(f"gate.pg_visibility 执行失败，触发 fail-closed 拦截: {type(exc).__name__}: {exc}")
            raise CustomException(
                status_code=503,
                detail=f"PG 主键可见性门控不可用（fail-closed）: {exc}",
                custom_code=50311,
            ) from exc

        cleaned_hits = _deduplicate_hits(list(verified_hits)) if deduplicate else list(verified_hits)
        for idx, hit in enumerate(cleaned_hits, start=1):
            hit.rank = idx

        shared_visibility_map = _get_mutable_visibility_map(context)
        shared_visibility_map.update(visibility_map)
        context["_pg_gate_applied"] = True
        return cleaned_hits

    def _handle_fusion_rrf(
        node_input: Any,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> list[RecallHit]:
        """执行倒数排名融合（RRF）。"""
        k_val = int(params.get("k", 60))
        ranked_lists = _normalize_ranked_lists(node_input)
        hits = fuse_rrf(ranked_lists, k=k_val)
        context["_fusion_metrics"] = {
            "method": "rrf",
            "fallback_rrf": False,
        }
        return hits

    def _handle_fusion_dbsf(
        node_input: Any,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> list[RecallHit]:
        """执行自适应 DBSF 3-Sigma 归一化 + QuDAR 动态加权融合。"""
        k_val = int(params.get("k", 60))
        ranked_lists = _normalize_ranked_lists(node_input)
        plan = context.get("_query_plan")
        detected_tags = plan.detected_tags if isinstance(plan, QueryPlan) else None
        hits, metrics = fuse_adaptive_dbsf(
            ranked_lists,
            detected_tags=detected_tags,
            k=k_val,
        )
        context["_fusion_metrics"] = metrics
        return hits

    async def _handle_policy_amends_co_recall(
        node_input: Any,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> list[RecallHit]:
        """按发布策略执行 AMENDS 修订文档强制联带置顶并去重，同时保护配对宿主条款。"""
        hits = _flatten_ranked_hits(node_input)
        enabled = bool(params.get("enabled", True))
        if not enabled:
            return hits

        resolved_policies = _resolve_active_policies(active_policies, context)
        if POLICY_AMENDS_CO_RECALL not in resolved_policies or amends_callback is None:
            return hits

        if not hits:
            context["_amends_applied"] = True
            return hits

        cloned_hits = [
            RecallHit(
                chunk=hit.chunk,
                score=hit.score,
                channel=hit.channel,
                rank=hit.rank,
                protected=hit.protected,
                is_amendment=hit.is_amendment,
                amendment_of_doc_uid=hit.amendment_of_doc_uid,
                is_ref_walk=hit.is_ref_walk,
                channel_scores=dict(hit.channel_scores),
            )
            for hit in hits
        ]
        visibility_map = _get_mutable_visibility_map(context)
        raw_pinned = await amends_callback(cloned_hits, visibility_map)
        context["_amends_applied"] = True
        if not raw_pinned:
            return cloned_hits

        pinned_hits: list[RecallHit] = []
        pinned_keys: set[tuple[str, str, int, str, str]] = set()
        pinned_chunk_uids: set[str] = set()
        amended_host_doc_uids: set[str] = set()
        for pinned in raw_pinned:
            key = _hit_dedup_key(pinned)
            if key in pinned_keys or pinned.chunk.chunk_uid in pinned_chunk_uids:
                continue
            pinned.protected = True
            pinned.is_amendment = True
            if pinned.amendment_of_doc_uid:
                amended_host_doc_uids.add(pinned.amendment_of_doc_uid)
            pinned_keys.add(key)
            pinned_chunk_uids.add(pinned.chunk.chunk_uid)
            pinned_hits.append(pinned)

        remaining = [hit for hit in cloned_hits if _hit_dedup_key(hit) not in pinned_keys and hit.chunk.chunk_uid not in pinned_chunk_uids]
        for host_doc_uid in amended_host_doc_uids:
            host_candidates = [hit for hit in remaining if hit.chunk.doc_uid == host_doc_uid]
            if host_candidates and not any(hit.protected for hit in host_candidates):
                host_candidates[0].protected = True

        combined = [*pinned_hits, *remaining]
        for idx, hit in enumerate(combined, start=1):
            hit.rank = idx
        return combined

    async def _handle_graph_hierarchy_ref_walk(
        node_input: Any,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> list[RecallHit]:
        """执行父级章节前导块回补与 1-2 跳 CITES 引用图扩展并去重合并。"""
        hits = _flatten_ranked_hits(node_input)
        max_hops = int(params.get("max_hops", 1))
        max_extra = int(params.get("max_extra", 4))
        expand_parent = bool(params.get("expand_parent", True))

        if hierarchy_ref_walk_callback is None or not hits or max_extra <= 0:
            return hits

        visibility_map = _get_mutable_visibility_map(context)
        extra_hits = await hierarchy_ref_walk_callback(
            hits,
            visibility_map,
            max_hops,
            max_extra,
            expand_parent,
        )
        if not extra_hits:
            return hits

        seen_keys = {_hit_dedup_key(hit) for hit in hits}
        seen_uids = {hit.chunk.chunk_uid for hit in hits}
        appended: list[RecallHit] = []
        for extra in extra_hits:
            if len(appended) >= max_extra:
                break
            key = _hit_dedup_key(extra)
            if key in seen_keys or extra.chunk.chunk_uid in seen_uids:
                continue
            seen_keys.add(key)
            seen_uids.add(extra.chunk.chunk_uid)
            appended.append(extra)

        if not appended:
            return hits

        combined = [*hits, *appended]
        for idx, hit in enumerate(combined, start=1):
            hit.rank = idx
        return combined

    async def _handle_recall_stat_multihop(
        node_input: Any,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> list[RecallHit]:
        """基于首跳高 IDF 词项触发统计二跳词法补召回，并对新命中执行可见性门控后去重合并。"""
        hits = _flatten_ranked_hits(node_input)
        plan = context.get("_query_plan")
        if not isinstance(plan, QueryPlan):
            return hits

        max_terms = int(params.get("max_terms", 4))
        limit = int(params.get("limit", 20))
        confidence_threshold = float(params.get("confidence_threshold", 0.55))
        force = bool(params.get("force", False))

        if not should_trigger_stat_multihop(
            plan,
            hits,
            confidence_threshold=confidence_threshold,
            force=force,
        ):
            return hits

        expansion_terms = extract_high_idf_expansion_terms(
            plan,
            hits,
            max_terms=max_terms,
        )
        if not expansion_terms:
            return hits

        context["_multihop_terms"] = list(expansion_terms)
        tag_filters = context.get("tag_filters")
        hop_plan = QueryPlan(
            raw_query=" ".join(expansion_terms),
            expanded_terms=list(expansion_terms),
            std_code=None,
            clause_no=None,
            year=plan.year,
            intent=plan.intent,
            detected_tags=list(plan.detected_tags),
        )

        store = _require_vector_store()
        target = _resolve_target(context)
        exclude_build_uids = list(context.get("_exclude_build_uids") or [])
        try:
            hop_batch = await run_hybrid_vector_batch_search(
                store,
                target=target,
                query_plan=hop_plan,
                dense_vector=None,
                include_sparse=True,
                limit=limit,
                tag_filters=list(tag_filters or []),
                exclude_build_uids=exclude_build_uids,
            )
            hop_ids = [pid for pid, _ in hop_batch.sparse_hits]
            hop_hydrated = await _hydrate_point_ids(hop_ids, context)
            raw_hop_hits = materialize_channel_hits(hop_batch.sparse_hits, hop_hydrated, channel="bm25", limit=limit)
        except CustomException:
            raise
        except Exception as exc:
            raise CustomException(
                status_code=503,
                detail=f"Qdrant stat_multihop 检索后端不可用: {type(exc).__name__}",
                custom_code=50310,
            ) from exc

        existing_keys = {_hit_dedup_key(hit) for hit in hits}
        existing_uids = {hit.chunk.chunk_uid for hit in hits}
        fresh_candidates = [hit for hit in raw_hop_hits if _hit_dedup_key(hit) not in existing_keys and hit.chunk.chunk_uid not in existing_uids]
        if not fresh_candidates:
            return hits

        verified_hop_hits: list[RecallHit]
        if visibility_gate_callback is not None:
            try:
                verified_hop_hits, hop_visibility_map = await visibility_gate_callback(fresh_candidates)
            except CustomException as exc:
                if exc.status_code == 503 and exc.custom_code == 50311:
                    raise
                raise CustomException(
                    status_code=503,
                    detail=f"二跳补召回可见性门控不可用（fail-closed）: {exc.detail}",
                    custom_code=50311,
                ) from exc
            except Exception as exc:
                raise CustomException(
                    status_code=503,
                    detail=f"二跳补召回可见性门控不可用（fail-closed）: {exc}",
                    custom_code=50311,
                ) from exc
            shared_visibility_map = _get_mutable_visibility_map(context)
            shared_visibility_map.update(hop_visibility_map)
        else:
            verified_hop_hits = fresh_candidates

        appended: list[RecallHit] = []
        for hop_hit in verified_hop_hits:
            key = _hit_dedup_key(hop_hit)
            if key in existing_keys or hop_hit.chunk.chunk_uid in existing_uids:
                continue
            existing_keys.add(key)
            existing_uids.add(hop_hit.chunk.chunk_uid)
            hop_hit.channel = "stat_multihop"
            hop_hit.channel_scores["stat_multihop"] = hop_hit.score
            appended.append(hop_hit)

        if not appended:
            return hits

        combined = [*hits, *appended]
        for idx, hit in enumerate(combined, start=1):
            hit.rank = idx
        return combined

    async def _handle_rank_cross_encoder(
        node_input: Any,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> list[RecallHit]:
        """执行交叉编码精排，支持双端口输入 (QueryPlan, list[RecallHit]) 与外部模型网关。"""
        limit = int(params.get("limit", 50))
        requested_model = str(params.get("model") or "").strip() or reranker_model

        if isinstance(node_input, list) and len(node_input) == 2 and isinstance(node_input[0], QueryPlan):
            plan: QueryPlan | None = node_input[0]
            hits = _flatten_ranked_hits(node_input[1])
        else:
            cached_plan = context.get("_query_plan")
            plan = cached_plan if isinstance(cached_plan, QueryPlan) else None
            hits = _flatten_ranked_hits(node_input)

        return await rerank_cross_encoder(
            plan,
            hits,
            limit=limit,
            model_gateway=model_gateway,
            reranker_model=requested_model,
        )

    def _handle_rank_dpp(
        node_input: Any,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> list[RecallHit]:
        """执行贪心 Cholesky DPP 多样性重排（通过 C 锁串行化纯 Python CPU 段，避免高并发 GIL 护航饥饿事件循环）。"""
        top_k = int(context.get("dpp_top_k", params.get("top_k", 16)))
        relevance_weight = float(params.get("relevance_weight", 0.75))
        hits = _flatten_ranked_hits(node_input)
        with _DIVERSITY_CPU_LOCK:
            return rerank_cholesky_dpp(
                hits,
                top_k=top_k,
                relevance_weight=relevance_weight,
            )

    def _handle_rank_mmr(
        node_input: Any,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> list[RecallHit]:
        """执行最大边际相关性（MMR）多样性重排（通过 C 锁串行化纯 Python CPU 段，避免高并发 GIL 护航饥饿事件循环）。"""
        top_k = int(context.get("mmr_top_k", params.get("top_k", 16)))
        lambda_mult = float(params.get("lambda_mult", 0.75))
        hits = _flatten_ranked_hits(node_input)
        with _DIVERSITY_CPU_LOCK:
            return rerank_mmr(
                hits,
                top_k=top_k,
                lambda_mult=lambda_mult,
            )

    def _handle_evidence_pack(
        node_input: Any,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> EvidenceSet:
        """执行现行版本/溯源策略复核、Token 预算裁剪与双通道证据装配。"""
        hits = _flatten_ranked_hits(node_input)
        top_k = int(context.get("top_k", params.get("top_k", 8)))
        max_tokens = int(context.get("max_tokens", params.get("max_tokens", 3_500)))
        resolved_policies = _resolve_active_policies(active_policies, context)
        raw_visibility_map = context.get("_visibility_map")
        visibility_map = raw_visibility_map if isinstance(raw_visibility_map, dict) else None

        evidence_set = validate_and_pack_evidence(
            hits,
            top_k=top_k,
            max_tokens=max_tokens,
            visibility_map=visibility_map,
            enforce_current_version=POLICY_CURRENT_VERSION in resolved_policies,
            enforce_source_required=POLICY_SOURCE_REQUIRED in resolved_policies,
            include_abolished=bool(context.get("include_abolished", False)),
            allow_historical=bool(context.get("allow_historical", False)),
        )

        context_degradations = context.get("_degradation_reasons")
        if isinstance(context_degradations, list):
            for reason in context_degradations:
                reason_str = str(reason)
                if reason_str and reason_str not in evidence_set.degradation_reasons:
                    evidence_set.degradation_reasons.append(reason_str)
            if evidence_set.degradation_reasons:
                evidence_set.degraded = True

        return evidence_set

    async def _handle_evidence_pack_async(
        node_input: Any,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> EvidenceSet:
        """将同步证据打包卸载到 P0 同步线程池，并在事件循环侧合并降级原因与邻块上下文。"""
        hits = _flatten_ranked_hits(node_input)
        top_k = int(context.get("top_k", params.get("top_k", 8)))
        max_tokens = int(context.get("max_tokens", params.get("max_tokens", 3_500)))
        resolved_policies = _resolve_active_policies(active_policies, context)
        raw_visibility_map = context.get("_visibility_map")
        visibility_map = raw_visibility_map if isinstance(raw_visibility_map, dict) else None
        include_abolished = bool(context.get("include_abolished", False))
        allow_historical = bool(context.get("allow_historical", False))

        evidence_set = await run_in_sync_executor(
            validate_and_pack_evidence,
            hits,
            top_k=top_k,
            max_tokens=max_tokens,
            visibility_map=visibility_map,
            enforce_current_version=POLICY_CURRENT_VERSION in resolved_policies,
            enforce_source_required=POLICY_SOURCE_REQUIRED in resolved_policies,
            include_abolished=include_abolished,
            allow_historical=allow_historical,
        )

        context_degradations = context.get("_degradation_reasons")
        if isinstance(context_degradations, list):
            for reason in context_degradations:
                reason_str = str(reason)
                if reason_str and reason_str not in evidence_set.degradation_reasons:
                    evidence_set.degradation_reasons.append(reason_str)
            if evidence_set.degradation_reasons:
                evidence_set.degraded = True

        attach_neighbors = bool(params.get("attach_neighbors", True))
        attach_section_preamble = bool(params.get("attach_section_preamble", True))
        if neighbor_context_callback is not None and evidence_set.evidences and (attach_neighbors or attach_section_preamble):
            return await neighbor_context_callback(evidence_set, params, context)
        return evidence_set

    return {
        "query.analyze@1.0.0": _handle_query_analyze,
        "query.route@1.0.0": _handle_query_route,
        "recall.bm25@1.0.0": _handle_recall_bm25,
        "recall.dense@1.0.0": _handle_recall_dense,
        "recall.anchor@1.0.0": _handle_recall_anchor,
        "gate.pg_visibility@1.0.0": _handle_gate_pg_visibility,
        "fusion.rrf@1.0.0": _handle_fusion_rrf,
        "fusion.dbsf@1.0.0": _handle_fusion_dbsf,
        "policy.amends_co_recall@1.0.0": _handle_policy_amends_co_recall,
        "graph.hierarchy_ref_walk@1.0.0": _handle_graph_hierarchy_ref_walk,
        "recall.stat_multihop@1.0.0": _handle_recall_stat_multihop,
        "rank.cross_encoder@1.0.0": _handle_rank_cross_encoder,
        "rank.dpp@1.0.0": _handle_rank_dpp,
        "rank.mmr@1.0.0": _handle_rank_mmr,
        "evidence.pack@1.0.0": _handle_evidence_pack_async if neighbor_context_callback is not None else _handle_evidence_pack,
    }


__all__ = [
    "RETRIEVAL_OPERATOR_SPECS",
    "AmendsCoRecallCallback",
    "AnchorRecallCallback",
    "EvidenceHydrateCallback",
    "HierarchyRefWalkCallback",
    "NeighborContextCallback",
    "VisibilityGateCallback",
    "build_retrieve_handlers",
]
