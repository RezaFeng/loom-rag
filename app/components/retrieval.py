# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 23:06:00
# @Author  : yangyuexiong
# @File    : retrieval.py
"""版本化在线检索算子规格与可执行处理句柄集合（16 个标准检索算子）。"""

import asyncio
from collections.abc import Awaitable, Callable, Collection
from typing import Any

from loguru import logger

from app.core.config import get_config
from app.core.custom_exception import CustomException
from app.integrations.model_gateway import ModelGatewayClient
from app.integrations.opensearch import OpenSearchGateway
from app.pipelines.contracts import DocVisibilitySnapshot, EvidenceSet, QueryPlan, RecallHit
from app.pipelines.registry import OperatorResourceBudget, OperatorSpec
from app.profiles.policies import (
    POLICY_AMENDS_CO_RECALL,
    POLICY_CURRENT_VERSION,
    POLICY_SOURCE_REQUIRED,
)
from app.retrieval.citations import validate_and_pack_evidence
from app.retrieval.fusion_dpp import fuse_adaptive_dbsf, fuse_rrf, rerank_cholesky_dpp
from app.retrieval.index_backend import HybridChunkIndexStore, chunk_index_store
from app.retrieval.opensearch_recall import (
    search_opensearch_anchor,
    search_opensearch_bm25,
    search_opensearch_dense,
    search_opensearch_hybrid,
)
from app.retrieval.query_ops import analyze_query, route_query_intent
from app.retrieval.rerank_multihop import (
    extract_high_idf_expansion_terms,
    rerank_cross_encoder,
    rerank_mmr,
    should_trigger_stat_multihop,
)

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
LocalHydrationCallback = Callable[[], Awaitable[int]]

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
        description="解析查询文号、条款、年份、同义词扩展与历史碎词兼容对",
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
        description="多字段加权 Okapi BM25 词法召回（支持构建下推与离线回退）",
        default_params={
            "limit": 60,
            "fallback_to_local": True,
        },
        allowed_params=(
            "limit",
            "fallback_to_local",
        ),
        param_schema={
            "limit": {
                "type": "int",
                "min": 1,
                "max": 500,
            },
            "fallback_to_local": {
                "type": "bool",
            },
        },
        failure_semantics="degrade_or_fallback",
        required_capabilities=(),
        resource_budget=OperatorResourceBudget(
            default_timeout_ms=3_000,
            max_timeout_ms=15_000,
            max_concurrency=8,
        ),
    ),
    OperatorSpec(
        op_id="recall.dense@1.0.0",
        kind="retrieve",
        input_types=("query_plan/v1",),
        output_type="ranked_list/v1",
        description="归一化向量余弦相似度语义召回（支持构建下推与离线回退）",
        default_params={
            "limit": 60,
            "model": "sparse_local_v1",
            "fallback_to_local": True,
        },
        allowed_params=(
            "limit",
            "model",
            "dimensions",
            "fallback_to_local",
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
            "fallback_to_local": {
                "type": "bool",
            },
        },
        failure_semantics="degrade_or_skip",
        required_capabilities=("embedding",),
        resource_budget=OperatorResourceBudget(
            default_timeout_ms=3_000,
            max_timeout_ms=15_000,
            max_concurrency=8,
        ),
    ),
    OperatorSpec(
        op_id="recall.opensearch@1.0.0",
        kind="retrieve",
        input_types=("query_plan/v1",),
        output_type="ranked_list/v1",
        description="OpenSearch 一体化多字段混合召回（词法、锚点与语义联合查询，支持离线回退）",
        default_params={
            "limit": 60,
            "fallback_to_local": True,
        },
        allowed_params=(
            "limit",
            "fallback_to_local",
        ),
        param_schema={
            "limit": {
                "type": "int",
                "min": 1,
                "max": 500,
            },
            "fallback_to_local": {
                "type": "bool",
            },
        },
        failure_semantics="degrade_or_fallback",
        required_capabilities=("opensearch",),
        resource_budget=OperatorResourceBudget(
            default_timeout_ms=3_000,
            max_timeout_ms=15_000,
            max_concurrency=8,
        ),
    ),
    OperatorSpec(
        op_id="recall.anchor@1.0.0",
        kind="retrieve",
        input_types=("query_plan/v1",),
        output_type="ranked_list/v1",
        description="精确文号与条款号锚点保送召回（支持构建下推与离线回退）",
        default_params={
            "limit": 20,
            "fallback_to_local": True,
        },
        allowed_params=(
            "limit",
            "fallback_to_local",
        ),
        param_schema={
            "limit": {
                "type": "int",
                "min": 1,
                "max": 100,
            },
            "fallback_to_local": {
                "type": "bool",
            },
        },
        failure_semantics="degrade_or_skip",
        required_capabilities=(),
        resource_budget=OperatorResourceBudget(
            default_timeout_ms=2_000,
            max_timeout_ms=10_000,
            max_concurrency=8,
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
            max_concurrency=8,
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
            max_concurrency=8,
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
            max_concurrency=8,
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
            max_concurrency=8,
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
            max_concurrency=8,
        ),
    ),
    OperatorSpec(
        op_id="evidence.pack@1.0.0",
        kind="retrieve",
        input_types=("ranked_list/v1",),
        output_type="evidence_set/v1",
        description="双通道短锚点证据、现行版本与溯源策略复核及 Token 预算装配",
        default_params={
            "top_k": 8,
            "max_tokens": 3_500,
        },
        allowed_params=(
            "top_k",
            "max_tokens",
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


def _normalize_allowed_build_uids(
    context: dict[str, Any],
    query_plan: QueryPlan | None = None,
) -> tuple[str, ...] | None:
    """从上下文或查询计划提取规范化生效构建白名单（空集合保留为语义空元组）。"""
    raw_builds = context.get("allowed_build_uids")
    if raw_builds is None and query_plan is not None:
        raw_builds = query_plan.allowed_build_uids
    if raw_builds is None:
        return None
    return tuple(str(uid).strip() for uid in raw_builds if str(uid).strip())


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
    """提取可用于 OpenSearch k-NN 检索的稠密浮点向量。"""
    candidate = context.get("query_vector")
    if candidate is None:
        candidate = query_plan.query_vector
    if isinstance(candidate, list) and all(isinstance(val, int | float) and not isinstance(val, bool) for val in candidate):
        return [float(val) for val in candidate]
    return None


def _get_mutable_visibility_map(context: dict[str, Any]) -> dict[str, DocVisibilitySnapshot]:
    """获取并保持上下文中的共享可见性快照字典，便于下游回调增量补充新文档快照。"""
    existing = context.get("_visibility_map")
    if isinstance(existing, dict):
        return existing
    created: dict[str, DocVisibilitySnapshot] = {}
    context["_visibility_map"] = created
    return created


def build_retrieve_handlers(
    store: HybridChunkIndexStore | None = None,
    opensearch_gateway: OpenSearchGateway | None = None,
    *,
    model_gateway: ModelGatewayClient | None = None,
    reranker_model: str = "",
    visibility_gate_callback: VisibilityGateCallback | None = None,
    amends_callback: AmendsCoRecallCallback | None = None,
    hierarchy_ref_walk_callback: HierarchyRefWalkCallback | None = None,
    local_hydration_callback: LocalHydrationCallback | None = None,
    active_policies: Collection[str] | None = None,
    strict_integration: bool | None = None,
) -> dict[str, Callable[..., Any]]:
    """构造在线检索流水线全部 16 个内置算子的可执行处理函数映射表。

    通过异步 Port 回调注入 PG 可见性门控、AMENDS 修订联带、层级与引用图扩展以及
    本地索引回填能力，确保 ``app.components`` 层与数据库会话及 ORM 模型完全隔离。

    Args:
        store: 本地混合检索引擎实例；为空时默认使用全局单例 ``chunk_index_store``。
        opensearch_gateway: 可选 OpenSearch 异步网关；提供时召回算子优先走 OpenSearch 读路径。
        model_gateway: 可选内网模型网关客户端，供交叉编码精排算子调用 ``/v1/rerank``。
        reranker_model: 默认精排模型名称；可被节点 ``with.model`` 参数覆盖。
        visibility_gate_callback: PG 主键强一致可见性门控异步回调（fail-closed）。
        amends_callback: 活跃 ``AMENDS`` 修订文档置顶命中收集异步回调。
        hierarchy_ref_walk_callback: 父级前导块与 1-2 跳 ``CITES`` 引用图扩展异步回调。
        local_hydration_callback: OpenSearch 降级本地检索前触发的本地索引回填异步回调。
        active_policies: 当前知识库发布版本启用的策略集合；为空时读取上下文或采用企业默认策略。
        strict_integration: 是否启用严格集成模式；为 True 时禁止静默回退本地索引，缺失或故障均返回 503/50310。

    Returns:
        16 个 ``op_id`` 到处理函数 ``(node_input, params, context) -> Any`` 的映射字典。
    """
    active_store = store if store is not None else chunk_index_store
    hydration_lock = asyncio.Lock()

    async def _ensure_local_hydrated(context: dict[str, Any]) -> None:
        """在并发降级路径下串行执行一次本地索引回填，避免数据库会话并发冲突。"""
        if local_hydration_callback is None or context.get("_local_hydrated"):
            return
        async with hydration_lock:
            if context.get("_local_hydrated"):
                return
            await local_hydration_callback()
            context["_local_hydrated"] = True

    def _run_local_hybrid_search(
        *,
        tenant_id: str,
        kb_id: str,
        query_plan: QueryPlan,
        limit: int,
        tag_filters: list[str] | None,
        allowed_build_uids: tuple[str, ...] | None,
        query_vector: list[float] | None = None,
    ) -> list[RecallHit]:
        """在本地混合索引中模拟 OpenSearch 一体化混合召回（词法 + 语义 + 精确锚点）。"""
        bm25_hits = active_store.search_bm25(
            tenant_id=tenant_id,
            kb_id=kb_id,
            query_plan=query_plan,
            limit=limit,
            tag_filters=tag_filters,
            allowed_build_uids=allowed_build_uids,
        )
        dense_hits = active_store.search_dense(
            tenant_id=tenant_id,
            kb_id=kb_id,
            query_plan=query_plan,
            limit=limit,
            tag_filters=tag_filters,
            allowed_build_uids=allowed_build_uids,
            query_vector=query_vector,
        )
        anchor_hits = active_store.search_anchor(
            tenant_id=tenant_id,
            kb_id=kb_id,
            query_plan=query_plan,
            limit=min(limit, 20),
            tag_filters=tag_filters,
            allowed_build_uids=allowed_build_uids,
        )
        non_empty = [branch for branch in (bm25_hits, dense_hits, anchor_hits) if branch]
        if not non_empty:
            return []
        if len(non_empty) == 1:
            return non_empty[0][:limit]
        fused_hits, _ = fuse_adaptive_dbsf(
            non_empty,
            detected_tags=query_plan.detected_tags,
            k=60,
        )
        trimmed = fused_hits[:limit]
        for idx, hit in enumerate(trimmed, start=1):
            hit.rank = idx
        return trimmed

    def _handle_query_analyze(
        node_input: Any,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> QueryPlan:
        """执行在线查询解析并写入上下文共享的 QueryPlan。"""
        del params
        if isinstance(node_input, QueryPlan):
            plan = node_input
        else:
            plan = analyze_query(
                raw_query=str(node_input),
                synonyms=context.get("synonyms"),
                legacy_subtokens=context.get("legacy_subtokens"),
            )
        allowed_builds = _normalize_allowed_build_uids(context, plan)
        if allowed_builds is not None:
            plan.allowed_build_uids = allowed_builds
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

    def _is_strict_integration() -> bool:
        """解析是否启用严格集成模式，优先采用注入配置而非进程全局配置。"""
        if strict_integration is not None:
            return bool(strict_integration)
        return bool(get_config().KB_STRICT_INTEGRATION)

    async def _handle_recall_bm25(
        node_input: QueryPlan,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> list[RecallHit]:
        """执行 BM25 词法召回，并在 OpenSearch 不可用且允许回退时降级至本地索引。"""
        limit = int(params.get("limit", 60))
        is_strict = _is_strict_integration()
        fallback_to_local = False if is_strict else bool(params.get("fallback_to_local", True))
        tenant_id = str(context["tenant_id"])
        kb_id = str(context["kb_id"])
        tag_filters = context.get("tag_filters")
        allowed_build_uids = _normalize_allowed_build_uids(context, node_input)
        raw_gen = context.get("active_generation")
        active_generation = int(raw_gen) if isinstance(raw_gen, int) and not isinstance(raw_gen, bool) else None

        if opensearch_gateway is None:
            if is_strict:
                raise CustomException(
                    status_code=503,
                    detail="严格集成模式下 OpenSearch 检索后端未配置，禁止静默回退本地索引",
                    custom_code=50310,
                )
        else:
            try:
                hits = await search_opensearch_bm25(
                    opensearch_gateway,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    query_plan=node_input,
                    limit=limit,
                    tag_filters=tag_filters,
                    allowed_build_uids=allowed_build_uids,
                    generation=active_generation,
                )
                context.setdefault("_retrieval_backend", "opensearch")
                return hits
            except Exception as exc:
                if is_strict:
                    raise CustomException(
                        status_code=503,
                        detail=f"OpenSearch 检索后端不可用: {type(exc).__name__}",
                        custom_code=50310,
                    ) from exc
                if not fallback_to_local:
                    raise
                logger.warning(f"recall.bm25 OpenSearch 失败，回退本地混合索引: {type(exc).__name__}: {exc}")
                await _ensure_local_hydrated(context)
                _record_degradation(context, f"recall.bm25_fallback_local:{type(exc).__name__}")
                context["_retrieval_backend"] = "local_hybrid_store_fallback"

        context.setdefault("_retrieval_backend", "local_hybrid_store")
        return active_store.search_bm25(
            tenant_id=tenant_id,
            kb_id=kb_id,
            query_plan=node_input,
            limit=limit,
            tag_filters=tag_filters,
            allowed_build_uids=allowed_build_uids,
        )

    async def _handle_recall_dense(
        node_input: QueryPlan,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> list[RecallHit]:
        """执行稠密/稀疏语义召回，并在语义/向量服务不可用时回退词法通道并记录显式降级原因。"""
        limit = int(params.get("limit", 60))
        is_strict = _is_strict_integration()
        fallback_to_local = False if is_strict else bool(params.get("fallback_to_local", True))
        tenant_id = str(context["tenant_id"])
        kb_id = str(context["kb_id"])
        tag_filters = context.get("tag_filters")
        allowed_build_uids = _normalize_allowed_build_uids(context, node_input)
        query_vector = _resolve_dense_vector(context, node_input)
        raw_gen = context.get("active_generation")
        active_generation = int(raw_gen) if isinstance(raw_gen, int) and not isinstance(raw_gen, bool) else None

        if context.get("_embedding_unavailable") and query_vector is None:
            _record_degradation(context, "recall.dense_skipped:semantic_service_unavailable")
            return []

        if opensearch_gateway is None:
            if is_strict:
                raise CustomException(
                    status_code=503,
                    detail="严格集成模式下 OpenSearch 检索后端未配置，禁止静默回退本地索引",
                    custom_code=50310,
                )
        else:
            try:
                hits = await search_opensearch_dense(
                    opensearch_gateway,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    query_plan=node_input,
                    limit=limit,
                    tag_filters=tag_filters,
                    allowed_build_uids=allowed_build_uids,
                    query_vector=query_vector,
                    generation=active_generation,
                )
                context.setdefault("_retrieval_backend", "opensearch")
                return hits
            except Exception as exc:
                if is_strict:
                    raise CustomException(
                        status_code=503,
                        detail=f"OpenSearch 检索后端不可用: {type(exc).__name__}",
                        custom_code=50310,
                    ) from exc
                if not fallback_to_local:
                    raise
                logger.warning(f"recall.dense OpenSearch 失败，回退本地混合索引: {type(exc).__name__}: {exc}")
                await _ensure_local_hydrated(context)
                _record_degradation(context, f"recall.dense_fallback_local:{type(exc).__name__}")
                context["_retrieval_backend"] = "local_hybrid_store_fallback"

        context.setdefault("_retrieval_backend", "local_hybrid_store")
        return active_store.search_dense(
            tenant_id=tenant_id,
            kb_id=kb_id,
            query_plan=node_input,
            limit=limit,
            tag_filters=tag_filters,
            allowed_build_uids=allowed_build_uids,
            query_vector=query_vector,
        )

    async def _handle_recall_opensearch(
        node_input: QueryPlan,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> list[RecallHit]:
        """执行 OpenSearch 一体化混合召回，未配置或故障时按 fallback_to_local 决定回退策略。"""
        limit = int(params.get("limit", 60))
        is_strict = _is_strict_integration()
        fallback_to_local = False if is_strict else bool(params.get("fallback_to_local", True))
        tenant_id = str(context["tenant_id"])
        kb_id = str(context["kb_id"])
        tag_filters = context.get("tag_filters")
        allowed_build_uids = _normalize_allowed_build_uids(context, node_input)
        query_vector = _resolve_dense_vector(context, node_input)
        raw_gen = context.get("active_generation")
        active_generation = int(raw_gen) if isinstance(raw_gen, int) and not isinstance(raw_gen, bool) else None

        if opensearch_gateway is not None:
            try:
                hits = await search_opensearch_hybrid(
                    opensearch_gateway,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    query_plan=node_input,
                    limit=limit,
                    tag_filters=tag_filters,
                    allowed_build_uids=allowed_build_uids,
                    query_vector=query_vector,
                    generation=active_generation,
                )
                context.setdefault("_retrieval_backend", "opensearch")
                return hits
            except Exception as exc:
                if is_strict:
                    raise CustomException(
                        status_code=503,
                        detail=f"OpenSearch 检索后端不可用: {type(exc).__name__}",
                        custom_code=50310,
                    ) from exc
                if not fallback_to_local:
                    raise
                logger.warning(f"recall.opensearch 失败，回退本地混合索引: {type(exc).__name__}: {exc}")
                await _ensure_local_hydrated(context)
                _record_degradation(context, f"recall.opensearch_fallback_local:{type(exc).__name__}")
                context["_retrieval_backend"] = "local_hybrid_store_fallback"
                return _run_local_hybrid_search(
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    query_plan=node_input,
                    limit=limit,
                    tag_filters=tag_filters,
                    allowed_build_uids=allowed_build_uids,
                )

        if is_strict:
            raise CustomException(
                status_code=503,
                detail="严格集成模式下 OpenSearch 检索后端未配置，禁止静默回退本地索引",
                custom_code=50310,
            )
        if not fallback_to_local:
            raise CustomException(
                status_code=503,
                detail="OpenSearch 网关未配置且算子禁止回退本地索引",
                custom_code=50312,
            )

        await _ensure_local_hydrated(context)
        context.setdefault("_retrieval_backend", "local_hybrid_store")
        return _run_local_hybrid_search(
            tenant_id=tenant_id,
            kb_id=kb_id,
            query_plan=node_input,
            limit=limit,
            tag_filters=tag_filters,
            allowed_build_uids=allowed_build_uids,
        )

    async def _handle_recall_anchor(
        node_input: QueryPlan,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> list[RecallHit]:
        """执行精确文号与条款号锚点召回，并在 OpenSearch 不可用且允许回退时降级至本地索引。"""
        limit = int(params.get("limit", 20))
        is_strict = _is_strict_integration()
        fallback_to_local = False if is_strict else bool(params.get("fallback_to_local", True))
        tenant_id = str(context["tenant_id"])
        kb_id = str(context["kb_id"])
        tag_filters = context.get("tag_filters")
        allowed_build_uids = _normalize_allowed_build_uids(context, node_input)
        raw_gen = context.get("active_generation")
        active_generation = int(raw_gen) if isinstance(raw_gen, int) and not isinstance(raw_gen, bool) else None

        if opensearch_gateway is None:
            if is_strict:
                raise CustomException(
                    status_code=503,
                    detail="严格集成模式下 OpenSearch 检索后端未配置，禁止静默回退本地索引",
                    custom_code=50310,
                )
        else:
            try:
                hits = await search_opensearch_anchor(
                    opensearch_gateway,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    query_plan=node_input,
                    limit=limit,
                    tag_filters=tag_filters,
                    allowed_build_uids=allowed_build_uids,
                    generation=active_generation,
                )
                context.setdefault("_retrieval_backend", "opensearch")
                return hits
            except Exception as exc:
                if is_strict:
                    raise CustomException(
                        status_code=503,
                        detail=f"OpenSearch 检索后端不可用: {type(exc).__name__}",
                        custom_code=50310,
                    ) from exc
                if not fallback_to_local:
                    raise
                logger.warning(f"recall.anchor OpenSearch 失败，回退本地混合索引: {type(exc).__name__}: {exc}")
                await _ensure_local_hydrated(context)
                _record_degradation(context, f"recall.anchor_fallback_local:{type(exc).__name__}")
                context["_retrieval_backend"] = "local_hybrid_store_fallback"

        context.setdefault("_retrieval_backend", "local_hybrid_store")
        return active_store.search_anchor(
            tenant_id=tenant_id,
            kb_id=kb_id,
            query_plan=node_input,
            limit=limit,
            tag_filters=tag_filters,
            allowed_build_uids=allowed_build_uids,
        )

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
        tenant_id = str(context["tenant_id"])
        kb_id = str(context["kb_id"])
        tag_filters = context.get("tag_filters")
        allowed_build_uids = _normalize_allowed_build_uids(context, plan)
        hop_plan = QueryPlan(
            raw_query=" ".join(expansion_terms),
            expanded_terms=list(expansion_terms),
            legacy_phrase_pairs=[],
            std_code=None,
            clause_no=None,
            year=plan.year,
            intent=plan.intent,
            detected_tags=list(plan.detected_tags),
            allowed_build_uids=allowed_build_uids,
        )

        raw_gen = context.get("active_generation")
        active_generation = int(raw_gen) if isinstance(raw_gen, int) and not isinstance(raw_gen, bool) else None
        is_strict = _is_strict_integration()
        raw_hop_hits: list[RecallHit]
        if opensearch_gateway is None:
            if is_strict:
                raise CustomException(
                    status_code=503,
                    detail="严格集成模式下 OpenSearch 检索后端未配置，禁止 stat_multihop 静默回退本地索引",
                    custom_code=50310,
                )
            raw_hop_hits = active_store.search_bm25(
                tenant_id=tenant_id,
                kb_id=kb_id,
                query_plan=hop_plan,
                limit=limit,
                tag_filters=tag_filters,
                allowed_build_uids=allowed_build_uids,
            )
        else:
            try:
                raw_hop_hits = await search_opensearch_bm25(
                    opensearch_gateway,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    query_plan=hop_plan,
                    limit=limit,
                    tag_filters=tag_filters,
                    allowed_build_uids=allowed_build_uids,
                    generation=active_generation,
                )
            except Exception as exc:
                if is_strict:
                    raise CustomException(
                        status_code=503,
                        detail=f"OpenSearch stat_multihop 检索后端不可用: {type(exc).__name__}",
                        custom_code=50310,
                    ) from exc
                logger.warning(f"recall.stat_multihop OpenSearch 失败，回退本地 BM25: {type(exc).__name__}: {exc}")
                await _ensure_local_hydrated(context)
                _record_degradation(context, f"recall.stat_multihop_fallback_local:{type(exc).__name__}")
                raw_hop_hits = active_store.search_bm25(
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    query_plan=hop_plan,
                    limit=limit,
                    tag_filters=tag_filters,
                    allowed_build_uids=allowed_build_uids,
                )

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
        """执行贪心 Cholesky DPP 多样性重排。"""
        top_k = int(context.get("dpp_top_k", params.get("top_k", 16)))
        relevance_weight = float(params.get("relevance_weight", 0.75))
        return rerank_cholesky_dpp(
            _flatten_ranked_hits(node_input),
            top_k=top_k,
            relevance_weight=relevance_weight,
        )

    def _handle_rank_mmr(
        node_input: Any,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> list[RecallHit]:
        """执行最大边际相关性（MMR）多样性重排。"""
        top_k = int(context.get("mmr_top_k", params.get("top_k", 16)))
        lambda_mult = float(params.get("lambda_mult", 0.75))
        return rerank_mmr(
            _flatten_ranked_hits(node_input),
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

    return {
        "query.analyze@1.0.0": _handle_query_analyze,
        "query.route@1.0.0": _handle_query_route,
        "recall.bm25@1.0.0": _handle_recall_bm25,
        "recall.dense@1.0.0": _handle_recall_dense,
        "recall.opensearch@1.0.0": _handle_recall_opensearch,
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
        "evidence.pack@1.0.0": _handle_evidence_pack,
    }


__all__ = [
    "RETRIEVAL_OPERATOR_SPECS",
    "AmendsCoRecallCallback",
    "HierarchyRefWalkCallback",
    "LocalHydrationCallback",
    "VisibilityGateCallback",
    "build_retrieve_handlers",
]
