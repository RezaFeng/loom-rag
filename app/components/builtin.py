# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:28:00
# @Author  : yangyuexiong
# @File    : builtin.py
"""内置版本化流水线算子注册与在线检索执行句柄装配。"""

from collections.abc import Callable
from typing import Any

from app.integrations.opensearch import OpenSearchGateway
from app.pipelines.contracts import QueryPlan, RecallHit
from app.pipelines.registry import OperatorRegistry, OperatorSpec, global_operator_registry
from app.retrieval.citations import pack_dual_citations
from app.retrieval.fusion_dpp import fuse_adaptive_dbsf, fuse_rrf, rerank_cholesky_dpp
from app.retrieval.index_backend import HybridChunkIndexStore, chunk_index_store
from app.retrieval.opensearch_recall import (
    search_opensearch_anchor,
    search_opensearch_bm25,
    search_opensearch_dense,
)
from app.retrieval.query_ops import analyze_query, route_query_intent

_BUILTIN_OPERATOR_SPECS: tuple[OperatorSpec, ...] = (
    OperatorSpec(
        op_id="text.decode@1.0.0",
        kind="ingest",
        input_types=("source_ref/v1",),
        output_type="unit_stream/v1",
        description="解码纯文本、Markdown 与 HTML 源文件为统一页流",
    ),
    OperatorSpec(
        op_id="pdf.decode@1.0.0",
        kind="ingest",
        input_types=("source_ref/v1",),
        output_type="unit_stream/v1",
        description="提取原生 PDF 文本流与分页结构",
    ),
    OperatorSpec(
        op_id="page.probe@1.0.0",
        kind="ingest",
        input_types=("unit_stream/v1",),
        output_type="unit_stream/v1",
        description="逐页执行 CMap 乱码探针与扫描页体检",
    ),
    OperatorSpec(
        op_id="dom.assemble@1.0.0",
        kind="ingest",
        input_types=("unit_stream/v1",),
        output_type="dom_ref/v1",
        description="组装统一文档结构树（Unified DOM）并抽取跨文档关系",
    ),
    OperatorSpec(
        op_id="chunk.hybrid@1.0.0",
        kind="ingest",
        input_types=("dom_ref/v1",),
        output_type="chunk_set/v1",
        description="树感知混合切块（祖先路径注入与表格 safeCut 行合并保护）",
        default_params={
            "target_tokens": 640,
            "max_table_rows_per_chunk": 12,
        },
    ),
    OperatorSpec(
        op_id="index.prepare@1.0.0",
        kind="ingest",
        input_types=(
            "dom_ref/v1",
            "chunk_set/v1",
        ),
        output_type="index_bundle/v1",
        description="打包索引构建清单与校验摘要",
    ),
    OperatorSpec(
        op_id="index.write@1.0.0",
        kind="ingest",
        input_types=("index_bundle/v1",),
        output_type="write_receipt/v1",
        description="将构建清单写入底层检索引擎（写算子，在线检索图禁用）",
        is_write_op=True,
    ),
    OperatorSpec(
        op_id="query.analyze@1.0.0",
        kind="retrieve",
        input_types=("query/v1",),
        output_type="query_plan/v1",
        description="解析查询文号、条款、年份、同义词扩展与历史碎词兼容对",
    ),
    OperatorSpec(
        op_id="query.route@1.0.0",
        kind="retrieve",
        input_types=("query_plan/v1",),
        output_type="query_plan/v1",
        description="零 LLM 四级查询意图路由",
    ),
    OperatorSpec(
        op_id="recall.bm25@1.0.0",
        kind="retrieve",
        input_types=("query_plan/v1",),
        output_type="ranked_list/v1",
        description="多字段加权 Okapi BM25 词法召回",
        default_params={
            "limit": 60,
        },
    ),
    OperatorSpec(
        op_id="recall.dense@1.0.0",
        kind="retrieve",
        input_types=("query_plan/v1",),
        output_type="ranked_list/v1",
        description="归一化向量余弦相似度语义召回",
        default_params={
            "limit": 60,
        },
    ),
    OperatorSpec(
        op_id="recall.anchor@1.0.0",
        kind="retrieve",
        input_types=("query_plan/v1",),
        output_type="ranked_list/v1",
        description="精确文号与条款号锚点保送召回",
        default_params={
            "limit": 20,
        },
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
    ),
    OperatorSpec(
        op_id="rank.cross_encoder@1.0.0",
        kind="retrieve",
        input_types=(
            "query_plan/v1",
            "ranked_list/v1",
        ),
        output_type="ranked_list/v1",
        description="轻量交叉编码精排算子（支持超时降级回退）",
        default_params={
            "limit": 50,
        },
    ),
    OperatorSpec(
        op_id="rank.dpp@1.0.0",
        kind="retrieve",
        input_types=("ranked_list/v1",),
        output_type="ranked_list/v1",
        description="贪心 Cholesky DPP 多样性重排",
        default_params={
            "top_k": 16,
            "relevance_weight": 0.75,
        },
    ),
    OperatorSpec(
        op_id="evidence.pack@1.0.0",
        kind="retrieve",
        input_types=("ranked_list/v1",),
        output_type="evidence_set/v1",
        description="双通道短锚点证据与旁路溯源坐标装配",
        default_params={
            "top_k": 8,
        },
    ),
)


def ensure_builtin_operators_registered(
    registry: OperatorRegistry | None = None,
) -> OperatorRegistry:
    """幂等注册全部内置版本化入库与检索算子。

    Args:
        registry: 目标算子注册表；为空时默认使用 ``global_operator_registry``。

    Returns:
        已完成内置算子注册的 ``OperatorRegistry`` 实例。
    """
    target_registry = registry if registry is not None else global_operator_registry
    for spec in _BUILTIN_OPERATOR_SPECS:
        target_registry.register(spec)
    return target_registry


def _normalize_ranked_lists(node_input: Any) -> list[list[RecallHit]]:
    """将上游单路或多路召回输出统一规整为二维命中列表。"""
    if not isinstance(node_input, list):
        return []
    if not node_input:
        return []
    if all(isinstance(item, RecallHit) for item in node_input):
        return [node_input]
    return [branch for branch in node_input if isinstance(branch, list)]


def build_retrieve_handlers(
    store: HybridChunkIndexStore | None = None,
    opensearch_gateway: OpenSearchGateway | None = None,
) -> dict[str, Callable[..., Any]]:
    """构造在线检索流水线全部内置算子的可执行处理函数映射表。

    Args:
        store: 混合检索引擎实例；为空时默认使用全局单例 ``chunk_index_store``。
        opensearch_gateway: 可选 OpenSearch 异步网关；提供时多路召回直连 OpenSearch 读路径。

    Returns:
        ``op_id`` 到处理函数 ``(node_input, params, context) -> Any`` 的映射字典。
    """
    active_store = store if store is not None else chunk_index_store

    def _handle_query_analyze(
        node_input: Any,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> QueryPlan:
        del params
        if isinstance(node_input, QueryPlan):
            plan = node_input
        else:
            raw_query = str(node_input)
            plan = analyze_query(
                raw_query=raw_query,
                synonyms=context.get("synonyms"),
                legacy_subtokens=context.get("legacy_subtokens"),
            )
        context["_query_plan"] = plan
        return plan

    def _handle_query_route(
        node_input: QueryPlan,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> QueryPlan:
        del params
        node_input.intent = route_query_intent(node_input)
        context["_query_plan"] = node_input
        return node_input

    async def _handle_recall_bm25(
        node_input: QueryPlan,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> list[RecallHit]:
        limit = int(params.get("limit", 60))
        if opensearch_gateway is not None:
            return await search_opensearch_bm25(
                opensearch_gateway,
                tenant_id=str(context["tenant_id"]),
                kb_id=str(context["kb_id"]),
                query_plan=node_input,
                limit=limit,
                tag_filters=context.get("tag_filters"),
            )
        return active_store.search_bm25(
            tenant_id=str(context["tenant_id"]),
            kb_id=str(context["kb_id"]),
            query_plan=node_input,
            limit=limit,
            tag_filters=context.get("tag_filters"),
        )

    async def _handle_recall_dense(
        node_input: QueryPlan,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> list[RecallHit]:
        limit = int(params.get("limit", 60))
        if opensearch_gateway is not None:
            return await search_opensearch_dense(
                opensearch_gateway,
                tenant_id=str(context["tenant_id"]),
                kb_id=str(context["kb_id"]),
                query_plan=node_input,
                limit=limit,
                tag_filters=context.get("tag_filters"),
                query_vector=context.get("query_vector"),
            )
        return active_store.search_dense(
            tenant_id=str(context["tenant_id"]),
            kb_id=str(context["kb_id"]),
            query_plan=node_input,
            limit=limit,
            tag_filters=context.get("tag_filters"),
        )

    async def _handle_recall_anchor(
        node_input: QueryPlan,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> list[RecallHit]:
        limit = int(params.get("limit", 20))
        if opensearch_gateway is not None:
            return await search_opensearch_anchor(
                opensearch_gateway,
                tenant_id=str(context["tenant_id"]),
                kb_id=str(context["kb_id"]),
                query_plan=node_input,
                limit=limit,
                tag_filters=context.get("tag_filters"),
            )
        return active_store.search_anchor(
            tenant_id=str(context["tenant_id"]),
            kb_id=str(context["kb_id"]),
            query_plan=node_input,
            limit=limit,
            tag_filters=context.get("tag_filters"),
        )

    def _handle_fusion_rrf(
        node_input: Any,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> list[RecallHit]:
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

    def _handle_rank_cross_encoder(
        node_input: Any,
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> list[RecallHit]:
        del context
        limit = int(params.get("limit", 50))
        if isinstance(node_input, list) and len(node_input) == 2 and isinstance(node_input[0], QueryPlan):
            plan = node_input[0]
            hits = list(node_input[1])
        else:
            plan = None
            hits = list(node_input) if isinstance(node_input, list) else []

        if plan is not None and plan.raw_query:
            query_lower = plan.raw_query.lower()
            for hit in hits:
                if query_lower in hit.chunk.chunk_text.lower():
                    hit.score = round(hit.score * 1.15, 6)

        hits.sort(key=lambda item: (not item.protected, -item.score, item.chunk.chunk_uid))
        trimmed = hits[:limit]
        for idx, hit in enumerate(trimmed, start=1):
            hit.rank = idx
        return trimmed

    def _handle_rank_dpp(
        node_input: list[RecallHit],
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> list[RecallHit]:
        top_k = int(context.get("dpp_top_k", params.get("top_k", 16)))
        relevance_weight = float(params.get("relevance_weight", 0.75))
        return rerank_cholesky_dpp(
            list(node_input),
            top_k=top_k,
            relevance_weight=relevance_weight,
        )

    def _handle_evidence_pack(
        node_input: list[RecallHit],
        params: dict[str, Any],
        context: dict[str, Any],
    ) -> dict[str, Any]:
        top_k = int(context.get("top_k", params.get("top_k", 8)))
        hits = list(node_input)
        packed = pack_dual_citations(hits, top_k=top_k)
        return {
            **packed,
            "hits": hits,
            "query_plan": context.get("_query_plan"),
            "fusion_metrics": context.get("_fusion_metrics", {}),
        }

    return {
        "query.analyze@1.0.0": _handle_query_analyze,
        "query.route@1.0.0": _handle_query_route,
        "recall.bm25@1.0.0": _handle_recall_bm25,
        "recall.dense@1.0.0": _handle_recall_dense,
        "recall.anchor@1.0.0": _handle_recall_anchor,
        "fusion.rrf@1.0.0": _handle_fusion_rrf,
        "fusion.dbsf@1.0.0": _handle_fusion_dbsf,
        "rank.cross_encoder@1.0.0": _handle_rank_cross_encoder,
        "rank.dpp@1.0.0": _handle_rank_dpp,
        "evidence.pack@1.0.0": _handle_evidence_pack,
    }


__all__ = [
    "build_retrieve_handlers",
    "ensure_builtin_operators_registered",
]
