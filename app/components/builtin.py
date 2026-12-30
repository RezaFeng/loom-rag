# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:28:00
# @Author  : yangyuexiong
# @File    : builtin.py
"""内置版本化流水线算子统一注册入口与解析/本体/检索处理句柄导出。"""

from collections.abc import Callable, Collection
from typing import Any

from app.components.ontology import (
    ONTOLOGY_OPERATOR_SPECS,
    ApplicabilityRulesPort,
    ConceptRecallPort,
    OntologyExtractPort,
    OntologyLinkPort,
    OntologyResolvePort,
    OntologyValidatePort,
    build_ontology_handlers,
    build_ontology_ingest_handlers,
    build_ontology_retrieve_handlers,
)
from app.components.parsing import PARSING_OPERATOR_SPECS, TaxonomyPoolPort
from app.components.parsing import build_ingest_handlers as _build_parsing_ingest_handlers
from app.components.retrieval import (
    RETRIEVAL_OPERATOR_SPECS,
    AmendsCoRecallCallback,
    AnchorRecallCallback,
    EvidenceHydrateCallback,
    HierarchyRefWalkCallback,
    VisibilityGateCallback,
)
from app.components.retrieval import build_retrieve_handlers as _build_core_retrieve_handlers
from app.core.enums import QoSPriority
from app.documents.tagging import ChatCompletionsGateway
from app.documents.window_runner import (
    CancelCheckCallback,
    PageVisionResolver,
    WindowBudgetConfig,
    WindowCheckpointLoader,
    WindowCheckpointSaver,
    WindowCheckpointSink,
)
from app.integrations.model_gateway import ModelGatewayClient
from app.integrations.vector_store import HybridVectorStore
from app.integrations.vision_spi import VisionProviderRegistry
from app.pipelines.registry import (
    OperatorRegistry,
    OperatorSpec,
    global_operator_registry,
)

_BUILTIN_OPERATOR_SPECS: tuple[OperatorSpec, ...] = (
    *PARSING_OPERATOR_SPECS,
    *RETRIEVAL_OPERATOR_SPECS,
    *ONTOLOGY_OPERATOR_SPECS,
)


def build_ingest_handlers(
    *,
    doc_title: str,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    doc_version: int,
    build_uid: str,
    vision_policy: str = "strict",
    caller_tags: list[str] | None = None,
    vision_resolver: PageVisionResolver | None = None,
    vision_registry: VisionProviderRegistry | None = None,
    window_budget: WindowBudgetConfig | None = None,
    on_window_checkpoint: WindowCheckpointSink | None = None,
    save_window_checkpoint: WindowCheckpointSaver | None = None,
    load_latest_window_checkpoint: WindowCheckpointLoader | None = None,
    is_cancelled: CancelCheckCallback | None = None,
    taxonomy_pool_port: TaxonomyPoolPort | None = None,
    tag_gateway: ChatCompletionsGateway | None = None,
    qos_priority: QoSPriority = QoSPriority.P1_FASTTRACK,
) -> dict[str, Callable[..., Any]]:
    """构造全部内置入库算子（解析算子 + 本体入库算子）的可执行处理函数映射表。"""
    handlers = _build_parsing_ingest_handlers(
        doc_title=doc_title,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=doc_uid,
        doc_version=doc_version,
        build_uid=build_uid,
        vision_policy=vision_policy,
        caller_tags=caller_tags,
        vision_resolver=vision_resolver,
        vision_registry=vision_registry,
        window_budget=window_budget,
        on_window_checkpoint=on_window_checkpoint,
        save_window_checkpoint=save_window_checkpoint,
        load_latest_window_checkpoint=load_latest_window_checkpoint,
        is_cancelled=is_cancelled,
        taxonomy_pool_port=taxonomy_pool_port,
        tag_gateway=tag_gateway,
        qos_priority=qos_priority,
    )
    handlers.update(build_ontology_ingest_handlers())
    return handlers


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
    active_policies: Collection[str] | None = None,
) -> dict[str, Callable[..., Any]]:
    """构造全部内置在线检索算子（核心检索算子 + 本体检索与适用性算子）的处理函数映射表。"""
    handlers = _build_core_retrieve_handlers(
        vector_store=vector_store,
        model_gateway=model_gateway,
        reranker_model=reranker_model,
        evidence_hydrate_callback=evidence_hydrate_callback,
        anchor_recall_callback=anchor_recall_callback,
        visibility_gate_callback=visibility_gate_callback,
        amends_callback=amends_callback,
        hierarchy_ref_walk_callback=hierarchy_ref_walk_callback,
        active_policies=active_policies,
    )
    handlers.update(build_ontology_retrieve_handlers())
    return handlers


def ensure_builtin_operators_registered(
    registry: OperatorRegistry | None = None,
) -> OperatorRegistry:
    """幂等注册全部内置版本化入库、本体与检索算子。

    Args:
        registry: 目标算子注册表；为空时默认使用 ``global_operator_registry``。

    Returns:
        已完成内置算子注册的 ``OperatorRegistry`` 实例。
    """
    target_registry = registry if registry is not None else global_operator_registry
    for spec in _BUILTIN_OPERATOR_SPECS:
        target_registry.register(spec)
    return target_registry


__all__ = [
    "ONTOLOGY_OPERATOR_SPECS",
    "PARSING_OPERATOR_SPECS",
    "RETRIEVAL_OPERATOR_SPECS",
    "AmendsCoRecallCallback",
    "AnchorRecallCallback",
    "ApplicabilityRulesPort",
    "ConceptRecallPort",
    "EvidenceHydrateCallback",
    "HierarchyRefWalkCallback",
    "OntologyExtractPort",
    "OntologyLinkPort",
    "OntologyResolvePort",
    "OntologyValidatePort",
    "VisibilityGateCallback",
    "build_ingest_handlers",
    "build_ontology_handlers",
    "build_ontology_ingest_handlers",
    "build_ontology_retrieve_handlers",
    "build_retrieve_handlers",
    "ensure_builtin_operators_registered",
]
