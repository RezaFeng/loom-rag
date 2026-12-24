# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:25:00
# @Author  : yangyuexiong
# @File    : __init__.py
"""流水线注册表、模板编译与执行编排包。"""

from app.pipelines.compiler import CompiledNode, CompiledPipeline, compile_pipeline
from app.pipelines.contracts import (
    ChunkRecord,
    DOMNode,
    ExtractedRelation,
    PageProbeReport,
    PipelineStageTrace,
    QueryPlan,
    RecallHit,
    SourceRef,
    UnifiedDOM,
)
from app.pipelines.executor import execute_pipeline
from app.pipelines.registry import OperatorRegistry, OperatorSpec, global_operator_registry
from app.pipelines.templates import (
    DEFAULT_HYBRID_RETRIEVE_PIPELINE,
    DEFAULT_LEXICAL_RETRIEVE_PIPELINE,
    DEFAULT_PDF_INGEST_PIPELINE,
    DEFAULT_RELEASE_CODE,
    DEFAULT_RELEASE_DEFINITION,
    DEFAULT_TEXT_INGEST_PIPELINE,
)

__all__ = [
    "DEFAULT_HYBRID_RETRIEVE_PIPELINE",
    "DEFAULT_LEXICAL_RETRIEVE_PIPELINE",
    "DEFAULT_PDF_INGEST_PIPELINE",
    "DEFAULT_RELEASE_CODE",
    "DEFAULT_RELEASE_DEFINITION",
    "DEFAULT_TEXT_INGEST_PIPELINE",
    "ChunkRecord",
    "CompiledNode",
    "CompiledPipeline",
    "DOMNode",
    "ExtractedRelation",
    "OperatorRegistry",
    "OperatorSpec",
    "PageProbeReport",
    "PipelineStageTrace",
    "QueryPlan",
    "RecallHit",
    "SourceRef",
    "UnifiedDOM",
    "compile_pipeline",
    "execute_pipeline",
    "global_operator_registry",
]
