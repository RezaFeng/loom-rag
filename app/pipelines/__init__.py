# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:25:00
# @Author  : yangyuexiong
# @File    : __init__.py
"""流水线注册表、模板编译与执行编排包。"""

import os

# 在任何子模块导入 Haystack 前默认关闭外部 PostHog 遥测上报，保障离线零外网请求。
os.environ.setdefault("HAYSTACK_TELEMETRY_ENABLED", "False")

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
    build_slim_outline_roots,
)
from app.pipelines.executor import execute_pipeline
from app.pipelines.haystack_runtime import (
    PIPELINE_INPUT_NODE_ID,
    build_haystack_async_pipeline,
    build_haystack_pipeline,
    chunk_record_to_haystack_document,
    create_haystack_operator_component,
    haystack_document_to_chunk_record,
)
from app.pipelines.registry import OperatorRegistry, OperatorSpec, global_operator_registry
from app.pipelines.templates import (
    DEFAULT_HYBRID_RETRIEVE_PIPELINE,
    DEFAULT_LEXICAL_RETRIEVE_PIPELINE,
    DEFAULT_NATIVE_PDF_INGEST_PIPELINE,
    DEFAULT_PDF_INGEST_PIPELINE,
    DEFAULT_RELEASE_CODE,
    DEFAULT_RELEASE_DEFINITION,
    DEFAULT_TEXT_INGEST_PIPELINE,
    INGEST_PIPELINE_TEMPLATES,
    RETRIEVE_PIPELINE_TEMPLATES,
    resolve_pipeline_reference,
)

__all__ = [
    "DEFAULT_HYBRID_RETRIEVE_PIPELINE",
    "DEFAULT_LEXICAL_RETRIEVE_PIPELINE",
    "DEFAULT_NATIVE_PDF_INGEST_PIPELINE",
    "DEFAULT_PDF_INGEST_PIPELINE",
    "DEFAULT_RELEASE_CODE",
    "DEFAULT_RELEASE_DEFINITION",
    "DEFAULT_TEXT_INGEST_PIPELINE",
    "INGEST_PIPELINE_TEMPLATES",
    "PIPELINE_INPUT_NODE_ID",
    "RETRIEVE_PIPELINE_TEMPLATES",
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
    "build_haystack_async_pipeline",
    "build_haystack_pipeline",
    "build_slim_outline_roots",
    "chunk_record_to_haystack_document",
    "compile_pipeline",
    "create_haystack_operator_component",
    "execute_pipeline",
    "global_operator_registry",
    "haystack_document_to_chunk_record",
    "resolve_pipeline_reference",
]
