# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:25:00
# @Author  : yangyuexiong
# @File    : __init__.py
"""流水线注册表、模板编译与执行编排包（PEP 562 静态字面量惰性导出，避免纯契约导入拉起 Haystack 运行时）。"""

# ruff: noqa: F401
from __future__ import annotations

import os
from typing import TYPE_CHECKING, Any

# 在任何子模块导入 Haystack 前默认关闭外部 PostHog 遥测上报，保障离线零外网请求。
os.environ.setdefault("HAYSTACK_TELEMETRY_ENABLED", "False")

if TYPE_CHECKING:
    # 延迟导入：仅类型检查阶段导出编译子模块符号。
    from app.pipelines.compiler import CompiledNode, CompiledPipeline, compile_pipeline

    # 延迟导入：仅类型检查阶段导出数据契约子模块符号。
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

    # 延迟导入：仅类型检查阶段导出执行器符号。
    from app.pipelines.executor import execute_pipeline

    # 延迟导入：仅类型检查阶段导出 Haystack 运行时符号。
    from app.pipelines.haystack_runtime import (
        PIPELINE_INPUT_NODE_ID,
        build_haystack_async_pipeline,
        build_haystack_pipeline,
        chunk_record_to_haystack_document,
        create_haystack_operator_component,
        haystack_document_to_chunk_record,
    )

    # 延迟导入：仅类型检查阶段导出算子注册表符号。
    from app.pipelines.registry import OperatorRegistry, OperatorSpec, global_operator_registry

    # 延迟导入：仅类型检查阶段导出流水线模板符号。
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

_COMPILER_NAMES = frozenset({"CompiledNode", "CompiledPipeline", "compile_pipeline"})
_CONTRACT_NAMES = frozenset(
    {
        "ChunkRecord",
        "DOMNode",
        "ExtractedRelation",
        "PageProbeReport",
        "PipelineStageTrace",
        "QueryPlan",
        "RecallHit",
        "SourceRef",
        "UnifiedDOM",
        "build_slim_outline_roots",
    },
)
_EXECUTOR_NAMES = frozenset({"execute_pipeline"})
_HAYSTACK_NAMES = frozenset(
    {
        "PIPELINE_INPUT_NODE_ID",
        "build_haystack_async_pipeline",
        "build_haystack_pipeline",
        "chunk_record_to_haystack_document",
        "create_haystack_operator_component",
        "haystack_document_to_chunk_record",
    },
)
_REGISTRY_NAMES = frozenset({"OperatorRegistry", "OperatorSpec", "global_operator_registry"})
_TEMPLATE_NAMES = frozenset(
    {
        "DEFAULT_HYBRID_RETRIEVE_PIPELINE",
        "DEFAULT_LEXICAL_RETRIEVE_PIPELINE",
        "DEFAULT_NATIVE_PDF_INGEST_PIPELINE",
        "DEFAULT_PDF_INGEST_PIPELINE",
        "DEFAULT_RELEASE_CODE",
        "DEFAULT_RELEASE_DEFINITION",
        "DEFAULT_TEXT_INGEST_PIPELINE",
        "INGEST_PIPELINE_TEMPLATES",
        "RETRIEVE_PIPELINE_TEMPLATES",
        "resolve_pipeline_reference",
    },
)


def __getattr__(name: str) -> Any:
    if name in _COMPILER_NAMES:
        # 延迟导入：按需加载流水线编译器。
        from app.pipelines import compiler as _compiler_mod

        value = getattr(_compiler_mod, name)
    elif name in _CONTRACT_NAMES:
        # 延迟导入：按需加载纯数据契约模块。
        from app.pipelines import contracts as _contracts_mod

        value = getattr(_contracts_mod, name)
    elif name in _EXECUTOR_NAMES:
        # 延迟导入：按需加载 Haystack 流水线执行器，避免控制面导入 contracts 时拉起 Haystack。
        from app.pipelines import executor as _executor_mod

        value = getattr(_executor_mod, name)
    elif name in _HAYSTACK_NAMES:
        # 延迟导入：按需加载 Haystack 运行时桥接模块。
        from app.pipelines import haystack_runtime as _haystack_mod

        value = getattr(_haystack_mod, name)
    elif name in _REGISTRY_NAMES:
        # 延迟导入：按需加载算子注册表模块。
        from app.pipelines import registry as _registry_mod

        value = getattr(_registry_mod, name)
    elif name in _TEMPLATE_NAMES:
        # 延迟导入：按需加载内置流水线模板模块。
        from app.pipelines import templates as _templates_mod

        value = getattr(_templates_mod, name)
    else:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    globals()[name] = value
    return value


__all__ = sorted(_COMPILER_NAMES | _CONTRACT_NAMES | _EXECUTOR_NAMES | _HAYSTACK_NAMES | _REGISTRY_NAMES | _TEMPLATE_NAMES)
