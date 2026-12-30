# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:25:00
# @Author  : yangyuexiong
# @File    : templates.py
"""版本化默认入库（五类输入族）、检索流水线模板、引用解析器与企业默认发布定义。"""

import copy
import hashlib
import json
import re
from collections import OrderedDict
from functools import lru_cache
from pathlib import Path
from typing import Any

import yaml

from app.core.custom_exception import CustomException
from app.pipelines.compiler import CompiledPipeline, compile_pipeline
from app.pipelines.registry import OperatorRegistry, global_operator_registry

_PIPELINES_DIR = Path(__file__).resolve().parents[2] / "pipelines"
_PIPELINE_REF_PATTERN = re.compile(r"^(?P<name>[A-Za-z0-9][A-Za-z0-9._-]*)(?:@(?P<version>\d+))?$")
_YAML_SAFE_LOADER = getattr(yaml, "CSafeLoader", yaml.SafeLoader)
_MAX_COMPILED_CACHE_ENTRIES = 256
_COMPILED_PIPELINE_CACHE: OrderedDict[tuple[int, int, str], CompiledPipeline] = OrderedDict()

DEFAULT_RELEASE_CODE = "default-enterprise@1"

DEFAULT_PDF_INGEST_PIPELINE: dict[str, Any] = {
    "kind": "ingest",
    "name": "pdf-multimodal",
    "version": 1,
    "input": "source_ref/v1",
    "nodes": [
        {
            "id": "pages",
            "op": "pdf.decode@1.0.0",
            "from": "input",
        },
        {
            "id": "probed",
            "op": "page.probe@1.0.0",
            "from": "pages",
        },
        {
            "id": "page_vision",
            "op": "vision.page_parse@1.0.0",
            "from": "probed",
            "with": {
                "window_pages": 32,
                "mixed_missing": "strict",
            },
        },
        {
            "id": "tree",
            "op": "dom.assemble@1.0.0",
            "from": "page_vision",
        },
        {
            "id": "repaired",
            "op": "structure.repair@1.0.0",
            "from": "tree",
        },
        {
            "id": "figures",
            "op": "vision.figure_parse@1.0.0",
            "from": "repaired",
        },
        {
            "id": "tables",
            "op": "table.normalize@1.0.0",
            "from": "figures",
            "with": {
                "split_kv_headers": True,
                "stitch_cross_page_tables": True,
                "drop_empty_tables": False,
            },
        },
        {
            "id": "chunks",
            "op": "chunk.hybrid@1.0.0",
            "from": "tables",
            "with": {
                "target_tokens": 640,
                "max_table_rows_per_chunk": 12,
            },
        },
        {
            "id": "tagged",
            "op": "tag.skeleton@1.0.0",
            "from": [
                "tables",
                "chunks",
            ],
        },
        {
            "id": "bundle",
            "op": "index.prepare@1.0.0",
            "from": [
                "tables",
                "tagged",
            ],
        },
    ],
    "output": "bundle",
}

DEFAULT_NATIVE_PDF_INGEST_PIPELINE: dict[str, Any] = {
    "kind": "ingest",
    "name": "native-pdf",
    "version": 1,
    "input": "source_ref/v1",
    "nodes": [
        {
            "id": "pages",
            "op": "pdf.decode@1.0.0",
            "from": "input",
        },
        {
            "id": "probed",
            "op": "page.probe@1.0.0",
            "from": "pages",
        },
        {
            "id": "tree",
            "op": "dom.assemble@1.0.0",
            "from": "probed",
            "with": {
                "allow_partial_vision": True,
            },
        },
        {
            "id": "repaired",
            "op": "structure.repair@1.0.0",
            "from": "tree",
        },
        {
            "id": "tables",
            "op": "table.normalize@1.0.0",
            "from": "repaired",
            "with": {
                "split_kv_headers": True,
                "stitch_cross_page_tables": True,
                "drop_empty_tables": False,
            },
        },
        {
            "id": "chunks",
            "op": "chunk.hybrid@1.0.0",
            "from": "tables",
            "with": {
                "target_tokens": 640,
                "max_table_rows_per_chunk": 12,
            },
        },
        {
            "id": "tagged",
            "op": "tag.skeleton@1.0.0",
            "from": [
                "tables",
                "chunks",
            ],
        },
        {
            "id": "bundle",
            "op": "index.prepare@1.0.0",
            "from": [
                "tables",
                "tagged",
            ],
        },
    ],
    "output": "bundle",
}

DEFAULT_IMAGE_INGEST_PIPELINE: dict[str, Any] = {
    "kind": "ingest",
    "name": "image-vision",
    "version": 1,
    "input": "source_ref/v1",
    "nodes": [
        {
            "id": "pages",
            "op": "image.decode@1.0.0",
            "from": "input",
        },
        {
            "id": "probed",
            "op": "page.probe@1.0.0",
            "from": "pages",
        },
        {
            "id": "page_vision",
            "op": "vision.page_parse@1.0.0",
            "from": "probed",
            "with": {
                "window_pages": 32,
                "mixed_missing": "strict",
            },
        },
        {
            "id": "tree",
            "op": "dom.assemble@1.0.0",
            "from": "page_vision",
        },
        {
            "id": "repaired",
            "op": "structure.repair@1.0.0",
            "from": "tree",
            "with": {
                "demote_running_furniture": False,
            },
        },
        {
            "id": "figures",
            "op": "vision.figure_parse@1.0.0",
            "from": "repaired",
        },
        {
            "id": "tables",
            "op": "table.normalize@1.0.0",
            "from": "figures",
            "with": {
                "split_kv_headers": True,
                "stitch_cross_page_tables": True,
                "drop_empty_tables": False,
            },
        },
        {
            "id": "chunks",
            "op": "chunk.hybrid@1.0.0",
            "from": "tables",
            "with": {
                "target_tokens": 640,
                "max_table_rows_per_chunk": 12,
            },
        },
        {
            "id": "tagged",
            "op": "tag.skeleton@1.0.0",
            "from": [
                "tables",
                "chunks",
            ],
        },
        {
            "id": "bundle",
            "op": "index.prepare@1.0.0",
            "from": [
                "tables",
                "tagged",
            ],
        },
    ],
    "output": "bundle",
}

DEFAULT_OFFICE_INGEST_PIPELINE: dict[str, Any] = {
    "kind": "ingest",
    "name": "office-document",
    "version": 1,
    "input": "source_ref/v1",
    "nodes": [
        {
            "id": "pages",
            "op": "office.decode@1.0.0",
            "from": "input",
        },
        {
            "id": "probed",
            "op": "page.probe@1.0.0",
            "from": "pages",
        },
        {
            "id": "page_vision",
            "op": "vision.page_parse@1.0.0",
            "from": "probed",
            "with": {
                "window_pages": 32,
                "mixed_missing": "strict",
            },
        },
        {
            "id": "tree",
            "op": "dom.assemble@1.0.0",
            "from": "page_vision",
        },
        {
            "id": "repaired",
            "op": "structure.repair@1.0.0",
            "from": "tree",
        },
        {
            "id": "figures",
            "op": "vision.figure_parse@1.0.0",
            "from": "repaired",
        },
        {
            "id": "tables",
            "op": "table.normalize@1.0.0",
            "from": "figures",
            "with": {
                "split_kv_headers": True,
                "stitch_cross_page_tables": True,
                "drop_empty_tables": False,
            },
        },
        {
            "id": "chunks",
            "op": "chunk.hybrid@1.0.0",
            "from": "tables",
            "with": {
                "target_tokens": 640,
                "max_table_rows_per_chunk": 12,
            },
        },
        {
            "id": "tagged",
            "op": "tag.skeleton@1.0.0",
            "from": [
                "tables",
                "chunks",
            ],
        },
        {
            "id": "bundle",
            "op": "index.prepare@1.0.0",
            "from": [
                "tables",
                "tagged",
            ],
        },
    ],
    "output": "bundle",
}

DEFAULT_SPREADSHEET_INGEST_PIPELINE: dict[str, Any] = {
    "kind": "ingest",
    "name": "spreadsheet-table",
    "version": 1,
    "input": "source_ref/v1",
    "nodes": [
        {
            "id": "sheets",
            "op": "sheet.decode@1.0.0",
            "from": "input",
        },
        {
            "id": "probed",
            "op": "page.probe@1.0.0",
            "from": "sheets",
        },
        {
            "id": "tree",
            "op": "dom.assemble@1.0.0",
            "from": "probed",
        },
        {
            "id": "figures",
            "op": "vision.figure_parse@1.0.0",
            "from": "tree",
        },
        {
            "id": "tables",
            "op": "table.normalize@1.0.0",
            "from": "figures",
            "with": {
                "split_kv_headers": True,
                "stitch_cross_page_tables": False,
                "drop_empty_tables": True,
            },
        },
        {
            "id": "chunks",
            "op": "chunk.hybrid@1.0.0",
            "from": "tables",
            "with": {
                "target_tokens": 640,
                "max_table_rows_per_chunk": 12,
                "profile": "table",
            },
        },
        {
            "id": "tagged",
            "op": "tag.skeleton@1.0.0",
            "from": [
                "tables",
                "chunks",
            ],
        },
        {
            "id": "bundle",
            "op": "index.prepare@1.0.0",
            "from": [
                "tables",
                "tagged",
            ],
        },
    ],
    "output": "bundle",
}

DEFAULT_TEXT_INGEST_PIPELINE: dict[str, Any] = {
    "kind": "ingest",
    "name": "structured-text",
    "version": 1,
    "input": "source_ref/v1",
    "nodes": [
        {
            "id": "decoded",
            "op": "text.decode@1.0.0",
            "from": "input",
        },
        {
            "id": "probed",
            "op": "page.probe@1.0.0",
            "from": "decoded",
        },
        {
            "id": "tree",
            "op": "dom.assemble@1.0.0",
            "from": "probed",
        },
        {
            "id": "repaired",
            "op": "structure.repair@1.0.0",
            "from": "tree",
            "with": {
                "demote_running_furniture": False,
            },
        },
        {
            "id": "tables",
            "op": "table.normalize@1.0.0",
            "from": "repaired",
            "with": {
                "split_kv_headers": True,
                "stitch_cross_page_tables": False,
                "drop_empty_tables": False,
            },
        },
        {
            "id": "chunks",
            "op": "chunk.hybrid@1.0.0",
            "from": "tables",
            "with": {
                "target_tokens": 640,
                "max_table_rows_per_chunk": 12,
            },
        },
        {
            "id": "tagged",
            "op": "tag.skeleton@1.0.0",
            "from": [
                "tables",
                "chunks",
            ],
        },
        {
            "id": "bundle",
            "op": "index.prepare@1.0.0",
            "from": [
                "tables",
                "tagged",
            ],
        },
    ],
    "output": "bundle",
}

INGEST_PIPELINE_TEMPLATES: dict[str, dict[str, Any]] = {
    "pdf-multimodal": DEFAULT_PDF_INGEST_PIPELINE,
    "native-pdf": DEFAULT_NATIVE_PDF_INGEST_PIPELINE,
    "image-vision": DEFAULT_IMAGE_INGEST_PIPELINE,
    "office-document": DEFAULT_OFFICE_INGEST_PIPELINE,
    "spreadsheet-table": DEFAULT_SPREADSHEET_INGEST_PIPELINE,
    "structured-text": DEFAULT_TEXT_INGEST_PIPELINE,
}

DEFAULT_HYBRID_RETRIEVE_PIPELINE: dict[str, Any] = {
    "kind": "retrieve",
    "name": "enterprise-hybrid",
    "version": 1,
    "input": "query/v1",
    "nodes": [
        {
            "id": "plan",
            "op": "query.analyze@1.0.0",
            "from": "input",
        },
        {
            "id": "routed",
            "op": "query.route@1.0.0",
            "from": "plan",
        },
        {
            "id": "lexical",
            "op": "recall.bm25@1.0.0",
            "from": "routed",
            "with": {
                "limit": 60,
            },
        },
        {
            "id": "semantic",
            "op": "recall.dense@1.0.0",
            "from": "routed",
            "with": {
                "limit": 60,
            },
            "timeout_ms": 800,
            "on_unavailable": "skip",
        },
        {
            "id": "anchor",
            "op": "recall.anchor@1.0.0",
            "from": "routed",
            "with": {
                "limit": 20,
            },
            "on_unavailable": "skip",
        },
        {
            "id": "fused",
            "op": "fusion.dbsf@1.0.0",
            "from": [
                "lexical",
                "semantic",
                "anchor",
            ],
            "with": {
                "k": 60,
            },
        },
        {
            "id": "visible",
            "op": "gate.pg_visibility@1.0.0",
            "from": "fused",
        },
        {
            "id": "expanded",
            "op": "graph.hierarchy_ref_walk@1.0.0",
            "from": "visible",
            "with": {
                "max_hops": 1,
                "max_extra": 4,
                "expand_parent": True,
            },
        },
        {
            "id": "multihop",
            "op": "recall.stat_multihop@1.0.0",
            "from": "expanded",
            "with": {
                "max_terms": 4,
                "limit": 20,
                "confidence_threshold": 0.55,
            },
            "on_unavailable": {
                "use": "expanded",
            },
        },
        {
            "id": "amended",
            "op": "policy.amends_co_recall@1.0.0",
            "from": "multihop",
        },
        {
            "id": "reranked",
            "op": "rank.cross_encoder@1.0.0",
            "from": [
                "routed",
                "amended",
            ],
            "with": {
                "limit": 50,
            },
            "timeout_ms": 450,
            "on_unavailable": {
                "use": "amended",
            },
        },
        {
            "id": "ranked",
            "op": "rank.dpp@1.0.0",
            "from": "reranked",
            "with": {
                "top_k": 16,
                "relevance_weight": 0.75,
            },
            "timeout_ms": 450,
            "on_unavailable": {
                "use": "reranked",
            },
        },
        {
            "id": "evidence",
            "op": "evidence.pack@1.0.0",
            "from": "ranked",
            "with": {
                "top_k": 8,
                "max_tokens": 3500,
            },
        },
    ],
    "output": "evidence",
}

DEFAULT_LEXICAL_RETRIEVE_PIPELINE: dict[str, Any] = {
    "kind": "retrieve",
    "name": "lexical-fast",
    "version": 1,
    "input": "query/v1",
    "nodes": [
        {
            "id": "plan",
            "op": "query.analyze@1.0.0",
            "from": "input",
        },
        {
            "id": "routed",
            "op": "query.route@1.0.0",
            "from": "plan",
        },
        {
            "id": "lexical",
            "op": "recall.bm25@1.0.0",
            "from": "routed",
            "with": {
                "limit": 60,
            },
        },
        {
            "id": "anchor",
            "op": "recall.anchor@1.0.0",
            "from": "routed",
            "with": {
                "limit": 20,
            },
            "on_unavailable": "skip",
        },
        {
            "id": "fused",
            "op": "fusion.rrf@1.0.0",
            "from": [
                "lexical",
                "anchor",
            ],
            "with": {
                "k": 60,
            },
        },
        {
            "id": "visible",
            "op": "gate.pg_visibility@1.0.0",
            "from": "fused",
        },
        {
            "id": "amended",
            "op": "policy.amends_co_recall@1.0.0",
            "from": "visible",
        },
        {
            "id": "evidence",
            "op": "evidence.pack@1.0.0",
            "from": "amended",
            "with": {
                "top_k": 8,
                "max_tokens": 3500,
            },
        },
    ],
    "output": "evidence",
}

DEFAULT_ONTOLOGY_RETRIEVE_PIPELINE: dict[str, Any] = {
    "kind": "retrieve",
    "name": "ontology-assisted",
    "version": 1,
    "input": "query/v1",
    "nodes": [
        {
            "id": "plan",
            "op": "query.analyze@1.0.0",
            "from": "input",
        },
        {
            "id": "routed",
            "op": "query.route@1.0.0",
            "from": "plan",
        },
        {
            "id": "lexical",
            "op": "recall.bm25@1.0.0",
            "from": "routed",
            "with": {
                "limit": 60,
            },
        },
        {
            "id": "semantic",
            "op": "recall.dense@1.0.0",
            "from": "routed",
            "with": {
                "limit": 60,
            },
            "timeout_ms": 800,
            "on_unavailable": "skip",
        },
        {
            "id": "concept",
            "op": "recall.concept@1.0.0",
            "from": "routed",
            "with": {
                "limit": 40,
                "expand_direction": "both",
            },
            "timeout_ms": 800,
            "on_unavailable": "skip",
        },
        {
            "id": "fused",
            "op": "fusion.rrf@1.0.0",
            "from": [
                "lexical",
                "semantic",
                "concept",
            ],
            "with": {
                "k": 60,
            },
        },
        {
            "id": "visible",
            "op": "gate.pg_visibility@1.0.0",
            "from": "fused",
        },
        {
            "id": "expanded",
            "op": "graph.hierarchy_ref_walk@1.0.0",
            "from": "visible",
            "with": {
                "max_hops": 1,
                "max_extra": 4,
                "expand_parent": True,
            },
        },
        {
            "id": "amended",
            "op": "policy.amends_co_recall@1.0.0",
            "from": "expanded",
        },
        {
            "id": "applicable",
            "op": "evidence.applicability@1.0.0",
            "from": "amended",
            "with": {
                "filter_excluded": False,
                "filter_mismatched": False,
            },
            "timeout_ms": 1000,
            "on_unavailable": {
                "use": "amended",
            },
        },
        {
            "id": "ranked",
            "op": "rank.dpp@1.0.0",
            "from": "applicable",
            "with": {
                "top_k": 16,
                "relevance_weight": 0.75,
            },
            "timeout_ms": 450,
            "on_unavailable": {
                "use": "applicable",
            },
        },
        {
            "id": "evidence",
            "op": "evidence.pack@1.0.0",
            "from": "ranked",
            "with": {
                "top_k": 8,
                "max_tokens": 3500,
            },
        },
    ],
    "output": "evidence",
}

RETRIEVE_PIPELINE_TEMPLATES: dict[str, dict[str, Any]] = {
    "enterprise-hybrid": DEFAULT_HYBRID_RETRIEVE_PIPELINE,
    "lexical-fast": DEFAULT_LEXICAL_RETRIEVE_PIPELINE,
    "lexical-only": DEFAULT_LEXICAL_RETRIEVE_PIPELINE,
    "ontology-assisted": DEFAULT_ONTOLOGY_RETRIEVE_PIPELINE,
}


@lru_cache(maxsize=64)
def _load_yaml_template_definition(base_name: str) -> dict[str, Any] | None:
    """按模板基名读取并缓存 ``pipelines/<name>.yaml`` 原始字典定义。"""
    yaml_path = _PIPELINES_DIR / f"{base_name}.yaml"
    if not yaml_path.is_file():
        return None
    loaded = yaml.load(yaml_path.read_text(encoding="utf-8"), Loader=_YAML_SAFE_LOADER)  # noqa: S506
    if isinstance(loaded, dict) and loaded.get("kind") in ("ingest", "retrieve"):
        return loaded
    return None


def _resolve_template_candidate(
    ref_or_def: dict[str, Any] | str,
    *,
    expected_kind: str | None = None,
) -> tuple[dict[str, Any] | str, bool]:
    """解析模板引用并返回 ``(definition, is_builtin_template)``（不复制只读模板字典）。"""
    if isinstance(ref_or_def, dict):
        return ref_or_def, False

    if not isinstance(ref_or_def, str):
        return ref_or_def, False

    stripped = ref_or_def.strip()
    if not stripped:
        raise CustomException(
            status_code=400,
            detail="流水线定义或模板引用不能为空",
            custom_code=40020,
        )

    match = _PIPELINE_REF_PATTERN.match(stripped)
    if match is None:
        return ref_or_def, False

    base_name = match.group("name")
    raw_version = match.group("version")
    requested_version = int(raw_version) if raw_version is not None else None

    if expected_kind == "retrieve":
        search_tables = (RETRIEVE_PIPELINE_TEMPLATES, INGEST_PIPELINE_TEMPLATES)
    else:
        search_tables = (INGEST_PIPELINE_TEMPLATES, RETRIEVE_PIPELINE_TEMPLATES)

    candidate: dict[str, Any] | None = None
    for table in search_tables:
        if base_name in table:
            candidate = table[base_name]
            break

    if candidate is None:
        candidate = _load_yaml_template_definition(base_name)

    if candidate is None:
        raise CustomException(
            status_code=400,
            detail=f"未找到流水线模板引用: {stripped}",
            custom_code=40020,
        )

    if requested_version is not None and int(candidate.get("version", 0)) != requested_version:
        raise CustomException(
            status_code=400,
            detail=f"流水线模板引用版本不匹配: {stripped}（可用版本: {candidate.get('version')}）",
            custom_code=40020,
        )

    return candidate, True


def resolve_pipeline_reference(
    ref_or_def: dict[str, Any] | str,
    *,
    expected_kind: str | None = None,
) -> dict[str, Any] | str:
    """将模板引用字符串（如 ``pdf-multimodal@1``、``native-pdf@1``、``enterprise-hybrid@1``）解析为流水线定义字典。

    完整字典定义或包含多行/键值语法的原始 YAML 字符串保持原样透传给编译器。

    Args:
        ref_or_def: 流水线定义字典、原始 YAML 文本或 ``<name>@<version>`` 模板引用字符串。
        expected_kind: 可选预期流水线类型（``ingest`` 或 ``retrieve``），用于同名模板消歧。

    Returns:
        解析得到的流水线定义字典，或保持原样的原始 YAML 文本。

    Raises:
        CustomException: 当传入空字符串或无法匹配到对应版本模板引用时抛出 40020 异常。
    """
    resolved, is_template = _resolve_template_candidate(ref_or_def, expected_kind=expected_kind)
    if is_template and isinstance(resolved, dict):
        return copy.deepcopy(resolved)
    return resolved


def _pipeline_definition_digest(definition: dict[str, Any] | str) -> str:
    """为内置模板或自定义流水线定义计算确定性 SHA-256 缓存摘要。"""
    if isinstance(definition, str):
        return hashlib.sha256(definition.encode("utf-8")).hexdigest()
    canonical = json.dumps(definition, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def compile_cached_pipeline(
    ref_or_def: dict[str, Any] | str,
    *,
    expected_kind: str | None = None,
    registry: OperatorRegistry | None = None,
) -> CompiledPipeline:
    """按定义摘要缓存并复用已编译的内置/模板 ``CompiledPipeline``（不可变对象零重编）。"""
    active_registry = registry if registry is not None else global_operator_registry
    resolved, _is_template = _resolve_template_candidate(ref_or_def, expected_kind=expected_kind)
    try:
        digest = _pipeline_definition_digest(resolved)
    except TypeError:
        return compile_pipeline(resolved, registry=active_registry)

    cache_key = (id(active_registry), len(active_registry.list_specs()), digest)
    cached = _COMPILED_PIPELINE_CACHE.get(cache_key)
    if cached is not None:
        _COMPILED_PIPELINE_CACHE.move_to_end(cache_key)
        return cached

    compiled = compile_pipeline(resolved, registry=active_registry)
    _COMPILED_PIPELINE_CACHE[cache_key] = compiled
    while len(_COMPILED_PIPELINE_CACHE) > _MAX_COMPILED_CACHE_ENTRIES:
        _COMPILED_PIPELINE_CACHE.popitem(last=False)
    return compiled


DEFAULT_RELEASE_DEFINITION: dict[str, Any] = {
    "kind": "release",
    "name": "default-enterprise",
    "version": 1,
    "ingest_routes": {
        "application/pdf": DEFAULT_PDF_INGEST_PIPELINE,
        "application/ofd": DEFAULT_PDF_INGEST_PIPELINE,
        "image/png": DEFAULT_IMAGE_INGEST_PIPELINE,
        "image/jpeg": DEFAULT_IMAGE_INGEST_PIPELINE,
        "image/tiff": DEFAULT_IMAGE_INGEST_PIPELINE,
        "image/gif": DEFAULT_IMAGE_INGEST_PIPELINE,
        "image/webp": DEFAULT_IMAGE_INGEST_PIPELINE,
        "application/vnd.openxmlformats-officedocument.wordprocessingml.document": DEFAULT_OFFICE_INGEST_PIPELINE,
        "application/msword": DEFAULT_OFFICE_INGEST_PIPELINE,
        "application/vnd.openxmlformats-officedocument.presentationml.presentation": DEFAULT_OFFICE_INGEST_PIPELINE,
        "application/vnd.ms-powerpoint": DEFAULT_OFFICE_INGEST_PIPELINE,
        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet": DEFAULT_SPREADSHEET_INGEST_PIPELINE,
        "application/vnd.ms-excel.sheet.binary.macroenabled.12": DEFAULT_SPREADSHEET_INGEST_PIPELINE,
        "application/vnd.ms-excel": DEFAULT_SPREADSHEET_INGEST_PIPELINE,
        "application/vnd.oasis.opendocument.spreadsheet": DEFAULT_SPREADSHEET_INGEST_PIPELINE,
        "text/csv": DEFAULT_SPREADSHEET_INGEST_PIPELINE,
        "text/html": DEFAULT_TEXT_INGEST_PIPELINE,
        "text/markdown": DEFAULT_TEXT_INGEST_PIPELINE,
        "text/plain": DEFAULT_TEXT_INGEST_PIPELINE,
    },
    "retrieve_profiles": {
        "default": DEFAULT_HYBRID_RETRIEVE_PIPELINE,
        "fast": DEFAULT_LEXICAL_RETRIEVE_PIPELINE,
    },
    "index_contract": {
        "schema": "chunks/v1",
        "analyzer": "zh_v1",
        "vector_provider": "qdrant",
        "allow_lexical_fallback": True,
        "embedding": {
            "model": "sparse_local_v1",
            "revision": "r1",
            "dimensions": 1024,
            "metric": "cosine",
        },
    },
    "policies": [
        "current-version@1",
        "source-required@1",
        "amends-co-recall@1",
    ],
}

__all__ = [
    "DEFAULT_HYBRID_RETRIEVE_PIPELINE",
    "DEFAULT_IMAGE_INGEST_PIPELINE",
    "DEFAULT_LEXICAL_RETRIEVE_PIPELINE",
    "DEFAULT_NATIVE_PDF_INGEST_PIPELINE",
    "DEFAULT_OFFICE_INGEST_PIPELINE",
    "DEFAULT_ONTOLOGY_RETRIEVE_PIPELINE",
    "DEFAULT_PDF_INGEST_PIPELINE",
    "DEFAULT_RELEASE_CODE",
    "DEFAULT_RELEASE_DEFINITION",
    "DEFAULT_SPREADSHEET_INGEST_PIPELINE",
    "DEFAULT_TEXT_INGEST_PIPELINE",
    "INGEST_PIPELINE_TEMPLATES",
    "RETRIEVE_PIPELINE_TEMPLATES",
    "compile_cached_pipeline",
    "resolve_pipeline_reference",
]
