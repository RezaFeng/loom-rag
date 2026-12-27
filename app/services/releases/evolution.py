# -*- coding: utf-8 -*-
# @Time    : 2026-12-27 00:55:00
# @Author  : yangyuexiong
# @File    : evolution.py
"""PR09 不可变方案演进、依赖摘要影响分析、双代际回填、增量水位追平、CAS 切换与安全回滚服务。"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from typing import Any, cast

from loguru import logger
from sqlalchemy import select, update
from sqlalchemy.engine import CursorResult
from sqlalchemy.ext.asyncio import AsyncSession

from app.components.builtin import ensure_builtin_operators_registered
from app.core.config import BaseConfig
from app.core.custom_exception import CustomException
from app.core.enums import BBoxPrecision, BuildStatus, ContentLayer, DocumentLifecycleStatus, IngestRunStatus, ReleaseStatus
from app.documents.chunker import chunk_unified_dom
from app.documents.docpack import DocPackRangeReader
from app.integrations.model_gateway import ModelGatewayClient
from app.integrations.opensearch import (
    DEFAULT_DENSE_VECTOR_DIM,
    OpenSearchGateway,
    build_chunk_index_name,
    ensure_chunk_index,
)
from app.integrations.storage import RustFSClient
from app.models.base import shanghai_now
from app.models.document import KbActivePointer, KbDocBuild, KbDocChunk, KbDocTree, KbDocument, KbIngestRun
from app.models.release import KbBinding, KbRelease
from app.pipelines.compiler import CompiledPipeline, compile_pipeline
from app.pipelines.contracts import ChunkRecord, DOMNode, UnifiedDOM
from app.pipelines.templates import DEFAULT_RELEASE_DEFINITION, resolve_pipeline_reference
from app.retrieval.index_backend import HybridChunkIndexStore, chunk_record_from_orm, compute_sparse_vector
from app.services.access.service import record_audit_log
from app.services.ingestion.mutations import reschedule_stale_generation_runs_in_tx
from app.services.publication.indexer import index_and_verify_build
from app.services.publication.mutations import (
    delete_active_pointer_for_generation_in_tx,
    persist_backfill_artifacts_in_tx,
    register_backfill_published_build_in_tx,
    upsert_active_pointer_for_generation_in_tx,
)
from app.utils.uuid_tools import deterministic_uuid5, generate_uuid7

RECOMPUTE_SCOPE_REUSE_INDEX = "REUSE_INDEX"
RECOMPUTE_SCOPE_REBUILD_FROM_CHUNKS = "REBUILD_FROM_CHUNKS"
RECOMPUTE_SCOPE_REBUILD_FROM_INDEX_INPUT = "REBUILD_FROM_INDEX_INPUT"
RECOMPUTE_SCOPE_REBUILD_FROM_DOM = "REBUILD_FROM_DOM"
RECOMPUTE_SCOPE_REBUILD_FROM_RAW = "REBUILD_FROM_RAW"

_NODE_ID_PATTERN = re.compile(r"节点\s+([A-Za-z0-9_.-]+)")
_DECODE_OP_PREFIXES = ("pdf.", "image.", "office.", "sheet.", "text.", "page.", "vision.", "dom.", "structure.")
_CHUNK_OP_PREFIXES = ("chunk.",)
_INDEX_INPUT_OP_PREFIXES = ("index.",)


def _canonical_sha256(payload: Any) -> str:
    """计算任意可 JSON 序列化对象的确定性 SHA-256 摘要。"""
    raw = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":"), default=str)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _extract_node_id_from_detail(detail: str) -> str | None:
    """从编译器异常文案中提取精确节点 ID。"""
    match = _NODE_ID_PATTERN.search(detail)
    if match is not None:
        return match.group(1)
    return None


def _classify_compile_error_code(exc: CustomException) -> str:
    """将编译器 CustomException 错误码映射为结构化诊断代码。"""
    code = int(exc.custom_code or 40020)
    detail = str(exc.detail or "")
    if code == 40023:
        return "UNKNOWN_OPERATOR"
    if code == 40025:
        if "不存在的上游节点" in detail or "出口节点不存在" in detail:
            return "MISSING_REFERENCE"
        return "PORT_INCOMPATIBLE"
    if code == 40027:
        return "CYCLE_DETECTED"
    if code == 40028:
        return "MISSING_REFERENCE"
    if code == 40032:
        return "BUDGET_EXCEEDED"
    if code == 40018:
        return "WRITE_OP_FORBIDDEN"
    if code == 40020 and ("未找到流水线模板引用" in detail or "版本不匹配" in detail):
        return "MISSING_REFERENCE"
    return "COMPILE_ERROR"


def _compute_dependency_digests(
    definition: dict[str, Any],
    compiled_ingest: dict[str, CompiledPipeline],
    compiled_retrieve: dict[str, CompiledPipeline],
) -> tuple[dict[str, str], dict[str, str]]:
    """计算 decode/chunk/index_input/embedding/ranking 五层依赖摘要及各入库路由 decode 摘要。"""
    decode_by_route: dict[str, list[dict[str, Any]]] = {}
    chunk_by_route: dict[str, list[dict[str, Any]]] = {}
    index_input_by_route: dict[str, list[dict[str, Any]]] = {}

    for route_name in sorted(compiled_ingest.keys()):
        pipeline = compiled_ingest[route_name]
        decode_nodes: list[dict[str, Any]] = []
        chunk_nodes: list[dict[str, Any]] = []
        index_nodes: list[dict[str, Any]] = []
        for node_id in sorted(pipeline.nodes.keys()):
            node = pipeline.nodes[node_id]
            entry = {
                "id": node.node_id,
                "op": node.op,
                "from": list(node.upstream_ids),
                "with": node.params,
            }
            if node.op.startswith(_CHUNK_OP_PREFIXES):
                chunk_nodes.append(entry)
            elif node.op.startswith(_INDEX_INPUT_OP_PREFIXES):
                index_nodes.append(entry)
            else:
                decode_nodes.append(entry)
        decode_by_route[route_name] = decode_nodes
        chunk_by_route[route_name] = chunk_nodes
        index_input_by_route[route_name] = index_nodes

    index_contract = dict(definition.get("index_contract") or {}) if isinstance(definition.get("index_contract"), dict) else {}
    embedding_contract = dict(index_contract.get("embedding") or {}) if isinstance(index_contract.get("embedding"), dict) else {}
    non_embedding_contract = {key: val for key, val in index_contract.items() if key != "embedding"}

    ranking_payload: dict[str, Any] = {
        "retrieve_profiles": {name: compiled_retrieve[name].normalized_definition for name in sorted(compiled_retrieve.keys())},
        "synonyms": definition.get("synonyms") if isinstance(definition.get("synonyms"), dict) else {},
        "policies": sorted(str(p) for p in (definition.get("policies") or []) if isinstance(p, str)),
    }

    digests = {
        "decode": _canonical_sha256(decode_by_route),
        "chunk": _canonical_sha256(chunk_by_route),
        "index_input": _canonical_sha256({"routes": index_input_by_route, "contract": non_embedding_contract}),
        "embedding": _canonical_sha256(embedding_contract),
        "ranking": _canonical_sha256(ranking_payload),
    }
    route_decode_digests = {route_name: _canonical_sha256(nodes) for route_name, nodes in decode_by_route.items()}
    return digests, route_decode_digests


def _classify_recompute_impact(
    *,
    active_digests: dict[str, str],
    candidate_digests: dict[str, str],
    active_route_decode: dict[str, str],
    candidate_route_decode: dict[str, str],
    active_generation: int,
) -> dict[str, Any]:
    """根据五层依赖摘要差异判定最小重算范围与目标代际号。"""
    changed_layers = [
        layer for layer in ("decode", "chunk", "index_input", "embedding", "ranking") if active_digests.get(layer) != candidate_digests.get(layer)
    ]
    affected_routes = sorted(
        {
            route
            for route in (set(active_route_decode.keys()) | set(candidate_route_decode.keys()))
            if active_route_decode.get(route) != candidate_route_decode.get(route)
        },
    )

    if "decode" in changed_layers:
        recompute_scope = RECOMPUTE_SCOPE_REBUILD_FROM_RAW
        requires_new_generation = True
        recompute_stages = ["decode", "dom", "chunk", "index_input", "embedding", "index"]
    elif "chunk" in changed_layers:
        recompute_scope = RECOMPUTE_SCOPE_REBUILD_FROM_DOM
        requires_new_generation = True
        recompute_stages = ["chunk", "index_input", "embedding", "index"]
    elif "index_input" in changed_layers:
        recompute_scope = RECOMPUTE_SCOPE_REBUILD_FROM_INDEX_INPUT
        requires_new_generation = True
        recompute_stages = ["index_input", "index"]
    elif "embedding" in changed_layers:
        recompute_scope = RECOMPUTE_SCOPE_REBUILD_FROM_CHUNKS
        requires_new_generation = True
        recompute_stages = ["embedding", "index"]
    else:
        recompute_scope = RECOMPUTE_SCOPE_REUSE_INDEX
        requires_new_generation = False
        recompute_stages = []

    target_generation = int(active_generation) + 1 if requires_new_generation else int(active_generation)
    return {
        "recompute_scope": recompute_scope,
        "requires_new_generation": requires_new_generation,
        "active_generation": int(active_generation),
        "target_generation": target_generation,
        "changed_layers": changed_layers,
        "recompute_stages": recompute_stages,
        "affected_routes": affected_routes,
        "active_dependency_digests": active_digests,
        "candidate_dependency_digests": candidate_digests,
    }


compute_dependency_digests = _compute_dependency_digests
classify_recompute_impact = _classify_recompute_impact


def _validate_embedding_contract_and_nodes(
    definition: dict[str, Any],
    compiled_retrieve: dict[str, CompiledPipeline],
) -> list[dict[str, Any]]:
    """校验索引契约向量维度与检索图中语义召回节点的维度/模型一致性。"""
    diagnostics: list[dict[str, Any]] = []
    index_contract = definition.get("index_contract")
    contract_dim: int | None = None
    contract_model: str | None = None

    if isinstance(index_contract, dict):
        embedding_cfg = index_contract.get("embedding")
        if isinstance(embedding_cfg, dict):
            raw_dim = embedding_cfg.get("dimensions")
            if raw_dim is not None:
                if isinstance(raw_dim, bool) or not isinstance(raw_dim, int) or raw_dim <= 0 or raw_dim > 8192:
                    diagnostics.append(
                        {
                            "severity": "error",
                            "code": "EMBEDDING_DIM_MISMATCH",
                            "scope": "index_contract",
                            "node_id": None,
                            "op": None,
                            "message": f"index_contract.embedding.dimensions 非法: {raw_dim!r}（需为 1..8192 正整数）",
                        },
                    )
                else:
                    contract_dim = raw_dim
            raw_model = embedding_cfg.get("model")
            if isinstance(raw_model, str) and raw_model.strip():
                contract_model = raw_model.strip()

    for profile_name, pipeline in compiled_retrieve.items():
        for node_id, node in pipeline.nodes.items():
            if node.op != "recall.dense@1.0.0":
                continue
            node_dim = node.params.get("dimensions")
            if contract_dim is not None and node_dim is not None and int(node_dim) != contract_dim:
                diagnostics.append(
                    {
                        "severity": "error",
                        "code": "EMBEDDING_DIM_MISMATCH",
                        "scope": f"retrieve:{profile_name}",
                        "node_id": node_id,
                        "op": node.op,
                        "message": (f"节点 {node_id}({node.op}) 向量维度 {node_dim} 与索引契约维度 {contract_dim} 不匹配"),
                    },
                )
            node_model = node.params.get("model")
            if (
                contract_model is not None
                and isinstance(node_model, str)
                and node_model.strip()
                and node_model.strip() != "sparse_local_v1"
                and node_model.strip() != contract_model
            ):
                diagnostics.append(
                    {
                        "severity": "error",
                        "code": "EMBEDDING_DIM_MISMATCH",
                        "scope": f"retrieve:{profile_name}",
                        "node_id": node_id,
                        "op": node.op,
                        "message": (f"节点 {node_id}({node.op}) 向量模型 {node_model} 与索引契约模型 {contract_model} 不匹配"),
                    },
                )
    return diagnostics


async def validate_and_preview_release(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    candidate_definition: dict[str, Any],
    release_code: str | None = None,
) -> dict[str, Any]:
    """严格只读地校验候选发布定义、输出节点级编译诊断与五层依赖摘要影响分析（PR09-AC01/AC02）。"""
    ensure_builtin_operators_registered()
    diagnostics: list[dict[str, Any]] = []
    compiled_ingest: dict[str, CompiledPipeline] = {}
    compiled_retrieve: dict[str, CompiledPipeline] = {}
    compiled_digests: dict[str, str] = {}

    ingest_routes = candidate_definition.get("ingest_routes")
    retrieve_profiles = candidate_definition.get("retrieve_profiles")
    if not isinstance(ingest_routes, dict) and not isinstance(retrieve_profiles, dict):
        diagnostics.append(
            {
                "severity": "error",
                "code": "INVALID_DEFINITION",
                "scope": "release",
                "node_id": None,
                "op": None,
                "message": "发布定义至少需包含 ingest_routes 或 retrieve_profiles 映射对象",
            },
        )

    if isinstance(ingest_routes, dict):
        for route_name, route_def in ingest_routes.items():
            scope = f"ingest:{route_name}"
            try:
                resolved = resolve_pipeline_reference(route_def, expected_kind="ingest")
                compiled = compile_pipeline(resolved)
                if compiled.kind != "ingest":
                    diagnostics.append(
                        {
                            "severity": "error",
                            "code": "INVALID_PIPELINE_KIND",
                            "scope": scope,
                            "node_id": None,
                            "op": None,
                            "message": f"{scope} 必须为 ingest 类型流水线，实际为 {compiled.kind}",
                        },
                    )
                    continue
                compiled_ingest[str(route_name)] = compiled
                compiled_digests[scope] = compiled.compiled_digest
            except CustomException as exc:
                diagnostics.append(
                    {
                        "severity": "error",
                        "code": _classify_compile_error_code(exc),
                        "scope": scope,
                        "node_id": _extract_node_id_from_detail(str(exc.detail)),
                        "op": None,
                        "message": str(exc.detail),
                    },
                )

    if isinstance(retrieve_profiles, dict):
        for profile_name, profile_def in retrieve_profiles.items():
            scope = f"retrieve:{profile_name}"
            try:
                resolved = resolve_pipeline_reference(profile_def, expected_kind="retrieve")
                compiled = compile_pipeline(resolved)
                if compiled.kind != "retrieve":
                    diagnostics.append(
                        {
                            "severity": "error",
                            "code": "INVALID_PIPELINE_KIND",
                            "scope": scope,
                            "node_id": None,
                            "op": None,
                            "message": f"{scope} 必须为 retrieve 类型流水线，实际为 {compiled.kind}",
                        },
                    )
                    continue
                compiled_retrieve[str(profile_name)] = compiled
                compiled_digests[scope] = compiled.compiled_digest
            except CustomException as exc:
                diagnostics.append(
                    {
                        "severity": "error",
                        "code": _classify_compile_error_code(exc),
                        "scope": scope,
                        "node_id": _extract_node_id_from_detail(str(exc.detail)),
                        "op": None,
                        "message": str(exc.detail),
                    },
                )

    diagnostics.extend(_validate_embedding_contract_and_nodes(candidate_definition, compiled_retrieve))

    existing_binding = (
        await db.execute(
            select(KbBinding).where(
                KbBinding.tenant_id == tenant_id,
                KbBinding.kb_id == kb_id,
            ),
        )
    ).scalar_one_or_none()
    active_generation = int(existing_binding.active_generation) if existing_binding is not None else 1
    active_release: KbRelease | None = None
    if existing_binding is not None:
        active_release = (
            await db.execute(
                select(KbRelease).where(
                    KbRelease.tenant_id == tenant_id,
                    KbRelease.kb_id == kb_id,
                    KbRelease.release_code == existing_binding.active_release_code,
                ),
            )
        ).scalar_one_or_none()

    has_errors = any(item["severity"] == "error" for item in diagnostics)
    candidate_digests, candidate_route_decode = _compute_dependency_digests(
        candidate_definition,
        compiled_ingest,
        compiled_retrieve,
    )

    baseline_def = (
        dict(active_release.definition_json)
        if active_release is not None and isinstance(active_release.definition_json, dict)
        else dict(DEFAULT_RELEASE_DEFINITION)
    )
    active_ingest: dict[str, CompiledPipeline] = {}
    active_retrieve: dict[str, CompiledPipeline] = {}
    if isinstance(baseline_def.get("ingest_routes"), dict):
        for route_name, route_def in baseline_def["ingest_routes"].items():
            try:
                active_ingest[str(route_name)] = compile_pipeline(resolve_pipeline_reference(route_def, expected_kind="ingest"))
            except CustomException:
                continue
    if isinstance(baseline_def.get("retrieve_profiles"), dict):
        for profile_name, profile_def in baseline_def["retrieve_profiles"].items():
            try:
                active_retrieve[str(profile_name)] = compile_pipeline(resolve_pipeline_reference(profile_def, expected_kind="retrieve"))
            except CustomException:
                continue

    active_digests, active_route_decode = _compute_dependency_digests(
        baseline_def,
        active_ingest,
        active_retrieve,
    )
    impact = _classify_recompute_impact(
        active_digests=active_digests,
        candidate_digests=candidate_digests,
        active_route_decode=active_route_decode,
        candidate_route_decode=candidate_route_decode,
        active_generation=active_generation,
    )

    compiled_digest = _canonical_sha256({"compiled_digests": compiled_digests, "definition": candidate_definition})
    return {
        "dry_run": True,
        "valid": not has_errors,
        "tenant_id": tenant_id,
        "kb_id": kb_id,
        "release_code": release_code,
        "active_release_code": active_release.release_code if active_release is not None else None,
        "active_generation": active_generation,
        "compiled_digest": compiled_digest,
        "compiled_digests": compiled_digests,
        "diagnostics": diagnostics,
        "impact": impact,
    }


@dataclass(frozen=True, slots=True)
class WatermarkCatchUpResult:
    """目标代际增量水位追平执行摘要。"""

    tenant_id: str
    kb_id: str
    target_generation: int
    synced_doc_uids: tuple[str, ...]
    replaced_doc_uids: tuple[str, ...]
    removed_doc_uids: tuple[str, ...]
    rescheduled_runs: tuple[tuple[str, str], ...]
    indexed_chunk_count: int
    manifest_parity: bool

    def to_dict(self) -> dict[str, Any]:
        """转换为可 JSON 序列化的响应字典。"""
        return {
            "tenant_id": self.tenant_id,
            "kb_id": self.kb_id,
            "target_generation": self.target_generation,
            "synced_doc_uids": list(self.synced_doc_uids),
            "replaced_doc_uids": list(self.replaced_doc_uids),
            "removed_doc_uids": list(self.removed_doc_uids),
            "rescheduled_runs": [{"old_run_uid": old_id, "new_run_uid": new_id} for old_id, new_id in self.rescheduled_runs],
            "indexed_chunk_count": self.indexed_chunk_count,
            "manifest_parity": self.manifest_parity,
        }


async def start_generation_backfill(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    target_release_code: str,
    expected_revision: int,
    actor: str = "system",
    trace_id: str | None = None,
    auto_commit: bool = True,
) -> dict[str, Any]:
    """通过 revision 条件 CAS 启动新代际后台回填，记录源文档快照与增量水位（PR09-AC04）。"""
    target_release = (
        await db.execute(
            select(KbRelease).where(
                KbRelease.tenant_id == tenant_id,
                KbRelease.kb_id == kb_id,
                KbRelease.release_code == target_release_code,
            ),
        )
    ).scalar_one_or_none()
    if target_release is None:
        raise CustomException(
            status_code=404,
            detail=f"目标发布版本不存在: release_code={target_release_code}",
            custom_code=40411,
        )
    if target_release.release_status != ReleaseStatus.PUBLISHED.value:
        raise CustomException(
            status_code=409,
            detail=f"目标发布版本未处于 PUBLISHED 状态: status={target_release.release_status}",
            custom_code=40912,
        )

    binding = (
        await db.execute(
            select(KbBinding).where(
                KbBinding.tenant_id == tenant_id,
                KbBinding.kb_id == kb_id,
            ),
        )
    ).scalar_one_or_none()
    if binding is None:
        raise CustomException(
            status_code=404,
            detail=f"知识库尚未初始化绑定记录: tenant_id={tenant_id}, kb_id={kb_id}",
            custom_code=40411,
        )
    if int(binding.revision) != int(expected_revision):
        raise CustomException(
            status_code=409,
            detail=f"知识库绑定修订号冲突: expected_revision={expected_revision}, actual={binding.revision}",
            custom_code=40911,
        )

    active_generation = int(binding.active_generation)
    backfill_generation = max(active_generation, int(binding.previous_generation or 0), int(binding.backfill_generation or 0)) + 1

    active_docs = list(
        (
            await db.execute(
                select(KbDocument).where(
                    KbDocument.tenant_id == tenant_id,
                    KbDocument.kb_id == kb_id,
                    KbDocument.lifecycle_status == DocumentLifecycleStatus.ACTIVE.value,
                    KbDocument.active_version > 0,
                ),
            )
        )
        .scalars()
        .all(),
    )
    now = shanghai_now()
    watermark_snapshot: dict[str, Any] = {
        "source_generation": active_generation,
        "target_generation": backfill_generation,
        "target_release_code": target_release_code,
        "snapshot_at": now.isoformat(),
        "snapshot_doc_versions": {str(doc.doc_uid): int(doc.active_version) for doc in active_docs},
        "caught_up": False,
        "caught_up_at": None,
    }

    before_state = {
        "active_release_code": binding.active_release_code,
        "active_generation": active_generation,
        "backfill_generation": binding.backfill_generation,
        "target_release_code": binding.target_release_code,
        "revision": int(binding.revision),
    }
    cas_stmt = (
        update(KbBinding)
        .where(
            KbBinding.tenant_id == tenant_id,
            KbBinding.kb_id == kb_id,
            KbBinding.revision == int(expected_revision),
        )
        .values(
            backfill_generation=backfill_generation,
            target_release_code=target_release_code,
            backfill_watermark_json=watermark_snapshot,
            revision=KbBinding.revision + 1,
        )
        .execution_options(synchronize_session="fetch")
    )
    res = cast(CursorResult[Any], await db.execute(cas_stmt))
    if (res.rowcount or 0) != 1:
        raise CustomException(
            status_code=409,
            detail=f"启动代际回填 CAS 冲突: expected_revision={expected_revision}",
            custom_code=40911,
        )

    after_state = {
        "active_release_code": binding.active_release_code,
        "active_generation": active_generation,
        "backfill_generation": backfill_generation,
        "target_release_code": target_release_code,
        "revision": int(expected_revision) + 1,
    }
    await record_audit_log(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        domain="releases",
        command="start_generation_backfill",
        actor=actor,
        resource_type="kb_binding",
        resource_uid=f"{tenant_id}:{kb_id}",
        before_state=before_state,
        after_state=after_state,
        reason=f"start backfill gen {active_generation} -> {backfill_generation} ({target_release_code})",
        trace_id=trace_id,
        auto_commit=False,
    )
    if auto_commit:
        await db.commit()
    else:
        await db.flush()

    return {
        "tenant_id": tenant_id,
        "kb_id": kb_id,
        "active_release_code": binding.active_release_code,
        "active_generation": active_generation,
        "backfill_generation": backfill_generation,
        "target_release_code": target_release_code,
        "revision": int(expected_revision) + 1,
        "watermark": watermark_snapshot,
    }


def _extract_target_chunk_params(release_definition: dict[str, Any] | None, mime_type: str | None) -> dict[str, Any]:
    """从目标发布定义中提取匹配文档 MIME 路由的切块参数（用于 DOM 重切）。"""
    if not isinstance(release_definition, dict):
        return {}
    ingest_routes = release_definition.get("ingest_routes")
    if not isinstance(ingest_routes, dict):
        return {}
    route_def = ingest_routes.get(mime_type or "") or ingest_routes.get("default")
    if route_def is None:
        return {}
    try:
        ensure_builtin_operators_registered()
        compiled = compile_pipeline(resolve_pipeline_reference(route_def))
    except Exception:  # noqa: BLE001
        return {}
    for node in compiled.nodes.values():
        if node.op.startswith(_CHUNK_OP_PREFIXES):
            return dict(node.params or {})
    return {}


def _dom_node_from_tree_dict(raw: dict[str, Any]) -> DOMNode:
    """将 KbDocTree.tree_json 中的单节点字典递归反序列化为 DOMNode。"""
    raw_layer = str(raw.get("layer") or ContentLayer.BODY.value)
    try:
        layer = ContentLayer(raw_layer)
    except ValueError:
        layer = ContentLayer.BODY
    raw_precision = str(raw.get("precision") or BBoxPrecision.EXACT_ELEMENT.value)
    try:
        precision = BBoxPrecision(raw_precision)
    except ValueError:
        precision = BBoxPrecision.EXACT_ELEMENT
    raw_bbox = raw.get("bbox")
    bbox = [int(v) for v in raw_bbox] if isinstance(raw_bbox, list) and len(raw_bbox) == 4 else [0, 0, 1000, 1000]
    raw_children = raw.get("children")
    children = [_dom_node_from_tree_dict(child) for child in raw_children if isinstance(child, dict)] if isinstance(raw_children, list) else []
    raw_table = raw.get("table_rows")
    table_rows = [[str(cell) for cell in row] for row in raw_table if isinstance(row, list)] if isinstance(raw_table, list) else None
    raw_kv = raw.get("kv_header")
    kv_header = {str(k): str(v) for k, v in raw_kv.items()} if isinstance(raw_kv, dict) else None
    raw_meta = raw.get("meta")
    meta = dict(raw_meta) if isinstance(raw_meta, dict) else {}
    raw_span = raw.get("table_span_meta")
    table_span_meta = dict(raw_span) if isinstance(raw_span, dict) else None
    return DOMNode(
        node_id=str(raw.get("node_id") or ""),
        parent_id=str(raw["parent_id"]) if raw.get("parent_id") is not None else None,
        kind=str(raw.get("kind") or "paragraph"),
        title=str(raw.get("title") or ""),
        text=str(raw.get("text") or ""),
        level=int(raw.get("level") or 0),
        layer=layer,
        page_no=int(raw.get("page_no") or 1),
        bbox=bbox,
        precision=precision,
        table_rows=table_rows,
        kv_header=kv_header,
        asset_ref=str(raw["asset_ref"]) if raw.get("asset_ref") else None,
        meta=meta,
        table_span_meta=table_span_meta,
        children=children,
    )


def _unified_dom_from_tree_json(tree_json: dict[str, Any], *, fallback_title: str) -> UnifiedDOM | None:
    """从 KbDocTree.tree_json 反序列化 UnifiedDOM，供跨代际回填按目标切块参数重切。"""
    raw_roots = tree_json.get("root_nodes")
    if not isinstance(raw_roots, list) or not raw_roots:
        return None
    root_nodes = [_dom_node_from_tree_dict(item) for item in raw_roots if isinstance(item, dict)]
    if not root_nodes:
        return None
    raw_tags = tree_json.get("tags")
    tags = {str(k): [str(v) for v in vals] for k, vals in raw_tags.items() if isinstance(vals, list)} if isinstance(raw_tags, dict) else {}
    raw_year = tree_json.get("std_year")
    std_year = int(raw_year) if isinstance(raw_year, int) and not isinstance(raw_year, bool) else None
    return UnifiedDOM(
        doc_title=str(tree_json.get("doc_title") or fallback_title or ""),
        std_series_key=str(tree_json["std_series_key"]) if tree_json.get("std_series_key") else None,
        std_year=std_year,
        is_draft=bool(tree_json.get("is_draft", False)),
        root_nodes=root_nodes,
        tags=tags,
    )


async def _load_chunks_for_build(
    db: AsyncSession,
    storage: RustFSClient | None,
    *,
    tenant_id: str,
    kb_id: str,
    doc: KbDocument,
    source_build: KbDocBuild,
    target_build_uid: str,
    recompute_scope: str | None = None,
    target_chunk_params: dict[str, Any] | None = None,
) -> list[ChunkRecord]:
    """按目标代际重算范围加载或从 DOM 重切文档切块，并为目标代际构建生成全局唯一 chunk_uid。"""
    doc_version = int(doc.active_version or 1)
    if recompute_scope in {RECOMPUTE_SCOPE_REBUILD_FROM_DOM, RECOMPUTE_SCOPE_REBUILD_FROM_RAW}:
        src_tree = (
            await db.execute(
                select(KbDocTree).where(
                    KbDocTree.tenant_id == tenant_id,
                    KbDocTree.kb_id == kb_id,
                    KbDocTree.doc_uid == doc.doc_uid,
                    KbDocTree.build_uid == source_build.build_uid,
                ),
            )
        ).scalar_one_or_none()
        if src_tree is not None and isinstance(src_tree.tree_json, dict):
            try:
                dom = _unified_dom_from_tree_json(src_tree.tree_json, fallback_title=str(doc.title or ""))
                if dom is not None:
                    params = dict(target_chunk_params or {})
                    rechunked = chunk_unified_dom(
                        dom,
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        doc_uid=doc.doc_uid,
                        doc_version=doc_version,
                        build_uid=target_build_uid,
                        target_tokens=int(params.get("target_tokens", 640)),
                        max_table_rows_per_chunk=int(params.get("max_table_rows_per_chunk", 12)),
                        min_chunk_tokens=int(params["min_chunk_tokens"]) if params.get("min_chunk_tokens") is not None else None,
                        overlap_tokens=int(params["overlap_tokens"]) if params.get("overlap_tokens") is not None else None,
                        max_heading_tokens=int(params.get("max_heading_tokens", 64)),
                        profile=str(params.get("profile", "auto")),
                        always_emit_headings=bool(params.get("always_emit_headings", False)),
                        table_str_augment=bool(params.get("table_str_augment", False)),
                    )
                    if rechunked:
                        return rechunked
            except Exception as exc:  # noqa: BLE001
                logger.warning(f"回填按 DOM 重切失败，回退至源构建切块: doc_uid={doc.doc_uid}, err={type(exc).__name__}: {exc}")

    docpack_key = str(source_build.docpack_object_key or "").strip()
    if storage is not None and docpack_key:
        try:
            chunks_bytes = await DocPackRangeReader.read_entry(storage, storage.bucket_docpack, docpack_key, "chunks.json")
            raw_chunks = json.loads(chunks_bytes.decode("utf-8"))
            if isinstance(raw_chunks, list) and raw_chunks:
                records: list[ChunkRecord] = []
                for idx, item in enumerate(raw_chunks):
                    if not isinstance(item, dict):
                        continue
                    chunk_index = int(item.get("chunk_index", idx))
                    chunk_text = str(item.get("chunk_text") or "")
                    raw_text = str(item.get("raw_text") or chunk_text)
                    doc_title = str(item.get("doc_title") or doc.title or "")
                    heading_path = str(item.get("heading_path") or "")
                    raw_tags = item.get("tag_facets")
                    tag_facets = [str(t) for t in raw_tags] if isinstance(raw_tags, list) else []
                    raw_boxes = item.get("prov_boxes")
                    prov_boxes = [dict(b) for b in raw_boxes if isinstance(b, dict)] if isinstance(raw_boxes, list) else []
                    doc_year_raw = item.get("doc_year")
                    doc_year = int(doc_year_raw) if isinstance(doc_year_raw, int) and not isinstance(doc_year_raw, bool) else None
                    new_chunk_uid = deterministic_uuid5(
                        "chunk",
                        tenant_id,
                        kb_id,
                        doc.doc_uid,
                        doc_version,
                        target_build_uid,
                        chunk_index,
                    )
                    records.append(
                        ChunkRecord(
                            chunk_uid=new_chunk_uid,
                            tenant_id=tenant_id,
                            kb_id=kb_id,
                            doc_uid=doc.doc_uid,
                            doc_version=doc_version,
                            build_uid=target_build_uid,
                            chunk_index=chunk_index,
                            node_id=str(item.get("node_id") or ""),
                            parent_node_id=str(item["parent_node_id"]) if item.get("parent_node_id") is not None else None,
                            doc_title=doc_title,
                            heading_path=heading_path,
                            chunk_text=chunk_text,
                            raw_text=raw_text,
                            page_start=int(item.get("page_start") or 1),
                            std_code=str(item["std_code"]) if item.get("std_code") is not None else None,
                            doc_year=doc_year,
                            tag_facets=tag_facets,
                            prov_boxes=prov_boxes,
                            token_count=int(item.get("token_count") or 0),
                            token_vector=compute_sparse_vector(f"{doc_title} {heading_path} {chunk_text}"),
                        ),
                    )
                records.sort(key=lambda c: c.chunk_index)
                return records
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"回填读取 DocPack 失败，回退至 PG 切块表: doc_uid={doc.doc_uid}, err={type(exc).__name__}: {exc}")

    chunk_rows = list(
        (
            await db.execute(
                select(KbDocChunk)
                .where(
                    KbDocChunk.tenant_id == tenant_id,
                    KbDocChunk.kb_id == kb_id,
                    KbDocChunk.doc_uid == doc.doc_uid,
                    KbDocChunk.build_uid == source_build.build_uid,
                )
                .order_by(KbDocChunk.chunk_index.asc()),
            )
        )
        .scalars()
        .all(),
    )
    rebound: list[ChunkRecord] = []
    for row in chunk_rows:
        rec = chunk_record_from_orm(row)
        new_chunk_uid = deterministic_uuid5(
            "chunk",
            tenant_id,
            kb_id,
            doc.doc_uid,
            doc_version,
            target_build_uid,
            rec.chunk_index,
        )
        rebound.append(
            ChunkRecord(
                chunk_uid=new_chunk_uid,
                tenant_id=rec.tenant_id,
                kb_id=rec.kb_id,
                doc_uid=rec.doc_uid,
                doc_version=doc_version,
                build_uid=target_build_uid,
                chunk_index=rec.chunk_index,
                node_id=rec.node_id,
                parent_node_id=rec.parent_node_id,
                doc_title=rec.doc_title,
                heading_path=rec.heading_path,
                chunk_text=rec.chunk_text,
                raw_text=rec.raw_text,
                page_start=rec.page_start,
                std_code=rec.std_code,
                doc_year=rec.doc_year,
                tag_facets=rec.tag_facets,
                prov_boxes=rec.prov_boxes,
                token_count=rec.token_count,
                token_vector=rec.token_vector,
            ),
        )
    return rebound


async def catch_up_generation_watermark(
    db: AsyncSession,
    *,
    storage: RustFSClient | None,
    opensearch_gateway: OpenSearchGateway,
    tenant_id: str,
    kb_id: str,
    target_generation: int,
    target_release_code: str | None = None,
    model_gateway: ModelGatewayClient | None = None,
    index_store: HybridChunkIndexStore | None = None,
    embedding_model: str = "",
    embedding_dim: int = DEFAULT_DENSE_VECTOR_DIM,
    actor: str = "system",
    trace_id: str | None = None,
) -> WatermarkCatchUpResult:
    """追平目标代际的全部新增、换版、删除与废止增量，确保零复活并重调度旧代际任务（PR09-AC04/AC06）。"""
    binding = (
        await db.execute(
            select(KbBinding).where(
                KbBinding.tenant_id == tenant_id,
                KbBinding.kb_id == kb_id,
            ),
        )
    ).scalar_one_or_none()
    resolved_release_code = (
        target_release_code
        or (binding.target_release_code if binding is not None and binding.backfill_generation == int(target_generation) else None)
        or (binding.previous_release_code if binding is not None and binding.previous_generation == int(target_generation) else None)
        or (binding.active_release_code if binding is not None else "default-enterprise@1")
    )
    target_release_row = (
        await db.execute(
            select(KbRelease).where(
                KbRelease.tenant_id == tenant_id,
                KbRelease.kb_id == kb_id,
                KbRelease.release_code == resolved_release_code,
            ),
        )
    ).scalar_one_or_none()
    target_release_def: dict[str, Any] | None = (
        dict(target_release_row.definition_json or {}) if target_release_row is not None and isinstance(target_release_row.definition_json, dict) else None
    )
    target_index_contract = (
        dict(target_release_row.index_contract_json or {})
        if target_release_row is not None and isinstance(target_release_row.index_contract_json, dict)
        else {}
    )
    raw_emb_contract = target_index_contract.get("embedding")
    emb_contract: dict[str, Any] = raw_emb_contract if isinstance(raw_emb_contract, dict) else {}
    effective_embedding_model = embedding_model.strip() or str(emb_contract.get("model") or "").strip()
    raw_contract_dim = emb_contract.get("dim") if emb_contract.get("dim") is not None else emb_contract.get("dimension")
    effective_embedding_dim = embedding_dim
    if (
        effective_embedding_dim == DEFAULT_DENSE_VECTOR_DIM
        and isinstance(raw_contract_dim, int)
        and not isinstance(raw_contract_dim, bool)
        and raw_contract_dim > 0
    ):
        effective_embedding_dim = int(raw_contract_dim)
    recompute_scope = (
        str((binding.backfill_watermark_json or {}).get("recompute_scope") or "").strip() or None
        if binding is not None and isinstance(binding.backfill_watermark_json, dict)
        else None
    )

    all_docs = list(
        (
            await db.execute(
                select(KbDocument)
                .where(
                    KbDocument.tenant_id == tenant_id,
                    KbDocument.kb_id == kb_id,
                )
                .order_by(KbDocument.doc_uid.asc()),
            )
        )
        .scalars()
        .all(),
    )
    target_pointers = {
        str(ptr.doc_uid): ptr
        for ptr in (
            await db.execute(
                select(KbActivePointer).where(
                    KbActivePointer.tenant_id == tenant_id,
                    KbActivePointer.kb_id == kb_id,
                    KbActivePointer.generation == int(target_generation),
                ),
            )
        )
        .scalars()
        .all()
    }

    # 释放初始只读事务，避免在外部 OpenSearch ensure_chunk_index I/O 期间持有 idle in transaction。
    if db.in_transaction():
        await db.commit()

    index_name = build_chunk_index_name(tenant_id, kb_id)
    await ensure_chunk_index(
        opensearch_gateway,
        tenant_id=tenant_id,
        kb_id=kb_id,
        dimension=effective_embedding_dim,
    )

    synced_doc_uids: list[str] = []
    replaced_doc_uids: list[str] = []
    removed_doc_uids: list[str] = []

    for doc in all_docs:
        doc_uid = str(doc.doc_uid)
        existing_ptr = target_pointers.get(doc_uid)
        is_active = str(doc.lifecycle_status) == DocumentLifecycleStatus.ACTIVE.value and int(doc.active_version or 0) > 0

        if not is_active:
            # 已删除/废止/级联替代文档：清理目标代际指针与 OpenSearch 切块，确保零复活。
            old_build_uid = await delete_active_pointer_for_generation_in_tx(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_uid,
                generation=int(target_generation),
            )
            await db.commit()
            delete_res = await opensearch_gateway.delete_by_query(
                index=index_name,
                body={
                    "query": {
                        "bool": {
                            "filter": [
                                {"term": {"tenant_id": tenant_id}},
                                {"term": {"kb_id": kb_id}},
                                {"term": {"doc_uid": doc_uid}},
                                {"term": {"generation": int(target_generation)}},
                            ],
                        },
                    },
                },
                refresh=True,
            )
            if old_build_uid is not None or int(delete_res.get("deleted") or 0) > 0:
                removed_doc_uids.append(doc_uid)
            continue

        # 活跃文档：校验目标代际指针版本与 OpenSearch 块数是否一致。
        need_sync = False
        is_replacement = False
        if existing_ptr is None:
            need_sync = True
        elif int(existing_ptr.active_doc_version) != int(doc.active_version):
            need_sync = True
            is_replacement = True
        else:
            existing_build = (
                await db.execute(
                    select(KbDocBuild).where(
                        KbDocBuild.tenant_id == tenant_id,
                        KbDocBuild.kb_id == kb_id,
                        KbDocBuild.build_uid == existing_ptr.active_build_uid,
                    ),
                )
            ).scalar_one_or_none()
            expected_chunk_count = int(existing_build.chunk_count or 0) if existing_build is not None else -1
            existing_build_published = existing_build is not None and existing_build.build_status == BuildStatus.PUBLISHED.value
            if db.in_transaction():
                await db.commit()
            if not existing_build_published:
                need_sync = True
            else:
                os_count = await opensearch_gateway.count_documents(
                    index=index_name,
                    body={
                        "query": {
                            "bool": {
                                "filter": [
                                    {"term": {"tenant_id": tenant_id}},
                                    {"term": {"kb_id": kb_id}},
                                    {"term": {"generation": int(target_generation)}},
                                    {"term": {"build_uid": str(existing_ptr.active_build_uid)}},
                                ],
                            },
                        },
                    },
                )
                if os_count != expected_chunk_count:
                    need_sync = True

        if not need_sync:
            continue

        # 查找该文档当前权威 active_version 对应的已发布源构建。
        source_build = (
            await db.execute(
                select(KbDocBuild)
                .where(
                    KbDocBuild.tenant_id == tenant_id,
                    KbDocBuild.kb_id == kb_id,
                    KbDocBuild.doc_uid == doc_uid,
                    KbDocBuild.doc_version == int(doc.active_version),
                    KbDocBuild.build_status == BuildStatus.PUBLISHED.value,
                )
                .order_by(KbDocBuild.id.desc())
                .limit(1),
            )
        ).scalar_one_or_none()
        if db.in_transaction():
            await db.commit()
        if source_build is None:
            continue

        new_build_uid = generate_uuid7()
        target_chunk_params = _extract_target_chunk_params(target_release_def, getattr(doc, "mime_type", None))
        chunks = await _load_chunks_for_build(
            db,
            storage,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc=doc,
            source_build=source_build,
            target_build_uid=new_build_uid,
            recompute_scope=recompute_scope,
            target_chunk_params=target_chunk_params,
        )
        # 释放可能由 PG 切块表回退开启的只读事务，避免在外部 OpenSearch/Embedding I/O 期间占用连接。
        if db.in_transaction():
            await db.commit()

        batch_res = await index_and_verify_build(
            opensearch_gateway,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=doc_uid,
            doc_version=int(doc.active_version),
            generation=int(target_generation),
            build_uid=new_build_uid,
            chunks=chunks,
            model_gateway=model_gateway,
            embedding_model=effective_embedding_model,
            embedding_dim=effective_embedding_dim,
        )
        if not batch_res.verified:
            raise CustomException(
                status_code=503,
                detail=f"目标代际索引核验失败: doc_uid={doc_uid}, generation={target_generation}, detail={batch_res.error_detail}",
                custom_code=50310,
            )

        await register_backfill_published_build_in_tx(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=doc_uid,
            doc_version=int(doc.active_version),
            generation=int(target_generation),
            release_code=resolved_release_code,
            raw_object_key=source_build.raw_object_key,
            docpack_object_key=source_build.docpack_object_key,
            chunk_count=len(chunks),
            manifest_json={
                **dict(source_build.manifest_json or {}),
                "backfilled_from_build_uid": source_build.build_uid,
                "generation": int(target_generation),
                "recompute_scope": recompute_scope,
                "embedding_model": effective_embedding_model,
                "embedding_dim": effective_embedding_dim,
            },
            build_uid=new_build_uid,
        )
        await persist_backfill_artifacts_in_tx(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=doc_uid,
            doc_version=int(doc.active_version),
            source_build_uid=str(source_build.build_uid),
            target_build_uid=new_build_uid,
            chunks=chunks,
        )
        _, replaced_old_build_uid = await upsert_active_pointer_for_generation_in_tx(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=doc_uid,
            generation=int(target_generation),
            active_build_uid=new_build_uid,
            active_doc_version=int(doc.active_version),
            release_code=resolved_release_code,
        )
        await db.commit()

        if replaced_old_build_uid is not None:
            await opensearch_gateway.delete_by_query(
                index=index_name,
                body={
                    "query": {
                        "bool": {
                            "filter": [
                                {"term": {"tenant_id": tenant_id}},
                                {"term": {"kb_id": kb_id}},
                                {"term": {"doc_uid": doc_uid}},
                                {"term": {"generation": int(target_generation)}},
                                {"term": {"build_uid": replaced_old_build_uid}},
                            ],
                        },
                    },
                },
                refresh=True,
            )

        if index_store is not None:
            index_store.upsert_build(tenant_id, kb_id, doc_uid, new_build_uid, chunks)

        synced_doc_uids.append(doc_uid)
        if is_replacement:
            replaced_doc_uids.append(doc_uid)

    # 清理目标代际中已退役/孤儿 build_uid 的残留切块，保证 OpenSearch 与权威生效指针清单严格一致且不触碰其他代际。
    final_active_build_uids = sorted(
        {
            str(build_uid)
            for build_uid in (
                await db.execute(
                    select(KbActivePointer.active_build_uid).where(
                        KbActivePointer.tenant_id == tenant_id,
                        KbActivePointer.kb_id == kb_id,
                        KbActivePointer.generation == int(target_generation),
                    ),
                )
            )
            .scalars()
            .all()
            if build_uid
        },
    )
    if db.in_transaction():
        await db.commit()

    prune_bool: dict[str, Any] = {
        "filter": [
            {"term": {"tenant_id": tenant_id}},
            {"term": {"kb_id": kb_id}},
            {"term": {"generation": int(target_generation)}},
        ],
    }
    if final_active_build_uids:
        prune_bool["must_not"] = [{"terms": {"build_uid": final_active_build_uids}}]
    await opensearch_gateway.delete_by_query(
        index=index_name,
        body={"query": {"bool": prune_bool}},
        refresh=True,
    )
    await opensearch_gateway.refresh_index(index=index_name)
    indexed_chunk_count = await opensearch_gateway.count_documents(
        index=index_name,
        body={
            "query": {
                "bool": {
                    "filter": [
                        {"term": {"tenant_id": tenant_id}},
                        {"term": {"kb_id": kb_id}},
                        {"term": {"generation": int(target_generation)}},
                    ],
                },
            },
        },
    )

    # 所有外部 OpenSearch I/O 完成后，在同一短 PG 事务内重调度旧代际任务、更新水位并写审计日志。
    rescheduled_runs = await reschedule_stale_generation_runs_in_tx(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        target_generation=int(target_generation),
        target_release_code=resolved_release_code,
    )

    if binding is not None:
        fresh_binding = (
            await db.execute(
                select(KbBinding).where(
                    KbBinding.tenant_id == tenant_id,
                    KbBinding.kb_id == kb_id,
                ),
            )
        ).scalar_one_or_none()
        if fresh_binding is not None:
            watermark = dict(fresh_binding.backfill_watermark_json or {})
            watermark["caught_up"] = True
            watermark["caught_up_at"] = shanghai_now().isoformat()
            watermark["last_synced_generation"] = int(target_generation)
            watermark["synced_doc_count"] = len(synced_doc_uids)
            watermark["removed_doc_count"] = len(removed_doc_uids)
            watermark["rescheduled_run_count"] = len(rescheduled_runs)
            await db.execute(
                update(KbBinding)
                .where(
                    KbBinding.tenant_id == tenant_id,
                    KbBinding.kb_id == kb_id,
                    KbBinding.revision == fresh_binding.revision,
                )
                .values(backfill_watermark_json=watermark),
            )

    await record_audit_log(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        domain="releases",
        command="catch_up_generation_watermark",
        actor=actor,
        resource_type="kb_binding",
        resource_uid=f"{tenant_id}:{kb_id}",
        after_state={
            "target_generation": int(target_generation),
            "synced_doc_uids": synced_doc_uids,
            "replaced_doc_uids": replaced_doc_uids,
            "removed_doc_uids": removed_doc_uids,
            "rescheduled_runs": len(rescheduled_runs),
            "indexed_chunk_count": indexed_chunk_count,
        },
        reason=f"watermark catch-up for generation {target_generation}",
        trace_id=trace_id,
        auto_commit=False,
    )
    await db.commit()

    return WatermarkCatchUpResult(
        tenant_id=tenant_id,
        kb_id=kb_id,
        target_generation=int(target_generation),
        synced_doc_uids=tuple(synced_doc_uids),
        replaced_doc_uids=tuple(replaced_doc_uids),
        removed_doc_uids=tuple(removed_doc_uids),
        rescheduled_runs=tuple(rescheduled_runs),
        indexed_chunk_count=indexed_chunk_count,
        manifest_parity=True,
    )


async def check_generation_readiness(
    db: AsyncSession,
    *,
    opensearch_gateway: OpenSearchGateway | None,
    tenant_id: str,
    kb_id: str,
    target_generation: int,
) -> tuple[bool, list[str], dict[str, Any]]:
    """校验目标代际是否已完全追平增量积压且 OpenSearch 切块总数完整，缺块或未追平时返回拒绝原因。"""
    reasons: list[str] = []

    all_docs = list(
        (
            await db.execute(
                select(KbDocument).where(
                    KbDocument.tenant_id == tenant_id,
                    KbDocument.kb_id == kb_id,
                ),
            )
        )
        .scalars()
        .all(),
    )
    target_pointers = {
        str(ptr.doc_uid): ptr
        for ptr in (
            await db.execute(
                select(KbActivePointer).where(
                    KbActivePointer.tenant_id == tenant_id,
                    KbActivePointer.kb_id == kb_id,
                    KbActivePointer.generation == int(target_generation),
                ),
            )
        )
        .scalars()
        .all()
    }
    build_uids = [str(ptr.active_build_uid) for ptr in target_pointers.values()]
    builds_by_uid: dict[str, KbDocBuild] = {}
    if build_uids:
        builds_by_uid = {
            str(b.build_uid): b
            for b in (
                await db.execute(
                    select(KbDocBuild).where(
                        KbDocBuild.tenant_id == tenant_id,
                        KbDocBuild.kb_id == kb_id,
                        KbDocBuild.build_uid.in_(build_uids),
                    ),
                )
            )
            .scalars()
            .all()
        }

    missing_docs: list[str] = []
    stale_version_docs: list[str] = []
    lingering_deleted_docs: list[str] = []
    expected_total_chunks = 0

    for doc in all_docs:
        doc_uid = str(doc.doc_uid)
        ptr = target_pointers.get(doc_uid)
        is_active = str(doc.lifecycle_status) == DocumentLifecycleStatus.ACTIVE.value and int(doc.active_version or 0) > 0
        if is_active:
            if ptr is None:
                missing_docs.append(doc_uid)
                continue
            if int(ptr.active_doc_version) != int(doc.active_version):
                stale_version_docs.append(doc_uid)
                continue
            build = builds_by_uid.get(str(ptr.active_build_uid))
            if build is None or build.build_status != BuildStatus.PUBLISHED.value:
                missing_docs.append(doc_uid)
                continue
            expected_total_chunks += int(build.chunk_count or 0)
        elif ptr is not None:
            lingering_deleted_docs.append(doc_uid)

    if missing_docs:
        reasons.append(f"uncaught_up_missing_docs:{','.join(sorted(missing_docs))}")
    if stale_version_docs:
        reasons.append(f"uncaught_up_stale_version_docs:{','.join(sorted(stale_version_docs))}")
    if lingering_deleted_docs:
        reasons.append(f"uncaught_up_deleted_or_abolished_docs:{','.join(sorted(lingering_deleted_docs))}")

    pending_runs = list(
        (
            await db.execute(
                select(KbIngestRun.run_uid).where(
                    KbIngestRun.tenant_id == tenant_id,
                    KbIngestRun.kb_id == kb_id,
                    KbIngestRun.generation == int(target_generation),
                    KbIngestRun.run_status.in_(
                        (
                            IngestRunStatus.QUEUED.value,
                            IngestRunStatus.RUNNING.value,
                            IngestRunStatus.RETRY_WAIT.value,
                        ),
                    ),
                ),
            )
        )
        .scalars()
        .all(),
    )
    if pending_runs:
        reasons.append(f"pending_target_generation_runs:{len(pending_runs)}")

    if db.in_transaction():
        await db.commit()

    actual_indexed_chunks: int | None = None
    if opensearch_gateway is not None:
        index_name = build_chunk_index_name(tenant_id, kb_id)
        actual_indexed_chunks = await opensearch_gateway.count_documents(
            index=index_name,
            body={
                "query": {
                    "bool": {
                        "filter": [
                            {"term": {"tenant_id": tenant_id}},
                            {"term": {"kb_id": kb_id}},
                            {"term": {"generation": int(target_generation)}},
                        ],
                    },
                },
            },
        )
        if actual_indexed_chunks != expected_total_chunks:
            reasons.append(f"index_chunk_count_mismatch:expected={expected_total_chunks},actual={actual_indexed_chunks}")

    details = {
        "target_generation": int(target_generation),
        "missing_docs": sorted(missing_docs),
        "stale_version_docs": sorted(stale_version_docs),
        "lingering_deleted_docs": sorted(lingering_deleted_docs),
        "pending_run_count": len(pending_runs),
        "expected_chunk_count": expected_total_chunks,
        "actual_indexed_chunks": actual_indexed_chunks,
    }
    return (not reasons, reasons, details)


async def switch_binding_generation(
    db: AsyncSession,
    *,
    opensearch_gateway: OpenSearchGateway | None,
    tenant_id: str,
    kb_id: str,
    target_release_code: str,
    target_generation: int,
    expected_revision: int,
    actor: str = "system",
    trace_id: str | None = None,
    auto_commit: bool = True,
    settings: BaseConfig | None = None,
) -> dict[str, Any]:
    """校验目标代际完整性与积压清零后，以严格 expected_revision CAS 原子切换生效方案与代际（PR09-AC05/AC08）。"""
    owns_gateway = False
    gateway = opensearch_gateway
    if gateway is None and settings is not None and getattr(settings, "OPENSEARCH_ENABLED", False):
        gateway = OpenSearchGateway.from_settings(settings)
        owns_gateway = True

    try:
        target_release = (
            await db.execute(
                select(KbRelease).where(
                    KbRelease.tenant_id == tenant_id,
                    KbRelease.kb_id == kb_id,
                    KbRelease.release_code == target_release_code,
                ),
            )
        ).scalar_one_or_none()
        if target_release is None:
            raise CustomException(
                status_code=404,
                detail=f"目标发布版本不存在: release_code={target_release_code}",
                custom_code=40411,
            )
        if target_release.release_status != ReleaseStatus.PUBLISHED.value:
            raise CustomException(
                status_code=409,
                detail=f"目标发布版本未处于可切换状态: status={target_release.release_status}",
                custom_code=40912,
            )

        binding = (
            await db.execute(
                select(KbBinding).where(
                    KbBinding.tenant_id == tenant_id,
                    KbBinding.kb_id == kb_id,
                ),
            )
        ).scalar_one_or_none()
        if binding is None:
            raise CustomException(
                status_code=404,
                detail=f"知识库尚无绑定记录: tenant_id={tenant_id}, kb_id={kb_id}",
                custom_code=40411,
            )
        if int(binding.revision) != int(expected_revision):
            raise CustomException(
                status_code=409,
                detail=f"知识库绑定 CAS 切换冲突（旧 revision 或并发竞争）: expected_revision={expected_revision}, actual={binding.revision}",
                custom_code=40911,
            )

        ready, reasons, readiness_details = await check_generation_readiness(
            db,
            opensearch_gateway=gateway,
            tenant_id=tenant_id,
            kb_id=kb_id,
            target_generation=int(target_generation),
        )
        if not ready:
            raise CustomException(
                status_code=409,
                detail=f"目标代际 {target_generation} 尚未就绪，拒绝切换: {'; '.join(reasons)}",
                custom_code=40913,
                data={"reasons": reasons, "readiness": readiness_details},
            )

        before_state = {
            "active_release_code": binding.active_release_code,
            "active_generation": int(binding.active_generation),
            "revision": int(binding.revision),
        }

        cas_stmt = (
            update(KbBinding)
            .where(
                KbBinding.tenant_id == tenant_id,
                KbBinding.kb_id == kb_id,
                KbBinding.revision == int(expected_revision),
            )
            .values(
                previous_release_code=KbBinding.active_release_code,
                previous_generation=KbBinding.active_generation,
                active_release_code=target_release_code,
                active_generation=int(target_generation),
                backfill_generation=None,
                target_release_code=None,
                revision=KbBinding.revision + 1,
            )
            .execution_options(synchronize_session="fetch")
        )
        result = cast(CursorResult[Any], await db.execute(cas_stmt))
        if (result.rowcount or 0) != 1:
            raise CustomException(
                status_code=409,
                detail=f"知识库绑定 CAS 切换冲突（旧 revision 或并发竞争）: expected_revision={expected_revision}",
                custom_code=40911,
            )

        updated = (
            await db.execute(
                select(KbBinding).where(
                    KbBinding.tenant_id == tenant_id,
                    KbBinding.kb_id == kb_id,
                ),
            )
        ).scalar_one()

        after_state = {
            "active_release_code": updated.active_release_code,
            "active_generation": int(updated.active_generation),
            "previous_release_code": updated.previous_release_code,
            "previous_generation": updated.previous_generation,
            "revision": int(updated.revision),
        }
        await record_audit_log(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            domain="releases",
            command="switch_binding_generation",
            actor=actor,
            resource_type="kb_binding",
            resource_uid=f"{tenant_id}:{kb_id}",
            before_state=before_state,
            after_state=after_state,
            reason=f"CAS cutover to {target_release_code} gen={target_generation}",
            trace_id=trace_id,
            auto_commit=False,
        )
        if auto_commit:
            await db.commit()
        else:
            await db.flush()

        return {
            "tenant_id": tenant_id,
            "kb_id": kb_id,
            "active_release_code": updated.active_release_code,
            "active_generation": int(updated.active_generation),
            "previous_release_code": updated.previous_release_code,
            "previous_generation": updated.previous_generation,
            "revision": int(updated.revision),
            "readiness": readiness_details,
        }
    finally:
        if owns_gateway and gateway is not None:
            await gateway.close()


async def rollback_binding_generation(
    db: AsyncSession,
    *,
    opensearch_gateway: OpenSearchGateway | None,
    tenant_id: str,
    kb_id: str,
    target_release_code: str,
    target_generation: int,
    expected_revision: int,
    actor: str = "system",
    trace_id: str | None = None,
    auto_commit: bool = True,
    settings: BaseConfig | None = None,
) -> dict[str, Any]:
    """校验回滚目标代际已追平切换后全部新增、删除与废止变更后，通过 CAS 安全回切（PR09-AC06）。"""
    owns_gateway = False
    gateway = opensearch_gateway
    if gateway is None and settings is not None and getattr(settings, "OPENSEARCH_ENABLED", False):
        gateway = OpenSearchGateway.from_settings(settings)
        owns_gateway = True

    try:
        target_release = (
            await db.execute(
                select(KbRelease).where(
                    KbRelease.tenant_id == tenant_id,
                    KbRelease.kb_id == kb_id,
                    KbRelease.release_code == target_release_code,
                ),
            )
        ).scalar_one_or_none()
        if target_release is None:
            raise CustomException(
                status_code=404,
                detail=f"回滚目标发布版本不存在: release_code={target_release_code}",
                custom_code=40411,
            )
        if target_release.release_status != ReleaseStatus.PUBLISHED.value:
            raise CustomException(
                status_code=409,
                detail=f"回滚目标发布版本不可用: status={target_release.release_status}",
                custom_code=40912,
            )

        ready, reasons, readiness_details = await check_generation_readiness(
            db,
            opensearch_gateway=gateway,
            tenant_id=tenant_id,
            kb_id=kb_id,
            target_generation=int(target_generation),
        )
        if not ready:
            raise CustomException(
                status_code=409,
                detail=f"回滚目标代际 {target_generation} 尚未追平切换后增量变更，拒绝过早回切: {'; '.join(reasons)}",
                custom_code=40914,
                data={"reasons": reasons, "readiness": readiness_details},
            )

        binding = (
            await db.execute(
                select(KbBinding).where(
                    KbBinding.tenant_id == tenant_id,
                    KbBinding.kb_id == kb_id,
                ),
            )
        ).scalar_one_or_none()
        if binding is None:
            raise CustomException(
                status_code=404,
                detail=f"知识库尚无绑定记录: tenant_id={tenant_id}, kb_id={kb_id}",
                custom_code=40411,
            )

        before_state = {
            "active_release_code": binding.active_release_code,
            "active_generation": int(binding.active_generation),
            "revision": int(binding.revision),
        }

        cas_stmt = (
            update(KbBinding)
            .where(
                KbBinding.tenant_id == tenant_id,
                KbBinding.kb_id == kb_id,
                KbBinding.revision == int(expected_revision),
            )
            .values(
                previous_release_code=KbBinding.active_release_code,
                previous_generation=KbBinding.active_generation,
                active_release_code=target_release_code,
                active_generation=int(target_generation),
                backfill_generation=None,
                target_release_code=None,
                revision=KbBinding.revision + 1,
            )
            .execution_options(synchronize_session="fetch")
        )
        result = cast(CursorResult[Any], await db.execute(cas_stmt))
        if (result.rowcount or 0) != 1:
            raise CustomException(
                status_code=409,
                detail=f"知识库回滚 CAS 切换冲突: expected_revision={expected_revision}",
                custom_code=40911,
            )

        updated = (
            await db.execute(
                select(KbBinding).where(
                    KbBinding.tenant_id == tenant_id,
                    KbBinding.kb_id == kb_id,
                ),
            )
        ).scalar_one()

        after_state = {
            "active_release_code": updated.active_release_code,
            "active_generation": int(updated.active_generation),
            "previous_release_code": updated.previous_release_code,
            "previous_generation": updated.previous_generation,
            "revision": int(updated.revision),
        }
        await record_audit_log(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            domain="releases",
            command="rollback_binding_generation",
            actor=actor,
            resource_type="kb_binding",
            resource_uid=f"{tenant_id}:{kb_id}",
            before_state=before_state,
            after_state=after_state,
            reason=f"CAS rollback to {target_release_code} gen={target_generation}",
            trace_id=trace_id,
            auto_commit=False,
        )
        if auto_commit:
            await db.commit()
        else:
            await db.flush()

        return {
            "tenant_id": tenant_id,
            "kb_id": kb_id,
            "active_release_code": updated.active_release_code,
            "active_generation": int(updated.active_generation),
            "previous_release_code": updated.previous_release_code,
            "previous_generation": updated.previous_generation,
            "revision": int(updated.revision),
            "readiness": readiness_details,
        }
    finally:
        if owns_gateway and gateway is not None:
            await gateway.close()


__all__ = [
    "RECOMPUTE_SCOPE_REBUILD_FROM_CHUNKS",
    "RECOMPUTE_SCOPE_REBUILD_FROM_DOM",
    "RECOMPUTE_SCOPE_REBUILD_FROM_INDEX_INPUT",
    "RECOMPUTE_SCOPE_REBUILD_FROM_RAW",
    "RECOMPUTE_SCOPE_REUSE_INDEX",
    "WatermarkCatchUpResult",
    "catch_up_generation_watermark",
    "check_generation_readiness",
    "rollback_binding_generation",
    "start_generation_backfill",
    "switch_binding_generation",
    "validate_and_preview_release",
]
