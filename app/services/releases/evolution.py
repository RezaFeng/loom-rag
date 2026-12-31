# -*- coding: utf-8 -*-
# @Time    : 2026-12-27 00:55:00
# @Author  : yangyuexiong
# @File    : evolution.py
"""PR09 不可变方案演进、依赖摘要影响分析、双代际回填、增量水位追平、CAS 切换与安全回滚服务。"""

from __future__ import annotations

import asyncio
import hashlib
import json
import re
from dataclasses import dataclass
from typing import Any, cast

from loguru import logger
from sqlalchemy import and_, func, select, update
from sqlalchemy.engine import CursorResult
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased

from app.components.builtin import ensure_builtin_operators_registered
from app.core.config import BaseConfig, get_config
from app.core.custom_exception import CustomException, QoSDeferred
from app.core.enums import (
    BBoxPrecision,
    BuildStatus,
    ContentLayer,
    DocumentLifecycleStatus,
    IngestRunStatus,
    ReleaseStatus,
)
from app.core.transitions import Clock, default_clock
from app.documents.chunker import chunk_unified_dom
from app.documents.docpack import DocPackRangeReader
from app.integrations.model_gateway import ModelGatewayClient
from app.integrations.qdrant import QdrantHybridVectorStore
from app.integrations.qos import QoSGovernor
from app.integrations.storage import RustFSClient
from app.integrations.vector_store import (
    HybridVectorStore,
    freeze_vector_contract,
    resolve_vector_target,
)
from app.models.base import shanghai_now
from app.models.document import KbActivePointer, KbChunkEvidence, KbDocBuild, KbDocTree, KbDocument, KbIngestRun
from app.models.release import KbBinding, KbRelease
from app.pipelines.compiler import CompiledPipeline, compile_pipeline
from app.pipelines.contracts import ChunkRecord, DOMNode, UnifiedDOM
from app.pipelines.templates import DEFAULT_RELEASE_DEFINITION, resolve_pipeline_reference
from app.services.access.service import record_audit_log
from app.services.ingestion.admission import (
    acquire_heavy_capacity_lock_and_clock,
    build_claimable_backfill_conditions,
    compute_heavy_slot_budgets,
    epoch_to_shanghai_naive,
    get_heavy_slot_occupancy,
    read_pg_clock_after_lock,
)
from app.services.ingestion.mutations import reschedule_stale_generation_runs_in_tx
from app.services.operations.service import apply_persisted_qos_policy_readonly
from app.services.publication.chunk_loader import (
    extract_manifest_tag_facets,
    load_chunks_from_docpack_key,
)
from app.services.publication.indexer import build_chunk_doc_id, index_and_verify_build
from app.services.publication.mutations import (
    count_generation_chunk_evidences,
    delete_active_pointer_for_generation_in_tx,
    delete_build_chunk_evidences_in_tx,
    notify_ingest_slot_freed_in_tx,
    persist_backfill_artifacts_in_tx,
    prune_page_chunk_evidences_in_tx,
    register_backfill_published_build_in_tx,
    upsert_active_pointer_for_generation_in_tx,
)
from app.services.publication.targets import generation_vector_target
from app.utils.html_table import TableGrid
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
    candidate_definition = {**candidate_definition, "index_contract": freeze_vector_contract(dict(candidate_definition.get("index_contract") or {}))}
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


async def get_backfill_progress(db: AsyncSession, *, tenant_id: str, kb_id: str) -> dict[str, Any]:
    """仅读取授权库的持久化进度，隐藏内部认领凭证。"""
    binding = await db.scalar(select(KbBinding).where(KbBinding.tenant_id == tenant_id, KbBinding.kb_id == kb_id))
    if binding is None:
        raise CustomException(status_code=404, detail="知识库尚未初始化绑定记录", custom_code=40411)
    progress = dict(binding.backfill_watermark_json or {})
    progress.pop("claim", None)
    return {"kb_id": kb_id, "revision": binding.revision, "active_generation": binding.active_generation, "watermark": progress}


async def start_generation_backfill(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    target_release_code: str,
    expected_revision: int,
    target_generation: int | None = None,
    actor: str = "system",
    trace_id: str | None = None,
    auto_commit: bool = True,
) -> dict[str, Any]:
    """通过 revision 条件 CAS 启动新代际后台回填，登记可恢复的分页工作（PR09-AC04）。"""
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
    if binding.backfill_generation is not None:
        if (target_generation, target_release_code) != (binding.backfill_generation, binding.target_release_code):
            raise CustomException(status_code=409, detail="已有回填目标，请指定原方案与代际重验", custom_code=40913)
        if (binding.backfill_watermark_json or {}).get("status") in {"queued", "running"}:
            raise CustomException(status_code=409, detail="回填正在执行", custom_code=40913)
    elif target_generation is not None and (target_generation, target_release_code) != (binding.previous_generation, binding.previous_release_code):
        raise CustomException(status_code=409, detail="只允许追平已登记的上一代际", custom_code=40914)
    backfill_generation = target_generation or max(active_generation, int(binding.previous_generation or 0)) + 1
    preview = await validate_and_preview_release(db, tenant_id=tenant_id, kb_id=kb_id, candidate_definition=target_release.definition_json)
    scope = preview["impact"]["recompute_scope"]
    if scope == RECOMPUTE_SCOPE_REBUILD_FROM_RAW:
        raise CustomException(status_code=409, detail="解析契约变更需要从原件重新解析", custom_code=40913)
    progress: dict[str, Any] = {
        "recompute_scope": scope,
        "source_generation": active_generation,
        "target_generation": backfill_generation,
        "target_release_code": target_release_code,
        "status": "queued",
        "cursor": "",
        "submitted_at": shanghai_now().isoformat(),
        "scanned": 0,
        "synced_doc_count": 0,
        "removed_doc_count": 0,
        "caught_up": False,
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
            backfill_watermark_json=progress,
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
    await notify_ingest_slot_freed_in_tx(db, f"backfill:start:{tenant_id}:{kb_id}")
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
        "watermark": progress,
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
    raw_kv = raw.get("kv_header")
    kv_header = {str(k): str(v) for k, v in raw_kv.items()} if isinstance(raw_kv, dict) else None
    raw_meta = raw.get("meta")
    meta = dict(raw_meta) if isinstance(raw_meta, dict) else {}
    raw_body_bbox = raw.get("body_bbox")
    body_bbox = [int(v) for v in raw_body_bbox] if isinstance(raw_body_bbox, list) and len(raw_body_bbox) == 4 else None
    raw_group_bbox = raw.get("group_bbox")
    group_bbox = [int(v) for v in raw_group_bbox] if isinstance(raw_group_bbox, list) and len(raw_group_bbox) == 4 else None
    raw_polygon = raw.get("polygon")
    polygon = (
        [[int(pt[0]), int(pt[1])] for pt in raw_polygon if isinstance(pt, list) and len(pt) == 2]
        if isinstance(raw_polygon, list) and len(raw_polygon) >= 3
        else None
    )
    raw_font_size = raw.get("font_size_pt")
    font_size_pt = float(raw_font_size) if isinstance(raw_font_size, (int, float)) else None
    title = str(raw.get("title") or "")
    table_grid = TableGrid.from_dict(raw.get("table_grid"))
    return DOMNode(
        node_id=str(raw.get("node_id") or ""),
        parent_id=str(raw["parent_id"]) if raw.get("parent_id") is not None else None,
        kind=str(raw.get("kind") or "paragraph"),
        title=title,
        text=str(raw.get("text") or ""),
        level=int(raw.get("level") or 0),
        layer=layer,
        page_no=int(raw.get("page_no") or 1),
        bbox=bbox,
        body_bbox=body_bbox,
        group_bbox=group_bbox,
        polygon=polygon,
        precision=precision,
        table_grid=table_grid,
        kv_header=kv_header,
        asset_ref=str(raw["asset_ref"]) if raw.get("asset_ref") else None,
        style_name=str(raw.get("style_name") or ""),
        font_size_pt=font_size_pt,
        is_bold=bool(raw.get("is_bold", False)),
        meta=meta,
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
    docpack_key = str(source_build.docpack_object_key or "").strip()
    if recompute_scope == RECOMPUTE_SCOPE_REBUILD_FROM_DOM:
        dom_payload: dict[str, Any] | None = None
        if storage is not None and docpack_key:
            try:
                raw_dom = await DocPackRangeReader.read_entry(storage, storage.bucket_docpack, docpack_key, "dom.json")
                parsed_dom = json.loads(raw_dom.decode("utf-8"))
                if isinstance(parsed_dom, dict):
                    dom_payload = parsed_dom
            except Exception as exc:  # noqa: BLE001
                logger.debug(f"从 DocPack 读取 dom.json 失败，尝试退回 KbDocTree: doc_uid={doc.doc_uid}, err={exc}")

        if dom_payload is None:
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
                dom_payload = src_tree.tree_json

        if dom_payload is not None:
            try:
                dom = _unified_dom_from_tree_json(dom_payload, fallback_title=str(doc.title or ""))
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
            except Exception as exc:
                raise CustomException(status_code=409, detail="目标代际重切失败", custom_code=40913) from exc
        raise CustomException(status_code=409, detail="缺少可用于目标代际重切的 DOM", custom_code=40913)

    if storage is None or not docpack_key:
        logger.warning(f"回填缺少 RustFS 客户端或 docpack_object_key，跳过读取切块: doc_uid={doc.doc_uid}, build_uid={source_build.build_uid}")
        return []

    _, source_chunks = await load_chunks_from_docpack_key(
        storage,
        docpack_object_key=docpack_key,
        tenant_id=tenant_id,
        kb_id=kb_id,
        doc_uid=doc.doc_uid,
        doc_version=doc_version,
        build_uid=target_build_uid,
        override_tag_facets=extract_manifest_tag_facets(source_build.manifest_json),
    )
    rebound: list[ChunkRecord] = []
    for rec in source_chunks:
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
                doc_title=rec.doc_title or doc.title or "",
                heading_path=rec.heading_path,
                chunk_text=rec.chunk_text,
                raw_text=rec.raw_text,
                page_start=rec.page_start,
                std_code=rec.std_code,
                doc_year=rec.doc_year,
                tag_facets=list(rec.tag_facets),
                concept_uids=list(rec.concept_uids),
                entity_uids=list(rec.entity_uids),
                prov_boxes=list(rec.prov_boxes),
                token_count=rec.token_count,
            ),
        )
    rebound.sort(key=lambda c: c.chunk_index)
    return rebound


async def _lock_claim(
    db: AsyncSession,
    binding_id: int,
    claim: str,
    *,
    acquire_capacity_lock: bool = False,
    clock: Clock = default_clock,
) -> tuple[KbBinding, float]:
    """锁定当前回填认领并按锁后权威 PG 时钟校验租约有效性（页首续租前先取全局锁 `(1802, 1)`）。"""
    if acquire_capacity_lock:
        await acquire_heavy_capacity_lock_and_clock(db, clock=clock)
    binding = await db.scalar(
        select(KbBinding)
        .where(KbBinding.id == binding_id, KbBinding.backfill_watermark_json["claim"].as_string() == claim)
        .with_for_update()
        .execution_options(populate_existing=True),
    )
    _, now_epoch, _ = await read_pg_clock_after_lock(db, clock=clock)
    raw_lease = (binding.backfill_watermark_json or {}).get("lease_until") if binding is not None else None
    if binding is None or raw_lease is None or float(raw_lease) <= now_epoch:
        raise CustomException(status_code=409, detail="回填认领已失效", custom_code=40913)
    return binding, now_epoch


async def run_backfill_batch(
    db: AsyncSession,
    *,
    storage: RustFSClient,
    vector_store: HybridVectorStore,
    model_gateway: ModelGatewayClient,
    batch_size: int = 16,
    qos_governor: QoSGovernor | None = None,
    settings: BaseConfig | None = None,
    clock: Clock = default_clock,
) -> WatermarkCatchUpResult | None:
    """在全局单锁 `(1802, 1)` + 锁后 PG 时钟下按 Guard-Channel 共享 P2 预算原子认领并执行一页代际回填。"""
    if not 1 <= batch_size <= 100:
        raise ValueError("回填批次必须在 1..100 之间")

    if qos_governor is not None:
        global_deferred = await qos_governor.bulk_deferral()
        if global_deferred is not None:
            return None

    cfg = settings or get_config()
    now_sh, now_epoch, _ = await acquire_heavy_capacity_lock_and_clock(db, clock=clock)
    active_p1, active_p2 = await get_heavy_slot_occupancy(db, now_sh=now_sh, now_epoch=now_epoch, clock=clock)
    _, _, _, free_p2 = compute_heavy_slot_budgets(
        total_slots=int(cfg.KB_INGEST_TOTAL_SLOTS),
        reserved_p1_slots=int(cfg.KB_INGEST_RESERVED_P1_SLOTS),
        active_p1=active_p1,
        active_p2=active_p2,
        allow_bulk=True,
    )
    if free_p2 <= 0:
        await db.commit()
        return None

    binding = await db.scalar(
        select(KbBinding)
        .where(*build_claimable_backfill_conditions(now_epoch))
        .order_by(KbBinding.update_time.asc(), KbBinding.id.asc())
        .limit(1)
        .with_for_update(skip_locked=True)
        .execution_options(populate_existing=True),
    )
    if binding is None:
        await db.commit()
        return None

    claim = generate_uuid7()
    claimed_binding_id = binding.id
    progress = dict(binding.backfill_watermark_json or {})
    for field in ("retry_at", "error", "current_doc_uid", "dispatch_token", "dispatch_until"):
        progress.pop(field, None)
    binding.backfill_watermark_json = {
        **progress,
        "status": "running",
        "claim": claim,
        "lease_until": now_epoch + 900.0,
    }
    binding.update_time = now_sh
    await db.commit()
    try:
        if qos_governor is not None:
            await apply_persisted_qos_policy_readonly(db, tenant_id=binding.tenant_id, governor=qos_governor)
            await db.commit()
            deferred = await qos_governor.bulk_deferral()
            if deferred:
                raise deferred
        return await _process_backfill_page(
            db,
            binding=binding,
            claim=claim,
            storage=storage,
            vector_store=vector_store,
            model_gateway=model_gateway,
            batch_size=batch_size,
            clock=clock,
        )
    except Exception as exc:
        await db.rollback()
        state = KbBinding.backfill_watermark_json
        failed = await db.scalar(
            select(KbBinding)
            .where(KbBinding.id == claimed_binding_id, state["claim"].as_string() == claim)
            .with_for_update()
            .execution_options(populate_existing=True),
        )
        err_now_sh, err_now_epoch, _ = await read_pg_clock_after_lock(db, clock=clock)
        raw_lease = (failed.backfill_watermark_json or {}).get("lease_until") if failed is not None else None
        if failed is not None and raw_lease is not None and float(raw_lease) > err_now_epoch:
            progress = dict(failed.backfill_watermark_json or {})
            progress.pop("claim", None)
            progress.pop("lease_until", None)
            if isinstance(exc, QoSDeferred):
                progress.update(status="queued", error=exc.reason, retry_at=err_now_epoch + max(1, exc.retry_after_seconds))
            else:
                progress.update(status="failed", error=type(exc).__name__)
            failed.backfill_watermark_json = progress
            failed.update_time = err_now_sh
            await notify_ingest_slot_freed_in_tx(db, f"backfill:{claimed_binding_id}")
            await db.commit()
        if isinstance(exc, QoSDeferred):
            return None
        raise


async def _process_backfill_page(
    db: AsyncSession,
    *,
    binding: KbBinding,
    claim: str,
    storage: RustFSClient,
    vector_store: HybridVectorStore,
    model_gateway: ModelGatewayClient,
    batch_size: int,
    clock: Clock = default_clock,
) -> WatermarkCatchUpResult:
    tenant_id, kb_id = binding.tenant_id, binding.kb_id
    target_generation = int(binding.backfill_generation or 0)
    resolved_release_code = str(binding.target_release_code)
    progress = dict(binding.backfill_watermark_json or {})
    if target_generation == binding.active_generation or progress["source_generation"] != binding.active_generation:
        raise CustomException(status_code=409, detail="回填源代际已变更", custom_code=40913)
    target_release_row = (
        await db.execute(
            select(KbRelease).where(
                KbRelease.tenant_id == tenant_id,
                KbRelease.kb_id == kb_id,
                KbRelease.release_code == resolved_release_code,
            ),
        )
    ).scalar_one_or_none()
    if target_release_row is None or target_release_row.release_status != ReleaseStatus.PUBLISHED.value:
        raise CustomException(status_code=409, detail="回填方案不可用", custom_code=40912)
    target = resolve_vector_target(
        target_release_row.index_contract_json,
        tenant_id=tenant_id,
        kb_id=kb_id,
        generation=target_generation,
    )
    target_release_def = target_release_row.definition_json
    embedding = target_release_row.index_contract_json["embedding"]
    effective_embedding_model = str(embedding["model"])
    effective_embedding_dim = int(embedding["dimensions"])
    recompute_scope = progress.get("recompute_scope")

    page_docs = list(
        (
            await db.execute(
                select(KbDocument)
                .where(
                    KbDocument.tenant_id == tenant_id,
                    KbDocument.kb_id == kb_id,
                    KbDocument.doc_uid > progress["cursor"],
                )
                .order_by(KbDocument.doc_uid.asc())
                .limit(batch_size),
            )
        )
        .scalars()
        .all(),
    )
    page_doc_uids = [str(doc.doc_uid) for doc in page_docs]
    target_pointers: dict[str, KbActivePointer] = {}
    source_builds_by_doc_ver: dict[tuple[str, int], KbDocBuild] = {}
    existing_builds_by_uid: dict[str, KbDocBuild] = {}
    pg_counts_by_build: dict[str, int] = {}

    if page_doc_uids:
        target_pointers = {
            str(ptr.doc_uid): ptr
            for ptr in (
                await db.execute(
                    select(KbActivePointer).where(
                        KbActivePointer.tenant_id == tenant_id,
                        KbActivePointer.kb_id == kb_id,
                        KbActivePointer.doc_uid.in_(page_doc_uids),
                        KbActivePointer.generation == int(target_generation),
                    ),
                )
            )
            .scalars()
            .all()
        }

        active_page_doc_uids = [
            str(doc.doc_uid) for doc in page_docs if str(doc.lifecycle_status) == DocumentLifecycleStatus.ACTIVE.value and int(doc.active_version or 0) > 0
        ]
        if active_page_doc_uids:
            source_build_rows = list(
                (
                    await db.execute(
                        select(KbDocBuild)
                        .join(
                            KbActivePointer,
                            and_(
                                KbActivePointer.tenant_id == KbDocBuild.tenant_id,
                                KbActivePointer.kb_id == KbDocBuild.kb_id,
                                KbActivePointer.doc_uid == KbDocBuild.doc_uid,
                                KbActivePointer.generation == KbDocBuild.generation,
                                KbActivePointer.active_build_uid == KbDocBuild.build_uid,
                            ),
                        )
                        .where(
                            KbDocBuild.tenant_id == tenant_id,
                            KbDocBuild.kb_id == kb_id,
                            KbDocBuild.doc_uid.in_(active_page_doc_uids),
                            KbDocBuild.generation == progress["source_generation"],
                            KbDocBuild.build_status == BuildStatus.PUBLISHED.value,
                        )
                        .execution_options(populate_existing=True),
                    )
                )
                .scalars()
                .all(),
            )
            for sb in source_build_rows:
                source_builds_by_doc_ver[(str(sb.doc_uid), int(sb.doc_version))] = sb

        existing_target_build_uids = sorted({str(ptr.active_build_uid) for ptr in target_pointers.values() if ptr.active_build_uid})
        if existing_target_build_uids:
            existing_build_rows = list(
                (
                    await db.execute(
                        select(KbDocBuild).where(
                            KbDocBuild.tenant_id == tenant_id,
                            KbDocBuild.kb_id == kb_id,
                            KbDocBuild.build_uid.in_(existing_target_build_uids),
                        ),
                    )
                )
                .scalars()
                .all(),
            )
            existing_builds_by_uid = {str(b.build_uid): b for b in existing_build_rows}

            pg_count_rows = (
                await db.execute(
                    select(KbChunkEvidence.build_uid, func.count(KbChunkEvidence.id))
                    .where(
                        KbChunkEvidence.tenant_id == tenant_id,
                        KbChunkEvidence.kb_id == kb_id,
                        KbChunkEvidence.build_uid.in_(existing_target_build_uids),
                    )
                    .group_by(KbChunkEvidence.build_uid),
                )
            ).all()
            pg_counts_by_build = {str(b_uid): int(cnt or 0) for b_uid, cnt in pg_count_rows}

        # 每页仅续租一次 KbBinding 认领租约（取 `(1802, 1)` + 锁后 PG 时钟，防跨 TTL 续租复活），避免逐文档锁行与提交放大
        locked, renew_epoch = await _lock_claim(db, binding.id, claim, acquire_capacity_lock=True, clock=clock)
        locked.backfill_watermark_json = {
            **progress,
            "current_doc_uid": page_doc_uids[0],
            "lease_until": renew_epoch + 900.0,
        }
        locked.update_time = epoch_to_shanghai_naive(renew_epoch)
        await db.commit()
    elif db.in_transaction():
        # 释放初始只读事务，避免在外部 Qdrant ensure_target I/O 期间持有 idle in transaction。
        await db.commit()

    await vector_store.ensure_target(target)

    synced_doc_uids: list[str] = []
    replaced_doc_uids: list[str] = []
    removed_doc_uids: list[str] = []

    for doc in page_docs:
        doc_uid = str(doc.doc_uid)
        existing_ptr = target_pointers.get(doc_uid)
        is_active = str(doc.lifecycle_status) == DocumentLifecycleStatus.ACTIVE.value and int(doc.active_version or 0) > 0

        if not is_active:
            if existing_ptr is None:
                continue
            # 已删除/废止/级联替代文档：清理目标代际指针、PG 证据行与 Qdrant 向量点，确保零复活。
            await _lock_claim(db, binding.id, claim, clock=clock)
            old_build_uid = await delete_active_pointer_for_generation_in_tx(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_uid,
                generation=int(target_generation),
            )
            deleted_pg = 0
            if old_build_uid:
                deleted_pg = await delete_build_chunk_evidences_in_tx(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    build_uid=old_build_uid,
                )
            await db.commit()
            deleted_vec = await vector_store.delete_build(target, build_uid=old_build_uid) if old_build_uid else 0
            if old_build_uid is not None or deleted_pg > 0 or deleted_vec > 0:
                removed_doc_uids.append(doc_uid)
            continue

        # 从本页批量预加载结果获取该文档当前权威 active_version 对应的已发布源构建。
        source_build = source_builds_by_doc_ver.get((doc_uid, int(doc.active_version)))
        if source_build is None:
            raise CustomException(status_code=409, detail="生效源构建缺失", custom_code=40913)

        # 活跃文档：校验目标代际指针版本、PG 证据表与 Qdrant 点数是否一致。
        need_sync = False
        is_replacement = False
        if existing_ptr is None:
            need_sync = True
        elif int(existing_ptr.active_doc_version) != int(doc.active_version):
            need_sync = True
            is_replacement = True
        else:
            existing_build = existing_builds_by_uid.get(str(existing_ptr.active_build_uid))
            expected_chunk_count = int(existing_build.chunk_count or 0) if existing_build is not None else -1
            existing_build_published = existing_build is not None and existing_build.build_status == BuildStatus.PUBLISHED.value
            if (
                not existing_build_published
                or existing_build is None
                or extract_manifest_tag_facets(existing_build.manifest_json) != extract_manifest_tag_facets(source_build.manifest_json)
            ):
                need_sync = True
            else:
                pg_count = pg_counts_by_build.get(str(existing_ptr.active_build_uid), 0)
                if pg_count != expected_chunk_count:
                    need_sync = True
                else:
                    expected_ids = {build_chunk_doc_id(existing_ptr.active_build_uid, i): i for i in range(expected_chunk_count)}
                    need_sync = not await vector_store.verify_build(
                        target,
                        build_uid=existing_ptr.active_build_uid,
                        doc_uid=doc_uid,
                        doc_version=int(doc.active_version),
                        expected_chunks=expected_ids,
                        non_empty_sparse_ids=(),
                    )

        if not need_sync:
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
        if db.in_transaction():
            await db.commit()

        batch_res = await index_and_verify_build(
            vector_store,
            target=target,
            db=db,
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
        if not batch_res.verified or batch_res.proof is None:
            raise CustomException(
                status_code=503,
                detail=f"目标代际索引核验失败: doc_uid={doc_uid}, generation={target_generation}, detail={batch_res.error_detail}",
                custom_code=50310,
            )

        await _lock_claim(db, binding.id, claim, clock=clock)
        current = await db.scalar(select(KbDocument).where(KbDocument.id == doc.id).with_for_update().execution_options(populate_existing=True))
        if current is None or current.lifecycle_status != DocumentLifecycleStatus.ACTIVE.value or current.active_version != source_build.doc_version:
            await delete_build_chunk_evidences_in_tx(db, tenant_id=tenant_id, kb_id=kb_id, build_uid=new_build_uid)
            await db.commit()
            await vector_store.delete_build(target, build_uid=new_build_uid)
            continue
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
                "index_verification": {
                    "build_uid": new_build_uid,
                    "generation": target_generation,
                    "chunk_count": len(chunks),
                    "vector_dim": effective_embedding_dim,
                    "verified_targets": list(batch_res.proof.verified_targets),
                    "refresh_visible": True,
                },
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
            chunk_count=len(chunks),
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
            await delete_build_chunk_evidences_in_tx(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                build_uid=replaced_old_build_uid,
            )
            await db.commit()
            await vector_store.delete_build(target, build_uid=replaced_old_build_uid)

        synced_doc_uids.append(doc_uid)
        if is_replacement:
            replaced_doc_uids.append(doc_uid)

    # 仅清理本页已处理文档的退役构建，避免按全库指针生成无界排除列表。
    await _lock_claim(db, binding.id, claim, clock=clock)
    page_ids = [doc.doc_uid for doc in page_docs]
    retained = list(
        await db.scalars(
            select(KbActivePointer.active_build_uid).where(
                KbActivePointer.tenant_id == tenant_id,
                KbActivePointer.kb_id == kb_id,
                KbActivePointer.generation == target_generation,
                KbActivePointer.doc_uid.in_(page_ids),
            )
        )
    )
    if page_ids:
        await prune_page_chunk_evidences_in_tx(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            generation=target_generation,
            doc_uids=page_ids,
            retained_build_uids=retained,
        )
    await db.commit()
    if page_ids:
        await vector_store.prune_page(target, doc_uids=page_ids, retained_build_uids=retained)

    last_page = len(page_docs) < batch_size
    rescheduled_runs: list[tuple[str, str]] = []
    indexed_chunk_count = 0
    parity = False
    if last_page:
        _, _, details = await check_generation_readiness(db, vector_store=vector_store, tenant_id=tenant_id, kb_id=kb_id, target_generation=target_generation)
        indexed_chunk_count = int(details["actual_indexed_chunks"] or 0)
        parity = (
            not any(details[key] for key in ("missing_docs", "stale_version_docs", "lingering_deleted_docs"))
            and indexed_chunk_count == details["expected_chunk_count"]
            and int(details.get("pg_evidence_count") or 0) == details["expected_chunk_count"]
        )
    locked, end_epoch = await _lock_claim(db, binding.id, claim, clock=clock)
    if parity:
        rescheduled_runs = await reschedule_stale_generation_runs_in_tx(
            db, tenant_id=tenant_id, kb_id=kb_id, target_generation=target_generation, target_release_code=resolved_release_code, limit=batch_size
        )
    finished = parity and len(rescheduled_runs) < batch_size
    for field in ("claim", "lease_until", "current_doc_uid"):
        progress.pop(field, None)
    progress["cursor"] = page_docs[-1].doc_uid if page_docs else progress["cursor"]
    if last_page and not parity:
        progress["cursor"] = ""
    progress["scanned"] += len(page_docs)
    progress["synced_doc_count"] += len(synced_doc_uids)
    progress["removed_doc_count"] += len(removed_doc_uids)
    progress["caught_up"] = finished
    progress["status"] = "ready" if finished else "queued"
    if finished:
        progress["caught_up_at"] = epoch_to_shanghai_naive(end_epoch).isoformat()
    locked.backfill_watermark_json = progress
    locked.update_time = epoch_to_shanghai_naive(end_epoch)
    await record_audit_log(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        domain="releases",
        command="process_backfill_batch",
        actor="system",
        resource_type="kb_binding",
        resource_uid=f"{tenant_id}:{kb_id}",
        after_state=progress,
        reason=f"backfill generation {target_generation}",
        auto_commit=False,
    )
    await notify_ingest_slot_freed_in_tx(db, f"backfill:{locked.id}")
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
        manifest_parity=parity,
    )


async def check_generation_readiness(
    db: AsyncSession,
    *,
    vector_store: HybridVectorStore | None,
    tenant_id: str,
    kb_id: str,
    target_generation: int,
) -> tuple[bool, list[str], dict[str, Any]]:
    """校验目标代际是否已完全追平增量积压且 Qdrant 点数与 PG 证据行数双端完整。"""
    reasons: list[str] = []

    scope = (KbDocument.tenant_id == tenant_id, KbDocument.kb_id == kb_id)
    active = and_(KbDocument.lifecycle_status == DocumentLifecycleStatus.ACTIVE.value, KbDocument.active_version > 0)
    pointer = and_(
        KbActivePointer.tenant_id == KbDocument.tenant_id,
        KbActivePointer.kb_id == KbDocument.kb_id,
        KbActivePointer.doc_uid == KbDocument.doc_uid,
        KbActivePointer.generation == target_generation,
    )
    published = and_(
        KbDocBuild.tenant_id == tenant_id,
        KbDocBuild.kb_id == kb_id,
        KbDocBuild.doc_uid == KbDocument.doc_uid,
        KbDocBuild.build_uid == KbActivePointer.active_build_uid,
        KbDocBuild.generation == target_generation,
        KbDocBuild.doc_version == KbActivePointer.active_doc_version,
        KbDocBuild.build_status == BuildStatus.PUBLISHED.value,
    )
    documents = select(KbDocument.doc_uid).outerjoin(KbActivePointer, pointer).outerjoin(KbDocBuild, published).where(*scope)

    # 拒绝原因只采样前 20 个文档，汇总由数据库完成。
    async def sample(condition: Any) -> list[str]:
        return list(await db.scalars(documents.where(condition).order_by(KbDocument.doc_uid).limit(20)))

    missing_docs = await sample(and_(active, KbDocBuild.id.is_(None)))
    stale_version_docs = await sample(and_(active, KbActivePointer.active_doc_version != KbDocument.active_version))
    source_ptr = aliased(KbActivePointer)
    source_build = aliased(KbDocBuild)
    stale_tags = await db.scalars(
        documents.join(KbBinding, and_(KbBinding.tenant_id == KbDocument.tenant_id, KbBinding.kb_id == KbDocument.kb_id))
        .join(
            source_ptr,
            and_(
                source_ptr.tenant_id == KbDocument.tenant_id,
                source_ptr.kb_id == KbDocument.kb_id,
                source_ptr.doc_uid == KbDocument.doc_uid,
                source_ptr.generation == KbBinding.active_generation,
            ),
        )
        .join(
            source_build,
            and_(source_build.tenant_id == source_ptr.tenant_id, source_build.kb_id == source_ptr.kb_id, source_build.build_uid == source_ptr.active_build_uid),
        )
        .where(active, source_build.manifest_json["normalized_facets"].as_string().is_distinct_from(KbDocBuild.manifest_json["normalized_facets"].as_string()))
        .limit(20)
    )
    stale_version_docs.extend(stale_tags)
    lingering_deleted_docs = await sample(and_(~active, KbActivePointer.id.is_not(None)))
    expected_total_chunks = int(
        await db.scalar(
            select(func.sum(KbDocBuild.chunk_count)).select_from(KbDocument).join(KbActivePointer, pointer).join(KbDocBuild, published).where(*scope, active)
        )
        or 0
    )

    if missing_docs:
        reasons.append(f"uncaught_up_missing_docs:{','.join(sorted(missing_docs))}")
    if stale_version_docs:
        reasons.append(f"uncaught_up_stale_version_docs:{','.join(sorted(stale_version_docs))}")
    if lingering_deleted_docs:
        reasons.append(f"uncaught_up_deleted_or_abolished_docs:{','.join(sorted(lingering_deleted_docs))}")

    pending_runs = int(
        await db.scalar(
            select(func.count())
            .select_from(KbIngestRun)
            .where(
                KbIngestRun.tenant_id == tenant_id,
                KbIngestRun.kb_id == kb_id,
                KbIngestRun.generation == target_generation,
                KbIngestRun.run_status.in_((IngestRunStatus.QUEUED.value, IngestRunStatus.RUNNING.value, IngestRunStatus.RETRY_WAIT.value)),
            )
        )
        or 0
    )
    if pending_runs:
        reasons.append(f"pending_target_generation_runs:{pending_runs}")

    if db.in_transaction():
        await db.commit()

    target = await generation_vector_target(db, tenant_id, kb_id, target_generation)
    pg_evidence_count = await count_generation_chunk_evidences(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        generation=int(target_generation),
    )
    await db.commit()
    if pg_evidence_count != expected_total_chunks:
        reasons.append(f"pg_evidence_count_mismatch:expected={expected_total_chunks},actual={pg_evidence_count}")

    actual_indexed_chunks: int | None = None
    if vector_store is None:
        reasons.append("vector_store_unavailable")
    else:
        expected_targets = list(target.verified_targets)
        verify_sem = asyncio.Semaphore(16)

        async def _verify_single_build(row: Any) -> str | None:
            expected_ids = {build_chunk_doc_id(row.build_uid, i): i for i in range(row.chunk_count)}
            async with verify_sem:
                ok = await vector_store.verify_build(
                    target,
                    build_uid=row.build_uid,
                    doc_uid=row.doc_uid,
                    doc_version=row.doc_version,
                    expected_chunks=expected_ids,
                    non_empty_sparse_ids=(),
                )
            return None if ok else str(row.doc_uid)

        cursor = 0
        while True:
            rows = (
                await db.execute(
                    select(
                        KbDocBuild.id,
                        KbDocBuild.build_uid,
                        KbDocBuild.doc_uid,
                        KbDocBuild.doc_version,
                        KbDocBuild.chunk_count,
                        KbDocBuild.manifest_json,
                    )
                    .select_from(KbDocument)
                    .join(KbActivePointer, pointer)
                    .join(KbDocBuild, published)
                    .where(*scope, active, KbDocBuild.id > cursor)
                    .order_by(KbDocBuild.id)
                    .limit(128)
                )
            ).all()
            await db.commit()
            if not rows:
                break

            needs_verify: list[Any] = []
            for row in rows:
                manifest = row.manifest_json if isinstance(row.manifest_json, dict) else {}
                verification = manifest.get("index_verification")
                stamped_valid = (
                    isinstance(verification, dict)
                    and verification.get("verified_targets") == expected_targets
                    and verification.get("build_uid") == row.build_uid
                    and verification.get("vector_dim") == target.dimensions
                    and verification.get("generation") == int(target_generation)
                    and verification.get("chunk_count") == int(row.chunk_count)
                    and bool(verification.get("refresh_visible"))
                )
                if not stamped_valid:
                    needs_verify.append(row)

            if needs_verify:
                failed_docs = [doc_uid for doc_uid in await asyncio.gather(*(_verify_single_build(row) for row in needs_verify)) if doc_uid is not None]
                if failed_docs:
                    missing_docs.append(failed_docs[0])
                    reasons.append("qdrant_build_unverified")
                    break
            cursor = rows[-1].id

        actual_indexed_chunks = await vector_store.count_points(target)
        if actual_indexed_chunks != expected_total_chunks:
            reasons.append(f"index_chunk_count_mismatch:expected={expected_total_chunks},actual={actual_indexed_chunks}")

    details = {
        "target_generation": int(target_generation),
        "missing_docs": sorted(missing_docs),
        "stale_version_docs": sorted(stale_version_docs),
        "lingering_deleted_docs": sorted(lingering_deleted_docs),
        "pending_run_count": pending_runs,
        "expected_chunk_count": expected_total_chunks,
        "actual_indexed_chunks": actual_indexed_chunks,
        "pg_evidence_count": pg_evidence_count,
    }
    return (not reasons, reasons, details)


async def switch_binding_generation(
    db: AsyncSession,
    *,
    vector_store: HybridVectorStore | None,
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
    owns_store = False
    store: HybridVectorStore | None = vector_store
    if store is None and settings is not None and (getattr(settings, "QDRANT_ENABLED", False) or str(getattr(settings, "QDRANT_URL", "")).strip()):
        store = QdrantHybridVectorStore.from_settings(settings)
        owns_store = True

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
        freeze_vector_contract(dict(target_release.index_contract_json or {}), settings=settings)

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

        progress = binding.backfill_watermark_json or {}
        if (
            binding.backfill_generation != target_generation
            or binding.target_release_code != target_release_code
            or progress.get("status") != "ready"
            or progress.get("source_generation") != binding.active_generation
            or binding.previous_generation == target_generation
        ):
            raise CustomException(status_code=409, detail="回填目标不匹配或尚未追平", custom_code=40913)

        ready, reasons, readiness_details = await check_generation_readiness(
            db,
            vector_store=store,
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
                KbBinding.backfill_generation == target_generation,
                KbBinding.target_release_code == target_release_code,
                KbBinding.backfill_watermark_json["status"].as_string() == "ready",
            )
            .values(
                previous_release_code=KbBinding.active_release_code,
                previous_generation=KbBinding.active_generation,
                active_release_code=target_release_code,
                active_generation=int(target_generation),
                backfill_generation=None,
                backfill_watermark_json=None,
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
        if owns_store and store is not None:
            await store.close()


async def rollback_binding_generation(
    db: AsyncSession,
    *,
    vector_store: HybridVectorStore | None,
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
    owns_store = False
    store: HybridVectorStore | None = vector_store
    if store is None and settings is not None and (getattr(settings, "QDRANT_ENABLED", False) or str(getattr(settings, "QDRANT_URL", "")).strip()):
        store = QdrantHybridVectorStore.from_settings(settings)
        owns_store = True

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
        freeze_vector_contract(dict(target_release.index_contract_json or {}), settings=settings)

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

        progress = binding.backfill_watermark_json or {}
        if (
            binding.backfill_generation != target_generation
            or binding.target_release_code != target_release_code
            or progress.get("status") != "ready"
            or progress.get("source_generation") != binding.active_generation
            or binding.previous_generation != target_generation
        ):
            raise CustomException(status_code=409, detail="回填目标不匹配或尚未追平", custom_code=40914)

        ready, reasons, readiness_details = await check_generation_readiness(
            db,
            vector_store=store,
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
                KbBinding.backfill_generation == target_generation,
                KbBinding.target_release_code == target_release_code,
                KbBinding.backfill_watermark_json["status"].as_string() == "ready",
            )
            .values(
                previous_release_code=KbBinding.active_release_code,
                previous_generation=KbBinding.active_generation,
                active_release_code=target_release_code,
                active_generation=int(target_generation),
                backfill_generation=None,
                backfill_watermark_json=None,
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
        if owns_store and store is not None:
            await store.close()


__all__ = [
    "RECOMPUTE_SCOPE_REBUILD_FROM_CHUNKS",
    "RECOMPUTE_SCOPE_REBUILD_FROM_DOM",
    "RECOMPUTE_SCOPE_REBUILD_FROM_INDEX_INPUT",
    "RECOMPUTE_SCOPE_REBUILD_FROM_RAW",
    "RECOMPUTE_SCOPE_REUSE_INDEX",
    "WatermarkCatchUpResult",
    "check_generation_readiness",
    "get_backfill_progress",
    "rollback_binding_generation",
    "run_backfill_batch",
    "start_generation_backfill",
    "switch_binding_generation",
    "validate_and_preview_release",
]
