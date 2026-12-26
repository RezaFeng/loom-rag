# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:30:00
# @Author  : yangyuexiong
# @File    : release_service.py
"""流水线校验、知识库默认发布自动初始化与发布绑定切换服务。"""

import hashlib
import json
import secrets
import uuid
from collections.abc import Collection
from typing import Any

from sqlalchemy import func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.components.builtin import ensure_builtin_operators_registered
from app.core.config import BaseConfig, get_config
from app.core.custom_exception import CustomException
from app.core.enums import DocumentIngestStatus, DocumentLifecycleStatus
from app.integrations.qos import QoSGovernor
from app.integrations.storage import RustFSClient
from app.models.base import shanghai_now
from app.models.document import KbDocBuild, KbDocTree, KbDocument, KbIngestRun
from app.models.ontology import KbAssertion, KbConcept
from app.models.outbox import KbOutboxEvent
from app.models.release import KbBinding, KbRelease
from app.models.taxonomy import KbTableMeta
from app.pipelines.compiler import CompiledPipeline, compile_pipeline
from app.pipelines.registry import global_operator_registry
from app.pipelines.templates import DEFAULT_RELEASE_CODE, DEFAULT_RELEASE_DEFINITION, resolve_pipeline_reference
from app.profiles.policies import (
    POLICY_AMENDS_CO_RECALL,
    POLICY_CURRENT_VERSION,
    POLICY_SOURCE_REQUIRED,
)
from app.services.binding_service import register_immutable_release, switch_binding_cas

_KNOWN_RELEASE_POLICIES: frozenset[str] = frozenset(
    {
        POLICY_CURRENT_VERSION,
        POLICY_SOURCE_REQUIRED,
        POLICY_AMENDS_CO_RECALL,
    },
)


def _compute_definition_digest(payload: dict[str, Any]) -> str:
    """计算发布定义字典的确定性 SHA-256 摘要。"""
    canonical = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def validate_single_pipeline(definition: dict[str, Any] | str) -> CompiledPipeline:
    """确保内置算子已注册并静态编译校验单条流水线定义或模板引用。

    Args:
        definition: 流水线 YAML 字符串、模板引用（如 ``pdf-multimodal@1``）或 JSON 定义字典。

    Returns:
        编译并校验通过的不可变 CompiledPipeline 对象。
    """
    ensure_builtin_operators_registered()
    return compile_pipeline(resolve_pipeline_reference(definition))


def list_registered_operators(kind: str | None = None) -> list[dict[str, Any]]:
    """确保内置算子已注册并返回版本化算子规格元数据列表。

    Args:
        kind: 可选算子类型过滤条件（如 ``ingest`` 或 ``retrieve``）。

    Returns:
        已注册版本化算子的元数据字典列表。
    """
    ensure_builtin_operators_registered()
    return [spec.to_metadata() for spec in global_operator_registry.list_specs(kind=kind)]


async def get_qos_metrics_snapshot(
    *,
    governor: QoSGovernor | None = None,
    settings: BaseConfig | None = None,
) -> dict[str, Any]:
    """查询当前实例或集群级 QoS 信号量、Min-RTT AIMD 与五舱熔断实时快照。

    Args:
        governor: 可选已初始化的 QoS 治理器实例；未提供时按配置构造。
        settings: 可选应用配置实例；未提供时读取全局配置。

    Returns:
        QoS 水位与熔断隔离舱实时指标字典。
    """
    active_governor = governor if governor is not None else QoSGovernor.from_settings(settings or get_config())
    return await active_governor.snapshot_metrics_async()


async def ensure_default_binding(
    db: AsyncSession,
    tenant_id: str,
    kb_id: str,
) -> tuple[KbBinding, KbRelease]:
    """确保目标知识库存在有效绑定，首次访问时自动种子化默认发布版本。

    Args:
        db: 异步数据库会话。
        tenant_id: 租户标识。
        kb_id: 知识库标识。

    Returns:
        当前生效的 ``(KbBinding, KbRelease)`` 二元组。

    Raises:
        CustomException: 当绑定指向的发布记录缺失时抛出 404 异常。
    """
    binding = (
        await db.execute(
            select(KbBinding).where(
                KbBinding.tenant_id == tenant_id,
                KbBinding.kb_id == kb_id,
            ),
        )
    ).scalar_one_or_none()

    if binding is not None:
        release = (
            await db.execute(
                select(KbRelease).where(
                    KbRelease.tenant_id == tenant_id,
                    KbRelease.kb_id == kb_id,
                    KbRelease.release_code == binding.active_release_code,
                ),
            )
        ).scalar_one_or_none()
        if release is None:
            raise CustomException(
                status_code=404,
                detail=f"知识库当前绑定的发布版本不存在: release_code={binding.active_release_code}",
                custom_code=40411,
            )
        return (binding, release)

    default_release = (
        await db.execute(
            select(KbRelease).where(
                KbRelease.tenant_id == tenant_id,
                KbRelease.kb_id == kb_id,
                KbRelease.release_code == DEFAULT_RELEASE_CODE,
            ),
        )
    ).scalar_one_or_none()

    try:
        if default_release is None:
            default_release = await register_immutable_release(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                release_code=DEFAULT_RELEASE_CODE,
                release_version=1,
                compiled_digest=_compute_definition_digest(DEFAULT_RELEASE_DEFINITION),
                definition_json=DEFAULT_RELEASE_DEFINITION,
                index_contract_json=dict(DEFAULT_RELEASE_DEFINITION.get("index_contract", {})),
                dependency_lock_json={
                    "operator_pack": "builtin@1.0.0",
                },
                creator="system",
                auto_commit=False,
            )

        new_binding = await switch_binding_cas(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            target_release_code=default_release.release_code,
            target_generation=1,
            expected_revision=None,
            auto_commit=False,
        )
        await db.commit()
    except Exception:
        await db.rollback()
        raise
    await db.refresh(new_binding)
    await db.refresh(default_release)
    return (new_binding, default_release)


def _compile_release_pipelines(
    definition: dict[str, Any],
) -> tuple[dict[str, CompiledPipeline], dict[str, CompiledPipeline], dict[str, str]]:
    """编译校验发布定义中的全部 ingest_routes 与 retrieve_profiles 图。"""
    ensure_builtin_operators_registered()
    ingest_routes = definition.get("ingest_routes")
    retrieve_profiles = definition.get("retrieve_profiles")

    if not isinstance(ingest_routes, dict) and not isinstance(retrieve_profiles, dict):
        raise CustomException(
            status_code=400,
            detail="发布定义至少需包含 ingest_routes 或 retrieve_profiles 映射对象",
            custom_code=40021,
        )

    compiled_ingest: dict[str, CompiledPipeline] = {}
    compiled_retrieve: dict[str, CompiledPipeline] = {}
    compiled_digests: dict[str, str] = {}

    if isinstance(ingest_routes, dict):
        for route_name, route_def in ingest_routes.items():
            resolved_route = resolve_pipeline_reference(route_def, expected_kind="ingest")
            compiled = compile_pipeline(resolved_route)
            if compiled.kind != "ingest":
                raise CustomException(
                    status_code=400,
                    detail=f"ingest_routes.{route_name} 必须为 ingest 类型流水线",
                    custom_code=40022,
                )
            compiled_ingest[str(route_name)] = compiled
            compiled_digests[f"ingest:{route_name}"] = compiled.compiled_digest

    if isinstance(retrieve_profiles, dict):
        for profile_name, profile_def in retrieve_profiles.items():
            resolved_profile = resolve_pipeline_reference(profile_def, expected_kind="retrieve")
            compiled = compile_pipeline(resolved_profile)
            if compiled.kind != "retrieve":
                raise CustomException(
                    status_code=400,
                    detail=f"retrieve_profiles.{profile_name} 必须为 retrieve 类型流水线",
                    custom_code=40022,
                )
            compiled_retrieve[str(profile_name)] = compiled
            compiled_digests[f"retrieve:{profile_name}"] = compiled.compiled_digest

    return compiled_ingest, compiled_retrieve, compiled_digests


def _validate_release_pipelines(definition: dict[str, Any]) -> dict[str, str]:
    """编译校验发布定义中的全部 ingest_routes 与 retrieve_profiles 图并返回摘要映射。"""
    _, _, compiled_digests = _compile_release_pipelines(definition)
    return compiled_digests


def _check_release_policies(
    definition: dict[str, Any],
    compiled_retrieve: dict[str, CompiledPipeline],
) -> tuple[list[str], dict[str, Any]]:
    """校验发布定义声明的策略白名单及与检索图算子的一致性。"""
    raw_policies = definition.get("policies")
    if raw_policies is None:
        declared_policies: list[str] = []
    else:
        if not isinstance(raw_policies, list) or not all(isinstance(item, str) and item.strip() for item in raw_policies):
            raise CustomException(
                status_code=400,
                detail="发布定义中的 policies 必须为非空字符串列表",
                custom_code=40021,
            )
        declared_policies = [item.strip() for item in raw_policies]

    unknown_policies = sorted({policy for policy in declared_policies if policy not in _KNOWN_RELEASE_POLICIES})
    if unknown_policies:
        raise CustomException(
            status_code=400,
            detail=f"发布定义包含未注册的策略标识: {', '.join(unknown_policies)}",
            custom_code=40021,
        )

    warnings: list[str] = []
    profile_ops = {name: {node.op for node in pipeline.nodes.values()} for name, pipeline in compiled_retrieve.items()}

    current_version_ok = True
    source_required_ok = True
    amends_co_recall_ok = True

    if POLICY_CURRENT_VERSION in declared_policies:
        missing = sorted(name for name, ops in profile_ops.items() if "gate.pg_visibility@1.0.0" not in ops)
        if missing:
            current_version_ok = False
            warnings.append(f"策略 {POLICY_CURRENT_VERSION} 要求检索图包含 gate.pg_visibility@1.0.0，缺失 Profile: {', '.join(missing)}")

    if POLICY_SOURCE_REQUIRED in declared_policies:
        missing = sorted(name for name, ops in profile_ops.items() if "evidence.pack@1.0.0" not in ops)
        if missing:
            source_required_ok = False
            warnings.append(f"策略 {POLICY_SOURCE_REQUIRED} 要求检索图包含 evidence.pack@1.0.0，缺失 Profile: {', '.join(missing)}")

    if POLICY_AMENDS_CO_RECALL in declared_policies:
        missing = sorted(name for name, ops in profile_ops.items() if "policy.amends_co_recall@1.0.0" not in ops)
        if missing:
            amends_co_recall_ok = False
            warnings.append(f"策略 {POLICY_AMENDS_CO_RECALL} 要求检索图包含 policy.amends_co_recall@1.0.0，缺失 Profile: {', '.join(missing)}")

    policy_checks: dict[str, Any] = {
        "valid": True,
        "declared_policies": declared_policies,
        "enforced_checks": {
            "current_version_gate": current_version_ok,
            "source_required_pack": source_required_ok,
            "amends_co_recall_present": amends_co_recall_ok,
        },
        "warnings": warnings,
    }
    return declared_policies, policy_checks


def _diff_named_digests(
    active_map: dict[str, str],
    candidate_map: dict[str, str],
) -> tuple[list[str], list[str], list[str], list[str]]:
    """对比当前生效与候选编译摘要映射，返回新增、移除、变更与未变键列表。"""
    active_keys = set(active_map.keys())
    candidate_keys = set(candidate_map.keys())
    added = sorted(candidate_keys - active_keys)
    removed = sorted(active_keys - candidate_keys)
    shared = sorted(active_keys & candidate_keys)
    modified = [key for key in shared if active_map[key] != candidate_map[key]]
    unchanged = [key for key in shared if active_map[key] == candidate_map[key]]
    return added, removed, modified, unchanged


async def preview_kb_release(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    definition: dict[str, Any],
    release_code: str | None = None,
) -> dict[str, Any]:
    """隔离预演编译候选发布定义，执行策略校验并与当前生效绑定对比（严格零写库）。

    Args:
        db: 异步数据库会话（仅执行只读 SELECT）。
        tenant_id: 租户标识。
        kb_id: 目标知识库标识。
        definition: 候选发布定义字典（含 ingest_routes、retrieve_profiles 及可选 policies）。
        release_code: 可选候选发布编码（仅展示，不写入数据库）。

    Returns:
        包含编译摘要、每图节点/分层数、策略校验结果及与当前生效绑定差异的字典。
    """
    compiled_ingest, compiled_retrieve, compiled_digests = _compile_release_pipelines(definition)
    declared_policies, policy_checks = _check_release_policies(definition, compiled_retrieve)

    digest_payload = {
        "compiled_digests": compiled_digests,
        "definition": definition,
    }
    candidate_compiled_digest = _compute_definition_digest(digest_payload)

    graphs: list[dict[str, Any]] = []
    for route_name in sorted(compiled_ingest.keys()):
        compiled = compiled_ingest[route_name]
        graphs.append(
            {
                "key": f"ingest:{route_name}",
                "kind": compiled.kind,
                "route_or_profile": route_name,
                "name": compiled.name,
                "version": int(compiled.version),
                "compiled_digest": compiled.compiled_digest,
                "node_count": len(compiled.nodes),
                "layer_count": len(compiled.layers),
                "layers": [list(layer) for layer in compiled.layers],
            },
        )
    for profile_name in sorted(compiled_retrieve.keys()):
        compiled = compiled_retrieve[profile_name]
        graphs.append(
            {
                "key": f"retrieve:{profile_name}",
                "kind": compiled.kind,
                "route_or_profile": profile_name,
                "name": compiled.name,
                "version": int(compiled.version),
                "compiled_digest": compiled.compiled_digest,
                "node_count": len(compiled.nodes),
                "layer_count": len(compiled.layers),
                "layers": [list(layer) for layer in compiled.layers],
            },
        )

    existing_binding = (
        await db.execute(
            select(KbBinding).where(
                KbBinding.tenant_id == tenant_id,
                KbBinding.kb_id == kb_id,
            ),
        )
    ).scalar_one_or_none()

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

    candidate_ingest_digests = {name: compiled.compiled_digest for name, compiled in compiled_ingest.items()}
    candidate_retrieve_digests = {name: compiled.compiled_digest for name, compiled in compiled_retrieve.items()}

    if active_release is not None:
        active_def = dict(active_release.definition_json or {})
        try:
            active_ingest, active_retrieve, _ = _compile_release_pipelines(active_def)
            active_ingest_digests = {name: compiled.compiled_digest for name, compiled in active_ingest.items()}
            active_retrieve_digests = {name: compiled.compiled_digest for name, compiled in active_retrieve.items()}
        except CustomException:
            active_ingest_digests = {}
            active_retrieve_digests = {}

        added_routes, removed_routes, modified_routes, unchanged_routes = _diff_named_digests(
            active_ingest_digests,
            candidate_ingest_digests,
        )
        added_profiles, removed_profiles, modified_profiles, unchanged_profiles = _diff_named_digests(
            active_retrieve_digests,
            candidate_retrieve_digests,
        )

        raw_active_policies = active_def.get("policies")
        active_policies = [str(p).strip() for p in raw_active_policies if isinstance(p, str) and p.strip()] if isinstance(raw_active_policies, list) else []
        added_policies = sorted(set(declared_policies) - set(active_policies))
        removed_policies = sorted(set(active_policies) - set(declared_policies))

        active_contract = dict(active_release.index_contract_json or active_def.get("index_contract") or {})
        candidate_contract = dict(definition.get("index_contract") or {})
        index_contract_changed = active_contract != candidate_contract

        changed = bool(
            added_routes
            or removed_routes
            or modified_routes
            or added_profiles
            or removed_profiles
            or modified_profiles
            or added_policies
            or removed_policies
            or index_contract_changed
            or active_release.compiled_digest != candidate_compiled_digest,
        )
        diff: dict[str, Any] = {
            "has_active_binding": True,
            "changed": changed,
            "active_release_code": active_release.release_code,
            "active_compiled_digest": active_release.compiled_digest,
            "added_routes": added_routes,
            "removed_routes": removed_routes,
            "modified_routes": modified_routes,
            "unchanged_routes": unchanged_routes,
            "added_profiles": added_profiles,
            "removed_profiles": removed_profiles,
            "modified_profiles": modified_profiles,
            "unchanged_profiles": unchanged_profiles,
            "added_policies": added_policies,
            "removed_policies": removed_policies,
            "index_contract_changed": index_contract_changed,
        }
    else:
        diff = {
            "has_active_binding": False,
            "changed": True,
            "active_release_code": None,
            "active_compiled_digest": None,
            "added_routes": sorted(candidate_ingest_digests.keys()),
            "removed_routes": [],
            "modified_routes": [],
            "unchanged_routes": [],
            "added_profiles": sorted(candidate_retrieve_digests.keys()),
            "removed_profiles": [],
            "modified_profiles": [],
            "unchanged_profiles": [],
            "added_policies": sorted(set(declared_policies)),
            "removed_policies": [],
            "index_contract_changed": bool(definition.get("index_contract")),
        }

    return {
        "dry_run": True,
        "valid": True,
        "tenant_id": tenant_id,
        "kb_id": kb_id,
        "release_code": release_code,
        "compiled_digest": candidate_compiled_digest,
        "compiled_digests": compiled_digests,
        "ingest_route_count": len(compiled_ingest),
        "retrieve_profile_count": len(compiled_retrieve),
        "graphs": graphs,
        "policies": declared_policies,
        "policy_checks": policy_checks,
        "diff": diff,
    }


async def publish_kb_release(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    release_code: str,
    definition: dict[str, Any],
    expected_revision: int | None = None,
    creator: str | None = None,
    summary: str | None = None,
) -> dict[str, Any]:
    """校验全部入库与检索流水线后，登记不可变发布版本并执行 CAS 绑定切换。

    Args:
        db: 异步数据库会话。
        tenant_id: 租户标识。
        kb_id: 知识库标识。
        release_code: 知识库内唯一的发布编码。
        definition: 包含 ingest_routes、retrieve_profiles 及可选 policies 的发布定义。
        expected_revision: 可选 CAS 期望版本号；不传时若已有绑定则自动读取当前版本号。
        creator: 发布创建人标识。
        summary: 可选发布变更摘要说明。

    Returns:
        包含发布版本与切换后绑定状态的结果字典。
    """
    _, compiled_retrieve, compiled_digests = _compile_release_pipelines(definition)
    _check_release_policies(definition, compiled_retrieve)
    digest_payload = {
        "compiled_digests": compiled_digests,
        "definition": definition,
    }
    compiled_digest = _compute_definition_digest(digest_payload)

    max_version = (
        await db.execute(
            select(func.max(KbRelease.release_version)).where(
                KbRelease.tenant_id == tenant_id,
                KbRelease.kb_id == kb_id,
            ),
        )
    ).scalar_one_or_none()
    next_version = int(max_version or 0) + 1

    existing_binding = (
        await db.execute(
            select(KbBinding).where(
                KbBinding.tenant_id == tenant_id,
                KbBinding.kb_id == kb_id,
            ),
        )
    ).scalar_one_or_none()
    resolved_expected_revision = expected_revision
    if resolved_expected_revision is None and existing_binding is not None:
        resolved_expected_revision = int(existing_binding.revision)

    preserved_console_meta: dict[str, Any] = {}
    if existing_binding is not None:
        prev_release = (
            await db.execute(
                select(KbRelease).where(
                    KbRelease.tenant_id == tenant_id,
                    KbRelease.kb_id == kb_id,
                    KbRelease.release_code == existing_binding.active_release_code,
                ),
            )
        ).scalar_one_or_none()
        if prev_release is not None and isinstance(prev_release.dependency_lock_json, dict):
            prev_meta = prev_release.dependency_lock_json.get("console_meta")
            if isinstance(prev_meta, dict):
                preserved_console_meta = dict(prev_meta)

    dep_lock: dict[str, Any] = {
        "operator_pack": "builtin@1.0.0",
    }
    if preserved_console_meta:
        dep_lock["console_meta"] = preserved_console_meta
    if summary and summary.strip():
        dep_lock["summary"] = summary.strip()

    try:
        release = await register_immutable_release(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            release_code=release_code,
            release_version=next_version,
            compiled_digest=compiled_digest,
            definition_json=definition,
            index_contract_json=dict(definition.get("index_contract", {})),
            dependency_lock_json=dep_lock,
            creator=creator,
            auto_commit=False,
        )
        binding = await switch_binding_cas(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            target_release_code=release.release_code,
            target_generation=None,
            expected_revision=resolved_expected_revision,
            auto_commit=False,
        )
        await db.commit()
    except Exception:
        await db.rollback()
        raise

    await db.refresh(release)
    await db.refresh(binding)
    return {
        "tenant_id": tenant_id,
        "kb_id": kb_id,
        "release_code": release.release_code,
        "release_version": int(release.release_version),
        "compiled_digest": release.compiled_digest,
        "active_release_code": binding.active_release_code,
        "active_generation": int(binding.active_generation),
        "revision": int(binding.revision),
        "previous_release_code": binding.previous_release_code,
    }


def _resolve_storage(storage_client: RustFSClient | None, settings: BaseConfig | None) -> RustFSClient:
    """获取或按配置初始化对象存储客户端。"""
    if storage_client is not None:
        return storage_client
    return RustFSClient.from_settings(settings or get_config())


async def _read_json_object(storage: RustFSClient, key: str, default: Any) -> Any:
    """从对象存储读取控制台元数据 JSON，不存在时返回默认值。"""
    try:
        raw = await storage.get_object(storage.bucket_docpack, key)
    except (FileNotFoundError, KeyError, OSError, CustomException):
        return default
    try:
        return json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return default


async def _write_json_object(storage: RustFSClient, key: str, payload: Any) -> None:
    """将控制台元数据 JSON 持久化到对象存储。"""
    raw = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    await storage.put_object(storage.bucket_docpack, key, raw, content_type="application/json")


async def list_knowledge_bases(
    db: AsyncSession,
    *,
    tenant_id: str,
    authorized_kb_ids: Collection[str],
) -> list[dict[str, Any]]:
    """发现并汇总租户下所有真实知识库工作空间的文档、切块、表格与发布绑定统计。"""
    binding_kbs = set(
        (await db.execute(select(KbBinding.kb_id).where(KbBinding.tenant_id == tenant_id))).scalars().all(),
    )
    release_kbs = set(
        (await db.execute(select(KbRelease.kb_id).where(KbRelease.tenant_id == tenant_id))).scalars().all(),
    )
    doc_kbs = set(
        (
            await db.execute(
                select(KbDocument.kb_id).where(
                    KbDocument.tenant_id == tenant_id,
                    KbDocument.lifecycle_status != DocumentLifecycleStatus.DELETED.value,
                ),
            )
        )
        .scalars()
        .all(),
    )
    concept_kbs = set(
        (
            await db.execute(
                select(KbConcept.kb_id).where(
                    KbConcept.tenant_id == tenant_id,
                    or_(KbConcept.is_deleted.is_(None), KbConcept.is_deleted == 0),
                ),
            )
        )
        .scalars()
        .all(),
    )

    all_kb_ids = binding_kbs | release_kbs | doc_kbs | concept_kbs
    if not all_kb_ids:
        await ensure_default_binding(db, tenant_id, "default-kb")
        all_kb_ids = {"default-kb"}

    if "*" not in authorized_kb_ids:
        allowed = set(authorized_kb_ids)
        all_kb_ids = {kid for kid in all_kb_ids if kid in allowed}

    results: list[dict[str, Any]] = []
    for kb_id in sorted(all_kb_ids):
        binding, release = await ensure_default_binding(db, tenant_id, kb_id)
        docs = list(
            (
                await db.execute(
                    select(KbDocument).where(
                        KbDocument.tenant_id == tenant_id,
                        KbDocument.kb_id == kb_id,
                        KbDocument.lifecycle_status != DocumentLifecycleStatus.DELETED.value,
                    ),
                )
            )
            .scalars()
            .all(),
        )
        doc_count = len(docs)
        parsing_count = sum(1 for doc in docs if doc.ingest_status in (DocumentIngestStatus.PROCESSING.value, DocumentIngestStatus.QUEUED.value))
        active_build_uids = [doc.active_build_uid for doc in docs if doc.active_build_uid]
        chunk_count = 0
        total_tokens = 0
        table_count = 0
        if active_build_uids:
            chunk_sum = (
                await db.execute(
                    select(func.coalesce(func.sum(KbDocBuild.chunk_count), 0)).where(
                        KbDocBuild.tenant_id == tenant_id,
                        KbDocBuild.kb_id == kb_id,
                        KbDocBuild.build_uid.in_(active_build_uids),
                    ),
                )
            ).scalar_one()
            chunk_count = int(chunk_sum or 0)
            token_sum = (
                await db.execute(
                    select(func.coalesce(func.sum(KbDocTree.total_tokens), 0)).where(
                        KbDocTree.tenant_id == tenant_id,
                        KbDocTree.kb_id == kb_id,
                        KbDocTree.build_uid.in_(active_build_uids),
                    ),
                )
            ).scalar_one()
            total_tokens = int(token_sum or 0)
            table_cnt = (
                await db.execute(
                    select(func.count(KbTableMeta.id)).where(
                        KbTableMeta.tenant_id == tenant_id,
                        KbTableMeta.kb_id == kb_id,
                        KbTableMeta.build_uid.in_(active_build_uids),
                    ),
                )
            ).scalar_one()
            table_count = int(table_cnt or 0)

        concept_count = int(
            (
                await db.execute(
                    select(func.count(KbConcept.id)).where(
                        KbConcept.tenant_id == tenant_id,
                        KbConcept.kb_id == kb_id,
                        or_(KbConcept.is_deleted.is_(None), KbConcept.is_deleted == 0),
                    ),
                )
            ).scalar_one()
            or 0,
        )
        assertion_count = int(
            (
                await db.execute(
                    select(func.count(KbAssertion.id)).where(
                        KbAssertion.tenant_id == tenant_id,
                        KbAssertion.kb_id == kb_id,
                        or_(KbAssertion.is_deleted.is_(None), KbAssertion.is_deleted == 0),
                    ),
                )
            ).scalar_one()
            or 0,
        )

        dep_lock = dict(release.dependency_lock_json or {})
        console_meta = dict(dep_lock.get("console_meta") or {})
        index_contract = dict(release.index_contract_json or {})
        embedding_raw = index_contract.get("embedding")
        embedding_cfg: dict[str, Any] = embedding_raw if isinstance(embedding_raw, dict) else {}
        default_emb = str(embedding_cfg.get("model") or "sparse_local_v1")
        configured_emb = str(getattr(get_config(), "MODEL_EMBEDDING_NAME", "") or "").strip()
        if default_emb == "sparse_local_v1" and configured_emb:
            default_emb = configured_emb

        latest_ts = binding.update_time or binding.create_time or shanghai_now()
        for doc in docs:
            candidate_ts = doc.update_time or doc.create_time
            if candidate_ts is not None and (latest_ts is None or candidate_ts > latest_ts):
                latest_ts = candidate_ts

        ontology_enabled = bool(console_meta.get("ontology_enabled", True)) or concept_count > 0 or assertion_count > 0
        results.append(
            {
                "kb_id": kb_id,
                "name": str(console_meta.get("name") or kb_id),
                "template_name": str(console_meta.get("template_name") or "制度标准解析模板"),
                "embedding_model": str(console_meta.get("embedding_model") or default_emb),
                "doc_count": doc_count,
                "parsing_count": parsing_count,
                "chunk_count": chunk_count,
                "table_count": table_count,
                "total_tokens": total_tokens,
                "config_version": f"配置 v{int(release.release_version)}",
                "active_release_code": binding.active_release_code,
                "active_generation": int(binding.active_generation),
                "revision": int(binding.revision),
                "ontology_enabled": ontology_enabled,
                "status": "parsing" if parsing_count > 0 else "normal",
                "updated_at": latest_ts.isoformat() if latest_ts is not None else shanghai_now().isoformat(),
            },
        )

    results.sort(key=lambda item: (item["doc_count"] > 0, item["updated_at"]), reverse=True)
    return results


async def create_knowledge_base(
    db: AsyncSession,
    *,
    tenant_id: str,
    name: str,
    kb_id: str | None = None,
    template_name: str = "制度标准解析模板",
    embedding_model: str = "sparse_local_v1",
    ontology_enabled: bool = True,
) -> dict[str, Any]:
    """创建并持久化新的知识库初始发布版本与生效绑定。"""
    resolved_kb_id = (kb_id or f"kb-{uuid.uuid4().hex[:8]}").strip()
    existing = (
        await db.execute(
            select(KbBinding).where(
                KbBinding.tenant_id == tenant_id,
                KbBinding.kb_id == resolved_kb_id,
            ),
        )
    ).scalar_one_or_none()
    if existing is not None:
        raise CustomException(
            status_code=409,
            detail=f"知识库标识已存在: kb_id={resolved_kb_id}",
            custom_code=40912,
        )

    release_code = "console-init@1"
    definition = dict(DEFAULT_RELEASE_DEFINITION)
    console_meta = {
        "name": name.strip(),
        "template_name": template_name.strip() or "制度标准解析模板",
        "embedding_model": embedding_model.strip() or "sparse_local_v1",
        "ontology_enabled": bool(ontology_enabled),
    }
    try:
        release = await register_immutable_release(
            db,
            tenant_id=tenant_id,
            kb_id=resolved_kb_id,
            release_code=release_code,
            release_version=1,
            compiled_digest=_compute_definition_digest(definition),
            definition_json=definition,
            index_contract_json=dict(definition.get("index_contract", {})),
            dependency_lock_json={
                "operator_pack": "builtin@1.0.0",
                "console_meta": console_meta,
                "summary": f"初始化知识库「{console_meta['name']}」默认流水线",
            },
            creator="console",
            auto_commit=False,
        )
        binding = await switch_binding_cas(
            db,
            tenant_id=tenant_id,
            kb_id=resolved_kb_id,
            target_release_code=release.release_code,
            target_generation=1,
            expected_revision=None,
            auto_commit=False,
        )
        await db.commit()
    except Exception:
        await db.rollback()
        raise

    await db.refresh(binding)
    now_iso = (binding.update_time or binding.create_time or shanghai_now()).isoformat()
    return {
        "kb_id": resolved_kb_id,
        "name": console_meta["name"],
        "template_name": console_meta["template_name"],
        "embedding_model": console_meta["embedding_model"],
        "doc_count": 0,
        "parsing_count": 0,
        "chunk_count": 0,
        "table_count": 0,
        "total_tokens": 0,
        "config_version": "配置 v1",
        "active_release_code": binding.active_release_code,
        "active_generation": int(binding.active_generation),
        "revision": int(binding.revision),
        "ontology_enabled": bool(ontology_enabled),
        "status": "normal",
        "updated_at": now_iso,
    }


async def list_kb_releases(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
) -> dict[str, Any]:
    """查询知识库当前生效绑定及全部历史不可变发布版本列表。"""
    binding, _ = await ensure_default_binding(db, tenant_id, kb_id)
    rows = list(
        (
            await db.execute(
                select(KbRelease)
                .where(
                    KbRelease.tenant_id == tenant_id,
                    KbRelease.kb_id == kb_id,
                )
                .order_by(KbRelease.release_version.desc(), KbRelease.id.desc()),
            )
        )
        .scalars()
        .all(),
    )
    items: list[dict[str, Any]] = []
    for row in rows:
        dep_lock = dict(row.dependency_lock_json or {})
        summary = str(dep_lock.get("summary") or "默认多模态解析与混合检索配置")
        published_ts = row.create_time or row.update_time or shanghai_now()
        status = "active" if row.release_code == binding.active_release_code else "rollbackable"
        items.append(
            {
                "release_code": row.release_code,
                "release_version": int(row.release_version),
                "index_version": f"第 {int(binding.active_generation)} 版",
                "compiled_digest": row.compiled_digest,
                "summary": summary,
                "status": status,
                "published_at": published_ts.strftime("%Y-%m-%d %H:%M"),
            },
        )
    return {
        "tenant_id": tenant_id,
        "kb_id": kb_id,
        "active_release_code": binding.active_release_code,
        "active_generation": int(binding.active_generation),
        "revision": int(binding.revision),
        "previous_release_code": binding.previous_release_code,
        "items": items,
    }


async def activate_kb_release(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    release_code: str,
) -> dict[str, Any]:
    """将知识库绑定原子回滚或切换至指定的已有不可变发布版本。"""
    target_release = (
        await db.execute(
            select(KbRelease).where(
                KbRelease.tenant_id == tenant_id,
                KbRelease.kb_id == kb_id,
                KbRelease.release_code == release_code,
            ),
        )
    ).scalar_one_or_none()
    if target_release is None:
        raise CustomException(
            status_code=404,
            detail=f"目标发布版本不存在: release_code={release_code}",
            custom_code=40411,
        )

    existing_binding, _ = await ensure_default_binding(db, tenant_id, kb_id)
    binding = await switch_binding_cas(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        target_release_code=target_release.release_code,
        target_generation=None,
        expected_revision=int(existing_binding.revision),
        auto_commit=True,
    )
    return {
        "tenant_id": tenant_id,
        "kb_id": kb_id,
        "release_code": target_release.release_code,
        "release_version": int(target_release.release_version),
        "compiled_digest": target_release.compiled_digest,
        "active_release_code": binding.active_release_code,
        "active_generation": int(binding.active_generation),
        "revision": int(binding.revision),
        "previous_release_code": binding.previous_release_code,
    }


async def get_kb_directories(
    *,
    tenant_id: str,
    kb_id: str,
    storage_client: RustFSClient | None = None,
    settings: BaseConfig | None = None,
) -> list[dict[str, Any]]:
    """读取知识库持久化的控制台目录树。"""
    storage = _resolve_storage(storage_client, settings)
    key = f"console/{tenant_id}/{kb_id}/directories.json"
    data = await _read_json_object(storage, key, [])
    return data if isinstance(data, list) else []


async def save_kb_directories(
    *,
    tenant_id: str,
    kb_id: str,
    directories: list[dict[str, Any]],
    storage_client: RustFSClient | None = None,
    settings: BaseConfig | None = None,
) -> list[dict[str, Any]]:
    """持久化知识库控制台目录树。"""
    storage = _resolve_storage(storage_client, settings)
    key = f"console/{tenant_id}/{kb_id}/directories.json"
    await _write_json_object(storage, key, directories)
    return directories


async def list_api_credentials(
    *,
    tenant_id: str,
    storage_client: RustFSClient | None = None,
    settings: BaseConfig | None = None,
) -> list[dict[str, Any]]:
    """读取租户持久化的开放接入凭证元数据列表。"""
    storage = _resolve_storage(storage_client, settings)
    key = f"console/{tenant_id}/credentials.json"
    data = await _read_json_object(storage, key, [])
    return data if isinstance(data, list) else []


async def create_api_credential(
    *,
    tenant_id: str,
    name: str,
    scope: str = "retrieve_only",
    storage_client: RustFSClient | None = None,
    settings: BaseConfig | None = None,
) -> dict[str, Any]:
    """生成并持久化新的开放接入凭证元数据。"""
    storage = _resolve_storage(storage_client, settings)
    key = f"console/{tenant_id}/credentials.json"
    existing = await list_api_credentials(tenant_id=tenant_id, storage_client=storage, settings=settings)
    raw_secret = f"lk-rag-{secrets.token_hex(12)}"
    prefix = f"{raw_secret[:11]}...{raw_secret[-4:]}"
    scope_labels = {
        "retrieve_only": "仅限检索",
        "read_write": "读写管理",
        "admin": "全量管理",
    }
    row = {
        "id": f"cred-{uuid.uuid4().hex[:10]}",
        "name": name.strip(),
        "prefix": prefix,
        "scope": scope,
        "scope_label": scope_labels.get(scope, scope),
        "created_at": shanghai_now().strftime("%Y-%m-%d"),
        "revoked": False,
    }
    await _write_json_object(storage, key, [row, *existing])
    return {**row, "secret_once": raw_secret}


async def revoke_api_credential(
    *,
    tenant_id: str,
    cred_id: str,
    storage_client: RustFSClient | None = None,
    settings: BaseConfig | None = None,
) -> dict[str, Any]:
    """吊销指定的开放接入凭证并持久化状态。"""
    storage = _resolve_storage(storage_client, settings)
    key = f"console/{tenant_id}/credentials.json"
    existing = await list_api_credentials(tenant_id=tenant_id, storage_client=storage, settings=settings)
    target: dict[str, Any] | None = None
    updated: list[dict[str, Any]] = []
    for item in existing:
        if str(item.get("id")) == cred_id:
            target = {**item, "revoked": True}
            updated.append(target)
        else:
            updated.append(item)
    if target is None:
        raise CustomException(status_code=404, detail=f"接入凭证不存在: {cred_id}", custom_code=40415)
    await _write_json_object(storage, key, updated)
    return target


async def update_qos_policy(
    *,
    governor: QoSGovernor | None,
    settings: BaseConfig | None = None,
    day_bulk_quota: int | None = None,
    night_bulk_quota: int | None = None,
    pause_bulk: bool | None = None,
) -> dict[str, Any]:
    """更新运行中 QoS 治理器的分时段批量配额与暂停策略并返回最新指标快照。"""
    active_governor = governor if governor is not None else QoSGovernor.from_settings(settings or get_config())
    active_governor.update_runtime_policy(
        day_bulk_quota=day_bulk_quota,
        night_bulk_quota=night_bulk_quota,
        pause_bulk=pause_bulk,
    )
    return await active_governor.snapshot_metrics_async()


async def get_monitor_overview(
    db: AsyncSession,
    *,
    tenant_id: str,
    authorized_kb_ids: Collection[str],
    settings: BaseConfig | None = None,
    governor: QoSGovernor | None = None,
    vision_registry: Any | None = None,
    model_gateway: Any | None = None,
) -> dict[str, Any]:
    """汇总实时引擎状态、最近入库执行、增量发件箱事件及异常隔离文档。"""
    cfg = settings or get_config()
    qos_snapshot = await get_qos_metrics_snapshot(governor=governor, settings=cfg)
    vision_available = bool(vision_registry is not None and getattr(vision_registry, "is_available", lambda: False)())
    gateway_configured = bool(getattr(cfg, "MODEL_GATEWAY_BASE_URL", None))
    if model_gateway is not None and getattr(model_gateway, "base_url", None):
        gateway_configured = True

    engines = [
        {
            "key": "doc_parser",
            "name": "文档与版面解析引擎",
            "status": "online",
            "badge": "在线",
            "detail": "Docling / pypdfium2 / pikepdf",
            "metric": "本地就绪",
        },
        {
            "key": "tabular_engine",
            "name": "结构化表格计算引擎",
            "status": "online",
            "badge": "在线",
            "detail": "Polars / PyArrow / DuckDB / SQLGlot",
            "metric": "沙箱就绪",
        },
        {
            "key": "vision_engine",
            "name": "视觉多模态解析服务",
            "status": "online" if vision_available else "standby",
            "badge": "在线" if vision_available else "未配置外部视觉",
            "detail": "扫描件与签章识别",
            "metric": "多提供方" if vision_available else "纯文本直通",
        },
        {
            "key": "model_gateway",
            "name": "向量与重排模型网关",
            "status": "online" if gateway_configured else "standby",
            "badge": "在线" if gateway_configured else "本地稀疏回退",
            "detail": "Embedding / Cross-Encoder Rerank",
            "metric": "已连接网关" if gateway_configured else "本地 BM25+稀疏",
        },
    ]
    online_count = sum(1 for item in engines if item["status"] == "online")

    runs_stmt = select(KbIngestRun).where(KbIngestRun.tenant_id == tenant_id)
    events_stmt = select(KbOutboxEvent).where(KbOutboxEvent.tenant_id == tenant_id)
    abnormal_stmt = select(KbDocument).where(
        KbDocument.tenant_id == tenant_id,
        KbDocument.lifecycle_status != DocumentLifecycleStatus.DELETED.value,
        or_(
            KbDocument.ingest_status.in_(
                [DocumentIngestStatus.FAILED.value, DocumentIngestStatus.POISONED.value],
            ),
            KbDocument.crash_count > 0,
        ),
    )
    if "*" not in authorized_kb_ids:
        allowed_list = list(authorized_kb_ids)
        runs_stmt = runs_stmt.where(KbIngestRun.kb_id.in_(allowed_list))
        events_stmt = events_stmt.where(KbOutboxEvent.kb_id.in_(allowed_list))
        abnormal_stmt = abnormal_stmt.where(KbDocument.kb_id.in_(allowed_list))

    recent_runs = list((await db.execute(runs_stmt.order_by(KbIngestRun.id.desc()).limit(20))).scalars().all())
    recent_events = list((await db.execute(events_stmt.order_by(KbOutboxEvent.id.desc()).limit(20))).scalars().all())
    abnormal_docs = list((await db.execute(abnormal_stmt.order_by(KbDocument.id.desc()).limit(20))).scalars().all())

    doc_uids = {run.doc_uid for run in recent_runs} | {ev.doc_uid for ev in recent_events}
    doc_titles: dict[str, str] = {}
    if doc_uids:
        doc_rows = (
            await db.execute(
                select(KbDocument.doc_uid, KbDocument.title).where(
                    KbDocument.tenant_id == tenant_id,
                    KbDocument.doc_uid.in_(list(doc_uids)),
                ),
            )
        ).all()
        doc_titles = {str(uid): str(title) for uid, title in doc_rows}

    activity: list[dict[str, Any]] = []
    for run in recent_runs:
        ts = run.update_time or run.create_time or shanghai_now()
        activity.append(
            {
                "id": f"run-{run.run_uid}",
                "seq": int(run.id),
                "time": ts.strftime("%m-%d %H:%M:%S"),
                "kb_id": run.kb_id,
                "queue_label": "文档解析",
                "title": f"{doc_titles.get(run.doc_uid, run.doc_uid)}（v{int(run.doc_version)} · {run.current_stage}）",
                "status": run.run_status,
                "error_detail": run.error_detail,
            },
        )
    for ev in recent_events:
        ts = ev.update_time or ev.create_time or shanghai_now()
        done = int(ev.done_mask) >= int(ev.target_mask)
        activity.append(
            {
                "id": f"ev-{ev.id}",
                "seq": int(ev.id),
                "time": ts.strftime("%m-%d %H:%M:%S"),
                "kb_id": ev.kb_id,
                "queue_label": ev.event_type,
                "title": f"{doc_titles.get(ev.doc_uid, ev.doc_uid)}（事件 #{int(ev.id)}）",
                "status": "DONE" if done else "PENDING",
                "error_detail": None,
            },
        )
    activity.sort(key=lambda item: item["time"], reverse=True)

    return {
        "engines": engines,
        "online_engine_count": online_count,
        "total_engine_count": len(engines),
        "qos": qos_snapshot,
        "activity": activity[:25],
        "abnormal_documents": [
            {
                "doc_uid": doc.doc_uid,
                "kb_id": doc.kb_id,
                "title": doc.title,
                "ingest_status": doc.ingest_status,
                "crash_count": int(doc.crash_count),
                "updated_at": (doc.update_time or doc.create_time or shanghai_now()).isoformat(),
            }
            for doc in abnormal_docs
        ],
    }
