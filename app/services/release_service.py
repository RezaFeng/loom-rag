# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:30:00
# @Author  : yangyuexiong
# @File    : release_service.py
"""流水线校验、知识库默认发布自动初始化与发布绑定切换服务。"""

import hashlib
import json
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.components.builtin import ensure_builtin_operators_registered
from app.core.config import BaseConfig, get_config
from app.core.custom_exception import CustomException
from app.integrations.qos import QoSGovernor
from app.models.release import KbBinding, KbRelease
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
            dependency_lock_json={
                "operator_pack": "builtin@1.0.0",
            },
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
