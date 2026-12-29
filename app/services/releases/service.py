# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 18:25:00
# @Author  : yangyuexiong
# @File    : service.py
"""不可变发布方案编译、预演、登记与 CAS 绑定切换服务（releases 域独占写 kb_releases 与 kb_bindings）。"""

import hashlib
import json
from typing import Any, cast

from sqlalchemy import func, select, update
from sqlalchemy.engine import CursorResult
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.components.builtin import ensure_builtin_operators_registered
from app.core.config import BaseConfig, get_config
from app.core.custom_exception import CustomException
from app.core.enums import DocumentLifecycleStatus, ReleaseStatus
from app.integrations.vector_store import freeze_vector_contract
from app.models.base import shanghai_now
from app.models.document import KbActivePointer, KbDocument
from app.models.release import KbBinding, KbRelease
from app.pipelines.compiler import CompiledPipeline, compile_pipeline
from app.pipelines.registry import global_operator_registry
from app.pipelines.templates import DEFAULT_RELEASE_CODE, DEFAULT_RELEASE_DEFINITION, resolve_pipeline_reference
from app.profiles.policies import (
    POLICY_AMENDS_CO_RECALL,
    POLICY_CURRENT_VERSION,
    POLICY_SOURCE_REQUIRED,
)
from app.services.releases.evolution import classify_recompute_impact, compute_dependency_digests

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
    """确保内置算子已注册并静态编译校验单条流水线定义或模板引用。"""
    ensure_builtin_operators_registered()
    return compile_pipeline(resolve_pipeline_reference(definition))


def list_registered_operators(kind: str | None = None) -> list[dict[str, Any]]:
    """确保内置算子已注册并返回版本化算子规格元数据列表。"""
    ensure_builtin_operators_registered()
    return [spec.to_metadata() for spec in global_operator_registry.list_specs(kind=kind)]


async def register_immutable_release(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    release_code: str,
    release_version: int,
    compiled_digest: str,
    definition_json: dict[str, Any],
    index_contract_json: dict[str, Any],
    settings: BaseConfig | None = None,
    dependency_lock_json: dict[str, Any] | None = None,
    creator: str | None = None,
    auto_commit: bool = True,
) -> KbRelease:
    """登记不可变知识库发布快照，严禁覆写既有 release_code。"""
    existing = (
        await db.execute(
            select(KbRelease).where(
                KbRelease.tenant_id == tenant_id,
                KbRelease.kb_id == kb_id,
                KbRelease.release_code == release_code,
            ),
        )
    ).scalar_one_or_none()
    if existing is not None:
        raise CustomException(
            status_code=409,
            detail=f"发布版本已存在且不可覆写: tenant_id={tenant_id}, kb_id={kb_id}, release_code={release_code}",
            custom_code=40910,
        )

    index_contract_json = freeze_vector_contract(index_contract_json, settings)
    definition_json = {**definition_json, "index_contract": index_contract_json}
    release = KbRelease(
        tenant_id=tenant_id,
        kb_id=kb_id,
        release_code=release_code,
        release_version=release_version,
        release_status=ReleaseStatus.PUBLISHED.value,
        compiled_digest=compiled_digest,
        dependency_lock_json=dependency_lock_json or {},
        definition_json=definition_json,
        index_contract_json=index_contract_json,
        creator=creator,
    )
    db.add(release)
    try:
        await db.flush()
        if auto_commit:
            await db.commit()
    except IntegrityError as exc:
        if auto_commit:
            await db.rollback()
        raise CustomException(
            status_code=409,
            detail=f"发布版本已存在且不可覆写: tenant_id={tenant_id}, kb_id={kb_id}, release_code={release_code}",
            custom_code=40910,
        ) from exc
    await db.refresh(release)
    return release


async def switch_binding_cas(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    target_release_code: str,
    target_generation: int | None = None,
    expected_revision: int | None = None,
    auto_commit: bool = True,
) -> KbBinding:
    """基于乐观锁版本号 CAS 原子切换知识库当前生效发布版本与索引代际。"""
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
            detail=f"目标发布版本不存在: tenant_id={tenant_id}, kb_id={kb_id}, release_code={target_release_code}",
            custom_code=40411,
        )
    if target_release.release_status != ReleaseStatus.PUBLISHED.value:
        raise CustomException(
            status_code=409,
            detail=f"目标发布版本未处于可切换状态: release_code={target_release_code}, status={target_release.release_status}",
            custom_code=40912,
        )

    existing_binding = (
        await db.execute(
            select(KbBinding).where(
                KbBinding.tenant_id == tenant_id,
                KbBinding.kb_id == kb_id,
            ),
        )
    ).scalar_one_or_none()

    if existing_binding is None:
        if expected_revision not in (None, 0):
            raise CustomException(
                status_code=409,
                detail=f"知识库尚无绑定记录，期望版本号不匹配: expected_revision={expected_revision}",
                custom_code=40911,
            )
        binding = KbBinding(
            tenant_id=tenant_id,
            kb_id=kb_id,
            active_release_code=target_release_code,
            active_generation=target_generation or 1,
            revision=1,
            previous_release_code=None,
        )
        db.add(binding)
        await db.flush()
        if auto_commit:
            await db.commit()
        await db.refresh(binding)
        return binding

    if expected_revision is None:
        raise CustomException(
            status_code=409,
            detail=f"已有绑定切换必须显式提供 expected_revision: tenant_id={tenant_id}, kb_id={kb_id}",
            custom_code=40911,
        )

    stmt = (
        update(KbBinding)
        .where(
            KbBinding.tenant_id == tenant_id,
            KbBinding.kb_id == kb_id,
            KbBinding.revision == expected_revision,
            KbBinding.backfill_generation.is_(None),
        )
        .values(
            previous_release_code=KbBinding.active_release_code,
            active_release_code=target_release_code,
            active_generation=target_generation if target_generation is not None else KbBinding.active_generation,
            revision=KbBinding.revision + 1,
        )
        .execution_options(synchronize_session="fetch")
    )
    result = cast(CursorResult[Any], await db.execute(stmt))
    if (result.rowcount or 0) == 0:
        raise CustomException(
            status_code=409,
            detail=f"知识库绑定 CAS 切换冲突: tenant_id={tenant_id}, kb_id={kb_id}, expected_revision={expected_revision}",
            custom_code=40911,
        )

    if auto_commit:
        await db.commit()
    else:
        await db.flush()
    updated_binding = (
        await db.execute(
            select(KbBinding).where(
                KbBinding.tenant_id == tenant_id,
                KbBinding.kb_id == kb_id,
            ),
        )
    ).scalar_one()
    await db.refresh(updated_binding)
    return updated_binding


async def ensure_default_binding(
    db: AsyncSession,
    tenant_id: str,
    kb_id: str,
) -> tuple[KbBinding, KbRelease]:
    """确保目标知识库存在有效绑定，首次访问时自动种子化默认发布版本。"""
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
    except IntegrityError:
        await db.rollback()
        raced_binding = (
            await db.execute(
                select(KbBinding).where(
                    KbBinding.tenant_id == tenant_id,
                    KbBinding.kb_id == kb_id,
                ),
            )
        ).scalar_one_or_none()
        if raced_binding is not None:
            raced_release = (
                await db.execute(
                    select(KbRelease).where(
                        KbRelease.tenant_id == tenant_id,
                        KbRelease.kb_id == kb_id,
                        KbRelease.release_code == raced_binding.active_release_code,
                    ),
                )
            ).scalar_one_or_none()
            if raced_release is not None:
                return (raced_binding, raced_release)
        raise
    except CustomException:
        await db.rollback()
        raced_binding = (
            await db.execute(
                select(KbBinding).where(
                    KbBinding.tenant_id == tenant_id,
                    KbBinding.kb_id == kb_id,
                ),
            )
        ).scalar_one_or_none()
        if raced_binding is not None:
            raced_release = (
                await db.execute(
                    select(KbRelease).where(
                        KbRelease.tenant_id == tenant_id,
                        KbRelease.kb_id == kb_id,
                        KbRelease.release_code == raced_binding.active_release_code,
                    ),
                )
            ).scalar_one_or_none()
            if raced_release is not None:
                return (raced_binding, raced_release)
        raise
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
    """隔离预演编译候选发布定义，执行策略校验并与当前生效绑定对比（严格零写库）。"""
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


async def _assert_inplace_switch_compatible(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    existing_binding: KbBinding | None,
    prev_release: KbRelease | None,
    target_definition: dict[str, Any],
    compiled_target_ingest: dict[str, CompiledPipeline],
    compiled_target_retrieve: dict[str, CompiledPipeline],
) -> None:
    """校验原地切换发布方案是否触发 decode/chunk/index_input/embedding 破坏性变更；有活跃文档时强制走双代际演进。"""
    if existing_binding is None or prev_release is None:
        return
    prev_def = dict(prev_release.definition_json or {})
    if not prev_def:
        return
    active_gen = int(existing_binding.active_generation or 1)
    has_active_pointer = (
        await db.execute(
            select(KbActivePointer.id)
            .where(
                KbActivePointer.tenant_id == tenant_id,
                KbActivePointer.kb_id == kb_id,
                KbActivePointer.generation == active_gen,
            )
            .limit(1),
        )
    ).scalar_one_or_none()
    has_active_doc = (
        has_active_pointer is not None
        or (
            await db.execute(
                select(KbDocument.id)
                .where(
                    KbDocument.tenant_id == tenant_id,
                    KbDocument.kb_id == kb_id,
                    KbDocument.active_version > 0,
                    KbDocument.lifecycle_status != DocumentLifecycleStatus.DELETED.value,
                )
                .limit(1),
            )
        ).scalar_one_or_none()
        is not None
    )
    if not has_active_doc:
        return

    compiled_prev_ingest, compiled_prev_retrieve, _ = _compile_release_pipelines(prev_def)
    active_digests, active_route_decode = compute_dependency_digests(prev_def, compiled_prev_ingest, compiled_prev_retrieve)
    candidate_digests, candidate_route_decode = compute_dependency_digests(
        target_definition,
        compiled_target_ingest,
        compiled_target_retrieve,
    )
    impact = classify_recompute_impact(
        active_digests=active_digests,
        candidate_digests=candidate_digests,
        active_route_decode=active_route_decode,
        candidate_route_decode=candidate_route_decode,
        active_generation=active_gen,
    )
    prev_contract = dict(prev_release.index_contract_json or prev_def.get("index_contract") or {})
    target_contract = dict(target_definition.get("index_contract") or {})
    # 仅在两份定义都显式声明 index_contract 且发生不兼容变化时判定索引契约漂移
    index_contract_changed = bool(prev_contract and target_contract and prev_contract != target_contract)
    overlapping_chunk_changed = False
    for route_name in sorted(set(compiled_prev_ingest.keys()) & set(compiled_target_ingest.keys())):
        prev_chunks = [(n.op, n.params) for n in compiled_prev_ingest[route_name].nodes.values() if n.op.startswith("chunk.")]
        next_chunks = [(n.op, n.params) for n in compiled_target_ingest[route_name].nodes.values() if n.op.startswith("chunk.")]
        if prev_chunks != next_chunks:
            overlapping_chunk_changed = True
            break

    if impact["requires_new_generation"] and ("embedding" in impact["changed_layers"] or index_contract_changed or overlapping_chunk_changed):
        changed = ",".join(impact["changed_layers"])
        raise CustomException(
            status_code=409,
            detail=(
                f"当前知识库存在已发布活跃文档，变更 {changed} 层需触发 {impact['recompute_scope']}，"
                "禁止原地覆盖当前代际；请通过双代际回填与水位切换演进（PR09）完成发布"
            ),
            custom_code=40921,
        )


async def validate_embedding_dimension_contract(
    index_contract: dict[str, Any] | None,
    *,
    model_gateway: Any | None = None,
    settings: BaseConfig | None = None,
) -> None:
    """PR14: 在 Release 发布或激活前探测 Embedding 网关并强校验返回维度与索引契约一致。"""
    if model_gateway is None:
        return
    embed_fn = getattr(model_gateway, "embeddings", None)
    if not callable(embed_fn):
        return

    cfg = settings or get_config()
    contract = dict(index_contract or {})
    raw_emb = contract.get("embedding")
    emb_cfg: dict[str, Any] = raw_emb if isinstance(raw_emb, dict) else {}
    raw_dim = emb_cfg.get("dimensions") or contract.get("knn_dim") or cfg.MODEL_EMBEDDING_DIMENSIONS
    expected_dim = max(1, int(raw_dim))
    emb_model = str(emb_cfg.get("model") or cfg.MODEL_EMBEDDING_NAME or "").strip()
    if not emb_model:
        return

    try:
        resp = await embed_fn(
            {"model": emb_model, "input": ["release_dimension_check"]},
            timeout_seconds=3.0,
        )
    except Exception as exc:
        raise CustomException(
            status_code=503,
            detail=f"发布/激活前探测 Embedding 网关失败，拒绝切换: {type(exc).__name__}",
            custom_code=50314,
        ) from exc

    raw_items = resp.get("data") if isinstance(resp, dict) else None
    first_vec = raw_items[0].get("embedding") if isinstance(raw_items, list) and raw_items and isinstance(raw_items[0], dict) else None
    actual_dim = len(first_vec) if isinstance(first_vec, list) else 0
    if actual_dim != expected_dim:
        raise CustomException(
            status_code=422,
            detail=f"Embedding 网关返回维度({actual_dim})与索引契约维度({expected_dim})不匹配，拒绝发布或激活",
            custom_code=42214,
        )


async def publish_kb_release(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    release_code: str,
    definition: dict[str, Any],
    expected_revision: int | None = None,
    activate: bool = True,
    creator: str | None = None,
    summary: str | None = None,
    model_gateway: Any | None = None,
    settings: BaseConfig | None = None,
) -> dict[str, Any]:
    """校验全部入库与检索流水线后，登记不可变发布版本并执行 CAS 绑定切换。"""
    definition = {**definition, "index_contract": freeze_vector_contract(dict(definition.get("index_contract") or {}), settings)}
    compiled_ingest, compiled_retrieve, compiled_digests = _compile_release_pipelines(definition)
    _check_release_policies(definition, compiled_retrieve)
    await validate_embedding_dimension_contract(
        dict(definition.get("index_contract") or {}),
        model_gateway=model_gateway,
        settings=settings,
    )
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
    prev_release: KbRelease | None = None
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

    if not activate and (existing_binding is None or existing_binding.revision != resolved_expected_revision):
        raise CustomException(status_code=409, detail="候选方案的源绑定不存在或修订号冲突", custom_code=40911)
    if activate:
        await _assert_inplace_switch_compatible(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            existing_binding=existing_binding,
            prev_release=prev_release,
            target_definition=definition,
            compiled_target_ingest=compiled_ingest,
            compiled_target_retrieve=compiled_retrieve,
        )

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
            settings=settings,
            auto_commit=False,
        )
        if existing_binding is not None and not activate:
            binding = existing_binding
        else:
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


async def list_kb_releases(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
) -> dict[str, Any]:
    """只读查询知识库当前生效绑定及全部历史不可变发布版本列表（不在 GET 路径隐式写库）。"""
    binding = (
        await db.execute(
            select(KbBinding).where(
                KbBinding.tenant_id == tenant_id,
                KbBinding.kb_id == kb_id,
            ),
        )
    ).scalar_one_or_none()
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
    active_release_code = str(binding.active_release_code) if binding is not None else DEFAULT_RELEASE_CODE
    active_generation = int(binding.active_generation) if binding is not None else 1
    binding_revision = int(binding.revision) if binding is not None else 1
    previous_release_code = binding.previous_release_code if binding is not None else None

    items: list[dict[str, Any]] = []
    for row in rows:
        dep_lock = dict(row.dependency_lock_json or {})
        summary = str(dep_lock.get("summary") or "默认多模态解析与混合检索配置")
        published_ts = row.create_time or row.update_time or shanghai_now()
        status = "active" if row.release_code == active_release_code else "rollbackable"
        items.append(
            {
                "release_code": row.release_code,
                "release_version": int(row.release_version),
                "index_version": f"第 {active_generation} 版",
                "compiled_digest": row.compiled_digest,
                "summary": summary,
                "status": status,
                "published_at": published_ts.strftime("%Y-%m-%d %H:%M"),
            },
        )
    return {
        "tenant_id": tenant_id,
        "kb_id": kb_id,
        "active_release_code": active_release_code,
        "active_generation": active_generation,
        "revision": binding_revision,
        "previous_release_code": previous_release_code,
        "items": items,
    }


async def activate_kb_release(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    release_code: str,
    expected_revision: int | None = None,
    model_gateway: Any | None = None,
    settings: BaseConfig | None = None,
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

    target_contract = dict(target_release.index_contract_json or (target_release.definition_json or {}).get("index_contract") or {})
    freeze_vector_contract(target_contract, settings=settings)
    await validate_embedding_dimension_contract(
        target_contract,
        model_gateway=model_gateway,
        settings=settings,
    )

    existing_binding, prev_release = await ensure_default_binding(db, tenant_id, kb_id)
    if target_release.release_code != existing_binding.active_release_code:
        target_def = dict(target_release.definition_json or {})
        compiled_target_ingest, compiled_target_retrieve, _ = _compile_release_pipelines(target_def)
        await _assert_inplace_switch_compatible(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            existing_binding=existing_binding,
            prev_release=prev_release,
            target_definition=target_def,
            compiled_target_ingest=compiled_target_ingest,
            compiled_target_retrieve=compiled_target_retrieve,
        )

    resolved_revision = int(existing_binding.revision) if expected_revision is None else expected_revision
    binding = await switch_binding_cas(
        db,
        tenant_id=tenant_id,
        kb_id=kb_id,
        target_release_code=target_release.release_code,
        target_generation=None,
        expected_revision=resolved_revision,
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
