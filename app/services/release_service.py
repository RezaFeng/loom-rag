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
from app.services.binding_service import register_immutable_release, switch_binding_cas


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


def _validate_release_pipelines(definition: dict[str, Any]) -> dict[str, str]:
    """编译校验发布定义中的全部 ingest_routes 与 retrieve_profiles 图并返回摘要映射。"""
    ensure_builtin_operators_registered()
    ingest_routes = definition.get("ingest_routes")
    retrieve_profiles = definition.get("retrieve_profiles")

    if not isinstance(ingest_routes, dict) and not isinstance(retrieve_profiles, dict):
        raise CustomException(
            status_code=400,
            detail="发布定义至少需包含 ingest_routes 或 retrieve_profiles 映射对象",
            custom_code=40021,
        )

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
            compiled_digests[f"retrieve:{profile_name}"] = compiled.compiled_digest

    return compiled_digests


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
    compiled_digests = _validate_release_pipelines(definition)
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
