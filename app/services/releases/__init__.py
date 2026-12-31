# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 18:25:00
# @Author  : yangyuexiong
# @File    : __init__.py
"""releases 业务域公开能力入口（PEP 562 静态字面量惰性导出，避免纯 SQL 查询拉起演进/解析栈）。"""

# ruff: noqa: F401
from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    # 延迟导入：仅类型检查阶段导出方案演进子模块符号。
    from app.services.releases.evolution import (
        RECOMPUTE_SCOPE_REBUILD_FROM_CHUNKS,
        RECOMPUTE_SCOPE_REBUILD_FROM_DOM,
        RECOMPUTE_SCOPE_REBUILD_FROM_INDEX_INPUT,
        RECOMPUTE_SCOPE_REBUILD_FROM_RAW,
        RECOMPUTE_SCOPE_REUSE_INDEX,
        WatermarkCatchUpResult,
        check_generation_readiness,
        get_backfill_progress,
        rollback_binding_generation,
        run_backfill_batch,
        start_generation_backfill,
        switch_binding_generation,
        validate_and_preview_release,
    )

    # 延迟导入：仅类型检查阶段导出只读查询符号。
    from app.services.releases.queries import has_claimable_backfill_binding

    # 延迟导入：仅类型检查阶段导出发布服务符号。
    from app.services.releases.service import (
        activate_kb_release,
        ensure_default_binding,
        list_kb_releases,
        list_registered_operators,
        preview_kb_release,
        publish_kb_release,
        register_immutable_release,
        switch_binding_cas,
        validate_single_pipeline,
    )

_EVOLUTION_NAMES = frozenset(
    {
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
    },
)
_QUERIES_NAMES = frozenset({"has_claimable_backfill_binding"})
_SERVICE_NAMES = frozenset(
    {
        "activate_kb_release",
        "ensure_default_binding",
        "list_kb_releases",
        "list_registered_operators",
        "preview_kb_release",
        "publish_kb_release",
        "register_immutable_release",
        "switch_binding_cas",
        "validate_single_pipeline",
    },
)


def __getattr__(name: str) -> Any:
    if name in _EVOLUTION_NAMES:
        # 延迟导入：按需加载方案演进与回填模块，避免控制面查询拉起解析与向量栈。
        from app.services.releases import evolution as _evolution_mod

        value = getattr(_evolution_mod, name)
    elif name in _QUERIES_NAMES:
        # 延迟导入：按需加载纯 SQL 只读查询模块。
        from app.services.releases import queries as _queries_mod

        value = getattr(_queries_mod, name)
    elif name in _SERVICE_NAMES:
        # 延迟导入：按需加载发布基础服务模块。
        from app.services.releases import service as _service_mod

        value = getattr(_service_mod, name)
    else:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    globals()[name] = value
    return value


__all__ = sorted(_EVOLUTION_NAMES | _QUERIES_NAMES | _SERVICE_NAMES)
