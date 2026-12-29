# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 18:25:00
# @Author  : yangyuexiong
# @File    : __init__.py
"""releases 业务域公开能力入口：不可变方案登记、编译预演、发布与 CAS 绑定切换。"""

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

__all__ = [
    "RECOMPUTE_SCOPE_REBUILD_FROM_CHUNKS",
    "RECOMPUTE_SCOPE_REBUILD_FROM_DOM",
    "RECOMPUTE_SCOPE_REBUILD_FROM_INDEX_INPUT",
    "RECOMPUTE_SCOPE_REBUILD_FROM_RAW",
    "RECOMPUTE_SCOPE_REUSE_INDEX",
    "WatermarkCatchUpResult",
    "activate_kb_release",
    "check_generation_readiness",
    "ensure_default_binding",
    "get_backfill_progress",
    "list_kb_releases",
    "list_registered_operators",
    "preview_kb_release",
    "publish_kb_release",
    "register_immutable_release",
    "rollback_binding_generation",
    "run_backfill_batch",
    "start_generation_backfill",
    "switch_binding_cas",
    "switch_binding_generation",
    "validate_and_preview_release",
    "validate_single_pipeline",
]
