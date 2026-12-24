# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:28:00
# @Author  : yangyuexiong
# @File    : builtin.py
"""内置版本化流水线算子统一注册入口与解析/检索处理句柄导出。"""

from app.components.parsing import PARSING_OPERATOR_SPECS, build_ingest_handlers
from app.components.retrieval import (
    RETRIEVAL_OPERATOR_SPECS,
    AmendsCoRecallCallback,
    HierarchyRefWalkCallback,
    LocalHydrationCallback,
    VisibilityGateCallback,
    build_retrieve_handlers,
)
from app.pipelines.registry import (
    OperatorRegistry,
    OperatorSpec,
    global_operator_registry,
)

_BUILTIN_OPERATOR_SPECS: tuple[OperatorSpec, ...] = (
    *PARSING_OPERATOR_SPECS,
    *RETRIEVAL_OPERATOR_SPECS,
)


def ensure_builtin_operators_registered(
    registry: OperatorRegistry | None = None,
) -> OperatorRegistry:
    """幂等注册全部内置版本化入库与检索算子。

    Args:
        registry: 目标算子注册表；为空时默认使用 ``global_operator_registry``。

    Returns:
        已完成内置算子注册的 ``OperatorRegistry`` 实例。
    """
    target_registry = registry if registry is not None else global_operator_registry
    for spec in _BUILTIN_OPERATOR_SPECS:
        target_registry.register(spec)
    return target_registry


__all__ = [
    "PARSING_OPERATOR_SPECS",
    "RETRIEVAL_OPERATOR_SPECS",
    "AmendsCoRecallCallback",
    "HierarchyRefWalkCallback",
    "LocalHydrationCallback",
    "VisibilityGateCallback",
    "build_ingest_handlers",
    "build_retrieve_handlers",
    "ensure_builtin_operators_registered",
]
