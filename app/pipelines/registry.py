# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:25:00
# @Author  : yangyuexiong
# @File    : registry.py
"""版本化算子规格与全局算子注册表实现。"""

from dataclasses import dataclass, field
from typing import Any

from app.core.custom_exception import CustomException


@dataclass(frozen=True)
class OperatorResourceBudget:
    """单个流水线算子的静态资源与超时预算约束。"""

    default_timeout_ms: int | None = None
    max_timeout_ms: int | None = None
    max_concurrency: int = 1
    max_input_bytes: int | None = None
    max_pages: int | None = None
    max_window_pages: int | None = None
    max_window_pixels: int | None = None

    def to_dict(self) -> dict[str, Any]:
        """导出可供管理端与编译器消费的资源预算字典。"""
        return {
            "default_timeout_ms": self.default_timeout_ms,
            "max_timeout_ms": self.max_timeout_ms,
            "max_concurrency": self.max_concurrency,
            "max_input_bytes": self.max_input_bytes,
            "max_pages": self.max_pages,
            "max_window_pages": self.max_window_pages,
            "max_window_pixels": self.max_window_pixels,
        }


@dataclass(frozen=True)
class OperatorSpec:
    """单个版本化流水线算子的静态元信息与端口契约。"""

    op_id: str
    kind: str
    input_types: tuple[str, ...]
    output_type: str
    description: str
    is_write_op: bool = False
    default_params: dict[str, Any] = field(default_factory=dict)
    allowed_params: tuple[str, ...] | None = None
    param_schema: dict[str, dict[str, Any]] = field(default_factory=dict)
    failure_semantics: str = "fail_fast"
    required_capabilities: tuple[str, ...] = ()
    resource_budget: OperatorResourceBudget = field(default_factory=OperatorResourceBudget)

    def to_metadata(self) -> dict[str, Any]:
        """导出供管理端与编译器展示的算子元数据字典。"""
        return {
            "op_id": self.op_id,
            "kind": self.kind,
            "input_types": list(self.input_types),
            "output_type": self.output_type,
            "description": self.description,
            "is_write_op": self.is_write_op,
            "default_params": dict(self.default_params),
            "allowed_params": list(self.allowed_params) if self.allowed_params is not None else None,
            "param_schema": {key: dict(rule) for key, rule in self.param_schema.items()},
            "failure_semantics": self.failure_semantics,
            "required_capabilities": list(self.required_capabilities),
            "resource_budget": self.resource_budget.to_dict(),
        }


class OperatorRegistry:
    """线程安全的内存算子注册表，维护算子版本与端口规格映射。"""

    def __init__(self) -> None:
        """初始化空算子规格映射表。"""
        self._specs: dict[str, OperatorSpec] = {}

    def register(self, spec: OperatorSpec) -> None:
        """注册或覆盖指定版本算子的规格定义。

        Args:
            spec: 算子规格对象。
        """
        self._specs[spec.op_id] = spec

    def get(self, op_id: str) -> OperatorSpec:
        """按算子唯一标识获取规格定义。

        Args:
            op_id: 带版本号的算子标识，如 ``recall.bm25@1.0.0``。

        Returns:
            对应的算子规格对象。

        Raises:
            CustomException: 当算子未在注册表中登记时抛出。
        """
        spec = self._specs.get(op_id)
        if spec is None:
            raise CustomException(
                status_code=400,
                detail=f"未注册的算子: {op_id}",
                custom_code=40023,
            )
        return spec

    def list_specs(self, kind: str | None = None) -> list[OperatorSpec]:
        """按算子类型过滤并返回按 ``op_id`` 排序的规格列表。

        Args:
            kind: 可选算子类别（如 ``ingest`` 或 ``retrieve``）；为 ``None`` 时返回全部。

        Returns:
            按标识升序排列的算子规格列表。
        """
        specs = list(self._specs.values())
        if kind is not None:
            specs = [spec for spec in specs if spec.kind == kind]
        return sorted(specs, key=lambda item: item.op_id)


global_operator_registry = OperatorRegistry()
