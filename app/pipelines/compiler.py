# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:25:00
# @Author  : yangyuexiong
# @File    : compiler.py
"""声明式流水线 YAML/字典编译器与静态拓扑校验器。"""

import hashlib
import json
from dataclasses import dataclass
from typing import Any

import yaml

from app.core.custom_exception import CustomException
from app.pipelines.registry import OperatorRegistry, OperatorSpec, global_operator_registry

VALID_PIPELINE_KINDS = frozenset({"ingest", "retrieve"})


@dataclass(frozen=True)
class CompiledNode:
    """编译完成后的单节点静态执行计划。"""

    node_id: str
    op: str
    upstream_ids: tuple[str, ...]
    params: dict[str, Any]
    timeout_ms: int | None
    on_unavailable: str | dict[str, str] | None
    output_type: str
    max_concurrency: int | None = None


@dataclass(frozen=True)
class CompiledPipeline:
    """编译完成并锁定摘要的不可变流水线 DAG 计划。"""

    kind: str
    name: str
    version: int
    input_type: str
    output_node_id: str
    nodes: dict[str, CompiledNode]
    layers: tuple[tuple[str, ...], ...]
    compiled_digest: str
    normalized_definition: dict[str, Any]
    timeout_ms: int | None = None


def _load_raw_mapping(raw_definition: str | dict[str, Any]) -> dict[str, Any]:
    """将 YAML 字符串或原始字典解析为顶层配置字典。"""
    if isinstance(raw_definition, str):
        try:
            loaded = yaml.safe_load(raw_definition)
        except yaml.YAMLError as exc:
            raise CustomException(
                status_code=400,
                detail=f"流水线 YAML 解析失败: {exc}",
                custom_code=40020,
            ) from exc
    else:
        loaded = raw_definition

    if not isinstance(loaded, dict):
        raise CustomException(
            status_code=400,
            detail="流水线定义必须为键值对映射对象",
            custom_code=40020,
        )
    return loaded


def _parse_upstream_ids(node_id: str, raw_from: Any) -> tuple[str, ...]:
    """解析节点的 ``from`` 字段并规范化为上游节点元组。"""
    if raw_from is None:
        return ()
    if isinstance(raw_from, str) and raw_from.strip():
        return (raw_from.strip(),)
    if isinstance(raw_from, list) and all(isinstance(item, str) and item.strip() for item in raw_from):
        return tuple(item.strip() for item in raw_from)
    raise CustomException(
        status_code=400,
        detail=f"节点 {node_id} 缺少合法的 from 上游声明",
        custom_code=40025,
    )


def _parse_on_unavailable(node_id: str, raw_policy: Any) -> str | dict[str, str] | None:
    """校验并规范化节点的 ``on_unavailable`` 降级策略。"""
    if raw_policy is None:
        return None
    if raw_policy == "skip":
        return "skip"
    if isinstance(raw_policy, dict) and set(raw_policy.keys()) == {"use"}:
        target = raw_policy.get("use")
        if isinstance(target, str) and target.strip():
            return {
                "use": target.strip(),
            }
    raise CustomException(
        status_code=400,
        detail=f"节点 {node_id} 的 on_unavailable 降级配置不合法，仅支持 'skip' 或 {{use: '<node_id>'}}",
        custom_code=40028,
    )


def _validate_param_value(
    node_id: str,
    op_id: str,
    param_name: str,
    value: Any,
    rule: dict[str, Any],
) -> None:
    """按单条参数 Schema 规则校验节点参数类型、上下界与枚举取值。"""
    expected_type = rule.get("type")
    if expected_type is not None:
        if expected_type == "int":
            type_valid = not isinstance(value, bool) and isinstance(value, int)
        elif expected_type == "float":
            type_valid = not isinstance(value, bool) and isinstance(value, int | float)
        elif expected_type == "str":
            type_valid = isinstance(value, str)
        elif expected_type == "bool":
            type_valid = isinstance(value, bool)
        elif expected_type == "list[str]":
            type_valid = isinstance(value, list) and all(isinstance(item, str) for item in value)
        else:
            raise CustomException(
                status_code=400,
                detail=f"节点 {node_id}({op_id}) 参数 {param_name} 声明了不支持的 Schema 类型: {expected_type}",
                custom_code=40031,
            )

        if not type_valid:
            raise CustomException(
                status_code=400,
                detail=f"节点 {node_id}({op_id}) 参数 {param_name} 类型不合法: 期望 {expected_type}，实际 {type(value).__name__}",
                custom_code=40031,
            )

    min_value = rule.get("min")
    if min_value is not None:
        if isinstance(value, bool) or not isinstance(value, int | float):
            raise CustomException(
                status_code=400,
                detail=f"节点 {node_id}({op_id}) 参数 {param_name} 必须为数值类型以满足最小值约束 {min_value}",
                custom_code=40031,
            )
        if value < min_value:
            raise CustomException(
                status_code=400,
                detail=f"节点 {node_id}({op_id}) 参数 {param_name}={value} 小于最小允许值 {min_value}",
                custom_code=40031,
            )

    max_value = rule.get("max")
    if max_value is not None:
        if isinstance(value, bool) or not isinstance(value, int | float):
            raise CustomException(
                status_code=400,
                detail=f"节点 {node_id}({op_id}) 参数 {param_name} 必须为数值类型以满足最大值约束 {max_value}",
                custom_code=40031,
            )
        if value > max_value:
            raise CustomException(
                status_code=400,
                detail=f"节点 {node_id}({op_id}) 参数 {param_name}={value} 大于最大允许值 {max_value}",
                custom_code=40031,
            )

    enum_values = rule.get("enum")
    if enum_values is not None:
        if expected_type == "list[str]" and isinstance(value, list):
            invalid_items = [item for item in value if item not in enum_values]
            if invalid_items:
                raise CustomException(
                    status_code=400,
                    detail=f"节点 {node_id}({op_id}) 参数 {param_name} 包含非法枚举值 {invalid_items}，允许值: {list(enum_values)}",
                    custom_code=40031,
                )
        elif not any(value == opt and isinstance(value, bool) is isinstance(opt, bool) for opt in enum_values):
            raise CustomException(
                status_code=400,
                detail=f"节点 {node_id}({op_id}) 参数 {param_name}={value!r} 不在允许枚举值范围内: {list(enum_values)}",
                custom_code=40031,
            )


def _resolve_node_params(
    node_id: str,
    spec: OperatorSpec,
    raw_params: Any,
) -> dict[str, Any]:
    """校验并合并算子默认参数与节点 ``with`` 参数。"""
    if raw_params is not None and not isinstance(raw_params, dict):
        raise CustomException(
            status_code=400,
            detail=f"节点 {node_id} 的 with 参数必须为字典对象",
            custom_code=40022,
        )

    provided_params: dict[str, Any] = raw_params or {}
    if spec.allowed_params is not None:
        allowed_set = set(spec.allowed_params)
        unknown_keys = sorted(str(key) for key in provided_params if key not in allowed_set)
        if unknown_keys:
            raise CustomException(
                status_code=400,
                detail=f"节点 {node_id}({spec.op_id}) 包含未允许的参数: {', '.join(unknown_keys)}",
                custom_code=40031,
            )

    effective_params: dict[str, Any] = {
        **spec.default_params,
        **provided_params,
    }
    for param_name, value in effective_params.items():
        rule = spec.param_schema.get(param_name)
        if rule is not None:
            _validate_param_value(
                node_id=node_id,
                op_id=spec.op_id,
                param_name=param_name,
                value=value,
                rule=rule,
            )
    return effective_params


def _resolve_node_timeout(
    node_id: str,
    spec: OperatorSpec,
    raw_timeout: Any,
) -> int | None:
    """校验节点 ``timeout_ms`` 并按算子资源预算补齐默认超时。"""
    timeout_ms: int | None = None
    if raw_timeout is not None:
        if isinstance(raw_timeout, bool) or not isinstance(raw_timeout, int) or raw_timeout <= 0:
            raise CustomException(
                status_code=400,
                detail=f"节点 {node_id} 的 timeout_ms 必须为正整数",
                custom_code=40022,
            )
        timeout_ms = raw_timeout

    max_timeout_ms = spec.resource_budget.max_timeout_ms
    if max_timeout_ms is not None and timeout_ms is not None and timeout_ms > max_timeout_ms:
        raise CustomException(
            status_code=400,
            detail=f"节点 {node_id}({spec.op_id}) 的 timeout_ms={timeout_ms} 超过算子最大超时预算 {max_timeout_ms}",
            custom_code=40032,
        )

    if timeout_ms is None and spec.resource_budget.default_timeout_ms is not None:
        timeout_ms = spec.resource_budget.default_timeout_ms

    return timeout_ms


def _check_port_compatibility(
    node_id: str,
    spec: OperatorSpec,
    actual_types: list[str],
    *,
    context_label: str = "",
) -> None:
    """校验上游输出端口类型与当前算子输入契约是否兼容。"""
    expected_types = spec.input_types
    if not expected_types:
        return

    if "any" in expected_types:
        if actual_types:
            return
    elif len(expected_types) == 1:
        expected = expected_types[0]
        if actual_types and all(actual == expected for actual in actual_types):
            return
    elif len(actual_types) == len(expected_types) and all(
        expected == "any" or actual == expected for actual, expected in zip(actual_types, expected_types, strict=True)
    ):
        return

    prefix = f"{context_label}: " if context_label else ""
    raise CustomException(
        status_code=400,
        detail=f"{prefix}节点 {node_id}({spec.op_id}) 输入端口类型不兼容: 期望 {list(expected_types)}，实际 {actual_types}",
        custom_code=40025,
    )


def _validate_fallback_graph(nodes: dict[str, CompiledNode]) -> None:
    """独立校验 on_unavailable 降级目标存在性与降级边无环性。"""
    fallback_targets: dict[str, str] = {}
    _list_compatible_ports = frozenset({"ranked_list/v1", "chunk_set/v1", "any"})

    for node_id, node in nodes.items():
        if node.on_unavailable == "skip":
            if node.output_type not in _list_compatible_ports:
                raise CustomException(
                    status_code=400,
                    detail=(f"节点 {node_id}({node.op}) 输出类型 {node.output_type} 不支持 on_unavailable: skip（仅列表兼容端口允许 skip）"),
                    custom_code=40025,
                )
            continue
        if not isinstance(node.on_unavailable, dict):
            continue
        fallback_target = node.on_unavailable["use"]
        if fallback_target == node_id:
            raise CustomException(
                status_code=400,
                detail=f"节点 {node_id} 的降级目标不能指向自身",
                custom_code=40028,
            )
        if fallback_target != "input" and fallback_target not in nodes:
            raise CustomException(
                status_code=400,
                detail=f"节点 {node_id} 的降级目标不存在: {fallback_target}",
                custom_code=40028,
            )
        fallback_targets[node_id] = fallback_target

    for start_id in fallback_targets:
        visited: set[str] = {start_id}
        current = fallback_targets[start_id]
        while current in fallback_targets:
            if current in visited:
                raise CustomException(
                    status_code=400,
                    detail=f"流水线降级链存在循环依赖: {start_id} -> {current}",
                    custom_code=40027,
                )
            visited.add(current)
            current = fallback_targets[current]


def _validate_fallback_port_compatibility(
    nodes: dict[str, CompiledNode],
    node_specs: dict[str, OperatorSpec],
    input_type: str,
    output_key: str,
) -> None:
    """校验所有 on_unavailable: {use: target} 降级目标输出类型与下游消费端口兼容。"""
    downstream_map: dict[str, list[str]] = {node_id: [] for node_id in nodes}
    fallback_consumers: dict[str, list[str]] = {node_id: [] for node_id in nodes}
    for node_id, node in nodes.items():
        for src in node.upstream_ids:
            if src != "input" and src in downstream_map:
                downstream_map[src].append(node_id)
        if isinstance(node.on_unavailable, dict):
            target = node.on_unavailable["use"]
            if target != "input" and target in fallback_consumers:
                fallback_consumers[target].append(node_id)

    def _collect_effective_consumers(primary_id: str) -> list[tuple[str, str]]:
        """收集直接或经由降级链消费该节点的 (下游节点ID, 被替换上游ID) 列表。"""
        consumers: list[tuple[str, str]] = []
        visited: set[str] = set()
        stack: list[str] = [primary_id]
        while stack:
            cur = stack.pop()
            if cur in visited:
                continue
            visited.add(cur)
            consumers.extend((consumer_id, cur) for consumer_id in downstream_map.get(cur, ()))
            stack.extend(fallback_consumers.get(cur, ()))
        return consumers

    _list_compatible_ports = frozenset({"ranked_list/v1", "chunk_set/v1", "any"})

    for node_id, node in nodes.items():
        if node.on_unavailable == "skip":
            if node.output_type not in _list_compatible_ports:
                raise CustomException(
                    status_code=400,
                    detail=(f"节点 {node_id}({node.op}) 输出类型 {node.output_type} 不支持 on_unavailable: skip（仅列表兼容端口允许 skip）"),
                    custom_code=40025,
                )
            continue
        if not isinstance(node.on_unavailable, dict):
            continue
        fallback_target = node.on_unavailable["use"]
        fallback_type = input_type if fallback_target == "input" else nodes[fallback_target].output_type

        for consumer_id, replaced_src in _collect_effective_consumers(node_id):
            consumer = nodes[consumer_id]
            substituted_types = [
                fallback_type if src == replaced_src else (input_type if src == "input" else nodes[src].output_type) for src in consumer.upstream_ids
            ]
            _check_port_compatibility(
                consumer_id,
                node_specs[consumer_id],
                substituted_types,
                context_label=f"节点 {node_id} 降级目标 {fallback_target}({fallback_type}) 与下游不兼容",
            )

        if node_id == output_key and node.output_type != "any" and fallback_type != "any" and fallback_type != node.output_type:
            raise CustomException(
                status_code=400,
                detail=(f"出口节点 {node_id}({node.op}) 的降级目标 {fallback_target} 输出类型 {fallback_type} 与主输出类型 {node.output_type} 不兼容"),
                custom_code=40025,
            )


def _compute_topological_layers(nodes: dict[str, CompiledNode]) -> tuple[tuple[str, ...], ...]:
    """使用 Kahn 算法执行拓扑分层并检测有向环。"""
    in_degree: dict[str, int] = dict.fromkeys(nodes, 0)
    dependents: dict[str, set[str]] = {node_id: set() for node_id in nodes}

    for node_id, node in nodes.items():
        dependency_ids: set[str] = {src for src in node.upstream_ids if src != "input"}
        if isinstance(node.on_unavailable, dict):
            fallback_target = node.on_unavailable["use"]
            if fallback_target != "input":
                dependency_ids.add(fallback_target)

        for dep_id in dependency_ids:
            dependents[dep_id].add(node_id)
            in_degree[node_id] += 1

    ready = sorted(node_id for node_id, deg in in_degree.items() if deg == 0)
    layers: list[tuple[str, ...]] = []
    visited = 0

    while ready:
        layers.append(tuple(ready))
        visited += len(ready)
        next_ready: list[str] = []
        for current in ready:
            for child in dependents[current]:
                in_degree[child] -= 1
                if in_degree[child] == 0:
                    next_ready.append(child)
        ready = sorted(next_ready)

    if visited != len(nodes):
        raise CustomException(
            status_code=400,
            detail="流水线存在循环依赖，无法完成拓扑编译",
            custom_code=40027,
        )
    return tuple(layers)


def _validate_dag_connectivity(nodes: dict[str, CompiledNode], output_node_id: str) -> None:
    """校验有向无环图的前向入口可达性（40029）与反向出口可达性（40030）。"""
    forward_adj: dict[str, set[str]] = {
        "input": set(),
    }
    reverse_adj: dict[str, set[str]] = {}
    for node_id in nodes:
        forward_adj[node_id] = set()
        reverse_adj[node_id] = set()

    for node_id, node in nodes.items():
        for src in node.upstream_ids:
            forward_adj[src].add(node_id)
            if src != "input":
                reverse_adj[node_id].add(src)
        if isinstance(node.on_unavailable, dict):
            fallback_target = node.on_unavailable["use"]
            if fallback_target != "input":
                reverse_adj[node_id].add(fallback_target)

    # 1. 从入口 "input" 出发执行前向 BFS，拦截孤立不可达节点
    reachable_from_input: set[str] = set()
    queue: list[str] = list(forward_adj["input"])
    while queue:
        current = queue.pop()
        if current in reachable_from_input:
            continue
        reachable_from_input.add(current)
        queue.extend(nxt for nxt in forward_adj.get(current, ()) if nxt not in reachable_from_input)

    unreachable_nodes = sorted(node_id for node_id in nodes if node_id not in reachable_from_input)
    if unreachable_nodes:
        raise CustomException(
            status_code=400,
            detail=f"流水线存在从入口不可达的孤立节点: {', '.join(unreachable_nodes)}",
            custom_code=40029,
        )

    # 2. 从出口节点出发沿数据与降级依赖边反向遍历，拦截无法到达出口的死端节点
    can_reach_output: set[str] = set()
    rev_queue: list[str] = [output_node_id]
    while rev_queue:
        current = rev_queue.pop()
        if current in can_reach_output:
            continue
        can_reach_output.add(current)
        rev_queue.extend(pred for pred in reverse_adj.get(current, ()) if pred not in can_reach_output)

    dead_end_nodes = sorted(node_id for node_id in nodes if node_id not in can_reach_output)
    if dead_end_nodes:
        raise CustomException(
            status_code=400,
            detail=f"流水线存在无法到达出口节点 {output_node_id} 的死端节点: {', '.join(dead_end_nodes)}",
            custom_code=40030,
        )


def compile_pipeline(
    raw_definition: str | dict[str, Any],
    registry: OperatorRegistry | None = None,
) -> CompiledPipeline:
    """编译并静态校验单条入库或检索流水线定义。

    Args:
        raw_definition: YAML 文本或已反序列化的流水线定义字典。
        registry: 可选算子注册表；为空时默认使用 ``global_operator_registry``。

    Returns:
        包含拓扑并发层与确定性 SHA-256 摘要的 ``CompiledPipeline``。

    Raises:
        CustomException: 当语法、算子注册、写算子禁令、端口类型、降级目标或环检测失败时抛出。
    """
    active_registry = registry if registry is not None else global_operator_registry
    definition = _load_raw_mapping(raw_definition)

    kind = definition.get("kind")
    if not isinstance(kind, str) or kind not in VALID_PIPELINE_KINDS:
        raise CustomException(
            status_code=400,
            detail=f"不支持的流水线类型: {kind!r}，仅支持 ingest 或 retrieve",
            custom_code=40021,
        )

    name = definition.get("name")
    if not isinstance(name, str) or not name.strip():
        raise CustomException(
            status_code=400,
            detail="流水线缺少有效的 name 名称",
            custom_code=40021,
        )

    version = definition.get("version")
    if isinstance(version, bool) or not isinstance(version, int) or version < 1:
        raise CustomException(
            status_code=400,
            detail="流水线 version 必须为大于等于 1 的整数",
            custom_code=40021,
        )

    input_type = definition.get("input")
    if not isinstance(input_type, str) or not input_type.strip():
        raise CustomException(
            status_code=400,
            detail="流水线缺少有效的 input 入口契约类型",
            custom_code=40021,
        )

    raw_nodes = definition.get("nodes")
    if not isinstance(raw_nodes, list) or not raw_nodes:
        raise CustomException(
            status_code=400,
            detail="流水线必须声明至少一个节点",
            custom_code=40021,
        )

    output_node_id = definition.get("output")
    if not isinstance(output_node_id, str) or not output_node_id.strip():
        raise CustomException(
            status_code=400,
            detail="流水线缺少有效的 output 出口节点标识",
            custom_code=40021,
        )

    raw_pipeline_timeout = definition.get("timeout_ms")
    pipeline_timeout_ms: int | None = None
    if raw_pipeline_timeout is not None:
        if isinstance(raw_pipeline_timeout, bool) or not isinstance(raw_pipeline_timeout, int) or raw_pipeline_timeout <= 0:
            raise CustomException(
                status_code=400,
                detail="流水线顶层 timeout_ms 必须为正整数",
                custom_code=40021,
            )
        pipeline_timeout_ms = raw_pipeline_timeout

    compiled_nodes: dict[str, CompiledNode] = {}
    node_specs: dict[str, OperatorSpec] = {}
    ordered_node_ids: list[str] = []

    for raw_node in raw_nodes:
        if not isinstance(raw_node, dict):
            raise CustomException(
                status_code=400,
                detail="流水线节点定义必须为字典对象",
                custom_code=40022,
            )

        node_id = raw_node.get("id")
        if not isinstance(node_id, str) or not node_id.strip():
            raise CustomException(
                status_code=400,
                detail="流水线节点缺少有效的 id 字段",
                custom_code=40022,
            )
        node_id = node_id.strip()
        if node_id == "input":
            raise CustomException(
                status_code=400,
                detail="节点 id 不能使用保留关键字 'input'",
                custom_code=40022,
            )
        if node_id in compiled_nodes:
            raise CustomException(
                status_code=400,
                detail=f"流水线节点 ID 重复: {node_id}",
                custom_code=40022,
            )

        op_id = raw_node.get("op")
        if not isinstance(op_id, str) or not op_id.strip():
            raise CustomException(
                status_code=400,
                detail=f"节点 {node_id} 缺少有效的 op 算子标识",
                custom_code=40023,
            )
        op_id = op_id.strip()
        spec = active_registry.get(op_id)

        if kind == "retrieve" and spec.is_write_op:
            raise CustomException(
                status_code=400,
                detail=f"在线检索流水线禁止调用写算子: {op_id}（节点 {node_id}）",
                custom_code=40018,
            )

        raw_from = raw_node.get("from")
        if raw_from is None and spec.input_types:
            raise CustomException(
                status_code=400,
                detail=f"节点 {node_id}({op_id}) 缺少必填的 from 上游声明，需要输入端口 {list(spec.input_types)}",
                custom_code=40025,
            )
        upstream_ids = _parse_upstream_ids(node_id, raw_from)

        effective_params = _resolve_node_params(node_id, spec, raw_node.get("with"))
        timeout_ms = _resolve_node_timeout(node_id, spec, raw_node.get("timeout_ms"))
        on_unavailable = _parse_on_unavailable(node_id, raw_node.get("on_unavailable"))
        is_fail_closed = bool(
            getattr(spec, "fail_closed", False)
            or getattr(spec, "failure_semantics", "") == "fail_closed"
            or spec.default_params.get("fail_closed", False)
            or effective_params.get("fail_closed", False)
            or raw_node.get("fail_closed", False),
        )
        if is_fail_closed and on_unavailable is not None:
            raise CustomException(
                status_code=400,
                detail=f"节点 {node_id}({op_id}) 为 fail_closed 算子，禁止配置 on_unavailable 降级策略",
                custom_code=40025,
            )

        raw_max_concurrency = spec.resource_budget.max_concurrency
        max_concurrency = max(1, int(raw_max_concurrency)) if raw_max_concurrency is not None else None
        compiled_nodes[node_id] = CompiledNode(
            node_id=node_id,
            op=op_id,
            upstream_ids=upstream_ids,
            params=effective_params,
            timeout_ms=timeout_ms,
            on_unavailable=on_unavailable,
            output_type=spec.output_type,
            max_concurrency=max_concurrency,
        )
        node_specs[node_id] = spec
        ordered_node_ids.append(node_id)

    cleaned_input_type = input_type.strip()
    node_actual_types: dict[str, list[str]] = {}
    for node_id in ordered_node_ids:
        node = compiled_nodes[node_id]
        actual_types: list[str] = []
        for src in node.upstream_ids:
            if src == "input":
                actual_types.append(cleaned_input_type)
                continue
            upstream_node = compiled_nodes.get(src)
            if upstream_node is None:
                raise CustomException(
                    status_code=400,
                    detail=f"节点 {node_id} 引用了不存在的上游节点: {src}",
                    custom_code=40025,
                )
            actual_types.append(upstream_node.output_type)
        node_actual_types[node_id] = actual_types

    _validate_fallback_graph(compiled_nodes)

    output_key = output_node_id.strip()
    if output_key not in compiled_nodes:
        raise CustomException(
            status_code=400,
            detail=f"流水线出口节点不存在: {output_key}",
            custom_code=40025,
        )

    layers = _compute_topological_layers(compiled_nodes)
    _validate_dag_connectivity(compiled_nodes, output_key)

    for node_id in ordered_node_ids:
        _check_port_compatibility(node_id, node_specs[node_id], node_actual_types[node_id])

    _validate_fallback_port_compatibility(compiled_nodes, node_specs, cleaned_input_type, output_key)

    normalized_nodes: list[dict[str, Any]] = []
    for node_id in ordered_node_ids:
        node = compiled_nodes[node_id]
        normalized_nodes.append(
            {
                "id": node.node_id,
                "op": node.op,
                "from": list(node.upstream_ids),
                "with": node.params,
                "timeout_ms": node.timeout_ms,
                "on_unavailable": node.on_unavailable,
            }
        )

    normalized_definition: dict[str, Any] = {
        "kind": kind,
        "name": name.strip(),
        "version": version,
        "input": input_type.strip(),
        "nodes": normalized_nodes,
        "output": output_key,
    }
    if pipeline_timeout_ms is not None:
        normalized_definition["timeout_ms"] = pipeline_timeout_ms
    canonical_json = json.dumps(
        normalized_definition,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    compiled_digest = hashlib.sha256(canonical_json.encode("utf-8")).hexdigest()

    return CompiledPipeline(
        kind=kind,
        name=name.strip(),
        version=version,
        input_type=input_type.strip(),
        output_node_id=output_key,
        nodes=compiled_nodes,
        layers=layers,
        compiled_digest=compiled_digest,
        normalized_definition=normalized_definition,
        timeout_ms=pipeline_timeout_ms,
    )
