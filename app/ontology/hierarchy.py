# -*- coding: utf-8 -*-
# @Time    : 2026-12-25 03:20:00
# @Author  : yangyuexiong
# @File    : hierarchy.py
"""领域本体概念层级无环校验与传递闭包求解引擎。"""

from collections import defaultdict, deque
from collections.abc import Sequence
from dataclasses import dataclass

from app.core.custom_exception import CustomException
from app.core.enums import ConceptRelationType

VALID_HIERARCHY_RELATIONS: frozenset[str] = frozenset(
    {
        ConceptRelationType.IS_A.value,
        ConceptRelationType.PART_OF.value,
    },
)
_VALID_CLOSURE_DIRECTIONS: frozenset[str] = frozenset(
    {
        "ancestors",
        "descendants",
        "both",
        "self",
    },
)


@dataclass(frozen=True, slots=True)
class ConceptNode:
    """概念层级图中的不可变受控概念节点。"""

    concept_uid: str
    name: str
    parent_concept_uid: str | None = None
    relation_kind: str = ConceptRelationType.IS_A.value


def _build_parent_map(nodes: Sequence[ConceptNode]) -> dict[str, str | None]:
    """从概念节点序列构建受控层级（is_a / part_of）的父节点映射表。"""
    parent_map: dict[str, str | None] = {}
    for node in nodes:
        if node.relation_kind in VALID_HIERARCHY_RELATIONS:
            parent_map[node.concept_uid] = node.parent_concept_uid
        else:
            parent_map.setdefault(node.concept_uid, None)
    return parent_map


def _build_children_map(nodes: Sequence[ConceptNode]) -> dict[str, list[str]]:
    """从概念节点序列一次性构建受控层级（is_a / part_of）的子节点邻接表。"""
    children_map: dict[str, list[str]] = defaultdict(list)
    seen_edges: set[tuple[str, str]] = set()
    for node in nodes:
        if node.relation_kind in VALID_HIERARCHY_RELATIONS and node.parent_concept_uid is not None:
            edge = (node.parent_concept_uid, node.concept_uid)
            if edge not in seen_edges:
                seen_edges.add(edge)
                children_map[node.parent_concept_uid].append(node.concept_uid)
    return dict(children_map)


def _walk_ancestors(
    parent_map: dict[str, str | None],
    concept_uid: str,
    *,
    include_self: bool = True,
) -> list[str]:
    """基于预建父节点映射表自底向上收集祖先概念标识列表（含环路防护）。"""
    ancestors: list[str] = []
    visited: set[str] = {concept_uid}
    if include_self:
        ancestors.append(concept_uid)
    current = parent_map.get(concept_uid)
    while current is not None and current not in visited:
        visited.add(current)
        ancestors.append(current)
        current = parent_map.get(current)
    return ancestors


def _walk_descendants(
    children_map: dict[str, list[str]],
    concept_uid: str,
    *,
    include_self: bool = True,
) -> list[str]:
    """基于预建子节点映射表广度优先收集后代概念标识列表（含环路防护）。"""
    descendants: list[str] = []
    visited: set[str] = {concept_uid}
    if include_self:
        descendants.append(concept_uid)
    queue: deque[str] = deque([concept_uid])
    while queue:
        current = queue.popleft()
        for child_uid in children_map.get(current, ()):
            if child_uid in visited:
                continue
            visited.add(child_uid)
            descendants.append(child_uid)
            queue.append(child_uid)
    return descendants


@dataclass(frozen=True, slots=True)
class ConceptHierarchyIndex:
    """预编译概念层级父子索引，支持单批内 O(深度)/O(子树) 复用查询。"""

    parent_map: dict[str, str | None]
    children_map: dict[str, list[str]]

    def get_ancestor_uids(self, concept_uid: str, *, include_self: bool = True) -> list[str]:
        """返回指定概念的祖先标识列表。"""
        return _walk_ancestors(self.parent_map, concept_uid, include_self=include_self)

    def get_descendant_uids(self, concept_uid: str, *, include_self: bool = True) -> list[str]:
        """返回指定概念的后代标识列表。"""
        return _walk_descendants(self.children_map, concept_uid, include_self=include_self)

    def resolve_closure(self, seed_uids: Sequence[str], *, direction: str = "both") -> list[str]:
        """基于预建父子映射计算种子集合的传递闭包。"""
        if direction not in _VALID_CLOSURE_DIRECTIONS:
            raise CustomException(
                status_code=400,
                detail=f"不支持的概念闭包扩展方向: {direction!r}，允许值: {sorted(_VALID_CLOSURE_DIRECTIONS)}",
                custom_code=40051,
            )

        closure: list[str] = []
        seen: set[str] = set()
        want_ancestors = direction in ("ancestors", "both")
        want_descendants = direction in ("descendants", "both")

        def _append_unique(uid: str) -> None:
            if uid not in seen:
                seen.add(uid)
                closure.append(uid)

        for seed_uid in seed_uids:
            if not seed_uid:
                continue
            _append_unique(seed_uid)
            if want_ancestors:
                for ancestor_uid in _walk_ancestors(self.parent_map, seed_uid, include_self=False):
                    _append_unique(ancestor_uid)
            if want_descendants:
                for descendant_uid in _walk_descendants(self.children_map, seed_uid, include_self=False):
                    _append_unique(descendant_uid)

        return closure


def build_concept_hierarchy_index(nodes: Sequence[ConceptNode]) -> ConceptHierarchyIndex:
    """一次性构建可复用的概念层级父子索引。"""
    return ConceptHierarchyIndex(
        parent_map=_build_parent_map(nodes),
        children_map=_build_children_map(nodes),
    )


def validate_concept_hierarchy_acyclic(
    nodes: Sequence[ConceptNode],
    *,
    candidate_uid: str | None = None,
    candidate_parent_uid: str | None = None,
) -> None:
    """校验受控概念层级（is_a / part_of）不存在自环或有向环。

    当传入 ``candidate_uid`` 与 ``candidate_parent_uid`` 时，会在校验前模拟应用该候选父级变更，
    用于拦截新增或修改父节点操作引入的循环依赖。

    Args:
        nodes: 当前作用域内的全部受控概念节点序列。
        candidate_uid: 可选待新增或待变更父级的概念唯一标识。
        candidate_parent_uid: 可选候选父概念唯一标识；为 ``None`` 表示置为根节点。

    Raises:
        CustomException: 检测到自环或任意长度有向环时抛出 400（``custom_code=40051``）。
    """
    parent_map = _build_parent_map(nodes)

    if candidate_uid is not None:
        if candidate_parent_uid is not None and candidate_uid == candidate_parent_uid:
            raise CustomException(
                status_code=400,
                detail=f"概念层级不允许自环依赖: {candidate_uid} -> {candidate_parent_uid}",
                custom_code=40051,
            )
        parent_map[candidate_uid] = candidate_parent_uid

    verified_acyclic: set[str] = set()
    for start_uid in parent_map:
        if start_uid in verified_acyclic:
            continue

        path: list[str] = []
        visited_in_path: set[str] = set()
        current: str | None = start_uid

        while current is not None:
            if current in verified_acyclic:
                break
            if current in visited_in_path:
                cycle_start = path.index(current)
                cycle_chain = " -> ".join([*path[cycle_start:], current])
                raise CustomException(
                    status_code=400,
                    detail=f"概念层级存在循环依赖: {cycle_chain}",
                    custom_code=40051,
                )
            visited_in_path.add(current)
            path.append(current)
            current = parent_map.get(current)

        verified_acyclic.update(visited_in_path)


def get_ancestor_uids(
    nodes: Sequence[ConceptNode],
    concept_uid: str,
    *,
    include_self: bool = True,
) -> list[str]:
    """按自底向上顺序返回指定概念的全部祖先概念标识列表（含环路安全防护）。

    Args:
        nodes: 当前作用域内的概念节点序列。
        concept_uid: 起始查询概念唯一标识。
        include_self: 是否将 ``concept_uid`` 本身包含在结果首位。

    Returns:
        去重且保序的祖先概念唯一标识列表。
    """
    parent_map = _build_parent_map(nodes)
    return _walk_ancestors(parent_map, concept_uid, include_self=include_self)


def get_descendant_uids(
    nodes: Sequence[ConceptNode],
    concept_uid: str,
    *,
    include_self: bool = True,
) -> list[str]:
    """按广度优先顺序返回指定概念的全部后代概念标识列表（含环路安全防护）。

    Args:
        nodes: 当前作用域内的概念节点序列。
        concept_uid: 起始查询概念唯一标识。
        include_self: 是否将 ``concept_uid`` 本身包含在结果首位。

    Returns:
        去重且保序的后代概念唯一标识列表。
    """
    children_map = _build_children_map(nodes)
    return _walk_descendants(children_map, concept_uid, include_self=include_self)


def resolve_concept_closure(
    nodes: Sequence[ConceptNode],
    seed_uids: Sequence[str],
    *,
    direction: str = "both",
) -> list[str]:
    """根据给定种子概念集合与扩展方向计算去重保序的层级传递闭包。

    Args:
        nodes: 当前作用域内的概念节点序列。
        seed_uids: 种子概念唯一标识列表。
        direction: 闭包扩展方向，支持 ``ancestors``、``descendants``、``both``、``self``。

    Returns:
        去重且顺序稳定的扩展后概念唯一标识列表。

    Raises:
        CustomException: 当 ``direction`` 不在允许取值集合内时抛出 400（``custom_code=40051``）。
    """
    if direction not in _VALID_CLOSURE_DIRECTIONS:
        raise CustomException(
            status_code=400,
            detail=f"不支持的概念闭包扩展方向: {direction!r}，允许值: {sorted(_VALID_CLOSURE_DIRECTIONS)}",
            custom_code=40051,
        )

    want_ancestors = direction in ("ancestors", "both")
    want_descendants = direction in ("descendants", "both")
    parent_map = _build_parent_map(nodes) if want_ancestors else {}
    children_map = _build_children_map(nodes) if want_descendants else {}

    closure: list[str] = []
    seen: set[str] = set()

    def _append_unique(uid: str) -> None:
        if uid not in seen:
            seen.add(uid)
            closure.append(uid)

    for seed_uid in seed_uids:
        if not seed_uid:
            continue
        _append_unique(seed_uid)
        if want_ancestors:
            for ancestor_uid in _walk_ancestors(parent_map, seed_uid, include_self=False):
                _append_unique(ancestor_uid)
        if want_descendants:
            for descendant_uid in _walk_descendants(children_map, seed_uid, include_self=False):
                _append_unique(descendant_uid)

    return closure


__all__ = [
    "VALID_HIERARCHY_RELATIONS",
    "ConceptHierarchyIndex",
    "ConceptNode",
    "build_concept_hierarchy_index",
    "get_ancestor_uids",
    "get_descendant_uids",
    "resolve_concept_closure",
    "validate_concept_hierarchy_acyclic",
]
