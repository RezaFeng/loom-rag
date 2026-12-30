# -*- coding: utf-8 -*-
# @Time    : 2026-12-27 02:20:00
# @Author  : yangyuexiong
# @File    : ast_evaluator.py
"""纯 Python AST 白名单受限表达式三值求值器（零 eval、零 LLM、开放世界 UNKNOWN 语义）。"""

from __future__ import annotations

import ast
import re
from collections.abc import Mapping
from dataclasses import dataclass
from functools import lru_cache
from typing import Any

# 允许的 AST 节点白名单：严格禁止 Call / Attribute / Lambda / Comprehension / Import 等危险节点。
_ALLOWED_AST_NODES: tuple[type[ast.AST], ...] = (
    ast.Expression,
    ast.BoolOp,
    ast.And,
    ast.Or,
    ast.UnaryOp,
    ast.Not,
    ast.UAdd,
    ast.USub,
    ast.BinOp,
    ast.Add,
    ast.Sub,
    ast.Mult,
    ast.Div,
    ast.Mod,
    ast.Compare,
    ast.Eq,
    ast.NotEq,
    ast.Lt,
    ast.LtE,
    ast.Gt,
    ast.GtE,
    ast.In,
    ast.NotIn,
    ast.Constant,
    ast.Name,
    ast.Load,
    ast.List,
    ast.Tuple,
    ast.Set,
    ast.Subscript,
)

# 计量单位归一化换算表：(规范量纲, 换算倍率)
_UNIT_FACTORS: dict[str, tuple[str, float]] = {
    "v": ("voltage", 1.0),
    "kv": ("voltage", 1000.0),
    "mv": ("voltage", 1_000_000.0),
    "w": ("power", 1.0),
    "kw": ("power", 1000.0),
    "mw": ("power", 1_000_000.0),
    "元": ("currency", 1.0),
    "千元": ("currency", 1_000.0),
    "万元": ("currency", 10_000.0),
    "亿元": ("currency", 100_000_000.0),
    "cny": ("currency", 1.0),
    "小时": ("duration_hour", 1.0),
    "h": ("duration_hour", 1.0),
    "天": ("duration_hour", 24.0),
    "日": ("duration_hour", 24.0),
    "d": ("duration_hour", 24.0),
    "月": ("duration_hour", 720.0),
}

_QUANTITY_PATTERN = re.compile(r"^\s*([+-]?\d+(?:\.\d+)?)\s*([A-Za-z\u4e00-\u9fff]+)\s*$")
_MAX_AST_NODES: int = 128
_MAX_AST_DEPTH: int = 24
_MAX_COLLECTION_LEN: int = 1024
_MAX_STRING_LEN: int = 4096


class _AstEvalRuntimeError(Exception):
    """安全 AST 求值运行期异常（如除零、非法运算或资源超限），区别于开放世界缺槽位。"""


def _is_number(value: Any) -> bool:
    """判断值是否为非布尔数值（int / float）。"""
    return isinstance(value, (int, float)) and not isinstance(value, bool)


class _UnknownSentinel:
    """开放世界三值逻辑中的未知哨兵值。"""

    def __repr__(self) -> str:
        return "UNKNOWN"


UNKNOWN = _UnknownSentinel()


@dataclass(frozen=True, slots=True)
class AstEvalResult:
    """AST 表达式三值求值结果快照。"""

    value: bool | None
    missing_slots: tuple[str, ...]
    expression: str
    error: str | None = None

    @property
    def is_true(self) -> bool:
        """结果是否确定为真。"""
        return self.value is True

    @property
    def is_false(self) -> bool:
        """结果是否确定为假。"""
        return self.value is False

    @property
    def is_unknown(self) -> bool:
        """结果是否因缺失槽位而处于未知态。"""
        return self.value is None


def normalize_unit_value(value: Any) -> tuple[str | None, Any]:
    """将带单位数值（字符串如 ``'10万元'`` 或 ``{'value': 10, 'unit': '万元'}``）归一化至基础量纲。"""
    if isinstance(value, Mapping) and "value" in value and "unit" in value:
        raw_num = value.get("value")
        raw_unit = str(value.get("unit") or "").strip().lower()
        if isinstance(raw_num, (int, float)) and not isinstance(raw_num, bool) and raw_unit in _UNIT_FACTORS:
            dim, factor = _UNIT_FACTORS[raw_unit]
            return (dim, float(raw_num) * factor)
    if isinstance(value, str):
        match = _QUANTITY_PATTERN.match(value)
        if match is not None:
            num_str, unit_str = match.group(1), match.group(2).lower()
            if unit_str in _UNIT_FACTORS:
                dim, factor = _UNIT_FACTORS[unit_str]
                return (dim, float(num_str) * factor)
    return (None, value)


@lru_cache(maxsize=4096)
def _compile_validated_ast(cleaned: str) -> tuple[ast.Expression | None, tuple[str, ...], str | None]:
    """一次解析并静态校验安全 AST 表达式并提取保序槽位元组，结果按表达式文本 LRU 缓存。"""
    if not cleaned:
        return (None, (), "表达式不能为空")
    if len(cleaned) > 2000:
        return (None, (), "表达式长度超过 2000 字符上限")
    try:
        tree = ast.parse(cleaned, mode="eval")
    except SyntaxError as exc:
        return (None, (), f"表达式语法错误: {exc.msg}")
    except (RecursionError, MemoryError):
        return (None, (), "表达式嵌套层级过深或复杂度超限")

    stack: list[tuple[ast.AST, int]] = [(tree, 0)]
    node_count = 0
    while stack:
        node, depth = stack.pop()
        node_count += 1
        if node_count > _MAX_AST_NODES:
            return (None, (), f"表达式 AST 节点数超过 {_MAX_AST_NODES} 上限")
        if depth > _MAX_AST_DEPTH:
            return (None, (), f"表达式嵌套深度超过 {_MAX_AST_DEPTH} 上限")
        if not isinstance(node, _ALLOWED_AST_NODES):
            return (None, (), f"表达式包含白名单之外的非法语法节点: {type(node).__name__}")
        if isinstance(node, ast.Name) and node.id.startswith("__"):
            return (None, (), f"表达式禁止引用双下划线保留标识符: {node.id}")
        if isinstance(node, ast.Constant) and isinstance(node.value, str) and len(node.value) > _MAX_STRING_LEN:
            return (None, (), f"表达式字符串常量长度超过 {_MAX_STRING_LEN} 上限")
        if isinstance(node, (ast.List, ast.Tuple, ast.Set)) and len(node.elts) > _MAX_COLLECTION_LEN:
            return (None, (), f"表达式字面量容器元素数超过 {_MAX_COLLECTION_LEN} 上限")
        stack.extend((child, depth + 1) for child in ast.iter_child_nodes(node))

    slots: list[str] = []
    seen: set[str] = set()
    slot_stack: list[ast.AST] = [tree]
    while slot_stack:
        cur = slot_stack.pop()
        if isinstance(cur, ast.Name) and cur.id not in seen:
            seen.add(cur.id)
            slots.append(cur.id)
        children = list(ast.iter_child_nodes(cur))
        slot_stack.extend(reversed(children))
    return (tree, tuple(slots), None)


def validate_ast_expression(expression: str) -> tuple[bool, str | None]:
    """静态校验表达式是否严格落在安全 AST 白名单与复杂度边界内，拒绝函数调用、属性访问及深层嵌套 DoS。"""
    tree, _slots, err = _compile_validated_ast(expression.strip())
    return (tree is not None, err)


def extract_expression_slots(expression: str) -> list[str]:
    """按源码从左到右顺序提取安全 AST 表达式中引用的全部事实变量槽位名（保序去重）。"""
    tree, slots, _err = _compile_validated_ast(expression.strip())
    if tree is None:
        return []
    return list(slots)


def compare_unit_values(op_name: str, left: Any, right: Any) -> Any:
    """在支持单位归一的前提下直接执行 Python 比较运算（免字符串格式化与 AST 解析）。"""
    if left is UNKNOWN or right is UNKNOWN:
        return UNKNOWN

    left_dim, left_norm = normalize_unit_value(left)
    right_dim, right_norm = normalize_unit_value(right)
    if left_dim is not None and right_dim is not None and left_dim == right_dim:
        lhs, rhs = left_norm, right_norm
    else:
        lhs, rhs = left, right

    if op_name == "ne":
        return lhs != rhs
    if op_name == "in":
        if isinstance(rhs, (list, tuple, set, frozenset, str)):
            return lhs in rhs
        return False
    if op_name == "not_in":
        if isinstance(rhs, (list, tuple, set, frozenset, str)):
            return lhs not in rhs
        return True
    if op_name in ("lt", "lte", "gt", "gte"):
        try:
            if op_name == "lt":
                return bool(lhs < rhs)
            if op_name == "lte":
                return bool(lhs <= rhs)
            if op_name == "gt":
                return bool(lhs > rhs)
            return bool(lhs >= rhs)
        except TypeError:
            return False
    return lhs == rhs


def _compare_pair(op: ast.cmpop, left: Any, right: Any) -> Any:
    """在支持单位归一的前提下执行单步比较运算。"""
    if left is UNKNOWN or right is UNKNOWN:
        return UNKNOWN

    left_dim, left_norm = normalize_unit_value(left)
    right_dim, right_norm = normalize_unit_value(right)
    if left_dim is not None and right_dim is not None and left_dim == right_dim:
        lhs, rhs = left_norm, right_norm
    else:
        lhs, rhs = left, right

    if isinstance(op, ast.Eq):
        return lhs == rhs
    if isinstance(op, ast.NotEq):
        return lhs != rhs
    if isinstance(op, ast.In):
        if isinstance(rhs, (list, tuple, set, frozenset, str)):
            return lhs in rhs
        return False
    if isinstance(op, ast.NotIn):
        if isinstance(rhs, (list, tuple, set, frozenset, str)):
            return lhs not in rhs
        return True
    try:
        if isinstance(op, ast.Lt):
            return bool(lhs < rhs)
        if isinstance(op, ast.LtE):
            return bool(lhs <= rhs)
        if isinstance(op, ast.Gt):
            return bool(lhs > rhs)
        if isinstance(op, ast.GtE):
            return bool(lhs >= rhs)
    except TypeError:
        return False
    return False


def _eval_node(node: ast.AST, facts: Mapping[str, Any], missing: list[str]) -> Any:
    """递归执行白名单 AST 节点求值并收集缺失槽位。"""
    if isinstance(node, ast.Expression):
        return _eval_node(node.body, facts, missing)

    if isinstance(node, ast.Constant):
        return node.value

    if isinstance(node, ast.Name):
        if node.id not in facts or facts[node.id] is None:
            if node.id not in missing:
                missing.append(node.id)
            return UNKNOWN
        return facts[node.id]

    if isinstance(node, ast.List):
        items = [_eval_node(el, facts, missing) for el in node.elts]
        return UNKNOWN if any(item is UNKNOWN for item in items) else items

    if isinstance(node, ast.Tuple):
        items = [_eval_node(el, facts, missing) for el in node.elts]
        return UNKNOWN if any(item is UNKNOWN for item in items) else tuple(items)

    if isinstance(node, ast.Set):
        items = [_eval_node(el, facts, missing) for el in node.elts]
        return UNKNOWN if any(item is UNKNOWN for item in items) else set(items)

    if isinstance(node, ast.Subscript):
        container = _eval_node(node.value, facts, missing)
        key = _eval_node(node.slice, facts, missing)
        if container is UNKNOWN or key is UNKNOWN:
            return UNKNOWN
        if isinstance(container, Mapping):
            if key not in container or container[key] is None:
                if isinstance(node.value, ast.Name):
                    slot_ref = f"{node.value.id}.{key}"
                    if slot_ref not in missing:
                        missing.append(slot_ref)
                return UNKNOWN
            return container[key]
        try:
            return container[key]
        except (KeyError, IndexError, TypeError) as exc:
            raise _AstEvalRuntimeError(f"下标访问失败: {exc}") from exc

    if isinstance(node, ast.UnaryOp):
        operand = _eval_node(node.operand, facts, missing)
        if operand is UNKNOWN:
            return UNKNOWN
        if isinstance(node.op, ast.Not):
            return not bool(operand)
        if not _is_number(operand):
            raise _AstEvalRuntimeError(f"一元算术运算不支持非数值类型: {type(operand).__name__}")
        if isinstance(node.op, ast.UAdd):
            return +operand
        if isinstance(node.op, ast.USub):
            return -operand
        return UNKNOWN

    if isinstance(node, ast.BinOp):
        left = _eval_node(node.left, facts, missing)
        right = _eval_node(node.right, facts, missing)
        if left is UNKNOWN or right is UNKNOWN:
            return UNKNOWN
        if isinstance(node.op, ast.Mult):
            if not (_is_number(left) and _is_number(right)):
                raise _AstEvalRuntimeError("乘法运算仅允许数值操作数，禁止字符串或容器重复放大")
            return left * right
        if isinstance(node.op, ast.Add):
            if _is_number(left) and _is_number(right):
                return left + right
            if isinstance(left, str) and isinstance(right, str):
                if len(left) + len(right) > _MAX_STRING_LEN:
                    raise _AstEvalRuntimeError(f"字符串拼接结果超过 {_MAX_STRING_LEN} 字符上限")
                return left + right
            if isinstance(left, list) and isinstance(right, list):
                if len(left) + len(right) > _MAX_COLLECTION_LEN:
                    raise _AstEvalRuntimeError(f"列表拼接结果超过 {_MAX_COLLECTION_LEN} 元素上限")
                return left + right
            if isinstance(left, tuple) and isinstance(right, tuple):
                if len(left) + len(right) > _MAX_COLLECTION_LEN:
                    raise _AstEvalRuntimeError(f"元组拼接结果超过 {_MAX_COLLECTION_LEN} 元素上限")
                return left + right
            raise _AstEvalRuntimeError("加法运算操作数类型不兼容")
        if not (_is_number(left) and _is_number(right)):
            raise _AstEvalRuntimeError("算术运算仅允许数值操作数")
        if isinstance(node.op, ast.Sub):
            return left - right
        if isinstance(node.op, ast.Div):
            if right == 0:
                raise _AstEvalRuntimeError("表达式除法除数为零")
            return left / right
        if isinstance(node.op, ast.Mod):
            if right == 0:
                raise _AstEvalRuntimeError("表达式取模除数为零")
            return left % right
        return UNKNOWN

    if isinstance(node, ast.BoolOp):
        if isinstance(node.op, ast.And):
            saw_unknown = False
            for val_node in node.values:
                res = _eval_node(val_node, facts, missing)
                if res is UNKNOWN:
                    saw_unknown = True
                elif not bool(res):
                    return False
            return UNKNOWN if saw_unknown else True
        if isinstance(node.op, ast.Or):
            saw_unknown = False
            for val_node in node.values:
                res = _eval_node(val_node, facts, missing)
                if res is UNKNOWN:
                    saw_unknown = True
                elif bool(res):
                    return True
            return UNKNOWN if saw_unknown else False

    if isinstance(node, ast.Compare):
        left = _eval_node(node.left, facts, missing)
        saw_unknown = False
        for op, comparator in zip(node.ops, node.comparators, strict=True):
            right = _eval_node(comparator, facts, missing)
            cmp_res = _compare_pair(op, left, right)
            if cmp_res is UNKNOWN:
                saw_unknown = True
            elif not bool(cmp_res):
                return False
            left = right
        return UNKNOWN if saw_unknown else True

    return UNKNOWN


def evaluate_ast_expression(
    expression: str,
    facts: Mapping[str, Any],
) -> AstEvalResult:
    """在零 eval 沙箱中执行安全 AST 三值求值，返回 True / False / None(UNKNOWN) 及缺失槽位。"""
    cleaned = expression.strip()
    tree, _slots, err = _compile_validated_ast(cleaned)
    if tree is None:
        return AstEvalResult(value=None, missing_slots=(), expression=cleaned, error=err)

    missing: list[str] = []
    try:
        raw_value = _eval_node(tree, facts, missing)
    except _AstEvalRuntimeError as exc:
        return AstEvalResult(value=None, missing_slots=tuple(missing), expression=cleaned, error=str(exc))
    except RecursionError:
        return AstEvalResult(value=None, missing_slots=tuple(missing), expression=cleaned, error="表达式求值递归深度超限")
    if raw_value is UNKNOWN:
        return AstEvalResult(value=None, missing_slots=tuple(missing), expression=cleaned)
    return AstEvalResult(value=bool(raw_value), missing_slots=tuple(missing), expression=cleaned)


__all__ = [
    "UNKNOWN",
    "AstEvalResult",
    "compare_unit_values",
    "evaluate_ast_expression",
    "extract_expression_slots",
    "normalize_unit_value",
    "validate_ast_expression",
]
