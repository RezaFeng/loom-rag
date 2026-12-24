# -*- coding: utf-8 -*-
# @Time    : 2026-12-25 03:20:00
# @Author  : yangyuexiong
# @File    : applicability.py
"""开放世界条款适用性判定引擎与多条款反例隔离求值器。"""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

_SUPPORTED_OPS: frozenset[str] = frozenset(
    {
        "eq",
        "ne",
        "gt",
        "gte",
        "lt",
        "lte",
        "in",
        "not_in",
        "contains",
    },
)


@dataclass(frozen=True, slots=True)
class ClauseApplicabilityRule:
    """单条规范条款的开放世界适用性判定规则。"""

    clause_id: str
    all_of: list[dict[str, Any]] = field(default_factory=list)
    any_of: list[dict[str, Any]] = field(default_factory=list)
    except_if: list[dict[str, Any]] = field(default_factory=list)
    conclusion: str | None = None


@dataclass(frozen=True, slots=True)
class ApplicabilityOutcome:
    """单条规范条款的适用性判定结果及可解释证据。"""

    clause_id: str
    status: str
    matched_conditions: list[dict[str, Any]]
    failed_conditions: list[dict[str, Any]]
    missing_slots: list[str]
    excluded_by: list[dict[str, Any]]
    conclusion: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """序列化为可 JSON 传输的条款判定结果字典。"""
        return {
            "clause_id": self.clause_id,
            "status": self.status,
            "matched_conditions": list(self.matched_conditions),
            "failed_conditions": list(self.failed_conditions),
            "missing_slots": list(self.missing_slots),
            "excluded_by": list(self.excluded_by),
            "conclusion": self.conclusion,
        }


def _coerce_rule(rule: ClauseApplicabilityRule | Mapping[str, Any]) -> ClauseApplicabilityRule:
    """将规则数据类或原始字典统一规范化为 ``ClauseApplicabilityRule``。"""
    if isinstance(rule, ClauseApplicabilityRule):
        return rule
    clause_id = str(rule.get("clause_id") or rule.get("id") or "")
    all_of = [dict(cond) for cond in (rule.get("all_of") or []) if isinstance(cond, Mapping)]
    any_of = [dict(cond) for cond in (rule.get("any_of") or []) if isinstance(cond, Mapping)]
    except_if = [dict(cond) for cond in (rule.get("except_if") or []) if isinstance(cond, Mapping)]
    raw_conclusion = rule.get("conclusion")
    conclusion = str(raw_conclusion) if raw_conclusion is not None else None
    return ClauseApplicabilityRule(
        clause_id=clause_id,
        all_of=all_of,
        any_of=any_of,
        except_if=except_if,
        conclusion=conclusion,
    )


def _safe_equals(left: Any, right: Any) -> bool:
    """执行布尔类型安全的相等性比较，防止 True == 1 误判。"""
    if isinstance(left, bool) is not isinstance(right, bool):
        return False
    return bool(left == right)


def _safe_compare_order(left: Any, right: Any, op: str) -> bool:
    """执行类型安全的序比较（gt/gte/lt/lte），不兼容类型返回 False。"""
    if isinstance(left, bool) or isinstance(right, bool):
        return False
    if isinstance(left, (int, float)) and isinstance(right, (int, float)):
        lhs = float(left)
        rhs = float(right)
        if op == "gt":
            return lhs > rhs
        if op == "gte":
            return lhs >= rhs
        if op == "lt":
            return lhs < rhs
        return lhs <= rhs
    if isinstance(left, str) and isinstance(right, str):
        if op == "gt":
            return left > right
        if op == "gte":
            return left >= right
        if op == "lt":
            return left < right
        return left <= right
    return False


def _evaluate_condition(
    condition: Mapping[str, Any],
    facts: Mapping[str, Any],
) -> tuple[bool | None, str | None]:
    """按开放世界语义求值单条原子条件。

    Returns:
        ``(result, missing_slot)`` 二元组：
        - ``result is True`` 表示事实满足该条件；
        - ``result is False`` 表示已知事实与该条件冲突；
        - ``result is None`` 表示所需事实槽位缺失（开放世界未知态），同时返回缺失槽位名。
    """
    field_name = str(condition.get("field") or "").strip()
    if not field_name:
        return (False, None)

    if field_name not in facts or facts[field_name] is None:
        return (None, field_name)

    raw_fact = facts[field_name]
    actual_val: Any = raw_fact
    actual_unit: str | None = None
    if isinstance(raw_fact, Mapping) and "value" in raw_fact:
        actual_val = raw_fact.get("value")
        raw_u = raw_fact.get("unit")
        actual_unit = str(raw_u).strip() if raw_u is not None else None
        if actual_val is None:
            return (None, field_name)

    op = str(condition.get("op") or "eq").strip().lower()
    expected_val = condition.get("value")
    expected_unit_raw = condition.get("unit")
    expected_unit = str(expected_unit_raw).strip() if expected_unit_raw is not None else None

    if expected_unit is not None and actual_unit is not None and actual_unit != expected_unit:
        return (op == "ne", None)

    if op not in _SUPPORTED_OPS:
        return (False, None)

    if op == "eq":
        return (_safe_equals(actual_val, expected_val), None)
    if op == "ne":
        return (not _safe_equals(actual_val, expected_val), None)
    if op in ("gt", "gte", "lt", "lte"):
        return (_safe_compare_order(actual_val, expected_val, op), None)
    if op == "in":
        if isinstance(expected_val, (list, tuple, set, frozenset)):
            return (any(_safe_equals(actual_val, item) for item in expected_val), None)
        return (_safe_equals(actual_val, expected_val), None)
    if op == "not_in":
        if isinstance(expected_val, (list, tuple, set, frozenset)):
            return (not any(_safe_equals(actual_val, item) for item in expected_val), None)
        return (not _safe_equals(actual_val, expected_val), None)
    # op == "contains"
    if isinstance(actual_val, str):
        return (expected_val is not None and str(expected_val) in actual_val, None)
    if isinstance(actual_val, (list, tuple, set, frozenset)):
        return (any(_safe_equals(item, expected_val) for item in actual_val), None)
    return (False, None)


def _dedup_ordered(items: Sequence[str]) -> list[str]:
    """保持原始顺序对字符串序列去重。"""
    result: list[str] = []
    seen: set[str] = set()
    for item in items:
        if item and item not in seen:
            seen.add(item)
            result.append(item)
    return result


def evaluate_clause_applicability(
    rule: ClauseApplicabilityRule | Mapping[str, Any],
    facts: Mapping[str, Any],
) -> ApplicabilityOutcome:
    """基于开放世界假设判定单条规范条款在给定事实集合下的适用性状态。

    判定优先级严格遵循：
    1. 显式例外 ``except_if`` 命中 -> ``excluded``；
    2. 已知必要条件 ``all_of`` 冲突，或非空 ``any_of`` 全部冲突 -> ``mismatched``；
    3. 任一必要条件、未满足的 ``any_of`` 或例外槽位信息缺失 -> ``pending_confirmation``；
    4. 全部必要条件满足且例外均明确不成立 -> ``applicable``。

    Args:
        rule: 单条条款适用性规则（``ClauseApplicabilityRule`` 或等结构字典）。
        facts: 查询方提供的已知事实键值对映射。

    Returns:
        包含状态、命中/冲突条件、缺失槽位、命中例外及条款结论的 ``ApplicabilityOutcome``。
    """
    normalized_rule = _coerce_rule(rule)

    matched_conditions: list[dict[str, Any]] = []
    failed_conditions: list[dict[str, Any]] = []
    missing_slots: list[str] = []
    excluded_by: list[dict[str, Any]] = []

    except_missing_slots: list[str] = []
    for cond in normalized_rule.except_if:
        cond_copy = dict(cond)
        outcome, missing = _evaluate_condition(cond_copy, facts)
        if outcome is True:
            excluded_by.append(cond_copy)
        elif outcome is None and missing is not None:
            except_missing_slots.append(missing)

    all_of_has_failure = False
    all_of_missing_slots: list[str] = []
    for cond in normalized_rule.all_of:
        cond_copy = dict(cond)
        outcome, missing = _evaluate_condition(cond_copy, facts)
        if outcome is True:
            matched_conditions.append(cond_copy)
        elif outcome is False:
            failed_conditions.append(cond_copy)
            all_of_has_failure = True
        elif missing is not None:
            all_of_missing_slots.append(missing)

    any_of_satisfied = len(normalized_rule.any_of) == 0
    any_of_has_missing = False
    any_of_missing_slots: list[str] = []
    any_of_failed: list[dict[str, Any]] = []
    for cond in normalized_rule.any_of:
        cond_copy = dict(cond)
        outcome, missing = _evaluate_condition(cond_copy, facts)
        if outcome is True:
            matched_conditions.append(cond_copy)
            any_of_satisfied = True
        elif outcome is False:
            any_of_failed.append(cond_copy)
        elif missing is not None:
            any_of_has_missing = True
            any_of_missing_slots.append(missing)

    if not any_of_satisfied:
        failed_conditions.extend(any_of_failed)

    missing_slots.extend(all_of_missing_slots)
    if not any_of_satisfied:
        missing_slots.extend(any_of_missing_slots)
    missing_slots.extend(except_missing_slots)
    deduped_missing = _dedup_ordered(missing_slots)

    if excluded_by:
        status = "excluded"
    elif all_of_has_failure or (len(normalized_rule.any_of) > 0 and not any_of_satisfied and not any_of_has_missing):
        status = "mismatched"
    elif all_of_missing_slots or (len(normalized_rule.any_of) > 0 and not any_of_satisfied) or except_missing_slots:
        status = "pending_confirmation"
    else:
        status = "applicable"

    return ApplicabilityOutcome(
        clause_id=normalized_rule.clause_id,
        status=status,
        matched_conditions=matched_conditions,
        failed_conditions=failed_conditions,
        missing_slots=deduped_missing,
        excluded_by=excluded_by,
        conclusion=normalized_rule.conclusion,
    )


def evaluate_clauses_with_isolation(
    rules: Sequence[ClauseApplicabilityRule | Mapping[str, Any]],
    facts: Mapping[str, Any],
) -> dict[str, Any]:
    """独立判定多条条款的适用性，保证反例隔离并检测适用结论冲突。

    每条规则严格独立求值：条款 A 命中例外排除或必要条件不匹配，绝不会污染或连带否定
    同段落/同集合中的兄弟条款 B。当两条及以上 ``applicable`` 条款给出互不相同的非空
    ``conclusion`` 时，标记为 ``conflict`` 并在 ``conflicts`` 中列出冲突来源。

    Args:
        rules: 待判定的条款规则序列。
        facts: 查询方提供的已知事实键值对映射。

    Returns:
        包含逐条判定结果、聚合状态、分类条款列表、缺失槽位与冲突明细的标准化字典。
    """
    raw_outcomes = [evaluate_clause_applicability(rule, facts) for rule in rules]

    applicable_with_conclusion = [
        outcome for outcome in raw_outcomes if outcome.status == "applicable" and outcome.conclusion is not None and outcome.conclusion.strip()
    ]
    distinct_conclusions: list[str] = []
    seen_conclusions: set[str] = set()
    for outcome in applicable_with_conclusion:
        normalized_conclusion = (outcome.conclusion or "").strip()
        if normalized_conclusion not in seen_conclusions:
            seen_conclusions.add(normalized_conclusion)
            distinct_conclusions.append(normalized_conclusion)

    conflicts: list[dict[str, Any]] = []
    conflicting_clause_ids: set[str] = set()
    if len(distinct_conclusions) > 1:
        conflicting_ids = [outcome.clause_id for outcome in applicable_with_conclusion]
        conflicting_clause_ids.update(conflicting_ids)
        conflicts.append(
            {
                "clause_ids": conflicting_ids,
                "conclusions": distinct_conclusions,
                "reason": "多条同时适用的条款产生相互矛盾的结论",
            },
        )

    final_outcomes: list[ApplicabilityOutcome] = []
    for outcome in raw_outcomes:
        if outcome.clause_id in conflicting_clause_ids and outcome.status == "applicable":
            final_outcomes.append(
                ApplicabilityOutcome(
                    clause_id=outcome.clause_id,
                    status="conflict",
                    matched_conditions=list(outcome.matched_conditions),
                    failed_conditions=list(outcome.failed_conditions),
                    missing_slots=list(outcome.missing_slots),
                    excluded_by=list(outcome.excluded_by),
                    conclusion=outcome.conclusion,
                ),
            )
        else:
            final_outcomes.append(outcome)

    applicable_clause_ids = [item.clause_id for item in final_outcomes if item.status == "applicable"]
    excluded_clause_ids = [item.clause_id for item in final_outcomes if item.status == "excluded"]
    mismatched_clause_ids = [item.clause_id for item in final_outcomes if item.status == "mismatched"]
    pending_clause_ids = [item.clause_id for item in final_outcomes if item.status == "pending_confirmation"]
    conflict_clause_ids = [item.clause_id for item in final_outcomes if item.status == "conflict"]

    pending_missing_slots: list[str] = []
    for item in final_outcomes:
        if item.status == "pending_confirmation":
            pending_missing_slots.extend(item.missing_slots)
    missing_slots = _dedup_ordered(pending_missing_slots)

    if conflicts:
        overall_status = "conflict"
    elif applicable_clause_ids:
        overall_status = "applicable"
    elif pending_clause_ids:
        overall_status = "pending_confirmation"
    elif excluded_clause_ids:
        overall_status = "excluded"
    elif mismatched_clause_ids:
        overall_status = "mismatched"
    else:
        overall_status = "applicable"

    return {
        "outcomes": [item.to_dict() for item in final_outcomes],
        "overall_status": overall_status,
        "applicable_clause_ids": applicable_clause_ids,
        "excluded_clause_ids": excluded_clause_ids,
        "mismatched_clause_ids": mismatched_clause_ids,
        "pending_clause_ids": pending_clause_ids,
        "conflict_clause_ids": conflict_clause_ids,
        "missing_slots": missing_slots,
        "conflicts": conflicts,
    }


__all__ = [
    "ApplicabilityOutcome",
    "ClauseApplicabilityRule",
    "evaluate_clause_applicability",
    "evaluate_clauses_with_isolation",
]
