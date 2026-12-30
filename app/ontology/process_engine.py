# -*- coding: utf-8 -*-
# @Time    : 2026-12-27 02:25:00
# @Author  : yangyuexiong
# @File    : process_engine.py
"""纯 Python 确定性流程与规则求值内核（零 LLM、毫秒级延迟、支持会签/子流程/效力层级/双出处冲突）。"""

from __future__ import annotations

import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from app.core.enums import OntologyReviewStatus, OntologyVerifyVerdict
from app.ontology.ast_evaluator import UNKNOWN, compare_unit_values, evaluate_ast_expression, extract_expression_slots

# 仅允许已上线生效档位参与求值：DRAFT / CANDIDATE / REJECTED / SUPERSEDED 严禁生效。
_ENFORCED_STATUSES = frozenset({OntologyReviewStatus.ENFORCED.value, OntologyReviewStatus.APPROVED.value})
_ADVISORY_STATUSES = frozenset({OntologyReviewStatus.ADVISORY.value})
_EVALUABLE_STATUSES = _ENFORCED_STATUSES | _ADVISORY_STATUSES


@dataclass(frozen=True, slots=True)
class ProcessSpec:
    """内存态业务流程规格快照。"""

    process_uid: str
    process_code: str
    name: str
    kb_id: str
    review_status: str
    stages: tuple[dict[str, Any], ...] = ()
    transitions: tuple[dict[str, Any], ...] = ()
    actor_roles: tuple[str, ...] = ()
    required_slots: tuple[str, ...] = ()
    sub_process_refs: tuple[str, ...] = ()
    source_doc_uid: str | None = None
    source_doc_version: int | None = None
    evidence_refs: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class ExecutableRuleSpec:
    """内存态可执行本体规则快照。"""

    rule_uid: str
    rule_code: str
    kb_id: str
    process_code: str | None
    doc_uid: str
    doc_version: int
    node_id: str | None
    subject_ref: str
    review_status: str
    precedence: int = 0
    overrides_rule_uid: str | None = None
    verdict_on_violation: str = OntologyVerifyVerdict.BLOCKED.value
    expression: str | None = None
    required_approval_roles: tuple[str, ...] = ()
    all_of: tuple[dict[str, Any], ...] = ()
    except_if: tuple[dict[str, Any], ...] = ()
    evidence_refs: tuple[str, ...] = ()
    is_inherited: bool = False
    action_scope: str | None = None
    stage_scope: str | None = None
    heading_path: str | None = None
    page_start: int | None = None


@dataclass(slots=True)
class ProcessVerifyResult:
    """确定性流程与规则校验结果。"""

    verdict: str
    enforcement_mode: str
    process_code: str
    next_stage: str | None = None
    required_approval_roles: list[str] = field(default_factory=list)
    missing_slots: list[str] = field(default_factory=list)
    advisory_warnings: list[dict[str, Any]] = field(default_factory=list)
    conflicts: list[dict[str, Any]] = field(default_factory=list)
    explain: list[dict[str, Any]] = field(default_factory=list)
    citations: list[dict[str, Any]] = field(default_factory=list)
    matched_rule_uids: list[str] = field(default_factory=list)
    latency_ms: float = 0.0


def _eval_condition_list(
    conditions: Sequence[Mapping[str, Any]],
    facts: Mapping[str, Any],
) -> tuple[bool | None, list[str]]:
    """对结构化条件列表执行三值求值，返回 (True/False/None, missing_slots)。"""
    if not conditions:
        return (True, [])
    missing: list[str] = []
    saw_unknown = False
    for cond in conditions:
        slot = str(cond.get("field") or cond.get("slot") or "").strip()
        op = str(cond.get("op") or "eq").strip().lower()
        expected = cond.get("value")
        if not slot:
            continue
        if slot not in facts or facts[slot] is None:
            if slot not in missing:
                missing.append(slot)
            saw_unknown = True
            continue
        if expected is None:
            saw_unknown = True
            continue
        actual = facts[slot]
        cmp_res = compare_unit_values(op, actual, expected)
        if cmp_res is UNKNOWN:
            saw_unknown = True
        elif not bool(cmp_res):
            return (False, missing)
    return (None if saw_unknown else True, missing)


def _eval_single_rule(
    rule: ExecutableRuleSpec,
    facts: Mapping[str, Any],
) -> tuple[str, list[str], str]:
    """求值单条规则，返回 (status: PASSED|VIOLATED|EXCEPTED|UNKNOWN, missing_slots, expr_display)。"""
    # 1. 先检查显式例外 except_if（任一例外成立则豁免）
    if rule.except_if:
        for exc_cond in rule.except_if:
            exc_val, _ = _eval_condition_list([exc_cond], facts)
            if exc_val is True:
                return ("EXCEPTED", [], rule.expression or "except_if_matched")

    # 2. 若配置了安全 AST 表达式，优先使用 AST 三值求值器
    if rule.expression and rule.expression.strip():
        ast_res = evaluate_ast_expression(rule.expression, facts)
        if ast_res.error:
            return ("UNKNOWN", list(ast_res.missing_slots), rule.expression)
        if ast_res.is_unknown:
            return ("UNKNOWN", list(ast_res.missing_slots), rule.expression)
        if ast_res.is_true:
            return ("PASSED", [], rule.expression)
        return ("VIOLATED", [], rule.expression)

    # 3. 否则退回到结构化 all_of 条件列表三值求值
    if rule.all_of:
        cond_val, missing = _eval_condition_list(rule.all_of, facts)
        if cond_val is None:
            return ("UNKNOWN", missing, str(list(rule.all_of)))
        return ("PASSED" if cond_val else "VIOLATED", [], str(list(rule.all_of)))

    return ("PASSED", [], "true")


def _find_matching_transition(
    process: ProcessSpec,
    *,
    current_stage: str | None,
    proposed_action: str,
) -> dict[str, Any] | None:
    """在流程图中查找匹配当前阶段与目标动作的流转边。"""
    action_norm = proposed_action.strip()
    stage_norm = (current_stage or "").strip()
    for edge in process.transitions:
        edge_action = str(edge.get("action") or "").strip()
        edge_from = str(edge.get("from_stage") or "").strip()
        if edge_action != action_norm:
            continue
        if not stage_norm or not edge_from or edge_from == stage_norm or edge_from == "*":
            return edge
    return None


def _collect_citation(
    citations: list[dict[str, Any]],
    seen_refs: set[str],
    *,
    doc_uid: str | None,
    doc_version: int | None,
    evidence_refs: Sequence[str],
    heading_path: str | None = None,
    page_start: int | None = None,
) -> list[str]:
    """登记规则或流程的原文出处引用并去重返回引用 ID 列表。"""
    ref_ids: list[str] = []
    raw_refs = list(evidence_refs) or ([f"doc:{doc_uid}"] if doc_uid else [])
    for raw_ref in raw_refs:
        cleaned = str(raw_ref).strip()
        if not cleaned:
            continue
        ref_ids.append(cleaned)
        if cleaned not in seen_refs and doc_uid:
            seen_refs.add(cleaned)
            citations.append(
                {
                    "ref_id": cleaned,
                    "doc_uid": doc_uid,
                    "doc_version": int(doc_version or 1),
                    "heading_path": heading_path or cleaned,
                    "page_start": int(page_start or 1),
                },
            )
    return ref_ids


def evaluate_process_verification(
    *,
    process: ProcessSpec,
    rules: Sequence[ExecutableRuleSpec],
    current_stage: str | None,
    proposed_action: str,
    actor_role: str | None,
    facts: Mapping[str, Any],
    sub_processes: Mapping[str, ProcessSpec] = (),  # type: ignore[assignment]
) -> ProcessVerifyResult:
    """纯 Python 确定性执行流程流转校验、多部门并行会签、子流程跳转与规则效力层级裁决。"""
    started = time.perf_counter()

    explain: list[dict[str, Any]] = []
    advisory_warnings: list[dict[str, Any]] = []
    conflicts: list[dict[str, Any]] = []
    missing_slots: list[str] = []
    required_approval_roles: list[str] = []
    citations: list[dict[str, Any]] = []
    seen_citation_refs: set[str] = set()
    matched_rule_uids: list[str] = []

    def _add_missing(slot: str) -> None:
        cleaned = slot.strip()
        if cleaned and cleaned not in missing_slots:
            missing_slots.append(cleaned)

    def _add_approval_role(role: str) -> None:
        cleaned = role.strip()
        if cleaned and cleaned not in required_approval_roles:
            required_approval_roles.append(cleaned)

    process_is_enforced = process.review_status in _ENFORCED_STATUSES

    if process.review_status not in _EVALUABLE_STATUSES:
        elapsed_ms = round((time.perf_counter() - started) * 1000.0, 3)
        return ProcessVerifyResult(
            verdict=OntologyVerifyVerdict.VERIFIED.value,
            enforcement_mode="INACTIVE",
            process_code=process.process_code,
            advisory_warnings=[
                {
                    "code": "PROCESS_NOT_PUBLISHED",
                    "message": f"流程 {process.process_code} 当前状态为 {process.review_status}，未发布生效",
                },
            ],
            latency_ms=elapsed_ms,
        )

    _collect_citation(
        citations,
        seen_citation_refs,
        doc_uid=process.source_doc_uid,
        doc_version=process.source_doc_version,
        evidence_refs=process.evidence_refs,
        heading_path=process.name,
    )

    hard_blocked = False
    needs_approval = False
    next_stage: str | None = None

    # 1. 校验流程流转边、执行角色与多部门并行会签（AND 前置）
    matched_edge = _find_matching_transition(
        process,
        current_stage=current_stage,
        proposed_action=proposed_action,
    )
    if matched_edge is None and process.transitions:
        explain.append(
            {
                "rule_id": f"process:{process.process_code}:transition",
                "precedence": "process_graph",
                "result": "VIOLATED",
                "expression": f"{current_stage or '*'} --({proposed_action})--> ?",
                "evidence_refs": list(process.evidence_refs),
                "message": f"当前阶段 {current_stage} 不允许执行动作 {proposed_action}",
            },
        )
        if process_is_enforced:
            hard_blocked = True
        else:
            advisory_warnings.append(
                {
                    "rule_id": f"process:{process.process_code}:transition",
                    "review_status": process.review_status,
                    "message": f"[ADVISORY] 当前阶段 {current_stage} 未定义动作 {proposed_action}",
                },
            )
    elif matched_edge is not None:
        next_stage = str(matched_edge.get("to_stage") or "").strip() or None
        edge_roles = [str(r).strip() for r in (matched_edge.get("actor_roles") or process.actor_roles) if str(r).strip()]
        if edge_roles and actor_role and actor_role.strip() not in edge_roles:
            explain.append(
                {
                    "rule_id": f"process:{process.process_code}:actor_role",
                    "precedence": "process_graph",
                    "result": "VIOLATED",
                    "expression": f"actor_role in {edge_roles}",
                    "evidence_refs": list(process.evidence_refs),
                },
            )
            if process_is_enforced:
                hard_blocked = True
            else:
                advisory_warnings.append(
                    {
                        "rule_id": f"process:{process.process_code}:actor_role",
                        "review_status": process.review_status,
                        "message": f"[ADVISORY] 角色 {actor_role} 不在允许列表 {edge_roles}",
                    },
                )

        # 检查审批角色要求
        for approver in matched_edge.get("required_approval_roles") or []:
            _add_approval_role(str(approver))
        if required_approval_roles and process_is_enforced:
            needs_approval = True

        # 检查多部门并行会签（AND 前置条件）与必填槽位
        countersign_slots = [str(s).strip() for s in (matched_edge.get("countersign_slots") or []) if str(s).strip()]
        edge_required_slots = [str(s).strip() for s in (matched_edge.get("required_slots") or []) if str(s).strip()]
        all_required = list(dict.fromkeys([*process.required_slots, *edge_required_slots, *countersign_slots]))

        for slot in all_required:
            if slot not in facts or facts[slot] is None:
                _add_missing(slot)

        for cs_slot in countersign_slots:
            if cs_slot in facts and facts[cs_slot] is not None and not bool(facts[cs_slot]):
                explain.append(
                    {
                        "rule_id": f"process:{process.process_code}:countersign:{cs_slot}",
                        "precedence": "process_countersign",
                        "result": "VIOLATED",
                        "expression": f"{cs_slot} == True",
                        "evidence_refs": list(process.evidence_refs),
                        "message": f"并行会签前置 {cs_slot} 未通过",
                    },
                )
                if process_is_enforced:
                    hard_blocked = True
                else:
                    advisory_warnings.append(
                        {
                            "rule_id": f"process:{process.process_code}:countersign:{cs_slot}",
                            "review_status": process.review_status,
                            "message": f"[ADVISORY] 并行会签前置 {cs_slot} 未通过",
                        },
                    )
            elif cs_slot in facts and bool(facts[cs_slot]):
                explain.append(
                    {
                        "rule_id": f"process:{process.process_code}:countersign:{cs_slot}",
                        "precedence": "process_countersign",
                        "result": "PASSED",
                        "expression": f"{cs_slot} == True",
                        "evidence_refs": list(process.evidence_refs),
                    },
                )

        # 检查跨文档子流程挂接（sub_process_ref）
        sub_refs = list(matched_edge.get("sub_process_refs") or [])
        if matched_edge.get("sub_process_ref"):
            sub_refs.append(str(matched_edge["sub_process_ref"]))
        for sub_ref in dict.fromkeys(str(r).strip() for r in [*sub_refs, *process.sub_process_refs] if str(r).strip()):
            sub_proc = sub_processes.get(sub_ref) if isinstance(sub_processes, Mapping) else None
            if sub_proc is None or sub_proc.review_status not in _EVALUABLE_STATUSES:
                continue
            _collect_citation(
                citations,
                seen_citation_refs,
                doc_uid=sub_proc.source_doc_uid,
                doc_version=sub_proc.source_doc_version,
                evidence_refs=sub_proc.evidence_refs,
                heading_path=sub_proc.name,
            )
            sub_missing = [slot for slot in sub_proc.required_slots if slot not in facts or facts[slot] is None]
            for slot in sub_missing:
                _add_missing(slot)
            sub_failed_slots = [slot for slot in sub_proc.required_slots if slot in facts and facts[slot] is False]
            sub_status = "UNKNOWN" if sub_missing else ("VIOLATED" if sub_failed_slots else "PASSED")
            explain.append(
                {
                    "rule_id": f"sub_process:{sub_proc.process_code}",
                    "precedence": "sub_process_ref",
                    "result": sub_status,
                    "expression": f"sub_process_ref({sub_proc.process_code})",
                    "evidence_refs": list(sub_proc.evidence_refs),
                    "sub_process_code": sub_proc.process_code,
                    "source_doc_uid": sub_proc.source_doc_uid,
                },
            )
            if sub_failed_slots and sub_proc.review_status in _ENFORCED_STATUSES:
                hard_blocked = True

    # 2. 过滤仅允许已上线（ENFORCED / ADVISORY）且匹配当前动作/阶段的规则（严禁未审核规则生效）
    candidate_rules: list[ExecutableRuleSpec] = []
    for rule in rules:
        if rule.review_status not in _EVALUABLE_STATUSES:
            continue
        if rule.action_scope and rule.action_scope != proposed_action:
            continue
        if rule.stage_scope and current_stage and rule.stage_scope != current_stage:
            continue
        candidate_rules.append(rule)

    # 3. 处理效力层级覆盖（overrides_rule_uid 与 部门细则高 precedence 覆盖集团总则）
    overridden_uids: set[str] = set()
    for rule in candidate_rules:
        if rule.overrides_rule_uid and rule.review_status in _ENFORCED_STATUSES:
            overridden_uids.add(rule.overrides_rule_uid)

    # 先求值所有候选规则
    evaluated_items: list[tuple[ExecutableRuleSpec, str, list[str], str]] = []
    for rule in sorted(candidate_rules, key=lambda r: (-int(r.precedence), r.is_inherited, r.rule_uid)):
        if rule.rule_uid in overridden_uids:
            explain.append(
                {
                    "rule_id": rule.rule_code or rule.rule_uid,
                    "rule_uid": rule.rule_uid,
                    "precedence": "inherited_base" if rule.is_inherited else "kb_specific",
                    "precedence_level": int(rule.precedence),
                    "result": "OVERRIDDEN",
                    "expression": rule.expression or "",
                    "evidence_refs": list(rule.evidence_refs),
                },
            )
            continue
        status, rule_missing, expr_display = _eval_single_rule(rule, facts)
        evaluated_items.append((rule, status, rule_missing, expr_display))

    def _compute_rule_slots(r: ExecutableRuleSpec) -> frozenset[str]:
        slots = set(extract_expression_slots(r.expression or ""))
        for cond in r.all_of:
            field_name = str(cond.get("field") or cond.get("slot") or "").strip()
            if field_name:
                slots.add(field_name)
        return frozenset(slots)

    # 检测同级矛盾（相同 precedence 且一方 PASSED 一方 VIOLATED，均属 ENFORCED）与跨级细则覆盖总则
    enforced_evals = [(r, st, ms, ex) for r, st, ms, ex in evaluated_items if r.review_status in _ENFORCED_STATUSES]
    slots_by_rule_uid: dict[str, frozenset[str]] = {r.rule_uid: _compute_rule_slots(r) for r, _st, _ms, _ex in enforced_evals}

    # 预建已通过强制规则的最高优先级索引（O(1) 判定高优先级专项细则覆盖低优先级总则）
    max_prec_by_override_uid: dict[str, int] = {}
    max_prec_by_subject_ref: dict[str, int] = {}
    max_prec_by_slot: dict[str, int] = {}
    for r, st, _, _ in enforced_evals:
        if st != "PASSED":
            continue
        r_prec = int(r.precedence)
        if r.overrides_rule_uid:
            prev = max_prec_by_override_uid.get(r.overrides_rule_uid)
            if prev is None or r_prec > prev:
                max_prec_by_override_uid[r.overrides_rule_uid] = r_prec
        if r.subject_ref:
            prev = max_prec_by_subject_ref.get(r.subject_ref)
            if prev is None or r_prec > prev:
                max_prec_by_subject_ref[r.subject_ref] = r_prec
        for slot in slots_by_rule_uid[r.rule_uid]:
            prev = max_prec_by_slot.get(slot)
            if prev is None or r_prec > prev:
                max_prec_by_slot[slot] = r_prec

    # 按 precedence 分组并使用槽位倒排索引检测同级冲突（同一动作下同级规则同时出现 PASSED 与 VIOLATED）
    by_prec: dict[int, list[tuple[ExecutableRuleSpec, str]]] = {}
    for r, st, _, _ in enforced_evals:
        if st in {"PASSED", "VIOLATED"}:
            by_prec.setdefault(int(r.precedence), []).append((r, st))

    for prec_level, group in by_prec.items():
        passed_rules = [r for r, st in group if st == "PASSED"]
        violated_rules = [r for r, st in group if st == "VIOLATED"]
        if passed_rules and violated_rules:
            violated_by_slot: dict[str, list[int]] = {}
            wildcard_violated: list[int] = []
            for vr_idx, vr in enumerate(violated_rules):
                vr_slots = slots_by_rule_uid[vr.rule_uid]
                if not vr_slots:
                    wildcard_violated.append(vr_idx)
                else:
                    for slot in vr_slots:
                        violated_by_slot.setdefault(slot, []).append(vr_idx)

            for pr in passed_rules:
                pr_slots = slots_by_rule_uid[pr.rule_uid]
                if not pr_slots:
                    matched_vr_indices: Sequence[int] = range(len(violated_rules))
                else:
                    matched_set: set[int] = set(wildcard_violated)
                    for slot in pr_slots:
                        slot_hits = violated_by_slot.get(slot)
                        if slot_hits:
                            matched_set.update(slot_hits)
                    if not matched_set:
                        continue
                    matched_vr_indices = sorted(matched_set)

                for vr_idx in matched_vr_indices:
                    vr = violated_rules[vr_idx]
                    conflicts.append(
                        {
                            "conflict_kind": "SAME_LEVEL_CONTRADICTION",
                            "precedence": prec_level,
                            "rules": [
                                {
                                    "rule_uid": pr.rule_uid,
                                    "rule_code": pr.rule_code,
                                    "result": "PASSED",
                                    "doc_uid": pr.doc_uid,
                                    "evidence_refs": list(pr.evidence_refs),
                                },
                                {
                                    "rule_uid": vr.rule_uid,
                                    "rule_code": vr.rule_code,
                                    "result": "VIOLATED",
                                    "doc_uid": vr.doc_uid,
                                    "evidence_refs": list(vr.evidence_refs),
                                },
                            ],
                        },
                    )

    # 汇总规则解释轨迹与最终裁决
    any_enforced_active = process_is_enforced
    for rule, status, rule_missing, expr_display in evaluated_items:
        is_enforced = rule.review_status in _ENFORCED_STATUSES
        if is_enforced:
            any_enforced_active = True

        # 专项细则（更高 precedence 且 PASSED，且共享槽位/同主题/显式 overrides_rule_uid）覆盖低优先级总则
        if is_enforced and status == "VIOLATED":
            cur_slots = slots_by_rule_uid[rule.rule_uid]
            rule_prec = int(rule.precedence)
            is_overridden_by_higher = (
                max_prec_by_override_uid.get(rule.rule_uid, rule_prec) > rule_prec
                or (bool(rule.subject_ref) and max_prec_by_subject_ref.get(rule.subject_ref, rule_prec) > rule_prec)
                or any(max_prec_by_slot.get(slot, rule_prec) > rule_prec for slot in cur_slots)
            )
            if is_overridden_by_higher:
                explain.append(
                    {
                        "rule_id": rule.rule_code or rule.rule_uid,
                        "rule_uid": rule.rule_uid,
                        "precedence": "inherited_base" if rule.is_inherited else "kb_specific",
                        "precedence_level": int(rule.precedence),
                        "result": "OVERRIDDEN_BY_HIGHER_PRECEDENCE",
                        "expression": expr_display,
                        "evidence_refs": list(rule.evidence_refs),
                    },
                )
                continue

        matched_rule_uids.append(rule.rule_uid)
        ref_ids = _collect_citation(
            citations,
            seen_citation_refs,
            doc_uid=rule.doc_uid,
            doc_version=rule.doc_version,
            evidence_refs=rule.evidence_refs,
            heading_path=rule.heading_path or rule.subject_ref,
            page_start=rule.page_start,
        )
        explain.append(
            {
                "rule_id": rule.rule_code or rule.rule_uid,
                "rule_uid": rule.rule_uid,
                "review_status": rule.review_status,
                "precedence": "inherited_base" if rule.is_inherited else "kb_specific",
                "precedence_level": int(rule.precedence),
                "result": status,
                "expression": expr_display,
                "evidence_refs": ref_ids,
            },
        )

        if not is_enforced:
            # ADVISORY 规则绝不硬阻断（PR11-AC02 / AC08 硬红线）
            if status in {"VIOLATED", "UNKNOWN"}:
                advisory_warnings.append(
                    {
                        "rule_id": rule.rule_code or rule.rule_uid,
                        "rule_uid": rule.rule_uid,
                        "review_status": rule.review_status,
                        "result": status,
                        "missing_slots": list(rule_missing),
                        "evidence_refs": ref_ids,
                        "message": f"[ADVISORY] 规则 {rule.rule_code or rule.rule_uid} 判定为 {status}（仅告警不阻断）",
                    },
                )
            continue

        if status == "UNKNOWN":
            if rule_missing:
                for slot in rule_missing:
                    _add_missing(slot)
            else:
                # fail-closed: ENFORCED 规则在不缺槽位的情况下返回 UNKNOWN（如除零、类型异常等求值错误）必须阻断，禁止静默放行 VERIFIED
                hard_blocked = True
        elif status == "VIOLATED":
            if rule.verdict_on_violation == OntologyVerifyVerdict.REQUIRES_APPROVAL.value:
                needs_approval = True
                for role in rule.required_approval_roles:
                    _add_approval_role(role)
            else:
                hard_blocked = True
        elif status == "PASSED" and rule.verdict_on_violation == OntologyVerifyVerdict.REQUIRES_APPROVAL.value and rule.required_approval_roles:
            needs_approval = True
            for role in rule.required_approval_roles:
                _add_approval_role(role)

    # 4. 计算最终机器裁决码（严格保证 ADVISORY 永不返回 BLOCKED）
    if hard_blocked:
        verdict = OntologyVerifyVerdict.BLOCKED.value
    elif missing_slots and any_enforced_active:
        verdict = OntologyVerifyVerdict.NEEDS_INPUT.value
    elif needs_approval:
        verdict = OntologyVerifyVerdict.REQUIRES_APPROVAL.value
    else:
        verdict = OntologyVerifyVerdict.VERIFIED.value

    enforcement_mode = OntologyReviewStatus.ENFORCED.value if any_enforced_active else OntologyReviewStatus.ADVISORY.value

    elapsed_ms = round((time.perf_counter() - started) * 1000.0, 3)
    return ProcessVerifyResult(
        verdict=verdict,
        enforcement_mode=enforcement_mode,
        process_code=process.process_code,
        next_stage=next_stage,
        required_approval_roles=required_approval_roles,
        missing_slots=missing_slots,
        advisory_warnings=advisory_warnings,
        conflicts=conflicts,
        explain=explain,
        citations=citations,
        matched_rule_uids=matched_rule_uids,
        latency_ms=elapsed_ms,
    )


__all__ = [
    "ExecutableRuleSpec",
    "ProcessSpec",
    "ProcessVerifyResult",
    "evaluate_process_verification",
]
