# -*- coding: utf-8 -*-
# @Time    : 2026-12-27 02:45:00
# @Author  : yangyuexiong
# @File    : test_pr11_executable_ontology.py
"""PR11 纯 Python 可执行本体核心引擎单测（AST 白名单三值求值、QualityGate、流程会签/子流程/冲突裁决）。"""

from __future__ import annotations

from app.core.enums import OntologyReviewStatus, OntologyVerifyVerdict
from app.ontology.ast_evaluator import (
    evaluate_ast_expression,
    extract_expression_slots,
    validate_ast_expression,
)
from app.ontology.process_engine import (
    ExecutableRuleSpec,
    ProcessSpec,
    evaluate_process_verification,
)
from app.ontology.quality_gate import (
    OntologyQualityGate,
    compute_negative_fingerprint,
    should_extract_ontology_from_content,
)


def test_ast_evaluator_whitelist_three_value_and_units() -> None:
    """验证 AST 白名单拒绝危险调用、支持 Kleene 三值求值与计量单位归一化。"""
    # 1. 安全白名单拒绝函数调用、属性访问、双下划线与 lambda
    for bad_expr in (
        "__import__('os').system('id')",
        "eval('1+1')",
        "amount.bit_length() > 2",
        "(lambda x: x)(1)",
        "[x for x in items]",
    ):
        ok, err = validate_ast_expression(bad_expr)
        assert not ok, f"危险表达式未被拦截: {bad_expr}"
        assert err

    # 2. 合法表达式与三值逻辑（缺参返回 UNKNOWN 且收集 missing_slots）
    expr = "days_since_change <= 30 and security_review_passed and audit_review_passed"
    assert extract_expression_slots(expr) == ["days_since_change", "security_review_passed", "audit_review_passed"]

    res_true = evaluate_ast_expression(
        expr,
        {"days_since_change": 18, "security_review_passed": True, "audit_review_passed": True},
    )
    assert res_true.is_true
    assert res_true.missing_slots == ()

    res_unknown = evaluate_ast_expression(expr, {"days_since_change": 18, "security_review_passed": True})
    assert res_unknown.is_unknown
    assert res_unknown.missing_slots == ("audit_review_passed",)

    # False and UNKNOWN -> False (短路为假)
    res_false = evaluate_ast_expression(expr, {"days_since_change": 45})
    assert res_false.is_false

    # 3. 计量单位归一化比较（万元 vs 元、天 vs 小时）
    assert evaluate_ast_expression("budget >= '10万元'", {"budget": "120000元"}).is_true
    assert evaluate_ast_expression("budget >= '10万元'", {"budget": "50000元"}).is_false
    assert evaluate_ast_expression("lead_time <= '2天'", {"lead_time": "36小时"}).is_true


def test_structural_prefilter_and_quality_gate_pr11_ac01() -> None:
    """PR11-AC01：验证普通通知跳过不耗算力，QualityGate 拦截无出处幻觉与拉黑负例并默认 ADVISORY。"""
    should_skip, skip_reason = should_extract_ontology_from_content(
        title="2026年清明节放假通知",
        chunk_texts=["各位同事：本周六至周一放假三天，请大家安排好假期行程。"],
    )
    assert not should_skip
    assert "skipped" in skip_reason

    should_run, run_reason = should_extract_ontology_from_content(
        title="重大架构变更风控SOP",
        chunk_texts=["8.2 重大架构变更后三十日内应当完成安全复核，未经审批不得发布。"],
    )
    assert should_run
    assert "normative" in run_reason

    blacklisted_fp = compute_negative_fingerprint("concept", "bad_noise:误抽噪声")
    gate = OntologyQualityGate()
    report = gate.validate(
        concepts=[
            {
                "concept_code": "valid_term",
                "canonical_label": "重大架构变更",
                "source_doc_uid": "doc-1",
                "evidence_refs": ["doc-1:v1:c1"],
                "review_status": OntologyReviewStatus.ENFORCED.value,  # 门禁必须强制降回 ADVISORY
            },
            {
                "concept_code": "hallucinated_term",
                "canonical_label": "无出处幻觉词",
                "source_doc_uid": "",
                "evidence_refs": [],
            },
            {
                "concept_code": "bad_noise",
                "canonical_label": "误抽噪声",
                "source_doc_uid": "doc-1",
                "evidence_refs": ["doc-1:v1:c2"],
            },
        ],
        rules=[
            {
                "rule_code": "valid_rule",
                "doc_uid": "doc-1",
                "expression_ast_json": {"expr": "days_since_change <= 30"},
                "evidence_refs_json": ["doc-1:v1:c1"],
            },
            {
                "rule_code": "ungrounded_rule",
                "doc_uid": "doc-1",
                "expression_ast_json": {"expr": "days_since_change <= 30"},
                "evidence_refs_json": [],
            },
        ],
        valid_doc_uids=frozenset({"doc-1"}),
        blacklisted_fingerprints=frozenset({blacklisted_fp}),
    )

    assert len(report.accepted_concepts) == 1
    assert report.accepted_concepts[0]["review_status"] == OntologyReviewStatus.ADVISORY.value
    assert len(report.accepted_rules) == 1
    assert report.accepted_rules[0]["review_status"] == OntologyReviewStatus.ADVISORY.value
    reasons = {r.item_code: r.reason for r in report.rejections}
    assert reasons["hallucinated_term"] == "ungrounded_missing_provenance"
    assert reasons["bad_noise"] == "blacklisted_negative_example"
    assert reasons["ungrounded_rule"] == "ungrounded_missing_provenance"


def test_process_engine_verdicts_advisory_countersign_subprocess_and_conflicts() -> None:
    """PR11-AC02/AC03/AC08：验证四种裁决、ADVISORY 永不阻断、未审核不生效、会签、子流程与同级双出处冲突。"""
    main_proc = ProcessSpec(
        process_uid="proc-1",
        process_code="arch_change_risk_review",
        name="重大架构变更风险复核流程",
        kb_id="kb-dept",
        review_status=OntologyReviewStatus.ENFORCED.value,
        stages=({"code": "risk_assessed"}, {"code": "committee_approved"}, {"code": "released"}),
        transitions=(
            {
                "from_stage": "risk_assessed",
                "action": "approve_release",
                "to_stage": "committee_approved",
                "countersign_slots": ["security_review_passed", "audit_review_passed"],
                "required_approval_roles": ["security_committee"],
                "sub_process_ref": "vendor_security_check",
            },
        ),
        required_slots=("days_since_change",),
        source_doc_uid="doc-main",
        evidence_refs=("c1",),
    )
    sub_proc = ProcessSpec(
        process_uid="proc-sub",
        process_code="vendor_security_check",
        name="跨文档第三方安全评估子流程",
        kb_id="kb-dept",
        review_status=OntologyReviewStatus.ENFORCED.value,
        required_slots=("vendor_scan_passed",),
        source_doc_uid="doc-sub",
        evidence_refs=("c_sub",),
    )

    # 1. ADVISORY 规则违例绝不返回 BLOCKED；CANDIDATE 未审核规则严禁生效
    advisory_proc = ProcessSpec(
        process_uid="proc-adv",
        process_code="adv_proc",
        name="影子流程",
        kb_id="kb-dept",
        review_status=OntologyReviewStatus.ADVISORY.value,
        transitions=({"from_stage": "init", "action": "go", "to_stage": "done"},),
        source_doc_uid="doc-main",
        evidence_refs=("c1",),
    )
    adv_rule = ExecutableRuleSpec(
        rule_uid="r-adv",
        rule_code="rule-adv",
        kb_id="kb-dept",
        process_code="adv_proc",
        doc_uid="doc-main",
        doc_version=1,
        node_id="n1",
        subject_ref="条款1",
        review_status=OntologyReviewStatus.ADVISORY.value,
        expression="amount <= 100",
        evidence_refs=("c1",),
    )
    draft_rule = ExecutableRuleSpec(
        rule_uid="r-draft",
        rule_code="rule-draft",
        kb_id="kb-dept",
        process_code="adv_proc",
        doc_uid="doc-main",
        doc_version=1,
        node_id="n2",
        subject_ref="未审核草案",
        review_status=OntologyReviewStatus.CANDIDATE.value,
        expression="amount <= 10",
        evidence_refs=("c2",),
    )
    adv_res = evaluate_process_verification(
        process=advisory_proc,
        rules=[adv_rule, draft_rule],
        current_stage="init",
        proposed_action="go",
        actor_role="ops",
        facts={"amount": 999},
    )
    assert adv_res.verdict == OntologyVerifyVerdict.VERIFIED.value
    assert adv_res.verdict != OntologyVerifyVerdict.BLOCKED.value
    assert len(adv_res.advisory_warnings) == 1
    assert "r-draft" not in adv_res.matched_rule_uids

    # 2. 缺参返回 NEEDS_INPUT（含子流程必填槽位）
    res_needs = evaluate_process_verification(
        process=main_proc,
        rules=[],
        current_stage="risk_assessed",
        proposed_action="approve_release",
        actor_role="release_manager",
        facts={"days_since_change": 10, "security_review_passed": True},
        sub_processes={"vendor_security_check": sub_proc},
    )
    assert res_needs.verdict == OntologyVerifyVerdict.NEEDS_INPUT.value
    assert "audit_review_passed" in res_needs.missing_slots
    assert "vendor_scan_passed" in res_needs.missing_slots

    # 3. 并行会签任缺/不通过一项返回 BLOCKED
    res_blocked = evaluate_process_verification(
        process=main_proc,
        rules=[],
        current_stage="risk_assessed",
        proposed_action="approve_release",
        actor_role="release_manager",
        facts={
            "days_since_change": 10,
            "security_review_passed": True,
            "audit_review_passed": False,
            "vendor_scan_passed": True,
        },
        sub_processes={"vendor_security_check": sub_proc},
    )
    assert res_blocked.verdict == OntologyVerifyVerdict.BLOCKED.value

    # 4. 部门细则（高 precedence=100）覆盖集团总则（低 precedence=10），满足条件后走 REQUIRES_APPROVAL
    group_general = ExecutableRuleSpec(
        rule_uid="r-group",
        rule_code="group-15d",
        kb_id="kb-group",
        process_code="arch_change_risk_review",
        doc_uid="doc-group",
        doc_version=1,
        node_id="g1",
        subject_ref="集团总则",
        review_status=OntologyReviewStatus.ENFORCED.value,
        precedence=10,
        expression="days_since_change <= 15",
        evidence_refs=("c_group",),
        is_inherited=True,
    )
    dept_specific = ExecutableRuleSpec(
        rule_uid="r-dept",
        rule_code="dept-30d",
        kb_id="kb-dept",
        process_code="arch_change_risk_review",
        doc_uid="doc-dept",
        doc_version=1,
        node_id="d1",
        subject_ref="部门细则",
        review_status=OntologyReviewStatus.ENFORCED.value,
        precedence=100,
        expression="days_since_change <= 30",
        evidence_refs=("c_dept",),
    )
    res_override = evaluate_process_verification(
        process=main_proc,
        rules=[group_general, dept_specific],
        current_stage="risk_assessed",
        proposed_action="approve_release",
        actor_role="release_manager",
        facts={
            "days_since_change": 20,
            "security_review_passed": True,
            "audit_review_passed": True,
            "vendor_scan_passed": True,
        },
        sub_processes={"vendor_security_check": sub_proc},
    )
    assert res_override.verdict == OntologyVerifyVerdict.REQUIRES_APPROVAL.value
    assert res_override.required_approval_roles == ["security_committee"]
    assert res_override.latency_ms < 20.0
    assert any(e.get("result") == "OVERRIDDEN_BY_HIGHER_PRECEDENCE" for e in res_override.explain)

    # 5. 同级矛盾显式报告双出处冲突
    peer_rule_a = ExecutableRuleSpec(
        rule_uid="r-peer-a",
        rule_code="peer-a",
        kb_id="kb-dept",
        process_code="arch_change_risk_review",
        doc_uid="doc-a",
        doc_version=1,
        node_id="a1",
        subject_ref="制度A",
        review_status=OntologyReviewStatus.ENFORCED.value,
        precedence=50,
        expression="days_since_change <= 30",
        evidence_refs=("c_a",),
    )
    peer_rule_b = ExecutableRuleSpec(
        rule_uid="r-peer-b",
        rule_code="peer-b",
        kb_id="kb-dept",
        process_code="arch_change_risk_review",
        doc_uid="doc-b",
        doc_version=1,
        node_id="b1",
        subject_ref="制度B",
        review_status=OntologyReviewStatus.ENFORCED.value,
        precedence=50,
        expression="days_since_change <= 10",
        evidence_refs=("c_b",),
    )
    res_conflict = evaluate_process_verification(
        process=main_proc,
        rules=[peer_rule_a, peer_rule_b],
        current_stage="risk_assessed",
        proposed_action="approve_release",
        actor_role="release_manager",
        facts={
            "days_since_change": 20,
            "security_review_passed": True,
            "audit_review_passed": True,
            "vendor_scan_passed": True,
        },
        sub_processes={"vendor_security_check": sub_proc},
    )
    assert res_conflict.conflicts
    assert res_conflict.conflicts[0]["conflict_kind"] == "SAME_LEVEL_CONTRADICTION"
    conflict_docs = {item["doc_uid"] for item in res_conflict.conflicts[0]["rules"]}
    assert conflict_docs == {"doc-a", "doc-b"}

    # 6. PR11-DOM-001 回归反例：高优先级 PASSED 规则涉及无关槽位（safety_check）时，严禁静默压制低优先级违规规则（amount）
    unrelated_high = ExecutableRuleSpec(
        rule_uid="r-safety-high",
        rule_code="dept-safety-check",
        kb_id="kb-dept",
        process_code="arch_change_risk_review",
        doc_uid="doc-dept",
        doc_version=1,
        node_id="d2",
        subject_ref="部门安全核验",
        review_status=OntologyReviewStatus.ENFORCED.value,
        precedence=100,
        expression="safety_check == True",
        evidence_refs=("c_safety",),
    )
    budget_low = ExecutableRuleSpec(
        rule_uid="r-budget-low",
        rule_code="group-budget-limit",
        kb_id="kb-group",
        process_code="arch_change_risk_review",
        doc_uid="doc-group",
        doc_version=1,
        node_id="g2",
        subject_ref="集团预算红线",
        review_status=OntologyReviewStatus.ENFORCED.value,
        precedence=10,
        expression="amount <= 50000",
        evidence_refs=("c_budget",),
        is_inherited=True,
    )
    res_unrelated = evaluate_process_verification(
        process=main_proc,
        rules=[unrelated_high, budget_low],
        current_stage="risk_assessed",
        proposed_action="approve_release",
        actor_role="release_manager",
        facts={
            "days_since_change": 10,
            "security_review_passed": True,
            "audit_review_passed": True,
            "vendor_scan_passed": True,
            "safety_check": True,
            "amount": 999999,
        },
        sub_processes={"vendor_security_check": sub_proc},
    )
    assert res_unrelated.verdict == OntologyVerifyVerdict.BLOCKED.value
    assert not any(e.get("result") == "OVERRIDDEN_BY_HIGHER_PRECEDENCE" for e in res_unrelated.explain)
