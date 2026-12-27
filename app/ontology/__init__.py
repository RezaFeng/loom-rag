# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 16:40:00
# @Author  : yangyuexiong
# @File    : __init__.py
"""领域本体概念层级、断言校验、开放世界适用性与双时态引擎统一导出包。"""

from app.ontology.applicability import (
    ApplicabilityOutcome,
    ClauseApplicabilityRule,
    evaluate_clause_applicability,
    evaluate_clauses_with_isolation,
)
from app.ontology.ast_evaluator import (
    UNKNOWN,
    AstEvalResult,
    evaluate_ast_expression,
    extract_expression_slots,
    normalize_unit_value,
    validate_ast_expression,
)
from app.ontology.bitemporal import (
    compute_supersession_window,
    is_bitemporal_visible,
)
from app.ontology.hierarchy import (
    VALID_HIERARCHY_RELATIONS,
    ConceptNode,
    get_ancestor_uids,
    get_descendant_uids,
    resolve_concept_closure,
    validate_concept_hierarchy_acyclic,
)
from app.ontology.process_engine import (
    ExecutableRuleSpec,
    ProcessSpec,
    ProcessVerifyResult,
    evaluate_process_verification,
)
from app.ontology.quality_gate import (
    OntologyQualityGate,
    QualityGateRejection,
    QualityGateReport,
    compute_clause_fingerprint,
    compute_negative_fingerprint,
    should_extract_ontology_from_content,
)
from app.ontology.validator import (
    AssertionValidationResult,
    ValidationIssue,
    validate_assertion_payload,
)

__all__ = [
    "UNKNOWN",
    "VALID_HIERARCHY_RELATIONS",
    "ApplicabilityOutcome",
    "AssertionValidationResult",
    "AstEvalResult",
    "ClauseApplicabilityRule",
    "ConceptNode",
    "ExecutableRuleSpec",
    "OntologyQualityGate",
    "ProcessSpec",
    "ProcessVerifyResult",
    "QualityGateRejection",
    "QualityGateReport",
    "ValidationIssue",
    "compute_clause_fingerprint",
    "compute_negative_fingerprint",
    "compute_supersession_window",
    "evaluate_ast_expression",
    "evaluate_clause_applicability",
    "evaluate_clauses_with_isolation",
    "evaluate_process_verification",
    "extract_expression_slots",
    "get_ancestor_uids",
    "get_descendant_uids",
    "is_bitemporal_visible",
    "normalize_unit_value",
    "resolve_concept_closure",
    "should_extract_ontology_from_content",
    "validate_assertion_payload",
    "validate_ast_expression",
    "validate_concept_hierarchy_acyclic",
]
