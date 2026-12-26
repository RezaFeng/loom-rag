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
from app.ontology.validator import (
    AssertionValidationResult,
    ValidationIssue,
    validate_assertion_payload,
)

__all__ = [
    "VALID_HIERARCHY_RELATIONS",
    "ApplicabilityOutcome",
    "AssertionValidationResult",
    "ClauseApplicabilityRule",
    "ConceptNode",
    "ValidationIssue",
    "compute_supersession_window",
    "evaluate_clause_applicability",
    "evaluate_clauses_with_isolation",
    "get_ancestor_uids",
    "get_descendant_uids",
    "is_bitemporal_visible",
    "resolve_concept_closure",
    "validate_assertion_payload",
    "validate_concept_hierarchy_acyclic",
]
