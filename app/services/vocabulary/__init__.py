# -*- coding: utf-8 -*-
# @Time    : 2026-12-29 16:30:00
# @Author  : yangyuexiong
# @File    : __init__.py
"""vocabulary 业务域公开能力入口（PEP 562 静态字面量惰性导出，避免 rules/tags 子模块导入拉起文档解码栈）。"""

# ruff: noqa: F401
from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    # 延迟导入：仅类型检查阶段导出概念子模块符号。
    from app.services.vocabulary.concepts import (
        analyze_document_ontology_impact,
        create_assertion,
        create_concept,
        create_entity,
        evaluate_applicability,
        extract_candidate_assertions_from_kb,
        link_chunks_to_ontology,
        list_assertions,
        list_concepts,
        list_entities,
        load_applicability_rules_for_hits,
        load_concept_nodes_and_seeds,
        recall_chunks_by_concepts,
        review_assertion,
        update_concept,
    )

    # 延迟导入：仅类型检查阶段导出本体治理子模块符号。
    from app.services.vocabulary.governance import (
        bootstrap_document_ontology_advisory,
        create_executable_rule,
        create_golden_case,
        dispute_ontology_audit,
        list_executable_rules,
        list_golden_cases,
        list_ontology_audits,
        list_ontology_links,
        list_ontology_modules,
        list_ontology_processes,
        load_certified_terms_and_matched_processes,
        propose_and_test_ontology_patch,
        publish_ontology_patch,
        resolve_visible_ontology_kb_ids,
        rollback_ontology_snapshot,
        upsert_ontology_link,
        upsert_ontology_module,
        upsert_ontology_process,
        validate_table_query_against_ontology,
        verify_process,
    )

    # 延迟导入：仅类型检查阶段导出词库子模块符号。
    from app.services.vocabulary.lexicon import (
        LEXICON_SYNONYM_DIMENSION,
        LEXICON_TERM_DIMENSION,
        bootstrap_corpus_lexicon,
        compute_synonym_pair_fingerprint,
        extract_document_synonym_candidates,
        list_kb_synonyms,
        list_lexicon_candidates,
        load_kb_synonyms,
        match_certified_terms_for_query,
        review_lexicon_candidate,
        upsert_kb_synonym,
    )

    # 延迟导入：仅类型检查阶段导出标签词包子模块符号。
    from app.services.vocabulary.packages import (
        TAXONOMY_MODULE_CODE,
        build_kb_taxonomy_summary,
        export_lexicon_package,
        import_lexicon_package,
        load_effective_taxonomy_pool,
        resolve_kb_inherited_ids,
        set_kb_inherited_ids,
    )

    # 延迟导入：仅类型检查阶段导出规则子模块符号。
    from app.services.vocabulary.rules import (
        close_open_approved_rules,
        create_ontology_rule,
        deactivate_rules_for_document,
        reconcile_rules_on_document_version_publish,
        transition_rule_review_status,
    )

    # 延迟导入：仅类型检查阶段导出标签持久化子模块符号。
    from app.services.vocabulary.tags import (
        bulk_upsert_lexicon_concepts,
        delete_canonical_tag_row,
        list_canonical_tag_rows,
        make_tag_concept_code,
        query_active_lexicon_concepts,
        update_canonical_tag_row,
        upsert_canonical_tags,
        upsert_kb_synonym_concept,
    )

_CONCEPTS_NAMES = frozenset(
    {
        "analyze_document_ontology_impact",
        "create_assertion",
        "create_concept",
        "create_entity",
        "evaluate_applicability",
        "extract_candidate_assertions_from_kb",
        "link_chunks_to_ontology",
        "list_assertions",
        "list_concepts",
        "list_entities",
        "load_applicability_rules_for_hits",
        "load_concept_nodes_and_seeds",
        "recall_chunks_by_concepts",
        "review_assertion",
        "update_concept",
    },
)
_GOVERNANCE_NAMES = frozenset(
    {
        "bootstrap_document_ontology_advisory",
        "create_executable_rule",
        "create_golden_case",
        "dispute_ontology_audit",
        "list_executable_rules",
        "list_golden_cases",
        "list_ontology_audits",
        "list_ontology_links",
        "list_ontology_modules",
        "list_ontology_processes",
        "load_certified_terms_and_matched_processes",
        "propose_and_test_ontology_patch",
        "publish_ontology_patch",
        "resolve_visible_ontology_kb_ids",
        "rollback_ontology_snapshot",
        "upsert_ontology_link",
        "upsert_ontology_module",
        "upsert_ontology_process",
        "validate_table_query_against_ontology",
        "verify_process",
    },
)
_LEXICON_NAMES = frozenset(
    {
        "LEXICON_SYNONYM_DIMENSION",
        "LEXICON_TERM_DIMENSION",
        "bootstrap_corpus_lexicon",
        "compute_synonym_pair_fingerprint",
        "extract_document_synonym_candidates",
        "list_kb_synonyms",
        "list_lexicon_candidates",
        "load_kb_synonyms",
        "match_certified_terms_for_query",
        "review_lexicon_candidate",
        "upsert_kb_synonym",
    },
)
_PACKAGES_NAMES = frozenset(
    {
        "TAXONOMY_MODULE_CODE",
        "build_kb_taxonomy_summary",
        "export_lexicon_package",
        "import_lexicon_package",
        "load_effective_taxonomy_pool",
        "resolve_kb_inherited_ids",
        "set_kb_inherited_ids",
    },
)
_RULES_NAMES = frozenset(
    {
        "close_open_approved_rules",
        "create_ontology_rule",
        "deactivate_rules_for_document",
        "reconcile_rules_on_document_version_publish",
        "transition_rule_review_status",
    },
)
_TAGS_NAMES = frozenset(
    {
        "bulk_upsert_lexicon_concepts",
        "delete_canonical_tag_row",
        "list_canonical_tag_rows",
        "make_tag_concept_code",
        "query_active_lexicon_concepts",
        "update_canonical_tag_row",
        "upsert_canonical_tags",
        "upsert_kb_synonym_concept",
    },
)


def __getattr__(name: str) -> Any:
    if name in _CONCEPTS_NAMES:
        # 延迟导入：按需加载概念子模块。
        from app.services.vocabulary import concepts as _concepts_mod

        value = getattr(_concepts_mod, name)
    elif name in _GOVERNANCE_NAMES:
        # 延迟导入：按需加载本体治理子模块。
        from app.services.vocabulary import governance as _governance_mod

        value = getattr(_governance_mod, name)
    elif name in _LEXICON_NAMES:
        # 延迟导入：按需加载词库子模块。
        from app.services.vocabulary import lexicon as _lexicon_mod

        value = getattr(_lexicon_mod, name)
    elif name in _PACKAGES_NAMES:
        # 延迟导入：按需加载标签词包子模块，避免控制面拉起文档解码栈。
        from app.services.vocabulary import packages as _packages_mod

        value = getattr(_packages_mod, name)
    elif name in _RULES_NAMES:
        # 延迟导入：按需加载规则子模块。
        from app.services.vocabulary import rules as _rules_mod

        value = getattr(_rules_mod, name)
    elif name in _TAGS_NAMES:
        # 延迟导入：按需加载标签持久化子模块。
        from app.services.vocabulary import tags as _tags_mod

        value = getattr(_tags_mod, name)
    else:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    globals()[name] = value
    return value


__all__ = sorted(_CONCEPTS_NAMES | _GOVERNANCE_NAMES | _LEXICON_NAMES | _PACKAGES_NAMES | _RULES_NAMES | _TAGS_NAMES)
