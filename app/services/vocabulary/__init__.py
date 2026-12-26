# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 18:35:00
# @Author  : yangyuexiong
# @File    : __init__.py
"""vocabulary 业务域公开能力入口：受控概念词库标签池与可执行本体规则持久化。"""

from app.services.vocabulary.rules import (
    close_open_approved_rules,
    create_ontology_rule,
    transition_rule_review_status,
)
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

__all__ = [
    "bulk_upsert_lexicon_concepts",
    "close_open_approved_rules",
    "create_ontology_rule",
    "delete_canonical_tag_row",
    "list_canonical_tag_rows",
    "make_tag_concept_code",
    "query_active_lexicon_concepts",
    "transition_rule_review_status",
    "update_canonical_tag_row",
    "upsert_canonical_tags",
    "upsert_kb_synonym_concept",
]
