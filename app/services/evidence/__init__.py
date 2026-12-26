# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 23:05:00
# @Author  : yangyuexiong
# @File    : __init__.py
"""证据与检索纯只读领域公开出口（零数据库写操作）。"""

from app.services.evidence.reader import (
    build_page_preview_key,
    get_document_detail,
    get_document_dom,
    get_document_page_preview,
    get_document_raw_file,
    list_document_chunks,
    list_documents,
    read_document_docpack,
)
from app.services.evidence.search import (
    execute_dify_retrieval,
    execute_retrieval,
)
from app.services.evidence.tables import (
    list_structured_tables,
    query_structured_table,
)
from app.services.evidence.visibility import (
    VisibleDocumentRef,
    intersect_authorized_kbs,
    is_document_currently_visible,
    is_lifecycle_visible,
    query_visible_documents_batch,
    raise_index_unavailable,
    raise_pg_unavailable,
    resolve_active_generation,
    resolve_visible_document,
)

__all__ = [
    "VisibleDocumentRef",
    "build_page_preview_key",
    "execute_dify_retrieval",
    "execute_retrieval",
    "get_document_detail",
    "get_document_dom",
    "get_document_page_preview",
    "get_document_raw_file",
    "intersect_authorized_kbs",
    "is_document_currently_visible",
    "is_lifecycle_visible",
    "list_document_chunks",
    "list_documents",
    "list_structured_tables",
    "query_structured_table",
    "query_visible_documents_batch",
    "raise_index_unavailable",
    "raise_pg_unavailable",
    "read_document_docpack",
    "resolve_active_generation",
    "resolve_visible_document",
]
