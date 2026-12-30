"""PR25 补齐核心热路径复合索引、PostgreSQL GIN 分面索引与偏索引。"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "0016_pr25_ten_x_performance_indexes"
down_revision = "0015_dedup_evidence_raw_text"
branch_labels = None
depends_on = None

_STANDARD_INDEXES: tuple[tuple[str, str, list[str]], ...] = (
    ("idx_kb_chunk_evidences_scope_chunk_uid", "kb_chunk_evidences", ["tenant_id", "kb_id", "chunk_uid"]),
    ("idx_kb_chunk_evidences_scope_build_node", "kb_chunk_evidences", ["tenant_id", "kb_id", "build_uid", "node_id"]),
    ("idx_kb_chunk_evidences_scope_build_page", "kb_chunk_evidences", ["tenant_id", "kb_id", "build_uid", "page_start"]),
    ("idx_kb_doc_trees_build_uid", "kb_doc_trees", ["build_uid"]),
    ("idx_kb_tables_meta_build_uid", "kb_tables_meta", ["build_uid"]),
    ("idx_kb_tables_meta_scope_build", "kb_tables_meta", ["tenant_id", "kb_id", "build_uid"]),
    ("idx_kb_tables_meta_parquet_key", "kb_tables_meta", ["parquet_object_key"]),
    ("idx_kb_doc_builds_status", "kb_doc_builds", ["build_status"]),
    ("idx_kb_documents_scope_doc_uid", "kb_documents", ["tenant_id", "kb_id", "doc_uid"]),
    ("idx_kb_documents_scope_id", "kb_documents", ["tenant_id", "kb_id", "id"]),
    ("idx_kb_ingest_submissions_tenant_key", "kb_ingest_submissions", ["tenant_id", "submission_key"]),
    ("idx_kb_ingest_runs_tenant_id", "kb_ingest_runs", ["tenant_id", "id"]),
    ("idx_kb_ingest_runs_tenant_doc_id", "kb_ingest_runs", ["tenant_id", "doc_uid", "id"]),
    ("idx_kb_outbox_scope_id", "kb_outbox_events", ["tenant_id", "kb_id", "id"]),
    ("idx_kb_outbox_tenant_id", "kb_outbox_events", ["tenant_id", "id"]),
)

_PG_PARTIAL_INDEXES: tuple[tuple[str, str, list[str], str], ...] = (
    (
        "idx_kb_chunk_evidences_scope_gen_clause",
        "kb_chunk_evidences",
        ["tenant_id", "kb_id", "generation", "clause_no"],
        "clause_no IS NOT NULL",
    ),
    (
        "idx_kb_doc_builds_docpack_key",
        "kb_doc_builds",
        ["docpack_object_key"],
        "docpack_object_key IS NOT NULL",
    ),
    (
        "idx_kb_ingest_runs_scope_parent",
        "kb_ingest_runs",
        ["tenant_id", "kb_id", "parent_run_uid"],
        "parent_run_uid IS NOT NULL",
    ),
    (
        "idx_kb_outbox_update_tenant_dispatch",
        "kb_outbox_events",
        ["update_time", "tenant_id", "dispatch_run_uid"],
        "dispatch_run_uid IS NOT NULL",
    ),
)


def upgrade() -> None:
    """增量创建热路径复合索引，PostgreSQL 方言下启用 GIN jsonb_path_ops 与偏索引。"""
    for idx_name, table_name, columns in _STANDARD_INDEXES:
        op.create_index(idx_name, table_name, columns, unique=False)

    bind = op.get_bind()
    if bind.dialect.name == "postgresql":
        for idx_name, table_name, columns, where_sql in _PG_PARTIAL_INDEXES:
            op.create_index(
                idx_name,
                table_name,
                columns,
                unique=False,
                postgresql_where=sa.text(where_sql),
            )
        op.create_index(
            "idx_kb_chunk_evidences_tag_facets_gin",
            "kb_chunk_evidences",
            ["tag_facets_json"],
            unique=False,
            postgresql_using="gin",
            postgresql_ops={"tag_facets_json": "jsonb_path_ops"},
        )
    else:
        for idx_name, table_name, columns, _where_sql in _PG_PARTIAL_INDEXES:
            op.create_index(idx_name, table_name, columns, unique=False)
        op.create_index(
            "idx_kb_chunk_evidences_tag_facets_gin",
            "kb_chunk_evidences",
            ["tag_facets_json"],
            unique=False,
        )


def downgrade() -> None:
    """按逆序删除 PR25 新增索引，回退至 0015_dedup_evidence_raw_text。"""
    op.drop_index("idx_kb_chunk_evidences_tag_facets_gin", table_name="kb_chunk_evidences")
    for idx_name, table_name, _columns, _where_sql in reversed(_PG_PARTIAL_INDEXES):
        op.drop_index(idx_name, table_name=table_name)
    for idx_name, table_name, _columns in reversed(_STANDARD_INDEXES):
        op.drop_index(idx_name, table_name=table_name)
