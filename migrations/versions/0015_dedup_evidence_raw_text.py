"""Deduplicate kb_chunk_evidences.raw_text via nullable column and raw_text_offset."""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "0015_dedup_evidence_raw_text"
down_revision = "0014_pr23_qdrant_chunk_evidences"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """新增 raw_text_offset 并将 raw_text 改为可空，回填消除可由 chunk_text 后缀还原的重复文本。"""
    with op.batch_alter_table("kb_chunk_evidences") as batch:
        batch.add_column(
            sa.Column(
                "raw_text_offset",
                sa.Integer(),
                nullable=False,
                server_default="0",
                comment="原始切块正文在 chunk_text 中的起始字符偏移",
            ),
        )
        batch.alter_column(
            "raw_text",
            existing_type=sa.Text(),
            nullable=True,
            existing_comment="原始未加工切块文本",
            comment="仅当无法由 chunk_text 偏移还原时的独立原始切块文本",
        )

    op.execute(
        sa.text(
            "UPDATE kb_chunk_evidences SET raw_text = NULL, raw_text_offset = 0 WHERE raw_text IS NOT NULL AND raw_text = chunk_text",
        ),
    )
    op.execute(
        sa.text(
            "UPDATE kb_chunk_evidences SET raw_text_offset = length(chunk_text), raw_text = NULL WHERE raw_text = ''",
        ),
    )
    op.execute(
        sa.text(
            "UPDATE kb_chunk_evidences "
            "SET raw_text_offset = length(chunk_text) - length(raw_text), raw_text = NULL "
            "WHERE raw_text IS NOT NULL "
            "AND length(raw_text) > 0 "
            "AND length(chunk_text) > length(raw_text) "
            "AND substr(chunk_text, length(chunk_text) - length(raw_text) + 1) = raw_text",
        ),
    )


def downgrade() -> None:
    """由 chunk_text 与 raw_text_offset 无损回填 raw_text 后恢复非空约束并删除偏移列。"""
    op.execute(
        sa.text(
            "UPDATE kb_chunk_evidences SET raw_text = substr(chunk_text, raw_text_offset + 1) WHERE raw_text IS NULL",
        ),
    )
    with op.batch_alter_table("kb_chunk_evidences") as batch:
        batch.alter_column(
            "raw_text",
            existing_type=sa.Text(),
            nullable=False,
            existing_comment="仅当无法由 chunk_text 偏移还原时的独立原始切块文本",
            comment="原始未加工切块文本",
        )
        batch.drop_column("raw_text_offset")
