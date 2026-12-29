"""PR23 创建按构建隔离的在线切块证据与文号锚点表 kb_chunk_evidences 并标记存量待切代绑定。"""

from __future__ import annotations

import json

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0014_pr23_qdrant_chunk_evidences"
down_revision = "0013_pr21_backfill_cursor"
branch_labels = None
depends_on = None

JSON_VARIANT = sa.JSON().with_variant(postgresql.JSONB(astext_type=sa.Text()), "postgresql")


def upgrade() -> None:
    """新增 kb_chunk_evidences 表，更新发件箱列注释，并标记未切代的存量 OpenSearch 绑定。"""
    db = op.get_bind()
    op.create_table(
        "kb_chunk_evidences",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False, comment="主键 ID"),
        sa.Column("tenant_id", sa.String(length=64), nullable=False, comment="租户标识"),
        sa.Column("kb_id", sa.String(length=64), nullable=False, comment="知识库标识"),
        sa.Column("doc_uid", sa.String(length=36), nullable=False, comment="关联文档唯一标识"),
        sa.Column("doc_version", sa.Integer(), nullable=False, comment="文档版本号"),
        sa.Column("generation", sa.Integer(), nullable=False, comment="索引代际号"),
        sa.Column("build_uid", sa.String(length=36), nullable=False, comment="构建唯一标识"),
        sa.Column("point_id", sa.String(length=36), nullable=False, comment="向量引擎确定性点标识"),
        sa.Column("chunk_uid", sa.String(length=64), nullable=False, comment="切块确定性唯一标识"),
        sa.Column("chunk_index", sa.Integer(), nullable=False, comment="构建内切块顺序号"),
        sa.Column("node_id", sa.String(length=128), nullable=False, comment="所属语法树节点标识"),
        sa.Column("parent_node_id", sa.String(length=128), nullable=True, comment="父级语法树节点标识"),
        sa.Column("doc_title", sa.Text(), nullable=False, comment="文档标题"),
        sa.Column("heading_path", sa.Text(), nullable=False, comment="章节标题层级路径"),
        sa.Column("chunk_text", sa.Text(), nullable=False, comment="用于展示与重排的切块正文"),
        sa.Column("raw_text", sa.Text(), nullable=False, comment="原始未加工切块文本"),
        sa.Column("page_start", sa.Integer(), nullable=False, comment="起始页码"),
        sa.Column("std_code", sa.String(length=128), nullable=True, comment="规范化标准文号锚点"),
        sa.Column("clause_no", sa.String(length=128), nullable=True, comment="规范化条款号锚点"),
        sa.Column("doc_year", sa.Integer(), nullable=True, comment="文档年份属性"),
        sa.Column("tag_facets_json", JSON_VARIANT, nullable=False, comment="受控标签分面列表"),
        sa.Column("prov_boxes_json", JSON_VARIANT, nullable=False, comment="版面精确出处坐标框列表"),
        sa.Column("token_count", sa.Integer(), nullable=False, comment="切块估算 Token 数"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("build_uid", "chunk_uid", name="uq_kb_chunk_evidences_build_chunk"),
        sa.UniqueConstraint("point_id", name="uq_kb_chunk_evidences_point_id"),
        comment="构建隔离在线切块证据与标准文号锚点表",
    )
    op.create_index(
        "idx_kb_chunk_evidences_scope_anchor",
        "kb_chunk_evidences",
        ["tenant_id", "kb_id", "generation", "std_code", "clause_no"],
        unique=False,
    )
    op.create_index(
        "idx_kb_chunk_evidences_scope_doc_build",
        "kb_chunk_evidences",
        ["tenant_id", "kb_id", "doc_uid", "build_uid"],
        unique=False,
    )

    if db.dialect.name == "postgresql":
        op.alter_column(
            "kb_outbox_events",
            "target_mask",
            existing_type=sa.Integer(),
            existing_nullable=False,
            comment="目标消费位图掩码（单目标默认 Bit0=1）",
        )

    bindings = sa.table(
        "kb_bindings",
        sa.column("id"),
        sa.column("tenant_id"),
        sa.column("kb_id"),
        sa.column("active_release_code"),
        sa.column("active_generation"),
        sa.column("backfill_generation"),
        sa.column("backfill_watermark_json", JSON_VARIANT),
    )
    releases = sa.table(
        "kb_releases",
        sa.column("tenant_id"),
        sa.column("kb_id"),
        sa.column("release_code"),
        sa.column("index_contract_json", JSON_VARIANT),
    )
    rows = db.execute(
        sa.select(
            bindings.c.id,
            bindings.c.active_generation,
            releases.c.index_contract_json,
        )
        .select_from(
            bindings.join(
                releases,
                sa.and_(
                    bindings.c.tenant_id == releases.c.tenant_id,
                    bindings.c.kb_id == releases.c.kb_id,
                    bindings.c.active_release_code == releases.c.release_code,
                ),
            )
        )
        .where(bindings.c.backfill_generation.is_(None))
    ).fetchall()
    for binding_id, active_gen, raw_contract in rows:
        contract = json.loads(raw_contract) if isinstance(raw_contract, str) else (raw_contract or {})
        if isinstance(contract, dict) and contract.get("vector_provider") == "opensearch":
            watermark = {
                "status": "cutover_backfill_required",
                "source_generation": int(active_gen or 1),
                "legacy_vector_provider": "opensearch",
                "caught_up": False,
            }
            db.execute(
                bindings.update().where(bindings.c.id == binding_id).values(backfill_watermark_json=watermark),
            )


def downgrade() -> None:
    """回退前须停止消费者；若已写入在线证据或存在活跃 Qdrant 方案则拒绝降级并要求恢复快照。"""
    db = op.get_bind()
    if db.scalar(sa.text("SELECT count(*) FROM kb_chunk_evidences")):
        raise RuntimeError("存在 Qdrant 单引擎在线证据记录，请先停止消费者并恢复升级前快照")
    if db.dialect.name == "postgresql":
        qdrant_cnt = db.scalar(sa.text("SELECT count(*) FROM kb_releases WHERE index_contract_json ->> 'vector_provider' = 'qdrant'"))
    else:
        qdrant_cnt = db.scalar(sa.text("SELECT count(*) FROM kb_releases WHERE json_extract(index_contract_json, '$.vector_provider') = 'qdrant'"))
    if qdrant_cnt:
        raise RuntimeError("存在 Qdrant 方案记录，请先恢复升级前数据库与索引快照")

    if db.dialect.name == "postgresql":
        op.alter_column(
            "kb_outbox_events",
            "target_mask",
            existing_type=sa.Integer(),
            existing_nullable=False,
            comment="目标消费位图掩码（Bit0=OpenSearch，Bit1=Qdrant）",
        )
    op.drop_index("idx_kb_chunk_evidences_scope_doc_build", table_name="kb_chunk_evidences")
    op.drop_index("idx_kb_chunk_evidences_scope_anchor", table_name="kb_chunk_evidences")
    op.drop_table("kb_chunk_evidences")
