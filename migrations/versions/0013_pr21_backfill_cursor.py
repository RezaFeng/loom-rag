"""PR21 用可恢复的分页工作替换绑定中的全库文档快照。"""

import sqlalchemy as sa
from alembic import op

revision = "0013_pr21_backfill_cursor"
down_revision = "0012_pr20_admission_comments"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """只重排尚未切流的绑定，复用目标代际已有的可见构建。"""
    db = op.get_bind()
    # 发布键包含两个最多 64 字符的作用域及两个 UUID，最长 213 字符。
    with op.batch_alter_table("kb_outbox_events") as batch:
        batch.alter_column("dedup_key", existing_type=sa.String(128), type_=sa.String(256))
    pg = db.dialect.name == "postgresql"
    if pg:
        op.execute("""UPDATE kb_releases SET
            index_contract_json = index_contract_json || '{"vector_provider":"opensearch"}'::jsonb,
            definition_json = jsonb_set(definition_json, '{index_contract}', index_contract_json || '{"vector_provider":"opensearch"}'::jsonb)""")
    else:
        op.execute("""UPDATE kb_releases SET
            index_contract_json = json_set(index_contract_json, '$.vector_provider', 'opensearch'),
            definition_json = json_set(definition_json, '$.index_contract.vector_provider', 'opensearch')""")
    builder = sa.func.jsonb_build_object if pg else sa.func.json_object
    bindings = sa.table(
        "kb_bindings", *(sa.column(key) for key in ("backfill_generation", "active_generation", "target_release_code", "backfill_watermark_json"))
    )
    cols = bindings.c
    progress = builder(
        "source_generation",
        cols.active_generation,
        "target_generation",
        cols.backfill_generation,
        "target_release_code",
        cols.target_release_code,
        "status",
        "queued",
        "cursor",
        "",
        "scanned",
        0,
        "synced_doc_count",
        0,
        "removed_doc_count",
        0,
        "caught_up",
        False,
    )
    db.execute(bindings.update().where(cols.backfill_generation.is_not(None)).values(backfill_watermark_json=progress))
    db.execute(bindings.update().where(cols.backfill_generation.is_(None), cols.backfill_watermark_json.is_not(None)).values(backfill_watermark_json=None))


def downgrade() -> None:
    """回退前先停止消费者，保留目标与指针，旧版本需重新核验水位。"""
    db = op.get_bind()
    if db.scalar(sa.text("SELECT count(*) FROM kb_outbox_events WHERE length(dedup_key)>128")):
        raise RuntimeError("存在超过旧列长度的幂等键，请恢复升级前快照")
    if db.scalar(sa.text("SELECT count(*) FROM kb_releases WHERE index_contract_json ->> 'vector_provider' = 'qdrant'")):
        raise RuntimeError("存在 Qdrant 方案，请先恢复升级前的数据库与索引快照")
    with op.batch_alter_table("kb_outbox_events") as batch:
        batch.alter_column("dedup_key", existing_type=sa.String(256), type_=sa.String(128))
    if db.dialect.name == "postgresql":
        op.execute("""UPDATE kb_releases SET index_contract_json = index_contract_json - 'vector_provider',
            definition_json = definition_json #- '{index_contract,vector_provider}'""")
    else:
        op.execute("""UPDATE kb_releases SET index_contract_json = json_remove(index_contract_json, '$.vector_provider'),
            definition_json = json_remove(definition_json, '$.index_contract.vector_provider')""")
    op.execute("UPDATE kb_bindings SET backfill_watermark_json = NULL WHERE backfill_watermark_json IS NOT NULL")
