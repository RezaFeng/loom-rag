"""PR17 原件协调、派发凭证与补投代次。"""

import sqlalchemy as sa
from alembic import op

from app.models.base import ShanghaiDateTime

revision = "0010_pr17_ownership_recovery"
down_revision = "0009"
branch_labels = None
depends_on = None

_INDEXES = (
    ("kb_documents", "idx_kb_documents_raw_key", ("raw_object_key",)),
    ("kb_doc_versions", "idx_kb_doc_versions_raw_key", ("raw_object_key",)),
    ("kb_doc_builds", "idx_kb_doc_builds_raw_key", ("raw_object_key",)),
    ("kb_ingest_runs", "idx_kb_ingest_runs_recover_lease", ("run_status", "lease_expires_at", "id")),
    ("kb_ingest_runs", "idx_kb_ingest_runs_recover_retry", ("run_status", "next_retry_at", "id")),
    ("kb_ingest_runs", "idx_kb_ingest_runs_recover_queued", ("run_status", "update_time", "id")),
    ("kb_outbox_events", "idx_kb_outbox_dispatch_run", ("dispatch_run_uid", "id")),
    ("kb_raw_objects", "idx_kb_raw_objects_reclaim_due", ("reclaim_after", "content_key")),
)


def upgrade() -> None:
    """保留所有旧事件与原件引用，已有在途领取继续等待原期限。"""
    op.create_table(
        "kb_raw_objects",
        sa.Column("content_key", sa.Text(), primary_key=True, comment="内容寻址键"),
        sa.Column("object_key", sa.Text(), nullable=False, comment="当前物理键"),
        sa.Column("writer_token", sa.String(36), comment="写入令牌"),
        sa.Column("writer_until", ShanghaiDateTime(), comment="写入保护截止时间"),
        sa.Column("reclaim_after", ShanghaiDateTime(), comment="下次允许回收时间"),
        sa.Column("reclaim_key", sa.Text(), comment="待回收物理键"),
        sa.Column("reclaim_token", sa.String(36), comment="回收令牌"),
        sa.Column("reclaim_until", ShanghaiDateTime(), comment="回收认领截止时间"),
        comment="原件写入与回收协调表",
    )
    op.add_column("kb_outbox_events", sa.Column("dispatch_run_uid", sa.String(36), comment="待派发入库任务标识"))
    op.add_column("kb_outbox_events", sa.Column("dispatch_token", sa.String(36), comment="单次派发认领凭证"))
    op.add_column("kb_ingest_runs", sa.Column("redrive_generation", sa.BigInteger(), nullable=False, server_default="0", comment="滞留任务补投代次"))
    op.add_column("kb_ingest_runs", sa.Column("next_redrive_at", ShanghaiDateTime(), comment="下次允许补投时间"))

    outbox = sa.table(
        "kb_outbox_events",
        sa.column("payload_json", sa.JSON()),
        sa.column("event_type"),
        sa.column("dispatch_run_uid"),
    )
    run_uid = outbox.c.payload_json["run_uid"].as_string()
    op.execute(
        outbox.update().where(outbox.c.event_type == "DISPATCH_INGEST", sa.func.length(run_uid).between(1, 36)).values(dispatch_run_uid=run_uid),
    )
    for table, index, columns in _INDEXES:
        op.create_index(index, table, list(columns))


def downgrade() -> None:
    """移除附加协调状态。执行前需停机并完成原件与在途事件对账。"""
    for table, index, _columns in reversed(_INDEXES):
        op.drop_index(index, table_name=table)
    with op.batch_alter_table("kb_ingest_runs") as batch:
        batch.drop_column("next_redrive_at")
        batch.drop_column("redrive_generation")
    with op.batch_alter_table("kb_outbox_events") as batch:
        batch.drop_column("dispatch_token")
        batch.drop_column("dispatch_run_uid")
    op.drop_table("kb_raw_objects")
