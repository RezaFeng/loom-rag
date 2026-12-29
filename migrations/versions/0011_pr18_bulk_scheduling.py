"""PR18 持久化批量属性与可回滚的配额迁移。"""

import json
from datetime import UTC, datetime
from uuid import uuid4

import sqlalchemy as sa
from alembic import op

from app.models.base import ShanghaiDateTime

revision = "0011_pr18_bulk_scheduling"
down_revision = "0010_pr17_ownership_recovery"
branch_labels = None
depends_on = None

_COMMAND = "pr18_migrate_bulk_quota"
_RUNS = "kb_ingest_runs"
_ADMISSIONS = "kb_bulk_admissions"


def upgrade() -> None:
    with op.batch_alter_table(_RUNS) as batch:
        batch.add_column(sa.Column("priority", sa.String(16), server_default="p1_fasttrack", nullable=False, comment="受理时固定的调度类别"))
        batch.add_column(sa.Column("batch_uid", sa.String(36), comment="多选上传批次标识"))
        batch.create_check_constraint(
            "ck_kb_ingest_runs_priority_batch",
            "(priority = 'p1_fasttrack' AND batch_uid IS NULL) OR (priority = 'p2_bulk' AND batch_uid IS NOT NULL)",
        )
        batch.create_index("idx_kb_ingest_runs_priority_status_tenant", ["priority", "run_status", "tenant_id"])
    op.create_table(
        _ADMISSIONS,
        sa.Column("id", sa.Integer(), primary_key=True, comment="主键 ID"),
        sa.Column("admission_uid", sa.String(36), nullable=False),
        sa.Column("tenant_id", sa.String(64), nullable=False),
        sa.Column("byte_size", sa.BigInteger(), nullable=False),
        sa.Column("expires_at", ShanghaiDateTime(), nullable=False),
        sa.UniqueConstraint("admission_uid", name="uq_kb_bulk_admissions_uid"),
    )
    op.create_index("idx_kb_bulk_admissions_tenant_expiry", _ADMISSIONS, ["tenant_id", "expires_at"])

    db = op.get_bind()
    # PR17 had no source marker for batches. All existing runs were accepted as immediate uploads.
    if db.dialect.name == "postgresql":
        op.execute(
            "UPDATE kb_outbox_events SET payload_json = (payload_json::jsonb - 'queue' - 'is_bulk') "
            "|| '{\"priority\":\"p1_fasttrack\",\"batch_uid\": null}'::jsonb "
            "WHERE event_type = 'DISPATCH_INGEST' AND dispatch_run_uid IS NOT NULL"
        )
    else:
        op.execute(
            "UPDATE kb_outbox_events SET payload_json = json_set(json_remove(payload_json, '$.queue', '$.is_bulk'), "
            "'$.priority', 'p1_fasttrack', '$.batch_uid', NULL) "
            "WHERE event_type = 'DISPATCH_INGEST' AND dispatch_run_uid IS NOT NULL"
        )

    policies = (
        db.execute(
            sa.text("""
        SELECT id, tenant_id, policy_scope, day_bulk_quota, night_bulk_quota,
               total_weight_capacity, reserved_p0_weight, reserved_p1_weight, revision
        FROM kb_qos_policies
        WHERE updated_by = 'system' AND revision = 1 AND NOT pause_bulk
          AND ((day_bulk_quota = 1 AND night_bulk_quota = 4)
               OR (day_bulk_quota = total_weight_capacity - reserved_p0_weight - reserved_p1_weight
                   AND night_bulk_quota = day_bulk_quota AND day_bulk_quota < 0))
    """)
        )
        .mappings()
        .all()
    )
    audit = sa.table(
        "kb_audit_logs",
        *(sa.column(name) for name in ("audit_uid", "tenant_id", "domain", "command", "actor", "resource_type", "resource_uid", "reason")),
        sa.column("before_state_json", sa.JSON()),
        sa.column("after_state_json", sa.JSON()),
        sa.column("create_time", ShanghaiDateTime()),
        sa.column("update_time", ShanghaiDateTime()),
        sa.column("create_timestamp"),
        sa.column("update_timestamp"),
        sa.column("is_deleted"),
        sa.column("status"),
    )
    now = datetime.now(UTC)
    for policy in policies:
        day, night = policy["day_bulk_quota"], policy["night_bulk_quota"]
        quota = max(0, policy["total_weight_capacity"] - policy["reserved_p0_weight"] - policy["reserved_p1_weight"])
        before = {"day": day, "night": night, "revision": policy["revision"]}
        after = {"day": quota, "night": quota, "revision": policy["revision"] + 1}
        result = db.execute(
            sa.text("""
            UPDATE kb_qos_policies SET day_bulk_quota = :day, night_bulk_quota = :night, revision = :revision
            WHERE id = :id AND revision = 1 AND updated_by = 'system'
        """),
            {"id": policy["id"], **after},
        )
        if result.rowcount == 1:
            db.execute(
                audit.insert().values(
                    audit_uid=str(uuid4()),
                    tenant_id=policy["tenant_id"],
                    domain="operations",
                    command=_COMMAND,
                    actor="alembic",
                    resource_type="qos_policy",
                    resource_uid=str(policy["id"]),
                    before_state_json=before,
                    after_state_json=after,
                    reason="系统默认日夜配额按模型池剩余额度计算",
                    create_time=now,
                    update_time=now,
                    create_timestamp=int(now.timestamp()),
                    update_timestamp=int(now.timestamp()),
                    is_deleted=0,
                    status=1,
                )
            )


def downgrade() -> None:
    db = op.get_bind()
    changes = (
        db.execute(
            sa.text("""
        SELECT id, tenant_id, resource_uid, before_state_json, after_state_json
        FROM kb_audit_logs WHERE command = :command AND status = 1 ORDER BY id DESC
    """),
            {"command": _COMMAND},
        )
        .mappings()
        .all()
    )
    for change in changes:
        before, after = change["before_state_json"], change["after_state_json"]
        if isinstance(before, str):
            before, after = json.loads(before), json.loads(after)
        db.execute(
            sa.text("""
            UPDATE kb_qos_policies SET day_bulk_quota = :day, night_bulk_quota = :night, revision = :revision
            WHERE id = :id AND tenant_id = :tenant AND updated_by = 'system' AND NOT pause_bulk
              AND day_bulk_quota = :current_day AND night_bulk_quota = :current_night AND revision = :current_revision
        """),
            {
                **before,
                "id": int(change["resource_uid"]),
                "tenant": change["tenant_id"],
                "current_day": after["day"],
                "current_night": after["night"],
                "current_revision": after["revision"],
            },
        )
        db.execute(sa.text("UPDATE kb_audit_logs SET status = 0 WHERE id = :id"), {"id": change["id"]})

    op.drop_table(_ADMISSIONS)
    with op.batch_alter_table(_RUNS) as batch:
        batch.drop_index("idx_kb_ingest_runs_priority_status_tenant")
        batch.drop_constraint("ck_kb_ingest_runs_priority_batch", type_="check")
        batch.drop_column("batch_uid")
        batch.drop_column("priority")
