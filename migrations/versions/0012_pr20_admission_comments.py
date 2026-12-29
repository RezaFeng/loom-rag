"""补齐批量受理表的数据库注释，保留已发布的表结构和数据。"""

from alembic import op

revision = "0012_pr20_admission_comments"
down_revision = "0011_pr18_bulk_scheduling"
branch_labels = None
depends_on = None

_TABLE = "kb_bulk_admissions"
_COMMENTS = {
    "admission_uid": "批量受理名额唯一标识",
    "tenant_id": "租户标识",
    "byte_size": "原件字节数",
    "expires_at": "名额过期时间",
}


def upgrade() -> None:
    if op.get_bind().dialect.name == "postgresql":
        op.create_table_comment(_TABLE, "租户批量原件写入有期受理名额")
        for column, comment in _COMMENTS.items():
            op.alter_column(_TABLE, column, comment=comment)


def downgrade() -> None:
    if op.get_bind().dialect.name == "postgresql":
        for column, comment in _COMMENTS.items():
            op.alter_column(_TABLE, column, comment=None, existing_comment=comment)
        op.drop_table_comment(_TABLE)
