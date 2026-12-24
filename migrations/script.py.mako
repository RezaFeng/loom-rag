# -*- coding: utf-8 -*-
# @Time    : ${create_date.strftime("%Y-%m-%d %H:%M:%S")}
# @Author  : yangyuexiong
# @File    : ${up_revision}.py
"""${message}"""

import sqlalchemy as sa  # noqa: F401 - 供自动生成的列类型使用。
from alembic import op  # noqa: F401 - 迁移操作可在生成后补充。
${imports if imports else ""}

revision = ${repr(up_revision)}
down_revision = ${repr(down_revision)}
branch_labels = ${repr(branch_labels)}
depends_on = ${repr(depends_on)}


def upgrade() -> None:
    """应用本次数据库结构变更。"""
    ${upgrades if upgrades else "pass"}


def downgrade() -> None:
    """回退本次数据库结构变更。"""
    ${downgrades if downgrades else "pass"}
