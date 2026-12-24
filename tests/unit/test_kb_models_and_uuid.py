# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:15:00
# @Author  : yangyuexiong
# @File    : test_kb_models_and_uuid.py
"""验证 14 张核心 ORM 模型元数据约束、UUIDv7/UUIDv5 工具及双时态序列化行为。"""

import asyncio
import re
import uuid
from datetime import UTC, datetime
from pathlib import Path

from sqlalchemy import select

import app.models  # noqa: F401 - 确保全部业务模型注册至 Base.metadata。
from app.core.enums import OntologyReviewStatus
from app.db import session as db_session
from app.models.base import Base
from app.models.ontology import KbAssertion
from app.utils.uuid_tools import deterministic_uuid5, generate_uuid7

EXPECTED_KB_TABLES = {
    "kb_releases",
    "kb_bindings",
    "kb_documents",
    "kb_ingest_runs",
    "kb_doc_builds",
    "kb_doc_trees",
    "kb_doc_references",
    "kb_pending_lineage_tombstones",
    "kb_canonical_tags",
    "kb_tables_meta",
    "kb_outbox_events",
    "kb_concepts",
    "kb_entities",
    "kb_assertions",
}
CHINESE_CHAR_PATTERN = re.compile(r"[\u4e00-\u9fff]")


def test_all_14_kb_tables_registered_with_chinese_comments_and_no_fk() -> None:
    """验证 14 张核心表均已注册、表与列均含中文注释且无任何数据库物理外键。"""
    registered_tables = set(Base.metadata.tables.keys())
    assert EXPECTED_KB_TABLES.issubset(registered_tables)

    for table_name in sorted(EXPECTED_KB_TABLES):
        table = Base.metadata.tables[table_name]
        assert table.comment, f"数据表 {table_name} 缺少表注释"
        assert CHINESE_CHAR_PATTERN.search(table.comment), f"数据表 {table_name} 表注释未包含中文"
        assert len(table.foreign_keys) == 0, f"数据表 {table_name} 不应声明数据库级外键约束"

        for column in table.columns:
            assert column.comment, f"数据表 {table_name}.{column.name} 缺少列注释"
            assert CHINESE_CHAR_PATTERN.search(column.comment), f"数据表 {table_name}.{column.name} 列注释未包含中文"


def test_hot_tables_declare_postgresql_fillfactor_80() -> None:
    """验证高频更新热表 kb_documents 与 kb_bindings 均声明 PostgreSQL fillfactor=80。"""
    for hot_table in ("kb_documents", "kb_bindings"):
        table = Base.metadata.tables[hot_table]
        assert table.dialect_kwargs.get("postgresql_with") == {
            "fillfactor": "80",
        }


def test_generate_uuid7_rfc9562_and_strictly_monotonic() -> None:
    """验证 generate_uuid7 生成符合 RFC 9562 的版本 7 UUID 且在连续高频调用下严格递增。"""
    samples = [generate_uuid7() for _ in range(500)]
    assert len(set(samples)) == len(samples)

    for idx, raw in enumerate(samples):
        parsed = uuid.UUID(raw)
        assert parsed.version == 7
        assert parsed.variant == uuid.RFC_4122
        if idx > 0:
            assert samples[idx - 1] < raw


def test_deterministic_uuid5_stability() -> None:
    """验证 deterministic_uuid5 对相同输入稳定复现且对不同分段输入无碰撞。"""
    first = deterministic_uuid5("assertion", "tenant-a", "kb-1", "doc-001", 1, "clause-4.2")
    second = deterministic_uuid5("assertion", "tenant-a", "kb-1", "doc-001", 1, "clause-4.2")
    different = deterministic_uuid5("assertion", "tenant-a", "kb-1", "doc-001", 2, "clause-4.2")

    assert first == second
    assert first != different
    assert uuid.UUID(first).version == 5
    assert uuid.UUID(first).variant == uuid.RFC_4122


def test_bitemporal_kb_assertion_persistence_and_shanghai_to_dict(isolated_db: Path) -> None:
    """验证双时态 KbAssertion 持久化及 CustomBaseModel.to_dict() 的上海时间格式化。"""
    del isolated_db

    async def _run() -> None:
        """写入并回查双时态断言记录，验证上海时区换算与字典序列化结果。"""
        assertion_uid = deterministic_uuid5("assertion", "t1", "kb1", "doc1", 1)
        valid_from_utc = datetime(2026, 5, 1, 0, 0, 0, tzinfo=UTC)
        valid_to_utc = datetime(2027, 5, 1, 0, 0, 0, tzinfo=UTC)
        system_from_utc = datetime(2026, 6, 15, 2, 30, 45, tzinfo=UTC)

        async with db_session.AsyncSessionLocal() as db:
            assertion = KbAssertion(
                assertion_uid=assertion_uid,
                tenant_id="t1",
                kb_id="kb1",
                doc_uid=generate_uuid7(),
                doc_version=1,
                build_uid=generate_uuid7(),
                node_id="sec-3.1",
                subject_ref="clause:3.1",
                predicate="APPLIES_TO",
                target_concept_uid=generate_uuid7(),
                all_of_json=[
                    {
                        "field": "voltage_kv",
                        "op": ">=",
                        "value": 110,
                    }
                ],
                except_if_json=[
                    {
                        "field": "environment",
                        "op": "==",
                        "value": "indoor",
                    }
                ],
                evidence_refs_json=["chunk-001"],
                review_status=OntologyReviewStatus.APPROVED.value,
                valid_from=valid_from_utc,
                valid_to=valid_to_utc,
                system_from=system_from_utc,
                system_to=None,
            )
            db.add(assertion)
            await db.commit()

        async with db_session.AsyncSessionLocal() as db:
            loaded = (
                await db.execute(
                    select(KbAssertion).where(KbAssertion.assertion_uid == assertion_uid),
                )
            ).scalar_one()
            serialized = loaded.to_dict()

            assert serialized["assertion_uid"] == assertion_uid
            assert serialized["review_status"] == OntologyReviewStatus.APPROVED.value
            assert serialized["valid_from"] == "2026-05-01 08:00:00"
            assert serialized["valid_to"] == "2027-05-01 08:00:00"
            assert serialized["system_from"] == "2026-06-15 10:30:45"
            assert serialized["system_to"] is None
            assert re.fullmatch(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}", serialized["create_time"])
            assert re.fullmatch(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}", serialized["update_time"])

    asyncio.run(_run())
