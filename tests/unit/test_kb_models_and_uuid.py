# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 17:15:00
# @Author  : yangyuexiong
# @File    : test_kb_models_and_uuid.py
"""验证 15 张核心 ORM 模型元数据约束、UUIDv7/UUIDv5 工具及双时态序列化行为。"""

import asyncio
import re
import uuid
from datetime import UTC, datetime
from pathlib import Path

from sqlalchemy import select

import app.models  # noqa: F401 - 确保全部业务模型注册至 Base.metadata。
from app.core.enums import ConceptRelationType, OntologyReviewStatus
from app.db import session as db_session
from app.models.base import Base
from app.models.ontology import KbConcept, KbOntologyRule
from app.utils.uuid_tools import deterministic_uuid5, generate_uuid7

EXPECTED_KB_TABLES = {
    "kb_credentials",
    "kb_audit_logs",
    "kb_catalogs",
    "kb_directories",
    "kb_releases",
    "kb_bindings",
    "kb_documents",
    "kb_doc_versions",
    "kb_raw_objects",
    "kb_doc_references",
    "kb_ingest_runs",
    "kb_bulk_admissions",
    "kb_ingest_submissions",
    "kb_doc_builds",
    "kb_active_pointers",
    "kb_doc_trees",
    "kb_chunk_evidences",
    "kb_tables_meta",
    "kb_outbox_events",
    "kb_concepts",
    "kb_entities",
    "kb_ontology_modules",
    "kb_ontology_links",
    "kb_ontology_processes",
    "kb_ontology_rules",
    "kb_ontology_audits",
    "kb_ontology_golden_cases",
    "kb_qos_policies",
}
CHINESE_CHAR_PATTERN = re.compile(r"[\u4e00-\u9fff]")


def test_all_kb_tables_registered_with_chinese_comments_and_no_fk() -> None:
    """验证 PR23 引入 kb_chunk_evidences 后 28 张规范核心表均已注册、表与列均含中文注释且无任何数据库物理外键。"""
    registered_tables = set(Base.metadata.tables.keys())
    assert len(EXPECTED_KB_TABLES) == 28
    assert EXPECTED_KB_TABLES == {t for t in registered_tables if t.startswith("kb_")}

    for table_name in sorted(EXPECTED_KB_TABLES):
        table = Base.metadata.tables[table_name]
        assert table.comment, f"数据表 {table_name} 缺少表注释"
        assert CHINESE_CHAR_PATTERN.search(table.comment), f"数据表 {table_name} 表注释未包含中文"
        assert len(table.foreign_keys) == 0, f"数据表 {table_name} 不应声明数据库级外键约束"

        for column in table.columns:
            assert column.comment, f"数据表 {table_name}.{column.name} 缺少列注释"
            assert CHINESE_CHAR_PATTERN.search(column.comment), f"数据表 {table_name}.{column.name} 列注释未包含中文"


def test_hot_tables_declare_postgresql_fillfactor_80() -> None:
    """验证高频更新热表均声明 PostgreSQL fillfactor=80。"""
    for hot_table in ("kb_documents", "kb_bindings", "kb_catalogs", "kb_active_pointers"):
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


def test_bitemporal_kb_ontology_rule_persistence_and_shanghai_to_dict(isolated_db: Path) -> None:
    """验证双时态 KbOntologyRule 持久化及 CustomBaseModel.to_dict() 的上海时间格式化。"""
    del isolated_db

    async def _run() -> None:
        """写入并回查双时态本体规则记录，验证上海时区换算与字典序列化结果。"""
        rule_uid = deterministic_uuid5("rule", "t1", "kb1", "doc1", 1)
        valid_from_utc = datetime(2026, 5, 1, 0, 0, 0, tzinfo=UTC)
        valid_to_utc = datetime(2027, 5, 1, 0, 0, 0, tzinfo=UTC)
        system_from_utc = datetime(2026, 6, 15, 2, 30, 45, tzinfo=UTC)

        async with db_session.AsyncSessionLocal() as db:
            rule = KbOntologyRule(
                rule_uid=rule_uid,
                tenant_id="t1",
                kb_id="kb1",
                module_code="default",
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
                    },
                ],
                except_if_json=[
                    {
                        "field": "environment",
                        "op": "==",
                        "value": "indoor",
                    },
                ],
                evidence_refs_json=["chunk-001"],
                review_status=OntologyReviewStatus.APPROVED.value,
                valid_from=valid_from_utc,
                valid_to=valid_to_utc,
                system_from=system_from_utc,
                system_to=None,
            )
            db.add(rule)
            await db.commit()

        async with db_session.AsyncSessionLocal() as db:
            loaded = (
                await db.execute(
                    select(KbOntologyRule).where(KbOntologyRule.rule_uid == rule_uid),
                )
            ).scalar_one()
            serialized = loaded.to_dict()

            assert serialized["rule_uid"] == rule_uid
            assert serialized["review_status"] == OntologyReviewStatus.APPROVED.value
            assert serialized["valid_from"] == "2026-05-01 08:00:00"
            assert serialized["valid_to"] == "2027-05-01 08:00:00"
            assert serialized["system_from"] == "2026-06-15 10:30:45"
            assert serialized["system_to"] is None
            assert re.fullmatch(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}", serialized["create_time"])
            assert re.fullmatch(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}", serialized["update_time"])

    asyncio.run(_run())


def test_kb_concept_relation_kind_uses_concept_relation_type_enum_default(isolated_db: Path) -> None:
    """验证 KbConcept.relation_kind 列默认值为 ConceptRelationType.IS_A.value 并可持久化。"""
    del isolated_db

    relation_col = KbConcept.__table__.columns["relation_kind"]
    assert relation_col.default is not None
    assert relation_col.default.arg == ConceptRelationType.IS_A.value

    async def _run() -> None:
        """插入未显式指定 relation_kind 的概念记录，验证落库值为 is_a。"""
        concept_uid = generate_uuid7()
        async with db_session.AsyncSessionLocal() as db:
            concept = KbConcept(
                concept_uid=concept_uid,
                tenant_id="tenant-ont",
                kb_id="kb-ont",
                concept_code="concept_root",
                canonical_label="通用根概念",
            )
            db.add(concept)
            await db.commit()

        async with db_session.AsyncSessionLocal() as db:
            loaded = (await db.execute(select(KbConcept).where(KbConcept.concept_uid == concept_uid))).scalar_one()
            assert loaded.relation_kind == ConceptRelationType.IS_A.value

    asyncio.run(_run())
