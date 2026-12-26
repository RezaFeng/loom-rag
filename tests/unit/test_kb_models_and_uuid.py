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
from app.core.enums import BBoxPrecision, ContentLayer, OntologyReviewStatus
from app.db import session as db_session
from app.models.base import Base
from app.models.document import KbDocChunk
from app.models.ontology import KbOntologyRule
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
    "kb_doc_references",
    "kb_ingest_runs",
    "kb_ingest_submissions",
    "kb_doc_builds",
    "kb_active_pointers",
    "kb_doc_chunks",
    "kb_doc_trees",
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


def test_all_26_kb_tables_registered_with_chinese_comments_and_no_fk() -> None:
    """验证 26 张规范核心表均已注册、表与列均含中文注释且无任何数据库物理外键。"""
    registered_tables = set(Base.metadata.tables.keys())
    assert len(EXPECTED_KB_TABLES) == 26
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


def test_kb_doc_chunk_persistence_and_composite_indexes(isolated_db: Path) -> None:
    """验证 KbDocChunk 复合索引定义及跨会话持久化回读能力。"""
    del isolated_db

    table = Base.metadata.tables["kb_doc_chunks"]
    index_columns = {idx.name: [col.name for col in idx.columns] for idx in table.indexes}
    assert index_columns["idx_kb_doc_chunks_scope_build"] == ["tenant_id", "kb_id", "build_uid"]
    assert index_columns["idx_kb_doc_chunks_doc_build"] == ["tenant_id", "doc_uid", "build_uid"]
    assert index_columns["idx_kb_doc_chunks_tenant_chunk"] == ["tenant_id", "chunk_uid"]

    async def _run() -> None:
        """写入并跨会话回读 KbDocChunk 记录，校验默认值与 JSON 字段完整性。"""
        doc_uid = generate_uuid7()
        build_uid = generate_uuid7()
        chunk_uid = deterministic_uuid5("chunk", build_uid, 0)

        async with db_session.AsyncSessionLocal() as db:
            chunk = KbDocChunk(
                tenant_id="tenant-chunk",
                kb_id="kb-general",
                doc_uid=doc_uid,
                doc_version=1,
                build_uid=build_uid,
                chunk_uid=chunk_uid,
                chunk_index=0,
                node_id="node-1",
                parent_node_id="root",
                doc_title="企业知识库通用操作指南",
                doc_series="STD-2026-001",
                doc_year=2026,
                heading_path=["总则", "第 1 条"],
                page_no=2,
                bbox_precision=BBoxPrecision.EXACT_ELEMENT.value,
                bbox_json=[
                    {
                        "page_no": 2,
                        "bbox": [10.0, 20.0, 200.0, 80.0],
                    },
                ],
                content_layer=ContentLayer.BODY.value,
                content_text="总则 > 第 1 条\n通用业务操作规范正文内容。",
                raw_text="通用业务操作规范正文内容。",
                kv_header="适用范围：通用业务线",
                tags_json=["doc_type:guide", "subject:operations"],
                token_count=18,
                token_vector_json={
                    "通用": 0.6,
                    "规范": 0.8,
                },
                content_hash="b" * 64,
            )
            db.add(chunk)
            await db.commit()

        async with db_session.AsyncSessionLocal() as db:
            loaded = (
                await db.execute(
                    select(KbDocChunk).where(
                        KbDocChunk.tenant_id == "tenant-chunk",
                        KbDocChunk.chunk_uid == chunk_uid,
                    ),
                )
            ).scalar_one()
            assert loaded.doc_uid == doc_uid
            assert loaded.build_uid == build_uid
            assert loaded.heading_path == ["总则", "第 1 条"]
            assert loaded.bbox_precision == BBoxPrecision.EXACT_ELEMENT.value
            assert loaded.content_layer == ContentLayer.BODY.value
            assert loaded.tags_json == ["doc_type:guide", "subject:operations"]
            assert loaded.token_vector_json == {
                "通用": 0.6,
                "规范": 0.8,
            }

    asyncio.run(_run())
