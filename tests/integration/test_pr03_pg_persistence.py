# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 18:40:00
# @Author  : yangyuexiong
# @File    : test_pr03_pg_persistence.py
"""PR03 真实 PostgreSQL 持久化与并发约束集成验收测试（PR03-AC01..PR03-AC09）。"""

from __future__ import annotations

import asyncio
import os
import subprocess
import sys
import time
from collections.abc import Generator
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import asyncpg
import pytest
from fastapi.testclient import TestClient
from sqlalchemy import select, text
from sqlalchemy.exc import IntegrityError, ProgrammingError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.core.config import BaseConfig
from app.core.custom_exception import CustomException
from app.core.enums import AuthMode, BuildStatus, IngestRunStatus, OutboxTargetStatus
from app.db import session as db_session_module
from app.integrations.storage import RustFSClient
from app.main import create_app
from app.models.access import KbAuditLog
from app.models.base import shanghai_now
from app.models.catalog import KbDirectory
from app.models.document import (
    KbActivePointer,
    KbDocBuild,
    KbDocument,
    KbDocVersion,
    KbIngestRun,
    KbIngestSubmission,
)
from app.models.outbox import KbOutboxEvent
from app.models.release import KbBinding
from app.services.access import create_api_credential, record_audit_log, revoke_api_credential
from app.services.catalog import create_directory_node, create_knowledge_base, update_directory_cas
from app.services.operations import get_or_create_qos_policy, update_qos_policy
from app.services.releases import ensure_default_binding, register_immutable_release, switch_binding_cas
from app.utils.uuid_tools import generate_uuid7

pytestmark = pytest.mark.skipif(
    os.getenv("KB_RUN_REAL_INTEGRATION") != "1",
    reason="仅在显式开启 KB_RUN_REAL_INTEGRATION=1 的真实 PostgreSQL 集成环境运行",
)

REPO_ROOT = Path(__file__).resolve().parents[2]
PG_HOST = os.getenv("PR03_PG_HOST") or os.getenv("POSTGRESQL_HOSTNAME") or "127.0.0.1"
PG_PORT = int(os.getenv("PR03_PG_PORT") or os.getenv("POSTGRESQL_PORT") or "25432")
PG_USER = os.getenv("PR03_PG_USER") or os.getenv("POSTGRESQL_USERNAME") or "ragpro"
PG_PASSWORD = os.getenv("PR03_PG_PASSWORD") or os.getenv("POSTGRESQL_PASSWORD") or "ragpro_dev_password"
PG_TEST_DB = os.getenv("PR03_PG_DB", "loom_rag_pr03_test")


def _pg_env(db_name: str) -> dict[str, str]:
    """构造指向隔离 PostgreSQL 测试库的环境变量字典。"""
    env = os.environ.copy()
    env.update(
        {
            "ENV": "test",
            "DB_BACKEND": "postgresql",
            "POSTGRESQL_HOSTNAME": PG_HOST,
            "POSTGRESQL_PORT": str(PG_PORT),
            "POSTGRESQL_USERNAME": PG_USER,
            "POSTGRESQL_PASSWORD": PG_PASSWORD,
            "POSTGRESQL_DATABASE": db_name,
        },
    )
    return env


def _pg_async_url(db_name: str) -> str:
    """构造 asyncpg 异步连接串。"""
    return f"postgresql+asyncpg://{PG_USER}:{PG_PASSWORD}@{PG_HOST}:{PG_PORT}/{db_name}"


async def _exec_pg_admin_statements(statements: list[str]) -> None:
    """通过 asyncpg 直连 postgres 管理库执行隔离测试库建库/删库 DDL。"""
    conn = await asyncpg.connect(
        host=PG_HOST,
        port=PG_PORT,
        user=PG_USER,
        password=PG_PASSWORD,
        database="postgres",
    )
    try:
        for sql in statements:
            await conn.execute(sql)
    finally:
        await conn.close()


def _recreate_pg_db(db_name: str) -> None:
    """安全终止残留连接并重建隔离测试库。"""
    terminate_sql = f"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '{db_name}' AND pid <> pg_backend_pid();"  # noqa: S608
    asyncio.run(
        _exec_pg_admin_statements(
            [
                terminate_sql,
                f"DROP DATABASE IF EXISTS {db_name};",
                f"CREATE DATABASE {db_name};",
            ],
        ),
    )


def _drop_pg_db(db_name: str) -> None:
    """清理测试完成后残留的隔离测试库。"""
    terminate_sql = f"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '{db_name}' AND pid <> pg_backend_pid();"  # noqa: S608
    asyncio.run(
        _exec_pg_admin_statements(
            [
                terminate_sql,
                f"DROP DATABASE IF EXISTS {db_name};",
            ],
        ),
    )


def _run_alembic(db_name: str, *args: str) -> subprocess.CompletedProcess[str]:
    """针对指定 PG 数据库运行 Alembic 子命令。"""
    return subprocess.run(  # noqa: S603
        [sys.executable, "-m", "alembic", *args],
        cwd=REPO_ROOT,
        env=_pg_env(db_name),
        check=True,
        capture_output=True,
        text=True,
    )


@pytest.fixture
def pg_head_db() -> Generator[str, None, None]:
    """提供已升级至 Alembic head 的干净 PostgreSQL 隔离测试库。"""
    _recreate_pg_db(PG_TEST_DB)
    _run_alembic(PG_TEST_DB, "upgrade", "head")
    try:
        yield PG_TEST_DB
    finally:
        _drop_pg_db(PG_TEST_DB)


def test_pr03_ac01_pg_empty_and_stateful_migrations_and_alembic_check() -> None:
    """PR03-AC01：验证 PG 空库升级、0004 带存量数据升级至 0005、alembic check 与布尔 server_default。"""
    _recreate_pg_db(PG_TEST_DB)
    try:
        # 1. 空库升级到 head 并校验 alembic check 与 28 张表 + 布尔列 server_default
        _run_alembic(PG_TEST_DB, "upgrade", "head")
        check_res = _run_alembic(PG_TEST_DB, "check")
        assert "No new upgrade operations detected" in check_res.stdout

        async def _verify_empty_schema() -> None:
            engine = create_async_engine(_pg_async_url(PG_TEST_DB))
            try:
                async with engine.connect() as conn:
                    tables = set(
                        (
                            await conn.execute(
                                text("SELECT tablename FROM pg_tables WHERE schemaname = 'public' AND tablename LIKE 'kb_%'"),
                            )
                        )
                        .scalars()
                        .all(),
                    )
                    assert len(tables) == 28
                    assert "kb_raw_objects" in tables
                    assert "kb_chunk_evidences" in tables
                    assert "kb_doc_chunks" not in tables
                    assert "kb_pending_lineage_tombstones" not in tables
                    assert "kb_canonical_tags" not in tables
                    assert "kb_assertions" not in tables

                    bool_defaults = dict(
                        (
                            await conn.execute(
                                text(
                                    "SELECT table_name || '.' || column_name, column_default "
                                    "FROM information_schema.columns "
                                    "WHERE table_schema = 'public' AND data_type = 'boolean'",
                                ),
                            )
                        ).all(),
                    )
                    assert bool_defaults["kb_credentials.allow_historical"] == "false"
                    assert bool_defaults["kb_credentials.revoked"] == "false"
                    assert bool_defaults["kb_catalogs.ontology_enabled"] == "true"
                    assert bool_defaults["kb_ontology_golden_cases.enabled"] == "true"
                    assert bool_defaults["kb_qos_policies.pause_bulk"] == "false"
            finally:
                await engine.dispose()

        asyncio.run(_verify_empty_schema())

        # 2. 重建库升级到 0004，灌入存量文档、构建、墓碑、标签、断言后再升级至 0005
        _recreate_pg_db(PG_TEST_DB)
        _run_alembic(PG_TEST_DB, "upgrade", "0004")

        verifiable_doc_uid = generate_uuid7()
        verifiable_build_uid = generate_uuid7()
        unverifiable_doc_uid = generate_uuid7()
        unverifiable_build_uid = generate_uuid7()
        assertion_uid = generate_uuid7()
        concept_uid = generate_uuid7()

        async def _seed_0004_data() -> None:
            engine = create_async_engine(_pg_async_url(PG_TEST_DB))
            now_dt = datetime.now(UTC)
            now_ts = int(time.time())
            try:
                async with engine.begin() as conn:
                    await conn.execute(
                        text(
                            "INSERT INTO kb_releases (tenant_id, kb_id, release_code, release_version, release_status, "
                            "compiled_digest, dependency_lock_json, definition_json, index_contract_json, creator, "
                            "create_time, update_time, create_timestamp, update_timestamp, is_deleted, status) "
                            "VALUES ('t-legacy', 'kb-legacy', 'default@1', 1, 'PUBLISHED', 'dig-1', "
                            '\'{"console_meta": {"name": "存量知识库", "ontology_enabled": true}}\'::jsonb, '
                            "'{}'::jsonb, '{}'::jsonb, 'system', :now_dt, :now_dt, :now_ts, :now_ts, 0, 1)",
                        ),
                        {"now_dt": now_dt, "now_ts": now_ts},
                    )
                    await conn.execute(
                        text(
                            "INSERT INTO kb_bindings (tenant_id, kb_id, active_release_code, active_generation, revision, "
                            "create_time, update_time, create_timestamp, update_timestamp, is_deleted, status) "
                            "VALUES ('t-legacy', 'kb-legacy', 'default@1', 1, 1, :now_dt, :now_dt, :now_ts, :now_ts, 0, 1)",
                        ),
                        {"now_dt": now_dt, "now_ts": now_ts},
                    )
                    # 可核实构建文档
                    await conn.execute(
                        text(
                            "INSERT INTO kb_documents (doc_uid, tenant_id, kb_id, client_doc_id, title, mime_type, "
                            "doc_sha256, latest_version, active_version, active_build_uid, lifecycle_status, ingest_status, "
                            "processing_epoch, crash_count, raw_object_key, docpack_object_key, "
                            "create_time, update_time, create_timestamp, update_timestamp, is_deleted, status) "
                            "VALUES (:doc_uid, 't-legacy', 'kb-legacy', 'legacy-ok', '可核实存量文档', 'text/markdown', "
                            "'aaaa1111bbbb2222cccc3333dddd4444eeee5555ffff66667777888899990000', 1, 1, :build_uid, 'ACTIVE', 'COMPLETED', "
                            "1, 0, 'aa/aa/raw-ok', 'aa/aa/pack-ok.zip', :now_dt, :now_dt, :now_ts, :now_ts, 0, 1)",
                        ),
                        {"doc_uid": verifiable_doc_uid, "build_uid": verifiable_build_uid, "now_dt": now_dt, "now_ts": now_ts},
                    )
                    await conn.execute(
                        text(
                            "INSERT INTO kb_doc_builds (tenant_id, kb_id, doc_uid, doc_version, generation, build_uid, "
                            "raw_object_key, docpack_object_key, chunk_count, manifest_json, "
                            "create_time, update_time, create_timestamp, update_timestamp, is_deleted, status) "
                            "VALUES ('t-legacy', 'kb-legacy', :doc_uid, 1, 1, :build_uid, 'aa/aa/raw-ok', 'aa/aa/pack-ok.zip', 5, '{}'::jsonb, "
                            ":now_dt, :now_dt, :now_ts, :now_ts, 0, 1)",
                        ),
                        {"doc_uid": verifiable_doc_uid, "build_uid": verifiable_build_uid, "now_dt": now_dt, "now_ts": now_ts},
                    )
                    # 无法核实构建文档（chunk_count=0 且无 docpack）-> 升级后禁止自动激活
                    await conn.execute(
                        text(
                            "INSERT INTO kb_documents (doc_uid, tenant_id, kb_id, client_doc_id, title, mime_type, "
                            "doc_sha256, latest_version, active_version, active_build_uid, lifecycle_status, ingest_status, "
                            "processing_epoch, crash_count, raw_object_key, docpack_object_key, "
                            "create_time, update_time, create_timestamp, update_timestamp, is_deleted, status) "
                            "VALUES (:doc_uid, 't-legacy', 'kb-legacy', 'legacy-unverified', '不可核实存量文档', 'text/markdown', "
                            "'bbbb1111bbbb2222cccc3333dddd4444eeee5555ffff66667777888899990000', 1, 1, :build_uid, 'ACTIVE', 'COMPLETED', "
                            "1, 0, '', NULL, :now_dt, :now_dt, :now_ts, :now_ts, 0, 1)",
                        ),
                        {"doc_uid": unverifiable_doc_uid, "build_uid": unverifiable_build_uid, "now_dt": now_dt, "now_ts": now_ts},
                    )
                    await conn.execute(
                        text(
                            "INSERT INTO kb_doc_builds (tenant_id, kb_id, doc_uid, doc_version, generation, build_uid, "
                            "raw_object_key, docpack_object_key, chunk_count, manifest_json, "
                            "create_time, update_time, create_timestamp, update_timestamp, is_deleted, status) "
                            "VALUES ('t-legacy', 'kb-legacy', :doc_uid, 1, 1, :build_uid, '', NULL, 0, '{}'::jsonb, "
                            ":now_dt, :now_dt, :now_ts, :now_ts, 0, 1)",
                        ),
                        {"doc_uid": unverifiable_doc_uid, "build_uid": unverifiable_build_uid, "now_dt": now_dt, "now_ts": now_ts},
                    )
                    # 存量墓碑
                    await conn.execute(
                        text(
                            "INSERT INTO kb_pending_lineage_tombstones (tenant_id, kb_id, target_std_key, target_max_year, "
                            "declared_by_doc_uid, rel_type, effective_date, "
                            "create_time, update_time, create_timestamp, update_timestamp, is_deleted, status) "
                            "VALUES ('t-legacy', 'kb-legacy', 'GB/T 35273', 2020, :doc_uid, 'SUPERSEDES', '2026-01-01', "
                            ":now_dt, :now_dt, :now_ts, :now_ts, 0, 1)",
                        ),
                        {"doc_uid": verifiable_doc_uid, "now_dt": now_dt, "now_ts": now_ts},
                    )
                    # 存量标准标签（含归并关系）
                    await conn.execute(
                        text(
                            "INSERT INTO kb_canonical_tags (id, tenant_id, kb_id, dimension, canonical_name, aliases_json, doc_freq, merged_into_id, "
                            "create_time, update_time, create_timestamp, update_timestamp, is_deleted, status) "
                            "VALUES (101, 't-legacy', 'kb-legacy', 'subject', '信息安全', '[\"InfoSec\"]'::jsonb, 4, NULL, "
                            ":now_dt, :now_dt, :now_ts, :now_ts, 0, 1), "
                            "(102, 't-legacy', 'kb-legacy', 'subject', '网络安全', '[]'::jsonb, 2, 101, "
                            ":now_dt, :now_dt, :now_ts, :now_ts, 0, 1)",
                        ),
                        {"now_dt": now_dt, "now_ts": now_ts},
                    )
                    # 存量断言
                    await conn.execute(
                        text(
                            "INSERT INTO kb_assertions (assertion_uid, tenant_id, kb_id, doc_uid, doc_version, build_uid, node_id, "
                            "subject_ref, predicate, target_concept_uid, all_of_json, except_if_json, evidence_refs_json, "
                            "review_status, system_from, create_time, update_time, create_timestamp, update_timestamp, is_deleted, status) "
                            "VALUES (:assertion_uid, 't-legacy', 'kb-legacy', :doc_uid, 1, :build_uid, 'sec-1', "
                            "'clause:1', 'APPLIES_TO', :concept_uid, '[]'::jsonb, '[]'::jsonb, '[\"ref-1\"]'::jsonb, "
                            "'APPROVED', :now_dt, :now_dt, :now_dt, :now_ts, :now_ts, 0, 1)",
                        ),
                        {
                            "assertion_uid": assertion_uid,
                            "doc_uid": verifiable_doc_uid,
                            "build_uid": verifiable_build_uid,
                            "concept_uid": concept_uid,
                            "now_dt": now_dt,
                            "now_ts": now_ts,
                        },
                    )
            finally:
                await engine.dispose()

        asyncio.run(_seed_0004_data())
        _run_alembic(PG_TEST_DB, "upgrade", "head")
        check_stateful = _run_alembic(PG_TEST_DB, "check")
        assert "No new upgrade operations detected" in check_stateful.stdout

        async def _verify_stateful_migration() -> None:
            engine = create_async_engine(_pg_async_url(PG_TEST_DB))
            try:
                async with engine.connect() as conn:
                    # 验证墓碑并入 kb_doc_references
                    ref_row = (
                        (
                            await conn.execute(
                                text(
                                    "SELECT src_doc_uid, dst_std_key, target_max_year, rel_type, effective_date "
                                    "FROM kb_doc_references WHERE tenant_id = 't-legacy' AND dst_std_key = 'GB/T 35273'",
                                ),
                            )
                        )
                        .mappings()
                        .one()
                    )
                    assert ref_row["src_doc_uid"] == verifiable_doc_uid
                    assert int(ref_row["target_max_year"]) == 2020
                    assert ref_row["rel_type"] == "SUPERSEDES"
                    assert ref_row["effective_date"] == date(2026, 1, 1)

                    # 验证标签并入 kb_concepts 且保留归并指向
                    tag_rows = (
                        (
                            await conn.execute(
                                text(
                                    "SELECT concept_uid, canonical_label, dimension, doc_freq, merged_into_concept_uid "
                                    "FROM kb_concepts WHERE tenant_id = 't-legacy' AND dimension = 'subject'",
                                ),
                            )
                        )
                        .mappings()
                        .all()
                    )
                    by_label = {r["canonical_label"]: r for r in tag_rows}
                    assert set(by_label.keys()) == {"信息安全", "网络安全"}
                    assert by_label["网络安全"]["merged_into_concept_uid"] == by_label["信息安全"]["concept_uid"]

                    # 验证断言迁移至 kb_ontology_modules + kb_ontology_rules
                    mod_count = (
                        await conn.execute(
                            text("SELECT COUNT(*) FROM kb_ontology_modules WHERE tenant_id = 't-legacy' AND module_code = 'default'"),
                        )
                    ).scalar_one()
                    assert mod_count == 1
                    rule_row = (
                        (
                            await conn.execute(
                                text("SELECT rule_uid, review_status, doc_uid FROM kb_ontology_rules WHERE rule_uid = :uid"),
                                {"uid": assertion_uid},
                            )
                        )
                        .mappings()
                        .one()
                    )
                    assert rule_row["doc_uid"] == verifiable_doc_uid
                    assert rule_row["review_status"] == "APPROVED"

                    # 验证 kb_catalogs 与 kb_doc_versions 回填
                    cat_name = (
                        await conn.execute(
                            text("SELECT name FROM kb_catalogs WHERE tenant_id = 't-legacy' AND kb_id = 'kb-legacy'"),
                        )
                    ).scalar_one()
                    assert cat_name == "存量知识库"

                    ver_count = (
                        await conn.execute(
                            text("SELECT COUNT(*) FROM kb_doc_versions WHERE tenant_id = 't-legacy'"),
                        )
                    ).scalar_one()
                    assert ver_count == 2

                    # 验证仅可核实构建写入 kb_active_pointers，不可核实构建禁止自动激活
                    ptrs = (
                        await conn.execute(
                            text("SELECT doc_uid, active_build_uid FROM kb_active_pointers WHERE tenant_id = 't-legacy'"),
                        )
                    ).all()
                    assert ptrs == [(verifiable_doc_uid, verifiable_build_uid)]
            finally:
                await engine.dispose()

        asyncio.run(_verify_stateful_migration())
    finally:
        _drop_pg_db(PG_TEST_DB)


def test_pr03_ac02_pg_concurrent_client_doc_id_and_cross_kb_isolation(pg_head_db: str) -> None:
    """PR03-AC02：双 PG 会话并发插入同库相同 client_doc_id 唯一冲突、跨库独立创建成功。"""

    async def _run() -> None:
        engine = create_async_engine(_pg_async_url(pg_head_db))
        factory = async_sessionmaker(engine, expire_on_commit=False)
        try:

            async def _insert_doc(kb_id: str, client_doc_id: str) -> str:
                async with factory() as db:
                    doc = KbDocument(
                        doc_uid=generate_uuid7(),
                        tenant_id="t-ac02",
                        kb_id=kb_id,
                        client_doc_id=client_doc_id,
                        title=f"Doc {client_doc_id}",
                        mime_type="text/markdown",
                        doc_sha256="a" * 64,
                        raw_object_key="aa/aa/raw",
                    )
                    db.add(doc)
                    await db.commit()
                    return doc.doc_uid

            # 并发双会话同库相同 client_doc_id -> 唯一胜出，另一个触发 IntegrityError
            results = await asyncio.gather(
                _insert_doc("kb-alpha", "shared-biz-id"),
                _insert_doc("kb-alpha", "shared-biz-id"),
                return_exceptions=True,
            )
            successes = [r for r in results if isinstance(r, str)]
            errors = [r for r in results if isinstance(r, IntegrityError)]
            assert len(successes) == 1
            assert len(errors) == 1

            # 跨库相同 client_doc_id 合法独立创建
            bravo_uid = await _insert_doc("kb-bravo", "shared-biz-id")
            assert bravo_uid != successes[0]
        finally:
            await engine.dispose()

    asyncio.run(_run())


def test_pr03_ac03_pg_directory_cas_cycle_and_credential_revocation(
    pg_head_db: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PR03-AC03：同 revision 目录并发编辑 CAS 冲突、成环拒绝、PG 凭证鉴权及吊销后立即 401 拒访。"""

    async def _run_dir_and_cred() -> tuple[str, str]:
        engine = create_async_engine(_pg_async_url(pg_head_db))
        factory = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with factory() as db:
                await create_knowledge_base(db, tenant_id="t-ac03", name="AC03库", kb_id="kb-ac03")
                dir_a = await create_directory_node(db, tenant_id="t-ac03", kb_id="kb-ac03", directory_uid="dir-a", name="根目录A")
                dir_b = await create_directory_node(
                    db,
                    tenant_id="t-ac03",
                    kb_id="kb-ac03",
                    directory_uid="dir-b",
                    parent_directory_uid=dir_a.directory_uid,
                    name="子目录B",
                )

            # 1. 双会话基于同一 revision=1 并发编辑 dir-a -> 一个成功，一个 409 冲突
            async def _edit_a(new_name: str) -> int:
                async with factory() as db:
                    updated = await update_directory_cas(
                        db,
                        tenant_id="t-ac03",
                        kb_id="kb-ac03",
                        directory_uid="dir-a",
                        expected_revision=1,
                        name=new_name,
                    )
                    return int(updated.revision)

            race_results = await asyncio.gather(_edit_a("并发名称1"), _edit_a("并发名称2"), return_exceptions=True)
            won = [r for r in race_results if isinstance(r, int)]
            conflicts = [r for r in race_results if isinstance(r, CustomException) and r.status_code == 409]
            assert won == [2]
            assert len(conflicts) == 1

            # 2. 尝试将 dir-a 的父目录设为子目录 dir-b 形成环 -> 400/40052 拒绝
            async with factory() as db:
                with pytest.raises(CustomException) as cycle_exc:
                    await update_directory_cas(
                        db,
                        tenant_id="t-ac03",
                        kb_id="kb-ac03",
                        directory_uid="dir-a",
                        expected_revision=2,
                        parent_directory_uid=dir_b.directory_uid,
                        update_parent=True,
                    )
                assert cycle_exc.value.status_code == 400
                assert cycle_exc.value.custom_code == 40052

            # 3. 在 PG 中签发开放接入凭证
            async with factory() as db:
                created_cred = await create_api_credential(
                    db,
                    tenant_id="t-ac03",
                    name="跨实例验证凭证",
                    scope="retrieve_only",
                    kb_id="kb-ac03",
                    authorized_kb_ids=["kb-ac03"],
                )
            return (str(created_cred["credential_uid"]), str(created_cred["secret_once"]))
        finally:
            await engine.dispose()

    cred_uid, raw_token = asyncio.run(_run_dir_and_cred())

    # 4. 通过真实 FastAPI 路由在 service_token 模式下验证 PG 凭证鉴权 -> 吊销后立即 401
    pg_cfg = BaseConfig(
        ENV="test",
        DB_BACKEND="postgresql",
        POSTGRESQL_HOSTNAME=PG_HOST,
        POSTGRESQL_PORT=PG_PORT,
        POSTGRESQL_USERNAME=PG_USER,
        POSTGRESQL_PASSWORD=PG_PASSWORD,
        POSTGRESQL_DATABASE=pg_head_db,
        AUTH_MODE=AuthMode.SERVICE_TOKEN,
        AUTH_GATEWAY_TOKEN="gw-bootstrap-token",
    )
    app = create_app(pg_cfg)
    pg_engine = create_async_engine(_pg_async_url(pg_head_db), poolclass=NullPool)
    pg_factory = async_sessionmaker(pg_engine, expire_on_commit=False)

    async def _override_pg_session() -> Any:
        async with pg_factory() as session:
            yield session

    app.dependency_overrides[db_session_module.get_db_session] = _override_pg_session
    del monkeypatch

    try:
        with TestClient(app) as client:
            ok_resp = client.get(
                "/v1/admin/kbs/kb-ac03/directories",
                headers={
                    "Authorization": f"Bearer {raw_token}",
                },
            )
            assert ok_resp.status_code == 200
            assert len(ok_resp.json()["data"]) == 1

            # 越权访问未授权知识库 -> 403/40301
            forbidden_resp = client.get(
                "/v1/admin/kbs/kb-other/directories",
                headers={
                    "Authorization": f"Bearer {raw_token}",
                },
            )
            assert forbidden_resp.status_code == 403
            assert forbidden_resp.json()["code"] == 40301

            # 在独立会话中吊销凭证
            async def _revoke() -> None:
                async with pg_factory() as db:
                    revoked = await revoke_api_credential(db, tenant_id="t-ac03", cred_id=cred_uid)
                    assert revoked["revoked"] is True

            asyncio.run(_revoke())

            # 吊销后新请求立即被 401/40101 拒绝
            revoked_resp = client.get(
                "/v1/admin/kbs/kb-ac03/directories",
                headers={
                    "Authorization": f"Bearer {raw_token}",
                },
            )
            assert revoked_resp.status_code == 401
            assert revoked_resp.json()["code"] == 40101
    finally:
        asyncio.run(pg_engine.dispose())


def test_pr03_ac04_pg_kb_default_binding_and_invalid_switch_rejection(pg_head_db: str) -> None:
    """PR03-AC04：创建知识库自动绑定默认已发布方案，提交无效引用或旧 revision 失败并保留原绑定。"""

    async def _run() -> None:
        engine = create_async_engine(_pg_async_url(pg_head_db))
        factory = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with factory() as db:
                created = await create_knowledge_base(db, tenant_id="t-ac04", name="绑定测试库", kb_id="kb-ac04")
                assert created["active_release_code"] == "console-init@1"
                assert created["active_generation"] == 1
                assert created["revision"] == 1

                # 无效发布引用 -> 404/40411
                with pytest.raises(CustomException) as missing_exc:
                    await switch_binding_cas(
                        db,
                        tenant_id="t-ac04",
                        kb_id="kb-ac04",
                        target_release_code="nonexistent@99",
                        expected_revision=1,
                    )
                assert missing_exc.value.status_code == 404

                # 登记第二个发布版本后用过期 revision=99 切换 -> 409/40911
                await register_immutable_release(
                    db,
                    tenant_id="t-ac04",
                    kb_id="kb-ac04",
                    release_code="console-v2@2",
                    release_version=2,
                    compiled_digest="d" * 64,
                    definition_json={},
                    index_contract_json={
                        "vector_provider": "qdrant",
                        "embedding": {"model": "embedding-default", "dimensions": 1024, "metric": "cosine"},
                        "allow_lexical_fallback": True,
                    },
                )
                with pytest.raises(CustomException) as stale_exc:
                    await switch_binding_cas(
                        db,
                        tenant_id="t-ac04",
                        kb_id="kb-ac04",
                        target_release_code="console-v2@2",
                        expected_revision=99,
                    )
                assert stale_exc.value.status_code == 409
                assert stale_exc.value.custom_code == 40911

            # 独立连接确认原绑定未被篡改
            async with factory() as verify_db:
                binding = (
                    await verify_db.execute(
                        select(KbBinding).where(KbBinding.tenant_id == "t-ac04", KbBinding.kb_id == "kb-ac04"),
                    )
                ).scalar_one()
                assert binding.active_release_code == "console-init@1"
                assert int(binding.revision) == 1
                assert int(binding.active_generation) == 1
        finally:
            await engine.dispose()

    asyncio.run(_run())


def test_pr03_ac05_pg_doc_version_submission_key_and_active_run_partial_unique(pg_head_db: str) -> None:
    """PR03-AC05：验证源版本唯一、提交幂等键唯一、在途任务部分唯一约束及终态后允许重建。"""

    async def _run() -> None:
        engine = create_async_engine(_pg_async_url(pg_head_db))
        factory = async_sessionmaker(engine, expire_on_commit=False)
        doc_uid = generate_uuid7()
        try:
            # 1. 源版本唯一约束
            async with factory() as db:
                db.add(
                    KbDocVersion(
                        tenant_id="t-ac05",
                        kb_id="kb-ac05",
                        doc_uid=doc_uid,
                        doc_version=1,
                        raw_sha256="1" * 64,
                        raw_object_key="11/11/raw",
                        byte_size=128,
                        mime_type="text/markdown",
                        title="v1",
                    ),
                )
                await db.commit()

            async with factory() as db:
                db.add(
                    KbDocVersion(
                        tenant_id="t-ac05",
                        kb_id="kb-ac05",
                        doc_uid=doc_uid,
                        doc_version=1,
                        raw_sha256="2" * 64,
                        raw_object_key="22/22/raw",
                        byte_size=256,
                        mime_type="text/markdown",
                        title="v1-dup",
                    ),
                )
                with pytest.raises(IntegrityError):
                    await db.commit()
                await db.rollback()

            # 2. 提交幂等键唯一约束
            run_1_uid = generate_uuid7()
            async with factory() as db:
                db.add(
                    KbIngestSubmission(
                        tenant_id="t-ac05",
                        kb_id="kb-ac05",
                        submission_key="idem-key-001",
                        request_digest="a" * 64,
                        intent="upload",
                        doc_uid=doc_uid,
                        doc_version=1,
                        run_uid=run_1_uid,
                    ),
                )
                await db.commit()

            async with factory() as db:
                db.add(
                    KbIngestSubmission(
                        tenant_id="t-ac05",
                        kb_id="kb-ac05",
                        submission_key="idem-key-001",
                        request_digest="b" * 64,
                        intent="upload",
                        doc_uid=doc_uid,
                        doc_version=1,
                        run_uid=generate_uuid7(),
                    ),
                )
                with pytest.raises(IntegrityError):
                    await db.commit()
                await db.rollback()

            # 3. 活动任务部分唯一索引：同目标同计划在途冲突，转终态后可重建
            async with factory() as db:
                db.add(
                    KbIngestRun(
                        run_uid=run_1_uid,
                        tenant_id="t-ac05",
                        kb_id="kb-ac05",
                        doc_uid=doc_uid,
                        doc_version=1,
                        generation=1,
                        release_code="default@1",
                        build_uid=None,
                        plan_digest="plan-abc",
                        run_status=IngestRunStatus.QUEUED.value,
                    ),
                )
                await db.commit()

            async with factory() as db:
                db.add(
                    KbIngestRun(
                        run_uid=generate_uuid7(),
                        tenant_id="t-ac05",
                        kb_id="kb-ac05",
                        doc_uid=doc_uid,
                        doc_version=1,
                        generation=1,
                        release_code="default@1",
                        build_uid=None,
                        plan_digest="plan-abc",
                        run_status=IngestRunStatus.RUNNING.value,
                    ),
                )
                with pytest.raises(IntegrityError):
                    await db.commit()
                await db.rollback()

            # 第一个任务转终态 SUCCEEDED 后，允许为同目标同计划创建新任务
            async with factory() as db:
                run_1 = (await db.execute(select(KbIngestRun).where(KbIngestRun.run_uid == run_1_uid))).scalar_one()
                run_1.run_status = IngestRunStatus.SUCCEEDED.value
                await db.commit()

            async with factory() as db:
                run_2_uid = generate_uuid7()
                db.add(
                    KbIngestRun(
                        run_uid=run_2_uid,
                        tenant_id="t-ac05",
                        kb_id="kb-ac05",
                        doc_uid=doc_uid,
                        doc_version=1,
                        generation=1,
                        release_code="default@1",
                        build_uid=None,
                        plan_digest="plan-abc",
                        run_status=IngestRunStatus.QUEUED.value,
                    ),
                )
                await db.commit()
        finally:
            await engine.dispose()

    asyncio.run(_run())


def test_pr03_ac06_pg_multi_epoch_builds_coexist_object_isolation_and_active_pointer(pg_head_db: str) -> None:
    """PR03-AC06：同源同代际不同 epoch 构建并存且对象路径按 build_uid 隔离；重复 (run_uid, epoch) 拒绝；每文档每代际唯一指针。"""

    async def _run() -> None:
        engine = create_async_engine(_pg_async_url(pg_head_db))
        factory = async_sessionmaker(engine, expire_on_commit=False)
        doc_uid = generate_uuid7()
        run_uid = generate_uuid7()
        build_1 = generate_uuid7()
        build_2 = generate_uuid7()
        sha = "f" * 64
        key_1 = RustFSClient.build_docpack_key(sha, doc_uid, 1, build_1)
        key_2 = RustFSClient.build_docpack_key(sha, doc_uid, 1, build_2)
        assert key_1 != key_2
        assert build_1 in key_1
        assert build_2 in key_2
        assert RustFSClient.build_parquet_key("t-ac06", "kb-ac06", build_1, "tbl-1") != RustFSClient.build_parquet_key(
            "t-ac06",
            "kb-ac06",
            build_2,
            "tbl-1",
        )

        try:
            async with factory() as db:
                db.add_all(
                    [
                        KbDocBuild(
                            tenant_id="t-ac06",
                            kb_id="kb-ac06",
                            doc_uid=doc_uid,
                            doc_version=1,
                            generation=1,
                            build_uid=build_1,
                            run_uid=run_uid,
                            run_epoch=1,
                            release_code="default@1",
                            build_status=BuildStatus.DISCARDED.value,
                            raw_object_key="ff/ff/raw",
                            docpack_object_key=key_1,
                            chunk_count=3,
                            manifest_json={},
                        ),
                        KbDocBuild(
                            tenant_id="t-ac06",
                            kb_id="kb-ac06",
                            doc_uid=doc_uid,
                            doc_version=1,
                            generation=1,
                            build_uid=build_2,
                            run_uid=run_uid,
                            run_epoch=2,
                            release_code="default@1",
                            build_status=BuildStatus.PUBLISHED.value,
                            raw_object_key="ff/ff/raw",
                            docpack_object_key=key_2,
                            chunk_count=3,
                            manifest_json={},
                        ),
                    ],
                )
                await db.commit()

            # 重复 (run_uid, run_epoch) 拒绝
            async with factory() as db:
                db.add(
                    KbDocBuild(
                        tenant_id="t-ac06",
                        kb_id="kb-ac06",
                        doc_uid=doc_uid,
                        doc_version=1,
                        generation=1,
                        build_uid=generate_uuid7(),
                        run_uid=run_uid,
                        run_epoch=2,
                        release_code="default@1",
                        build_status=BuildStatus.STAGING.value,
                        raw_object_key="ff/ff/raw",
                        chunk_count=0,
                        manifest_json={},
                    ),
                )
                with pytest.raises(IntegrityError):
                    await db.commit()
                await db.rollback()

            # 每文档每代际最多一条生效指针
            async with factory() as db:
                db.add(
                    KbActivePointer(
                        tenant_id="t-ac06",
                        kb_id="kb-ac06",
                        doc_uid=doc_uid,
                        generation=1,
                        active_build_uid=build_2,
                        active_doc_version=1,
                        expected_doc_version=1,
                        release_code="default@1",
                    ),
                )
                await db.commit()

            async with factory() as db:
                db.add(
                    KbActivePointer(
                        tenant_id="t-ac06",
                        kb_id="kb-ac06",
                        doc_uid=doc_uid,
                        generation=1,
                        active_build_uid=build_1,
                        active_doc_version=1,
                        expected_doc_version=1,
                        release_code="default@1",
                    ),
                )
                with pytest.raises(IntegrityError):
                    await db.commit()
                await db.rollback()
        finally:
            await engine.dispose()

    asyncio.run(_run())


def test_pr03_ac07_ac08_ac09_pg_outbox_audit_qos_and_retired_tables_removed(pg_head_db: str) -> None:
    """PR03-AC07/AC08/AC09：验证 Outbox 去重与到期扫描、审计日志完整性、QoS 持久化及退役表物理移除。"""

    async def _run() -> None:
        engine = create_async_engine(_pg_async_url(pg_head_db))
        factory = async_sessionmaker(engine, expire_on_commit=False)
        doc_uid = generate_uuid7()
        now = shanghai_now(naive=True)
        try:
            # AC07: Outbox 去重与按 (target_status, next_retry_at) 扫描
            async with factory() as db:
                db.add_all(
                    [
                        KbOutboxEvent(
                            tenant_id="t-ac07",
                            kb_id="kb-ac07",
                            doc_uid=doc_uid,
                            doc_version=1,
                            dedup_key="dedup-due-1",
                            event_type="UPSERT",
                            target_status=OutboxTargetStatus.RETRY_WAIT.value,
                            next_retry_at=now - timedelta(seconds=30),
                            last_error="timeout",
                        ),
                        KbOutboxEvent(
                            tenant_id="t-ac07",
                            kb_id="kb-ac07",
                            doc_uid=doc_uid,
                            doc_version=1,
                            dedup_key="dedup-future-2",
                            event_type="UPSERT",
                            target_status=OutboxTargetStatus.RETRY_WAIT.value,
                            next_retry_at=now + timedelta(minutes=10),
                        ),
                    ],
                )
                await db.commit()

            async with factory() as db:
                db.add(
                    KbOutboxEvent(
                        tenant_id="t-ac07",
                        kb_id="kb-ac07",
                        doc_uid=doc_uid,
                        doc_version=1,
                        dedup_key="dedup-due-1",
                        event_type="UPSERT",
                    ),
                )
                with pytest.raises(IntegrityError):
                    await db.commit()
                await db.rollback()

            async with factory() as db:
                due_events = list(
                    (
                        await db.execute(
                            select(KbOutboxEvent)
                            .where(
                                KbOutboxEvent.target_status == OutboxTargetStatus.RETRY_WAIT.value,
                                KbOutboxEvent.next_retry_at <= now,
                            )
                            .order_by(KbOutboxEvent.id.asc()),
                        )
                    )
                    .scalars()
                    .all(),
                )
                assert [ev.dedup_key for ev in due_events] == ["dedup-due-1"]

                # AC07: 审计日志包含主体、原因、前后状态与 trace_id
                audit = await record_audit_log(
                    db,
                    tenant_id="t-ac07",
                    kb_id="kb-ac07",
                    domain="operations",
                    command="replay_dead_outbox_target",
                    actor="admin-01",
                    resource_type="outbox_event",
                    resource_uid="dedup-due-1",
                    idempotency_key="replay-001",
                    before_state={"target_status": "DEAD"},
                    after_state={"target_status": "PENDING"},
                    reason="Qdrant 恢复后受审计重放",
                    trace_id="trace-ac07-001",
                    auto_commit=True,
                )
                loaded_audit = (await db.execute(select(KbAuditLog).where(KbAuditLog.audit_uid == audit.audit_uid))).scalar_one()
                assert loaded_audit.actor == "admin-01"
                assert loaded_audit.reason == "Qdrant 恢复后受审计重放"
                assert loaded_audit.before_state_json == {"target_status": "DEAD"}
                assert loaded_audit.after_state_json == {"target_status": "PENDING"}
                assert loaded_audit.trace_id == "trace-ac07-001"

                # AC08: QoS 策略跨会话持久化
                await update_qos_policy(
                    db,
                    tenant_id="t-ac07",
                    day_bulk_quota=2,
                    night_bulk_quota=6,
                    pause_bulk=True,
                    updated_by="ops-admin",
                )

            async with factory() as verify_db:
                persisted_qos = await get_or_create_qos_policy(verify_db, tenant_id="t-ac07")
                assert int(persisted_qos.day_bulk_quota) == 2
                assert int(persisted_qos.night_bulk_quota) == 6
                assert persisted_qos.pause_bulk is True
                assert int(persisted_qos.revision) == 2

            # AC09: 验证旧构建唯一约束已移除且 3 张退役表写入/查询直接报错
            async with engine.connect() as conn:
                constraints = set(
                    (
                        await conn.execute(
                            text(
                                "SELECT conname FROM pg_constraint WHERE conrelid = 'kb_doc_builds'::regclass",
                            ),
                        )
                    )
                    .scalars()
                    .all(),
                )
                assert "uq_kb_doc_builds_scope_doc_ver_gen" not in constraints
                assert "uq_kb_doc_builds_run_epoch" in constraints

                for query in (
                    "SELECT COUNT(*) FROM kb_pending_lineage_tombstones",
                    "SELECT COUNT(*) FROM kb_canonical_tags",
                    "SELECT COUNT(*) FROM kb_assertions",
                ):
                    with pytest.raises(ProgrammingError):
                        await conn.execute(text(query))
                    await conn.rollback()
        finally:
            await engine.dispose()

    asyncio.run(_run())


def test_pr03_audit_concurrency_cross_kb_and_version_backfill(pg_head_db: str) -> None:
    """复核 PR03-DOM-001/002/004 与 PR03-SPEC-02：并发兄弟目录防环、QoS 原子 CAS、并发默认绑定、伪造跨库父目录拒绝。"""

    async def _run() -> None:
        engine = create_async_engine(_pg_async_url(pg_head_db))
        factory = async_sessionmaker(engine, expire_on_commit=False)
        try:
            # 1. PR03-DOM-001: 双会话并发互设父目录 A.parent=B 与 B.parent=A -> 至少一方被拒绝且最终目录无环
            async with factory() as db:
                await create_knowledge_base(db, tenant_id="t-race", name="并发防环库", kb_id="kb-race")
                await create_knowledge_base(db, tenant_id="t-race", name="隔离库B", kb_id="kb-other")
                await create_directory_node(db, tenant_id="t-race", kb_id="kb-race", directory_uid="node-a", name="节点A")
                await create_directory_node(db, tenant_id="t-race", kb_id="kb-race", directory_uid="node-b", name="节点B")
                await create_directory_node(db, tenant_id="t-race", kb_id="kb-other", directory_uid="foreign-parent", name="外库目录")

            async def _reparent(target_uid: str, new_parent: str) -> str:
                async with factory() as db:
                    updated = await update_directory_cas(
                        db,
                        tenant_id="t-race",
                        kb_id="kb-race",
                        directory_uid=target_uid,
                        expected_revision=1,
                        parent_directory_uid=new_parent,
                        update_parent=True,
                    )
                    return f"{updated.directory_uid}->{updated.parent_directory_uid}"

            reparent_results = await asyncio.gather(
                _reparent("node-a", "node-b"),
                _reparent("node-b", "node-a"),
                return_exceptions=True,
            )
            reparent_ok = [r for r in reparent_results if isinstance(r, str)]
            reparent_err = [r for r in reparent_results if isinstance(r, CustomException) and r.status_code in (400, 409)]
            assert len(reparent_ok) == 1
            assert len(reparent_err) == 1

            async with factory() as verify_db:
                rows = list(
                    (
                        await verify_db.execute(
                            select(KbDirectory).where(KbDirectory.tenant_id == "t-race", KbDirectory.kb_id == "kb-race"),
                        )
                    )
                    .scalars()
                    .all(),
                )
                parent_map = {row.directory_uid: row.parent_directory_uid for row in rows}
                assert not (parent_map["node-a"] == "node-b" and parent_map["node-b"] == "node-a")

            # 2. PR03-SPEC-02 (AC02): 伪造跨库父目录引用必须被拒绝 (404/40413)
            async with factory() as db:
                with pytest.raises(CustomException) as cross_kb_exc:
                    await create_directory_node(
                        db,
                        tenant_id="t-race",
                        kb_id="kb-race",
                        directory_uid="child-forged",
                        parent_directory_uid="foreign-parent",
                        name="伪造跨库子目录",
                    )
                assert cross_kb_exc.value.status_code == 404
                assert cross_kb_exc.value.custom_code == 40413

            # 3. PR03-DOM-002: 双会话并发 update_qos_policy(expected_revision=1) -> 1 成功 (revision=2)，1 冲突 (409/40914)
            async with factory() as db:
                await get_or_create_qos_policy(db, tenant_id="t-race")

            async def _edit_qos(day_quota: int) -> int:
                async with factory() as db:
                    snap = await update_qos_policy(
                        db,
                        tenant_id="t-race",
                        day_bulk_quota=day_quota,
                        expected_revision=1,
                    )
                    return int(snap["policy_revision"])

            qos_results = await asyncio.gather(_edit_qos(3), _edit_qos(5), return_exceptions=True)
            qos_won = [r for r in qos_results if isinstance(r, int)]
            qos_conflicts = [r for r in qos_results if isinstance(r, CustomException) and r.status_code == 409 and r.custom_code == 40914]
            assert qos_won == [2]
            assert len(qos_conflicts) == 1

            # 4. PR03-DOM-004: 双会话并发首次调用 ensure_default_binding -> 无 500，均返回同一绑定与发布
            async def _ensure_fresh() -> tuple[str, str]:
                async with factory() as db:
                    binding, release = await ensure_default_binding(db, "t-race", "kb-fresh-race")
                    return (binding.active_release_code, release.release_code)

            binding_results = await asyncio.gather(_ensure_fresh(), _ensure_fresh())
            assert binding_results[0] == binding_results[1]
        finally:
            await engine.dispose()

    asyncio.run(_run())


def test_pr03_dom003_ac08_stateful_multi_version_backfill_and_reconciliation() -> None:
    """PR03-DOM-003 / PR03-AC08：0004 文档存在 active_version=1 与 latest_version=2 时升级 0005 回填两版源记录且无重复导入。"""
    _recreate_pg_db(PG_TEST_DB)
    try:
        _run_alembic(PG_TEST_DB, "upgrade", "0004")
        doc_uid = generate_uuid7()
        build_v1 = generate_uuid7()
        now_dt = datetime.now(UTC)
        now_ts = int(time.time())

        async def _seed_and_verify() -> None:
            engine = create_async_engine(_pg_async_url(PG_TEST_DB))
            try:
                async with engine.begin() as conn:
                    await conn.execute(
                        text(
                            "INSERT INTO kb_documents (doc_uid, tenant_id, kb_id, client_doc_id, title, mime_type, "
                            "doc_sha256, latest_version, active_version, active_build_uid, lifecycle_status, ingest_status, "
                            "processing_epoch, crash_count, raw_object_key, docpack_object_key, "
                            "create_time, update_time, create_timestamp, update_timestamp, is_deleted, status) "
                            "VALUES (:doc_uid, 't-mv', 'kb-mv', 'mv-doc', '双版本文档', 'text/markdown', "
                            "'cccc1111bbbb2222cccc3333dddd4444eeee5555ffff66667777888899990000', 2, 1, :build_v1, 'ACTIVE', 'FAILED', "
                            "1, 0, 'cc/cc/raw-v2', 'cc/cc/pack-v1.zip', :now_dt, :now_dt, :now_ts, :now_ts, 0, 1)",
                        ),
                        {"doc_uid": doc_uid, "build_v1": build_v1, "now_dt": now_dt, "now_ts": now_ts},
                    )
                    await conn.execute(
                        text(
                            "INSERT INTO kb_doc_builds (tenant_id, kb_id, doc_uid, doc_version, generation, build_uid, "
                            "raw_object_key, docpack_object_key, chunk_count, manifest_json, "
                            "create_time, update_time, create_timestamp, update_timestamp, is_deleted, status) "
                            "VALUES ('t-mv', 'kb-mv', :doc_uid, 1, 1, :build_v1, 'cc/cc/raw-v1', 'cc/cc/pack-v1.zip', 4, '{}'::jsonb, "
                            ":now_dt, :now_dt, :now_ts, :now_ts, 0, 1)",
                        ),
                        {"doc_uid": doc_uid, "build_v1": build_v1, "now_dt": now_dt, "now_ts": now_ts},
                    )
            finally:
                await engine.dispose()

        asyncio.run(_seed_and_verify())
        _run_alembic(PG_TEST_DB, "upgrade", "head")
        # 重复执行 upgrade head 确认幂等无重复导入
        _run_alembic(PG_TEST_DB, "upgrade", "head")

        async def _check() -> None:
            engine = create_async_engine(_pg_async_url(PG_TEST_DB))
            try:
                async with engine.connect() as conn:
                    versions = sorted(
                        (
                            await conn.execute(
                                text("SELECT doc_version FROM kb_doc_versions WHERE tenant_id = 't-mv' AND doc_uid = :doc_uid"),
                                {"doc_uid": doc_uid},
                            )
                        )
                        .scalars()
                        .all(),
                    )
                    assert versions == [1, 2]
                    ptr = (
                        (
                            await conn.execute(
                                text("SELECT active_doc_version, expected_doc_version, active_build_uid FROM kb_active_pointers WHERE doc_uid = :doc_uid"),
                                {"doc_uid": doc_uid},
                            )
                        )
                        .mappings()
                        .one()
                    )
                    assert int(ptr["active_doc_version"]) == 1
                    assert int(ptr["expected_doc_version"]) == 2
                    assert ptr["active_build_uid"] == build_v1
            finally:
                await engine.dispose()

        asyncio.run(_check())
    finally:
        _drop_pg_db(PG_TEST_DB)
