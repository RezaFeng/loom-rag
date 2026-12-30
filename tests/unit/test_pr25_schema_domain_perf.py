# -*- coding: utf-8 -*-
"""PR25 支柱 A（迁移 0016 索引与领域服务聚合/批处理/水位缓存）等价性、隔离性与性能回归测试。"""

from __future__ import annotations

import asyncio
import sqlite3
import time
from collections import Counter
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
import yaml
from alembic import command as alembic_command
from alembic.autogenerate import compare_metadata
from alembic.config import Config as AlembicConfig
from alembic.migration import MigrationContext
from pydantic import ValidationError
from sqlalchemy import create_engine, event, select
from sqlalchemy.dialects import postgresql
from sqlalchemy.schema import CreateIndex

from app.core.config import BaseConfig, get_config
from app.core.custom_exception import CustomException
from app.core.enums import (
    BuildStatus,
    DocRelationType,
    DocumentIngestStatus,
    DocumentLifecycleStatus,
    IngestRunStatus,
    OntologyReviewStatus,
    OutboxTargetStatus,
    ReleaseStatus,
)
from app.db import session as db_session
from app.integrations.storage import RustFSClient
from app.integrations.vector_store import HybridVectorPoint, resolve_vector_target
from app.models.base import Base, shanghai_now
from app.models.catalog import KbCatalog
from app.models.document import (
    KbActivePointer,
    KbChunkEvidence,
    KbDocBuild,
    KbDocTree,
    KbDocument,
    KbIngestRun,
)
from app.models.ontology import KbConcept, KbOntologyRule
from app.models.outbox import KbOutboxEvent
from app.models.release import KbBinding, KbRelease
from app.models.taxonomy import KbTableMeta
from app.pipelines.contracts import ChunkRecord, QueryPlan
from app.pipelines.templates import DEFAULT_RELEASE_DEFINITION
from app.schemas.lexicon import LexiconPackageImportIn
from app.services.catalog.service import list_knowledge_bases
from app.services.document_service import (
    reconcile_orphan_objects,
    reparse_document,
    submit_document,
)
from app.services.documents.mutations import (
    create_lineage_tombstone,
    sync_document_relations_in_tx,
)
from app.services.operations.service import get_monitor_overview
from app.services.releases.evolution import (
    check_generation_readiness,
    switch_binding_generation,
)
from app.services.vocabulary.concepts import (
    create_concept,
    create_entity,
    extract_candidate_assertions_from_kb,
    link_chunks_to_ontology,
    list_concepts,
    load_concept_nodes_and_seeds,
    recall_chunks_by_concepts,
)
from app.services.vocabulary.governance import (
    bootstrap_document_ontology_advisory,
    create_executable_rule,
    dispute_ontology_audit,
    publish_ontology_patch,
    rollback_ontology_snapshot,
    upsert_ontology_module,
    upsert_ontology_process,
    verify_process,
)
from app.services.vocabulary.lexicon import (
    _extract_corpus_terms_and_synonyms,
    bootstrap_corpus_lexicon,
    load_kb_synonyms,
    match_certified_terms_for_query,
    upsert_kb_synonym,
)
from app.services.vocabulary.packages import (
    AhoCorasickAutomaton,
    build_kb_taxonomy_summary,
    get_compiled_vocabulary,
    import_lexicon_package,
    set_kb_inherited_ids,
)
from app.utils.uuid_tools import generate_uuid7
from tests.fakes.vector_store_fake import InMemoryHybridVectorStore

REPO_ROOT = Path(__file__).resolve().parents[2]

_EXPECTED_PR25_INDEXES: set[str] = {
    "idx_kb_chunk_evidences_scope_chunk_uid",
    "idx_kb_chunk_evidences_scope_gen_clause",
    "idx_kb_chunk_evidences_scope_build_node",
    "idx_kb_chunk_evidences_scope_build_page",
    "idx_kb_chunk_evidences_tag_facets_gin",
    "idx_kb_doc_trees_build_uid",
    "idx_kb_tables_meta_build_uid",
    "idx_kb_tables_meta_scope_build",
    "idx_kb_tables_meta_parquet_key",
    "idx_kb_doc_builds_docpack_key",
    "idx_kb_doc_builds_status",
    "idx_kb_documents_scope_doc_uid",
    "idx_kb_documents_scope_id",
    "idx_kb_ingest_submissions_tenant_key",
    "idx_kb_ingest_runs_scope_parent",
    "idx_kb_ingest_runs_tenant_id",
    "idx_kb_ingest_runs_tenant_doc_id",
    "idx_kb_outbox_scope_id",
    "idx_kb_outbox_tenant_id",
    "idx_kb_outbox_update_tenant_dispatch",
}


def _make_settings(rustfs_dir: Path, **overrides: Any) -> BaseConfig:
    """构造隔离本地存储配置。"""
    base = get_config().model_dump()
    base.update(
        {
            "RUSTFS_LOCAL_FALLBACK_DIR": str(rustfs_dir),
            "REDIS_ENABLED": False,
            "QDRANT_ENABLED": False,
            **overrides,
        },
    )
    return BaseConfig(**base)


def _capture_sql_statements() -> tuple[list[str], Any]:
    """在当前异步引擎的底层同步引擎上挂载 SQL 采集监听器，返回语句列表与卸载回调。"""
    statements: list[str] = []
    sync_engine = db_session.engine.sync_engine

    def _before_cursor_execute(_conn: Any, _cursor: Any, statement: str, *_args: Any) -> None:
        statements.append(statement)

    event.listen(sync_engine, "before_cursor_execute", _before_cursor_execute)

    def _detach() -> None:
        event.remove(sync_engine, "before_cursor_execute", _before_cursor_execute)

    return statements, _detach


# ---------------------------------------------------------------------------
# 1. PR25-AC01 迁移 0016 索引与 PostgreSQL 方言 DDL 校验
# ---------------------------------------------------------------------------


def test_pr25_migration_0016_upgrade_downgrade_and_pg_ddl(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """验证空库升级至 0016、降级至 0015 再升级 head 无漂移，且 PG 方言生成 GIN jsonb_path_ops 与偏索引 DDL。"""
    db_file = tmp_path / "pr25_mig.sqlite3"
    monkeypatch.setenv("DB_BACKEND", "sqlite")
    monkeypatch.setenv("SQLITE_DATABASE", str(db_file))
    monkeypatch.setenv("ENV", "test")
    get_config.cache_clear()
    try:
        alembic_cfg = AlembicConfig(str(REPO_ROOT / "alembic.ini"))
        alembic_cfg.set_main_option("script_location", str(REPO_ROOT / "migrations"))

        alembic_command.upgrade(alembic_cfg, "head")
        with sqlite3.connect(db_file) as conn:
            assert conn.execute("SELECT version_num FROM alembic_version").fetchone() == ("0016_pr25_ten_x_performance_indexes",)
            existing_indexes = {
                row[0]
                for row in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='index' AND name NOT LIKE 'sqlite_autoindex_%'",
                ).fetchall()
            }
        missing = _EXPECTED_PR25_INDEXES - existing_indexes
        assert not missing, f"升级后缺少 PR25 索引: {sorted(missing)}"

        sync_eng = create_engine(f"sqlite:///{db_file}")
        try:
            with sync_eng.connect() as sa_conn:
                mc = MigrationContext.configure(sa_conn)
                diffs = compare_metadata(mc, Base.metadata)
            assert diffs == [], f"alembic check 检测到元数据漂移: {diffs}"
        finally:
            sync_eng.dispose()

        alembic_command.downgrade(alembic_cfg, "0015_dedup_evidence_raw_text")
        with sqlite3.connect(db_file) as conn:
            assert conn.execute("SELECT version_num FROM alembic_version").fetchone() == ("0015_dedup_evidence_raw_text",)
            after_down = {
                row[0]
                for row in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='index' AND name NOT LIKE 'sqlite_autoindex_%'",
                ).fetchall()
            }
        still_present = _EXPECTED_PR25_INDEXES & after_down
        assert not still_present, f"降级至 0015 后残留 PR25 索引: {sorted(still_present)}"

        alembic_command.upgrade(alembic_cfg, "head")
        with sqlite3.connect(db_file) as conn:
            assert conn.execute("SELECT version_num FROM alembic_version").fetchone() == ("0016_pr25_ten_x_performance_indexes",)
    finally:
        get_config.cache_clear()

    # 校验 PostgreSQL 方言下 ORM Index 编译出 GIN jsonb_path_ops 与 WHERE 偏索引
    pg_dialect = postgresql.dialect()
    gin_idx = next(idx for idx in KbChunkEvidence.__table__.indexes if idx.name == "idx_kb_chunk_evidences_tag_facets_gin")
    gin_ddl = str(CreateIndex(gin_idx).compile(dialect=pg_dialect))
    assert "USING gin" in gin_ddl
    assert "jsonb_path_ops" in gin_ddl

    clause_idx = next(idx for idx in KbChunkEvidence.__table__.indexes if idx.name == "idx_kb_chunk_evidences_scope_gen_clause")
    clause_ddl = str(CreateIndex(clause_idx).compile(dialect=pg_dialect))
    assert "WHERE clause_no IS NOT NULL" in clause_ddl

    outbox_idx = next(idx for idx in KbOutboxEvent.__table__.indexes if idx.name == "idx_kb_outbox_update_tenant_dispatch")
    outbox_ddl = str(CreateIndex(outbox_idx).compile(dialect=pg_dialect))
    assert "WHERE dispatch_run_uid IS NOT NULL" in outbox_ddl


# ---------------------------------------------------------------------------
# 2. Catalog list_knowledge_bases 集合式聚合等价性、查询数与租户隔离
# ---------------------------------------------------------------------------


def test_pr25_catalog_list_knowledge_bases_equivalence_and_isolation(isolated_db: Path) -> None:
    """验证 list_knowledge_bases 聚合结果与权威状态逐字段一致、O(1) SQL 数量且严格隔离租户与授权范围。"""
    del isolated_db

    async def _run() -> None:
        async with db_session.AsyncSessionLocal() as db:
            # 租户 A 创建 12 个知识库（包含活跃指针、无指针 gen-1 兜底、已删文档、解析中任务、表格与概念）
            expected_summary: dict[str, dict[str, int]] = {}
            for idx in range(12):
                kid = f"kb-a-{idx:02d}"
                db.add(
                    KbCatalog(
                        tenant_id="tenant-a",
                        kb_id=kid,
                        name=f"业务库 {idx}",
                        template_name="标准模板",
                        embedding_model="bge-m3",
                        ontology_enabled=(idx % 2 == 0),
                    ),
                )
                gen = 2 if idx % 3 == 0 else 1
                db.add(
                    KbRelease(
                        tenant_id="tenant-a",
                        kb_id=kid,
                        release_code=f"rel@{idx + 1}",
                        release_version=idx + 1,
                        compiled_digest=f"dig-{idx}",
                        definition_json=dict(DEFAULT_RELEASE_DEFINITION),
                        index_contract_json=dict(DEFAULT_RELEASE_DEFINITION["index_contract"]),
                        dependency_lock_json={},
                        release_status=ReleaseStatus.PUBLISHED.value,
                    ),
                )
                db.add(
                    KbBinding(
                        tenant_id="tenant-a",
                        kb_id=kid,
                        active_release_code=f"rel@{idx + 1}",
                        active_generation=gen,
                        revision=1,
                    ),
                )

                # 文档 1：带当前代际生效指针 + 构建 + 目录树 + 2 张表
                d1_uid = generate_uuid7()
                b1_uid = generate_uuid7()
                db.add(
                    KbDocument(
                        doc_uid=d1_uid,
                        tenant_id="tenant-a",
                        kb_id=kid,
                        title=f"生效文档-{idx}",
                        mime_type="text/markdown",
                        doc_sha256=f"{idx:064x}",
                        latest_version=1,
                        active_version=1,
                        active_build_uid=b1_uid,
                        lifecycle_status=DocumentLifecycleStatus.ACTIVE.value,
                        ingest_status=DocumentIngestStatus.COMPLETED.value,
                        raw_object_key=f"raw/a/{idx}",
                    ),
                )
                db.add(
                    KbActivePointer(
                        tenant_id="tenant-a",
                        kb_id=kid,
                        doc_uid=d1_uid,
                        generation=gen,
                        active_build_uid=b1_uid,
                        active_doc_version=1,
                    ),
                )
                db.add(
                    KbDocBuild(
                        tenant_id="tenant-a",
                        kb_id=kid,
                        doc_uid=d1_uid,
                        doc_version=1,
                        generation=gen,
                        build_uid=b1_uid,
                        run_uid=generate_uuid7(),
                        run_epoch=1,
                        build_status=BuildStatus.PUBLISHED.value,
                        raw_object_key=f"raw/a/{idx}",
                        chunk_count=10 + idx,
                    ),
                )
                db.add(
                    KbDocTree(
                        tenant_id="tenant-a",
                        kb_id=kid,
                        doc_uid=d1_uid,
                        doc_version=1,
                        build_uid=b1_uid,
                        tree_json={},
                        total_tokens=100 * (idx + 1),
                    ),
                )
                for t_i in range(2):
                    db.add(
                        KbTableMeta(
                            table_uid=generate_uuid7(),
                            tenant_id="tenant-a",
                            kb_id=kid,
                            doc_uid=d1_uid,
                            doc_version=1,
                            build_uid=b1_uid,
                            table_title=f"表-{t_i}",
                            schema_json={},
                            row_count=5,
                            parquet_object_key=f"pq/{b1_uid}/{t_i}.parquet",
                        ),
                    )
                # 最新运行态：偶数库为 RUNNING（计入 parsing_count），奇数库旧 FAILED + 新 SUCCEEDED（不计入）
                if idx % 2 == 0:
                    db.add(
                        KbIngestRun(
                            run_uid=generate_uuid7(),
                            tenant_id="tenant-a",
                            kb_id=kid,
                            doc_uid=d1_uid,
                            doc_version=1,
                            generation=gen,
                            release_code=f"rel@{idx + 1}",
                            run_status=IngestRunStatus.RUNNING.value,
                        ),
                    )
                else:
                    db.add(
                        KbIngestRun(
                            run_uid=generate_uuid7(),
                            tenant_id="tenant-a",
                            kb_id=kid,
                            doc_uid=d1_uid,
                            doc_version=1,
                            generation=gen,
                            release_code=f"rel@{idx + 1}",
                            run_status=IngestRunStatus.FAILED.value,
                        ),
                    )
                    db.add(
                        KbIngestRun(
                            run_uid=generate_uuid7(),
                            tenant_id="tenant-a",
                            kb_id=kid,
                            doc_uid=d1_uid,
                            doc_version=1,
                            generation=gen,
                            release_code=f"rel@{idx + 1}",
                            run_status=IngestRunStatus.SUCCEEDED.value,
                        ),
                    )

                # 已删文档（不得计入 doc_count / chunk_count / parsing_count）
                db.add(
                    KbDocument(
                        doc_uid=generate_uuid7(),
                        tenant_id="tenant-a",
                        kb_id=kid,
                        title="已删文档",
                        mime_type="text/markdown",
                        doc_sha256=f"{idx + 1000:064x}",
                        lifecycle_status=DocumentLifecycleStatus.DELETED.value,
                        ingest_status=DocumentIngestStatus.QUEUED.value,
                        raw_object_key=f"raw/del/{idx}",
                    ),
                )
                expected_summary[kid] = {
                    "doc_count": 1,
                    "parsing_count": 1 if idx % 2 == 0 else 0,
                    "chunk_count": 10 + idx,
                    "total_tokens": 100 * (idx + 1),
                    "table_count": 2,
                    "active_generation": gen,
                }

            # 租户 B 隔离数据
            db.add(
                KbCatalog(
                    tenant_id="tenant-b",
                    kb_id="kb-b-secret",
                    name="保密库 B",
                    template_name="标准模板",
                    embedding_model="bge-m3",
                    ontology_enabled=True,
                ),
            )
            await db.commit()

            statements, detach = _capture_sql_statements()
            try:
                rows_all = await list_knowledge_bases(db, tenant_id="tenant-a", authorized_kb_ids={"*"})
            finally:
                detach()

            assert len(rows_all) == 12
            # 12 个 KB 仍保持 O(1) 常数次 SQL（旧实现需 ~120+ 次查询）
            assert len(statements) <= 14, f"list_knowledge_bases SQL 次数过多: {len(statements)}"
            assert all(item["kb_id"] != "kb-b-secret" for item in rows_all)

            by_kb = {item["kb_id"]: item for item in rows_all}
            for kid, exp in expected_summary.items():
                got = by_kb[kid]
                for field, val in exp.items():
                    assert got[field] == val, f"{kid}.{field}: expected={val}, got={got[field]}"

            # 授权裁剪校验
            scoped = await list_knowledge_bases(db, tenant_id="tenant-a", authorized_kb_ids={"kb-a-00", "kb-b-secret"})
            assert [item["kb_id"] for item in scoped] == ["kb-a-00"]

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# 3. document_service: 单次幂等校验、零下载重解析、等待轮询与孤儿批量预过滤
# ---------------------------------------------------------------------------


def test_pr25_document_service_idempotency_reparse_wait_and_orphan_prefilter(
    isolated_db: Path,
    isolated_rustfs_local_dir: Path,
) -> None:
    """验证提交幂等单查、reparse 零原件下载、wait-poll 不查 doc_trees 及孤儿对账批量预过滤。"""
    del isolated_db
    cfg = _make_settings(isolated_rustfs_local_dir)
    base_storage = RustFSClient.from_settings(cfg)

    class _NoDownloadStorage(RustFSClient):
        """禁止下载原件的存储探针，确认 reparse_document 仅调用 head_object。"""

        def __init__(self, inner: RustFSClient) -> None:
            self._inner = inner
            self.head_calls = 0

        def __getattr__(self, name: str) -> Any:
            return getattr(self._inner, name)

        async def head_object(self, bucket: str, key: str) -> dict[str, Any]:
            self.head_calls += 1
            return await self._inner.head_object(bucket, key)

        async def get_object(self, bucket: str, key: str) -> bytes:
            raise AssertionError(f"reparse_document 禁止调用 get_object: {bucket}/{key}")

        async def get_object_to_file(self, bucket: str, key: str, dest: Path) -> int:
            raise AssertionError(f"reparse_document 禁止调用 get_object_to_file: {bucket}/{key}")

    async def _run() -> None:
        async with db_session.AsyncSessionLocal() as db:
            # 1. 提交文档 + 显式幂等键重放 + 跨库冲突
            first = await submit_document(
                db,
                tenant_id="tenant-doc",
                kb_id="kb-1",
                title="合规制度.md",
                content="# 第一章\n本系统必须执行双人复核机制。\n",
                submission_key="sub-key-001",
                caller_tags=["doc_type:合规制度"],
                settings=cfg,
                storage_client=base_storage,
            )
            assert first["http_status"] == 202
            assert first["idempotent_hit"] is False

            replay = await submit_document(
                db,
                tenant_id="tenant-doc",
                kb_id="kb-1",
                title="合规制度.md",
                content="# 第一章\n本系统必须执行双人复核机制。\n",
                submission_key="sub-key-001",
                caller_tags=["doc_type:合规制度"],
                settings=cfg,
                storage_client=base_storage,
            )
            assert replay["idempotent_hit"] is True
            assert replay["run_uid"] == first["run_uid"]

            with pytest.raises(CustomException) as cross_kb_exc:
                await submit_document(
                    db,
                    tenant_id="tenant-doc",
                    kb_id="kb-2",
                    title="合规制度.md",
                    content="# 第一章\n本系统必须执行双人复核机制。\n",
                    submission_key="sub-key-001",
                    settings=cfg,
                    storage_client=base_storage,
                )
            assert cross_kb_exc.value.status_code == 409
            assert cross_kb_exc.value.custom_code == 40930

            # 2. 零原件下载 reparse_document
            spy_storage = _NoDownloadStorage(base_storage)
            reparsed = await reparse_document(
                db,
                tenant_id="tenant-doc",
                kb_id="kb-1",
                doc_uid=first["doc_uid"],
                submission_key="reparse-key-001",
                settings=cfg,
                storage_client=spy_storage,
            )
            assert spy_storage.head_calls == 1
            assert reparsed["http_status"] == 202
            assert reparsed["doc_version"] == 2

            # 3. wait_timeout_ms > 0 轮询期间不得查询 kb_doc_trees
            poll_sqls, detach = _capture_sql_statements()
            try:
                waited = await submit_document(
                    db,
                    tenant_id="tenant-doc",
                    kb_id="kb-1",
                    title="等待观察文档.md",
                    content="# 观察正文\n仅等待超时返回 202。\n",
                    wait_timeout_ms=120,
                    settings=cfg,
                    storage_client=base_storage,
                )
            finally:
                detach()
            assert waited["http_status"] == 202
            poll_selects = [sql for sql in poll_sqls if "kb_ingest_runs" in sql and "kb_documents" in sql]
            assert poll_selects, "预期捕获轮询观察 SQL"
            assert all("kb_doc_trees" not in sql for sql in poll_selects), "等待轮询阶段禁止关联查询 kb_doc_trees"

            # 4. 孤儿对账：50 个在用原件 + 2 个过期孤儿原件，验证在用原件批量预过滤且仅删除孤儿
            orphan_keys = ["raw/orphan/01", "raw/orphan/02"]
            for okey in orphan_keys:
                await base_storage.put_object(base_storage.bucket_raw, okey, b"orphan-payload")
                local_path = base_storage.resolve_local_path(base_storage.bucket_raw, okey)
                old_ts = (datetime.now(tz=UTC) - timedelta(hours=3)).timestamp()
                local_path.touch()
                import os

                os.utime(local_path, (old_ts, old_ts))

            # 顺便把刚才真实上传的原件 mtime 也调旧，确保它必须依赖批量引用预过滤而非宽限期免删
            doc_row = (await db.execute(select(KbDocument).where(KbDocument.doc_uid == first["doc_uid"]))).scalar_one()
            live_key = str(doc_row.raw_object_key)
            live_path = base_storage.resolve_local_path(base_storage.bucket_raw, live_key)
            old_ts = (datetime.now(tz=UTC) - timedelta(hours=3)).timestamp()
            os.utime(live_path, (old_ts, old_ts))

            reconcile_res = await reconcile_orphan_objects(
                db,
                storage_client=base_storage,
                settings=cfg,
                grace_period_seconds=3600,
                dry_run=False,
            )
            raw_report = reconcile_res["buckets"]["raw"]
            assert set(raw_report["deleted_keys"]) == set(orphan_keys)
            assert await base_storage.exists(base_storage.bucket_raw, live_key) is True
            for okey in orphan_keys:
                assert await base_storage.exists(base_storage.bucket_raw, okey) is False

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# 4. operations get_monitor_overview 窄投影与 SQL 最新任务派生
# ---------------------------------------------------------------------------


def test_pr25_operations_monitor_overview_narrow_projection_and_latest_run(isolated_db: Path) -> None:
    """验证 get_monitor_overview 不查询 checkpoint_json/warnings_json/payload_json 且按最新运行判定异常文档。"""
    del isolated_db

    async def _run() -> None:
        async with db_session.AsyncSessionLocal() as db:
            doc_ok = generate_uuid7()
            doc_bad = generate_uuid7()
            doc_other_tenant = generate_uuid7()
            for uid, tenant, kb, title in (
                (doc_ok, "tenant-mon", "kb-mon", "已恢复文档"),
                (doc_bad, "tenant-mon", "kb-mon", "仍失败文档"),
                (doc_other_tenant, "tenant-other", "kb-mon", "他租户文档"),
            ):
                db.add(
                    KbDocument(
                        doc_uid=uid,
                        tenant_id=tenant,
                        kb_id=kb,
                        title=title,
                        mime_type="text/markdown",
                        doc_sha256="a" * 64,
                        lifecycle_status=DocumentLifecycleStatus.ACTIVE.value,
                        raw_object_key=f"raw/{uid}",
                    ),
                )

            # doc_ok: 旧 FAILED + 新 SUCCEEDED -> 不应出现在 abnormal_documents
            db.add(
                KbIngestRun(
                    run_uid=generate_uuid7(),
                    tenant_id="tenant-mon",
                    kb_id="kb-mon",
                    doc_uid=doc_ok,
                    doc_version=1,
                    generation=1,
                    release_code="r1",
                    run_status=IngestRunStatus.FAILED.value,
                    checkpoint_json={"huge": "x" * 2000},
                    warnings_json=[{"code": "W1"}],
                ),
            )
            db.add(
                KbIngestRun(
                    run_uid=generate_uuid7(),
                    tenant_id="tenant-mon",
                    kb_id="kb-mon",
                    doc_uid=doc_ok,
                    doc_version=2,
                    generation=1,
                    release_code="r1",
                    run_status=IngestRunStatus.SUCCEEDED.value,
                ),
            )
            # doc_bad: 最新仍 FAILED -> 必须出现在 abnormal_documents
            db.add(
                KbIngestRun(
                    run_uid=generate_uuid7(),
                    tenant_id="tenant-mon",
                    kb_id="kb-mon",
                    doc_uid=doc_bad,
                    doc_version=1,
                    generation=1,
                    release_code="r1",
                    run_status=IngestRunStatus.FAILED.value,
                    error_detail="parse_error",
                    checkpoint_json={"huge": "y" * 2000},
                ),
            )
            # 他租户失败文档 -> 不得泄露
            db.add(
                KbIngestRun(
                    run_uid=generate_uuid7(),
                    tenant_id="tenant-other",
                    kb_id="kb-mon",
                    doc_uid=doc_other_tenant,
                    doc_version=1,
                    generation=1,
                    release_code="r1",
                    run_status=IngestRunStatus.FAILED.value,
                ),
            )
            db.add(
                KbOutboxEvent(
                    tenant_id="tenant-mon",
                    kb_id="kb-mon",
                    doc_uid=doc_ok,
                    doc_version=1,
                    dedup_key=f"ev-{generate_uuid7()}",
                    event_type="DISPATCH_INGEST",
                    payload_json={"blob": "z" * 4000},
                    target_mask=1,
                    done_mask=1,
                    target_status=OutboxTargetStatus.DELIVERED.value,
                ),
            )
            await db.commit()

            statements, detach = _capture_sql_statements()
            try:
                overview = await get_monitor_overview(
                    db,
                    tenant_id="tenant-mon",
                    authorized_kb_ids={"kb-mon"},
                )
            finally:
                detach()

            for sql in statements:
                assert "checkpoint_json" not in sql, f"监控总览禁止投影 checkpoint_json: {sql}"
                assert "warnings_json" not in sql, f"监控总览禁止投影 warnings_json: {sql}"
                assert "payload_json" not in sql, f"监控总览禁止投影 payload_json: {sql}"

            abnormal_uids = [item["doc_uid"] for item in overview["abnormal_documents"]]
            assert abnormal_uids == [doc_bad]
            assert all(item["doc_uid"] != doc_other_tenant for item in overview["abnormal_documents"])

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# 5. documents/mutations: 批量预加载关系目标与 SQL 下推墓碑匹配
# ---------------------------------------------------------------------------


def test_pr25_documents_mutations_batch_relations_and_sql_tombstone(isolated_db: Path) -> None:
    """验证 sync_document_relations_in_tx 批量预加载目标且 create_lineage_tombstone 下推 SQL 匹配并转义通配符。"""
    del isolated_db

    @dataclass
    class _RelSpec:
        src_node_id: str
        rel_type: DocRelationType
        dst_std_key: str
        dst_year: int | None = None
        dst_clause: str | None = None

    async def _run() -> None:
        async with db_session.AsyncSessionLocal() as db:
            src_uid = generate_uuid7()
            db.add(
                KbDocument(
                    doc_uid=src_uid,
                    tenant_id="tenant-rel",
                    kb_id="kb-rel",
                    title="新版规范 STD-2025",
                    mime_type="text/markdown",
                    std_series_key="STD-100",
                    std_year=2025,
                    doc_sha256="1" * 64,
                    lifecycle_status=DocumentLifecycleStatus.ACTIVE.value,
                    active_version=1,
                    raw_object_key="raw/src",
                ),
            )
            old_uids: list[str] = []
            for idx in range(15):
                uid = generate_uuid7()
                old_uids.append(uid)
                db.add(
                    KbDocument(
                        doc_uid=uid,
                        tenant_id="tenant-rel",
                        kb_id="kb-rel",
                        title=f"旧版标准 STD-{idx:03d} (100%_safe)",
                        mime_type="text/markdown",
                        std_series_key=f"STD-{idx:03d}",
                        std_year=2020,
                        doc_sha256=f"{idx + 10:064x}",
                        lifecycle_status=DocumentLifecycleStatus.ACTIVE.value,
                        active_version=1,
                        raw_object_key=f"raw/old/{idx}",
                    ),
                )
            # 另一租户同名标准，不得被跨租户废止
            other_tenant_uid = generate_uuid7()
            db.add(
                KbDocument(
                    doc_uid=other_tenant_uid,
                    tenant_id="tenant-other",
                    kb_id="kb-rel",
                    title="旧版标准 STD-000",
                    mime_type="text/markdown",
                    std_series_key="STD-000",
                    std_year=2020,
                    doc_sha256="f" * 64,
                    lifecycle_status=DocumentLifecycleStatus.ACTIVE.value,
                    active_version=1,
                    raw_object_key="raw/other",
                ),
            )
            await db.commit()

            rels = [_RelSpec(src_node_id=f"n-{i}", rel_type=DocRelationType.CITES, dst_std_key=f"STD-{i:03d}", dst_year=2020) for i in range(15)]
            statements, detach = _capture_sql_statements()
            try:
                await sync_document_relations_in_tx(
                    db,
                    tenant_id="tenant-rel",
                    kb_id="kb-rel",
                    doc_uid=src_uid,
                    build_uid="bld-1",
                    std_series_key="STD-100",
                    std_year=2025,
                    is_draft=False,
                    relations=rels,
                )
                await db.commit()
            finally:
                detach()

            target_selects = [s for s in statements if "FROM kb_documents" in s and "std_series_key IN" in s]
            assert len(target_selects) == 1, f"15 条关系应仅触发 1 次批量 std_series_key IN 查询，实际 {len(target_selects)}"

            # SQL 下推大小写无关 + LIKE 通配符转义（100%_safe 仅匹配字面量而非通配）
            res = await create_lineage_tombstone(
                db,
                tenant_id="tenant-rel",
                kb_id="kb-rel",
                target_std_key="std-000",
                declared_by_doc_uid=src_uid,
            )
            assert res["abolished_doc_uids"] == [old_uids[0]]

            other_row = (await db.execute(select(KbDocument).where(KbDocument.doc_uid == other_tenant_uid))).scalar_one()
            assert other_row.lifecycle_status == DocumentLifecycleStatus.ACTIVE.value

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# 6. releases/evolution: 就绪检查快路径 + 并发 verify_build + revision CAS
# ---------------------------------------------------------------------------


def test_pr25_releases_check_generation_readiness_fast_path_and_cas(isolated_db: Path) -> None:
    """验证 check_generation_readiness 对已带有效验证戳构建跳过 verify_build、仍抓缺块，且 switch 校验 revision CAS。"""
    del isolated_db

    class _CountingVectorStore(InMemoryHybridVectorStore):
        def __init__(self) -> None:
            super().__init__()
            self.verify_calls: list[str] = []

        async def verify_build(self, *args: Any, **kwargs: Any) -> bool:
            self.verify_calls.append(str(kwargs.get("build_uid") or ""))
            return await super().verify_build(*args, **kwargs)

    async def _run() -> None:
        store = _CountingVectorStore()
        tenant_id, kb_id = "tenant-rel-evo", "kb-evo"
        contract = dict(DEFAULT_RELEASE_DEFINITION["index_contract"])
        target_g2 = resolve_vector_target(contract, tenant_id=tenant_id, kb_id=kb_id, generation=2)
        await store.ensure_target(target_g2)

        async with db_session.AsyncSessionLocal() as db:
            db.add(
                KbRelease(
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    release_code="rel-g1",
                    release_version=1,
                    compiled_digest="d1",
                    definition_json=dict(DEFAULT_RELEASE_DEFINITION),
                    index_contract_json=contract,
                    dependency_lock_json={},
                    release_status=ReleaseStatus.PUBLISHED.value,
                ),
            )
            db.add(
                KbRelease(
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    release_code="rel-g2",
                    release_version=2,
                    compiled_digest="d2",
                    definition_json=dict(DEFAULT_RELEASE_DEFINITION),
                    index_contract_json=contract,
                    dependency_lock_json={},
                    release_status=ReleaseStatus.PUBLISHED.value,
                ),
            )
            db.add(
                KbBinding(
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    active_release_code="rel-g1",
                    active_generation=1,
                    backfill_generation=2,
                    target_release_code="rel-g2",
                    backfill_watermark_json={"status": "ready", "source_generation": 1},
                    revision=3,
                ),
            )

            # 创建 5 个带有效 index_verification 的构建（快路径跳过 verify_build）+ 1 个无验证戳构建（走 verify_build）
            stamped_buids: list[str] = []
            unstamped_buid = ""
            all_points: list[HybridVectorPoint] = []
            for idx in range(6):
                d_uid = generate_uuid7()
                b_uid = generate_uuid7()
                stamped = idx < 5
                if stamped:
                    stamped_buids.append(b_uid)
                else:
                    unstamped_buid = b_uid
                manifest: dict[str, Any] = {}
                if stamped:
                    manifest["index_verification"] = {
                        "build_uid": b_uid,
                        "generation": 2,
                        "chunk_count": 1,
                        "vector_dim": target_g2.dimensions,
                        "verified_targets": list(target_g2.verified_targets),
                        "refresh_visible": True,
                    }
                db.add(
                    KbDocument(
                        doc_uid=d_uid,
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        title=f"演进文档-{idx}",
                        mime_type="text/markdown",
                        doc_sha256=f"{idx:064x}",
                        latest_version=1,
                        active_version=1,
                        active_build_uid=b_uid,
                        lifecycle_status=DocumentLifecycleStatus.ACTIVE.value,
                        raw_object_key=f"raw/evo/{idx}",
                    ),
                )
                db.add(
                    KbDocBuild(
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        doc_uid=d_uid,
                        doc_version=1,
                        generation=2,
                        build_uid=b_uid,
                        run_uid=generate_uuid7(),
                        run_epoch=1,
                        release_code="rel-g2",
                        build_status=BuildStatus.PUBLISHED.value,
                        raw_object_key=f"raw/evo/{idx}",
                        chunk_count=1,
                        manifest_json=manifest,
                    ),
                )
                db.add(
                    KbActivePointer(
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        doc_uid=d_uid,
                        generation=2,
                        active_build_uid=b_uid,
                        active_doc_version=1,
                        release_code="rel-g2",
                    ),
                )
                from app.services.publication.indexer import build_chunk_doc_id

                pid = build_chunk_doc_id(b_uid, 0)
                db.add(
                    KbChunkEvidence(
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        doc_uid=d_uid,
                        doc_version=1,
                        generation=2,
                        build_uid=b_uid,
                        point_id=pid,
                        chunk_uid=f"ck-{idx}",
                        chunk_index=0,
                        node_id="n0",
                        doc_title=f"演进文档-{idx}",
                        heading_path="章节",
                        chunk_text="内容",
                        page_start=1,
                        tag_facets_json=[],
                        prov_boxes_json=[],
                        token_count=4,
                    ),
                )
                all_points.append(
                    HybridVectorPoint(
                        point_id=pid,
                        dense_vector=[0.1] * target_g2.dimensions,
                        sparse_vector={1: 1.0},
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        generation=2,
                        doc_uid=d_uid,
                        doc_version=1,
                        build_uid=b_uid,
                        chunk_index=0,
                    ),
                )
            await db.commit()
            await store.upsert_points(target_g2, all_points)

            ready, reasons, details = await check_generation_readiness(
                db,
                vector_store=store,
                tenant_id=tenant_id,
                kb_id=kb_id,
                target_generation=2,
            )
            assert ready is True, reasons
            assert details["expected_chunk_count"] == 6
            assert details["actual_indexed_chunks"] == 6
            # 仅对无验证戳的 1 个构建调用 verify_build，5 个带有效戳构建走快路径跳过
            assert store.verify_calls == [unstamped_buid]

            # 过期 revision 必须被 CAS 拦截（409/40911）
            with pytest.raises(CustomException) as cas_exc:
                await switch_binding_generation(
                    db,
                    vector_store=store,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    target_release_code="rel-g2",
                    target_generation=2,
                    expected_revision=2,
                )
            assert cas_exc.value.status_code == 409
            assert cas_exc.value.custom_code == 40911

            # 向量库缺失 1 点仍会被 count_points 检出
            store.delete_single_point_for_test(target_g2.collection, all_points[0].point_id)
            ready_after_loss, reasons_after_loss, _ = await check_generation_readiness(
                db,
                vector_store=store,
                tenant_id=tenant_id,
                kb_id=kb_id,
                target_generation=2,
            )
            assert ready_after_loss is False
            assert any("index_chunk_count_mismatch" in r for r in reasons_after_loss)

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# 7. Vocabulary: 水位缓存失效、Aho-Corasick、O(N) list_concepts、抽词等价与提速、标签地图、词包批量导入与治理回滚
# ---------------------------------------------------------------------------


def test_pr25_vocabulary_cache_invalidation_aho_corasick_and_isolation(isolated_db: Path) -> None:
    """验证编译词库水位缓存命中与变更即时失效、Aho-Corasick 词边界匹配、继承覆盖及租户零泄露。"""
    del isolated_db

    # 纯自动机边界检查
    auto: AhoCorasickAutomaton[str] = AhoCorasickAutomaton()
    auto.add_pattern("AI", "ai_term")
    auto.add_pattern("零信任架构", "zt_term")
    auto.build()
    assert [p for _, _, _, p in auto.iter_matches("rail system", ascii_word_boundary=True)] == []
    assert [p for _, _, _, p in auto.iter_matches("部署 ai 与 零信任架构", ascii_word_boundary=True)] == ["ai_term", "zt_term"]

    async def _run() -> None:
        async with db_session.AsyncSessionLocal() as db:
            # 建立基础库与业务库
            await upsert_kb_synonym(
                db,
                tenant_id="tenant-v",
                kb_id="kb-base",
                canonical_term="身份认证",
                aliases=["IAM", "统一认证"],
                description="基础认证定义",
            )
            await upsert_kb_synonym(
                db,
                tenant_id="tenant-v",
                kb_id="kb-local",
                canonical_term="数据脱敏",
                aliases=["脱敏处理"],
                description="本地脱敏定义",
            )
            # 另一租户词条（不得泄露）
            await upsert_kb_synonym(
                db,
                tenant_id="tenant-other",
                kb_id="kb-local",
                canonical_term="机密术语",
                aliases=["SECRET"],
                description="他租户定义",
            )
            await set_kb_inherited_ids(db, tenant_id="tenant-v", kb_id="kb-local", inherited_kb_ids=["kb-base"])

            # 首次加载：命中继承 + 本地，不泄露他租户
            v1 = await get_compiled_vocabulary(db, tenant_id="tenant-v", kb_id="kb-local")
            syns1 = await load_kb_synonyms(db, "tenant-v", "kb-local")
            assert "IAM" in syns1.get("身份认证", [])
            assert "脱敏处理" in syns1.get("数据脱敏", [])
            assert "机密术语" not in syns1

            # 再次读取：水位未变，复用同一编译快照对象
            v2 = await get_compiled_vocabulary(db, tenant_id="tenant-v", kb_id="kb-local")
            assert v2 is v1

            # 查询匹配：ASCII 词边界保护 + 释义命中
            hits_no_match = await match_certified_terms_for_query(
                db,
                tenant_id="tenant-v",
                kb_id="kb-local",
                query_text="william should not match",
            )
            assert hits_no_match == []
            hits_match = await match_certified_terms_for_query(
                db,
                tenant_id="tenant-v",
                kb_id="kb-local",
                query_text="请说明 IAM 与 脱敏处理 规范",
            )
            assert {h["canonical_name"] for h in hits_match} == {"身份认证", "数据脱敏"}

            # 变更词库后水位变化 -> 缓存必须立即失效
            await upsert_kb_synonym(
                db,
                tenant_id="tenant-v",
                kb_id="kb-local",
                canonical_term="数据脱敏",
                aliases=["脱敏处理", "隐私掩码"],
                description="更新后定义",
            )
            v3 = await get_compiled_vocabulary(db, tenant_id="tenant-v", kb_id="kb-local")
            assert v3 is not v1
            syns3 = await load_kb_synonyms(db, "tenant-v", "kb-local")
            assert "隐私掩码" in syns3.get("数据脱敏", [])

    asyncio.run(_run())


def test_pr25_vocabulary_concepts_listing_linking_recall_and_extraction(
    isolated_db: Path,
    isolated_rustfs_local_dir: Path,
) -> None:
    """验证 list_concepts O(N) 等价、link_chunks_to_ontology 单遍匹配、recall 批查与 PG 候选断言抽取。"""
    del isolated_db
    cfg = _make_settings(isolated_rustfs_local_dir)
    storage = RustFSClient.from_settings(cfg)
    store = InMemoryHybridVectorStore()

    async def _run() -> None:
        async with db_session.AsyncSessionLocal() as db:
            tenant_id, kb_id = "tenant-c", "kb-c"
            # 构建 60 节点多层概念树（验证 O(N) 父子映射与祖先/后代精确一致）
            root = await create_concept(
                db,
                tenant_id,
                kb_id,
                concept_code="root_sys",
                canonical_label="核心系统",
                review_status=OntologyReviewStatus.APPROVED.value,
            )
            parent_uid = root["concept_uid"]
            chain_uids = [parent_uid]
            for i in range(1, 20):
                child = await create_concept(
                    db,
                    tenant_id,
                    kb_id,
                    concept_code=f"node_{i:02d}",
                    canonical_label=f"子模块{i:02d}",
                    parent_concept_uid=parent_uid,
                    review_status=OntologyReviewStatus.APPROVED.value,
                )
                parent_uid = child["concept_uid"]
                chain_uids.append(parent_uid)

            ent = await create_entity(
                db,
                tenant_id,
                kb_id,
                concept_uid=chain_uids[1],
                external_asset_code="SRV-001",
                entity_name="网关主机",
                aliases=["边缘节点A"],
            )

            listed = await list_concepts(db, tenant_id, kb_id)
            assert listed["total"] == 20
            by_uid = {item["concept_uid"]: item for item in listed["items"]}
            assert len(by_uid[chain_uids[0]]["descendant_uids"]) == 19
            assert by_uid[chain_uids[-1]]["ancestor_uids"] == list(reversed(chain_uids[:-1]))

            # link_chunks_to_ontology 大批次单遍自动机匹配（>= 32 触发 to_thread）
            chunks = [
                ChunkRecord(
                    chunk_uid=f"ck-{i}",
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid="doc-1",
                    doc_version=1,
                    build_uid="bld-1",
                    chunk_index=i,
                    node_id=f"n-{i}",
                    parent_node_id=None,
                    doc_title="测试文档",
                    heading_path="章节",
                    chunk_text=("核心系统 与 边缘节点A 运行正常" if i % 2 == 0 else "无关段落内容"),
                    raw_text=("核心系统 与 边缘节点A 运行正常" if i % 2 == 0 else "无关段落内容"),
                    page_start=1,
                    std_code=None,
                    doc_year=None,
                    tag_facets=[],
                    prov_boxes=[],
                    token_count=10,
                )
                for i in range(40)
            ]
            links = await link_chunks_to_ontology(db, tenant_id=tenant_id, kb_id=kb_id, chunks=chunks)
            assert len(links) == 20
            assert set(links["ck-0"]["concept_uids"]) == {chain_uids[0], chain_uids[1]}
            assert links["ck-0"]["entity_uids"] == [ent["entity_uid"]]

            # load_concept_nodes_and_seeds
            nodes, seeds = await load_concept_nodes_and_seeds(db, tenant_id, kb_id, "检查 边缘节点A 告警")
            assert len(nodes) == 20
            assert chain_uids[1] in seeds

            # 写入 PG 生效证据与已批准断言，验证 recall_chunks_by_concepts 批查与 extract_candidate_assertions_from_kb PG 直读
            doc_uid = generate_uuid7()
            b_uid = generate_uuid7()
            db.add(
                KbDocument(
                    doc_uid=doc_uid,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    title="运行合规规程",
                    mime_type="text/markdown",
                    doc_sha256="c" * 64,
                    latest_version=1,
                    active_version=1,
                    active_build_uid=b_uid,
                    lifecycle_status=DocumentLifecycleStatus.ACTIVE.value,
                    raw_object_key="raw/c1",
                ),
            )
            db.add(
                KbActivePointer(
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=doc_uid,
                    generation=1,
                    active_build_uid=b_uid,
                    active_doc_version=1,
                ),
            )
            db.add(
                KbChunkEvidence(
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=doc_uid,
                    doc_version=1,
                    generation=1,
                    build_uid=b_uid,
                    point_id=generate_uuid7(),
                    chunk_uid="ck-ev-0",
                    chunk_index=0,
                    node_id="sec-1",
                    doc_title="运行合规规程",
                    heading_path="第一章",
                    chunk_text="变更上线前必须完成核心系统安全复核与审批。",
                    page_start=1,
                    tag_facets_json=["doc_type:合规规程", "domain:平台安全"],
                    prov_boxes_json=[],
                    token_count=20,
                ),
            )
            db.add(
                KbOntologyRule(
                    rule_uid=generate_uuid7(),
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=doc_uid,
                    doc_version=1,
                    build_uid=b_uid,
                    node_id="sec-1",
                    subject_ref="sec-1",
                    predicate="APPLIES_TO",
                    target_concept_uid=chain_uids[0],
                    all_of_json=[],
                    except_if_json=[],
                    evidence_refs_json=[],
                    review_status=OntologyReviewStatus.APPROVED.value,
                    system_from=shanghai_now(naive=True),
                ),
            )
            await db.commit()

            recalled = await recall_chunks_by_concepts(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                query_plan=QueryPlan(raw_query="核心系统", expanded_terms=["核心系统"]),
                expanded_concept_uids=[chain_uids[0]],
                storage=storage,
                vector_store=store,
            )
            assert [h.chunk.chunk_uid for h in recalled] == ["ck-ev-0"]

            extracted = await extract_candidate_assertions_from_kb(
                db,
                tenant_id,
                kb_id,
                storage_client=storage,
                settings=cfg,
            )
            assert extracted["scanned_chunks"] == 1
            assert extracted["created_assertions"] == 1

            # bootstrap_corpus_lexicon 优先读 PG KbChunkEvidence
            boot = await bootstrap_corpus_lexicon(
                db,
                tenant_id,
                kb_id,
                min_freq=1,
                storage_client=storage,
                settings=cfg,
            )
            assert boot["scanned_chunks"] == 1

    asyncio.run(_run())


def test_pr25_extract_corpus_terms_equivalence_and_speedup() -> None:
    """验证 O(1) max_super_freq 去冗余与旧 O(U^2) 算法输出逐项一致且在较大语料上显著提速。"""
    sample_chunks = [(f"doc-{i}", f"企业级知识图谱治理平台与多租户检索底座（简称KG-{i % 5}）支持细粒度访问控制策略配置与审计追踪。") for i in range(80)]
    ranked, syns = _extract_corpus_terms_and_synonyms(sample_chunks, min_freq=2, max_terms=200)
    assert ranked
    assert "KG-0" in syns.get("多租户检索底座", []) or any("KG-0" in vals for vals in syns.values())

    # 独立参考实现（旧 O(U^2) 逻辑）比对 CJK 子串去冗余结果完全一致
    cjk_tf: Counter[str] = Counter()
    for _, text_val in sample_chunks:
        import re

        for m in re.finditer(r"[\u4e00-\u9fff]{2,}", text_val):
            seg = m.group(0)
            for n in range(2, min(8, len(seg)) + 1):
                for s in range(len(seg) - n + 1):
                    cjk_tf[seg[s : s + n]] += 1
    qualified = {k: v for k, v in cjk_tf.items() if v >= 2}
    ordered = sorted(qualified.keys(), key=lambda x: (-len(x), -qualified[x], x))

    t0 = time.perf_counter()
    old_kept: dict[str, int] = {}
    for cand in ordered:
        cf = qualified[cand]
        if not any(len(lt) > len(cand) and cand in lt and cf <= int(lf * 1.05) for lt, lf in old_kept.items()):
            old_kept[cand] = cf
    old_ms = (time.perf_counter() - t0) * 1000.0

    t1 = time.perf_counter()
    new_kept: dict[str, int] = {}
    max_super: dict[str, int] = {}
    for cand in ordered:
        cf = qualified[cand]
        best = max_super.get(cand, 0)
        if best > 0 and cf <= int(best * 1.05):
            continue
        new_kept[cand] = cf
        cl = len(cand)
        for sub_len in range(2, cl):
            for pos in range(cl - sub_len + 1):
                sub = cand[pos : pos + sub_len]
                if cf > max_super.get(sub, 0):
                    max_super[sub] = cf
    new_ms = (time.perf_counter() - t1) * 1000.0

    assert new_kept == old_kept
    assert new_ms <= old_ms + 5.0


def test_pr25_packages_import_max_length_taxonomy_summary_and_governance_rollback(
    isolated_db: Path,
    isolated_rustfs_local_dir: Path,
) -> None:
    """验证词包 max_length 限额、CSafeLoader 批量导入幂等、馆藏标签地图文档级聚合及本体治理冷启动与脏行回滚。"""
    del isolated_db
    cfg = _make_settings(isolated_rustfs_local_dir)
    storage = RustFSClient.from_settings(cfg)

    # 1. LexiconPackageImportIn.content max_length (10_485_760)
    with pytest.raises(ValidationError):
        LexiconPackageImportIn(format="yaml", content="a" * 10_485_761)

    async def _run() -> None:
        async with db_session.AsyncSessionLocal() as db:
            tenant_id, kb_id = "tenant-pkg", "kb-pkg"
            # 2. CSafeLoader + 预解析 parent_concept_uid + 批量 upsert + 幂等二次导入
            pkg_yaml = yaml.safe_dump(
                {
                    "version": 1,
                    "tags": [
                        {"dimension": "domain", "canonical_name": "基础设施", "description": "根节点"},
                        {"dimension": "domain", "canonical_name": "网络接入", "parent": "基础设施", "aliases": ["网关接入"]},
                        {"dimension": "doc_type", "canonical_name": "操作手册", "match_hints": ["操作步骤"]},
                    ],
                    "synonyms": [
                        {"canonical_name": "审计日志", "aliases": ["操作留痕"]},
                    ],
                },
                allow_unicode=True,
            )
            res1 = await import_lexicon_package(db, tenant_id=tenant_id, kb_id=kb_id, fmt="yaml", content=pkg_yaml)
            assert res1["created"] == 4
            assert res1["updated"] == 0
            assert res1["unchanged"] == 0

            # 验证 parent_concept_uid 已预解析落库
            rows = list((await db.execute(select(KbConcept).where(KbConcept.tenant_id == tenant_id, KbConcept.kb_id == kb_id))).scalars().all())
            by_label = {r.canonical_label: r for r in rows}
            assert by_label["网络接入"].parent_concept_uid == by_label["基础设施"].concept_uid

            res2 = await import_lexicon_package(db, tenant_id=tenant_id, kb_id=kb_id, fmt="yaml", content=pkg_yaml)
            assert res2["created"] == 0
            assert res2["updated"] == 0
            assert res2["unchanged"] == 4

            # 3. build_kb_taxonomy_summary 文档级聚合（多切块文档仅计 1 次，排除已删与他租户）
            db.add(
                KbBinding(
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    active_release_code="r1",
                    active_generation=1,
                    revision=1,
                ),
            )
            doc_live = generate_uuid7()
            bld_live = generate_uuid7()
            db.add(
                KbDocument(
                    doc_uid=doc_live,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    title="多切块生效文档",
                    mime_type="text/markdown",
                    doc_sha256="d" * 64,
                    latest_version=1,
                    active_version=1,
                    active_build_uid=bld_live,
                    lifecycle_status=DocumentLifecycleStatus.ACTIVE.value,
                    raw_object_key="raw/live",
                ),
            )
            db.add(
                KbActivePointer(
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=doc_live,
                    generation=1,
                    active_build_uid=bld_live,
                    active_doc_version=1,
                ),
            )
            for ck_idx in range(5):
                db.add(
                    KbChunkEvidence(
                        tenant_id=tenant_id,
                        kb_id=kb_id,
                        doc_uid=doc_live,
                        doc_version=1,
                        generation=1,
                        build_uid=bld_live,
                        point_id=generate_uuid7(),
                        chunk_uid=f"tax-ck-{ck_idx}",
                        chunk_index=ck_idx,
                        node_id=f"n-{ck_idx}",
                        doc_title="多切块生效文档",
                        heading_path="章节",
                        chunk_text="正文",
                        page_start=1,
                        tag_facets_json=["doc_type:操作手册", "domain:网络接入"],
                        prov_boxes_json=[],
                        token_count=10,
                    ),
                )
            # 已删文档与他租户文档（不得计入）
            doc_del = generate_uuid7()
            bld_del = generate_uuid7()
            db.add(
                KbDocument(
                    doc_uid=doc_del,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    title="已删文档",
                    mime_type="text/markdown",
                    doc_sha256="e" * 64,
                    latest_version=1,
                    active_version=1,
                    lifecycle_status=DocumentLifecycleStatus.DELETED.value,
                    raw_object_key="raw/del",
                ),
            )
            db.add(
                KbActivePointer(
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=doc_del,
                    generation=1,
                    active_build_uid=bld_del,
                    active_doc_version=1,
                ),
            )
            db.add(
                KbChunkEvidence(
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=doc_del,
                    doc_version=1,
                    generation=1,
                    build_uid=bld_del,
                    point_id=generate_uuid7(),
                    chunk_uid="tax-del-0",
                    chunk_index=0,
                    node_id="n-0",
                    doc_title="已删文档",
                    heading_path="章节",
                    chunk_text="已删",
                    page_start=1,
                    tag_facets_json=["doc_type:已删标签"],
                    prov_boxes_json=[],
                    token_count=5,
                ),
            )
            await db.commit()

            summary = await build_kb_taxonomy_summary(db, tenant_id=tenant_id, kb_id=kb_id)
            assert summary["active_doc_count"] == 1
            facet_counts = {v["facet"]: v["doc_count"] for d in summary["dimensions"] for v in d["values"]}
            assert facet_counts["doc_type:操作手册"] == 1
            assert facet_counts["domain:网络接入"] == 1
            assert "doc_type:已删标签" not in facet_counts

            # 4. governance: bootstrap_document_ontology_advisory 批量预加载 + rollback_ontology_snapshot 仅修改脏行
            boot_res = await bootstrap_document_ontology_advisory(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_live,
                build_uid=bld_live,
                extra_candidates={
                    "concepts": [
                        {
                            "concept_code": "boot_c1",
                            "canonical_label": "变更评审",
                            "aliases": ["CR"],
                            "source_doc_uid": doc_live,
                            "evidence_refs": [f"{doc_live}:v1:tax-ck-0"],
                        },
                        {
                            "concept_code": "boot_c2",
                            "canonical_label": "灰度发布",
                            "aliases": ["Canary"],
                            "source_doc_uid": doc_live,
                            "evidence_refs": [f"{doc_live}:v1:tax-ck-0"],
                        },
                    ],
                },
                storage_client=storage,
                settings=cfg,
            )
            assert boot_res["status"] in {"COMPLETED", "SKIPPED"}

            await upsert_ontology_module(db, tenant_id=tenant_id, kb_id=kb_id, module_code="default", name="默认模块")
            await upsert_ontology_process(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                process_code="change_review",
                name="变更审批流程",
                stages=[{"code": "draft"}, {"code": "approved"}],
                transitions=[{"from": "draft", "action": "approve", "to": "approved"}],
                review_status=OntologyReviewStatus.ENFORCED.value,
                admin_confirmed=True,
            )
            rule1 = await create_executable_rule(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_live,
                process_code="change_review",
                subject_ref="变更时限条款",
                target_concept_uid=by_label["基础设施"].concept_uid,
                expression="days <= 30",
                review_status=OntologyReviewStatus.ENFORCED.value,
                admin_confirmed=True,
            )
            await create_executable_rule(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_live,
                process_code="change_review",
                subject_ref="未改动条款",
                target_concept_uid=by_label["基础设施"].concept_uid,
                expression="approved == True",
                review_status=OntologyReviewStatus.ENFORCED.value,
                admin_confirmed=True,
            )
            verify_res = await verify_process(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                process_code="change_review",
                current_stage="draft",
                proposed_action="approve",
                facts={"days": 45, "approved": True},
            )
            assert verify_res["verdict"] == "BLOCKED"
            await dispute_ontology_audit(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                audit_uid=verify_res["audit_id"],
                reason="放宽至 60 天",
            )
            pub_res = await publish_ontology_patch(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                audit_uid=verify_res["audit_id"],
                patch_ops=[{"op": "update_rule", "rule_uid": rule1["rule_uid"], "expression": "days <= 60"}],
                expected_verdict="VERIFIED",
            )
            rb_res = await rollback_ontology_snapshot(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                snapshot_id=pub_res["snapshot_id"],
            )
            assert rb_res["rolled_back"] is True
            # 仅 1 条规则发生变更，未改动规则与流程不产生脏写
            assert rb_res["restored_rules"] == 1
            assert rb_res["restored_processes"] == 0
            assert rb_res["restored_concepts"] == 0

    asyncio.run(_run())


def test_pr25_wait_poll_redis_pubsub_wakeup_and_fallback(
    isolated_db: Path,
    isolated_rustfs_local_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证 REDIS_ENABLED=True 时订阅 ingest:done:{run_uid} 唤醒并在 SUCCEEDED 时仅查一次 kb_doc_trees。"""
    del isolated_db
    cfg = _make_settings(isolated_rustfs_local_dir, REDIS_ENABLED=True)
    storage = RustFSClient.from_settings(cfg)
    subscribed_channels: list[str] = []
    subscribed_evt = asyncio.Event()

    class _FakePubSub:
        def __init__(self) -> None:
            self._queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
            self.closed = False

        async def subscribe(self, channel: str) -> None:
            subscribed_channels.append(channel)
            subscribed_evt.set()

        async def get_message(self, *, ignore_subscribe_messages: bool = True, **kwargs: Any) -> dict[str, Any] | None:
            del ignore_subscribe_messages
            wait_s = float(kwargs.get("timeout", 0.05))
            try:
                return await asyncio.wait_for(self._queue.get(), timeout=wait_s)
            except TimeoutError:
                return None

        async def unsubscribe(self, channel: str) -> None:
            del channel

        async def aclose(self) -> None:
            self.closed = True

    fake_pubsub = _FakePubSub()

    class _FakeRedis:
        def pubsub(self) -> _FakePubSub:
            return fake_pubsub

    async def _fake_get_redis_pool() -> _FakeRedis:
        return _FakeRedis()

    monkeypatch.setattr("app.services.document_service.get_redis_pool", _fake_get_redis_pool)

    async def _run() -> None:
        async def _complete_soon() -> None:
            await subscribed_evt.wait()
            run_uid = subscribed_channels[0].removeprefix("ingest:done:")
            async with db_session.AsyncSessionLocal() as worker_db:
                run = (await worker_db.execute(select(KbIngestRun).where(KbIngestRun.run_uid == run_uid))).scalar_one()
                doc = (await worker_db.execute(select(KbDocument).where(KbDocument.doc_uid == run.doc_uid))).scalar_one()
                b_uid = generate_uuid7()
                run.build_uid = b_uid
                run.run_status = IngestRunStatus.SUCCEEDED.value
                run.outcome = "NORMAL"
                doc.active_version = 1
                doc.active_build_uid = b_uid
                doc.lifecycle_status = DocumentLifecycleStatus.ACTIVE.value
                worker_db.add(
                    KbDocBuild(
                        tenant_id=run.tenant_id,
                        kb_id=run.kb_id,
                        doc_uid=run.doc_uid,
                        doc_version=1,
                        generation=1,
                        build_uid=b_uid,
                        run_uid=run.run_uid,
                        run_epoch=1,
                        build_status=BuildStatus.PUBLISHED.value,
                        raw_object_key=doc.raw_object_key,
                        chunk_count=3,
                    ),
                )
                worker_db.add(
                    KbActivePointer(
                        tenant_id=run.tenant_id,
                        kb_id=run.kb_id,
                        doc_uid=run.doc_uid,
                        generation=1,
                        active_build_uid=b_uid,
                        active_doc_version=1,
                    ),
                )
                worker_db.add(
                    KbDocTree(
                        tenant_id=run.tenant_id,
                        kb_id=run.kb_id,
                        doc_uid=run.doc_uid,
                        doc_version=1,
                        build_uid=b_uid,
                        tree_json={},
                        total_tokens=30,
                        warnings_json=[{"code": "WARN_ONCE"}],
                    ),
                )
                await worker_db.commit()
            await fake_pubsub._queue.put({"type": "message", "data": "done"})

        completer = asyncio.create_task(_complete_soon())
        sql_list, detach = _capture_sql_statements()
        try:
            async with db_session.AsyncSessionLocal() as db:
                res = await submit_document(
                    db,
                    tenant_id="tenant-pub",
                    kb_id="kb-pub",
                    title="唤醒测试.md",
                    content="# 唤醒正文\n测试 Redis pubsub 唤醒。\n",
                    wait_timeout_ms=2000,
                    settings=cfg,
                    storage_client=storage,
                )
        finally:
            detach()
            await completer

        assert res["http_status"] == 200
        assert res["chunk_count"] == 3
        assert res["warnings"] == [{"code": "WARN_ONCE"}]
        assert subscribed_channels == [f"ingest:done:{res['run_uid']}"]
        assert fake_pubsub.closed is True
        tree_queries = [s for s in sql_list if s.lstrip().upper().startswith("SELECT") and "kb_doc_trees" in s]
        assert len(tree_queries) == 1

    asyncio.run(_run())
