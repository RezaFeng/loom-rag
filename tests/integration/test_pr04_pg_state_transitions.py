# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 19:45:00
# @Author  : yangyuexiong
# @File    : test_pr04_pg_state_transitions.py
"""PR04 真实 PostgreSQL 业务状态转换与并发屏障集成验收测试（PR04-AC01..PR04-AC11）。"""

from __future__ import annotations

import asyncio
import itertools
import os
import subprocess
import sys
import time
from collections.abc import Generator
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import asyncpg
import pytest
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.core.enums import (
    BuildStatus,
    DocReferenceStatus,
    DocRelationType,
    DocumentIngestStatus,
    DocumentLifecycleStatus,
    IngestOutcome,
    IngestRunStatus,
    OntologyReviewStatus,
    OutboxEventType,
    OutboxTargetStatus,
    TransitionConflictKind,
)
from app.core.transitions import IndexVerificationProof, TransitionConflictError
from app.integrations.vector_store import VectorCollectionTarget
from app.models.access import KbAuditLog
from app.models.document import (
    KbActivePointer,
    KbChunkEvidence,
    KbDocBuild,
    KbDocument,
    KbDocVersion,
    KbIngestRun,
    KbIngestSubmission,
)
from app.models.lineage import KbDocReference
from app.models.ontology import KbOntologyRule
from app.models.outbox import KbOutboxEvent
from app.models.release import KbBinding, KbRelease
from app.pipelines.templates import DEFAULT_RELEASE_DEFINITION
from app.schemas.document import DocumentSubmitOut, IngestRunOut
from app.services.documents.transitions import (
    apply_lifecycle_transition,
    delete_or_abolish_document,
)
from app.services.ingestion import transitions as ingestion_transitions
from app.services.ingestion.transitions import (
    accept_submission,
    cancel_or_supersede_run,
    claim_run,
    create_manual_retry_run,
    enqueue_due_retry,
    fail_run_permanently,
    get_run_and_document_view,
    reclaim_expired_attempt,
    renew_lease_and_progress,
    report_transient_failure,
)
from app.services.operations.transitions import replay_dead_outbox_target
from app.services.publication.mutations import (
    advance_outbox_target_delivery,
    enqueue_outbox_event_in_tx,
    mark_build_indexing,
)
from app.services.publication.transitions import (
    publish_verified_build,
    verify_build_index,
)
from app.services.vocabulary.rules import create_ontology_rule
from app.utils.uuid_tools import deterministic_uuid5, generate_uuid7

pytestmark = pytest.mark.skipif(
    os.getenv("KB_RUN_REAL_INTEGRATION") != "1",
    reason="仅在显式开启 KB_RUN_REAL_INTEGRATION=1 的真实 PostgreSQL 集成环境运行",
)

REPO_ROOT = Path(__file__).resolve().parents[2]
PG_HOST = os.getenv("PR04_PG_HOST") or os.getenv("POSTGRESQL_HOSTNAME") or "127.0.0.1"
PG_PORT = int(os.getenv("PR04_PG_PORT") or os.getenv("POSTGRESQL_PORT") or "25432")
PG_USER = os.getenv("PR04_PG_USER") or os.getenv("POSTGRESQL_USERNAME") or "ragpro"
PG_PASSWORD = os.getenv("PR04_PG_PASSWORD") or os.getenv("POSTGRESQL_PASSWORD") or "ragpro_dev_password"
PG_TEST_DB = os.getenv("PR04_PG_DB", "loom_rag_pr04_test")

BASE_CLOCK_TIME = datetime(2026, 12, 26, 10, 0, 0)  # noqa: DTZ001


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
    """提供已升级至 Alembic head的干净 PostgreSQL 隔离测试库。"""
    _recreate_pg_db(PG_TEST_DB)
    _run_alembic(PG_TEST_DB, "upgrade", "head")
    try:
        yield PG_TEST_DB
    finally:
        _drop_pg_db(PG_TEST_DB)


def _make_session_factory(db_name: str) -> tuple[Any, async_sessionmaker[AsyncSession]]:
    """为指定 PG 测试库创建 NullPool 异步引擎与会话工厂（确保多会话严格独立连接）。"""
    engine = create_async_engine(_pg_async_url(db_name), poolclass=NullPool)
    return engine, async_sessionmaker(bind=engine, class_=AsyncSession, expire_on_commit=False)


async def _seed_binding(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    active_generation: int = 1,
    release_code: str = "rel@1",
) -> None:
    """在测试库中预置知识库生效绑定与不可变发布契约记录。"""
    now = BASE_CLOCK_TIME
    now_ts = int(now.timestamp())
    db.add(
        KbRelease(
            tenant_id=tenant_id,
            kb_id=kb_id,
            release_code=release_code,
            release_version=1,
            release_status="PUBLISHED",
            compiled_digest=f"digest-{release_code}",
            dependency_lock_json={},
            definition_json=dict(DEFAULT_RELEASE_DEFINITION),
            index_contract_json=dict(DEFAULT_RELEASE_DEFINITION["index_contract"]),
            creator="pr04-test",
            create_time=now,
            update_time=now,
            create_timestamp=now_ts,
            update_timestamp=now_ts,
            is_deleted=0,
            status=1,
        ),
    )
    db.add(
        KbBinding(
            tenant_id=tenant_id,
            kb_id=kb_id,
            active_release_code=release_code,
            active_generation=active_generation,
            revision=1,
            create_time=now,
            update_time=now,
            create_timestamp=now_ts,
            update_timestamp=now_ts,
            is_deleted=0,
            status=1,
        ),
    )
    await db.commit()


async def _seed_chunk_evidences_and_proof(
    db: AsyncSession,
    *,
    tenant_id: str,
    kb_id: str,
    doc_uid: str,
    doc_version: int,
    generation: int,
    build_uid: str,
    chunk_count: int,
) -> IndexVerificationProof:
    """为构建预置 PG kb_chunk_evidences 行并构造符合 PR23 双目标契约的核验证明。"""
    now = BASE_CLOCK_TIME
    now_ts = int(now.timestamp())
    for idx in range(chunk_count):
        db.add(
            KbChunkEvidence(
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_uid,
                doc_version=doc_version,
                generation=generation,
                build_uid=build_uid,
                point_id=deterministic_uuid5("chunk", build_uid, idx),
                chunk_uid=f"{build_uid}:c{idx}",
                chunk_index=idx,
                node_id=f"n-{idx}",
                doc_title="PR04 Test Doc",
                heading_path="Section 1",
                chunk_text=f"chunk {idx}",
                raw_text=f"chunk {idx}",
                page_start=1,
                tag_facets_json=[],
                prov_boxes_json=[],
                token_count=4,
                create_time=now,
                update_time=now,
                create_timestamp=now_ts,
                update_timestamp=now_ts,
                is_deleted=0,
                status=1,
            ),
        )
    await db.flush()
    target = VectorCollectionTarget(
        tenant_id=tenant_id,
        kb_id=kb_id,
        generation=generation,
        dimensions=1024,
        model="sparse_local_v1",
        allow_lexical_fallback=True,
    )
    return IndexVerificationProof(
        build_uid=build_uid,
        generation=generation,
        chunk_count=chunk_count,
        expected_chunk_count=chunk_count,
        vector_dim=1024,
        expected_vector_dim=1024,
        targets_verified=True,
        refresh_visible=True,
        verified_targets=target.verified_targets,
    )


async def _publish_full_pipeline(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    tenant_id: str,
    kb_id: str,
    submission_key: str,
    title: str = "规范文档.md",
    client_doc_id: str | None = None,
    doc_uid: str | None = None,
    generation: int = 1,
    outcome: IngestOutcome = IngestOutcome.NORMAL,
    clock_time: datetime = BASE_CLOCK_TIME,
) -> tuple[str, str, str]:
    """按正式命令链路完成 accept -> claim -> verify -> publish，返回 (doc_uid, run_uid, build_uid)。"""
    async with session_factory() as db:
        acc = await accept_submission(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            submission_key=submission_key,
            request_digest=f"dig-{submission_key}",
            title=title,
            mime_type="text/markdown",
            raw_sha256="a" * 64,
            raw_object_key=f"raw/{submission_key}.md",
            release_code="rel@1",
            generation=generation,
            client_doc_id=client_doc_id,
            doc_uid=doc_uid,
            clock=lambda: clock_time,
        )
        assert acc.applied is True
        assert acc.data is not None
        out_doc_uid = acc.data.doc_uid
        run_uid = acc.data.run_uid

        clm = await claim_run(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            run_uid=run_uid,
            worker_owner="worker-pub",
            lease_ttl_seconds=120,
            clock=lambda: clock_time + timedelta(seconds=1),
        )
        assert clm.applied is True
        assert clm.data is not None
        build_uid = clm.data.build_uid

        proof = await _seed_chunk_evidences_and_proof(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=out_doc_uid,
            doc_version=int(acc.data.doc_version),
            generation=generation,
            build_uid=build_uid,
            chunk_count=5,
        )
        ver = await verify_build_index(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            run_uid=run_uid,
            build_uid=build_uid,
            worker_owner="worker-pub",
            expected_epoch=1,
            proof=proof,
            clock=lambda: clock_time + timedelta(seconds=2),
        )
        assert ver.applied is True

        pub = await publish_verified_build(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            run_uid=run_uid,
            build_uid=build_uid,
            worker_owner="worker-pub",
            expected_epoch=1,
            outcome=outcome,
            clock=lambda: clock_time + timedelta(seconds=3),
        )
        assert pub.applied is True
        return out_doc_uid, run_uid, build_uid


def test_pr04_ac01_command_matrix_forbidden_edges_and_mid_tx_rollback(
    pg_head_db: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PR04-AC01：验证核心命令矩阵、禁止转换边拦截与事务中途异常整体回滚（零部分提交）。"""

    async def _run() -> None:
        engine, session_factory = _make_session_factory(pg_head_db)
        try:
            async with session_factory() as db:
                await _seed_binding(db, tenant_id="t-ac01", kb_id="kb-ac01", active_generation=1)

            # 1. 正常路径完成发布与禁止边拦截
            doc_uid, run_uid, build_uid = await _publish_full_pipeline(
                session_factory,
                tenant_id="t-ac01",
                kb_id="kb-ac01",
                submission_key="sub-ac01-v1",
                client_doc_id="doc-ac01",
            )
            async with session_factory() as db:
                # 禁止边：ACTIVE -> DRAFT 拒绝
                bad_lc = await apply_lifecycle_transition(
                    db,
                    tenant_id="t-ac01",
                    kb_id="kb-ac01",
                    doc_uid=doc_uid,
                    target_status=DocumentLifecycleStatus.DRAFT,
                    clock=lambda: BASE_CLOCK_TIME + timedelta(seconds=10),
                )
                assert bad_lc.applied is False
                assert bad_lc.conflict_kind == TransitionConflictKind.STATE_CONFLICT

                # 禁止边：SUCCEEDED -> CANCELLED 返回 409/40921
                with pytest.raises(TransitionConflictError) as exc_info:
                    await cancel_or_supersede_run(
                        db,
                        tenant_id="t-ac01",
                        kb_id="kb-ac01",
                        run_uid=run_uid,
                        clock=lambda: BASE_CLOCK_TIME + timedelta(seconds=10),
                    )
                assert exc_info.value.status_code == 409
                assert exc_info.value.custom_code == 40921

            # 2. 注入事务中途失败（audit 阶段抛异常），验证零部分提交
            async def _boom_audit(*args: Any, **kwargs: Any) -> Any:
                del args, kwargs
                raise RuntimeError("injected mid-tx failure before commit")

            monkeypatch.setattr(ingestion_transitions, "record_audit_log", _boom_audit)
            async with session_factory() as db:
                with pytest.raises(RuntimeError, match="injected mid-tx failure"):
                    await accept_submission(
                        db,
                        tenant_id="t-ac01",
                        kb_id="kb-ac01",
                        submission_key="sub-ac01-rollback",
                        request_digest="dig-rollback",
                        title="回滚测试文档.md",
                        mime_type="text/markdown",
                        raw_sha256="f" * 64,
                        raw_object_key="raw/rollback.md",
                        release_code="rel@1",
                        clock=lambda: BASE_CLOCK_TIME + timedelta(seconds=20),
                    )
                await db.rollback()

            # 第三独立会话核实：回滚后无任何半成品业务行、审计行或发件箱行
            async with session_factory() as verify_db:
                sub_cnt = await verify_db.scalar(
                    select(func.count(KbIngestSubmission.id)).where(
                        KbIngestSubmission.submission_key == "sub-ac01-rollback",
                    ),
                )
                doc_cnt = await verify_db.scalar(
                    select(func.count(KbDocument.id)).where(KbDocument.title == "回滚测试文档.md"),
                )
                outbox_cnt = await verify_db.scalar(
                    select(func.count(KbOutboxEvent.id)).where(
                        KbOutboxEvent.tenant_id == "t-ac01",
                        KbOutboxEvent.doc_uid != doc_uid,
                    ),
                )
                audit_cnt = await verify_db.scalar(
                    select(func.count(KbAuditLog.id)).where(
                        KbAuditLog.tenant_id == "t-ac01",
                        KbAuditLog.idempotency_key == "sub-ac01-rollback",
                    ),
                )
                assert sub_cnt == 0
                assert doc_cnt == 0
                assert outbox_cnt == 0
                assert audit_cnt == 0
                # 原 v1 构建保持 PUBLISHED
                b_status = await verify_db.scalar(select(KbDocBuild.build_status).where(KbDocBuild.build_uid == build_uid))
                assert b_status == BuildStatus.PUBLISHED.value
        finally:
            await engine.dispose()

    asyncio.run(_run())


def test_pr04_ac02_concurrent_accept_submission_idempotency_and_digest_conflict(pg_head_db: str) -> None:
    """PR04-AC02：真实 PG 双会话并发同键同摘要（仅一份版本/run/派发）与同键异摘要（409/40930）。"""

    async def _run() -> None:
        engine, session_factory = _make_session_factory(pg_head_db)
        try:
            barrier = asyncio.Barrier(2)

            async def _worker_same(idx: int) -> Any:
                async with session_factory() as db:
                    await barrier.wait()
                    return await accept_submission(
                        db,
                        tenant_id="t-ac02",
                        kb_id="kb-ac02",
                        submission_key="key-same-001",
                        request_digest="digest-identical-aaa",
                        title="并发幂等文档.md",
                        mime_type="text/markdown",
                        raw_sha256="1" * 64,
                        raw_object_key="raw/same.md",
                        release_code="rel@1",
                        actor=f"caller-{idx}",
                        clock=lambda: BASE_CLOCK_TIME,
                    )

            res1, res2 = await asyncio.gather(_worker_same(1), _worker_same(2))
            applied_flags = [res1.applied, res2.applied]
            assert applied_flags.count(True) == 1
            assert applied_flags.count(False) == 1
            loser = res2 if res1.applied else res1
            assert loser.conflict_kind == TransitionConflictKind.REPLAY_IDEMPOTENT
            assert res1.data is not None
            assert res2.data is not None
            assert res1.data.doc_uid == res2.data.doc_uid
            assert res1.data.run_uid == res2.data.run_uid
            assert res1.data.doc_version == 1
            assert res1.data.build_uid is None

            # 第三会话核实：仅一份文档、一份版本、一份 run、一份派发 Outbox
            async with session_factory() as verify_db:
                assert await verify_db.scalar(select(func.count(KbDocument.id)).where(KbDocument.tenant_id == "t-ac02")) == 1
                assert await verify_db.scalar(select(func.count(KbDocVersion.id)).where(KbDocVersion.tenant_id == "t-ac02")) == 1
                assert await verify_db.scalar(select(func.count(KbIngestRun.id)).where(KbIngestRun.tenant_id == "t-ac02")) == 1
                assert await verify_db.scalar(select(func.count(KbOutboxEvent.id)).where(KbOutboxEvent.tenant_id == "t-ac02")) == 1

            # 同键异摘要 -> 409/40930 且不新增任何写入
            async with session_factory() as db_conflict:
                with pytest.raises(TransitionConflictError) as exc_info:
                    await accept_submission(
                        db_conflict,
                        tenant_id="t-ac02",
                        kb_id="kb-ac02",
                        submission_key="key-same-001",
                        request_digest="digest-different-bbb",
                        title="篡改内容文档.md",
                        mime_type="text/markdown",
                        raw_sha256="2" * 64,
                        raw_object_key="raw/diff.md",
                        release_code="rel@1",
                        clock=lambda: BASE_CLOCK_TIME + timedelta(seconds=5),
                    )
                assert exc_info.value.status_code == 409
                assert exc_info.value.custom_code == 40930
                assert exc_info.value.conflict_kind == TransitionConflictKind.STATE_CONFLICT

            async with session_factory() as verify_db:
                assert await verify_db.scalar(select(func.count(KbDocument.id)).where(KbDocument.tenant_id == "t-ac02")) == 1
                assert await verify_db.scalar(select(func.count(KbIngestRun.id)).where(KbIngestRun.tenant_id == "t-ac02")) == 1

            # 验证 auto_commit=False 在外层事务内命中并发保存点冲突时不破坏会话，安全返回 REPLAY_IDEMPOTENT
            barrier_nested = asyncio.Barrier(2)

            async def _worker_nested(idx: int) -> Any:
                async with session_factory() as db:
                    await barrier_nested.wait()
                    res = await accept_submission(
                        db,
                        tenant_id="t-ac02",
                        kb_id="kb-ac02",
                        submission_key="key-nested-002",
                        request_digest="digest-nested-ccc",
                        title="保存点幂等文档.md",
                        mime_type="text/markdown",
                        raw_sha256="3" * 64,
                        raw_object_key="raw/nested.md",
                        release_code="rel@1",
                        actor=f"nested-{idx}",
                        clock=lambda: BASE_CLOCK_TIME + timedelta(seconds=10),
                        auto_commit=False,
                    )
                    await db.commit()
                    return res

            n1, n2 = await asyncio.gather(_worker_nested(1), _worker_nested(2))
            assert [n1.applied, n2.applied].count(True) == 1
            assert n1.data is not None
            assert n2.data is not None
            assert n1.data.run_uid == n2.data.run_uid
        finally:
            await engine.dispose()

    asyncio.run(_run())


def test_pr04_ac03_concurrent_dual_worker_claim_and_fenced_renew(pg_head_db: str) -> None:
    """PR04-AC03：双 Worker 并发认领互斥，错误 owner、旧 epoch 与租约过期均被拒绝续租。"""

    async def _run() -> None:
        engine, session_factory = _make_session_factory(pg_head_db)
        try:
            async with session_factory() as db:
                acc = await accept_submission(
                    db,
                    tenant_id="t-ac03",
                    kb_id="kb-ac03",
                    submission_key="sub-ac03",
                    request_digest="dig-ac03",
                    title="并发认领测试.md",
                    mime_type="text/markdown",
                    raw_sha256="3" * 64,
                    raw_object_key="raw/ac03.md",
                    release_code="rel@1",
                    clock=lambda: BASE_CLOCK_TIME,
                )
                assert acc.applied is True
                assert acc.data is not None
                run_uid = acc.data.run_uid

            barrier = asyncio.Barrier(2)

            async def _race_claim(owner: str) -> Any:
                async with session_factory() as db:
                    await barrier.wait()
                    return await claim_run(
                        db,
                        tenant_id="t-ac03",
                        kb_id="kb-ac03",
                        run_uid=run_uid,
                        worker_owner=owner,
                        lease_ttl_seconds=60,
                        clock=lambda: BASE_CLOCK_TIME + timedelta(seconds=1),
                    )

            r_a, r_b = await asyncio.gather(_race_claim("worker-A"), _race_claim("worker-B"))
            winners = [r for r in (r_a, r_b) if r.applied]
            losers = [r for r in (r_a, r_b) if not r.applied]
            assert len(winners) == 1
            assert len(losers) == 1
            assert losers[0].conflict_kind == TransitionConflictKind.STALE_EPOCH_FENCED
            winner = winners[0]
            assert winner.data is not None
            assert winner.data.run_epoch == 1
            winner_owner = winner.data.worker_owner
            wrong_owner = "worker-B" if winner_owner == "worker-A" else "worker-A"

            async with session_factory() as db:
                # 1. 错误 owner 拒绝续租
                bad_owner = await renew_lease_and_progress(
                    db,
                    tenant_id="t-ac03",
                    kb_id="kb-ac03",
                    run_uid=run_uid,
                    worker_owner=wrong_owner,
                    expected_epoch=1,
                    current_stage="parsing",
                    clock=lambda: BASE_CLOCK_TIME + timedelta(seconds=10),
                )
                assert bad_owner.applied is False
                assert bad_owner.conflict_kind == TransitionConflictKind.STALE_EPOCH_FENCED

                # 2. 旧 epoch 拒绝续租
                bad_epoch = await renew_lease_and_progress(
                    db,
                    tenant_id="t-ac03",
                    kb_id="kb-ac03",
                    run_uid=run_uid,
                    worker_owner=winner_owner,
                    expected_epoch=0,
                    current_stage="parsing",
                    clock=lambda: BASE_CLOCK_TIME + timedelta(seconds=10),
                )
                assert bad_epoch.applied is False
                assert bad_epoch.conflict_kind == TransitionConflictKind.STALE_EPOCH_FENCED

                # 3. 合法持有者在租约期内续租成功
                ok_renew = await renew_lease_and_progress(
                    db,
                    tenant_id="t-ac03",
                    kb_id="kb-ac03",
                    run_uid=run_uid,
                    worker_owner=winner_owner,
                    expected_epoch=1,
                    lease_ttl_seconds=60,
                    current_stage="chunking",
                    checkpoint_json={"page": 3},
                    clock=lambda: BASE_CLOCK_TIME + timedelta(seconds=15),
                )
                assert ok_renew.applied is True

                # 4. 租约过期后（t0 + 15 + 60 = t0 + 75）即使持有者与 epoch 正确也拒绝续租
                expired_renew = await renew_lease_and_progress(
                    db,
                    tenant_id="t-ac03",
                    kb_id="kb-ac03",
                    run_uid=run_uid,
                    worker_owner=winner_owner,
                    expected_epoch=1,
                    current_stage="embedding",
                    clock=lambda: BASE_CLOCK_TIME + timedelta(seconds=80),
                )
                assert expired_renew.applied is False
                assert expired_renew.conflict_kind == TransitionConflictKind.STALE_EPOCH_FENCED

            async with session_factory() as verify_db:
                build_cnt = await verify_db.scalar(select(func.count(KbDocBuild.id)).where(KbDocBuild.run_uid == run_uid))
                run_row = (await verify_db.execute(select(KbIngestRun).where(KbIngestRun.run_uid == run_uid))).scalar_one()
                assert build_cnt == 1
                assert run_row.run_epoch == 1
                assert run_row.worker_owner == winner_owner
                assert run_row.current_stage == "chunking"
        finally:
            await engine.dispose()

    asyncio.run(_run())


def test_pr04_ac04_transient_failure_16_guard_reclaim_truth_table_and_poison_threshold(pg_head_db: str) -> None:
    """PR04-AC04：主动临时故障租约守卫、16 组合失联回收真值表、双回收竞争、4 次崩溃隔离与重复到期扫描幂等。"""

    async def _run() -> None:
        engine, session_factory = _make_session_factory(pg_head_db)
        try:
            # 1. 验证 report_transient_failure 须持有有效租约且不递增 crash_count
            async with session_factory() as db:
                acc_tf = await accept_submission(
                    db,
                    tenant_id="t-ac04",
                    kb_id="kb-ac04",
                    submission_key="sub-ac04-tf",
                    request_digest="dig-ac04-tf",
                    title="临时故障文档.md",
                    mime_type="text/markdown",
                    raw_sha256="4" * 64,
                    raw_object_key="raw/ac04_tf.md",
                    release_code="rel@1",
                    clock=lambda: BASE_CLOCK_TIME,
                )
                assert acc_tf.data is not None
                tf_run_uid = acc_tf.data.run_uid
                c_tf = await claim_run(
                    db,
                    tenant_id="t-ac04",
                    kb_id="kb-ac04",
                    run_uid=tf_run_uid,
                    worker_owner="w-tf",
                    lease_ttl_seconds=30,
                    clock=lambda: BASE_CLOCK_TIME,
                )
                assert c_tf.data is not None
                tf_build = c_tf.data.build_uid

                # 过期租约上报临时故障被拒绝
                tf_expired = await report_transient_failure(
                    db,
                    tenant_id="t-ac04",
                    kb_id="kb-ac04",
                    run_uid=tf_run_uid,
                    worker_owner="w-tf",
                    expected_epoch=1,
                    expected_build_uid=tf_build,
                    retry_delay_seconds=20,
                    clock=lambda: BASE_CLOCK_TIME + timedelta(seconds=35),
                )
                assert tf_expired.applied is False
                assert tf_expired.conflict_kind == TransitionConflictKind.STALE_EPOCH_FENCED

                # 有效租约上报临时故障成功，crash_count 保持 0，未发布构建废弃
                tf_ok = await report_transient_failure(
                    db,
                    tenant_id="t-ac04",
                    kb_id="kb-ac04",
                    run_uid=tf_run_uid,
                    worker_owner="w-tf",
                    expected_epoch=1,
                    expected_build_uid=tf_build,
                    retry_delay_seconds=20,
                    error_code="UPSTREAM_429",
                    error_detail="rate limited",
                    clock=lambda: BASE_CLOCK_TIME + timedelta(seconds=10),
                )
                assert tf_ok.applied is True
                assert tf_ok.data is not None
                assert tf_ok.data.run_status == IngestRunStatus.RETRY_WAIT.value
                assert tf_ok.data.crash_count == 0
                b_tf_status = await db.scalar(select(KbDocBuild.build_status).where(KbDocBuild.build_uid == tf_build))
                assert b_tf_status == BuildStatus.DISCARDED.value

            # 2. 完整 16 组合（2^4）四条件 AND 真值表验证：仅 (True, True, True, True) 放行，其余 15 种零修改
            for idx, (is_running, epoch_ok, build_ok, lease_expired) in enumerate(
                itertools.product([False, True], repeat=4),
            ):
                async with session_factory() as db:
                    acc_tt = await accept_submission(
                        db,
                        tenant_id="t-ac04",
                        kb_id="kb-ac04",
                        submission_key=f"sub-tt-{idx}",
                        request_digest=f"dig-tt-{idx}",
                        title=f"真值表-{idx}.md",
                        mime_type="text/markdown",
                        raw_sha256="5" * 64,
                        raw_object_key=f"raw/tt_{idx}.md",
                        release_code="rel@1",
                        clock=lambda: BASE_CLOCK_TIME,
                    )
                    assert acc_tt.data is not None
                    r_uid = acc_tt.data.run_uid
                    actual_build = generate_uuid7()
                    if is_running:
                        c_tt = await claim_run(
                            db,
                            tenant_id="t-ac04",
                            kb_id="kb-ac04",
                            run_uid=r_uid,
                            worker_owner="w-tt",
                            lease_ttl_seconds=30,
                            clock=lambda: BASE_CLOCK_TIME,
                        )
                        assert c_tt.data is not None
                        actual_build = c_tt.data.build_uid

                    eval_clock = BASE_CLOCK_TIME + timedelta(seconds=40 if lease_expired else 10)
                    rec_tt = await reclaim_expired_attempt(
                        db,
                        tenant_id="t-ac04",
                        kb_id="kb-ac04",
                        run_uid=r_uid,
                        expected_epoch=1 if epoch_ok else 99,
                        expected_build_uid=actual_build if build_ok else generate_uuid7(),
                        retry_delay_seconds=10,
                        clock=lambda t=eval_clock: t,
                    )
                    expected_accept = is_running and epoch_ok and build_ok and lease_expired
                    assert rec_tt.applied is expected_accept
                    run_after = (await db.execute(select(KbIngestRun).where(KbIngestRun.run_uid == r_uid))).scalar_one()
                    if expected_accept:
                        assert run_after.run_status == IngestRunStatus.RETRY_WAIT.value
                        assert run_after.crash_count == 1
                    else:
                        assert run_after.crash_count == 0
                        assert run_after.run_status == (IngestRunStatus.RUNNING.value if is_running else IngestRunStatus.QUEUED.value)

            # 3. 过期后双回收竞争（仅一次递增 crash_count）+ 重复到期扫描竞争（至多一条派发事件）+ 第 4 次崩溃转 POISONED
            async with session_factory() as db:
                acc_p = await accept_submission(
                    db,
                    tenant_id="t-ac04",
                    kb_id="kb-ac04",
                    submission_key="sub-ac04-poison",
                    request_digest="dig-ac04-poison",
                    title="四次崩溃毒文档.md",
                    mime_type="text/markdown",
                    raw_sha256="6" * 64,
                    raw_object_key="raw/poison.md",
                    release_code="rel@1",
                    clock=lambda: BASE_CLOCK_TIME,
                )
                assert acc_p.data is not None
                p_run_uid = acc_p.data.run_uid

            cur_t = BASE_CLOCK_TIME
            for crash_no in range(1, 5):
                async with session_factory() as db:
                    c_p = await claim_run(
                        db,
                        tenant_id="t-ac04",
                        kb_id="kb-ac04",
                        run_uid=p_run_uid,
                        worker_owner=f"w-p-{crash_no}",
                        lease_ttl_seconds=30,
                        clock=lambda t=cur_t: t,
                    )
                    assert c_p.applied is True
                    assert c_p.data is not None
                    b_p = c_p.data.build_uid

                cur_t = cur_t + timedelta(seconds=35)
                if crash_no == 1:
                    # 首次过期执行双会话并发回收竞争
                    rec_barrier = asyncio.Barrier(2)

                    async def _race_reclaim(t_now: datetime, b_uid: str, b_sync: asyncio.Barrier) -> Any:
                        async with session_factory() as rdb:
                            await b_sync.wait()
                            return await reclaim_expired_attempt(
                                rdb,
                                tenant_id="t-ac04",
                                kb_id="kb-ac04",
                                run_uid=p_run_uid,
                                expected_epoch=1,
                                expected_build_uid=b_uid,
                                retry_delay_seconds=10,
                                clock=lambda t=t_now: t,
                            )

                    rr1, rr2 = await asyncio.gather(_race_reclaim(cur_t, b_p, rec_barrier), _race_reclaim(cur_t, b_p, rec_barrier))
                    assert [rr1.applied, rr2.applied].count(True) == 1
                else:
                    async with session_factory() as db:
                        rr = await reclaim_expired_attempt(
                            db,
                            tenant_id="t-ac04",
                            kb_id="kb-ac04",
                            run_uid=p_run_uid,
                            expected_epoch=crash_no,
                            expected_build_uid=b_p,
                            retry_delay_seconds=10,
                            clock=lambda t=cur_t: t,
                        )
                        assert rr.applied is True

                async with session_factory() as verify_db:
                    row = (await verify_db.execute(select(KbIngestRun).where(KbIngestRun.run_uid == p_run_uid))).scalar_one()
                    assert row.crash_count == crash_no
                    if crash_no < 4:
                        assert row.run_status == IngestRunStatus.RETRY_WAIT.value
                    else:
                        assert row.run_status == IngestRunStatus.POISONED.value

                if crash_no < 4:
                    cur_t = cur_t + timedelta(seconds=15)
                    # 并发重复到期扫描：至多创建一条补投派发事件
                    enq_barrier = asyncio.Barrier(2)

                    async def _race_enqueue(t_now: datetime, b_sync: asyncio.Barrier) -> Any:
                        async with session_factory() as edb:
                            await b_sync.wait()
                            return await enqueue_due_retry(
                                edb,
                                tenant_id="t-ac04",
                                kb_id="kb-ac04",
                                run_uid=p_run_uid,
                                clock=lambda t=t_now: t,
                            )

                    e1, e2 = await asyncio.gather(_race_enqueue(cur_t, enq_barrier), _race_enqueue(cur_t, enq_barrier))
                    assert [e1.applied, e2.applied].count(True) == 1
                    async with session_factory() as verify_db:
                        dedup_key = f"dispatch:t-ac04:kb-ac04:{p_run_uid}:retry:{crash_no}"
                        ev_cnt = await verify_db.scalar(select(func.count(KbOutboxEvent.id)).where(KbOutboxEvent.dedup_key == dedup_key))
                        assert ev_cnt == 1
        finally:
            await engine.dispose()

    asyncio.run(_run())


def test_pr04_ac05_v1_active_preserved_when_v2_fails_and_manual_retry_chain(pg_head_db: str) -> None:
    """PR04-AC05：v1 生效期间 v2 在 STAGING/INDEXING/VERIFIED 失败均废弃未发布构建且保留 v1 指针，人工重试建立关联新 run。"""

    async def _run() -> None:
        engine, session_factory = _make_session_factory(pg_head_db)
        try:
            async with session_factory() as db:
                await _seed_binding(db, tenant_id="t-ac05", kb_id="kb-ac05", active_generation=1)

            doc_uid, _, v1_build_uid = await _publish_full_pipeline(
                session_factory,
                tenant_id="t-ac05",
                kb_id="kb-ac05",
                submission_key="sub-ac05-v1",
                client_doc_id="doc-ac05",
            )

            last_failed_run_uid = ""
            for step_idx, target_stage in enumerate(("STAGING", "INDEXING", "VERIFIED"), start=1):
                t_step = BASE_CLOCK_TIME + timedelta(minutes=step_idx)
                async with session_factory() as db:
                    acc_v2 = await accept_submission(
                        db,
                        tenant_id="t-ac05",
                        kb_id="kb-ac05",
                        submission_key=f"sub-ac05-v2-{step_idx}",
                        request_digest=f"dig-ac05-v2-{step_idx}",
                        title="换版失败测试.md",
                        mime_type="text/markdown",
                        raw_sha256="7" * 64,
                        raw_object_key=f"raw/v2_{step_idx}.md",
                        release_code="rel@1",
                        doc_uid=doc_uid,
                        clock=lambda t=t_step: t,
                    )
                    assert acc_v2.applied is True
                    assert acc_v2.data is not None
                    v2_run_uid = acc_v2.data.run_uid

                    clm_v2 = await claim_run(
                        db,
                        tenant_id="t-ac05",
                        kb_id="kb-ac05",
                        run_uid=v2_run_uid,
                        worker_owner="w-v2",
                        lease_ttl_seconds=120,
                        clock=lambda t=t_step: t + timedelta(seconds=1),
                    )
                    assert clm_v2.applied is True
                    assert clm_v2.data is not None
                    v2_build_uid = clm_v2.data.build_uid

                    if target_stage in {"INDEXING", "VERIFIED"}:
                        idx_res = await mark_build_indexing(
                            db,
                            tenant_id="t-ac05",
                            kb_id="kb-ac05",
                            build_uid=v2_build_uid,
                            run_uid=v2_run_uid,
                            run_epoch=1,
                            chunk_count=3,
                            clock=lambda t=t_step: t + timedelta(seconds=2),
                            auto_commit=True,
                        )
                        assert idx_res.applied is True
                    if target_stage == "VERIFIED":
                        ver_proof = await _seed_chunk_evidences_and_proof(
                            db,
                            tenant_id="t-ac05",
                            kb_id="kb-ac05",
                            doc_uid=doc_uid,
                            doc_version=int(acc_v2.data.doc_version),
                            generation=1,
                            build_uid=v2_build_uid,
                            chunk_count=3,
                        )
                        ver_res = await verify_build_index(
                            db,
                            tenant_id="t-ac05",
                            kb_id="kb-ac05",
                            run_uid=v2_run_uid,
                            build_uid=v2_build_uid,
                            worker_owner="w-v2",
                            expected_epoch=1,
                            proof=ver_proof,
                            clock=lambda t=t_step: t + timedelta(seconds=3),
                        )
                        assert ver_res.applied is True

                    fail_res = await fail_run_permanently(
                        db,
                        tenant_id="t-ac05",
                        kb_id="kb-ac05",
                        run_uid=v2_run_uid,
                        worker_owner="w-v2",
                        expected_epoch=1,
                        expected_build_uid=v2_build_uid,
                        stage=target_stage.lower(),
                        error_code=f"FAIL_AT_{target_stage}",
                        error_detail=f"simulated failure at {target_stage}",
                        trace_id=f"trace-{step_idx}",
                        clock=lambda t=t_step: t + timedelta(seconds=4),
                    )
                    assert fail_res.applied is True
                    last_failed_run_uid = v2_run_uid

                # 核实：v2 构建已 DISCARDED，v1 指针与 PUBLISHED 构建毫发无损
                async with session_factory() as verify_db:
                    v2_b = (await verify_db.execute(select(KbDocBuild).where(KbDocBuild.build_uid == v2_build_uid))).scalar_one()
                    v1_b = (await verify_db.execute(select(KbDocBuild).where(KbDocBuild.build_uid == v1_build_uid))).scalar_one()
                    ptr = (
                        await verify_db.execute(
                            select(KbActivePointer).where(
                                KbActivePointer.tenant_id == "t-ac05",
                                KbActivePointer.kb_id == "kb-ac05",
                                KbActivePointer.doc_uid == doc_uid,
                            ),
                        )
                    ).scalar_one()
                    assert v2_b.build_status == BuildStatus.DISCARDED.value
                    assert v1_b.build_status == BuildStatus.PUBLISHED.value
                    assert ptr.active_build_uid == v1_build_uid
                    assert ptr.active_doc_version == 1

            # 人工重试：建立关联新 run（parent_run_uid 指向失败 run），旧终态 run 保持不变
            async with session_factory() as db:
                retry_res = await create_manual_retry_run(
                    db,
                    tenant_id="t-ac05",
                    kb_id="kb-ac05",
                    parent_run_uid=last_failed_run_uid,
                    actor="admin-op",
                    reason="修复配置后重试",
                    trace_id="trace-retry",
                    clock=lambda: BASE_CLOCK_TIME + timedelta(minutes=10),
                )
                assert retry_res.applied is True
                assert retry_res.data is not None
                assert retry_res.data.run_uid != last_failed_run_uid
                assert retry_res.data.parent_run_uid == last_failed_run_uid
                assert retry_res.data.run_status == IngestRunStatus.QUEUED.value
                assert retry_res.data.build_uid is None

                old_run = (await db.execute(select(KbIngestRun).where(KbIngestRun.run_uid == last_failed_run_uid))).scalar_one()
                assert old_run.run_status == IngestRunStatus.FAILED.value
        finally:
            await engine.dispose()

    asyncio.run(_run())


def test_pr04_ac06_index_verification_proof_and_outbox_ack_cannot_publish(pg_head_db: str) -> None:
    """PR04-AC06：缺块/错误代际/未刷新/过期尝试拒绝核验与发布；未核验构建不可发布；Outbox ACK 无法单独激活指针。"""

    async def _run() -> None:
        engine, session_factory = _make_session_factory(pg_head_db)
        try:
            async with session_factory() as db:
                await _seed_binding(db, tenant_id="t-ac06", kb_id="kb-ac06", active_generation=1)
                acc = await accept_submission(
                    db,
                    tenant_id="t-ac06",
                    kb_id="kb-ac06",
                    submission_key="sub-ac06",
                    request_digest="dig-ac06",
                    title="核验证明测试.md",
                    mime_type="text/markdown",
                    raw_sha256="8" * 64,
                    raw_object_key="raw/ac06.md",
                    release_code="rel@1",
                    generation=1,
                    clock=lambda: BASE_CLOCK_TIME,
                )
                assert acc.data is not None
                doc_uid = acc.data.doc_uid
                run_uid = acc.data.run_uid

                clm = await claim_run(
                    db,
                    tenant_id="t-ac06",
                    kb_id="kb-ac06",
                    run_uid=run_uid,
                    worker_owner="w-ac06",
                    lease_ttl_seconds=60,
                    clock=lambda: BASE_CLOCK_TIME + timedelta(seconds=1),
                )
                assert clm.data is not None
                build_uid = clm.data.build_uid

                # 1. 缺块证明拒绝核验
                bad_chunks = await verify_build_index(
                    db,
                    tenant_id="t-ac06",
                    kb_id="kb-ac06",
                    run_uid=run_uid,
                    build_uid=build_uid,
                    worker_owner="w-ac06",
                    expected_epoch=1,
                    proof=IndexVerificationProof(build_uid=build_uid, generation=1, chunk_count=3, expected_chunk_count=5),
                    clock=lambda: BASE_CLOCK_TIME + timedelta(seconds=5),
                )
                assert bad_chunks.applied is False
                assert bad_chunks.error_code == "INDEX_PROOF_CHUNK_MISMATCH"

                # 2. 错误代际证明拒绝核验
                bad_gen = await verify_build_index(
                    db,
                    tenant_id="t-ac06",
                    kb_id="kb-ac06",
                    run_uid=run_uid,
                    build_uid=build_uid,
                    worker_owner="w-ac06",
                    expected_epoch=1,
                    proof=IndexVerificationProof(build_uid=build_uid, generation=2, chunk_count=5, expected_chunk_count=5),
                    clock=lambda: BASE_CLOCK_TIME + timedelta(seconds=5),
                )
                assert bad_gen.applied is False
                assert bad_gen.error_code == "INDEX_PROOF_GENERATION_MISMATCH"

                # 3. 过期尝试拒绝核验
                stale_ver = await verify_build_index(
                    db,
                    tenant_id="t-ac06",
                    kb_id="kb-ac06",
                    run_uid=run_uid,
                    build_uid=build_uid,
                    worker_owner="w-ac06",
                    expected_epoch=1,
                    proof=IndexVerificationProof(build_uid=build_uid, generation=1, chunk_count=5, expected_chunk_count=5),
                    clock=lambda: BASE_CLOCK_TIME + timedelta(seconds=90),
                )
                assert stale_ver.applied is False
                assert stale_ver.conflict_kind == TransitionConflictKind.STALE_EPOCH_FENCED

                # 4. 未核验（STAGING）构建直接申请发布必须被拒绝
                unverified_pub = await publish_verified_build(
                    db,
                    tenant_id="t-ac06",
                    kb_id="kb-ac06",
                    run_uid=run_uid,
                    build_uid=build_uid,
                    worker_owner="w-ac06",
                    expected_epoch=1,
                    clock=lambda: BASE_CLOCK_TIME + timedelta(seconds=10),
                )
                assert unverified_pub.applied is False
                assert unverified_pub.error_code == "BUILD_NOT_VERIFIED"

                # 5. PR17: DISPATCH_INGEST 归属派发器管理，通用 Outbox 回写拒绝；UPSERT_INDEX 投递确认也绝不能单独激活生效指针
                dispatch_ev = (await db.execute(select(KbOutboxEvent).where(KbOutboxEvent.doc_uid == doc_uid))).scalar_one()
                guard_res = await advance_outbox_target_delivery(
                    db,
                    event_id=int(dispatch_ev.id),
                    target_status=OutboxTargetStatus.IN_FLIGHT,
                    clock=lambda: BASE_CLOCK_TIME + timedelta(seconds=10),
                )
                assert guard_res.applied is False
                assert guard_res.error_code == "OUTBOX_NOT_FOUND"

                upsert_ev, _created = await enqueue_outbox_event_in_tx(
                    db,
                    tenant_id="t-ac06",
                    kb_id="kb-ac06",
                    doc_uid=doc_uid,
                    doc_version=1,
                    build_uid=build_uid,
                    event_type=OutboxEventType.UPSERT_INDEX,
                    dedup_key=f"ac06-upsert-{build_uid}",
                    payload_json={"build_uid": build_uid},
                    clock=lambda: BASE_CLOCK_TIME + timedelta(seconds=10),
                    auto_commit=True,
                )
                step1 = await advance_outbox_target_delivery(
                    db,
                    event_id=int(upsert_ev.id),
                    target_status=OutboxTargetStatus.IN_FLIGHT,
                    clock=lambda: BASE_CLOCK_TIME + timedelta(seconds=11),
                )
                step2 = await advance_outbox_target_delivery(
                    db,
                    event_id=int(upsert_ev.id),
                    target_status=OutboxTargetStatus.DELIVERED,
                    clock=lambda: BASE_CLOCK_TIME + timedelta(seconds=12),
                )
                assert step1.applied is True
                assert step2.applied is True
                ptr_after_ack = (
                    await db.execute(
                        select(KbActivePointer).where(KbActivePointer.doc_uid == doc_uid),
                    )
                ).scalar_one_or_none()
                assert ptr_after_ack is None

                # 6. 通过有效核验证明后发布成功
                ok_proof = await _seed_chunk_evidences_and_proof(
                    db,
                    tenant_id="t-ac06",
                    kb_id="kb-ac06",
                    doc_uid=doc_uid,
                    doc_version=1,
                    generation=1,
                    build_uid=build_uid,
                    chunk_count=5,
                )
                ok_ver = await verify_build_index(
                    db,
                    tenant_id="t-ac06",
                    kb_id="kb-ac06",
                    run_uid=run_uid,
                    build_uid=build_uid,
                    worker_owner="w-ac06",
                    expected_epoch=1,
                    proof=ok_proof,
                    clock=lambda: BASE_CLOCK_TIME + timedelta(seconds=15),
                )
                assert ok_ver.applied is True
                ok_pub = await publish_verified_build(
                    db,
                    tenant_id="t-ac06",
                    kb_id="kb-ac06",
                    run_uid=run_uid,
                    build_uid=build_uid,
                    worker_owner="w-ac06",
                    expected_epoch=1,
                    clock=lambda: BASE_CLOCK_TIME + timedelta(seconds=16),
                )
                assert ok_pub.applied is True
                ptr_final = (await db.execute(select(KbActivePointer).where(KbActivePointer.doc_uid == doc_uid))).scalar_one()
                assert ptr_final.active_build_uid == build_uid
        finally:
            await engine.dispose()

    asyncio.run(_run())


def test_pr04_ac07_concurrent_cancel_or_supersede_vs_publish_both_orders(pg_head_db: str) -> None:
    """PR04-AC07：并发取消/取代与发布在两种提交顺序下终态唯一，终止先提交阻断发布，发布先提交返回 409/40921。"""

    async def _run() -> None:
        engine, session_factory = _make_session_factory(pg_head_db)
        try:
            async with session_factory() as db:
                await _seed_binding(db, tenant_id="t-ac07", kb_id="kb-ac07", active_generation=1)

            async def _prepare_verified(sub_key: str) -> tuple[str, str, str]:
                async with session_factory() as db:
                    acc = await accept_submission(
                        db,
                        tenant_id="t-ac07",
                        kb_id="kb-ac07",
                        submission_key=sub_key,
                        request_digest=f"dig-{sub_key}",
                        title=f"{sub_key}.md",
                        mime_type="text/markdown",
                        raw_sha256="9" * 64,
                        raw_object_key=f"raw/{sub_key}.md",
                        release_code="rel@1",
                        clock=lambda: BASE_CLOCK_TIME,
                    )
                    assert acc.data is not None
                    clm = await claim_run(
                        db,
                        tenant_id="t-ac07",
                        kb_id="kb-ac07",
                        run_uid=acc.data.run_uid,
                        worker_owner="w-ac07",
                        lease_ttl_seconds=120,
                        clock=lambda: BASE_CLOCK_TIME + timedelta(seconds=1),
                    )
                    assert clm.data is not None
                    ver_proof = await _seed_chunk_evidences_and_proof(
                        db,
                        tenant_id="t-ac07",
                        kb_id="kb-ac07",
                        doc_uid=acc.data.doc_uid,
                        doc_version=int(acc.data.doc_version),
                        generation=1,
                        build_uid=clm.data.build_uid,
                        chunk_count=4,
                    )
                    ver = await verify_build_index(
                        db,
                        tenant_id="t-ac07",
                        kb_id="kb-ac07",
                        run_uid=acc.data.run_uid,
                        build_uid=clm.data.build_uid,
                        worker_owner="w-ac07",
                        expected_epoch=1,
                        proof=ver_proof,
                        clock=lambda: BASE_CLOCK_TIME + timedelta(seconds=2),
                    )
                    assert ver.applied is True
                    return acc.data.doc_uid, acc.data.run_uid, clm.data.build_uid

            # 顺序 1：CANCELLED / SUPERSEDED 先提交，迟到发布失败且不切指针
            for target_st, key in (
                (IngestRunStatus.CANCELLED, "ac07-order1-cancel"),
                (IngestRunStatus.SUPERSEDED, "ac07-order1-supersede"),
            ):
                doc_uid, run_uid, build_uid = await _prepare_verified(key)
                async with session_factory() as db_c:
                    c_res = await cancel_or_supersede_run(
                        db_c,
                        tenant_id="t-ac07",
                        kb_id="kb-ac07",
                        run_uid=run_uid,
                        target_status=target_st,
                        superseded_by_run_uid=generate_uuid7() if target_st == IngestRunStatus.SUPERSEDED else None,
                        clock=lambda: BASE_CLOCK_TIME + timedelta(seconds=5),
                    )
                    assert c_res.applied is True
                async with session_factory() as db_p:
                    p_res = await publish_verified_build(
                        db_p,
                        tenant_id="t-ac07",
                        kb_id="kb-ac07",
                        run_uid=run_uid,
                        build_uid=build_uid,
                        worker_owner="w-ac07",
                        expected_epoch=1,
                        clock=lambda: BASE_CLOCK_TIME + timedelta(seconds=6),
                    )
                    assert p_res.applied is False
                    assert p_res.conflict_kind == TransitionConflictKind.STATE_CONFLICT
                async with session_factory() as verify_db:
                    r_row = (await verify_db.execute(select(KbIngestRun).where(KbIngestRun.run_uid == run_uid))).scalar_one()
                    b_row = (await verify_db.execute(select(KbDocBuild).where(KbDocBuild.build_uid == build_uid))).scalar_one()
                    ptr = (await verify_db.execute(select(KbActivePointer).where(KbActivePointer.doc_uid == doc_uid))).scalar_one_or_none()
                    assert r_row.run_status == target_st.value
                    assert b_row.build_status == BuildStatus.DISCARDED.value
                    assert ptr is None

            # 顺序 2：发布先提交，迟到取消返回 409/40921，指针保持
            _doc_uid_2, run_uid_2, build_uid_2 = await _prepare_verified("ac07-order2-publish")
            async with session_factory() as db_p:
                p_res_2 = await publish_verified_build(
                    db_p,
                    tenant_id="t-ac07",
                    kb_id="kb-ac07",
                    run_uid=run_uid_2,
                    build_uid=build_uid_2,
                    worker_owner="w-ac07",
                    expected_epoch=1,
                    clock=lambda: BASE_CLOCK_TIME + timedelta(seconds=5),
                )
                assert p_res_2.applied is True
            async with session_factory() as db_c:
                with pytest.raises(TransitionConflictError) as exc_info:
                    await cancel_or_supersede_run(
                        db_c,
                        tenant_id="t-ac07",
                        kb_id="kb-ac07",
                        run_uid=run_uid_2,
                        clock=lambda: BASE_CLOCK_TIME + timedelta(seconds=6),
                    )
                assert exc_info.value.status_code == 409
                assert exc_info.value.custom_code == 40921

            # 顺序 3：真实双会话 asyncio.Barrier(2) 并发竞争（零死锁且终态严格唯一）
            doc_uid_3, run_uid_3, build_uid_3 = await _prepare_verified("ac07-concurrent-race")
            race_barrier = asyncio.Barrier(2)

            async def _concurrent_publish() -> str:
                async with session_factory() as db_p:
                    await race_barrier.wait()
                    res = await publish_verified_build(
                        db_p,
                        tenant_id="t-ac07",
                        kb_id="kb-ac07",
                        run_uid=run_uid_3,
                        build_uid=build_uid_3,
                        worker_owner="w-ac07",
                        expected_epoch=1,
                        clock=lambda: BASE_CLOCK_TIME + timedelta(seconds=8),
                    )
                    return "published" if res.applied else "rejected"

            async def _concurrent_cancel() -> str:
                async with session_factory() as db_c:
                    await race_barrier.wait()
                    try:
                        res = await cancel_or_supersede_run(
                            db_c,
                            tenant_id="t-ac07",
                            kb_id="kb-ac07",
                            run_uid=run_uid_3,
                            clock=lambda: BASE_CLOCK_TIME + timedelta(seconds=8),
                        )
                        return "cancelled" if res.applied else "rejected"
                    except TransitionConflictError as exc:
                        return f"conflict_{exc.custom_code}"

            pub_outcome, cancel_outcome = await asyncio.gather(_concurrent_publish(), _concurrent_cancel())
            assert (pub_outcome == "published" and cancel_outcome == "conflict_40921") or (pub_outcome == "rejected" and cancel_outcome == "cancelled")
            async with session_factory() as verify_db:
                final_run = (await verify_db.execute(select(KbIngestRun).where(KbIngestRun.run_uid == run_uid_3))).scalar_one()
                final_ptr = (await verify_db.execute(select(KbActivePointer).where(KbActivePointer.doc_uid == doc_uid_3))).scalar_one_or_none()
                if pub_outcome == "published":
                    assert final_run.run_status == IngestRunStatus.SUCCEEDED.value
                    assert final_ptr is not None
                    assert final_ptr.active_build_uid == build_uid_3
                else:
                    assert final_run.run_status == IngestRunStatus.CANCELLED.value
                    assert final_ptr is None
        finally:
            await engine.dispose()

    asyncio.run(_run())


def test_pr04_ac08_delete_and_abolish_vs_late_publish_and_cascade_amends(pg_head_db: str) -> None:
    """PR04-AC08：删除/废止立即撤销全代际读取资格、级联修订单、停用本体规则、保留历史成功任务且阻断迟到发布复活文档。"""

    async def _run() -> None:
        engine, session_factory = _make_session_factory(pg_head_db)
        try:
            async with session_factory() as db:
                await _seed_binding(db, tenant_id="t-ac08", kb_id="kb-ac08", active_generation=1)

            # 发布主文档 A（v1）与修订单文档 B（v1），并建立 B AMENDS A 关系与 A 的本体规则
            doc_a, v1_run_a, v1_build_a = await _publish_full_pipeline(
                session_factory,
                tenant_id="t-ac08",
                kb_id="kb-ac08",
                submission_key="sub-ac08-a-v1",
                title="主规范A.md",
                client_doc_id="doc-a",
            )
            doc_b, _, _ = await _publish_full_pipeline(
                session_factory,
                tenant_id="t-ac08",
                kb_id="kb-ac08",
                submission_key="sub-ac08-b-v1",
                title="修订单B.md",
                client_doc_id="doc-b",
            )
            now = BASE_CLOCK_TIME + timedelta(seconds=10)
            now_ts = int(now.timestamp())
            async with session_factory() as db:
                # 额外挂一条代际 2 生效指针，验证跨代际一并撤销
                db.add(
                    KbActivePointer(
                        tenant_id="t-ac08",
                        kb_id="kb-ac08",
                        doc_uid=doc_a,
                        generation=2,
                        active_build_uid=generate_uuid7(),
                        active_doc_version=1,
                        release_code="rel@2",
                        published_at=now,
                        revision=1,
                        create_time=now,
                        update_time=now,
                        create_timestamp=now_ts,
                        update_timestamp=now_ts,
                        is_deleted=0,
                        status=1,
                    ),
                )
                db.add(
                    KbDocReference(
                        tenant_id="t-ac08",
                        kb_id="kb-ac08",
                        src_doc_uid=doc_b,
                        dst_doc_uid=doc_a,
                        rel_type=DocRelationType.AMENDS.value,
                        ref_status=DocReferenceStatus.ACTIVE.value,
                        create_time=now,
                        update_time=now,
                        create_timestamp=now_ts,
                        update_timestamp=now_ts,
                        is_deleted=0,
                        status=1,
                    ),
                )
                await create_ontology_rule(
                    db,
                    rule_uid=generate_uuid7(),
                    tenant_id="t-ac08",
                    kb_id="kb-ac08",
                    doc_uid=doc_a,
                    doc_version=1,
                    build_uid=v1_build_a,
                    node_id="n-1",
                    subject_ref="device:a",
                    predicate="requires",
                    target_concept_uid="c-1",
                    all_of_json=[],
                    except_if_json=[],
                    evidence_refs_json=["ev-1"],
                    review_status=OntologyReviewStatus.ENFORCED.value,
                    valid_from=now,
                    valid_to=None,
                    system_from=now,
                    auto_commit=False,
                )
                await db.commit()

            # 为主文档 A 启动 v2 并在发布前停留在 VERIFIED
            async with session_factory() as db:
                acc_v2 = await accept_submission(
                    db,
                    tenant_id="t-ac08",
                    kb_id="kb-ac08",
                    submission_key="sub-ac08-a-v2",
                    request_digest="dig-ac08-a-v2",
                    title="主规范A-v2.md",
                    mime_type="text/markdown",
                    raw_sha256="b" * 64,
                    raw_object_key="raw/a_v2.md",
                    release_code="rel@1",
                    doc_uid=doc_a,
                    clock=lambda: BASE_CLOCK_TIME + timedelta(seconds=20),
                )
                assert acc_v2.data is not None
                v2_run_a = acc_v2.data.run_uid
                clm_v2 = await claim_run(
                    db,
                    tenant_id="t-ac08",
                    kb_id="kb-ac08",
                    run_uid=v2_run_a,
                    worker_owner="w-v2",
                    lease_ttl_seconds=120,
                    clock=lambda: BASE_CLOCK_TIME + timedelta(seconds=21),
                )
                assert clm_v2.data is not None
                v2_build_a = clm_v2.data.build_uid
                ver_v2_proof = await _seed_chunk_evidences_and_proof(
                    db,
                    tenant_id="t-ac08",
                    kb_id="kb-ac08",
                    doc_uid=doc_a,
                    doc_version=int(acc_v2.data.doc_version),
                    generation=1,
                    build_uid=v2_build_a,
                    chunk_count=6,
                )
                ver_v2 = await verify_build_index(
                    db,
                    tenant_id="t-ac08",
                    kb_id="kb-ac08",
                    run_uid=v2_run_a,
                    build_uid=v2_build_a,
                    worker_owner="w-v2",
                    expected_epoch=1,
                    proof=ver_v2_proof,
                    clock=lambda: BASE_CLOCK_TIME + timedelta(seconds=22),
                )
                assert ver_v2.applied is True

            # 管理员废止文档 A（由新文档 C 替代）
            superseding_doc_uid = generate_uuid7()
            async with session_factory() as db:
                ab_res = await delete_or_abolish_document(
                    db,
                    tenant_id="t-ac08",
                    kb_id="kb-ac08",
                    doc_uid=doc_a,
                    target_status=DocumentLifecycleStatus.ABOLISHED,
                    actor="admin-01",
                    is_admin=True,
                    reason="新标准正式替代",
                    superseded_by_doc_uid=superseding_doc_uid,
                    trace_id="trace-abolish",
                    clock=lambda: BASE_CLOCK_TIME + timedelta(seconds=30),
                )
                assert ab_res.applied is True
                assert ab_res.data is not None
                assert doc_b in ab_res.data.cascaded_doc_uids
                assert ab_res.data.deactivated_rule_count == 1

            # 迟到发布 v2 必须被拒绝且无法复活文档 A
            async with session_factory() as db:
                late_pub = await publish_verified_build(
                    db,
                    tenant_id="t-ac08",
                    kb_id="kb-ac08",
                    run_uid=v2_run_a,
                    build_uid=v2_build_a,
                    worker_owner="w-v2",
                    expected_epoch=1,
                    clock=lambda: BASE_CLOCK_TIME + timedelta(seconds=35),
                )
                assert late_pub.applied is False
                assert late_pub.error_code == "DOC_DELETED_OR_SUPERSEDED"

            # 第三会话核实：A 全代际指针清空、B 级联 SUPERSEDED_CASCADE、规则闭合、v1 历史成功任务保留
            async with session_factory() as verify_db:
                ptr_cnt = await verify_db.scalar(select(func.count(KbActivePointer.id)).where(KbActivePointer.doc_uid == doc_a))
                assert ptr_cnt == 0
                view_g1 = await get_run_and_document_view(verify_db, tenant_id="t-ac08", kb_id="kb-ac08", doc_uid=doc_a, generation=1)
                view_g2 = await get_run_and_document_view(verify_db, tenant_id="t-ac08", kb_id="kb-ac08", doc_uid=doc_a, generation=2)
                assert view_g1 is not None
                assert view_g2 is not None
                assert view_g1["visible"] is False
                assert view_g2["visible"] is False
                assert view_g1["lifecycle_status"] == DocumentLifecycleStatus.ABOLISHED.value

                doc_b_row = (await verify_db.execute(select(KbDocument).where(KbDocument.doc_uid == doc_b))).scalar_one()
                assert doc_b_row.lifecycle_status == DocumentLifecycleStatus.SUPERSEDED_CASCADE.value

                rule_row = (await verify_db.execute(select(KbOntologyRule).where(KbOntologyRule.doc_uid == doc_a))).scalar_one()
                assert rule_row.review_status == OntologyReviewStatus.SUPERSEDED.value
                assert rule_row.system_to is not None

                hist_run = (await verify_db.execute(select(KbIngestRun).where(KbIngestRun.run_uid == v1_run_a))).scalar_one()
                assert hist_run.run_status == IngestRunStatus.SUCCEEDED.value

                # PR04-DOM-001：迟到发布被拒后，未发布 VERIFIED 构建必须已标记为 DISCARDED（不滞留 VERIFIED）
                late_build_row = (await verify_db.execute(select(KbDocBuild).where(KbDocBuild.build_uid == v2_build_a))).scalar_one()
                assert late_build_row.build_status == BuildStatus.DISCARDED.value

            # PR04-SPEC-01：真实双会话 Barrier(2) 并发 DELETED vs publish_verified_build 竞争（零死锁、不复活指针）
            doc_del, _, _ = await _publish_full_pipeline(
                session_factory,
                tenant_id="t-ac08",
                kb_id="kb-ac08",
                submission_key="sub-ac08-del-v1",
                title="并发删除竞争文档.md",
                client_doc_id="doc-del-race",
            )
            async with session_factory() as db:
                acc_del_v2 = await accept_submission(
                    db,
                    tenant_id="t-ac08",
                    kb_id="kb-ac08",
                    submission_key="sub-ac08-del-v2",
                    request_digest="dig-ac08-del-v2",
                    title="并发删除竞争文档-v2.md",
                    mime_type="text/markdown",
                    raw_sha256="c" * 64,
                    raw_object_key="raw/del_v2.md",
                    release_code="rel@1",
                    doc_uid=doc_del,
                    clock=lambda: BASE_CLOCK_TIME + timedelta(seconds=40),
                )
                assert acc_del_v2.data is not None
                del_v2_run = acc_del_v2.data.run_uid
                clm_del_v2 = await claim_run(
                    db,
                    tenant_id="t-ac08",
                    kb_id="kb-ac08",
                    run_uid=del_v2_run,
                    worker_owner="w-del-v2",
                    lease_ttl_seconds=120,
                    clock=lambda: BASE_CLOCK_TIME + timedelta(seconds=41),
                )
                assert clm_del_v2.data is not None
                del_v2_build = clm_del_v2.data.build_uid
                ver_del_v2_proof = await _seed_chunk_evidences_and_proof(
                    db,
                    tenant_id="t-ac08",
                    kb_id="kb-ac08",
                    doc_uid=doc_del,
                    doc_version=int(acc_del_v2.data.doc_version),
                    generation=1,
                    build_uid=del_v2_build,
                    chunk_count=4,
                )
                ver_del_v2 = await verify_build_index(
                    db,
                    tenant_id="t-ac08",
                    kb_id="kb-ac08",
                    run_uid=del_v2_run,
                    build_uid=del_v2_build,
                    worker_owner="w-del-v2",
                    expected_epoch=1,
                    proof=ver_del_v2_proof,
                    clock=lambda: BASE_CLOCK_TIME + timedelta(seconds=42),
                )
                assert ver_del_v2.applied is True

            del_barrier = asyncio.Barrier(2)

            async def _race_delete() -> Any:
                async with session_factory() as db_d:
                    await del_barrier.wait()
                    return await delete_or_abolish_document(
                        db_d,
                        tenant_id="t-ac08",
                        kb_id="kb-ac08",
                        doc_uid=doc_del,
                        target_status=DocumentLifecycleStatus.DELETED,
                        actor="admin-del",
                        is_admin=True,
                        reason="并发删除测试",
                        trace_id="trace-del-race",
                        clock=lambda: BASE_CLOCK_TIME + timedelta(seconds=45),
                    )

            async def _race_publish() -> Any:
                async with session_factory() as db_p:
                    await del_barrier.wait()
                    return await publish_verified_build(
                        db_p,
                        tenant_id="t-ac08",
                        kb_id="kb-ac08",
                        run_uid=del_v2_run,
                        build_uid=del_v2_build,
                        worker_owner="w-del-v2",
                        expected_epoch=1,
                        clock=lambda: BASE_CLOCK_TIME + timedelta(seconds=45),
                    )

            del_res, pub_res = await asyncio.gather(_race_delete(), _race_publish())
            assert del_res.applied is True

            async with session_factory() as verify_db:
                del_view = await get_run_and_document_view(verify_db, tenant_id="t-ac08", kb_id="kb-ac08", doc_uid=doc_del, generation=1)
                assert del_view is not None
                assert del_view["lifecycle_status"] == DocumentLifecycleStatus.DELETED.value
                assert del_view["visible"] is False
                assert del_view["active_build_uid"] is None
                assert await verify_db.scalar(select(func.count(KbActivePointer.id)).where(KbActivePointer.doc_uid == doc_del)) == 0
                del_build_row = (await verify_db.execute(select(KbDocBuild).where(KbDocBuild.build_uid == del_v2_build))).scalar_one()
                if not pub_res.applied:
                    assert del_build_row.build_status == BuildStatus.DISCARDED.value
                else:
                    assert del_build_row.build_status == BuildStatus.RETIRED.value
        finally:
            await engine.dispose()

    asyncio.run(_run())


def test_pr04_ac09_replay_dead_outbox_target_audit_guards_and_delivered_immutable(pg_head_db: str) -> None:
    """PR04-AC09：重放 DEAD 目标缺失权限/理由/幂等键均被拒绝，合法命令仅重开一次且 DELIVERED 不可重开。"""

    async def _run() -> None:
        engine, session_factory = _make_session_factory(pg_head_db)
        try:
            async with session_factory() as db:
                ev_dead, _ = await enqueue_outbox_event_in_tx(
                    db,
                    tenant_id="t-ac09",
                    kb_id="kb-ac09",
                    doc_uid=generate_uuid7(),
                    doc_version=1,
                    event_type=OutboxEventType.UPSERT_INDEX,
                    dedup_key="outbox-ac09-dead",
                    payload_json={"k": "v"},
                    clock=lambda: BASE_CLOCK_TIME,
                    auto_commit=True,
                )
                await advance_outbox_target_delivery(db, event_id=int(ev_dead.id), target_status=OutboxTargetStatus.IN_FLIGHT)
                await advance_outbox_target_delivery(
                    db,
                    event_id=int(ev_dead.id),
                    target_status=OutboxTargetStatus.DEAD,
                    last_error="max retries reached",
                )

                ev_delivered, _ = await enqueue_outbox_event_in_tx(
                    db,
                    tenant_id="t-ac09",
                    kb_id="kb-ac09",
                    doc_uid=generate_uuid7(),
                    doc_version=1,
                    event_type=OutboxEventType.WEBHOOK_NOTIFY,
                    dedup_key="outbox-ac09-delivered",
                    payload_json={"k": "v2"},
                    clock=lambda: BASE_CLOCK_TIME,
                    auto_commit=True,
                )
                await advance_outbox_target_delivery(db, event_id=int(ev_delivered.id), target_status=OutboxTargetStatus.IN_FLIGHT)
                await advance_outbox_target_delivery(db, event_id=int(ev_delivered.id), target_status=OutboxTargetStatus.DELIVERED)

                # 1. 缺少管理员权限 -> 403
                with pytest.raises(TransitionConflictError) as e_perm:
                    await replay_dead_outbox_target(
                        db,
                        tenant_id="t-ac09",
                        event_id=int(ev_dead.id),
                        actor="viewer",
                        is_admin=False,
                        reason="重试",
                        idempotency_key="idem-1",
                    )
                assert e_perm.value.status_code == 403

                # 2. 缺少理由 -> 400
                with pytest.raises(TransitionConflictError) as e_reason:
                    await replay_dead_outbox_target(
                        db,
                        tenant_id="t-ac09",
                        event_id=int(ev_dead.id),
                        actor="admin",
                        is_admin=True,
                        reason="   ",
                        idempotency_key="idem-1",
                    )
                assert e_reason.value.status_code == 400

                # 3. 缺少幂等键 -> 400
                with pytest.raises(TransitionConflictError) as e_key:
                    await replay_dead_outbox_target(
                        db,
                        tenant_id="t-ac09",
                        event_id=int(ev_dead.id),
                        actor="admin",
                        is_admin=True,
                        reason="集群恢复重放",
                        idempotency_key="",
                    )
                assert e_key.value.status_code == 400

                # 4. 合法受审计命令重开 DEAD -> PENDING，并同幂等键二次调用幂等不重复写审计
                r1 = await replay_dead_outbox_target(
                    db,
                    tenant_id="t-ac09",
                    event_id=int(ev_dead.id),
                    actor="admin-ops",
                    is_admin=True,
                    reason="Qdrant 恢复后人工重放",
                    idempotency_key="idem-ac09-001",
                    trace_id="trace-ac09",
                    clock=lambda: BASE_CLOCK_TIME + timedelta(seconds=30),
                )
                assert r1.applied is True
                assert r1.data is not None
                assert r1.data.target_status == OutboxTargetStatus.PENDING.value
                assert r1.data.retry_count == 0

                r2 = await replay_dead_outbox_target(
                    db,
                    tenant_id="t-ac09",
                    event_id=int(ev_dead.id),
                    actor="admin-ops",
                    is_admin=True,
                    reason="Qdrant 恢复后人工重放",
                    idempotency_key="idem-ac09-001",
                    trace_id="trace-ac09",
                    clock=lambda: BASE_CLOCK_TIME + timedelta(seconds=31),
                )
                assert r2.applied is False
                assert r2.conflict_kind == TransitionConflictKind.REPLAY_IDEMPOTENT

                # 5. DELIVERED 终态严禁重开 -> 409
                with pytest.raises(TransitionConflictError) as e_deliv:
                    await replay_dead_outbox_target(
                        db,
                        tenant_id="t-ac09",
                        event_id=int(ev_delivered.id),
                        actor="admin-ops",
                        is_admin=True,
                        reason="尝试重开已投递事件",
                        idempotency_key="idem-ac09-deliv",
                    )
                assert e_deliv.value.status_code == 409

            async with session_factory() as verify_db:
                audit_cnt = await verify_db.scalar(
                    select(func.count(KbAuditLog.id)).where(
                        KbAuditLog.tenant_id == "t-ac09",
                        KbAuditLog.command == "replay_dead_outbox_target",
                        KbAuditLog.idempotency_key == "idem-ac09-001",
                    ),
                )
                assert audit_cnt == 1
        finally:
            await engine.dispose()

    asyncio.run(_run())


def test_pr04_ac10_read_views_nullable_build_uid_degraded_outcome_and_schemas(pg_head_db: str) -> None:
    """PR04-AC10：验证认领前空 build_uid、降级成功（SUCCEEDED+DEGRADED）、旧版生效新版失败视图与 Pydantic 契约。"""

    async def _run() -> None:
        engine, session_factory = _make_session_factory(pg_head_db)
        try:
            async with session_factory() as db:
                await _seed_binding(db, tenant_id="t-ac10", kb_id="kb-ac10", active_generation=1)

                # 1. 认领前视图：build_uid=None, lifecycle_status=DRAFT, visible=False
                acc_pre = await accept_submission(
                    db,
                    tenant_id="t-ac10",
                    kb_id="kb-ac10",
                    submission_key="sub-ac10-pre",
                    request_digest="dig-ac10-pre",
                    title="待认领文档.md",
                    mime_type="text/markdown",
                    raw_sha256="a" * 64,
                    raw_object_key="raw/pre.md",
                    release_code="rel@1",
                    clock=lambda: BASE_CLOCK_TIME,
                )
                assert acc_pre.data is not None
                pre_view = await get_run_and_document_view(
                    db,
                    tenant_id="t-ac10",
                    kb_id="kb-ac10",
                    doc_uid=acc_pre.data.doc_uid,
                    trace_id="trace-pre",
                )
                assert pre_view is not None
                assert pre_view["lifecycle_status"] == DocumentLifecycleStatus.DRAFT.value
                assert pre_view["visible"] is False
                assert pre_view["active_build_uid"] is None
                assert pre_view["latest_run"]["build_uid"] is None
                assert pre_view["latest_run"]["run_status"] == IngestRunStatus.QUEUED.value
                # 校验 Pydantic 响应契约接受空 build_uid
                submit_model = DocumentSubmitOut(
                    doc_uid=acc_pre.data.doc_uid,
                    run_uid=acc_pre.data.run_uid,
                    build_uid=None,
                    release_code="rel@1",
                    doc_version=1,
                    active_version=0,
                    lifecycle_status=DocumentLifecycleStatus.DRAFT.value,
                    ingest_status=DocumentIngestStatus.QUEUED.value,
                    chunk_count=0,
                )
                assert submit_model.build_uid is None
                run_model_pre = IngestRunOut(**pre_view["latest_run"])
                assert run_model_pre.build_uid is None

            # 2. 降级成功视图：run_status=SUCCEEDED, outcome=DEGRADED, ingest_status=COMPLETED_WITH_DEGRADATION
            deg_doc, _, _ = await _publish_full_pipeline(
                session_factory,
                tenant_id="t-ac10",
                kb_id="kb-ac10",
                submission_key="sub-ac10-deg",
                title="降级成功文档.md",
                outcome=IngestOutcome.DEGRADED,
            )
            async with session_factory() as db:
                deg_view = await get_run_and_document_view(
                    db,
                    tenant_id="t-ac10",
                    kb_id="kb-ac10",
                    doc_uid=deg_doc,
                    trace_id="trace-deg",
                )
                assert deg_view is not None
                assert deg_view["visible"] is True
                assert deg_view["ingest_status"] == DocumentIngestStatus.COMPLETED_WITH_DEGRADATION.value
                assert deg_view["latest_run"]["run_status"] == IngestRunStatus.SUCCEEDED.value
                assert deg_view["latest_run"]["outcome"] == IngestOutcome.DEGRADED.value
                run_model_deg = IngestRunOut(**deg_view["latest_run"])
                assert run_model_deg.outcome == IngestOutcome.DEGRADED.value

            # 3. v1 生效 + v2 失败视图：区分生效版本、可见性与最新任务错误（含 stage/retryable/trace_id）
            v1_doc, _, v1_build = await _publish_full_pipeline(
                session_factory,
                tenant_id="t-ac10",
                kb_id="kb-ac10",
                submission_key="sub-ac10-v1",
                title="双版本文档.md",
                client_doc_id="doc-ac10-dual",
            )
            async with session_factory() as db:
                acc_v2 = await accept_submission(
                    db,
                    tenant_id="t-ac10",
                    kb_id="kb-ac10",
                    submission_key="sub-ac10-v2",
                    request_digest="dig-ac10-v2",
                    title="双版本文档-v2.md",
                    mime_type="text/markdown",
                    raw_sha256="b" * 64,
                    raw_object_key="raw/dual_v2.md",
                    release_code="rel@1",
                    doc_uid=v1_doc,
                    clock=lambda: BASE_CLOCK_TIME + timedelta(minutes=1),
                )
                assert acc_v2.data is not None
                clm_v2 = await claim_run(
                    db,
                    tenant_id="t-ac10",
                    kb_id="kb-ac10",
                    run_uid=acc_v2.data.run_uid,
                    worker_owner="w-dual",
                    lease_ttl_seconds=60,
                    clock=lambda: BASE_CLOCK_TIME + timedelta(minutes=1, seconds=1),
                )
                assert clm_v2.data is not None
                await fail_run_permanently(
                    db,
                    tenant_id="t-ac10",
                    kb_id="kb-ac10",
                    run_uid=acc_v2.data.run_uid,
                    worker_owner="w-dual",
                    expected_epoch=1,
                    expected_build_uid=clm_v2.data.build_uid,
                    stage="parsing",
                    error_code="ERR_PARSE_CORRUPT",
                    error_detail="corrupted pdf stream",
                    trace_id="trace-v2-fail",
                    clock=lambda: BASE_CLOCK_TIME + timedelta(minutes=1, seconds=2),
                )
                dual_view = await get_run_and_document_view(
                    db,
                    tenant_id="t-ac10",
                    kb_id="kb-ac10",
                    doc_uid=v1_doc,
                    trace_id="trace-v2-fail",
                )
                assert dual_view is not None
                assert dual_view["lifecycle_status"] == DocumentLifecycleStatus.ACTIVE.value
                assert dual_view["active_version"] == 1
                assert dual_view["active_build_uid"] == v1_build
                assert dual_view["visible"] is True
                assert dual_view["latest_run"]["doc_version"] == 2
                assert dual_view["latest_run"]["run_status"] == IngestRunStatus.FAILED.value
                assert dual_view["latest_run"]["stage"] == "parsing"
                assert dual_view["latest_run"]["error_code"] == "ERR_PARSE_CORRUPT"
                assert dual_view["latest_run"]["retryable"] is True
                assert dual_view["latest_run"]["trace_id"] == "trace-v2-fail"
                run_model_fail = IngestRunOut(**dual_view["latest_run"])
                assert run_model_fail.stage == "parsing"
                assert run_model_fail.retryable is True
                assert run_model_fail.trace_id == "trace-v2-fail"
        finally:
            await engine.dispose()

    asyncio.run(_run())


def test_pr04_ac11_migration_0005_to_0006_legacy_state_replay_and_readonly_view_isolation() -> None:
    """PR04-AC11：验证 0005 -> 0006 存量旧状态（INGESTING/PENDING/DEGRADED）准确迁移与 alembic check。"""
    _recreate_pg_db(PG_TEST_DB)
    try:
        _run_alembic(PG_TEST_DB, "upgrade", "0005")

        async def _seed_legacy_rows_and_verify() -> None:
            engine, session_factory = _make_session_factory(PG_TEST_DB)
            try:
                now = BASE_CLOCK_TIME
                now_ts = int(time.time())
                doc_draft_uid = generate_uuid7()
                doc_active_uid = generate_uuid7()
                run_pending_uid = generate_uuid7()
                run_degraded_uid = generate_uuid7()

                async with session_factory() as db:
                    await db.execute(
                        text(
                            "INSERT INTO kb_documents "
                            "(doc_uid, tenant_id, kb_id, title, mime_type, doc_sha256, latest_version, active_version, "
                            "lifecycle_status, ingest_status, processing_epoch, crash_count, raw_object_key, revision, "
                            "create_time, update_time, create_timestamp, update_timestamp, is_deleted, status) "
                            "VALUES (:doc_uid, 't-mig', 'kb-mig', :title, 'text/markdown', :sha, 1, :active_ver, "
                            "'INGESTING', 'QUEUED', 0, 0, 'raw/mig.md', 1, :now, :now, :ts, :ts, 0, 1)",
                        ),
                        [
                            {
                                "doc_uid": doc_draft_uid,
                                "title": "旧入库草稿.md",
                                "sha": "a" * 64,
                                "active_ver": 0,
                                "now": now,
                                "ts": now_ts,
                            },
                            {
                                "doc_uid": doc_active_uid,
                                "title": "旧入库已生效.md",
                                "sha": "b" * 64,
                                "active_ver": 1,
                                "now": now,
                                "ts": now_ts,
                            },
                        ],
                    )
                    await db.execute(
                        text(
                            "INSERT INTO kb_ingest_runs "
                            "(run_uid, tenant_id, kb_id, doc_uid, doc_version, generation, release_code, build_uid, "
                            "plan_digest, run_epoch, run_status, current_stage, crash_count, revision, "
                            "create_time, update_time, create_timestamp, update_timestamp, is_deleted, status) "
                            "VALUES (:run_uid, 't-mig', 'kb-mig', :doc_uid, 1, 1, 'rel@1', NULL, "
                            "'', 0, :run_status, 'queued', 0, 1, :now, :now, :ts, :ts, 0, 1)",
                        ),
                        [
                            {
                                "run_uid": run_pending_uid,
                                "doc_uid": doc_draft_uid,
                                "run_status": "PENDING",
                                "now": now,
                                "ts": now_ts,
                            },
                            {
                                "run_uid": run_degraded_uid,
                                "doc_uid": doc_active_uid,
                                "run_status": "DEGRADED",
                                "now": now,
                                "ts": now_ts,
                            },
                        ],
                    )
                    await db.commit()
            finally:
                await engine.dispose()

            _run_alembic(PG_TEST_DB, "upgrade", "head")
            check_res = _run_alembic(PG_TEST_DB, "check")
            assert "No new upgrade operations detected" in check_res.stdout

            engine2, session_factory2 = _make_session_factory(PG_TEST_DB)
            try:
                async with session_factory2() as db:
                    d_draft = (await db.execute(select(KbDocument).where(KbDocument.doc_uid == doc_draft_uid))).scalar_one()
                    d_active = (await db.execute(select(KbDocument).where(KbDocument.doc_uid == doc_active_uid))).scalar_one()
                    r_pending = (await db.execute(select(KbIngestRun).where(KbIngestRun.run_uid == run_pending_uid))).scalar_one()
                    r_degraded = (await db.execute(select(KbIngestRun).where(KbIngestRun.run_uid == run_degraded_uid))).scalar_one()

                    assert d_draft.lifecycle_status == DocumentLifecycleStatus.DRAFT.value
                    assert d_active.lifecycle_status == DocumentLifecycleStatus.ACTIVE.value
                    assert r_pending.run_status == IngestRunStatus.QUEUED.value
                    assert r_degraded.run_status == IngestRunStatus.SUCCEEDED.value
                    assert r_degraded.outcome == IngestOutcome.DEGRADED.value

                    # 读模型视图派生不反写数据库持久化字段
                    before_rev = int(d_active.revision)
                    view = await get_run_and_document_view(db, tenant_id="t-mig", kb_id="kb-mig", doc_uid=doc_active_uid)
                    assert view is not None
                    assert view["ingest_status"] == DocumentIngestStatus.COMPLETED_WITH_DEGRADATION.value
                    after_rev = await db.scalar(select(KbDocument.revision).where(KbDocument.doc_uid == doc_active_uid))
                    assert after_rev == before_rev
            finally:
                await engine2.dispose()

        asyncio.run(_seed_legacy_rows_and_verify())
    finally:
        _drop_pg_db(PG_TEST_DB)
