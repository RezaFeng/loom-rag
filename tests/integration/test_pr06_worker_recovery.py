# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 21:35:00
# @Author  : yangyuexiong
# @File    : test_pr06_worker_recovery.py
"""PR06 真实 PostgreSQL + Redis 7 + RustFS 独立执行、派发对账与故障恢复集成验收测试（PR06-AC01..AC08）。"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import subprocess
import sys
from collections.abc import Generator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import asyncpg
import pytest
import redis.asyncio as aioredis
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.core.config import BaseConfig
from app.core.enums import (
    BuildStatus,
    IngestRunStatus,
    OutboxEventType,
    OutboxTargetStatus,
    QoSPriority,
    TransitionConflictKind,
)
from app.core.transitions import default_clock, normalize_clock_time
from app.documents.docpack import DocPackRangeReader
from app.documents.window_runner import WindowBudgetConfig
from app.integrations.qos import QoSGovernor
from app.integrations.storage import RustFSClient, build_raw_key
from app.models.access import KbAuditLog
from app.models.document import KbActivePointer, KbDocBuild, KbDocument, KbIngestRun
from app.models.outbox import KbOutboxEvent
from app.services.evidence.reader import (
    get_document_detail,
    get_document_raw_file,
    list_document_chunks,
)
from app.services.evidence.search import execute_retrieval
from app.services.ingestion.dispatcher import (
    INGEST_DISPATCH_SCHEMA_VERSION,
    QUEUE_P1_FASTTRACK,
    IngestDispatchMessage,
    dispatch_pending_ingest_outbox,
    reconcile_ingest_runs,
)
from app.services.ingestion.transitions import (
    accept_submission,
    cancel_or_supersede_run,
    claim_run,
    create_manual_retry_run,
    enqueue_due_retry,
    reclaim_expired_attempt,
    renew_lease_and_progress,
)
from app.services.ingestion.worker_runner import (
    BuildCheckpointStore,
    CheckpointBinding,
    TransientIngestError,
    build_isolated_checkpoint_key,
    run_ingest_worker_job,
)
from app.services.publication.mutations import (
    claim_pending_ingest_outbox_unified,
    stage_build_artifacts_in_tx,
)
from app.services.releases.service import ensure_default_binding
from app.utils.uuid_tools import generate_uuid7
from tests.fakes import DeterministicEmbeddingGateway, InMemoryHybridVectorStore

pytestmark = pytest.mark.skipif(
    os.getenv("KB_RUN_REAL_INTEGRATION") != "1",
    reason="仅在显式开启 KB_RUN_REAL_INTEGRATION=1 的真实 PG + Redis7 + RustFS 集成环境运行",
)

REPO_ROOT = Path(__file__).resolve().parents[2]
PG_HOST = os.getenv("PR06_PG_HOST") or os.getenv("POSTGRESQL_HOSTNAME") or "127.0.0.1"
PG_PORT = int(os.getenv("PR06_PG_PORT") or os.getenv("POSTGRESQL_PORT") or "25432")
PG_USER = os.getenv("PR06_PG_USER") or os.getenv("POSTGRESQL_USERNAME") or "ragpro"
PG_PASSWORD = os.getenv("PR06_PG_PASSWORD") or os.getenv("POSTGRESQL_PASSWORD") or "ragpro_dev_password"
PG_TEST_DB = os.getenv("PR06_PG_DB", "loom_rag_pr06_test")

REDIS_HOST = os.getenv("REDIS_HOST") or "127.0.0.1"
REDIS_PORT = int(os.getenv("REDIS_PORT") or "26379")

RUSTFS_ENDPOINT = os.getenv("RUSTFS_ENDPOINT_URL") or "http://127.0.0.1:29000"
RUSTFS_ACCESS_KEY = os.getenv("RUSTFS_ACCESS_KEY") or "ragpro_access_key"
RUSTFS_SECRET_KEY = os.getenv("RUSTFS_SECRET_KEY") or "ragpro_secret_key_change_me"
RUSTFS_REGION = os.getenv("RUSTFS_REGION") or "cn-north-1"


def _pg_env(db_name: str) -> dict[str, str]:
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


def _run_alembic(args: list[str], *, db_name: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603
        [sys.executable, "-m", "alembic", *args],
        cwd=str(REPO_ROOT),
        env=_pg_env(db_name),
        capture_output=True,
        text=True,
        check=False,
    )


async def _recreate_database(db_name: str) -> None:
    conn = await asyncpg.connect(
        host=PG_HOST,
        port=PG_PORT,
        user=PG_USER,
        password=PG_PASSWORD,
        database="postgres",
    )
    try:
        await conn.execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()",
            db_name,
        )
        await conn.execute(f'DROP DATABASE IF EXISTS "{db_name}"')
        await conn.execute(f'CREATE DATABASE "{db_name}"')
    finally:
        await conn.close()


async def _ensure_rustfs_buckets(client: RustFSClient) -> None:
    def _create_if_missing() -> None:
        s3 = client._get_client()
        for bucket in (client.bucket_raw, client.bucket_docpack, client.bucket_parquet):
            try:
                s3.head_bucket(Bucket=bucket)
            except Exception:  # noqa: BLE001
                s3.create_bucket(Bucket=bucket)

    await client._run_sync(_create_if_missing)
    assert await client.ping()


async def _check_redis_ping() -> None:
    client = aioredis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=0)
    try:
        assert await client.ping() is True
    finally:
        await client.aclose()


def _make_pg_session_factory(db_name: str) -> tuple[Any, async_sessionmaker[Any]]:
    dsn = f"postgresql+asyncpg://{PG_USER}:{PG_PASSWORD}@{PG_HOST}:{PG_PORT}/{db_name}"
    engine = create_async_engine(dsn, poolclass=NullPool, echo=False)
    factory = async_sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
    return engine, factory


@pytest.fixture(scope="module")
def pr06_infra() -> Generator[tuple[BaseConfig, RustFSClient], None, None]:
    """初始化隔离的真实 PG 测试库（Alembic 升级至 head）、Redis 7 探活与真实 RustFS 客户端。"""
    asyncio.run(_recreate_database(PG_TEST_DB))
    upgrade = _run_alembic(["upgrade", "head"], db_name=PG_TEST_DB)
    assert upgrade.returncode == 0, f"Alembic upgrade head 失败:\n{upgrade.stdout}\n{upgrade.stderr}"

    asyncio.run(_check_redis_ping())

    cfg = BaseConfig(
        ENV="test",
        DB_BACKEND="postgresql",
        POSTGRESQL_HOSTNAME=PG_HOST,
        POSTGRESQL_PORT=PG_PORT,
        POSTGRESQL_USERNAME=PG_USER,
        POSTGRESQL_PASSWORD=PG_PASSWORD,
        POSTGRESQL_DATABASE=PG_TEST_DB,
        REDIS_ENABLED=True,
        REDIS_HOST=REDIS_HOST,
        REDIS_PORT=REDIS_PORT,
        RUSTFS_ENABLED=True,
        RUSTFS_ENDPOINT_URL=RUSTFS_ENDPOINT,
        RUSTFS_ACCESS_KEY=RUSTFS_ACCESS_KEY,
        RUSTFS_SECRET_KEY=RUSTFS_SECRET_KEY,
        RUSTFS_REGION=RUSTFS_REGION,
    )
    storage = RustFSClient.from_settings(cfg)
    asyncio.run(_ensure_rustfs_buckets(storage))
    yield cfg, storage
    asyncio.run(storage.close())


async def _seed_raw_and_accept(
    session_factory: async_sessionmaker[Any],
    storage: RustFSClient,
    *,
    tenant_id: str,
    kb_id: str,
    client_doc_id: str,
    title: str,
    mime_type: str,
    raw_bytes: bytes,
    clock: Any = default_clock,
    batch_uid: str | None = None,
) -> tuple[str, str, str]:
    """将原件写入真实 RustFS 并通过 PR04 accept_submission 受理入库任务。"""
    sha256 = hashlib.sha256(raw_bytes).hexdigest()
    raw_key = build_raw_key(sha256)
    await storage.put_object(storage.bucket_raw, raw_key, raw_bytes, content_type=mime_type)

    async with session_factory() as db:
        binding, release = await ensure_default_binding(db, tenant_id, kb_id)
        sub_key = f"sub-{generate_uuid7()}"
        res = await accept_submission(
            db,
            tenant_id=tenant_id,
            kb_id=kb_id,
            client_doc_id=client_doc_id,
            title=title,
            mime_type=mime_type,
            raw_sha256=sha256,
            raw_object_key=raw_key,
            byte_size=len(raw_bytes),
            batch_uid=batch_uid,
            submission_key=sub_key,
            request_digest=hashlib.sha256(f"{client_doc_id}:{sha256}".encode()).hexdigest(),
            release_code=release.release_code,
            generation=int(binding.active_generation),
            actor="pr06-test",
            clock=clock,
            auto_commit=True,
        )
        assert res.applied is True
        assert res.data is not None
        return res.data.doc_uid, res.data.run_uid, sha256


def test_pr06_ac01_dispatcher_crash_broker_outage_and_lost_message_reconcile(
    pr06_infra: tuple[BaseConfig, RustFSClient],
) -> None:
    """PR06-AC01: 验证提交后派发进程退出、Broker 中断恢复与已确认消息丢失后的 PG 对账补投。"""
    _, storage = pr06_infra
    engine, session_factory = _make_pg_session_factory(PG_TEST_DB)

    async def _run() -> None:
        t0 = normalize_clock_time(default_clock())
        raw_bytes = b"# PR06 AC01\n\nDispatcher crash and broker outage recovery test.\n"
        doc_uid, run_uid, _ = await _seed_raw_and_accept(
            session_factory,
            storage,
            tenant_id="tenant-pr06-ac01",
            kb_id="kb-ac01",
            client_doc_id="doc-ac01-1",
            title="ac01.md",
            mime_type="text/markdown",
            raw_bytes=raw_bytes,
            clock=lambda: t0,
        )

        # 1. 模拟 Broker 中断：dispatch_pending_ingest_outbox 在事务外失败，事件转入 RETRY_WAIT
        async def _broken_broker(_msg: IngestDispatchMessage) -> str:
            raise ConnectionError("simulated Redis broker outage")

        outage_res = await dispatch_pending_ingest_outbox(
            session_factory,
            dispatch_fn=_broken_broker,
            lease_seconds=10,
            retry_delay_seconds=5,
            clock=lambda: t0,
        )
        assert outage_res["claimed"] == 1
        assert outage_res["dispatched"] == 0
        assert outage_res["failed"] == 1

        async with session_factory() as db:
            ev = (
                await db.execute(
                    select(KbOutboxEvent).where(
                        KbOutboxEvent.tenant_id == "tenant-pr06-ac01",
                        KbOutboxEvent.doc_uid == doc_uid,
                        KbOutboxEvent.event_type == OutboxEventType.DISPATCH_INGEST.value,
                    ),
                )
            ).scalar_one()
            assert ev.target_status == OutboxTargetStatus.RETRY_WAIT.value
            assert ev.retry_count == 1
            assert ev.last_error
            assert "broker outage" in ev.last_error

        # 2. 模拟 Broker 恢复后（t0 + 6s），新派发进程成功投递并标记 DELIVERED
        delivered_messages: list[IngestDispatchMessage] = []

        async def _healthy_broker(msg: IngestDispatchMessage) -> str:
            delivered_messages.append(msg)
            return f"celery-task-{msg.run_uid}"

        t_recover = t0 + timedelta(seconds=6)
        recover_res = await dispatch_pending_ingest_outbox(
            session_factory,
            dispatch_fn=_healthy_broker,
            lease_seconds=10,
            clock=lambda: t_recover,
        )
        assert recover_res["claimed"] == 1
        assert recover_res["dispatched"] == 1
        assert len(delivered_messages) == 1
        assert delivered_messages[0].run_uid == run_uid
        assert delivered_messages[0].queue == QUEUE_P1_FASTTRACK

        # 3. 模拟已确认消息在 Broker 中丢失（run 仍为 QUEUED 且滞留超过 stale_queued_seconds）-> 对账器补投
        redispatched: list[IngestDispatchMessage] = []

        async def _reconcile_dispatch(msg: IngestDispatchMessage) -> str:
            redispatched.append(msg)
            return f"reconcile-task-{msg.run_uid}"

        t_stale = t0 + timedelta(seconds=120)
        backlog = await reconcile_ingest_runs(session_factory, idle_priorities=frozenset(), clock=lambda: t_stale)
        assert backlog["redriven_run_uids"] == []
        rec_res = await reconcile_ingest_runs(
            session_factory,
            idle_priorities=frozenset({QoSPriority.P1_FASTTRACK, QoSPriority.P2_BULK}),
            stale_queued_seconds=60,
            clock=lambda: t_stale,
        )
        assert doc_uid in rec_res["requeued_doc_uids"]
        assert rec_res["redriven_run_uids"] == [run_uid]
        assert redispatched == []
        dispatch = await dispatch_pending_ingest_outbox(session_factory, dispatch_fn=_reconcile_dispatch, clock=lambda: t_stale)
        assert dispatch["dispatched"] == 1
        assert any(m.run_uid == run_uid and m.queue == QUEUE_P1_FASTTRACK for m in redispatched)
        backoff = await reconcile_ingest_runs(
            session_factory,
            idle_priorities=frozenset({QoSPriority.P1_FASTTRACK, QoSPriority.P2_BULK}),
            clock=lambda: t_stale + timedelta(seconds=61),
        )
        assert backoff["redriven_run_uids"] == []

        # 4. PR06-SPEC-02: 模拟派发进程在认领 DISPATCH_INGEST 进入 IN_FLIGHT 后立即崩溃退出
        # 租约未过期前不可重复认领；租约到期后新派发进程自动重新认领并成功投递。
        _, run_uid_crash, _ = await _seed_raw_and_accept(
            session_factory,
            storage,
            tenant_id="tenant-pr06-ac01",
            kb_id="kb-ac01",
            client_doc_id="doc-ac01-inflight-crash",
            title="ac01-crash.md",
            mime_type="text/markdown",
            raw_bytes=b"# PR06 AC01 In-Flight Crash\n\nMid-lease dispatcher crash test.\n",
            clock=lambda: t_stale,
        )
        async with session_factory() as db:
            claimed_inflight, _, _, _ = await claim_pending_ingest_outbox_unified(
                db,
                batch_size=10,
                total_slots=32,
                reserved_p1_slots=1,
                lease_seconds=15,
                clock=lambda: t_stale,
            )
            assert any(ev.run_uid == run_uid_crash for ev in claimed_inflight)

        inflight_recovered: list[IngestDispatchMessage] = []

        async def _capture_recovered(msg: IngestDispatchMessage) -> str:
            inflight_recovered.append(msg)
            return f"recovered-{msg.run_uid}"

        # 租约未到期（t_stale + 5s）：不得窃取在途 IN_FLIGHT 事件
        before_expiry = await dispatch_pending_ingest_outbox(
            session_factory,
            dispatch_fn=_capture_recovered,
            lease_seconds=15,
            clock=lambda: t_stale + timedelta(seconds=5),
        )
        assert before_expiry["claimed"] == 0
        assert inflight_recovered == []

        # 租约到期后（t_stale + 20s）：新派发进程重新认领并投递成功
        after_expiry = await dispatch_pending_ingest_outbox(
            session_factory,
            dispatch_fn=_capture_recovered,
            lease_seconds=15,
            clock=lambda: t_stale + timedelta(seconds=20),
        )
        assert after_expiry["dispatched"] == 1
        assert [m.run_uid for m in inflight_recovered] == [run_uid_crash]

    try:
        asyncio.run(_run())
    finally:
        asyncio.run(engine.dispose())


def test_pr06_ac02_duplicate_delivery_concurrent_workers_and_id_only_payload(
    pr06_infra: tuple[BaseConfig, RustFSClient],
) -> None:
    """PR06-AC02: 验证 ID-only 消息契约拒绝正文/多余字段，且双并发 Worker 重复投递仅唯一合法认领。"""
    cfg, storage = pr06_infra
    engine, session_factory = _make_pg_session_factory(PG_TEST_DB)

    # 1. ID-only 消息契约校验：仅允许 9 个受控字段（含 dispatch_token 准入围栏），拒绝原件字节或文本字段
    valid_msg = IngestDispatchMessage(
        schema_version=INGEST_DISPATCH_SCHEMA_VERSION,
        run_uid="run-1",
        tenant_id="t1",
        kb_id="kb1",
        doc_uid="doc-1",
        doc_version=1,
        generation=1,
        dispatch_token="tok-pr06-1",
        queue=QUEUE_P1_FASTTRACK,
    )
    payload = valid_msg.to_payload()
    assert set(payload.keys()) == {
        "schema_version",
        "run_uid",
        "tenant_id",
        "kb_id",
        "doc_uid",
        "doc_version",
        "generation",
        "queue",
        "dispatch_token",
    }
    assert IngestDispatchMessage.from_payload(payload) == valid_msg
    with pytest.raises(ValueError, match="禁止的扩展字段"):
        IngestDispatchMessage.from_payload({**payload, "raw_bytes": b"secret"})
    with pytest.raises(ValueError, match="禁止的扩展字段"):
        IngestDispatchMessage.from_payload({**payload, "text": "forbidden body text"})

    async def _run() -> None:
        raw_bytes = b"# PR06 AC02\n\nConcurrent worker claim exclusion test.\n"
        doc_uid, run_uid, _ = await _seed_raw_and_accept(
            session_factory,
            storage,
            tenant_id="tenant-pr06-ac02",
            kb_id="kb-ac02",
            client_doc_id="doc-ac02-1",
            title="ac02.md",
            mime_type="text/markdown",
            raw_bytes=raw_bytes,
        )

        # 2. 双并发 Worker 同时消费同一消息 -> 仅 1 个合法认领完成，重复消息安全退出为 skipped
        res_a, res_b = await asyncio.gather(
            run_ingest_worker_job(
                session_factory,
                tenant_id="tenant-pr06-ac02",
                kb_id="kb-ac02",
                doc_uid=doc_uid,
                run_uid=run_uid,
                worker_id="worker-ac02-a",
                storage_client=storage,
                settings=cfg,
                stage_only=True,
            ),
            run_ingest_worker_job(
                session_factory,
                tenant_id="tenant-pr06-ac02",
                kb_id="kb-ac02",
                doc_uid=doc_uid,
                run_uid=run_uid,
                worker_id="worker-ac02-b",
                storage_client=storage,
                settings=cfg,
                stage_only=True,
            ),
        )
        statuses = sorted([res_a["status"], res_b["status"]])
        assert statuses == ["skipped", "staged"]

    try:
        asyncio.run(_run())
    finally:
        asyncio.run(engine.dispose())


def test_pr06_ac03_long_task_heartbeats_and_stages_manifest_after_wait_timeout(
    pr06_infra: tuple[BaseConfig, RustFSClient],
) -> None:
    """PR06-AC03: 验证长任务超出观察等待窗口后继续后台心跳续租并生成可核验构建清单。"""
    cfg, storage = pr06_infra
    engine, session_factory = _make_pg_session_factory(PG_TEST_DB)

    async def _run() -> None:
        raw_bytes = b"# PR06 AC03\n\nLong running task with periodic heartbeats.\n"
        doc_uid, run_uid, _ = await _seed_raw_and_accept(
            session_factory,
            storage,
            tenant_id="tenant-pr06-ac03",
            kb_id="kb-ac03",
            client_doc_id="doc-ac03-1",
            title="ac03.md",
            mime_type="text/markdown",
            raw_bytes=raw_bytes,
        )

        async def _slow_stage_hook(stage: str, _ctx: dict[str, Any]) -> None:
            if stage == "parsing":
                await asyncio.sleep(0.55)

        worker_task = asyncio.create_task(
            run_ingest_worker_job(
                session_factory,
                tenant_id="tenant-pr06-ac03",
                kb_id="kb-ac03",
                doc_uid=doc_uid,
                run_uid=run_uid,
                worker_id="worker-ac03",
                heartbeat_interval_seconds=0.15,
                storage_client=storage,
                settings=cfg,
                stage_only=True,
                before_stage_hook=_slow_stage_hook,
            ),
        )

        # 模拟客户端短等待超时（100ms < 550ms），观察方返回 202 + 原 run_uid，不中断 Worker
        done, pending = await asyncio.wait({worker_task}, timeout=0.1)
        assert not done
        assert worker_task in pending

        # Worker 继续心跳并最终生成构建清单
        result = await worker_task
        assert result["status"] == "staged"
        assert result["run_uid"] == run_uid
        assert result["heartbeat_count"] >= 3
        assert result["manifest"]["build_uid"] == result["build_uid"]
        assert result["docpack_object_key"]
        assert result["build_uid"] in result["docpack_object_key"]

        async with session_factory() as db:
            build = (
                await db.execute(
                    select(KbDocBuild).where(KbDocBuild.build_uid == result["build_uid"]),
                )
            ).scalar_one()
            assert build.build_status == BuildStatus.INDEXING.value
            assert build.manifest_json["run_uid"] == run_uid
            assert build.chunk_count == result["chunk_count"]

    try:
        asyncio.run(_run())
    finally:
        asyncio.run(engine.dispose())


def test_pr06_ac04_worker_kill_reclaim_epoch_fencing_and_active_isolation(
    pr06_infra: tuple[BaseConfig, RustFSClient],
) -> None:
    """PR06-AC04: 验证有效期内无误抢、到期回收递增 epoch 换 build_uid、旧持有者续租与落盘被拒绝。"""
    _, storage = pr06_infra
    engine, session_factory = _make_pg_session_factory(PG_TEST_DB)

    async def _run() -> None:
        t0 = normalize_clock_time(default_clock())
        raw_bytes = b"# PR06 AC04\n\nEpoch fencing and stale worker rejection.\n"
        doc_uid, run_uid, _ = await _seed_raw_and_accept(
            session_factory,
            storage,
            tenant_id="tenant-pr06-ac04",
            kb_id="kb-ac04",
            client_doc_id="doc-ac04-1",
            title="ac04.md",
            mime_type="text/markdown",
            raw_bytes=raw_bytes,
            clock=lambda: t0,
        )

        # Worker 1 认领（epoch=1, build_uid_1, lease=30s）后模拟失联
        async with session_factory() as db:
            c1 = await claim_run(
                db,
                tenant_id="tenant-pr06-ac04",
                kb_id="kb-ac04",
                run_uid=run_uid,
                worker_owner="worker-dead-1",
                lease_ttl_seconds=30,
                clock=lambda: t0,
            )
            assert c1.applied
            assert c1.data is not None
            build_uid_1 = c1.data.build_uid
            assert c1.data.run_epoch == 1

        # 租约有效期内（t0 + 15s）对账：绝不误抢
        early_rec = await reconcile_ingest_runs(
            session_factory,
            idle_priorities=frozenset(),
            clock=lambda: t0 + timedelta(seconds=15),
        )
        assert run_uid not in early_rec["reclaimed_run_uids"]

        # 租约过期后（t0 + 35s）对账：回收 epoch=1、废弃 build_uid_1 并重新入队
        t_expired = t0 + timedelta(seconds=35)
        late_rec = await reconcile_ingest_runs(
            session_factory,
            idle_priorities=frozenset(),
            retry_delay_seconds=0,
            clock=lambda: t_expired,
        )
        assert run_uid in late_rec["reclaimed_run_uids"]

        # Worker 2 重新认领：epoch=2 且分配全新 build_uid_2
        async with session_factory() as db:
            c2 = await claim_run(
                db,
                tenant_id="tenant-pr06-ac04",
                kb_id="kb-ac04",
                run_uid=run_uid,
                worker_owner="worker-alive-2",
                lease_ttl_seconds=60,
                clock=lambda: t_expired + timedelta(seconds=1),
            )
            assert c2.applied
            assert c2.data is not None
            build_uid_2 = c2.data.build_uid
            assert c2.data.run_epoch == 2
            assert build_uid_2 != build_uid_1

            # 旧 Worker 1 复活后尝试续租（epoch=1）被围栏拒绝
            stale_renew = await renew_lease_and_progress(
                db,
                tenant_id="tenant-pr06-ac04",
                kb_id="kb-ac04",
                run_uid=run_uid,
                worker_owner="worker-dead-1",
                expected_epoch=1,
                clock=lambda: t_expired + timedelta(seconds=2),
            )
            assert stale_renew.applied is False
            assert stale_renew.conflict_kind == TransitionConflictKind.STALE_EPOCH_FENCED

            # 旧 Worker 1 尝试落盘已废弃的 build_uid_1 被拒绝
            stale_stage = await stage_build_artifacts_in_tx(
                db,
                tenant_id="tenant-pr06-ac04",
                kb_id="kb-ac04",
                doc_uid=doc_uid,
                doc_version=1,
                generation=1,
                build_uid=build_uid_1,
                run_uid=run_uid,
                run_epoch=1,
                docpack_object_key=f"aa/bb/{doc_uid}_v1_{build_uid_1}.zip",
                manifest_json={"stale": True},
                tree_json={},
                total_tokens=0,
                chunk_count=0,
                warnings_json=[],
                auto_commit=True,
            )
            assert stale_stage.applied is False
            assert stale_stage.conflict_kind == TransitionConflictKind.STATE_CONFLICT

            b1 = (await db.execute(select(KbDocBuild).where(KbDocBuild.build_uid == build_uid_1))).scalar_one()
            assert b1.build_status == BuildStatus.DISCARDED.value

    try:
        asyncio.run(_run())
    finally:
        asyncio.run(engine.dispose())


def test_pr06_ac05_transient_backoff_single_crash_count_poisoned_alert_and_manual_retry(
    pr06_infra: tuple[BaseConfig, RustFSClient],
) -> None:
    """PR06-AC05: 验证主动临时故障退避不计崩溃、重复扫描单次计数、第 4 次崩溃 POISONED+告警与人工重试关联新 run。"""
    cfg, storage = pr06_infra
    engine, session_factory = _make_pg_session_factory(PG_TEST_DB)

    async def _run() -> None:
        t0 = normalize_clock_time(default_clock())
        raw_bytes = b"# PR06 AC05\n\nTransient failure and poison pill audit.\n"
        doc_uid, run_uid, _ = await _seed_raw_and_accept(
            session_factory,
            storage,
            tenant_id="tenant-pr06-ac05",
            kb_id="kb-ac05",
            client_doc_id="doc-ac05-1",
            title="ac05.md",
            mime_type="text/markdown",
            raw_bytes=raw_bytes,
            clock=lambda: t0,
        )

        # 1. 主动上报临时故障 -> 转 RETRY_WAIT 且 crash_count 保持为 0
        async def _transient_hook(stage: str, _ctx: dict[str, Any]) -> None:
            if stage == "parsing":
                raise TransientIngestError("MODEL_GATEWAY_429", "upstream rate limited", retry_delay_seconds=10)

        t_res = await run_ingest_worker_job(
            session_factory,
            tenant_id="tenant-pr06-ac05",
            kb_id="kb-ac05",
            doc_uid=doc_uid,
            run_uid=run_uid,
            worker_id="worker-ac05-transient",
            storage_client=storage,
            settings=cfg,
            before_stage_hook=_transient_hook,
            clock=lambda: t0,
        )
        assert t_res["status"] == "retry_wait"

        async with session_factory() as db:
            run_after_transient = (await db.execute(select(KbIngestRun).where(KbIngestRun.run_uid == run_uid))).scalar_one()
            assert run_after_transient.run_status == IngestRunStatus.RETRY_WAIT.value
            assert run_after_transient.crash_count == 0

            # 退避到期后重新入队
            enq = await enqueue_due_retry(
                db,
                tenant_id="tenant-pr06-ac05",
                kb_id="kb-ac05",
                run_uid=run_uid,
                clock=lambda: t0 + timedelta(seconds=15),
            )
            assert enq.applied is True

        # 2. 连续 4 次失联崩溃（每次重复扫描仅计一次），第 4 次转 POISONED 并写告警审计
        cur_t = t0 + timedelta(seconds=20)
        for crash_no in range(1, 5):
            async with session_factory() as db:
                c = await claim_run(
                    db,
                    tenant_id="tenant-pr06-ac05",
                    kb_id="kb-ac05",
                    run_uid=run_uid,
                    worker_owner=f"worker-crash-{crash_no}",
                    lease_ttl_seconds=20,
                    clock=lambda t=cur_t: t,
                )
                assert c.applied
                assert c.data is not None
                cur_t = cur_t + timedelta(seconds=25)

                # 首次回收计数 +1
                r1 = await reclaim_expired_attempt(
                    db,
                    tenant_id="tenant-pr06-ac05",
                    kb_id="kb-ac05",
                    run_uid=run_uid,
                    expected_epoch=c.data.run_epoch,
                    expected_build_uid=c.data.build_uid,
                    retry_delay_seconds=5,
                    clock=lambda t=cur_t: t,
                )
                assert r1.applied
                assert r1.data is not None
                assert r1.data.crash_count == crash_no

                # 重复扫描同一过期尝试必须幂等拒绝，不得重复递增 crash_count
                r2 = await reclaim_expired_attempt(
                    db,
                    tenant_id="tenant-pr06-ac05",
                    kb_id="kb-ac05",
                    run_uid=run_uid,
                    expected_epoch=c.data.run_epoch,
                    expected_build_uid=c.data.build_uid,
                    retry_delay_seconds=5,
                    clock=lambda t=cur_t: t,
                )
                assert r2.applied is False

                if crash_no < 4:
                    assert r1.data.next_status == IngestRunStatus.RETRY_WAIT.value
                    cur_t = cur_t + timedelta(seconds=10)
                    enq_retry = await enqueue_due_retry(
                        db,
                        tenant_id="tenant-pr06-ac05",
                        kb_id="kb-ac05",
                        run_uid=run_uid,
                        clock=lambda t=cur_t: t,
                    )
                    assert enq_retry.applied is True
                else:
                    assert r1.data.next_status == IngestRunStatus.POISONED.value

        # 验证 POISONED 告警审计记录存在
        async with session_factory() as db:
            audits = list(
                (
                    await db.execute(
                        select(KbAuditLog).where(
                            KbAuditLog.tenant_id == "tenant-pr06-ac05",
                            KbAuditLog.resource_uid == run_uid,
                            KbAuditLog.command == "reclaim_expired_attempt",
                        ),
                    )
                )
                .scalars()
                .all(),
            )
            poison_audits = [a for a in audits if isinstance(a.after_state_json, dict) and a.after_state_json.get("alert") is True]
            assert len(poison_audits) == 1
            assert poison_audits[0].after_state_json["alert_code"] == "INGEST_RUN_POISONED"

            # 3. 人工重试创建关联的新 run_uid（parent_run_uid 指向原 POISONED 任务）
            manual_res = await create_manual_retry_run(
                db,
                tenant_id="tenant-pr06-ac05",
                kb_id="kb-ac05",
                parent_run_uid=run_uid,
                actor="ops-admin",
                reason="修复上游问题后人工重试",
                clock=lambda: cur_t + timedelta(seconds=5),
            )
            assert manual_res.applied
            assert manual_res.data is not None
            assert manual_res.data.run_uid != run_uid
            assert manual_res.data.parent_run_uid == run_uid
            assert manual_res.data.run_status == IngestRunStatus.QUEUED.value

    try:
        asyncio.run(_run())
    finally:
        asyncio.run(engine.dispose())


def test_pr06_ac06_markdown_and_native_chinese_pdf_checkpoints_and_reclaim_isolation(
    pr06_infra: tuple[BaseConfig, RustFSClient],
) -> None:
    """PR06-AC06: 验证 Markdown 与原生中文 PDF 的出处/页码/块数、检查点破坏重算与重领 build_uid 隔离。"""
    cfg, storage = pr06_infra
    engine, session_factory = _make_pg_session_factory(PG_TEST_DB)

    pdf_path = REPO_ROOT / "tests" / "fixtures" / "pr01_baseline" / "native_chinese.pdf"
    assert pdf_path.is_file()
    pdf_bytes = pdf_path.read_bytes()
    md_bytes = (
        "# ISO/IEC 27001-2022 信息安全管理体系要求\n\n## 8.2 信息安全风险评估\n\n组织应每十二个月执行一次全面风险评估，并引用 GB/T 35273-2020 第5.4条。\n"
    ).encode()

    async def _run() -> None:
        # 1. 真实 Markdown + 原生中文 PDF 经 worker_runner 完整执行并落盘到真实 RustFS + PG
        md_doc_uid, md_run_uid, _ = await _seed_raw_and_accept(
            session_factory,
            storage,
            tenant_id="tenant-pr06-ac06",
            kb_id="kb-ac06",
            client_doc_id="std-iso-27001-pr06",
            title="ISO-27001.md",
            mime_type="text/markdown",
            raw_bytes=md_bytes,
        )
        pdf_doc_uid, pdf_run_uid, pdf_sha = await _seed_raw_and_accept(
            session_factory,
            storage,
            tenant_id="tenant-pr06-ac06",
            kb_id="kb-ac06",
            client_doc_id="std-gbt-35273-pr06",
            title="native_chinese.pdf",
            mime_type="application/pdf",
            raw_bytes=pdf_bytes,
        )

        fake_store = InMemoryHybridVectorStore()
        fake_embed = DeterministicEmbeddingGateway()
        md_res = await run_ingest_worker_job(
            session_factory,
            tenant_id="tenant-pr06-ac06",
            kb_id="kb-ac06",
            doc_uid=md_doc_uid,
            run_uid=md_run_uid,
            worker_id="worker-ac06-md",
            storage_client=storage,
            vector_store=fake_store,
            model_gateway=fake_embed,
            settings=cfg,
            stage_only=False,
        )
        assert md_res["status"] == "completed"
        assert md_res["chunk_count"] >= 1
        assert md_res["build_uid"] in md_res["docpack_object_key"]

        pdf_res = await run_ingest_worker_job(
            session_factory,
            tenant_id="tenant-pr06-ac06",
            kb_id="kb-ac06",
            doc_uid=pdf_doc_uid,
            run_uid=pdf_run_uid,
            worker_id="worker-ac06-pdf",
            storage_client=storage,
            vector_store=fake_store,
            model_gateway=fake_embed,
            settings=cfg,
            window_budget=WindowBudgetConfig(max_window_pages=1),
            stage_only=False,
        )
        assert pdf_res["status"] == "completed"
        assert pdf_res["chunk_count"] >= 2
        assert 1 in pdf_res["page_numbers"]
        assert 2 in pdf_res["page_numbers"]

        # 核验真实 RustFS 中的 Indexed ZIP64 DocPack（含 Zstd Codec 93 压缩）内容与出处
        manifest_bytes = await DocPackRangeReader.read_entry(
            storage,
            storage.bucket_docpack,
            pdf_res["docpack_object_key"],
            "manifest.json",
        )
        chunks_bytes = await DocPackRangeReader.read_entry(
            storage,
            storage.bucket_docpack,
            pdf_res["docpack_object_key"],
            "chunks.json",
        )
        manifest = json.loads(manifest_bytes.decode("utf-8"))
        chunks_json = json.loads(chunks_bytes.decode("utf-8"))
        assert manifest["build_uid"] == pdf_res["build_uid"]
        assert manifest["chunk_count"] == len(chunks_json)
        assert any("个人信息" in str(c.get("raw_text", "")) for c in chunks_json)
        assert all(isinstance(c.get("prov_boxes"), list) for c in chunks_json)

        # 2. 检查点完整性校验：有效复用 vs 破坏一处检查点触发最早受影响窗口重算 vs 新 build_uid 隔离
        build_a = generate_uuid7()
        build_b = generate_uuid7()
        binding_a = CheckpointBinding(
            raw_sha256=pdf_sha,
            release_code="default@1",
            generation=1,
            schema_version="document_ir/v1",
            build_uid=build_a,
        )
        store_a = BuildCheckpointStore(storage=storage, binding=binding_a, is_fenced=lambda: False)
        await store_a.save_window_checkpoint(0, {"window_idx": 0, "emitted_pages": [1]})
        await store_a.save_window_checkpoint(1, {"window_idx": 1, "emitted_pages": [1, 2]})

        # 同一 build 重试：两个有效检查点均复用
        reused = await store_a.load_latest_valid_checkpoint()
        assert reused == {"window_idx": 1, "emitted_pages": [1, 2]}
        assert store_a.reused_window_indices == [0, 1]
        assert store_a.corrupted_window_indices == []

        # 破坏 window_1 检查点内容 -> 仅复用 window_0 并标记从 window_1 重算
        corrupt_key = build_isolated_checkpoint_key(build_a, 1)
        await storage.put_object(storage.bucket_docpack, corrupt_key, b'{"corrupted": true}', content_type="application/json")
        recomputed = await store_a.load_latest_valid_checkpoint()
        assert recomputed == {"window_idx": 0, "emitted_pages": [1]}
        assert store_a.reused_window_indices == [0]
        assert store_a.corrupted_window_indices == [1]
        assert store_a.recomputed_from_window == 1

        # 重新认领获得新 build_b -> 与旧 build_a 检查点完全隔离
        binding_b = CheckpointBinding(
            raw_sha256=pdf_sha,
            release_code="default@1",
            generation=1,
            schema_version="document_ir/v1",
            build_uid=build_b,
        )
        store_b = BuildCheckpointStore(storage=storage, binding=binding_b, is_fenced=lambda: False)
        assert await store_b.load_latest_valid_checkpoint() is None

    try:
        asyncio.run(_run())
    finally:
        asyncio.run(engine.dispose())


def test_pr06_ac07_cancel_mid_execution_bounded_window_and_bulk_qos(
    pr06_infra: tuple[BaseConfig, RustFSClient],
) -> None:
    """PR06-AC07: 验证解析中途取消立即停止有效写入、窗口硬上限 <=32 页与批量限流保护。"""
    cfg, storage = pr06_infra
    engine, session_factory = _make_pg_session_factory(PG_TEST_DB)

    async def _run() -> None:
        raw_bytes = b"# PR06 AC07\n\nCancel mid execution and bounded windowing.\n"
        doc_uid, run_uid, _ = await _seed_raw_and_accept(
            session_factory,
            storage,
            tenant_id="tenant-pr06-ac07",
            kb_id="kb-ac07",
            client_doc_id="doc-ac07-1",
            title="ac07.md",
            mime_type="text/markdown",
            raw_bytes=raw_bytes,
        )

        # 1. 在解析阶段触发协作取消 -> 停止有效写入，无 PUBLISHED 构建与生效指针
        async def _cancel_midway(stage: str, _ctx: dict[str, Any]) -> None:
            if stage == "parsing":
                async with session_factory() as db:
                    c_res = await cancel_or_supersede_run(
                        db,
                        tenant_id="tenant-pr06-ac07",
                        kb_id="kb-ac07",
                        run_uid=run_uid,
                        target_status=IngestRunStatus.CANCELLED,
                        actor="user-cancel",
                        reason="中途取消测试",
                    )
                    assert c_res.applied is True

        res = await run_ingest_worker_job(
            session_factory,
            tenant_id="tenant-pr06-ac07",
            kb_id="kb-ac07",
            doc_uid=doc_uid,
            run_uid=run_uid,
            worker_id="worker-ac07",
            storage_client=storage,
            settings=cfg,
            window_budget=WindowBudgetConfig(max_window_pages=64),
            before_stage_hook=_cancel_midway,
        )
        assert res["status"] in {"cancelled", "fenced"}

        async with session_factory() as db:
            ptr = (
                await db.execute(
                    select(KbActivePointer).where(
                        KbActivePointer.tenant_id == "tenant-pr06-ac07",
                        KbActivePointer.doc_uid == doc_uid,
                    ),
                )
            ).scalar_one_or_none()
            assert ptr is None
            published_builds = list(
                (
                    await db.execute(
                        select(KbDocBuild).where(
                            KbDocBuild.tenant_id == "tenant-pr06-ac07",
                            KbDocBuild.doc_uid == doc_uid,
                            KbDocBuild.build_status == BuildStatus.PUBLISHED.value,
                        ),
                    )
                )
                .scalars()
                .all(),
            )
            assert published_builds == []

        # 2. 批量 QoS 反压冷却期延后执行 p2_bulk，保护 P0/P1
        doc_uid_2, run_uid_2, _ = await _seed_raw_and_accept(
            session_factory,
            storage,
            tenant_id="tenant-pr06-ac07",
            kb_id="kb-ac07",
            client_doc_id="doc-ac07-bulk",
            batch_uid=generate_uuid7(),
            title="ac07-bulk.md",
            mime_type="text/markdown",
            raw_bytes=raw_bytes,
        )
        gov = QoSGovernor.from_settings(cfg.model_copy(update={"REDIS_ENABLED": False}))
        gov.aimd.record_throttle(status_code=429)
        deferred = await run_ingest_worker_job(
            session_factory,
            tenant_id="tenant-pr06-ac07",
            kb_id="kb-ac07",
            doc_uid=doc_uid_2,
            run_uid=run_uid_2,
            qos_governor=gov,
            storage_client=storage,
            settings=cfg,
        )
        assert deferred["status"] == "retry_wait"
        assert deferred["error_code"] == "QOS_POOL_COOLDOWN"
        async with session_factory() as db:
            run = await db.scalar(select(KbIngestRun).where(KbIngestRun.run_uid == run_uid_2))
            assert run is not None
            assert run.next_retry_at is not None
            due = run.next_retry_at + timedelta(seconds=1)
        await reconcile_ingest_runs(session_factory, idle_priorities=frozenset(), clock=lambda: due)

        # 3. 校验超限窗口请求（64 页）被强制收紧至 <=32 页
        ok_res = await run_ingest_worker_job(
            session_factory,
            tenant_id="tenant-pr06-ac07",
            kb_id="kb-ac07",
            doc_uid=doc_uid_2,
            run_uid=run_uid_2,
            storage_client=storage,
            settings=cfg,
            window_budget=WindowBudgetConfig(max_window_pages=64),
            stage_only=True,
        )
        assert ok_res["status"] == "staged"
        assert ok_res["manifest"]["max_window_pages"] == 32

    try:
        asyncio.run(_run())
    finally:
        asyncio.run(engine.dispose())


def test_pr06_ac08_zero_legacy_non_build_uid_key_access_and_stale_write_isolation(
    pr06_infra: tuple[BaseConfig, RustFSClient],
) -> None:
    """PR06-AC08: 验证归档/列存零访问无 build_uid 旧键，且过期尝试无法污染新构建对象。"""
    cfg, storage = pr06_infra
    engine, session_factory = _make_pg_session_factory(PG_TEST_DB)

    async def _run() -> None:
        raw_bytes = b"# PR06 AC08\n\nZero legacy key access verification.\n"
        doc_uid, run_uid, _ = await _seed_raw_and_accept(
            session_factory,
            storage,
            tenant_id="tenant-pr06-ac08",
            kb_id="kb-ac08",
            client_doc_id="doc-ac08-1",
            title="ac08.md",
            mime_type="text/markdown",
            raw_bytes=raw_bytes,
        )

        accessed_docpack_or_parquet_keys: list[tuple[str, str, str]] = []
        orig_put = storage.put_object
        orig_get = storage.get_object

        async def _spy_put(bucket: str, key: str, body: bytes, **kwargs: Any) -> dict[str, Any]:
            if bucket in {storage.bucket_docpack, storage.bucket_parquet}:
                accessed_docpack_or_parquet_keys.append(("put", bucket, key))
            return await orig_put(bucket, key, body, **kwargs)

        async def _spy_get(bucket: str, key: str, **kwargs: Any) -> bytes:
            if bucket in {storage.bucket_docpack, storage.bucket_parquet}:
                accessed_docpack_or_parquet_keys.append(("get", bucket, key))
            return await orig_get(bucket, key, **kwargs)

        storage.put_object = _spy_put  # type: ignore[method-assign]
        storage.get_object = _spy_get  # type: ignore[method-assign]
        try:
            res = await run_ingest_worker_job(
                session_factory,
                tenant_id="tenant-pr06-ac08",
                kb_id="kb-ac08",
                doc_uid=doc_uid,
                run_uid=run_uid,
                worker_id="worker-ac08",
                storage_client=storage,
                vector_store=InMemoryHybridVectorStore(),
                model_gateway=DeterministicEmbeddingGateway(),
                settings=cfg,
                stage_only=False,
            )
        finally:
            storage.put_object = orig_put  # type: ignore[method-assign]
            storage.get_object = orig_get  # type: ignore[method-assign]

        assert res["status"] == "completed"
        build_uid = res["build_uid"]
        assert accessed_docpack_or_parquet_keys, "必须产生至少一次构建隔离的对象写入"
        for op, bucket, key in accessed_docpack_or_parquet_keys:
            assert build_uid in key, f"检测到无 build_uid 的旧存储键访问: op={op}, bucket={bucket}, key={key}"

        async with session_factory() as db:
            doc = (await db.execute(select(KbDocument).where(KbDocument.doc_uid == doc_uid))).scalar_one()
            assert doc.active_version == 1
            ptr = (
                await db.execute(
                    select(KbActivePointer).where(
                        KbActivePointer.tenant_id == "tenant-pr06-ac08",
                        KbActivePointer.doc_uid == doc_uid,
                    ),
                )
            ).scalar_one()
            assert ptr.active_build_uid == build_uid

    try:
        asyncio.run(_run())
    finally:
        asyncio.run(engine.dispose())


def test_pr06_spec01_active_pointer_precedence_over_stale_legacy_doc_build_uid(
    pr06_infra: tuple[BaseConfig, RustFSClient],
) -> None:
    """PR06-SPEC-01 回归：当旧字段 KbDocument.active_build_uid 仍指向 v1 而权威 KbActivePointer 已切换至 v2 时，读侧必须统一命中 v2。"""
    cfg, storage = pr06_infra
    engine, session_factory = _make_pg_session_factory(PG_TEST_DB)

    async def _run() -> None:
        fake_store = InMemoryHybridVectorStore()
        fake_embed = DeterministicEmbeddingGateway()
        v1_bytes = b"# Upgrade Policy v1\n\nLegacy marker V1_STALE_POINTER_CHECK.\n"
        v2_bytes = b"# Upgrade Policy v2\n\nAuthoritative marker V2_ACTIVE_POINTER_WINS.\n"

        # 1. 发布 v1 并故意将旧字段 KbDocument.active_build_uid 写入 build_v1
        doc_uid, run_v1, _ = await _seed_raw_and_accept(
            session_factory,
            storage,
            tenant_id="tenant-pr06-spec01",
            kb_id="kb-spec01",
            client_doc_id="doc-spec01-upgrade",
            title="policy-v1.md",
            mime_type="text/markdown",
            raw_bytes=v1_bytes,
        )
        res_v1 = await run_ingest_worker_job(
            session_factory,
            tenant_id="tenant-pr06-spec01",
            kb_id="kb-spec01",
            doc_uid=doc_uid,
            run_uid=run_v1,
            worker_id="worker-spec01-v1",
            storage_client=storage,
            vector_store=fake_store,
            model_gateway=fake_embed,
            settings=cfg,
            stage_only=False,
        )
        assert res_v1["status"] == "completed"
        build_v1 = res_v1["build_uid"]

        async with session_factory() as db:
            await db.execute(
                update(KbDocument).where(KbDocument.doc_uid == doc_uid).values(active_build_uid=build_v1, docpack_object_key=res_v1["docpack_object_key"]),
            )
            await db.commit()

        # 2. 换版提交 v2 并经 worker_runner 发布（KbActivePointer 切至 build_v2，而旧列 KbDocument.active_build_uid 仍保留 build_v1）
        doc_uid_2, run_v2, _ = await _seed_raw_and_accept(
            session_factory,
            storage,
            tenant_id="tenant-pr06-spec01",
            kb_id="kb-spec01",
            client_doc_id="doc-spec01-upgrade",
            title="policy-v2.md",
            mime_type="text/markdown",
            raw_bytes=v2_bytes,
        )
        assert doc_uid_2 == doc_uid
        res_v2 = await run_ingest_worker_job(
            session_factory,
            tenant_id="tenant-pr06-spec01",
            kb_id="kb-spec01",
            doc_uid=doc_uid,
            run_uid=run_v2,
            worker_id="worker-spec01-v2",
            storage_client=storage,
            vector_store=fake_store,
            model_gateway=fake_embed,
            settings=cfg,
            stage_only=False,
        )
        assert res_v2["status"] == "completed"
        build_v2 = res_v2["build_uid"]
        assert build_v2 != build_v1

        async with session_factory() as db:
            doc_row = (await db.execute(select(KbDocument).where(KbDocument.doc_uid == doc_uid))).scalar_one()
            assert doc_row.active_version == 2
            assert doc_row.active_build_uid == build_v1  # 旧列故意滞留在 v1

            # 3. 校验 detail / raw / chunks / retrieve 全部优先命中权威 KbActivePointer (build_v2)
            detail = await get_document_detail(db, tenant_id="tenant-pr06-spec01", kb_id="kb-spec01", doc_uid=doc_uid)
            assert detail["active_build_uid"] == build_v2
            assert detail["docpack_object_key"] == res_v2["docpack_object_key"]

            raw_res = await get_document_raw_file(
                db,
                tenant_id="tenant-pr06-spec01",
                kb_id="kb-spec01",
                doc_uid=doc_uid,
                storage_client=storage,
                settings=cfg,
            )
            assert raw_res["content"] == v2_bytes

            chunks_res = await list_document_chunks(
                db,
                tenant_id="tenant-pr06-spec01",
                kb_id="kb-spec01",
                doc_uid=doc_uid,
                storage_client=storage,
            )
            assert chunks_res["total"] >= 1
            assert any("V2_ACTIVE_POINTER_WINS" in r["chunk_text"] for r in chunks_res["records"])
            assert all("V1_STALE_POINTER_CHECK" not in r["chunk_text"] for r in chunks_res["records"])

            ret_res = await execute_retrieval(
                db,
                tenant_id="tenant-pr06-spec01",
                kb_id="kb-spec01",
                query="V2_ACTIVE_POINTER_WINS",
                top_k=5,
                vector_store=fake_store,
                model_gateway=fake_embed,
                settings=cfg,
            )
            assert len(ret_res["evidences"]) >= 1
            assert any("V2_ACTIVE_POINTER_WINS" in ev["raw_text"] for ev in ret_res["evidences"])

    try:
        asyncio.run(_run())
    finally:
        asyncio.run(engine.dispose())


def test_pr17_ac02_expired_dispatch_claim_cannot_settle(pr06_infra: tuple[BaseConfig, RustFSClient]) -> None:
    """在真实 PG 的独立会话验证两种迟到回执均更新零行。"""
    from app.core.custom_exception import CustomException
    from app.services.publication.delivery import ack_outbox_target, fail_outbox_attempt
    from app.services.publication.mutations import settle_ingest_dispatch_claims_batch

    settings, _ = pr06_infra

    async def check() -> None:
        engine, factory = _make_pg_session_factory(settings.POSTGRESQL_DATABASE)
        now = datetime.now(UTC)
        try:
            async with factory.begin() as db:
                db.add(
                    KbIngestRun(
                        run_uid="pr17-ac02",
                        tenant_id="tenant-pr17",
                        kb_id="kb-pr17",
                        doc_uid="pr17-ac02",
                        release_code="pr17-ac02",
                    )
                )
                event = KbOutboxEvent(
                    dispatch_run_uid="pr17-ac02",
                    tenant_id="tenant-pr17",
                    kb_id="kb-pr17",
                    doc_uid="pr17-ac02",
                    dedup_key="pr17-ac02",
                    event_type=OutboxEventType.DISPATCH_INGEST.value,
                    payload_json={"run_uid": "pr17-ac02"},
                )
                db.add(event)
                await db.flush()
                event_id = event.id
            async with factory() as a, factory() as b:
                clock_a = lambda: now  # noqa: E731
                clock_b = lambda: now + timedelta(seconds=2)  # noqa: E731
                claims_a, _, _, _ = await claim_pending_ingest_outbox_unified(
                    a,
                    total_slots=100,
                    reserved_p1_slots=1,
                    batch_size=100,
                    lease_seconds=1,
                    clock=clock_a,
                )
                claim_a = next(claim for claim in claims_a if claim.event_id == event_id)
                claims_b, _, _, _ = await claim_pending_ingest_outbox_unified(
                    b,
                    total_slots=100,
                    reserved_p1_slots=1,
                    batch_size=100,
                    lease_seconds=30,
                    clock=clock_b,
                )
                claim_b = next(claim for claim in claims_b if claim.event_id == event_id)
                assert claim_a.dispatch_token != claim_b.dispatch_token
                with pytest.raises(CustomException, match="Outbox 事件不存在"):
                    await ack_outbox_target(a, event_id=event_id, completed_bit=1)
                with pytest.raises(CustomException, match="Outbox 事件不存在"):
                    await fail_outbox_attempt(a, event_id=event_id)
                await a.commit()
                assert await settle_ingest_dispatch_claims_batch(a, settlements=[(claim_a, None)], clock=clock_b) == set()
                assert await settle_ingest_dispatch_claims_batch(a, settlements=[(claim_a, "late failure")], clock=clock_b) == set()
                row = await b.get(KbOutboxEvent, event_id)
                assert row is not None
                assert row.dispatch_token == claim_b.dispatch_token
                assert row.payload_json == {"run_uid": "pr17-ac02"}
                assert row.done_mask == 0
                assert row.locked_until is not None
                assert row.retry_count == 0
                assert row.next_retry_at is None
                assert await settle_ingest_dispatch_claims_batch(b, settlements=[(claim_b, None)], clock=clock_b) == {event_id}
                assert await settle_ingest_dispatch_claims_batch(b, settlements=[(claim_b, None)], clock=clock_b) == set()
        finally:
            await engine.dispose()

    asyncio.run(check())


def test_pr33_claim_run_advisory_lock_wait_across_dispatch_ttl_fences_stale_token(
    pr06_infra: tuple[BaseConfig, RustFSClient],
) -> None:
    """PR33 真实 PG 回归：Worker 等锁 (1802, 1) 期间派发凭证过期且槽位转授高优任务，获锁后必须拒绝旧凭证。"""
    from sqlalchemy import text as sa_text

    _, storage = pr06_infra
    engine, session_factory = _make_pg_session_factory(PG_TEST_DB)

    async def _run() -> None:
        # 清理前序测试残留的非终态任务与待派发事件，确保 C=1 竞争隔离干净
        async with session_factory() as db:
            await db.execute(
                update(KbIngestRun)
                .where(KbIngestRun.run_status.in_((IngestRunStatus.QUEUED.value, IngestRunStatus.RUNNING.value)))
                .values(run_status=IngestRunStatus.CANCELLED.value, lease_expires_at=None),
            )
            await db.execute(
                update(KbOutboxEvent)
                .where(KbOutboxEvent.target_status.in_((OutboxTargetStatus.PENDING.value, OutboxTargetStatus.IN_FLIGHT.value)))
                .values(target_status=OutboxTargetStatus.DELIVERED.value, locked_until=None),
            )
            await db.commit()

        # 1. 仅写入 P2 任务 A 并以短租约 (2s) 认领得到 tok_a
        _, run_a, _ = await _seed_raw_and_accept(
            session_factory,
            storage,
            tenant_id="tenant-pr33-r2-p1-01",
            kb_id="kb-pr33-ttl",
            client_doc_id="doc-ttl-a",
            batch_uid=generate_uuid7(),
            title="ttl-a.md",
            mime_type="text/markdown",
            raw_bytes=b"# TTL A\n\nP2 doc.\n",
        )
        async with session_factory() as db:
            claims_a, act_p1, act_p2, _ = await claim_pending_ingest_outbox_unified(
                db,
                total_slots=1,
                reserved_p1_slots=0,
                batch_size=10,
                lease_seconds=2,
            )
        assert len(claims_a) == 1
        assert claims_a[0].run_uid == run_a
        assert (act_p1, act_p2) == (0, 1)
        tok_a = claims_a[0].dispatch_token

        # 2. 写入高优 P1 任务 B（当前因 A 占满唯一槽位而等待）
        _, run_b, _ = await _seed_raw_and_accept(
            session_factory,
            storage,
            tenant_id="tenant-pr33-r2-p1-01",
            kb_id="kb-pr33-ttl",
            client_doc_id="doc-ttl-b",
            title="ttl-b.md",
            mime_type="text/markdown",
            raw_bytes=b"# TTL B\n\nP1 doc.\n",
        )

        # 3. Session 1 在 tok_a 仍有效时先持有 pg_advisory_xact_lock(1802, 1)；
        #    Session 2 (Worker A) 立即发起 claim_run 并在锁上阻塞，随后跨过 2s 租约截止时间
        worker_a_started = asyncio.Event()

        async def _worker_a_claim() -> Any:
            async with session_factory() as s2:
                worker_a_started.set()
                return await claim_run(
                    s2,
                    tenant_id="tenant-pr33-r2-p1-01",
                    kb_id="kb-pr33-ttl",
                    run_uid=run_a,
                    worker_owner="worker@slow-wait",
                    expected_dispatch_token=tok_a,
                    lease_ttl_seconds=60,
                    auto_commit=True,
                )

        async with session_factory() as s1:
            await s1.execute(sa_text("SELECT pg_advisory_xact_lock(1802, 1)"))
            worker_a_task = asyncio.create_task(_worker_a_claim())
            await worker_a_started.wait()
            # 等锁超过 tok_a 的 2s 过期时间，模拟 Worker 等锁跨 TTL
            await asyncio.sleep(2.4)
            # Dispatcher 在同事务（重入 (1802, 1)）看到 tok_a 已过期，将唯一 C=1 槽位分配给 P1 任务 B 并提交放锁
            claims_b, act_p1_b, act_p2_b, _ = await claim_pending_ingest_outbox_unified(
                s1,
                total_slots=1,
                reserved_p1_slots=0,
                batch_size=10,
                lease_seconds=15,
            )

        assert len(claims_b) == 1
        assert claims_b[0].run_uid == run_b
        assert (act_p1_b, act_p2_b) == (1, 0)
        tok_b = claims_b[0].dispatch_token

        # 4. Worker A 获锁唤醒后必须按锁后实时时间拒收过期凭证 tok_a
        res_a = await worker_a_task
        assert res_a.applied is False
        assert res_a.conflict_kind == TransitionConflictKind.STALE_EPOCH_FENCED
        assert res_a.reason == "expired_or_revoked_dispatch_admission"

        # 5. Worker B 持有效凭证 tok_b 认领成功，且任意时刻 RUNNING 严格 <= C=1
        async with session_factory() as s3:
            res_b = await claim_run(
                s3,
                tenant_id="tenant-pr33-r2-p1-01",
                kb_id="kb-pr33-ttl",
                run_uid=run_b,
                worker_owner="worker@b",
                expected_dispatch_token=tok_b,
                lease_ttl_seconds=60,
                auto_commit=True,
            )
        assert res_b.applied is True

        async with session_factory() as db:
            row_a = (await db.execute(select(KbIngestRun).where(KbIngestRun.run_uid == run_a))).scalar_one()
            row_b = (await db.execute(select(KbIngestRun).where(KbIngestRun.run_uid == run_b))).scalar_one()
            assert row_a.run_status == IngestRunStatus.QUEUED.value
            assert row_b.run_status == IngestRunStatus.RUNNING.value

    try:
        asyncio.run(_run())
    finally:
        asyncio.run(engine.dispose())


def test_pr33_real_pg_renew_cross_ttl_gc_session_lock_and_backfill_clock_fencing(
    pr06_infra: tuple[BaseConfig, RustFSClient],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PR33 真实 PG19 回归：验证跨 TTL 续租围栏、独立非池化 asyncpg (1802, 3) GC 互斥、回填页首锁后时钟围栏与 NOTIFY。"""
    import asyncpg  # type: ignore[import-untyped]
    from sqlalchemy import text as sa_text

    from app.core.custom_exception import CustomException
    from app.db import session as db_session
    from app.models.release import KbBinding
    from app.services.ingestion.transitions import renew_lease_and_progress
    from app.services.releases.evolution import _lock_claim
    from app.tasks import ingest_tasks as ingest_tasks_mod

    settings, storage = pr06_infra
    engine, session_factory = _make_pg_session_factory(PG_TEST_DB)
    monkeypatch.setattr(db_session, "AsyncSessionLocal", session_factory)

    async def _run() -> None:
        # 1) 跨 TTL renew_lease_and_progress 围栏：持有 (1802, 1) 期间租约过期，获锁后按锁后 PG clock_timestamp 拒绝续租复活
        _, run_renew, _ = await _seed_raw_and_accept(
            session_factory,
            storage,
            tenant_id="tenant-pr33-renew",
            kb_id="kb-pr33-renew",
            client_doc_id="doc-renew-ttl",
            title="renew.md",
            mime_type="text/markdown",
            raw_bytes=b"# Renew TTL\n\nCross-TTL fence.\n",
        )
        async with session_factory() as db:
            claim_res = await claim_run(
                db,
                tenant_id="tenant-pr33-renew",
                kb_id="kb-pr33-renew",
                run_uid=run_renew,
                worker_owner="worker@renew-1",
                lease_ttl_seconds=1,
                auto_commit=True,
            )
        assert claim_res.applied is True
        assert claim_res.data is not None
        run_epoch = int(claim_res.data.run_epoch)

        renew_started = asyncio.Event()

        async def _delayed_renew() -> Any:
            async with session_factory() as s_renew:
                renew_started.set()
                return await renew_lease_and_progress(
                    s_renew,
                    tenant_id="tenant-pr33-renew",
                    kb_id="kb-pr33-renew",
                    run_uid=run_renew,
                    worker_owner="worker@renew-1",
                    expected_epoch=run_epoch,
                    lease_ttl_seconds=60,
                    auto_commit=True,
                )

        async with session_factory() as s_hold:
            await s_hold.execute(sa_text("SELECT pg_advisory_xact_lock(1802, 1)"))
            renew_task = asyncio.create_task(_delayed_renew())
            await renew_started.wait()
            await asyncio.sleep(1.3)
            await s_hold.commit()

        renew_res = await renew_task
        assert renew_res.applied is False
        assert renew_res.conflict_kind == TransitionConflictKind.STALE_EPOCH_FENCED

        # 2) 真 PG19 独立非池化 asyncpg pg_try_advisory_lock(1802, 3) 并发互斥与断连自动释放
        gc_entered = asyncio.Event()
        gc_release = asyncio.Event()
        gc_calls = {"count": 0}

        async def _fake_reconcile_orphans(*args: Any, **kwargs: Any) -> dict[str, Any]:
            del args, kwargs
            gc_calls["count"] += 1
            gc_entered.set()
            await gc_release.wait()
            return {"status": "ok", "cleaned": 0}

        monkeypatch.setattr(ingest_tasks_mod, "reconcile_orphan_objects", _fake_reconcile_orphans)
        gc_cfg = settings.model_copy(update={"POSTGRESQL_DATABASE": PG_TEST_DB})

        gc_task_1 = asyncio.create_task(
            ingest_tasks_mod._reconcile_orphan_objects_job(
                grace_period_seconds=3600,
                dry_run=True,
                settings=gc_cfg,
                storage_client=storage,
            ),
        )
        await asyncio.wait_for(gc_entered.wait(), timeout=5.0)
        # 第二并发实例必须立即被 (1802, 3) 跳过，不阻塞也不重复执行
        gc_res_2 = await ingest_tasks_mod._reconcile_orphan_objects_job(
            grace_period_seconds=3600,
            dry_run=True,
            settings=gc_cfg,
            storage_client=storage,
        )
        assert gc_res_2 == {"status": "skipped_locked"}
        assert gc_calls["count"] == 1

        gc_release.set()
        gc_res_1 = await asyncio.wait_for(gc_task_1, timeout=5.0)
        assert gc_res_1 == {"status": "ok", "cleaned": 0}

        # 第一实例结束并释放锁+关闭直连后，第三实例可立即获锁执行
        gc_res_3 = await ingest_tasks_mod._reconcile_orphan_objects_job(
            grace_period_seconds=3600,
            dry_run=True,
            settings=gc_cfg,
            storage_client=storage,
        )
        assert gc_res_3 == {"status": "ok", "cleaned": 0}
        assert gc_calls["count"] == 2

        # 验证直连崩溃断连后 PG 内核自动释放 (1802, 3)
        raw_dsn = ingest_tasks_mod._to_asyncpg_dsn(gc_cfg.database_url)
        assert raw_dsn is not None
        raw_conn = await asyncpg.connect(raw_dsn, timeout=5.0)
        try:
            assert bool(await raw_conn.fetchval("SELECT pg_try_advisory_lock(1802, 3)")) is True
            gc_res_blocked = await ingest_tasks_mod._reconcile_orphan_objects_job(
                grace_period_seconds=3600,
                dry_run=True,
                settings=gc_cfg,
                storage_client=storage,
            )
            assert gc_res_blocked == {"status": "skipped_locked"}
        finally:
            await raw_conn.close()
        gc_res_after_close = await ingest_tasks_mod._reconcile_orphan_objects_job(
            grace_period_seconds=3600,
            dry_run=True,
            settings=gc_cfg,
            storage_client=storage,
        )
        assert gc_res_after_close == {"status": "ok", "cleaned": 0}

        # 3) 真 PG19 回填页首 _lock_claim(acquire_capacity_lock=True) 等锁跨 TTL 拒绝续租复活
        async with session_factory() as db:
            pg_epoch = float(await db.scalar(sa_text("SELECT EXTRACT(EPOCH FROM clock_timestamp())")) or 0.0)
            now_sh = normalize_clock_time(default_clock())
            bf_claim = generate_uuid7()
            binding = KbBinding(
                tenant_id="tenant-pr33-bf-lock",
                kb_id=f"kb-bf-{generate_uuid7()[:8]}",
                active_release_code="rel-v1",
                active_generation=1,
                backfill_generation=2,
                target_release_code="rel-v2",
                backfill_watermark_json={"status": "running", "claim": bf_claim, "lease_until": pg_epoch + 1.0},
                create_time=now_sh,
                update_time=now_sh,
                create_timestamp=int(pg_epoch),
                update_timestamp=int(pg_epoch),
                is_deleted=0,
                status=1,
            )
            db.add(binding)
            await db.commit()
            binding_id = int(binding.id)

        bf_started = asyncio.Event()

        async def _delayed_bf_lock() -> Any:
            async with session_factory() as s_bf:
                bf_started.set()
                return await _lock_claim(s_bf, binding_id, bf_claim, acquire_capacity_lock=True)

        async with session_factory() as s_hold2:
            await s_hold2.execute(sa_text("SELECT pg_advisory_xact_lock(1802, 1)"))
            bf_task = asyncio.create_task(_delayed_bf_lock())
            await bf_started.wait()
            await asyncio.sleep(1.3)
            await s_hold2.commit()

        with pytest.raises(CustomException, match="回填认领已失效"):
            await bf_task

    try:
        asyncio.run(_run())
    finally:
        asyncio.run(engine.dispose())


def test_pr33_real_pg_row_lock_wait_across_ttl_fences_renew_and_batch_settle(
    pr06_infra: tuple[BaseConfig, RustFSClient],
) -> None:
    """PR33 Codex P1-01/P1-02 真实 PG19 回归：仅持目标行锁（不持 (1802, 1)）跨 TTL 时，续租与同令牌批结算均被围栏拦截。"""
    from app.services.publication.mutations import settle_ingest_dispatch_claims_batch

    _, storage = pr06_infra
    engine, session_factory = _make_pg_session_factory(PG_TEST_DB)

    async def _run() -> None:
        # 清理前序非终态数据，避免干扰本用例精确认领
        async with session_factory() as db:
            await db.execute(
                update(KbIngestRun)
                .where(KbIngestRun.run_status.in_((IngestRunStatus.QUEUED.value, IngestRunStatus.RUNNING.value)))
                .values(run_status=IngestRunStatus.CANCELLED.value, lease_expires_at=None),
            )
            await db.execute(
                update(KbOutboxEvent)
                .where(KbOutboxEvent.target_status.in_((OutboxTargetStatus.PENDING.value, OutboxTargetStatus.IN_FLIGHT.value)))
                .values(target_status=OutboxTargetStatus.DELIVERED.value, locked_until=None),
            )
            await db.commit()

        # 1) P1-01: renew_lease_and_progress 等 KbIngestRun 行锁跨 TTL（Session A 仅持目标行锁，不持 (1802, 1)）
        _, run_uid, _ = await _seed_raw_and_accept(
            session_factory,
            storage,
            tenant_id="tenant-pr33-rowlock",
            kb_id="kb-pr33-rowlock",
            client_doc_id="doc-renew-rowlock",
            title="renew-rowlock.md",
            mime_type="text/markdown",
            raw_bytes=b"# Renew Row Lock\n\nRow-lock TTL fence.\n",
        )
        async with session_factory() as db:
            claimed = await claim_run(
                db,
                tenant_id="tenant-pr33-rowlock",
                kb_id="kb-pr33-rowlock",
                run_uid=run_uid,
                worker_owner="worker@rowlock-1",
                lease_ttl_seconds=1,
                auto_commit=True,
            )
        assert claimed.applied is True
        assert claimed.data is not None
        run_epoch = int(claimed.data.run_epoch)

        async with session_factory() as db:
            before_run = (await db.execute(select(KbIngestRun).where(KbIngestRun.run_uid == run_uid))).scalar_one()
            orig_lease = before_run.lease_expires_at
            orig_hb = before_run.heartbeat_time
            orig_stage = before_run.current_stage
            orig_cp = before_run.checkpoint_json

        renew_started = asyncio.Event()

        async def _session_b_renew() -> Any:
            async with session_factory() as s_b:
                renew_started.set()
                return await renew_lease_and_progress(
                    s_b,
                    tenant_id="tenant-pr33-rowlock",
                    kb_id="kb-pr33-rowlock",
                    run_uid=run_uid,
                    worker_owner="worker@rowlock-1",
                    expected_epoch=run_epoch,
                    lease_ttl_seconds=60,
                    current_stage="parsing",
                    progress_pct=55,
                    auto_commit=True,
                )

        async with session_factory() as s_a:
            await s_a.execute(
                select(KbIngestRun.id).where(KbIngestRun.run_uid == run_uid).with_for_update(),
            )
            renew_task = asyncio.create_task(_session_b_renew())
            await renew_started.wait()
            await asyncio.sleep(1.5)
            await s_a.commit()

        renew_res = await renew_task
        assert renew_res.applied is False
        assert renew_res.conflict_kind == TransitionConflictKind.STALE_EPOCH_FENCED

        async with session_factory() as db:
            after_run = (await db.execute(select(KbIngestRun).where(KbIngestRun.run_uid == run_uid))).scalar_one()
            assert after_run.lease_expires_at == orig_lease
            assert after_run.heartbeat_time == orig_hb
            assert after_run.current_stage == orig_stage
            assert after_run.checkpoint_json == orig_cp

        # 2) P1-02: settle_ingest_dispatch_claims_batch 等 KbOutboxEvent 行锁跨 TTL（同 token 成功/失败回执均拒收，同批合法项正常结算）
        _, run_valid, _ = await _seed_raw_and_accept(
            session_factory,
            storage,
            tenant_id="tenant-pr33-rowlock",
            kb_id="kb-pr33-rowlock",
            client_doc_id="doc-settle-valid",
            title="settle-valid.md",
            mime_type="text/markdown",
            raw_bytes=b"# Settle Valid Peer\n\nStill within TTL.\n",
        )
        async with session_factory() as db:
            valid_claims, _, _, _ = await claim_pending_ingest_outbox_unified(
                db,
                total_slots=16,
                reserved_p1_slots=1,
                batch_size=10,
                lease_seconds=30,
            )
        claim_valid = next(c for c in valid_claims if c.run_uid == run_valid)

        _, run_ok_late, _ = await _seed_raw_and_accept(
            session_factory,
            storage,
            tenant_id="tenant-pr33-rowlock",
            kb_id="kb-pr33-rowlock",
            client_doc_id="doc-settle-ok-late",
            title="settle-ok-late.md",
            mime_type="text/markdown",
            raw_bytes=b"# Settle Ok Late\n\nExpires under row lock.\n",
        )
        _, run_fail_late, _ = await _seed_raw_and_accept(
            session_factory,
            storage,
            tenant_id="tenant-pr33-rowlock",
            kb_id="kb-pr33-rowlock",
            client_doc_id="doc-settle-fail-late",
            title="settle-fail-late.md",
            mime_type="text/markdown",
            raw_bytes=b"# Settle Fail Late\n\nExpires under row lock.\n",
        )
        async with session_factory() as db:
            late_claims, _, _, _ = await claim_pending_ingest_outbox_unified(
                db,
                total_slots=16,
                reserved_p1_slots=1,
                batch_size=10,
                lease_seconds=1,
            )
        claim_ok_late = next(c for c in late_claims if c.run_uid == run_ok_late)
        claim_fail_late = next(c for c in late_claims if c.run_uid == run_fail_late)
        locked_ids = sorted([int(claim_ok_late.event_id), int(claim_fail_late.event_id)])

        settle_started = asyncio.Event()

        async def _session_b_settle() -> set[int]:
            async with session_factory() as s_b:
                settle_started.set()
                return await settle_ingest_dispatch_claims_batch(
                    s_b,
                    settlements=[
                        (claim_ok_late, None),
                        (claim_fail_late, "late broker failure"),
                        (claim_valid, None),
                    ],
                )

        async with session_factory() as s_a:
            await s_a.execute(
                select(KbOutboxEvent.id).where(KbOutboxEvent.id.in_(locked_ids)).order_by(KbOutboxEvent.id.asc()).with_for_update(),
            )
            settle_task = asyncio.create_task(_session_b_settle())
            await settle_started.wait()
            await asyncio.sleep(1.5)
            await s_a.commit()

        settled_ids = await settle_task
        assert settled_ids == {int(claim_valid.event_id)}

        async with session_factory() as db:
            ev_ok = await db.get(KbOutboxEvent, claim_ok_late.event_id)
            ev_fail = await db.get(KbOutboxEvent, claim_fail_late.event_id)
            ev_peer = await db.get(KbOutboxEvent, claim_valid.event_id)
            assert ev_ok is not None
            assert ev_fail is not None
            assert ev_peer is not None
            assert ev_ok.target_status == OutboxTargetStatus.IN_FLIGHT.value
            assert ev_ok.dispatch_token == claim_ok_late.dispatch_token
            assert ev_ok.retry_count == 0
            assert ev_ok.done_mask == 0
            assert ev_fail.target_status == OutboxTargetStatus.IN_FLIGHT.value
            assert ev_fail.dispatch_token == claim_fail_late.dispatch_token
            assert ev_fail.retry_count == 0
            assert ev_fail.done_mask == 0
            assert ev_peer.target_status == OutboxTargetStatus.DELIVERED.value
            assert ev_peer.done_mask == 1

    try:
        asyncio.run(_run())
    finally:
        asyncio.run(engine.dispose())
