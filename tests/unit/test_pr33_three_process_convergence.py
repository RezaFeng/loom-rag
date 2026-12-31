# -*- coding: utf-8 -*-
# @Time    : 2026-12-31 12:15:00
# @Author  : yangyuexiong
# @File    : test_pr33_three_process_convergence.py
"""PR33 单元测试：控制面零解析导入与低内存、Guard-Channel 统一准入、P2 防饥饿、周期调度与切换零残留。"""

from __future__ import annotations

import asyncio
import json
import subprocess
import sys
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
import yaml
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.core.config import BaseConfig
from app.core.enums import (
    DocumentIngestStatus,
    DocumentLifecycleStatus,
    IngestRunStatus,
    OutboxEventType,
    OutboxTargetStatus,
    QoSPriority,
)
from app.db import session as db_session
from app.models.base import Base, shanghai_now
from app.models.document import KbDocument, KbIngestRun
from app.models.outbox import KbOutboxEvent
from app.models.release import KbBinding
from app.services.publication.mutations import (
    claim_pending_ingest_outbox_unified,
    get_ingest_slot_occupancy,
)
from app.tasks import celery_app as celery_module
from app.tasks import pg_dispatcher as pg_dispatcher_mod
from app.utils.uuid_tools import generate_uuid7

REPO_ROOT = Path(__file__).resolve().parents[2]


class _FakeRedis:
    """支持 NX/EX/PX/EXISTS/GET/DELETE 的内存 Redis 替身，用于验证周期调度多副本防重与重启持久性。"""

    def __init__(self) -> None:
        self._store: dict[str, tuple[str, float | None]] = {}
        self.now_epoch: float = 1_700_000_000.0

    def _evict_expired(self) -> None:
        expired = [k for k, (_, exp) in self._store.items() if exp is not None and exp <= self.now_epoch]
        for k in expired:
            self._store.pop(k, None)

    async def exists(self, key: str) -> int:
        self._evict_expired()
        return 1 if key in self._store else 0

    async def get(self, key: str) -> str | None:
        self._evict_expired()
        entry = self._store.get(key)
        return entry[0] if entry is not None else None

    async def set(
        self,
        key: str,
        value: str,
        *,
        nx: bool = False,
        ex: int | None = None,
        px: int | None = None,
    ) -> bool:
        self._evict_expired()
        if nx and key in self._store:
            return False
        exp: float | None = None
        if px is not None:
            exp = self.now_epoch + px / 1000.0
        elif ex is not None:
            exp = self.now_epoch + float(ex)
        self._store[key] = (str(value), exp)
        return True

    async def delete(self, key: str) -> int:
        self._evict_expired()
        return 1 if self._store.pop(key, None) is not None else 0


async def _make_sqlite_session_factory(tmp_path: Path, name: str) -> tuple[Any, async_sessionmaker[AsyncSession]]:
    db_file = tmp_path / f"{name}.db"
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_file}", future=True)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    return engine, factory


async def _seed_ingest_run_and_outbox(
    db: AsyncSession,
    *,
    tenant_id: str,
    priority: QoSPriority,
    run_status: IngestRunStatus = IngestRunStatus.QUEUED,
    outbox_status: OutboxTargetStatus = OutboxTargetStatus.PENDING,
    lease_expires_at: Any = None,
    locked_until: Any = None,
    created_at: Any = None,
) -> tuple[str, int]:
    now = created_at or shanghai_now(naive=True)
    now_ts = int(now.timestamp())
    doc_uid = generate_uuid7()
    run_uid = generate_uuid7()
    db.add(
        KbDocument(
            doc_uid=doc_uid,
            tenant_id=tenant_id,
            kb_id="kb-pr33",
            client_doc_id=f"client-{doc_uid}",
            title=f"doc-{doc_uid}.md",
            mime_type="text/markdown",
            doc_sha256="a" * 64,
            latest_version=1,
            lifecycle_status=DocumentLifecycleStatus.ACTIVE.value,
            ingest_status=DocumentIngestStatus.QUEUED.value,
            raw_object_key=f"raw/aa/{doc_uid}",
            create_time=now,
            update_time=now,
            create_timestamp=now_ts,
            update_timestamp=now_ts,
            is_deleted=0,
            status=1,
        ),
    )
    db.add(
        KbIngestRun(
            run_uid=run_uid,
            tenant_id=tenant_id,
            kb_id="kb-pr33",
            doc_uid=doc_uid,
            doc_version=1,
            generation=1,
            release_code="rel-default",
            plan_digest="p" * 64,
            priority=priority.value,
            batch_uid=f"batch-{doc_uid}" if priority == QoSPriority.P2_BULK else None,
            run_epoch=1 if run_status == IngestRunStatus.RUNNING else 0,
            run_status=run_status.value,
            current_stage="parsing" if run_status == IngestRunStatus.RUNNING else "queued",
            worker_owner="worker@test-1" if run_status == IngestRunStatus.RUNNING else None,
            lease_expires_at=lease_expires_at,
            revision=1,
            create_time=now,
            update_time=now,
            create_timestamp=now_ts,
            update_timestamp=now_ts,
            is_deleted=0,
            status=1,
        ),
    )
    ev = KbOutboxEvent(
        tenant_id=tenant_id,
        kb_id="kb-pr33",
        doc_uid=doc_uid,
        doc_version=1,
        build_uid=None,
        dispatch_run_uid=run_uid,
        event_type=OutboxEventType.DISPATCH_INGEST.value,
        dedup_key=f"dispatch:{run_uid}",
        payload_json={"run_uid": run_uid},
        target_mask=1,
        done_mask=1 if outbox_status == OutboxTargetStatus.DELIVERED else 0,
        target_status=outbox_status.value,
        locked_until=locked_until,
        retry_count=0,
        create_time=now,
        update_time=now,
        create_timestamp=now_ts,
        update_timestamp=now_ts,
        is_deleted=0,
        status=1,
    )
    db.add(ev)
    await db.flush()
    return run_uid, int(ev.id)


def test_pr33_ac01_pg_dispatcher_isolated_subprocess_import_and_low_rss() -> None:
    """PR33-AC01: 独立子进程导入 app.tasks.pg_dispatcher 不得拉起任何解析/向量重型依赖，且 VmRSS < 150 MiB。"""
    probe_script = (
        "import json, sys\n"
        "import app.tasks.pg_dispatcher\n"
        "rss_kb = next(int(line.split()[1]) for line in open('/proc/self/status') if line.startswith('VmRSS:'))\n"
        "forbidden = [\n"
        "    'app.tasks.ingest_tasks',\n"
        "    'app.services.ingestion.worker_runner',\n"
        "    'haystack',\n"
        "    'polars',\n"
        "    'numpy',\n"
        "    'app.documents.decoders',\n"
        "    'qdrant_client',\n"
        "    'pdfplumber',\n"
        "    'pypdfium2',\n"
        "    'office_oxide',\n"
        "]\n"
        "present = [m for m in forbidden if any(k == m or k.startswith(m + '.') for k in sys.modules)]\n"
        "print(json.dumps({'rss_mib': round(rss_kb / 1024.0, 2), 'present': present}))\n"
    )
    proc = subprocess.run(  # noqa: S603
        [sys.executable, "-c", probe_script],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        check=True,
        timeout=30,
    )
    payload = json.loads(proc.stdout.strip().splitlines()[-1])
    assert payload["present"] == [], f"pg_dispatcher 顶层导入污染了重型模块: {payload['present']}"
    assert payload["rss_mib"] < 150.0, f"pg_dispatcher 导入期 VmRSS 过高: {payload['rss_mib']} MiB"


def test_pr33_ac02_guard_channel_slot_math_running_accounting_and_clamp(tmp_path: Path) -> None:
    """PR33-AC02: 验证 Guard-Channel 槽位数学（C=4,R=1 纯 P1 突发 4/4、纯 P2 上限 3/4、RUNNING 占槽、过期不死锁与 C=1 钳制）。"""

    async def _run() -> None:
        now = shanghai_now(naive=True)

        # Case A: 纯 P1 突发（8 个 P1，0 个 P2）在 C=4, R=1 下应吃满全部 4 槽（100%）
        eng_a, fac_a = await _make_sqlite_session_factory(tmp_path, "guard_p1_burst")
        try:
            async with fac_a() as db:
                for i in range(8):
                    await _seed_ingest_run_and_outbox(db, tenant_id=f"t-{i % 2}", priority=QoSPriority.P1_FASTTRACK, created_at=now)
                await db.commit()
            async with fac_a() as db:
                claimed, act_p1, act_p2 = await claim_pending_ingest_outbox_unified(
                    db,
                    total_slots=4,
                    reserved_p1_slots=1,
                    clock=lambda: now,
                )
            assert len(claimed) == 4
            assert all(ev.priority == QoSPriority.P1_FASTTRACK for ev in claimed)
            assert (act_p1, act_p2) == (4, 0)
        finally:
            await eng_a.dispose()

        # Case B: 纯 P2 洪峰（8 个 P2）最多认领 C-R=3 槽，随后新到 P1 立即命中第 4 个 Guard-Channel 预留槽
        eng_b, fac_b = await _make_sqlite_session_factory(tmp_path, "guard_p2_cap")
        try:
            async with fac_b() as db:
                for i in range(8):
                    await _seed_ingest_run_and_outbox(db, tenant_id=f"tb-{i % 2}", priority=QoSPriority.P2_BULK, created_at=now)
                await db.commit()
            async with fac_b() as db:
                claimed_p2, act_p1, act_p2 = await claim_pending_ingest_outbox_unified(
                    db,
                    total_slots=4,
                    reserved_p1_slots=1,
                    clock=lambda: now,
                )
            assert len(claimed_p2) == 3
            assert all(ev.priority == QoSPriority.P2_BULK for ev in claimed_p2)
            assert (act_p1, act_p2) == (0, 3)

            # 即使此时再跑一次派发，无 P1 时也不得把第 4 槽让给 P2
            async with fac_b() as db:
                claimed_again, _, act_p2_again = await claim_pending_ingest_outbox_unified(
                    db,
                    total_slots=4,
                    reserved_p1_slots=1,
                    clock=lambda: now,
                )
            assert claimed_again == []
            assert act_p2_again == 3

            # 新到 1 个 P1 立即抢占第 4 预留槽
            async with fac_b() as db:
                p1_uid, _ = await _seed_ingest_run_and_outbox(db, tenant_id="t-fast", priority=QoSPriority.P1_FASTTRACK, created_at=now)
                await db.commit()
            async with fac_b() as db:
                claimed_p1, act_p1_end, act_p2_end = await claim_pending_ingest_outbox_unified(
                    db,
                    total_slots=4,
                    reserved_p1_slots=1,
                    clock=lambda: now,
                )
            assert [ev.run_uid for ev in claimed_p1] == [p1_uid]
            assert (act_p1_end, act_p2_end) == (1, 3)
        finally:
            await eng_b.dispose()

        # Case C: 未过期 RUNNING 真实占槽；已过期 RUNNING 租约不得造成槽位死锁
        eng_c, fac_c = await _make_sqlite_session_factory(tmp_path, "guard_running")
        try:
            async with fac_c() as db:
                # 2 个未过期 RUNNING P2 + 1 个已过期 RUNNING P2 + 3 个待派发 P2
                await _seed_ingest_run_and_outbox(
                    db,
                    tenant_id="tc",
                    priority=QoSPriority.P2_BULK,
                    run_status=IngestRunStatus.RUNNING,
                    outbox_status=OutboxTargetStatus.DELIVERED,
                    lease_expires_at=now + timedelta(seconds=60),
                    created_at=now,
                )
                await _seed_ingest_run_and_outbox(
                    db,
                    tenant_id="tc",
                    priority=QoSPriority.P2_BULK,
                    run_status=IngestRunStatus.RUNNING,
                    outbox_status=OutboxTargetStatus.DELIVERED,
                    lease_expires_at=now + timedelta(seconds=60),
                    created_at=now,
                )
                await _seed_ingest_run_and_outbox(
                    db,
                    tenant_id="tc",
                    priority=QoSPriority.P2_BULK,
                    run_status=IngestRunStatus.RUNNING,
                    outbox_status=OutboxTargetStatus.DELIVERED,
                    lease_expires_at=now - timedelta(seconds=5),
                    created_at=now,
                )
                for _ in range(3):
                    await _seed_ingest_run_and_outbox(db, tenant_id="tc", priority=QoSPriority.P2_BULK, created_at=now)
                await db.commit()
            async with fac_c() as db:
                occ_p1, occ_p2 = await get_ingest_slot_occupancy(db, clock=lambda: now)
                assert (occ_p1, occ_p2) == (0, 2)
                claimed_c, _, act_p2_c = await claim_pending_ingest_outbox_unified(
                    db,
                    total_slots=4,
                    reserved_p1_slots=1,
                    clock=lambda: now,
                )
            # 有效占用 2 + 新认领 1 == C-R(3)，过期租约不占槽
            assert len(claimed_c) == 1
            assert act_p2_c == 3
        finally:
            await eng_c.dispose()

        # Case D: C=1, R=1 安全钳制 -> effective_R=0, max_p2=1，防止单槽部署下 P2 永久死锁
        eng_d, fac_d = await _make_sqlite_session_factory(tmp_path, "guard_clamp")
        try:
            async with fac_d() as db:
                p2_uid, _ = await _seed_ingest_run_and_outbox(db, tenant_id="td", priority=QoSPriority.P2_BULK, created_at=now)
                await db.commit()
            async with fac_d() as db:
                claimed_d, act_p1_d, act_p2_d = await claim_pending_ingest_outbox_unified(
                    db,
                    total_slots=1,
                    reserved_p1_slots=1,
                    clock=lambda: now,
                )
            assert [ev.run_uid for ev in claimed_d] == [p2_uid]
            assert (act_p1_d, act_p2_d) == (0, 1)
        finally:
            await eng_d.dispose()

    asyncio.run(_run())


def test_pr33_ac03_p2_anti_starvation_aging_under_continuous_p1_flood(tmp_path: Path) -> None:
    """PR33-AC03: 连续 P1 洪峰导致 active_p2 == 0 且 P2 等待超阈值时，老化 P2 优先获 1 共享槽且不侵占 P1 保留槽。"""

    async def _run() -> None:
        now = shanghai_now(naive=True)
        eng, fac = await _make_sqlite_session_factory(tmp_path, "anti_starve")
        try:
            async with fac() as db:
                # 3 个未过期 RUNNING P1（剩余 1 个空闲槽），active_p2 == 0
                for _ in range(3):
                    await _seed_ingest_run_and_outbox(
                        db,
                        tenant_id="tp1",
                        priority=QoSPriority.P1_FASTTRACK,
                        run_status=IngestRunStatus.RUNNING,
                        outbox_status=OutboxTargetStatus.DELIVERED,
                        lease_expires_at=now + timedelta(seconds=60),
                        created_at=now,
                    )
                # 新到 2 个 P1 + 1 个已等待 90 秒的老化 P2
                await _seed_ingest_run_and_outbox(db, tenant_id="tp1", priority=QoSPriority.P1_FASTTRACK, created_at=now)
                await _seed_ingest_run_and_outbox(db, tenant_id="tp1", priority=QoSPriority.P1_FASTTRACK, created_at=now)
                aged_p2_uid, _ = await _seed_ingest_run_and_outbox(
                    db,
                    tenant_id="tp2",
                    priority=QoSPriority.P2_BULK,
                    created_at=now - timedelta(seconds=90),
                )
                await db.commit()

            async with fac() as db:
                claimed, act_p1, act_p2 = await claim_pending_ingest_outbox_unified(
                    db,
                    total_slots=4,
                    reserved_p1_slots=1,
                    p2_starvation_age_seconds=60,
                    clock=lambda: now,
                )
            assert [ev.run_uid for ev in claimed] == [aged_p2_uid]
            assert (act_p1, act_p2) == (3, 1)
        finally:
            await eng.dispose()

    asyncio.run(_run())


def test_pr33_ac04_periodic_scheduler_backfill_orphan_restart_defer_and_rollback(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PR33-AC04: 验证 pg-dispatcher 周期调度（空闲不发回填、有目标发 1 次、重启不重发孤儿清理、满载有界退让、Broker 报错撤销锁）。"""

    async def _run() -> None:
        eng, fac = await _make_sqlite_session_factory(tmp_path, "periodic_sched")
        monkeypatch.setattr(db_session, "AsyncSessionLocal", fac)
        fake_redis = _FakeRedis()
        cfg = BaseConfig(
            ENV="test",
            REDIS_ENABLED=False,
            KB_INGEST_TOTAL_SLOTS=4,
            KB_INGEST_RESERVED_P1_SLOTS=1,
            KB_SCHEDULER_BACKFILL_INTERVAL_SECONDS=10.0,
            KB_SCHEDULER_ORPHAN_GC_INTERVAL_SECONDS=3600.0,
        )
        sent: list[tuple[str, str]] = []
        fail_next = {"flag": False}

        async def _spy_send(task_name: str, *, kwargs: dict[str, Any] | None = None, queue: str, expires: Any = None, headers: Any = None) -> str:
            del kwargs, expires, headers
            if fail_next["flag"]:
                raise ConnectionError("simulated broker down")
            sent.append((task_name, queue))
            return f"task-{len(sent)}"

        try:
            # 1. 空库无待回填绑定 -> 回填静默 idle_no_binding；孤儿清理首次到点投递 1 次
            res1 = await pg_dispatcher_mod.run_periodic_scheduler_tick(
                state={},
                settings=cfg,
                redis_client=fake_redis,
                send_task_fn=_spy_send,
                now_epoch=fake_redis.now_epoch,
            )
            assert res1["backfill"]["status"] == "idle_no_binding"
            assert res1["orphan_gc"]["status"] == "dispatched"
            assert sent == [(celery_module.BEAT_TASK_RECONCILE_ORPHAN_OBJECTS, celery_module.QUEUE_MAINTENANCE)]

            # 2. 模拟 pg-dispatcher 重启（全新空 state={}）或第二副本并发 tick -> Redis TTL 保护下绝不重复投递孤儿清理
            fake_redis.now_epoch += 60.0
            res2 = await pg_dispatcher_mod.run_periodic_scheduler_tick(
                state={},
                settings=cfg,
                redis_client=fake_redis,
                send_task_fn=_spy_send,
                now_epoch=fake_redis.now_epoch,
            )
            assert res2["orphan_gc"]["status"] == "cooldown"
            assert len(sent) == 1

            # 3. 写入可认领回填绑定 + 模拟 Broker 首次抛错 -> 必须回滚 Redis 锁且下一次立刻重试成功
            now = shanghai_now(naive=True)
            async with fac() as db:
                db.add(
                    KbBinding(
                        tenant_id="t-bf",
                        kb_id="kb-bf",
                        active_release_code="rel-v1",
                        active_generation=1,
                        backfill_generation=2,
                        backfill_watermark_json={"status": "queued", "retry_at": 0},
                        create_time=now,
                        update_time=now,
                        create_timestamp=int(now.timestamp()),
                        update_timestamp=int(now.timestamp()),
                        is_deleted=0,
                        status=1,
                    ),
                )
                await db.commit()

            fail_next["flag"] = True
            res_fail = await pg_dispatcher_mod.run_periodic_scheduler_tick(
                state={},
                settings=cfg,
                redis_client=fake_redis,
                send_task_fn=_spy_send,
                now_epoch=fake_redis.now_epoch,
            )
            assert res_fail["backfill"]["status"] == "dispatch_failed"
            assert await fake_redis.exists(pg_dispatcher_mod.REDIS_PERIODIC_BACKFILL_KEY) == 0

            fail_next["flag"] = False
            res_retry = await pg_dispatcher_mod.run_periodic_scheduler_tick(
                state={},
                settings=cfg,
                redis_client=fake_redis,
                send_task_fn=_spy_send,
                now_epoch=fake_redis.now_epoch,
            )
            assert res_retry["backfill"]["status"] == "dispatched"
            assert sent[-1] == (celery_module.TASK_BACKFILL, celery_module.QUEUE_P2_BULK)

            # 4. 4 个活跃任务打满池子 + 孤儿清理 TTL 到期 -> 先短暂退让 deferred_pool_busy，超过 max_orphan_defer_seconds 后保底投递
            async with fac() as db:
                for _ in range(4):
                    await _seed_ingest_run_and_outbox(
                        db,
                        tenant_id="t-busy",
                        priority=QoSPriority.P1_FASTTRACK,
                        run_status=IngestRunStatus.RUNNING,
                        outbox_status=OutboxTargetStatus.DELIVERED,
                        lease_expires_at=now + timedelta(seconds=3600),
                        created_at=now,
                    )
                await db.commit()

            fake_redis.now_epoch += 3601.0
            res_defer = await pg_dispatcher_mod.run_periodic_scheduler_tick(
                state={},
                settings=cfg,
                redis_client=fake_redis,
                send_task_fn=_spy_send,
                max_orphan_defer_seconds=300.0,
                now_epoch=fake_redis.now_epoch,
            )
            assert res_defer["backfill"]["status"] == "deferred_pool_busy"
            assert res_defer["orphan_gc"]["status"] == "deferred_pool_busy"

            fake_redis.now_epoch += 305.0
            res_force = await pg_dispatcher_mod.run_periodic_scheduler_tick(
                state={},
                settings=cfg,
                redis_client=fake_redis,
                send_task_fn=_spy_send,
                max_orphan_defer_seconds=300.0,
                now_epoch=fake_redis.now_epoch,
            )
            assert res_force["orphan_gc"]["status"] == "dispatched_after_defer"
            assert sent[-1] == (celery_module.BEAT_TASK_RECONCILE_ORPHAN_OBJECTS, celery_module.QUEUE_MAINTENANCE)

            # 验证 DB 未被任何意外写坏
            async with fac() as db:
                runs = list((await db.execute(select(KbIngestRun))).scalars().all())
                assert len(runs) == 4
        finally:
            await eng.dispose()

    asyncio.run(_run())


def test_pr33_ac07_compose_and_config_zero_legacy_cutover() -> None:
    """PR33-AC07: 验证 Compose、.env.compose.example 与配置类彻底退役旧四服务与旧配置项。"""
    compose = yaml.safe_load((REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    dev_compose = yaml.safe_load((REPO_ROOT / "docker-compose.dev.yml").read_text(encoding="utf-8"))

    assert set(compose["services"].keys()) == {
        "postgres",
        "redis",
        "rustfs",
        "qdrant",
        "init",
        "api",
        "worker",
        "pg-dispatcher",
    }
    assert set(dev_compose["services"].keys()) == {"init", "api", "worker", "pg-dispatcher"}

    cfg = BaseConfig()
    assert not hasattr(cfg, "KB_DISPATCH_P1_IN_FLIGHT")
    assert not hasattr(cfg, "KB_DISPATCH_P2_IN_FLIGHT")
    assert cfg.KB_INGEST_TOTAL_SLOTS == 4
    assert cfg.KB_INGEST_RESERVED_P1_SLOTS == 1
    assert cfg.KB_INGEST_P2_STARVATION_AGE_SECONDS == 60

    env_example = (REPO_ROOT / ".env.compose.example").read_text(encoding="utf-8")
    for retired_var in ("CELERY_P1_AUTOSCALE", "CELERY_P2_AUTOSCALE", "KB_DISPATCH_P1_IN_FLIGHT", "KB_DISPATCH_P2_IN_FLIGHT"):
        assert retired_var not in env_example
        assert retired_var not in (REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8")
