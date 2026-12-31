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

    async def eval(self, script: str, numkeys: int, *args: Any) -> int:
        self._evict_expired()
        assert numkeys == 1
        key = str(args[0])
        if "DEL" in script:
            expected = str(args[1])
            entry = self._store.get(key)
            if entry is not None and entry[0] == expected:
                self._store.pop(key, None)
                return 1
            return 0
        if "PSETEX" in script:
            expected = str(args[1])
            ttl_ms = int(args[2])
            new_val = str(args[3])
            entry = self._store.get(key)
            if entry is None or entry[0] == expected:
                self._store[key] = (new_val, self.now_epoch + ttl_ms / 1000.0)
                return 1
            return 0
        raise NotImplementedError(f"Unsupported Lua in _FakeRedis: {script}")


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
        cfg = BaseConfig(
            ENV="test",
            REDIS_ENABLED=False,
            KB_INGEST_TOTAL_SLOTS=4,
            KB_INGEST_RESERVED_P1_SLOTS=1,
            KB_SCHEDULER_BACKFILL_INTERVAL_SECONDS=10.0,
            KB_SCHEDULER_ORPHAN_GC_INTERVAL_SECONDS=3600.0,
        )
        sent: list[tuple[str, str, dict[str, Any]]] = []
        fail_next = {"flag": False}

        async def _spy_send(task_name: str, *, kwargs: dict[str, Any] | None = None, queue: str, expires: Any = None, headers: Any = None) -> str:
            del expires, headers
            if fail_next["flag"]:
                raise ConnectionError("simulated broker down")
            sent.append((task_name, queue, dict(kwargs or {})))
            return f"task-{len(sent)}"

        epoch_now = 1_700_000_000.0
        try:
            # 1. 空库无待回填绑定 -> 回填静默 idle_no_binding；孤儿清理首次到点投递 1 次
            res1 = await pg_dispatcher_mod.run_periodic_scheduler_tick(
                settings=cfg,
                send_task_fn=_spy_send,
                now_epoch=epoch_now,
            )
            assert res1["backfill"]["status"] == "idle_no_binding"
            assert res1["orphan_gc"]["status"] == "dispatched"
            assert [(t, q) for t, q, _ in sent] == [(celery_module.BEAT_TASK_RECONCILE_ORPHAN_OBJECTS, celery_module.QUEUE_MAINTENANCE)]

            # Worker 兑换一次性 exec 凭证并释放第一次孤儿清理占用的槽位租约
            from app.services.publication.mutations import (
                _epoch_to_shanghai_naive,
                claim_side_task_execution_lease,
                release_side_task_lease,
            )

            t1_naive = _epoch_to_shanghai_naive(epoch_now + 1.0)
            async with fac() as db:
                gc_exec_tok = await claim_side_task_execution_lease(
                    db,
                    **sent[-1][2],
                    expected_task_name=celery_module.BEAT_TASK_RECONCILE_ORPHAN_OBJECTS,
                    clock=lambda: t1_naive,
                )
                assert gc_exec_tok is not None
                assert await release_side_task_lease(db, lease_key=sent[-1][2]["lease_key"], dispatch_token=gc_exec_tok, clock=lambda: t1_naive) is True

            # 2. 模拟 pg-dispatcher 重启或第二副本并发 tick -> PG 单权威冷却下绝不重复投递孤儿清理
            epoch_now += 60.0
            res2 = await pg_dispatcher_mod.run_periodic_scheduler_tick(
                settings=cfg,
                send_task_fn=_spy_send,
                now_epoch=epoch_now,
            )
            assert res2["orphan_gc"]["status"] == "cooldown"
            assert len(sent) == 1

            # 3. 写入可认领回填绑定 + 模拟 Broker 首次抛错 -> 必须回滚 PG 周期锁与槽位租约，下一次立刻重试成功并透传 binding_id/dispatch_token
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
                settings=cfg,
                send_task_fn=_spy_send,
                now_epoch=epoch_now,
            )
            assert res_fail["backfill"]["status"] == "dispatch_failed"

            fail_next["flag"] = False
            res_retry = await pg_dispatcher_mod.run_periodic_scheduler_tick(
                settings=cfg,
                send_task_fn=_spy_send,
                now_epoch=epoch_now,
            )
            assert res_retry["backfill"]["status"] == "dispatched"
            assert (sent[-1][0], sent[-1][1]) == (celery_module.TASK_BACKFILL, celery_module.QUEUE_P2_BULK)
            assert isinstance(sent[-1][2].get("binding_id"), int)
            assert bool(sent[-1][2].get("dispatch_token"))

            # 4. 4 个活跃任务打满池子 + 孤儿清理冷却到期 -> 退让满 300s 仍严格遵守 N1+N2 <= C 不超发；释放 1 槽后立即可借用空闲 P1 槽投递
            epoch_now += 3601.0
            tick_now = _epoch_to_shanghai_naive(epoch_now)
            seeded_runs: list[str] = []
            async with fac() as db:
                # 3 个 P2 占满共享 P2 槽 + 1 个 P1 占满保留槽（共 4/4）
                for idx in range(4):
                    prio = QoSPriority.P1_FASTTRACK if idx == 0 else QoSPriority.P2_BULK
                    uid, _ = await _seed_ingest_run_and_outbox(
                        db,
                        tenant_id="t-busy",
                        priority=prio,
                        run_status=IngestRunStatus.RUNNING,
                        outbox_status=OutboxTargetStatus.DELIVERED,
                        lease_expires_at=tick_now + timedelta(seconds=3600),
                        created_at=tick_now,
                    )
                    seeded_runs.append(uid)
                await db.commit()

            res_defer = await pg_dispatcher_mod.run_periodic_scheduler_tick(
                settings=cfg,
                send_task_fn=_spy_send,
                max_orphan_defer_seconds=300.0,
                now_epoch=epoch_now,
            )
            assert res_defer["backfill"]["status"] == "deferred_pool_busy"
            assert res_defer["orphan_gc"]["status"] == "deferred_pool_busy"

            # 满载 4/4 超时后仍绝不突破 N1+N2<=4（仅登记 PENDING 让入库派发让渡 1 槽）
            epoch_now += 305.0
            res_still_full = await pg_dispatcher_mod.run_periodic_scheduler_tick(
                settings=cfg,
                send_task_fn=_spy_send,
                max_orphan_defer_seconds=300.0,
                now_epoch=epoch_now,
            )
            assert res_still_full["orphan_gc"]["status"] == "deferred_pool_busy"
            assert res_still_full["active_p1"] + res_still_full["active_p2"] <= 4

            # 释放 1 个 P1 槽位（当前 3/4，P2 满额但总槽有空）-> 退让超时后的 orphan_gc 立即借用该空闲槽位（总占用 4/4）
            async with fac() as db:
                run_row = (await db.execute(select(KbIngestRun).where(KbIngestRun.run_uid == seeded_runs[0]))).scalar_one()
                run_row.run_status = IngestRunStatus.SUCCEEDED.value
                await db.commit()

            res_force = await pg_dispatcher_mod.run_periodic_scheduler_tick(
                settings=cfg,
                send_task_fn=_spy_send,
                max_orphan_defer_seconds=300.0,
                now_epoch=epoch_now + 1.0,
            )
            assert res_force["orphan_gc"]["status"] == "dispatched_after_defer"
            assert res_force["active_p1"] + res_force["active_p2"] <= 4
            assert (sent[-1][0], sent[-1][1]) == (celery_module.BEAT_TASK_RECONCILE_ORPHAN_OBJECTS, celery_module.QUEUE_MAINTENANCE)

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


def test_pr33_r2_p1_01_and_p2_04_outbox_delivery_zero_nameerror_and_lazy_runtime() -> None:
    """PR33 R2 (P1-01/P2-04): 验证启用 MODEL_GATEWAY/QDRANT 时纯 WEBHOOK_NOTIFY/STATUS_SWITCH 无 NameError 且不加载 qdrant/numpy。"""
    probe_script = (
        "import asyncio, json, sys, tempfile\n"
        "from pathlib import Path\n"
        "from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine\n"
        "from app.core.config import BaseConfig\n"
        "from app.core.enums import OutboxEventType, OutboxTargetStatus\n"
        "from app.core.transitions import default_clock\n"
        "from app.models.base import Base\n"
        "from app.models.outbox import KbOutboxEvent\n"
        "from app.services.publication.delivery import dispatch_single_outbox_event\n"
        "async def _run():\n"
        "    with tempfile.TemporaryDirectory() as td:\n"
        "        eng = create_async_engine(f'sqlite+aiosqlite:///{Path(td)/\"d.db\"}', future=True)\n"
        "        async with eng.begin() as c: await c.run_sync(Base.metadata.create_all)\n"
        "        fac = async_sessionmaker(eng, expire_on_commit=False)\n"
        "        now = default_clock()\n"
        "        cfg = BaseConfig(ENV='test', MODEL_GATEWAY_BASE_URL='http://127.0.0.1:9/v1', QDRANT_ENABLED=True, QDRANT_URL='http://127.0.0.1:6333')\n"
        "        async with fac() as db:\n"
        "            ev = KbOutboxEvent(\n"
        "                tenant_id='t1', kb_id='kb1', doc_uid='doc-1', doc_version=1,\n"
        "                dedup_key='status-switch-1', event_type=OutboxEventType.STATUS_SWITCH.value,\n"
        "                payload_json={'status': 'ACTIVE'}, target_mask=1, done_mask=0,\n"
        "                target_status=OutboxTargetStatus.PENDING.value, retry_count=0,\n"
        "                create_time=now, update_time=now, create_timestamp=int(now.timestamp()),\n"
        "                update_timestamp=int(now.timestamp()), is_deleted=0, status=1,\n"
        "            )\n"
        "            db.add(ev); await db.commit(); await db.refresh(ev)\n"
        "            res = await dispatch_single_outbox_event(db, ev, settings=cfg)\n"
        "        await eng.dispose()\n"
        "        return res\n"
        "res = asyncio.run(_run())\n"
        "mods = ('qdrant_client', 'numpy', 'app.integrations.qdrant', 'app.integrations.model_gateway')\n"
        "loaded = [m for m in mods if any(k == m or k.startswith(m + '.') for k in sys.modules)]\n"
        "print(json.dumps({'acked': res.get('acked'), 'loaded': loaded}))\n"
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
    assert payload["acked"] is True
    assert payload["loaded"] == [], f"STATUS_SWITCH 投递不应加载重型客户端: {payload['loaded']}"


def test_pr33_r2_p1_03_stale_broker_dispatch_token_fenced_and_fast_inflight_promoted(tmp_path: Path) -> None:
    """PR33 R2 (P1-03): 验证 IN_FLIGHT 过期后迟到消息无法绕过准入，而有效期内先到 Worker 可安全提升为 DELIVERED。"""
    from app.core.enums import TransitionConflictKind
    from app.services.ingestion.transitions import claim_run

    async def _run() -> None:
        eng, fac = await _make_sqlite_session_factory(tmp_path, "dispatch_fence")
        now = shanghai_now(naive=True)
        try:
            async with fac() as db:
                run_a, _ = await _seed_ingest_run_and_outbox(db, tenant_id="t1", priority=QoSPriority.P2_BULK, created_at=now)
                run_b, _ = await _seed_ingest_run_and_outbox(db, tenant_id="t1", priority=QoSPriority.P1_FASTTRACK, created_at=now + timedelta(seconds=1))
                await db.commit()

            # 1) C=1，派发 A 获得 token_a（IN_FLIGHT 租约 15s），模拟派发器崩溃未提交 DELIVERED
            async with fac() as db:
                claimed_a, _, _ = await claim_pending_ingest_outbox_unified(
                    db,
                    total_slots=1,
                    reserved_p1_slots=0,
                    lease_seconds=15,
                    clock=lambda: now + timedelta(seconds=2),
                )
            assert len(claimed_a) == 1
            tok_a = claimed_a[0].dispatch_token

            # 2) 16s 后 A 的 IN_FLIGHT 过期，高优 B 抢到唯一槽位（token_b）
            t_expired = now + timedelta(seconds=18)
            async with fac() as db:
                claimed_b, _, _ = await claim_pending_ingest_outbox_unified(
                    db,
                    total_slots=1,
                    reserved_p1_slots=0,
                    lease_seconds=15,
                    clock=lambda: t_expired,
                )
            assert len(claimed_b) == 1
            assert claimed_b[0].run_uid == run_b
            tok_b = claimed_b[0].dispatch_token

            # 3) 迟到消息 A 抵达 Worker -> 必须被 token_a 过期围栏拒绝，且回退为 PENDING 等待后续重排
            async with fac() as db:
                res_a = await claim_run(
                    db,
                    tenant_id="t1",
                    kb_id="kb-pr33",
                    run_uid=run_a,
                    worker_owner="worker@late",
                    expected_dispatch_token=tok_a,
                    clock=lambda: t_expired,
                    auto_commit=True,
                )
            assert res_a.applied is False
            assert res_a.conflict_kind == TransitionConflictKind.STALE_EPOCH_FENCED
            assert res_a.reason == "expired_or_revoked_dispatch_admission"

            # 4) 有效期内先到 Worker 消费 B（此时 B 仍为 IN_FLIGHT 未提交 DELIVERED）-> 认领成功并同步提升 outbox 为 DELIVERED
            async with fac() as db:
                res_b = await claim_run(
                    db,
                    tenant_id="t1",
                    kb_id="kb-pr33",
                    run_uid=run_b,
                    worker_owner="worker@fast",
                    expected_dispatch_token=tok_b,
                    clock=lambda: t_expired + timedelta(seconds=1),
                    auto_commit=True,
                )
            assert res_b.applied is True
            async with fac() as db:
                ev_b = (await db.execute(select(KbOutboxEvent).where(KbOutboxEvent.dispatch_run_uid == run_b))).scalar_one()
                assert ev_b.target_status == OutboxTargetStatus.DELIVERED.value
        finally:
            await eng.dispose()

    asyncio.run(_run())


def test_pr33_r2_p1_04_side_tasks_share_p2_budget_and_protect_p1_slot(tmp_path: Path) -> None:
    """PR33 R2 (P1-04): 验证回填与词库旁路任务共享 P2 容量（N2<=C-R），绝不侵占第 4 个 P1 保留槽。"""
    from app.services.publication.mutations import release_side_task_lease, try_acquire_side_task_lease
    from app.services.releases.backfill_lease import reserve_backfill_dispatch_slot

    async def _run() -> None:
        eng, fac = await _make_sqlite_session_factory(tmp_path, "side_budget")
        now = shanghai_now(naive=True)
        try:
            async with fac() as db:
                # 2 个活跃 P2 入库任务 + 1 个待派发 P2 + 1 个紧急 P1 + 1 个可回填绑定
                for _ in range(2):
                    await _seed_ingest_run_and_outbox(
                        db,
                        tenant_id="t1",
                        priority=QoSPriority.P2_BULK,
                        run_status=IngestRunStatus.RUNNING,
                        outbox_status=OutboxTargetStatus.DELIVERED,
                        lease_expires_at=now + timedelta(seconds=120),
                        created_at=now,
                    )
                await _seed_ingest_run_and_outbox(db, tenant_id="t1", priority=QoSPriority.P2_BULK, created_at=now)
                p1_uid, _ = await _seed_ingest_run_and_outbox(db, tenant_id="t1", priority=QoSPriority.P1_FASTTRACK, created_at=now)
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

            # 预留 1 个回填槽位 -> active_p2 升至 3（已达 C-R=3 上限）
            async with fac() as db:
                reserved, act_p1, act_p2 = await reserve_backfill_dispatch_slot(
                    db,
                    total_slots=4,
                    reserved_p1_slots=1,
                    dispatch_lease_seconds=30.0,
                    now_epoch=now.timestamp(),
                    clock=lambda: now,
                )
            assert reserved is not None
            assert (act_p1, act_p2) == (0, 3)

            # 词库旁路此时申请槽位被阻塞并入 PG 排队，不会挤占第 4 槽
            async with fac() as db:
                lex_tok, _, _ = await try_acquire_side_task_lease(
                    db,
                    lease_key="side_lease:lexicon:b-1",
                    task_name=celery_module.TASK_EXTRACT_LEXICON_CANDIDATES,
                    payload={"tenant_id": "t1", "kb_id": "kb1", "doc_uid": "d1", "build_uid": "b-1"},
                    total_slots=4,
                    reserved_p1_slots=1,
                    enqueue_if_busy=True,
                    clock=lambda: now,
                )
            assert lex_tok is None

            # 统一入库派发器此时只能放行第 4 槽给 P1，绝不能放行第 3 个 P2 入库任务
            async with fac() as db:
                claimed, act_p1, act_p2 = await claim_pending_ingest_outbox_unified(
                    db,
                    total_slots=4,
                    reserved_p1_slots=1,
                    clock=lambda: now,
                )
            assert len(claimed) == 1
            assert claimed[0].run_uid == p1_uid
            assert (act_p1, act_p2) == (1, 3)

            # 严格 token 围栏：空 dispatch_token 必须直接拒收
            async with fac() as db:
                with pytest.raises(ValueError, match="dispatch_token"):
                    await release_side_task_lease(db, lease_key="side_lease:lexicon:b-1", dispatch_token="", completed=True, clock=lambda: now)
        finally:
            await eng.dispose()

    asyncio.run(_run())


def test_pr33_r2_p1_05_periodic_two_phase_cross_ttl_crash_pg_fallback_and_cancel(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PR33 R2/R3 (P1-03/P2-01): 验证 PG 单权威周期租约跨 TTL 不误删、崩溃短租约恢复，以及真实 CancelledError 回滚。"""
    from app.services.publication.mutations import (
        _epoch_to_shanghai_naive,
        claim_orphan_gc_periodic_dispatch_in_pg,
        commit_periodic_cadence_in_pg,
        is_periodic_cadence_due_in_pg,
        rollback_orphan_gc_periodic_dispatch_in_pg,
        try_acquire_side_task_lease,
    )
    from app.services.releases.backfill_lease import (
        claim_backfill_periodic_dispatch_in_pg,
        rollback_backfill_periodic_dispatch_in_pg,
    )

    async def _run() -> None:
        eng, fac = await _make_sqlite_session_factory(tmp_path, "periodic_r2")
        monkeypatch.setattr(db_session, "AsyncSessionLocal", fac)
        cfg = BaseConfig(
            ENV="test",
            REDIS_ENABLED=False,
            KB_INGEST_TOTAL_SLOTS=4,
            KB_INGEST_RESERVED_P1_SLOTS=1,
            KB_SCHEDULER_BACKFILL_INTERVAL_SECONDS=10.0,
            KB_SCHEDULER_ORPHAN_GC_INTERVAL_SECONDS=3600.0,
        )
        t0 = 1_700_000_000.0
        t0_naive = _epoch_to_shanghai_naive(t0)
        try:
            # 1) 跨 TTL 慢失败不误删其他副本在 PG 提交的新冷却期（使用单事务回填周期认领与回滚入口）
            async with fac() as db:
                db.add(
                    KbBinding(
                        tenant_id="t-bf-r2",
                        kb_id="kb-bf-r2",
                        active_release_code="rel-v1",
                        active_generation=1,
                        backfill_generation=2,
                        backfill_watermark_json={"status": "queued", "retry_at": 0},
                        create_time=t0_naive,
                        update_time=t0_naive,
                        create_timestamp=int(t0),
                        update_timestamp=int(t0),
                        is_deleted=0,
                        status=1,
                    ),
                )
                await db.commit()
            async with fac() as db:
                tok_a, res_a, _, _, st_a = await claim_backfill_periodic_dispatch_in_pg(
                    db,
                    send_lease_seconds=10.0,
                    dispatch_lease_seconds=10.0,
                    now_epoch=t0,
                    clock=lambda: t0_naive,
                )
            assert st_a == "claimed"
            assert tok_a is not None
            assert res_a is not None
            t11_naive = _epoch_to_shanghai_naive(t0 + 11.0)
            async with fac() as db:
                tok_b, res_b, _, _, st_b = await claim_backfill_periodic_dispatch_in_pg(
                    db,
                    send_lease_seconds=10.0,
                    dispatch_lease_seconds=10.0,
                    now_epoch=t0 + 11.0,
                    clock=lambda: t11_naive,
                )
            assert st_b == "claimed"
            assert tok_b is not None
            assert res_b is not None
            async with fac() as db:
                assert (
                    await commit_periodic_cadence_in_pg(db, cadence_key="generation-backfill-10s", token=tok_b, interval_seconds=10.0, now_epoch=t0 + 11.0)
                    is True
                )
            # 迟到失败的 A 尝试单事务回滚 -> 严禁覆盖 B 的已提交冷却记录与新预留凭证
            async with fac() as db:
                await rollback_backfill_periodic_dispatch_in_pg(
                    db,
                    binding_id=res_a[0],
                    binding_token=res_a[1],
                    cadence_token=tok_a,
                    now_epoch=t0 + 11.5,
                    clock=lambda: _epoch_to_shanghai_naive(t0 + 11.5),
                )
                assert await is_periodic_cadence_due_in_pg(db, cadence_key="generation-backfill-10s", now_epoch=t0 + 12.0) is False

            # 2) 孤儿清理发送失败回退后在冷却未提交时，短租约与槽位在单事务内原子回滚，过期后恢复可派发
            async with fac() as db:
                tok_crash, slot_crash, _, _, st_gc = await claim_orphan_gc_periodic_dispatch_in_pg(
                    db,
                    task_name=celery_module.BEAT_TASK_RECONCILE_ORPHAN_OBJECTS,
                    queue_name=celery_module.QUEUE_MAINTENANCE,
                    interval_seconds=3600.0,
                    send_lease_seconds=15.0,
                    now_epoch=t0,
                    clock=lambda: t0_naive,
                )
            assert st_gc == "claimed"
            assert tok_crash is not None
            assert slot_crash is not None
            async with fac() as db:
                assert await is_periodic_cadence_due_in_pg(db, cadence_key="reconcile-orphan-objects-3600s", now_epoch=t0 + 5.0) is False
                await rollback_orphan_gc_periodic_dispatch_in_pg(
                    db,
                    slot_token=slot_crash,
                    cadence_token=tok_crash,
                    is_cancel=True,
                    clock=lambda: _epoch_to_shanghai_naive(t0 + 16.0),
                )
                assert await is_periodic_cadence_due_in_pg(db, cadence_key="reconcile-orphan-objects-3600s", now_epoch=t0 + 16.0) is True
                gc_tmp = (await db.execute(select(KbOutboxEvent).where(KbOutboxEvent.dedup_key == "side_lease:orphan_gc"))).scalar_one()
                gc_tmp.target_status = OutboxTargetStatus.DELIVERED.value
                await db.commit()

            # 3) 真实 CancelledError 注入：dispatch_pending_side_tasks_async 必须回滚所有剩余未发送项（不泄漏 IN_FLIGHT）
            now = shanghai_now(naive=True)
            async with fac() as db:
                for idx in range(2):
                    tok_seed, _, _ = await try_acquire_side_task_lease(
                        db,
                        lease_key=f"side_lease:lexicon:cancel-{idx}",
                        task_name=celery_module.TASK_EXTRACT_LEXICON_CANDIDATES,
                        payload={"tenant_id": "t1", "kb_id": "kb1", "doc_uid": f"d-{idx}", "build_uid": f"cancel-{idx}"},
                        total_slots=1,
                        reserved_p1_slots=0,
                        enqueue_if_busy=True,
                        clock=lambda: now,
                    )
                    if tok_seed is not None:
                        ev = (await db.execute(select(KbOutboxEvent).where(KbOutboxEvent.dedup_key == f"side_lease:lexicon:cancel-{idx}"))).scalar_one()
                        ev.target_status = OutboxTargetStatus.PENDING.value
                        ev.locked_until = None
                        await db.commit()

            async def _cancel_on_first(*_a: Any, **_kw: Any) -> str:
                raise asyncio.CancelledError

            # 连续 6 次取消：未发送项绝不消耗 retry_count、绝不进入 DEAD，第 7 次全部正常补发
            for _ in range(6):
                with pytest.raises(asyncio.CancelledError):
                    await pg_dispatcher_mod.dispatch_pending_side_tasks_async(settings=cfg, send_task_fn=_cancel_on_first)

            async with fac() as db:
                rows = list(
                    (
                        await db.execute(
                            select(KbOutboxEvent).where(KbOutboxEvent.dedup_key.like("side_lease:lexicon:cancel-%")),
                        )
                    )
                    .scalars()
                    .all(),
                )
                assert len(rows) == 2
                assert all(r.target_status == OutboxTargetStatus.PENDING.value for r in rows)
                assert all(int(r.retry_count) == 0 for r in rows)
                assert await get_ingest_slot_occupancy(db, clock=lambda: now) == (0, 0)

            dispatched_after_cancels: list[str] = []

            async def _ok_send(task_name: str, *, kwargs: dict[str, Any] | None = None, queue: str, expires: Any = None, headers: Any = None) -> str:
                del task_name, queue, expires, headers
                dispatched_after_cancels.append(str((kwargs or {}).get("build_uid")))
                return f"ok-{len(dispatched_after_cancels)}"

            res_after = await pg_dispatcher_mod.dispatch_pending_side_tasks_async(settings=cfg, send_task_fn=_ok_send)
            assert res_after["dispatched"] == 2
            assert sorted(dispatched_after_cancels) == ["cancel-0", "cancel-1"]

            # 4) 批次补偿中途第 2 条更新失败必须整体回滚（第 1 条不得部分提交至 PENDING）
            from app.services.publication.mutations import rollback_unsent_side_task_leases_batch

            async with fac() as db:
                atom_tok_0, _, _ = await try_acquire_side_task_lease(
                    db,
                    lease_key="side_lease:lexicon:atom-0",
                    task_name=celery_module.TASK_EXTRACT_LEXICON_CANDIDATES,
                    payload={"build_uid": "atom-0"},
                    total_slots=6,
                    reserved_p1_slots=1,
                    clock=lambda: now,
                )
                atom_tok_1, _, _ = await try_acquire_side_task_lease(
                    db,
                    lease_key="side_lease:lexicon:atom-1",
                    task_name=celery_module.TASK_EXTRACT_LEXICON_CANDIDATES,
                    payload={"build_uid": "atom-1"},
                    total_slots=6,
                    reserved_p1_slots=1,
                    clock=lambda: now,
                )
            assert atom_tok_0 is not None
            assert atom_tok_1 is not None

            async with fac() as fail_db:
                orig_execute = fail_db.execute
                call_count = {"n": 0}

                async def _fail_on_second(stmt: Any, *args: Any, **kwargs: Any) -> Any:
                    call_count["n"] += 1
                    if call_count["n"] == 2:
                        raise RuntimeError("mid_batch_fail")
                    return await orig_execute(stmt, *args, **kwargs)

                monkeypatch.setattr(fail_db, "execute", _fail_on_second)
                with pytest.raises(RuntimeError, match="mid_batch_fail"):
                    await rollback_unsent_side_task_leases_batch(
                        fail_db,
                        items=[
                            ("side_lease:lexicon:atom-0", atom_tok_0),
                            ("side_lease:lexicon:atom-1", atom_tok_1),
                        ],
                        clock=lambda: now,
                    )
                await fail_db.rollback()

            async with fac() as verify_db:
                atom_rows = list(
                    (
                        await verify_db.execute(
                            select(KbOutboxEvent)
                            .where(KbOutboxEvent.dedup_key.in_(("side_lease:lexicon:atom-0", "side_lease:lexicon:atom-1")))
                            .order_by(KbOutboxEvent.dedup_key.asc()),
                        )
                    )
                    .scalars()
                    .all(),
                )
                assert len(atom_rows) == 2
                assert atom_rows[0].target_status == OutboxTargetStatus.IN_FLIGHT.value
                assert atom_rows[0].dispatch_token == atom_tok_0
                assert atom_rows[1].target_status == OutboxTargetStatus.IN_FLIGHT.value
                assert atom_rows[1].dispatch_token == atom_tok_1
                assert all(int(r.retry_count) == 0 for r in atom_rows)
        finally:
            await eng.dispose()

    asyncio.run(_run())


def test_pr33_r2_p2_02_and_p2_03_aging_with_active_p2_long_task_fairness_and_null_lease(tmp_path: Path) -> None:
    """PR33 R2 (P2-02/P2-03): 验证已有活跃 P2 仍触发老化、长任务跨租户公平轮转、NULL 租约不死锁并被对账回收。"""
    from app.services.ingestion.dispatcher import reconcile_ingest_runs

    async def _run() -> None:
        eng, fac = await _make_sqlite_session_factory(tmp_path, "aging_and_null")
        now = shanghai_now(naive=True)
        try:
            # 1) 已有 1 个运行中的 P2 + 连续 P1 洪峰 + 1 个老化超 60s 的 P2 -> 仍为老化 P2 保留 1 个共享槽（active_p2=2<=3）
            async with fac() as db:
                await _seed_ingest_run_and_outbox(
                    db,
                    tenant_id="t-long",
                    priority=QoSPriority.P2_BULK,
                    run_status=IngestRunStatus.RUNNING,
                    outbox_status=OutboxTargetStatus.DELIVERED,
                    lease_expires_at=now + timedelta(hours=2),
                    created_at=now - timedelta(minutes=30),
                )
                aged_p2, _ = await _seed_ingest_run_and_outbox(
                    db,
                    tenant_id="t-wait",
                    priority=QoSPriority.P2_BULK,
                    created_at=now - timedelta(seconds=90),
                )
                for _ in range(4):
                    await _seed_ingest_run_and_outbox(
                        db,
                        tenant_id="t-p1",
                        priority=QoSPriority.P1_FASTTRACK,
                        created_at=now,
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
            assert len(claimed) == 3
            assert any(ev.run_uid == aged_p2 for ev in claimed)
            assert (act_p1, act_p2) == (2, 2)

            # 2) C=1 长任务跨 10 分钟后，租户公平仍按历史 last_dispatch 轮转到租户 B（不因 5 分钟窗退化）
            eng_f, fac_f = await _make_sqlite_session_factory(tmp_path, "tenant_fair")
            try:
                async with fac_f() as db:
                    # 租户 A 10 分钟前派发过（已 DELIVERED 且非 QUEUED，仅作历史 last_dispatch）
                    await _seed_ingest_run_and_outbox(
                        db,
                        tenant_id="tenant-a",
                        priority=QoSPriority.P1_FASTTRACK,
                        run_status=IngestRunStatus.SUCCEEDED,
                        outbox_status=OutboxTargetStatus.DELIVERED,
                        created_at=now - timedelta(minutes=10),
                    )
                    await _seed_ingest_run_and_outbox(
                        db,
                        tenant_id="tenant-a",
                        priority=QoSPriority.P1_FASTTRACK,
                        created_at=now - timedelta(minutes=9),
                    )
                    run_b, _ = await _seed_ingest_run_and_outbox(
                        db,
                        tenant_id="tenant-b",
                        priority=QoSPriority.P1_FASTTRACK,
                        created_at=now - timedelta(minutes=1),
                    )
                    await db.commit()
                async with fac_f() as db:
                    claimed_f, _, _ = await claim_pending_ingest_outbox_unified(
                        db,
                        total_slots=1,
                        reserved_p1_slots=0,
                        clock=lambda: now,
                    )
                assert len(claimed_f) == 1
                assert claimed_f[0].run_uid == run_b
            finally:
                await eng_f.dispose()

            # 3) P2-03: 异常 RUNNING + lease_expires_at=NULL 不占槽且被对账回收
            eng_n, fac_n = await _make_sqlite_session_factory(tmp_path, "null_lease")
            try:
                async with fac_n() as db:
                    null_uid, _ = await _seed_ingest_run_and_outbox(
                        db,
                        tenant_id="t-null",
                        priority=QoSPriority.P1_FASTTRACK,
                        run_status=IngestRunStatus.RUNNING,
                        outbox_status=OutboxTargetStatus.DELIVERED,
                        lease_expires_at=None,
                        created_at=now - timedelta(minutes=5),
                    )
                    await db.commit()
                async with fac_n() as db:
                    assert await get_ingest_slot_occupancy(db, clock=lambda: now) == (0, 0)
                rec = await reconcile_ingest_runs(
                    fac_n,
                    idle_priorities=frozenset(),
                    clock=lambda: now,
                )
                assert null_uid in rec["reclaimed_run_uids"]
            finally:
                await eng_n.dispose()
        finally:
            await eng.dispose()

    asyncio.run(_run())


def test_pr33_r2_p2_05_lexicon_broker_failure_releases_dedup_key(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PR33 R2 (P2-05): 验证词库候选投递失败后原子释放 Redis 去重键，同一 build_uid 可立即重试。"""
    from app.db import redis_client as db_redis_mod
    from app.tasks import ingest_tasks as ingest_tasks_mod

    async def _run() -> None:
        eng, fac = await _make_sqlite_session_factory(tmp_path, "lexicon_fail")
        fake_redis = _FakeRedis()
        monkeypatch.setattr(db_session, "AsyncSessionLocal", fac)
        monkeypatch.setattr(db_redis_mod, "redis_pool", fake_redis)
        monkeypatch.setattr(
            ingest_tasks_mod,
            "get_config",
            lambda: BaseConfig(ENV="test", REDIS_ENABLED=True, KB_INGEST_TOTAL_SLOTS=4, KB_INGEST_RESERVED_P1_SLOTS=1),
        )
        attempts = {"count": 0}

        def _flaky_apply_async(*_a: Any, **_kw: Any) -> Any:
            attempts["count"] += 1
            if attempts["count"] == 1:
                raise ConnectionError("broker down")
            return type("_Res", (), {"id": "lex-ok"})()

        monkeypatch.setattr(ingest_tasks_mod.extract_lexicon_candidates_task, "apply_async", _flaky_apply_async)
        try:
            await ingest_tasks_mod._enqueue_lexicon_candidate_extraction("t1", "kb1", "doc1", "build-lex-1")
            assert await fake_redis.exists("loom_rag:lexicon:dedup:build-lex-1") == 0

            # 立即重试必须成功，不被失败残留键误拦
            await ingest_tasks_mod._enqueue_lexicon_candidate_extraction("t1", "kb1", "doc1", "build-lex-1")
            assert attempts["count"] == 2
            assert await fake_redis.exists("loom_rag:lexicon:dedup:build-lex-1") == 1
        finally:
            await eng.dispose()

    asyncio.run(_run())


def test_pr33_r3_utc_tz_backfill_occupancy_redis_to_pg_failover_and_stale_supersede_notify(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PR33 R3: 验证 TZ=UTC 下回填占槽精确、Redis->PG 故障切换不双发、以及旧代际 QUEUED 取代发出槽位释放通知。"""
    import os

    from app.services.ingestion import mutations as ingestion_mutations_mod
    from app.services.publication.mutations import (
        _epoch_to_shanghai_naive,
        claim_side_task_execution_lease,
        release_side_task_lease,
    )

    # 1) TZ=UTC 子进程实测：运行中的 KbBinding (lease_until = time.time() + 900) 必须准确计入 active_p2 == 1
    tz_script = (
        "import asyncio, json, tempfile, time\n"
        "from pathlib import Path\n"
        "from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine\n"
        "from app.core.transitions import default_clock\n"
        "from app.models.base import Base\n"
        "from app.models.release import KbBinding\n"
        "from app.services.publication.mutations import get_ingest_slot_occupancy\n"
        "async def _run():\n"
        "    with tempfile.TemporaryDirectory() as td:\n"
        "        eng = create_async_engine(f'sqlite+aiosqlite:///{Path(td)/\"tz.db\"}', future=True)\n"
        "        async with eng.begin() as c: await c.run_sync(Base.metadata.create_all)\n"
        "        fac = async_sessionmaker(eng, expire_on_commit=False)\n"
        "        now = default_clock()\n"
        "        async with fac() as db:\n"
        "            db.add(KbBinding(\n"
        "                tenant_id='t', kb_id='k', active_release_code='v1', active_generation=1,\n"
        "                backfill_generation=2, backfill_watermark_json={'status': 'running', 'lease_until': time.time() + 900},\n"
        "                create_time=now, update_time=now, create_timestamp=1, update_timestamp=1, is_deleted=0, status=1,\n"
        "            ))\n"
        "            await db.commit()\n"
        "            occ = await get_ingest_slot_occupancy(db)\n"
        "        await eng.dispose()\n"
        "        return list(occ)\n"
        "print(json.dumps(asyncio.run(_run())))\n"
    )
    env_utc = {**os.environ, "TZ": "UTC"}
    proc = subprocess.run(  # noqa: S603
        [sys.executable, "-c", tz_script],
        cwd=str(REPO_ROOT),
        env=env_utc,
        capture_output=True,
        text=True,
        check=True,
        timeout=30,
    )
    assert json.loads(proc.stdout.strip().splitlines()[-1]) == [0, 1]

    # 2) PG 单权威周期防重（跨多副本无脑裂）+ 3) reschedule_stale_generation_runs_in_tx 发出释放通知
    async def _run() -> None:
        eng, fac = await _make_sqlite_session_factory(tmp_path, "r3_failover_and_notify")
        monkeypatch.setattr(db_session, "AsyncSessionLocal", fac)
        cfg = BaseConfig(ENV="test", REDIS_ENABLED=False)
        sent_kwargs: list[dict[str, Any]] = []
        t0 = 1_700_000_000.0

        async def _spy_send(task_name: str, *, kwargs: dict[str, Any] | None = None, queue: str, expires: Any = None, headers: Any = None) -> str:
            del task_name, queue, expires, headers
            sent_kwargs.append(dict(kwargs or {}))
            return f"t-{len(sent_kwargs)}"

        try:
            r1 = await pg_dispatcher_mod.run_periodic_scheduler_tick(
                settings=cfg,
                send_task_fn=_spy_send,
                now_epoch=t0,
            )
            assert r1["orphan_gc"]["status"] == "dispatched"
            assert len(sent_kwargs) == 1
            t0_plus = _epoch_to_shanghai_naive(t0 + 0.5)
            async with fac() as db:
                exec_tok = await claim_side_task_execution_lease(
                    db,
                    **sent_kwargs[-1],
                    expected_task_name=celery_module.BEAT_TASK_RECONCILE_ORPHAN_OBJECTS,
                    clock=lambda: t0_plus,
                )
                assert exec_tok is not None
                assert await release_side_task_lease(db, lease_key=sent_kwargs[-1]["lease_key"], dispatch_token=exec_tok, clock=lambda: t0_plus) is True

            # 1 秒后第二副本（无状态）tick：PG 单权威保持 cooldown，彻底消除双后端脑裂
            r2 = await pg_dispatcher_mod.run_periodic_scheduler_tick(
                settings=cfg,
                send_task_fn=_spy_send,
                now_epoch=t0 + 1.0,
            )
            assert r2["orphan_gc"]["status"] == "cooldown"
            assert len(sent_kwargs) == 1

            # 3) reschedule_stale_generation_runs_in_tx 取代 QUEUED 任务必须触发 notify_ingest_slot_freed_in_tx
            notified: list[str] = []

            async def _spy_notify(_db: Any, run_uid: str) -> None:
                notified.append(run_uid)

            monkeypatch.setattr(ingestion_mutations_mod, "notify_ingest_slot_freed_in_tx", _spy_notify)
            async with fac() as db:
                stale_uid, _ = await _seed_ingest_run_and_outbox(db, tenant_id="t-stale", priority=QoSPriority.P2_BULK)
                await db.commit()
            async with fac() as db:
                rescheduled = await ingestion_mutations_mod.reschedule_stale_generation_runs_in_tx(
                    db,
                    tenant_id="t-stale",
                    kb_id="kb-pr33",
                    target_generation=2,
                    target_release_code="rel-v2",
                    limit=10,
                )
                await db.commit()
            assert len(rescheduled) == 1
            assert stale_uid in notified
        finally:
            await eng.dispose()

    asyncio.run(_run())


def test_pr33_r4_side_task_fencing_failure_requeue_c1_no_overadmit_and_delivery_isolation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PR33 R4 (R2-P1-02/R2-P2-02/R2-P2-05): 验证旁路任务凭证围栏、失败重排上限、C=1 永不超发及 delivery 隔离。"""
    from app.services.publication import delivery as delivery_mod
    from app.services.publication.mutations import (
        advance_outbox_target_delivery,
        claim_orphan_gc_periodic_dispatch_in_pg,
        claim_pending_side_task_leases,
        try_acquire_side_task_lease,
    )
    from app.tasks import ingest_tasks as ingest_tasks_mod

    async def _run() -> None:
        eng, fac = await _make_sqlite_session_factory(tmp_path, "r4_side_fencing")
        monkeypatch.setattr(db_session, "AsyncSessionLocal", fac)
        now = shanghai_now(naive=True)
        try:
            # 1) Worker 旁路任务围栏：过期 token 绝不执行主体；主体抛错按 completed=False 回退并累加 retry_count
            async with fac() as db:
                tok1, _, _ = await try_acquire_side_task_lease(
                    db,
                    lease_key="side_lease:lexicon:b-fence",
                    task_name=celery_module.TASK_EXTRACT_LEXICON_CANDIDATES,
                    payload={"tenant_id": "t1", "kb_id": "kb1", "doc_uid": "d1", "build_uid": "b-fence"},
                    total_slots=4,
                    reserved_p1_slots=1,
                    lease_seconds=120,
                    clock=lambda: now,
                )
            assert tok1 is not None
            ran = {"count": 0}

            async def _should_not_run(_assert_active: Any) -> dict[str, Any]:
                ran["count"] += 1
                return {"ok": True}

            fenced_res = await ingest_tasks_mod._run_with_side_task_lease_fence(
                lease_key="side_lease:lexicon:b-fence",
                dispatch_token="wrong-stale-token",
                expected_task_name=celery_module.TASK_EXTRACT_LEXICON_CANDIDATES,
                lease_seconds=120,
                requeue_on_failure=True,
                work_fn=_should_not_run,
            )
            assert fenced_res["status"] == "fenced_expired_lease"
            assert ran["count"] == 0

            async def _boom(_assert_active: Any) -> dict[str, Any]:
                raise RuntimeError("transient lexicon error")

            with pytest.raises(RuntimeError, match="transient lexicon error"):
                await ingest_tasks_mod._run_with_side_task_lease_fence(
                    lease_key="side_lease:lexicon:b-fence",
                    dispatch_token=tok1,
                    expected_task_name=celery_module.TASK_EXTRACT_LEXICON_CANDIDATES,
                    lease_seconds=120,
                    requeue_on_failure=True,
                    work_fn=_boom,
                )
            async with fac() as db:
                ev = (await db.execute(select(KbOutboxEvent).where(KbOutboxEvent.dedup_key == "side_lease:lexicon:b-fence"))).scalar_one()
                assert ev.target_status == OutboxTargetStatus.PENDING.value
                assert int(ev.retry_count) == 1

            # 2) delivery.py 与 advance_outbox_target_delivery 绝不误投递/误死信 SIDE_TASK_LEASE
            async with fac() as db:
                ev = (await db.execute(select(KbOutboxEvent).where(KbOutboxEvent.dedup_key == "side_lease:lexicon:b-fence"))).scalar_one()
                skip_res = await delivery_mod.dispatch_single_outbox_event(db, ev)
                assert skip_res["skipped"] is True
                assert skip_res["reason"] == "internal_control_event"
                adv = await advance_outbox_target_delivery(
                    db,
                    event_id=int(ev.id),
                    target_status=OutboxTargetStatus.DEAD,
                    auto_commit=True,
                )
                assert adv.applied is False
                assert adv.reason == "outbox_event_not_found"

            # 3) 崩溃过期 IN_FLIGHT 词库旁路租约由 claim_pending_side_task_leases 回收重投（不永久卡死）
            async with fac() as db:
                ev = (await db.execute(select(KbOutboxEvent).where(KbOutboxEvent.dedup_key == "side_lease:lexicon:b-fence"))).scalar_one()
                ev.target_status = OutboxTargetStatus.IN_FLIGHT.value
                ev.locked_until = now - timedelta(seconds=10)
                await db.commit()
            async with fac() as db:
                reclaimed = await claim_pending_side_task_leases(
                    db,
                    total_slots=4,
                    reserved_p1_slots=1,
                    lease_seconds=120,
                    clock=lambda: now,
                )
            assert len(reclaimed) == 1
            assert reclaimed[0]["lease_key"] == "side_lease:lexicon:b-fence"
            assert reclaimed[0]["dispatch_token"] != tok1

            # 4) C=1, R=1 满载时 orphan_gc 退让超时绝不超发 (<=1)，释放槽位后入库派发让渡 1 槽给 orphan_gc
            eng_c1, fac_c1 = await _make_sqlite_session_factory(tmp_path, "r4_c1_yield")
            try:
                async with fac_c1() as db:
                    await _seed_ingest_run_and_outbox(
                        db,
                        tenant_id="t1",
                        priority=QoSPriority.P1_FASTTRACK,
                        run_status=IngestRunStatus.RUNNING,
                        outbox_status=OutboxTargetStatus.DELIVERED,
                        lease_expires_at=now + timedelta(seconds=300),
                        created_at=now,
                    )
                    await _seed_ingest_run_and_outbox(
                        db,
                        tenant_id="t1",
                        priority=QoSPriority.P1_FASTTRACK,
                        created_at=now + timedelta(seconds=1),
                    )
                    await db.commit()

                # C=1 全满：orphan_gc 单事务周期认领返回 deferred_pool_busy 且持久化 PENDING(allow_p1_borrow=True)（绝不超发成 2/1）
                async with fac_c1() as db:
                    gc_cad, gc_tok, ap1, ap2, gc_st = await claim_orphan_gc_periodic_dispatch_in_pg(
                        db,
                        task_name=celery_module.BEAT_TASK_RECONCILE_ORPHAN_OBJECTS,
                        queue_name=celery_module.QUEUE_MAINTENANCE,
                        interval_seconds=3600.0,
                        send_lease_seconds=15.0,
                        total_slots=1,
                        reserved_p1_slots=1,
                        allow_p1_slot_when_deferred=True,
                        clock=lambda: now,
                    )
                assert gc_st == "deferred_pool_busy"
                assert gc_cad is None
                assert gc_tok is None
                assert ap1 + ap2 == 1

                # 运行中任务完成释放唯一槽位 -> 入库派发器必须让渡这 1 槽给急需执行的 PENDING orphan_gc
                async with fac_c1() as db:
                    r_running = (await db.execute(select(KbIngestRun).where(KbIngestRun.run_status == IngestRunStatus.RUNNING.value))).scalar_one()
                    r_running.run_status = IngestRunStatus.SUCCEEDED.value
                    await db.commit()

                async with fac_c1() as db:
                    claimed_ing, _, _ = await claim_pending_ingest_outbox_unified(
                        db,
                        total_slots=1,
                        reserved_p1_slots=1,
                        clock=lambda: now + timedelta(seconds=2),
                    )
                assert claimed_ing == []

                # orphan_gc 顺利拿到让渡出的唯一槽位，总占用严格 == 1
                async with fac_c1() as db:
                    gc_cad2, gc_tok2, ap1_2, ap2_2, gc_st2 = await claim_orphan_gc_periodic_dispatch_in_pg(
                        db,
                        task_name=celery_module.BEAT_TASK_RECONCILE_ORPHAN_OBJECTS,
                        queue_name=celery_module.QUEUE_MAINTENANCE,
                        interval_seconds=3600.0,
                        send_lease_seconds=15.0,
                        total_slots=1,
                        reserved_p1_slots=1,
                        allow_p1_slot_when_deferred=True,
                        clock=lambda: now + timedelta(seconds=2),
                    )
                assert gc_st2 == "claimed"
                assert gc_cad2 is not None
                assert gc_tok2 is not None
                assert (ap1_2, ap2_2) == (0, 1)

                # 5) 300s orphan_gc 租约过期（Worker 崩溃且 3600s 周期已提交）-> 由旁路补发器自动回收重投
                monkeypatch.setattr(db_session, "AsyncSessionLocal", fac_c1)
                async with fac_c1() as db:
                    gc_ev = (await db.execute(select(KbOutboxEvent).where(KbOutboxEvent.dedup_key == "side_lease:orphan_gc"))).scalar_one()
                    gc_ev.locked_until = shanghai_now(naive=True) - timedelta(seconds=5)
                    await db.commit()
                reclaimed_sent: list[tuple[str, str, dict[str, Any]]] = []

                async def _spy_side_send(task_name: str, *, kwargs: dict[str, Any] | None = None, queue: str, expires: Any = None, headers: Any = None) -> str:
                    del expires, headers
                    reclaimed_sent.append((task_name, queue, dict(kwargs or {})))
                    return "orphan-recovered-1"

                side_res = await pg_dispatcher_mod.dispatch_pending_side_tasks_async(
                    settings=BaseConfig(ENV="test", REDIS_ENABLED=False, KB_INGEST_TOTAL_SLOTS=1, KB_INGEST_RESERVED_P1_SLOTS=1),
                    send_task_fn=_spy_side_send,
                )
                assert side_res["dispatched"] == 1
                assert len(reclaimed_sent) == 1
                assert reclaimed_sent[0][0] == celery_module.BEAT_TASK_RECONCILE_ORPHAN_OBJECTS
                assert reclaimed_sent[0][1] == celery_module.QUEUE_MAINTENANCE
                assert reclaimed_sent[0][2]["lease_key"] == "side_lease:orphan_gc"
                assert reclaimed_sent[0][2]["dispatch_token"] != gc_tok2
            finally:
                await eng_c1.dispose()
        finally:
            await eng.dispose()

    asyncio.run(_run())


def test_pr33_r4_v2_rejection_v3_redrive_delete_version_rss_and_sigterm_bounded_exit(tmp_path: Path) -> None:
    """PR33 R4 (R2-P2-03/R2-P2-04/R2-P2-06): 验证 v2 拒收与 v3 补投恢复、DELETE_VERSION 内存上限与 SIGTERM 有界退出。"""
    import time as time_mod

    from app.services.ingestion.dispatcher import INGEST_DISPATCH_SCHEMA_VERSION, IngestDispatchMessage, reconcile_ingest_runs

    # 1) v2 缺 dispatch_token 拒收，且 QUEUED 任务可由 reconcile_ingest_runs 以 v3 重新入队恢复
    assert INGEST_DISPATCH_SCHEMA_VERSION == "ingest_dispatch/v3"
    v2_payload = {
        "schema_version": "ingest_dispatch/v2",
        "tenant_id": "t1",
        "kb_id": "kb1",
        "doc_uid": "d1",
        "run_uid": "r1",
        "doc_version": 1,
        "generation": 1,
        "queue": "p1_fasttrack",
    }
    with pytest.raises(ValueError, match=r"ingest_dispatch/v3|字段"):
        IngestDispatchMessage.from_payload(v2_payload)

    async def _run_redrive() -> None:
        eng, fac = await _make_sqlite_session_factory(tmp_path, "r4_v3_redrive")
        now = shanghai_now(naive=True)
        try:
            async with fac() as db:
                run_uid, _ = await _seed_ingest_run_and_outbox(
                    db,
                    tenant_id="t1",
                    priority=QoSPriority.P1_FASTTRACK,
                    run_status=IngestRunStatus.QUEUED,
                    outbox_status=OutboxTargetStatus.DELIVERED,
                    created_at=now - timedelta(minutes=5),
                )
                await db.commit()
            rec = await reconcile_ingest_runs(
                fac,
                stale_queued_seconds=60,
                idle_priorities=frozenset({QoSPriority.P1_FASTTRACK}),
                clock=lambda: now,
            )
            assert run_uid in rec["redriven_run_uids"]
            async with fac() as db:
                claimed, _, _ = await claim_pending_ingest_outbox_unified(db, total_slots=4, reserved_p1_slots=1, clock=lambda: now)
            assert len(claimed) == 1
            msg = IngestDispatchMessage.from_payload(
                {
                    "schema_version": INGEST_DISPATCH_SCHEMA_VERSION,
                    "tenant_id": claimed[0].tenant_id,
                    "kb_id": claimed[0].kb_id,
                    "doc_uid": claimed[0].doc_uid,
                    "run_uid": claimed[0].run_uid,
                    "doc_version": claimed[0].doc_version,
                    "generation": claimed[0].generation,
                    "queue": claimed[0].priority,
                    "dispatch_token": claimed[0].dispatch_token,
                },
            )
            assert msg.schema_version == "ingest_dispatch/v3"
            assert msg.dispatch_token == claimed[0].dispatch_token
        finally:
            await eng.dispose()

    asyncio.run(_run_redrive())

    # 2) DELETE_VERSION 惰性维护路径子进程实测：VmRSS < 240 MiB 且绝不加载解析栈
    del_script = (
        "import asyncio, json, os, sys, tempfile\n"
        "from pathlib import Path\n"
        "from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine\n"
        "from app.core.config import BaseConfig\n"
        "from app.core.enums import OutboxEventType, OutboxTargetStatus\n"
        "from app.core.transitions import default_clock\n"
        "from app.models.base import Base\n"
        "from app.models.outbox import KbOutboxEvent\n"
        "from app.services.publication.delivery import dispatch_single_outbox_event\n"
        "async def _run():\n"
        "    with tempfile.TemporaryDirectory() as td:\n"
        "        eng = create_async_engine(f'sqlite+aiosqlite:///{Path(td)/\"del.db\"}', future=True)\n"
        "        async with eng.begin() as c: await c.run_sync(Base.metadata.create_all)\n"
        "        fac = async_sessionmaker(eng, expire_on_commit=False)\n"
        "        now = default_clock()\n"
        "        cfg = BaseConfig(ENV='test', QDRANT_ENABLED=False, RUSTFS_ENABLED=False)\n"
        "        async with fac() as db:\n"
        "            ev = KbOutboxEvent(\n"
        "                tenant_id='t1', kb_id='kb1', doc_uid='doc-del-1', doc_version=1, build_uid='build-missing-1',\n"
        "                dedup_key='del-ver-1', event_type=OutboxEventType.DELETE_VERSION.value,\n"
        "                payload_json={'retired_build_uid': 'build-missing-1'}, target_mask=1, done_mask=0,\n"
        "                target_status=OutboxTargetStatus.PENDING.value, retry_count=0,\n"
        "                create_time=now, update_time=now, create_timestamp=int(now.timestamp()),\n"
        "                update_timestamp=int(now.timestamp()), is_deleted=0, status=1,\n"
        "            )\n"
        "            db.add(ev); await db.commit(); await db.refresh(ev)\n"
        "            res = await dispatch_single_outbox_event(db, ev, settings=cfg)\n"
        "        await eng.dispose()\n"
        "        return res\n"
        "res = asyncio.run(_run())\n"
        "rss_mib = 0.0\n"
        "for line in Path('/proc/self/status').read_text(encoding='utf-8').splitlines():\n"
        "    if line.startswith('VmRSS:'):\n"
        "        rss_mib = int(line.split()[1]) / 1024.0\n"
        "        break\n"
        "forbidden = ('haystack', 'polars', 'app.documents.decoders', 'office_oxide')\n"
        "present = [m for m in forbidden if any(k == m or k.startswith(m + '.') for k in sys.modules)]\n"
        "print(json.dumps({'acked': res.get('acked'), 'rss_mib': round(rss_mib, 2), 'present': present}), flush=True)\n"
        "os._exit(0)\n"
    )
    proc = subprocess.run(  # noqa: S603
        [sys.executable, "-c", del_script],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        check=True,
        timeout=30,
    )
    del_payload = json.loads(proc.stdout.strip().splitlines()[-1])
    assert del_payload["acked"] is True
    assert del_payload["present"] == []
    assert del_payload["rss_mib"] < 240.0

    # 3) SIGTERM 有界停机子进程实测：在真实同步 celery_app.send_task 阻塞 30s 期间收到 SIGTERM，必须在 < 3.5s 内干净退出（退出码 0）
    sigterm_script = (
        "import asyncio, os, signal, tempfile, time\n"
        "from pathlib import Path\n"
        "from app.core.config import BaseConfig\n"
        "from app.tasks import pg_dispatcher as mod\n"
        "async def _run():\n"
        "    with tempfile.TemporaryDirectory() as td:\n"
        "        db_url = f'sqlite+aiosqlite:///{Path(td)/\"sig.db\"}'\n"
        "        cfg = BaseConfig(ENV='test', REDIS_ENABLED=False, DATABASE_URL=db_url)\n"
        "        mod.get_config = lambda: cfg\n"
        "        async def _noop_init(): return None\n"
        "        async def _noop_close(): return None\n"
        "        def _blocking_send_task(*_a, **_kw):\n"
        "            time.sleep(30.0)\n"
        "            return type('_R', (), {'id': 'never'})()\n"
        "        async def _dispatch_via_blocking_broker(**_kw):\n"
        "            await mod.send_celery_task('loom_rag.ingest.run_document', kwargs={}, queue='p1_fasttrack', timeout_seconds=25.0)\n"
        "            return {}\n"
        "        async def _idle_loop(**_kw): return {}\n"
        "        mod.init_db = _noop_init\n"
        "        mod.close_db = _noop_close\n"
        "        mod.celery_app.send_task = _blocking_send_task\n"
        "        mod.dispatch_ingest_outbox_async = _dispatch_via_blocking_broker\n"
        "        mod.dispatch_outbox_batch_async = _idle_loop\n"
        "        mod.reconcile_stale_documents_async = _idle_loop\n"
        "        mod.run_periodic_scheduler_tick = _idle_loop\n"
        "        async def _send_sigterm():\n"
        "            await asyncio.sleep(0.3)\n"
        "            os.kill(os.getpid(), signal.SIGTERM)\n"
        "        t = asyncio.create_task(_send_sigterm())\n"
        "        rc = await mod._run_dispatcher_process(\n"
        "            once=False, outbox_interval=1.0, reconcile_interval=1.0, periodic_interval=1.0,\n"
        "            batch_size=10, lease_seconds=5, stale_timeout_seconds=10, shutdown_grace_seconds=0.5,\n"
        "        )\n"
        "        await t\n"
        "        return rc\n"
        "raise SystemExit(asyncio.run(_run()))\n"
    )
    t_start = time_mod.monotonic()
    sig_proc = subprocess.run(  # noqa: S603
        [sys.executable, "-c", sigterm_script],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        timeout=10,
    )
    elapsed = time_mod.monotonic() - t_start
    assert sig_proc.returncode == 0, f"stderr={sig_proc.stderr}"
    assert elapsed < 3.5, f"SIGTERM 有界退出耗时过长: {elapsed:.2f}s"


def test_pr33_r5_side_task_mandatory_token_one_time_exec_lease_loss_cancel_and_expired_settle(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PR33 R5 (R3-P1-01): 验证旁路任务强制凭证、一次性 exec 令牌杜绝重复执行、失租取消写入及过期结算拒收。"""
    from app.services.publication.mutations import (
        claim_side_task_execution_lease,
        release_side_task_lease,
        try_acquire_side_task_lease,
    )
    from app.tasks import ingest_tasks as ingest_tasks_mod

    async def _run() -> None:
        eng, fac = await _make_sqlite_session_factory(tmp_path, "r5_side_once")
        monkeypatch.setattr(db_session, "AsyncSessionLocal", fac)
        now = shanghai_now(naive=True)
        try:
            executed = {"count": 0}

            async def _work_marker(_assert_active: Any) -> dict[str, Any]:
                executed["count"] += 1
                return {"executed": True}

            # 1) 缺失或空凭证必须直接抛错且业务零执行
            for bad_tok in (None, "", "   "):
                with pytest.raises(ValueError, match="dispatch_token"):
                    await ingest_tasks_mod._run_with_side_task_lease_fence(
                        lease_key="side_lease:orphan_gc",
                        dispatch_token=bad_tok,
                        expected_task_name=celery_module.BEAT_TASK_RECONCILE_ORPHAN_OBJECTS,
                        lease_seconds=300,
                        requeue_on_failure=False,
                        work_fn=_work_marker,
                    )
            assert executed["count"] == 0

            # 2) 同一 dispatch_token 重复送达两个 Worker -> 仅 1 个兑换成功并执行业务
            async with fac() as db:
                tok, _, _ = await try_acquire_side_task_lease(
                    db,
                    lease_key="side_lease:lexicon:dup-1",
                    task_name=celery_module.TASK_EXTRACT_LEXICON_CANDIDATES,
                    payload={"build_uid": "dup-1"},
                    total_slots=4,
                    reserved_p1_slots=1,
                    lease_seconds=120,
                    clock=lambda: now,
                )
            assert tok is not None
            r_first = await ingest_tasks_mod._run_with_side_task_lease_fence(
                lease_key="side_lease:lexicon:dup-1",
                dispatch_token=tok,
                expected_task_name=celery_module.TASK_EXTRACT_LEXICON_CANDIDATES,
                lease_seconds=120,
                requeue_on_failure=True,
                work_fn=_work_marker,
            )
            r_dup = await ingest_tasks_mod._run_with_side_task_lease_fence(
                lease_key="side_lease:lexicon:dup-1",
                dispatch_token=tok,
                expected_task_name=celery_module.TASK_EXTRACT_LEXICON_CANDIDATES,
                lease_seconds=120,
                requeue_on_failure=True,
                work_fn=_work_marker,
            )
            assert r_first == {"executed": True}
            assert r_dup["status"] == "fenced_expired_lease"
            assert executed["count"] == 1

            # 3) 续租失效必须立即取消业务协程，中止后续写入且不标记 DELIVERED
            async with fac() as db:
                tok_lost, _, _ = await try_acquire_side_task_lease(
                    db,
                    lease_key="side_lease:lexicon:loss-1",
                    task_name=celery_module.TASK_EXTRACT_LEXICON_CANDIDATES,
                    payload={"build_uid": "loss-1"},
                    total_slots=4,
                    reserved_p1_slots=1,
                    lease_seconds=120,
                    clock=lambda: now,
                )
            assert tok_lost is not None
            wrote_after_loss = {"flag": False}

            async def _slow_work(_assert_active: Any) -> dict[str, Any]:
                # 模拟执行途中租约被其他持有者替换
                async with fac() as db2:
                    ev_row = (await db2.execute(select(KbOutboxEvent).where(KbOutboxEvent.dedup_key == "side_lease:lexicon:loss-1"))).scalar_one()
                    ev_row.dispatch_token = "ex:other-owner"
                    await db2.commit()
                await asyncio.sleep(5.0)
                wrote_after_loss["flag"] = True
                return {"ok": True}

            res_lost = await ingest_tasks_mod._run_with_side_task_lease_fence(
                lease_key="side_lease:lexicon:loss-1",
                dispatch_token=tok_lost,
                expected_task_name=celery_module.TASK_EXTRACT_LEXICON_CANDIDATES,
                lease_seconds=120,
                requeue_on_failure=True,
                work_fn=_slow_work,
                renew_interval_seconds=0.05,
            )
            assert res_lost["status"] == "aborted_lease_lost"
            assert wrote_after_loss["flag"] is False
            async with fac() as db:
                ev_after = (await db.execute(select(KbOutboxEvent).where(KbOutboxEvent.dedup_key == "side_lease:lexicon:loss-1"))).scalar_one()
                assert ev_after.dispatch_token == "ex:other-owner"
                assert ev_after.target_status == OutboxTargetStatus.IN_FLIGHT.value

            # 4) 过期凭证结算必须被拒收（locked_until <= now 返回 False）
            async with fac() as db:
                tok_exp, _, _ = await try_acquire_side_task_lease(
                    db,
                    lease_key="side_lease:lexicon:exp-1",
                    task_name=celery_module.TASK_EXTRACT_LEXICON_CANDIDATES,
                    payload={"build_uid": "exp-1"},
                    total_slots=4,
                    reserved_p1_slots=1,
                    lease_seconds=30,
                    clock=lambda: now,
                )
            assert tok_exp is not None
            async with fac() as db:
                exec_exp = await claim_side_task_execution_lease(
                    db,
                    lease_key="side_lease:lexicon:exp-1",
                    dispatch_token=tok_exp,
                    expected_task_name=celery_module.TASK_EXTRACT_LEXICON_CANDIDATES,
                    lease_seconds=30,
                    clock=lambda: now + timedelta(seconds=1),
                )
            assert exec_exp is not None
            async with fac() as db:
                assert (
                    await release_side_task_lease(
                        db,
                        lease_key="side_lease:lexicon:exp-1",
                        dispatch_token=exec_exp,
                        completed=True,
                        clock=lambda: now + timedelta(seconds=60),
                    )
                    is False
                )
        finally:
            await eng.dispose()

    asyncio.run(_run())


def test_pr33_r5_periodic_crash_before_cooldown_and_expired_short_lease_fencing(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PR33 R5 (R3-P1-02/R3-P2-04): 验证取得槽位后周期提交前崩溃恢复绝不双发，以及无新持有者时过期短租约提交被拒。"""
    from app.services.publication.mutations import (
        _epoch_to_shanghai_naive,
        claim_orphan_gc_periodic_dispatch_in_pg,
        claim_side_task_execution_lease,
        commit_periodic_cadence_in_pg,
        release_side_task_lease,
    )
    from app.services.releases.backfill_lease import claim_backfill_periodic_dispatch_in_pg

    async def _run() -> None:
        eng, fac = await _make_sqlite_session_factory(tmp_path, "r5_periodic_crash")
        monkeypatch.setattr(db_session, "AsyncSessionLocal", fac)
        cfg = BaseConfig(
            ENV="test",
            REDIS_ENABLED=False,
            KB_INGEST_TOTAL_SLOTS=4,
            KB_INGEST_RESERVED_P1_SLOTS=1,
            KB_SCHEDULER_ORPHAN_GC_INTERVAL_SECONDS=3600.0,
        )
        t0 = 1_700_000_000.0
        t0_naive = _epoch_to_shanghai_naive(t0)
        try:
            # 1) 模拟调度器单事务取得 15s 周期短租约 + 300s side_lease:orphan_gc，但在 commit_periodic_cadence_in_pg 前崩溃
            async with fac() as db:
                cadence_tok, slot_tok, _, _, claim_st = await claim_orphan_gc_periodic_dispatch_in_pg(
                    db,
                    task_name=celery_module.BEAT_TASK_RECONCILE_ORPHAN_OBJECTS,
                    queue_name=celery_module.QUEUE_MAINTENANCE,
                    interval_seconds=3600.0,
                    send_lease_seconds=15.0,
                    total_slots=4,
                    reserved_p1_slots=1,
                    lease_seconds=300,
                    now_epoch=t0,
                    clock=lambda: t0_naive,
                )
            assert claim_st == "claimed"
            assert cadence_tok is not None
            assert slot_tok is not None

            # T0 + 310s：15s 短租约与 300s 旁路租约均过期，但尚未完成；周期调度器绝不能重复开启第二个周期
            sent_sends: list[dict[str, Any]] = []

            async def _spy_send(task_name: str, *, kwargs: dict[str, Any] | None = None, queue: str, expires: Any = None, headers: Any = None) -> str:
                del task_name, queue, expires, headers
                sent_sends.append(dict(kwargs or {}))
                return f"s-{len(sent_sends)}"

            res_during_recovery = await pg_dispatcher_mod.run_periodic_scheduler_tick(
                settings=cfg,
                send_task_fn=_spy_send,
                now_epoch=t0 + 310.0,
            )
            assert res_during_recovery["orphan_gc"]["status"] == "cooldown"
            assert len(sent_sends) == 0

            # 旁路补投器在 t0+310s 回收过期的 side_lease:orphan_gc 并投递 1 次，同时封闭本周期 3600s 冷却
            t310_naive = _epoch_to_shanghai_naive(t0 + 310.0)
            t315_naive = _epoch_to_shanghai_naive(t0 + 315.0)
            rec_res = await pg_dispatcher_mod.dispatch_pending_side_tasks_async(
                settings=cfg,
                send_task_fn=_spy_send,
                clock=lambda: t310_naive,
            )
            assert rec_res["dispatched"] == 1
            assert len(sent_sends) == 1

            # 模拟 Worker 兑换 ex: 凭证并在 t0+315s 完成结算
            async with fac() as db:
                exec_tok = await claim_side_task_execution_lease(
                    db,
                    **sent_sends[0],
                    expected_task_name=celery_module.BEAT_TASK_RECONCILE_ORPHAN_OBJECTS,
                    clock=lambda: t315_naive,
                )
                assert exec_tok is not None
                assert exec_tok.startswith("ex:")
                assert len(exec_tok) <= 36
                assert (
                    await release_side_task_lease(
                        db,
                        lease_key="side_lease:orphan_gc",
                        dispatch_token=exec_tok,
                        completed=True,
                        clock=lambda: t315_naive,
                    )
                    is True
                )

            # 冷却期内（t0+3500s < t0+310+3600s）周期调度必须保持 cooldown，整个恢复周期严格仅发送 1 次
            res_after_done = await pg_dispatcher_mod.run_periodic_scheduler_tick(
                settings=cfg,
                send_task_fn=_spy_send,
                now_epoch=t0 + 3500.0,
            )
            assert res_after_done["orphan_gc"]["status"] == "cooldown"
            assert len(sent_sends) == 1

            # 超过下一次合法到期时间（t0+310+3601s）后应恢复正常派发下一周期
            res_next_cycle = await pg_dispatcher_mod.run_periodic_scheduler_tick(
                settings=cfg,
                send_task_fn=_spy_send,
                now_epoch=t0 + 310.0 + 3601.0,
            )
            assert res_next_cycle["orphan_gc"]["status"] == "dispatched"
            assert len(sent_sends) == 2

            # 2) R3-P2-04: 无新持有者时，过期发送短租约（>10s）仍必须被 commit_periodic_cadence_in_pg 拒绝
            async with fac() as db:
                db.add(
                    KbBinding(
                        tenant_id="t-bf-r5",
                        kb_id="kb-bf-r5",
                        active_release_code="rel-v1",
                        active_generation=1,
                        backfill_generation=2,
                        backfill_watermark_json={"status": "queued", "retry_at": 0},
                        create_time=t0_naive,
                        update_time=t0_naive,
                        create_timestamp=int(t0),
                        update_timestamp=int(t0),
                        is_deleted=0,
                        status=1,
                    ),
                )
                await db.commit()
            async with fac() as db:
                bf_tok, _, _, _, bf_st = await claim_backfill_periodic_dispatch_in_pg(
                    db,
                    send_lease_seconds=10.0,
                    now_epoch=t0,
                    clock=lambda: t0_naive,
                )
            assert bf_st == "claimed"
            assert bf_tok is not None
            async with fac() as db:
                committed_late = await commit_periodic_cadence_in_pg(
                    db,
                    cadence_key="generation-backfill-10s",
                    token=bf_tok,
                    interval_seconds=10.0,
                    now_epoch=t0 + 11.0,
                )
            assert committed_late is False
        finally:
            await eng.dispose()

    asyncio.run(_run())


def test_pr33_r6_single_tx_pause_cross_task_spoofing_renew_deadline_and_p2_retry_protection(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PR33 R6 (Codex R4 5 项全覆盖): 单事务防跨步暂停覆盖、跨任务凭证伪造拦截、续租异常/阻塞硬截止、非退让重试不借 P1 槽。"""
    from app.services.publication.mutations import (
        _epoch_to_shanghai_naive,
        claim_side_task_execution_lease,
        release_side_task_lease,
        try_acquire_side_task_lease,
    )
    from app.tasks import ingest_tasks as ingest_tasks_mod

    async def _run() -> None:
        eng, fac = await _make_sqlite_session_factory(tmp_path, "r6_codex_r4")
        monkeypatch.setattr(db_session, "AsyncSessionLocal", fac)
        cfg = BaseConfig(
            ENV="test",
            REDIS_ENABLED=False,
            KB_INGEST_TOTAL_SLOTS=4,
            KB_INGEST_RESERVED_P1_SLOTS=1,
            KB_SCHEDULER_ORPHAN_GC_INTERVAL_SECONDS=3600.0,
        )
        t0 = 1_710_000_000.0
        t0_naive = _epoch_to_shanghai_naive(t0)
        try:
            # 1) Codex R4 P1-1: 调度器 A 在 due 检查后暂停，B 接管并完成孤儿清理（DELIVERED+3600s 冷却），A 恢复后零投递且不覆盖 DELIVERED
            sent_gc: list[dict[str, Any]] = []
            a_entered_due = asyncio.Event()
            release_a = asyncio.Event()
            orig_is_due = pg_dispatcher_mod.is_periodic_cadence_due_in_pg
            due_calls = {"n": 0}

            async def _paused_due(*args: Any, **kwargs: Any) -> bool:
                res = await orig_is_due(*args, **kwargs)
                due_calls["n"] += 1
                if due_calls["n"] == 1:
                    a_entered_due.set()
                    await release_a.wait()
                return res

            async def _spy_gc_send(task_name: str, *, kwargs: dict[str, Any] | None = None, queue: str, expires: Any = None, headers: Any = None) -> str:
                del task_name, queue, expires, headers
                sent_gc.append(dict(kwargs or {}))
                return f"gc-{len(sent_gc)}"

            monkeypatch.setattr(pg_dispatcher_mod, "is_periodic_cadence_due_in_pg", _paused_due)
            task_a = asyncio.create_task(pg_dispatcher_mod.run_periodic_scheduler_tick(settings=cfg, send_task_fn=_spy_gc_send, now_epoch=t0))
            await a_entered_due.wait()

            # B 正常认领并发送，Worker 立即完成结算
            res_b = await pg_dispatcher_mod.run_periodic_scheduler_tick(settings=cfg, send_task_fn=_spy_gc_send, now_epoch=t0 + 20.0)
            assert res_b["orphan_gc"]["status"] == "dispatched"
            assert len(sent_gc) == 1
            t21_naive = _epoch_to_shanghai_naive(t0 + 21.0)
            async with fac() as db:
                b_exec = await claim_side_task_execution_lease(
                    db,
                    **sent_gc[0],
                    expected_task_name=celery_module.BEAT_TASK_RECONCILE_ORPHAN_OBJECTS,
                    clock=lambda: t21_naive,
                )
                assert b_exec is not None
                assert (
                    await release_side_task_lease(db, lease_key="side_lease:orphan_gc", dispatch_token=b_exec, completed=True, clock=lambda: t21_naive) is True
                )

            # 放行 A：单事务认领必须看到 cooldown，零额外投递，且 side_lease:orphan_gc 仍保持 DELIVERED
            release_a.set()
            res_a = await task_a
            assert res_a["orphan_gc"]["status"] == "cooldown"
            assert len(sent_gc) == 1
            async with fac() as db:
                gc_row = (await db.execute(select(KbOutboxEvent).where(KbOutboxEvent.dedup_key == "side_lease:orphan_gc"))).scalar_one()
                assert gc_row.target_status == OutboxTargetStatus.DELIVERED.value
            monkeypatch.setattr(pg_dispatcher_mod, "is_periodic_cadence_due_in_pg", orig_is_due)

            # 2) Codex R4 P1-2: 孤儿清理拒绝词库租约键+凭证，词库任务拒绝伪造 tenant_id/build_uid
            now = shanghai_now(naive=True)
            async with fac() as db:
                lex_tok, _, _ = await try_acquire_side_task_lease(
                    db,
                    lease_key="side_lease:lexicon:spoof-1",
                    task_name=celery_module.TASK_EXTRACT_LEXICON_CANDIDATES,
                    payload={"tenant_id": "t-real", "kb_id": "kb-real", "doc_uid": "d-real", "build_uid": "spoof-1"},
                    total_slots=4,
                    reserved_p1_slots=1,
                    lease_seconds=120,
                    clock=lambda: now,
                )
            assert lex_tok is not None
            with pytest.raises(ValueError, match="side_lease:orphan_gc"):
                await ingest_tasks_mod._reconcile_orphan_objects_job(
                    lease_key="side_lease:lexicon:spoof-1",
                    dispatch_token=lex_tok,
                )
            # 词库任务使用错误的 tenant_id 尝试消费该凭证 -> 围栏拦截，零执行且凭证未被消费
            bad_lex = await ingest_tasks_mod._extract_document_lexicon_candidates_job(
                tenant_id="t-attacker",
                kb_id="kb-real",
                doc_uid="d-real",
                build_uid="spoof-1",
                lease_token=lex_tok,
            )
            assert bad_lex["status"] == "fenced_expired_lease"
            async with fac() as db:
                lex_row = (await db.execute(select(KbOutboxEvent).where(KbOutboxEvent.dedup_key == "side_lease:lexicon:spoof-1"))).scalar_one()
                assert lex_row.dispatch_token == lex_tok
                assert lex_row.target_status == OutboxTargetStatus.IN_FLIGHT.value

            # 3) Codex R4 P1-3: 续租持续抛错与永久阻塞两种故障下，旧任务都必须在 lease_seconds 硬截止处被取消
            for mode in ("error", "hang"):
                key_m = f"side_lease:lexicon:ttl-{mode}"
                async with fac() as db:
                    tok_m, _, _ = await try_acquire_side_task_lease(
                        db,
                        lease_key=key_m,
                        task_name=celery_module.TASK_EXTRACT_LEXICON_CANDIDATES,
                        payload={"build_uid": f"ttl-{mode}"},
                        total_slots=6,
                        reserved_p1_slots=1,
                        lease_seconds=120,
                        clock=lambda: now,
                    )
                assert tok_m is not None
                orig_renew = ingest_tasks_mod.renew_side_task_execution_lease
                hang_ev = asyncio.Event()

                async def _broken_renew(*_a: Any, _mode: str = mode, _ev: asyncio.Event = hang_ev, **_kw: Any) -> bool:
                    if _mode == "error":
                        raise RuntimeError("db_renew_down")
                    await _ev.wait()
                    return True

                monkeypatch.setattr(ingest_tasks_mod, "renew_side_task_execution_lease", _broken_renew)
                post_ttl_write = {"happened": False}

                async def _long_work(_assert_active: Any, _flag: dict[str, bool] = post_ttl_write) -> dict[str, Any]:
                    await asyncio.sleep(3.0)
                    _flag["happened"] = True
                    return {"ok": True}

                res_m = await ingest_tasks_mod._run_with_side_task_lease_fence(
                    lease_key=key_m,
                    dispatch_token=tok_m,
                    expected_task_name=celery_module.TASK_EXTRACT_LEXICON_CANDIDATES,
                    lease_seconds=0.35,
                    requeue_on_failure=True,
                    work_fn=_long_work,
                    renew_interval_seconds=0.05,
                )
                hang_ev.set()
                monkeypatch.setattr(ingest_tasks_mod, "renew_side_task_execution_lease", orig_renew)
                assert res_m["status"] == "aborted_lease_lost", f"mode={mode} 未在 TTL 截止处中止"
                assert post_ttl_write["happened"] is False

            # 4) Codex R4 P2-1: 普通孤儿清理发送失败进入 RETRY_WAIT(5s) 后，P2 满载且退让未满 300s 绝不借 P1 保留槽；满 300s 后才可借
            eng_p2, fac_p2 = await _make_sqlite_session_factory(tmp_path, "r6_p2_retry_guard")
            monkeypatch.setattr(db_session, "AsyncSessionLocal", fac_p2)
            try:

                async def _fail_send(*_a: Any, **_kw: Any) -> str:
                    raise ConnectionError("broker_down")

                fail_tick = await pg_dispatcher_mod.run_periodic_scheduler_tick(settings=cfg, send_task_fn=_fail_send, now_epoch=t0)
                assert fail_tick["orphan_gc"]["status"] == "dispatch_failed"

                # 填满全部 3 个共享 P2 槽（C=4, R=1 -> free_p2=0, free_total=1 仅剩 P1 保留槽）
                async with fac_p2() as db:
                    for _ in range(3):
                        await _seed_ingest_run_and_outbox(
                            db,
                            tenant_id="t-full",
                            priority=QoSPriority.P2_BULK,
                            run_status=IngestRunStatus.RUNNING,
                            outbox_status=OutboxTargetStatus.DELIVERED,
                            lease_expires_at=_epoch_to_shanghai_naive(t0 + 600.0),
                            created_at=t0_naive,
                        )
                    await db.commit()

                # T0 + 6s（已过 5s RETRY_WAIT，但远未满 300s 退让上限）：绝不能借 P1 保留槽
                recovered_early: list[str] = []

                async def _spy_rec(task_name: str, *, kwargs: dict[str, Any] | None = None, queue: str, expires: Any = None, headers: Any = None) -> str:
                    del kwargs, queue, expires, headers
                    recovered_early.append(task_name)
                    return f"rec-{len(recovered_early)}"

                early_res = await pg_dispatcher_mod.dispatch_pending_side_tasks_async(
                    settings=cfg,
                    send_task_fn=_spy_rec,
                    clock=lambda: _epoch_to_shanghai_naive(t0 + 6.0),
                )
                assert early_res["claimed"] == 0
                assert recovered_early == []

                # T0 + 305s（已超过 300s 退让上限且第 4 槽空闲）：允许借空闲 P1 槽完成恢复（N1+N2=4<=4）
                late_res = await pg_dispatcher_mod.dispatch_pending_side_tasks_async(
                    settings=cfg,
                    send_task_fn=_spy_rec,
                    clock=lambda: _epoch_to_shanghai_naive(t0 + 305.0),
                )
                assert late_res["dispatched"] == 1
                assert recovered_early == [celery_module.BEAT_TASK_RECONCILE_ORPHAN_OBJECTS]
            finally:
                await eng_p2.dispose()
        finally:
            await eng.dispose()

    asyncio.run(_run())


def test_pr33_r5_mandatory_backfill_credentials_and_broker_thread_budget(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PR33 R5 (R3-P2-02/R3-P2-03): 验证回填强制完整凭证拒绝劫持，以及持续阻塞时 Broker 守护线程数严守 <=16 上界。"""
    import threading
    import time as time_mod

    from app.services.releases.backfill_lease import reserve_backfill_dispatch_slot
    from app.services.releases.evolution import run_backfill_batch
    from app.tasks import ingest_tasks as ingest_tasks_mod

    async def _run() -> None:
        eng, fac = await _make_sqlite_session_factory(tmp_path, "r5_bf_and_threads")
        now = shanghai_now(naive=True)
        try:
            # 1) 两个绑定 A 与 B（C=1 下预留 B）：缺字段/空 token/错绑定/错 token/过期 token 均不得修改 B 的预留
            async with fac() as db:
                b_a = KbBinding(
                    tenant_id="t-bf",
                    kb_id="kb-a",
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
                )
                b_b = KbBinding(
                    tenant_id="t-bf",
                    kb_id="kb-b",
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
                )
                db.add_all([b_a, b_b])
                await db.commit()
                await db.refresh(b_a)
                await db.refresh(b_b)
                id_a, id_b = int(b_a.id), int(b_b.id)

            async with fac() as db:
                reserved, _, _ = await reserve_backfill_dispatch_slot(
                    db,
                    total_slots=1,
                    reserved_p1_slots=0,
                    dispatch_lease_seconds=30.0,
                )
            assert reserved is not None
            res_id, res_tok = reserved
            other_id = id_b if res_id == id_a else id_a

            # 缺字段 / 空凭证直接抛 ValueError
            with pytest.raises(ValueError, match="dispatch_token"):
                await ingest_tasks_mod._backfill_job(binding_id=res_id, dispatch_token="")
            with pytest.raises(ValueError, match="binding_id"):
                await ingest_tasks_mod._backfill_job(binding_id=0, dispatch_token=res_tok)

            dummy: Any = object()
            # 错绑定 ID / 错 token 均返回 None 且不篡改原预留
            async with fac() as db:
                assert await run_backfill_batch(db, storage=dummy, vector_store=dummy, model_gateway=dummy, binding_id=other_id, dispatch_token=res_tok) is None
                assert (
                    await run_backfill_batch(db, storage=dummy, vector_store=dummy, model_gateway=dummy, binding_id=res_id, dispatch_token="wrong-tok") is None
                )
                row = (await db.execute(select(KbBinding).where(KbBinding.id == res_id))).scalar_one()
                assert (row.backfill_watermark_json or {}).get("dispatch_token") == res_tok

            # 过期 dispatch_until 返回 None
            async with fac() as db:
                row = (await db.execute(select(KbBinding).where(KbBinding.id == res_id))).scalar_one()
                row.backfill_watermark_json = {**(row.backfill_watermark_json or {}), "dispatch_until": time_mod.time() - 5.0}
                await db.commit()
            async with fac() as db:
                assert await run_backfill_batch(db, storage=dummy, vector_store=dummy, model_gateway=dummy, binding_id=res_id, dispatch_token=res_tok) is None

            # 同一 (binding_id, dispatch_token) 被合法消费 1 次后，重复消息必须返回 None
            from app.services.releases import evolution as evolution_mod

            async with fac() as db:
                row = (await db.execute(select(KbBinding).where(KbBinding.id == res_id))).scalar_one()
                row.backfill_watermark_json = {**(row.backfill_watermark_json or {}), "dispatch_until": time_mod.time() + 60.0}
                await db.commit()

            async def _stub_page(*_a: Any, **_kw: Any) -> Any:
                return {"stub_ok": True}

            monkeypatch.setattr(evolution_mod, "_process_backfill_page", _stub_page)
            async with fac() as db:
                first_claim = await run_backfill_batch(db, storage=dummy, vector_store=dummy, model_gateway=dummy, binding_id=res_id, dispatch_token=res_tok)
            assert first_claim == {"stub_ok": True}
            async with fac() as db:
                dup_claim = await run_backfill_batch(db, storage=dummy, vector_store=dummy, model_gateway=dummy, binding_id=res_id, dispatch_token=res_tok)
            assert dup_claim is None

            # 2) R3-P2-03: 连续两轮各 16 个无限阻塞的 Broker 调用超时后，存活 loom-broker-daemon 线程数严守 <=16
            gate = threading.Event()
            try:
                monkeypatch.setattr(pg_dispatcher_mod.celery_app, "send_task", lambda *_a, **_kw: gate.wait())
                for _round in range(2):
                    results = await asyncio.gather(
                        *(
                            pg_dispatcher_mod.send_celery_task(
                                "loom_rag.ingest.run_document",
                                kwargs={},
                                queue="p1_fasttrack",
                                timeout_seconds=0.15,
                            )
                            for _ in range(pg_dispatcher_mod._BROKER_THREAD_LIMIT)
                        ),
                        return_exceptions=True,
                    )
                    assert all(isinstance(r, ConnectionError) for r in results)
                    live_broker_threads = [t for t in threading.enumerate() if t.name == "loom-broker-daemon" and t.is_alive()]
                    assert len(live_broker_threads) <= pg_dispatcher_mod._BROKER_THREAD_LIMIT
            finally:
                gate.set()
                await asyncio.sleep(0.05)
        finally:
            await eng.dispose()

    asyncio.run(_run())
