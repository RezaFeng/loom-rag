# -*- coding: utf-8 -*-
# @Time    : 2026-12-31 12:15:00
# @Author  : yangyuexiong
# @File    : test_pr33_three_process_convergence.py
"""PR33 单元测试：控制面零解析导入与两档低内存、重任务 Guard-Channel 准入、两级让行与 R==0 公平、轻量提示与零轮子残留。"""

from __future__ import annotations

import asyncio
import json
import subprocess
import sys
import threading
import time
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
    TransitionConflictKind,
)
from app.db import session as db_session
from app.models.base import Base, shanghai_now
from app.models.document import KbDocument, KbIngestRun
from app.models.operations import KbQosPolicy
from app.models.outbox import KbOutboxEvent
from app.models.release import KbBinding
from app.services.ingestion.admission import (
    epoch_to_shanghai_naive,
    get_heavy_slot_occupancy,
    shanghai_naive_to_epoch,
)
from app.services.ingestion.transitions import claim_run, renew_lease_and_progress
from app.services.publication.mutations import (
    claim_pending_ingest_outbox_unified,
    settle_ingest_dispatch_claims_batch,
)
from app.services.releases.queries import has_claimable_backfill_binding
from app.tasks import celery_app as celery_module
from app.tasks import pg_dispatcher as pg_dispatcher_mod
from app.utils.uuid_tools import generate_uuid7

REPO_ROOT = Path(__file__).resolve().parents[2]


class _FakeRedis:
    """支持 SET NX EX 的内存 Redis 替身，用于验证轻量回填提示冷却与整点 GC 桶去重。"""

    def __init__(self) -> None:
        self._store: dict[str, tuple[str, float | None]] = {}
        self.now_epoch: float = 1_750_000_000.0

    def _evict_expired(self) -> None:
        expired = [k for k, (_, exp) in self._store.items() if exp is not None and exp <= self.now_epoch]
        for k in expired:
            self._store.pop(k, None)

    async def set(
        self,
        key: str,
        value: str,
        *,
        nx: bool = False,
        ex: int | None = None,
    ) -> bool:
        self._evict_expired()
        if nx and key in self._store:
            return False
        exp = (self.now_epoch + float(ex)) if ex is not None else None
        self._store[key] = (str(value), exp)
        return True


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
    updated_at: Any = None,
) -> tuple[str, int]:
    now = created_at or shanghai_now(naive=True)
    upd = updated_at or now
    now_ts = int(shanghai_naive_to_epoch(now))
    upd_ts = int(shanghai_naive_to_epoch(upd))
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
            update_time=upd,
            create_timestamp=now_ts,
            update_timestamp=upd_ts,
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
            update_time=upd,
            create_timestamp=now_ts,
            update_timestamp=upd_ts,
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
        update_time=upd,
        create_timestamp=now_ts,
        update_timestamp=upd_ts,
        is_deleted=0,
        status=1,
    )
    db.add(ev)
    await db.flush()
    return run_uid, int(ev.id)


async def _seed_backfill_binding(
    db: AsyncSession,
    *,
    tenant_id: str = "t-bf",
    kb_id: str = "kb-bf",
    watermark: dict[str, Any],
    updated_at: Any,
) -> KbBinding:
    ts = int(shanghai_naive_to_epoch(updated_at))
    binding = KbBinding(
        tenant_id=tenant_id,
        kb_id=kb_id,
        active_release_code="rel-v1",
        active_generation=1,
        backfill_generation=2,
        target_release_code="rel-v2",
        backfill_watermark_json=dict(watermark),
        create_time=updated_at,
        update_time=updated_at,
        create_timestamp=ts,
        update_timestamp=ts,
        is_deleted=0,
        status=1,
    )
    db.add(binding)
    await db.flush()
    return binding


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


def test_pr33_ac01_outbox_delivery_two_tier_rss_and_lazy_runtime() -> None:
    """PR33-AC01: 验证常规 STATUS_SWITCH 零 qdrant/numpy 且 < 150 MiB，惰性 DELETE_VERSION < 240 MiB 且零解析栈。"""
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
        "def _rss_mib():\n"
        "    return round(next(int(l.split()[1]) for l in open('/proc/self/status') if l.startswith('VmRSS:')) / 1024.0, 2)\n"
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
        "            res_sw = await dispatch_single_outbox_event(db, ev, settings=cfg)\n"
        "            rss_normal = _rss_mib()\n"
        "            normal_forbid = ('qdrant_client', 'numpy', 'haystack', 'polars', 'app.documents.decoders', 'office_oxide')\n"
        "            loaded_normal = [m for m in normal_forbid if any(k == m or k.startswith(m + '.') for k in sys.modules)]\n"
        "            ev2 = KbOutboxEvent(\n"
        "                tenant_id='t1', kb_id='kb1', doc_uid='doc-2', doc_version=1,\n"
        "                dedup_key='del-ver-1', event_type=OutboxEventType.DELETE_VERSION.value,\n"
        "                payload_json={'doc_uid': 'doc-2', 'generation': 1, 'retired_build_uids': []},\n"
        "                target_mask=1, done_mask=0, target_status=OutboxTargetStatus.PENDING.value, retry_count=0,\n"
        "                create_time=now, update_time=now, create_timestamp=int(now.timestamp()),\n"
        "                update_timestamp=int(now.timestamp()), is_deleted=0, status=1,\n"
        "            )\n"
        "            db.add(ev2); await db.commit(); await db.refresh(ev2)\n"
        "            res_del = await dispatch_single_outbox_event(db, ev2, settings=cfg)\n"
        "            rss_maint = _rss_mib()\n"
        "            parse_forbid = ('haystack', 'polars', 'app.documents.decoders', 'office_oxide')\n"
        "            loaded_parse = [m for m in parse_forbid if any(k == m or k.startswith(m + '.') for k in sys.modules)]\n"
        "        await eng.dispose()\n"
        "        return {\n"
        "            'sw_acked': res_sw.get('acked'), 'del_acked': res_del.get('acked'),\n"
        "            'rss_normal': rss_normal, 'rss_maint': rss_maint,\n"
        "            'loaded_normal': loaded_normal, 'loaded_parse': loaded_parse,\n"
        "        }\n"
        "print(json.dumps(asyncio.run(_run())))\n"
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
    assert payload["sw_acked"] is True
    assert payload["loaded_normal"] == []
    assert payload["rss_normal"] < 150.0
    assert payload["loaded_parse"] == []
    assert payload["rss_maint"] < 240.0


def test_pr33_ac02_guard_channel_slot_math_backfill_complement_and_clamp(tmp_path: Path) -> None:
    """PR33-AC02: 验证 Guard-Channel 槽位数学、运行中回填占槽、异常空租约回填恢复互补与 C=1 钳制。"""

    async def _run() -> None:
        now = shanghai_now(naive=True)
        now_epoch = shanghai_naive_to_epoch(now)

        # Case A: 纯 P1 突发吃满 4/4
        eng_a, fac_a = await _make_sqlite_session_factory(tmp_path, "guard_p1_burst")
        try:
            async with fac_a() as db:
                for i in range(6):
                    await _seed_ingest_run_and_outbox(db, tenant_id=f"t-{i % 2}", priority=QoSPriority.P1_FASTTRACK, created_at=now)
                await db.commit()
            async with fac_a() as db:
                claimed, act_p1, act_p2, yielded = await claim_pending_ingest_outbox_unified(
                    db,
                    total_slots=4,
                    reserved_p1_slots=1,
                    clock=lambda: now,
                )
            assert len(claimed) == 4
            assert (act_p1, act_p2, yielded) == (4, 0, False)
        finally:
            await eng_a.dispose()

        # Case B: 纯 P2 洪峰受 C-R=3 限制，新 P1 命中第 4 预留槽
        eng_b, fac_b = await _make_sqlite_session_factory(tmp_path, "guard_p2_cap")
        try:
            async with fac_b() as db:
                for i in range(6):
                    await _seed_ingest_run_and_outbox(db, tenant_id=f"tb-{i % 2}", priority=QoSPriority.P2_BULK, created_at=now)
                await db.commit()
            async with fac_b() as db:
                claimed_p2, act_p1, act_p2, yielded = await claim_pending_ingest_outbox_unified(
                    db,
                    total_slots=4,
                    reserved_p1_slots=1,
                    clock=lambda: now,
                )
            assert len(claimed_p2) == 3
            assert (act_p1, act_p2, yielded) == (0, 3, False)

            async with fac_b() as db:
                p1_uid, _ = await _seed_ingest_run_and_outbox(db, tenant_id="t-fast", priority=QoSPriority.P1_FASTTRACK, created_at=now)
                await db.commit()
            async with fac_b() as db:
                claimed_p1, act_p1_end, act_p2_end, _ = await claim_pending_ingest_outbox_unified(
                    db,
                    total_slots=4,
                    reserved_p1_slots=1,
                    clock=lambda: now,
                )
            assert [ev.run_uid for ev in claimed_p1] == [p1_uid]
            assert (act_p1_end, act_p2_end) == (1, 3)
        finally:
            await eng_b.dispose()

        # Case C: 运行中未过期 KbBinding 占 N2；已过期或 lease_until=None 的 KbBinding(running) 不占槽且可被恢复探测命中
        eng_c, fac_c = await _make_sqlite_session_factory(tmp_path, "guard_backfill_complement")
        try:
            async with fac_c() as db:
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
                # 1 个运行中未过期回填（应占 1 个 N2 槽）
                await _seed_backfill_binding(
                    db,
                    tenant_id="tc",
                    kb_id="kb-running-valid",
                    watermark={"status": "running", "claim": "c-valid", "lease_until": now_epoch + 300.0},
                    updated_at=now,
                )
                # 1 个异常缺失 lease_until 的 running 回填（不占槽，但必须可认领恢复）
                await _seed_backfill_binding(
                    db,
                    tenant_id="tc",
                    kb_id="kb-running-null-lease",
                    watermark={"status": "running", "claim": "c-corrupt"},
                    updated_at=now,
                )
                await db.commit()

            async with fac_c() as db:
                occ_p1, occ_p2 = await get_heavy_slot_occupancy(db, clock=lambda: now)
                assert (occ_p1, occ_p2) == (0, 2)
                assert await has_claimable_backfill_binding(db, allow_bulk=True, clock=lambda: now) is True
        finally:
            await eng_c.dispose()

        # Case D: C=1, R=1 安全钳制 -> R=0
        eng_d, fac_d = await _make_sqlite_session_factory(tmp_path, "guard_clamp")
        try:
            async with fac_d() as db:
                p2_uid, _ = await _seed_ingest_run_and_outbox(db, tenant_id="td", priority=QoSPriority.P2_BULK, created_at=now)
                await db.commit()
            async with fac_d() as db:
                claimed_d, act_p1_d, act_p2_d, _ = await claim_pending_ingest_outbox_unified(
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


def test_pr33_ac02_dispatch_token_fencing_batch_settle_and_renew_fence(tmp_path: Path) -> None:
    """PR33-AC02: 验证过期 IN_FLIGHT 拒收并回退 PENDING、先到 Worker 提升 DELIVERED、批结算过期拒收与续租过期拒收。"""

    async def _run() -> None:
        eng, fac = await _make_sqlite_session_factory(tmp_path, "dispatch_fence")
        now = shanghai_now(naive=True)
        try:
            async with fac() as db:
                run_a, ev_a = await _seed_ingest_run_and_outbox(db, tenant_id="t1", priority=QoSPriority.P2_BULK, created_at=now)
                run_b, _ = await _seed_ingest_run_and_outbox(db, tenant_id="t1", priority=QoSPriority.P1_FASTTRACK, created_at=now + timedelta(seconds=1))
                await db.commit()

            async with fac() as db:
                claimed_a, _, _, _ = await claim_pending_ingest_outbox_unified(
                    db,
                    total_slots=1,
                    reserved_p1_slots=0,
                    lease_seconds=15,
                    clock=lambda: now + timedelta(seconds=2),
                )
            assert len(claimed_a) == 1
            tok_a = claimed_a[0].dispatch_token

            # 过期批结算必须被围栏拒绝
            t_expired = now + timedelta(seconds=18)
            async with fac() as db:
                settled = await settle_ingest_dispatch_claims_batch(
                    db,
                    settlements=[(claimed_a[0], None)],
                    clock=lambda: t_expired,
                )
            assert settled == set()

            # 过期后高优 B 抢到唯一槽位
            async with fac() as db:
                claimed_b, _, _, _ = await claim_pending_ingest_outbox_unified(
                    db,
                    total_slots=1,
                    reserved_p1_slots=0,
                    lease_seconds=15,
                    clock=lambda: t_expired,
                )
            assert [ev.run_uid for ev in claimed_b] == [run_b]
            tok_b = claimed_b[0].dispatch_token

            # 迟到消息 A 被围栏拒绝并回退 PENDING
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
            async with fac() as db:
                ev_row_a = await db.get(KbOutboxEvent, ev_a)
                assert ev_row_a is not None
                assert ev_row_a.target_status == OutboxTargetStatus.PENDING.value

            # 有效期内 Worker 先到认领 B 并提升 DELIVERED；续租过 TTL 后必须被拒收
            t_claim_b = t_expired + timedelta(seconds=1)
            async with fac() as db:
                res_b = await claim_run(
                    db,
                    tenant_id="t1",
                    kb_id="kb-pr33",
                    run_uid=run_b,
                    worker_owner="worker@fast",
                    expected_dispatch_token=tok_b,
                    lease_ttl_seconds=10,
                    clock=lambda: t_claim_b,
                    auto_commit=True,
                )
            assert res_b.applied is True
            assert res_b.data is not None

            # 同 owner 返回 REPLAY_IDEMPOTENT；不同 Worker PID 重复投递必须被 STALE_EPOCH_FENCED 拦截
            async with fac() as db:
                dup_b = await claim_run(
                    db,
                    tenant_id="t1",
                    kb_id="kb-pr33",
                    run_uid=run_b,
                    worker_owner="worker@fast",
                    expected_dispatch_token=tok_b,
                    lease_ttl_seconds=10,
                    clock=lambda: t_claim_b + timedelta(seconds=1),
                    auto_commit=True,
                )
            assert dup_b.applied is False
            assert dup_b.conflict_kind == TransitionConflictKind.REPLAY_IDEMPOTENT

            async with fac() as db:
                other_b = await claim_run(
                    db,
                    tenant_id="t1",
                    kb_id="kb-pr33",
                    run_uid=run_b,
                    worker_owner="worker@other-pid",
                    expected_dispatch_token=tok_b,
                    lease_ttl_seconds=10,
                    clock=lambda: t_claim_b + timedelta(seconds=1),
                    auto_commit=True,
                )
            assert other_b.applied is False
            assert other_b.conflict_kind == TransitionConflictKind.STALE_EPOCH_FENCED

            # 过期续租必须失败
            async with fac() as db:
                late_renew = await renew_lease_and_progress(
                    db,
                    tenant_id="t1",
                    kb_id="kb-pr33",
                    run_uid=run_b,
                    worker_owner="worker@fast",
                    expected_epoch=res_b.data.run_epoch,
                    lease_ttl_seconds=60,
                    clock=lambda: t_claim_b + timedelta(seconds=15),
                    auto_commit=True,
                )
            assert late_renew.applied is False
            assert late_renew.conflict_kind == TransitionConflictKind.STALE_EPOCH_FENCED
        finally:
            await eng.dispose()

    asyncio.run(_run())


def test_pr33_ac03_aged_backfill_two_level_yield_and_cooldown_protection(tmp_path: Path) -> None:
    """PR33-AC03: 验证老化回填触发两级预算让行（ingest_budget=F-1 且 p2_ingest_budget=F2-1），冷却期内 P1/P2 入库均不得抢槽。"""

    async def _run() -> None:
        now = shanghai_now(naive=True)
        eng, fac = await _make_sqlite_session_factory(tmp_path, "backfill_yield")
        try:
            async with fac() as db:
                # 1 个运行中 P1 + 2 个运行中 P2 -> C=4, R=1 => F=1, F2=1
                await _seed_ingest_run_and_outbox(
                    db,
                    tenant_id="t1",
                    priority=QoSPriority.P1_FASTTRACK,
                    run_status=IngestRunStatus.RUNNING,
                    outbox_status=OutboxTargetStatus.DELIVERED,
                    lease_expires_at=now + timedelta(seconds=120),
                    created_at=now,
                )
                for _ in range(2):
                    await _seed_ingest_run_and_outbox(
                        db,
                        tenant_id="t2",
                        priority=QoSPriority.P2_BULK,
                        run_status=IngestRunStatus.RUNNING,
                        outbox_status=OutboxTargetStatus.DELIVERED,
                        lease_expires_at=now + timedelta(seconds=120),
                        created_at=now,
                    )
                # 就绪 P1 + 较晚老化的 P2 入库（70s）+ 更早老化的回填（120s）
                await _seed_ingest_run_and_outbox(db, tenant_id="t1", priority=QoSPriority.P1_FASTTRACK, created_at=now)
                await _seed_ingest_run_and_outbox(
                    db,
                    tenant_id="t2",
                    priority=QoSPriority.P2_BULK,
                    created_at=now - timedelta(seconds=70),
                )
                await _seed_backfill_binding(
                    db,
                    tenant_id="t-bf",
                    kb_id="kb-aged",
                    watermark={"status": "queued", "retry_at": 0, "scanned": 0},
                    updated_at=now - timedelta(seconds=120),
                )
                await db.commit()

            # 连续两次派发（模拟 10s 回填提示冷却期内再次 tick）：均必须让出唯一槽位，P1/P2 入库都拿到 0 条
            for offset_s in (0, 2):
                tick_now = now + timedelta(seconds=offset_s)
                async with fac() as db:
                    claimed, act_p1, act_p2, yielded = await claim_pending_ingest_outbox_unified(
                        db,
                        total_slots=4,
                        reserved_p1_slots=1,
                        p2_starvation_age_seconds=60,
                        clock=lambda t=tick_now: t,  # type: ignore[misc]
                    )
                assert claimed == []
                assert (act_p1, act_p2, yielded) == (1, 2, True)
        finally:
            await eng.dispose()

    asyncio.run(_run())


def test_pr33_ac03_r_zero_best_effort_fairness_without_starvation(tmp_path: Path) -> None:
    """PR33-AC03: 验证 R == 0（含 C == 1）存在就绪 P1 时基于现有时间戳尽力交替公平，既不饿死 P2 也不让 P2 反饿 P1。"""

    async def _run() -> None:
        now = shanghai_now(naive=True)
        eng, fac = await _make_sqlite_session_factory(tmp_path, "r_zero_fair")
        try:
            async with fac() as db:
                # 已完成的历史记录：最近一次派发是 P2（t-10s），P1 在更早（t-20s）=> last_p1_ts < last_p2_ts
                await _seed_ingest_run_and_outbox(
                    db,
                    tenant_id="t1",
                    priority=QoSPriority.P1_FASTTRACK,
                    run_status=IngestRunStatus.SUCCEEDED,
                    outbox_status=OutboxTargetStatus.DELIVERED,
                    created_at=now - timedelta(seconds=20),
                    updated_at=now - timedelta(seconds=20),
                )
                await _seed_ingest_run_and_outbox(
                    db,
                    tenant_id="t2",
                    priority=QoSPriority.P2_BULK,
                    run_status=IngestRunStatus.SUCCEEDED,
                    outbox_status=OutboxTargetStatus.DELIVERED,
                    created_at=now - timedelta(seconds=10),
                    updated_at=now - timedelta(seconds=10),
                )
                # 当前就绪：1 个 P1 + 1 个已等待 90s 的老化 P2
                p1_uid, _ = await _seed_ingest_run_and_outbox(db, tenant_id="t1", priority=QoSPriority.P1_FASTTRACK, created_at=now)
                p2_uid, _ = await _seed_ingest_run_and_outbox(
                    db,
                    tenant_id="t2",
                    priority=QoSPriority.P2_BULK,
                    created_at=now - timedelta(seconds=90),
                )
                await db.commit()

            # 第 1 轮：刚跑过 P2（last_p1 < last_p2），C=1, R=0 下应先放行 P1（防止 P2 反饿 P1）
            async with fac() as db:
                c1, p1_1, p2_1, yielded_1 = await claim_pending_ingest_outbox_unified(
                    db,
                    total_slots=1,
                    reserved_p1_slots=0,
                    p2_starvation_age_seconds=60,
                    clock=lambda: now,
                )
            assert [ev.run_uid for ev in c1] == [p1_uid]
            assert (p1_1, p2_1, yielded_1) == (1, 0, False)

            # 模拟该 P1 完成（释放槽位）且又来了新 P1，此时 last_p1_ts == now >= last_p2_ts
            t_next = now + timedelta(seconds=5)
            async with fac() as db:
                run_row = (await db.execute(select(KbIngestRun).where(KbIngestRun.run_uid == p1_uid))).scalar_one()
                run_row.run_status = IngestRunStatus.SUCCEEDED.value
                await _seed_ingest_run_and_outbox(db, tenant_id="t1", priority=QoSPriority.P1_FASTTRACK, created_at=t_next)
                await db.commit()

            # 第 2 轮：last_p1_ts >= last_p2_ts，老化 P2 获得这一槽
            async with fac() as db:
                c2, p1_2, p2_2, yielded_2 = await claim_pending_ingest_outbox_unified(
                    db,
                    total_slots=1,
                    reserved_p1_slots=0,
                    p2_starvation_age_seconds=60,
                    clock=lambda: t_next,
                )
            assert [ev.run_uid for ev in c2] == [p2_uid]
            assert (p1_2, p2_2, yielded_2) == (0, 1, False)
        finally:
            await eng.dispose()

    asyncio.run(_run())


def test_pr33_ac04_periodic_hints_backfill_idle_cooldown_and_hourly_gc_bucket(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PR33-AC04: 验证轻量背景提示（空闲零回填消息、有目标发无参提示+10s 冷却、pause_bulk 过滤、整点桶尽力触发 GC）。"""

    async def _run() -> None:
        monkeypatch.setattr(pg_dispatcher_mod, "_last_backfill_hint_epoch", 0.0)
        monkeypatch.setattr(pg_dispatcher_mod, "_last_orphan_gc_bucket", None)
        eng, fac = await _make_sqlite_session_factory(tmp_path, "periodic_hints")
        monkeypatch.setattr(db_session, "AsyncSessionLocal", fac)
        fake_redis = _FakeRedis()
        cfg = BaseConfig(
            ENV="test",
            REDIS_ENABLED=False,
            KB_INGEST_TOTAL_SLOTS=4,
            KB_INGEST_RESERVED_P1_SLOTS=1,
        )
        sent: list[tuple[str, str, dict[str, Any]]] = []

        async def _spy_send(task_name: str, *, kwargs: dict[str, Any] | None = None, queue: str, expires: Any = None, headers: Any = None) -> str:
            del expires, headers
            sent.append((task_name, queue, dict(kwargs or {})))
            return f"task-{len(sent)}"

        base_epoch = 1_750_000_000.0
        fake_redis.now_epoch = base_epoch
        try:
            # 1. 空库：回填静默 idle_no_binding；整点桶首次触发 1 次无参 GC
            r1 = await pg_dispatcher_mod.run_periodic_hints_tick(
                settings=cfg,
                send_task_fn=_spy_send,
                redis_client=fake_redis,
                clock=lambda: epoch_to_shanghai_naive(base_epoch),
            )
            assert r1["backfill"]["status"] == "idle_no_binding"
            assert r1["orphan_gc"]["status"] == "dispatched"
            assert sent == [(celery_module.BEAT_TASK_RECONCILE_ORPHAN_OBJECTS, celery_module.QUEUE_MAINTENANCE, {})]

            # 2. 同小时内再次 tick -> GC 进入 cooldown，绝不重复发送
            fake_redis.now_epoch = base_epoch + 60.0
            r2 = await pg_dispatcher_mod.run_periodic_hints_tick(
                settings=cfg,
                send_task_fn=_spy_send,
                redis_client=fake_redis,
                clock=lambda: epoch_to_shanghai_naive(base_epoch + 60.0),
            )
            assert r2["orphan_gc"]["status"] == "cooldown"
            assert len(sent) == 1

            # 3. 写入 pause_bulk 租户的回填绑定 -> 视为无可认领目标
            now_sh = epoch_to_shanghai_naive(base_epoch + 60.0)
            async with fac() as db:
                db.add(
                    KbQosPolicy(
                        tenant_id="t-paused",
                        policy_scope="default",
                        day_bulk_quota=2,
                        night_bulk_quota=4,
                        pause_bulk=True,
                        create_time=now_sh,
                        update_time=now_sh,
                        create_timestamp=int(base_epoch + 60.0),
                        update_timestamp=int(base_epoch + 60.0),
                        is_deleted=0,
                        status=1,
                    ),
                )
                await _seed_backfill_binding(
                    db,
                    tenant_id="t-paused",
                    kb_id="kb-paused",
                    watermark={"status": "queued", "retry_at": 0},
                    updated_at=now_sh,
                )
                await db.commit()
            r_paused = await pg_dispatcher_mod.run_periodic_hints_tick(
                settings=cfg,
                send_task_fn=_spy_send,
                redis_client=fake_redis,
                clock=lambda: now_sh,
            )
            assert r_paused["backfill"]["status"] == "idle_no_binding"

            # 4. 写入正常租户可认领回填绑定 -> 发送无参 TASK_BACKFILL 提示，10s 内二次 tick 进入 cooldown，11s 后可再发
            async with fac() as db:
                await _seed_backfill_binding(
                    db,
                    tenant_id="t-live",
                    kb_id="kb-live",
                    watermark={"status": "queued", "retry_at": 0},
                    updated_at=now_sh,
                )
                await db.commit()
            r_bf1 = await pg_dispatcher_mod.run_periodic_hints_tick(
                settings=cfg,
                send_task_fn=_spy_send,
                redis_client=fake_redis,
                clock=lambda: epoch_to_shanghai_naive(base_epoch + 60.0),
            )
            assert r_bf1["backfill"]["status"] == "dispatched"
            assert sent[-1] == (celery_module.TASK_BACKFILL, celery_module.QUEUE_P2_BULK, {})

            fake_redis.now_epoch = base_epoch + 65.0
            r_bf_cd = await pg_dispatcher_mod.run_periodic_hints_tick(
                settings=cfg,
                send_task_fn=_spy_send,
                redis_client=fake_redis,
                clock=lambda: epoch_to_shanghai_naive(base_epoch + 65.0),
            )
            assert r_bf_cd["backfill"]["status"] == "cooldown"

            fake_redis.now_epoch = base_epoch + 71.0
            r_bf2 = await pg_dispatcher_mod.run_periodic_hints_tick(
                settings=cfg,
                send_task_fn=_spy_send,
                redis_client=fake_redis,
                clock=lambda: epoch_to_shanghai_naive(base_epoch + 71.0),
            )
            assert r_bf2["backfill"]["status"] == "dispatched"

            # 5. 跨入下一个 UTC 小时桶 -> GC 重新触发 1 次
            next_hour = base_epoch + 3600.0
            fake_redis.now_epoch = next_hour
            r_next_hr = await pg_dispatcher_mod.run_periodic_hints_tick(
                settings=cfg,
                send_task_fn=_spy_send,
                redis_client=fake_redis,
                clock=lambda: epoch_to_shanghai_naive(next_hour),
            )
            assert r_next_hr["orphan_gc"]["status"] == "dispatched"
            assert sent[-1] == (celery_module.BEAT_TASK_RECONCILE_ORPHAN_OBJECTS, celery_module.QUEUE_MAINTENANCE, {})
        finally:
            await eng.dispose()

    asyncio.run(_run())


def test_pr33_ac04_bounded_broker_threads_and_immediate_backfill_yield_wakeup() -> None:
    """PR33-AC04: 验证 BoundedSemaphore(16) 防守护线程泄漏与 ingest_dispatch_loop 收到 yielded_to_backfill 立即发提示。"""

    async def _run() -> None:
        # 1) 验证 ingest_dispatch_loop 在 yielded_to_backfill=True 时立即触发 backfill_hint_fn
        stop_event = asyncio.Event()
        wakeup_event = asyncio.Event()
        hint_calls = {"count": 0}

        async def _fake_dispatch(**_kwargs: Any) -> dict[str, Any]:
            stop_event.set()
            return {"claimed": 0, "dispatched": 0, "failed": 0, "yielded_to_backfill": True}

        async def _fake_hint() -> dict[str, Any]:
            hint_calls["count"] += 1
            return {"backfill": {"status": "dispatched"}}

        await pg_dispatcher_mod.ingest_dispatch_loop(
            stop_event,
            wakeup_event,
            poll_interval=10.0,
            batch_size=10,
            lease_seconds=15,
            dispatch_fn=_fake_dispatch,
            backfill_hint_fn=_fake_hint,
        )
        assert hint_calls["count"] == 1

        # 2) 验证 BoundedSemaphore(16) 在全部槽位被慢 Broker 卡住时直接超时拒绝第 17 个，不泄漏并发额度
        release_evt = threading.Event()
        started_count = 0
        lock = threading.Lock()

        def _slow_broker() -> str:
            nonlocal started_count
            with lock:
                started_count += 1
            release_evt.wait(timeout=2.0)
            return "done"

        try:
            hung = [
                asyncio.create_task(pg_dispatcher_mod._run_in_bounded_daemon_thread(0.15, _slow_broker)) for _ in range(pg_dispatcher_mod._BROKER_THREAD_LIMIT)
            ]
            # 等全部 16 个守护线程启动并占满信号量
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline:
                with lock:
                    if started_count >= pg_dispatcher_mod._BROKER_THREAD_LIMIT:
                        break
                await asyncio.sleep(0.01)
            with pytest.raises(TimeoutError, match="已达上限"):
                await pg_dispatcher_mod._run_in_bounded_daemon_thread(0.15, _slow_broker)
            results = await asyncio.gather(*hung, return_exceptions=True)
            assert all(isinstance(r, TimeoutError) for r in results)
        finally:
            release_evt.set()
            # 等守护线程归还全部信号量，避免污染后续测试
            await asyncio.sleep(0.05)

    asyncio.run(_run())


def test_pr33_ac07_compose_config_and_zero_wheel_residue() -> None:
    """PR33-AC07: 验证 Compose、配置类、源码与枚举彻底退役旧四服务、旧配置项与自造旁路/周期轮子。"""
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
    for removed_attr in (
        "KB_DISPATCH_P1_IN_FLIGHT",
        "KB_DISPATCH_P2_IN_FLIGHT",
        "KB_SCHEDULER_BACKFILL_INTERVAL_SECONDS",
        "KB_SCHEDULER_ORPHAN_GC_INTERVAL_SECONDS",
    ):
        assert not hasattr(cfg, removed_attr), f"BaseConfig 禁止残留 {removed_attr}"
    assert cfg.KB_INGEST_TOTAL_SLOTS == 4
    assert cfg.KB_INGEST_RESERVED_P1_SLOTS == 1
    assert cfg.KB_INGEST_P2_STARVATION_AGE_SECONDS == 60

    assert not hasattr(OutboxEventType, "SIDE_TASK_LEASE")
    assert not (REPO_ROOT / "app" / "services" / "releases" / "backfill_lease.py").exists()

    # 校验 evolution.py 零 Python time() 比较（全部使用锁后 PG 时钟）
    evo_src = (REPO_ROOT / "app" / "services" / "releases" / "evolution.py").read_text(encoding="utf-8")
    assert "from time import time" not in evo_src

    # 校验 Compose 与 .env.compose.example 零退役配置残留
    env_example = (REPO_ROOT / ".env.compose.example").read_text(encoding="utf-8")
    compose_raw = (REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    for retired_var in (
        "CELERY_P1_AUTOSCALE",
        "CELERY_P2_AUTOSCALE",
        "KB_DISPATCH_P1_IN_FLIGHT",
        "KB_DISPATCH_P2_IN_FLIGHT",
        "KB_SCHEDULER_BACKFILL_INTERVAL_SECONDS",
        "KB_SCHEDULER_ORPHAN_GC_INTERVAL_SECONDS",
    ):
        assert retired_var not in env_example
        assert retired_var not in compose_raw

    # 反例：恢复非空 beat_schedule 必须被 validate_celery_topology 拦截
    regressed = celery_module.create_celery_app()
    regressed.conf.beat_schedule = {"legacy": {"task": celery_module.TASK_BACKFILL, "schedule": 10.0}}
    errors = celery_module.validate_celery_topology(app_instance=regressed)
    assert any("beat_schedule" in msg for msg in errors)
