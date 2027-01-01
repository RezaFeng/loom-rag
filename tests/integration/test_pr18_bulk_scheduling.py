"""PR18 acceptance checks using an explicitly selected isolated Redis database."""

import asyncio
import os
from concurrent.futures import ProcessPoolExecutor
from datetime import UTC, datetime
from multiprocessing import get_context
from uuid import uuid4

import pytest
from redis.asyncio import Redis

from app.core.config import BaseConfig
from app.core.custom_exception import QoSDeferred, QoSWeightError
from app.core.enums import CircuitCompartment, QoSPriority
from app.integrations.qos import QoSGovernor

COMPARTMENT = CircuitCompartment.EMBEDDING


def _lease_in_process(url: str, pool: str, priority: QoSPriority, skew: float, count: int) -> list[str]:
    async def acquire() -> list[str]:
        async with Redis.from_url(url) as redis:
            settings = BaseConfig(
                REDIS_ENABLED=True,
                QOS_MODEL_POOL=pool,
                QOS_REDIS_RECOVERY_SECONDS=0.5,
                QOS_TOTAL_WEIGHT_CAPACITY=12,
                QOS_RESERVED_P0_WEIGHT=3,
                QOS_RESERVED_P1_WEIGHT=3,
            )
            governor = QoSGovernor.from_settings(settings, redis_client=redis, clock=lambda: skew)
            tokens = await asyncio.gather(*(governor.acquire(COMPARTMENT, priority) for _ in range(count)))
            return [token.member for token in tokens if token is not None]

    return asyncio.run(acquire())


def test_pr18_redis_shared_capacity_across_processes_and_recovery() -> None:
    """Verify 6/3/3 reservations, shared throttling, renewal, skew and empty takeover."""
    url = os.getenv("PR18_TEST_REDIS_URL")
    if url is None:
        pytest.skip("PR18_TEST_REDIS_URL must identify an isolated Redis database")
    pool = uuid4().hex
    settings = BaseConfig(
        REDIS_ENABLED=True,
        QOS_MODEL_POOL=pool,
        QOS_REDIS_RECOVERY_SECONDS=0.5,
        QOS_LEASE_TTL_SECONDS=1,
        QOS_TOTAL_WEIGHT_CAPACITY=12,
        QOS_RESERVED_P0_WEIGHT=3,
        QOS_RESERVED_P1_WEIGHT=3,
    )

    async def verify() -> None:
        async with Redis.from_url(url) as redis:
            governor = QoSGovernor.from_settings(settings, redis_client=redis)
            with pytest.raises(QoSDeferred, match="pool_recovery"):
                await governor.acquire_for_request(COMPARTMENT, QoSPriority.P2_BULK, 1)
            await asyncio.sleep(0.55)
            loop = asyncio.get_running_loop()
            all_tokens: list[str] = []
            with ProcessPoolExecutor(max_workers=4, mp_context=get_context("spawn")) as pool_executor:
                for priority, total in ((QoSPriority.P2_BULK, 6), (QoSPriority.P1_FASTTRACK, 3), (QoSPriority.P0_ONLINE, 3)):
                    results = await asyncio.gather(
                        *(loop.run_in_executor(pool_executor, _lease_in_process, url, pool, priority, skew, 3) for skew in (-1e10, 0.0, 1e10, 1e20))
                    )
                    assert sum(map(len, results)) == total
                    all_tokens.extend(token for group in results for token in group)
            assert (await governor.semaphore.snapshot_async())["total_used"] == 12
            for member in all_tokens:
                assert await governor.release(member)
            assert await governor.record_failure_async(COMPARTMENT, status_code=429)
            other = QoSGovernor.from_settings(settings, redis_client=redis)
            assert not await other.record_failure_async(COMPARTMENT, status_code=429)
            with pytest.raises(QoSDeferred, match="pool_cooldown"):
                await other.acquire_for_request(COMPARTMENT, QoSPriority.P2_BULK, 1)
            for priority in (QoSPriority.P0_ONLINE, QoSPriority.P1_FASTTRACK):
                token = await other.acquire_for_request(COMPARTMENT, priority, 1)
                async with other.active_request(token):
                    await asyncio.sleep(1.15)
                    assert (await governor.semaphore.snapshot_async())["total_used"] == 1
            # Remove only this isolated pool's keys to simulate taking over an empty Redis instance.
            keys = [key async for key in redis.scan_iter(match=f"*{pool}*")]
            await redis.delete(*keys)
            with pytest.raises(QoSDeferred, match="pool_recovery"):
                await governor.acquire_for_request(COMPARTMENT, QoSPriority.P2_BULK, 1)
            await asyncio.sleep(0.55)
            token = await governor.acquire_for_request(COMPARTMENT, QoSPriority.P2_BULK, 1)
            await governor.release(token)
            with pytest.raises(QoSDeferred, match="redis_unavailable"):
                await QoSGovernor.from_settings(settings).acquire_for_request(COMPARTMENT, QoSPriority.P2_BULK, 1)
            keys = [key async for key in redis.scan_iter(match=f"*{pool}*")]
            await redis.delete(*keys)

    asyncio.run(verify())


def test_pr18_shanghai_boundaries_and_bounded_wait() -> None:
    """Verify inclusive opening, exclusive closing and distinct transient/configuration errors."""
    now = [datetime(2026, 12, 29, tzinfo=UTC).timestamp() - 1]
    governor = QoSGovernor.from_settings(
        BaseConfig(
            REDIS_ENABLED=False,
            QOS_TOTAL_WEIGHT_CAPACITY=12,
            QOS_RESERVED_P0_WEIGHT=3,
            QOS_RESERVED_P1_WEIGHT=3,
            QOS_SHORT_WAIT_SECONDS=0.05,
        ),
        clock=lambda: now[0],
    )
    governor.update_runtime_policy(day_bulk_quota=2, night_bulk_quota=5)

    async def verify() -> None:
        for seconds, quota in ((0, 5), (1, 2), (43_199, 2), (1, 5)):
            now[0] += seconds
            token = await governor.acquire_for_request(COMPARTMENT, QoSPriority.P2_BULK, quota)
            with pytest.raises(QoSDeferred, match="pool_capacity"):
                await governor.acquire_for_request(COMPARTMENT, QoSPriority.P2_BULK, 1)
            assert await governor.release(token)
        with pytest.raises(QoSWeightError):
            await governor.acquire_for_request(COMPARTMENT, QoSPriority.P2_BULK, 6)
        governor.update_runtime_policy(pause_bulk=True)
        with pytest.raises(QoSDeferred, match="bulk_paused"):
            await governor.acquire_for_request(COMPARTMENT, QoSPriority.P2_BULK, 1)
        for prio in (QoSPriority.P0_ONLINE, QoSPriority.P1_FASTTRACK):
            assert await governor.acquire_for_request(COMPARTMENT, prio, 3)

    asyncio.run(verify())
