# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 23:30:00
# @Author  : yangyuexiong
# @File    : test_stage3_runtime_fixes.py
"""Stage 3 运行时、QoS、Outbox 局部重试死信、蓝绿零黑窗与发布事务原子性专项单元测试。"""

import asyncio
import base64
import io
from copy import deepcopy
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient
from PIL import Image
from sqlalchemy import select, update

from app.core.config import BaseConfig
from app.core.custom_exception import CustomException
from app.core.enums import (
    CircuitCompartment,
    CircuitState,
    DocumentIngestStatus,
    IngestRunStatus,
    OutboxEventType,
    QoSPriority,
    VisionProviderKind,
)
from app.db import session as db_session
from app.integrations.model_gateway import ModelGatewayHTTPError
from app.integrations.qos import (
    CompartmentCircuitBreaker,
    QoSGovernor,
    WeightedLeaseSemaphore,
    WindowedMinRttAimd,
)
from app.integrations.storage import RustFSClient
from app.integrations.vision_spi import (
    MinerUProvider,
    PaddleOCRProvider,
    QwenVlmFallbackProvider,
    VisionBlock,
    VisionPageResult,
    VisionProviderRegistry,
    build_vision_cache_key,
    compute_image_sha256,
    escape_markdown_table_cell,
    render_vision_table_markdown,
)
from app.models.base import shanghai_now
from app.models.document import KbDocBuild, KbDocument, KbIngestRun
from app.models.outbox import KbOutboxEvent
from app.models.release import KbBinding, KbRelease
from app.pipelines.contracts import ChunkRecord
from app.pipelines.templates import DEFAULT_RELEASE_DEFINITION
from app.services.publication.delivery import (
    MAX_OUTBOX_RETRIES,
    OUTBOX_STATUS_FAILED,
    claim_pending_outbox_batch,
    dispatch_single_outbox_event,
    enqueue_outbox_event,
)
from app.services.releases import ensure_default_binding, publish_kb_release
from app.tasks import celery_app as celery_module
from app.tasks import ingest_tasks
from app.utils.uuid_tools import deterministic_uuid5, generate_uuid7
from tests.fakes import FakeMineruClient, paddle_block, paddle_layout_response
from tests.ingest_support import ExistingIndexGateway, create_ingest_app, submit_with_test_worker


def _build_test_governor(*, failure_threshold: int = 2) -> QoSGovernor:
    """构造用于单元测试的内存态 QoSGovernor 实例。"""
    return QoSGovernor(
        semaphore=WeightedLeaseSemaphore(total_capacity=12, reserved_p0=4, reserved_p1=4),
        aimd=WindowedMinRttAimd(initial_window=4, min_window=1, max_window=4, throttle_lock_seconds=5.0),
        circuit_breaker=CompartmentCircuitBreaker(failure_threshold=failure_threshold, recovery_timeout_seconds=30.0),
    )


def test_vision_registry_qos_acquire_success_failure_release_and_lifespan_wiring(
    isolated_db: Path,
    isolated_rustfs_local_dir: Path,
) -> None:
    """验证 VisionProviderRegistry 接入 QoSGovernor 的租约申请/释放、成功与失败记账，以及 lifespan 装配。"""
    del isolated_db

    async def _run() -> None:
        governor = _build_test_governor(failure_threshold=2)
        observed_active_leases: list[int] = []

        def _ok_transport(_payload: dict[str, Any]) -> dict[str, Any]:
            # 调用进行中应持有 PADDLEOCR 分舱租约，退出后必须释放
            observed_active_leases.append(governor.semaphore.snapshot()["active_leases"])
            return paddle_layout_response(
                [[paddle_block("text", "Clean vision parsed content", [20, 20, 500, 100])]],
            )

        registry = VisionProviderRegistry(
            providers=[PaddleOCRProvider(transport=_ok_transport)],
            qos_governor=governor,
        )

        res = await registry.recognize_page(
            b"\x89PNG\r\n\x1a\nQOS_OK_PAGE",
            page_no=1,
            priority=QoSPriority.P1_FASTTRACK,
            use_cache=False,
        )
        assert res.plain_text() == "Clean vision parsed content"
        assert observed_active_leases == [1]
        assert governor.semaphore.snapshot()["active_leases"] == 0
        assert governor.aimd.base_rtt is not None
        assert governor.circuit_breaker.get_state(CircuitCompartment.VISION_PADDLEOCR) == CircuitState.CLOSED

        # 1. 首次 P2_BULK 命中 429：记录失败、触发离线冷却，且不泄漏租约
        throttle_calls = 0

        def _throttle_transport(_payload: dict[str, Any]) -> dict[str, Any]:
            nonlocal throttle_calls
            throttle_calls += 1
            raise ModelGatewayHTTPError(status_code=429, message="rate limited")

        failing_registry = VisionProviderRegistry(
            providers=[PaddleOCRProvider(transport=_throttle_transport)],
            qos_governor=governor,
        )
        with pytest.raises(CustomException) as exc_info:
            await failing_registry.recognize_page(
                b"\x89PNG\r\n\x1a\nQOS_FAIL_PAGE",
                page_no=1,
                priority=QoSPriority.P2_BULK,
                use_cache=False,
            )
        assert exc_info.value.custom_code == 50201
        assert throttle_calls == 1
        assert governor.semaphore.snapshot()["active_leases"] == 0
        assert governor.aimd.is_in_cooldown() is True

        # 冷却期内后续 P2_BULK 请求直接被 QoS 拒绝，不再触发底层调用
        with pytest.raises(CustomException) as cooled_exc:
            await failing_registry.recognize_page(
                b"\x89PNG\r\n\x1a\nQOS_FAIL_PAGE_2",
                page_no=1,
                priority=QoSPriority.P2_BULK,
                use_cache=False,
            )
        assert cooled_exc.value.custom_code == 50201
        assert throttle_calls == 1

        # 2. P1_FASTTRACK 不受 P2 冷却阻塞；再失败一次后达到熔断阈值（2），打开 VISION 熔断器
        with pytest.raises(CustomException) as p1_fail_exc:
            await failing_registry.recognize_page(
                b"\x89PNG\r\n\x1a\nQOS_FAIL_P1",
                page_no=1,
                priority=QoSPriority.P1_FASTTRACK,
                use_cache=False,
            )
        assert p1_fail_exc.value.custom_code == 50201
        assert throttle_calls == 2
        assert governor.semaphore.snapshot()["active_leases"] == 0
        assert governor.circuit_breaker.get_state(CircuitCompartment.VISION_PADDLEOCR) == CircuitState.OPEN

        # 熔断打开后即使提供方恢复正常，QoS 也应直接拒绝（不再调用底层传输）
        called_while_open = 0

        def _never_called(_payload: dict[str, Any]) -> dict[str, Any]:
            nonlocal called_while_open
            called_while_open += 1
            return paddle_layout_response([[paddle_block("text", "should not run")]])

        blocked_registry = VisionProviderRegistry(
            providers=[PaddleOCRProvider(transport=_never_called)],
            qos_governor=governor,
        )
        with pytest.raises(CustomException) as blocked_exc:
            await blocked_registry.recognize_page(
                b"\x89PNG\r\n\x1a\nQOS_BLOCKED_PAGE",
                page_no=1,
                priority=QoSPriority.P1_FASTTRACK,
                use_cache=False,
            )
        assert blocked_exc.value.custom_code == 50201
        assert called_while_open == 0

    asyncio.run(_run())

    # 验证 lifespan 启动时将同一 app.state.qos_governor 注入 ModelGatewayClient 与 VisionProviderRegistry
    app = create_ingest_app(
        BaseConfig(
            ENV="test",
            RUSTFS_LOCAL_DIR=str(isolated_rustfs_local_dir),
            KB_VISION_PROVIDERS=["paddleocr"],
        ),
        inject_fakes=False,
    )
    with TestClient(app):
        assert app.state.qos_governor is not None
        assert app.state.model_gateway is not None
        assert app.state.vision_registry is not None
        assert app.state.model_gateway.qos_governor is app.state.qos_governor
        assert app.state.vision_registry.qos_governor is app.state.qos_governor


def test_vision_cache_key_isolation_prefer_layout_and_markdown_table_rendering(
    isolated_rustfs_local_dir: Path,
) -> None:
    """验证 (provider_kind, model_ver, sha256, page_no) 缓存隔离、prefer_layout 透传与表格 Markdown 渲染转义。"""

    async def _run() -> None:
        storage = RustFSClient(enabled=False, local_dir=isolated_rustfs_local_dir)
        png_buf = io.BytesIO()
        Image.new("RGB", (64, 48), (245, 245, 245)).save(png_buf, format="PNG")
        same_raw_bytes = png_buf.getvalue()
        digest = compute_image_sha256(same_raw_bytes)

        # 缓存键包含 provider_kind / model_ver / sha256 / page_no，且彼此严格隔离
        k_p1_v1 = build_vision_cache_key(VisionProviderKind.PADDLEOCR, digest, page_no=1, model_ver="ocr-v1")
        k_p2_v1 = build_vision_cache_key(VisionProviderKind.PADDLEOCR, digest, page_no=2, model_ver="ocr-v1")
        k_p1_v2 = build_vision_cache_key(VisionProviderKind.PADDLEOCR, digest, page_no=1, model_ver="ocr-v2")
        k_mineru_p1_v1 = build_vision_cache_key(VisionProviderKind.MINERU, digest, page_no=1, model_ver="ocr-v1")
        assert len({k_p1_v1, k_p2_v1, k_p1_v2, k_mineru_p1_v1}) == 4
        assert "ocr-v1" in k_p1_v1
        assert "_p1.json" in k_p1_v1
        assert "_p2.json" in k_p2_v1

        calls: list[dict[str, Any]] = []

        def _paddle_transport(payload: dict[str, Any]) -> dict[str, Any]:
            calls.append(payload)
            call_idx = len(calls)
            return paddle_layout_response(
                [[paddle_block("text", f"paddle-call{call_idx}", [30, 30, 600, 150])]],
            )

        mineru_client = FakeMineruClient(
            lambda call_idx, _img: [
                {
                    "type": "text",
                    "bbox": [0.1, 0.1, 0.9, 0.2],
                    "angle": 0,
                    "content": f"mineru-layout=True-call{call_idx}",
                },
            ],
        )

        def _vlm_transport(_payload: dict[str, Any]) -> dict[str, Any]:
            return {"choices": [{"message": {"content": "fallback"}}]}

        registry = VisionProviderRegistry(
            providers=[
                PaddleOCRProvider(transport=_paddle_transport, model_ver="ocr-v1"),
                MinerUProvider(mineru_client=mineru_client, model_ver="mineru-v2"),
                QwenVlmFallbackProvider(transport=_vlm_transport),
            ],
            storage=storage,
        )

        # 相同原始字节（不拼接 #page=N 破坏字节流），page_no=1 与 page_no=2 必须隔离缓存
        r_p1 = await registry.recognize_page(same_raw_bytes, page_no=1, use_cache=True)
        r_p2 = await registry.recognize_page(same_raw_bytes, page_no=2, use_cache=True)
        assert r_p1.cached is False
        assert r_p2.cached is False
        assert r_p1.plain_text() != r_p2.plain_text()
        assert base64.b64decode(calls[0]["file"]) == same_raw_bytes
        assert base64.b64decode(calls[1]["file"]) == same_raw_bytes
        assert calls[0]["fileType"] == 1
        assert calls[0]["visualize"] is False

        # 再次读取 page_no=1 命中缓存，且指定不同 model_ver 时必须未命中并重新解析
        r_p1_hit = await registry.recognize_page(same_raw_bytes, page_no=1, use_cache=True)
        assert r_p1_hit.cached is True
        assert r_p1_hit.plain_text() == r_p1.plain_text()
        assert len(calls) == 2

        r_p1_new_ver = await registry.recognize_page(same_raw_bytes, page_no=1, model_ver="ocr-v2", use_cache=True)
        assert r_p1_new_ver.cached is False
        assert len(calls) == 3

        # prefer_layout=True 路由至 MinerU（mineru-vl-utils）并返回真实块级 bbox
        layout_res = await registry.recognize_page(
            same_raw_bytes,
            page_no=1,
            prefer_layout=True,
            use_cache=False,
        )
        assert layout_res.provider_kind == VisionProviderKind.MINERU
        assert "mineru-layout=True" in layout_res.plain_text()
        assert layout_res.blocks[0].bbox == [100, 100, 900, 200]
        assert len(mineru_client.calls) == 1

    asyncio.run(_run())

    # 验证视觉表格 Markdown 渲染保留 title 且转义单元格中的管道符 | -> \|
    assert escape_markdown_table_cell("A | B\nC") == r"A \| B C"
    table_dict = {
        "title": "表 3-1 参数对照表",
        "headers": ["指标名称", "取值范围 | 单位"],
        "rows": [
            ["吞吐量", "100 | 200 req/s"],
            ["延迟", "P99 <= 50ms"],
        ],
    }
    rendered_table = render_vision_table_markdown(table_dict)
    assert "表 3-1 参数对照表" in rendered_table
    assert r"取值范围 \| 单位" in rendered_table
    assert r"100 \| 200 req/s" in rendered_table

    page_res = VisionPageResult(
        page_no=1,
        blocks=[
            VisionBlock(kind="paragraph", text="性能指标摘要", bbox=[20, 20, 800, 80]),
            VisionBlock(
                kind="table",
                title="表 3-1 参数对照表",
                table_rows=[
                    ["指标名称", "取值范围 | 单位"],
                    ["吞吐量", "100 | 200 req/s"],
                    ["延迟", "P99 <= 50ms"],
                ],
                text=render_vision_table_markdown(table_dict),
                bbox=[20, 100, 900, 400],
            ),
        ],
        provider_kind=VisionProviderKind.MINERU,
    )
    rendered_md = page_res.to_markdown()
    assert rendered_md.startswith("性能指标摘要")
    assert "### 表 3-1 参数对照表" in rendered_md
    assert r"| 吞吐量 | 100 \| 200 req/s |" in rendered_md


def test_ingest_tasks_worker_loop_beat_names_reconcile_redispatch_crash_and_p2_cooldown(
    isolated_db: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证 run_in_worker_loop、beat_schedule 任务名一致、自愈重派发、崩溃计数记录与 p2_bulk 冷却退避。"""
    del isolated_db

    # 1. DOMAIN-006：Beat 仅调度周期维护任务，不重复 pg-dispatcher；任务名仍与注册表完全一致
    beat_tasks = {entry["task"] for entry in celery_module.celery_app.conf.beat_schedule.values()}
    assert celery_module.BEAT_TASK_RECONCILE_ORPHAN_OBJECTS in beat_tasks
    assert celery_module.BEAT_TASK_RECONCILE_STALE_DOCUMENTS not in beat_tasks
    assert celery_module.BEAT_TASK_DISPATCH_OUTBOX_BATCH not in beat_tasks
    assert ingest_tasks.reconcile_stale_documents_task.name == celery_module.BEAT_TASK_RECONCILE_STALE_DOCUMENTS
    assert ingest_tasks.dispatch_outbox_batch_task.name == celery_module.BEAT_TASK_DISPATCH_OUTBOX_BATCH
    assert celery_module.BEAT_TASK_RECONCILE_STALE_DOCUMENTS in celery_module.celery_app.tasks
    assert celery_module.BEAT_TASK_DISPATCH_OUTBOX_BATCH in celery_module.celery_app.tasks

    # 2. _run_async 必须经由 run_in_worker_loop 执行，而非每次 asyncio.run
    worker_loop_calls: list[str] = []

    def _spy_run_in_worker_loop(coro: Any) -> Any:
        worker_loop_calls.append("called")
        return celery_module.run_in_worker_loop(coro)

    monkeypatch.setattr(ingest_tasks, "run_in_worker_loop", _spy_run_in_worker_loop)

    async def _sample_coro() -> str:
        return "loop-ok"

    assert ingest_tasks._run_async(_sample_coro()) == "loop-ok"
    assert worker_loop_calls == ["called"]

    # 3. reconcile_stale_documents_async 必须重派发到期重入队任务，并跳过已转入 POISONED 的文档
    async def _verify_reconcile_and_crash_and_cooldown() -> None:
        now = shanghai_now(naive=True)
        stale_ts = now - timedelta(seconds=180)
        doc_requeue_uid = generate_uuid7()
        run_requeue_uid = generate_uuid7()
        build_requeue_uid = generate_uuid7()
        doc_poison_uid = generate_uuid7()
        run_poison_uid = generate_uuid7()
        build_poison_uid = generate_uuid7()

        async with db_session.AsyncSessionLocal() as db:
            db.add(
                KbDocument(
                    doc_uid=doc_requeue_uid,
                    tenant_id="tenant-t3",
                    kb_id="kb-t3",
                    client_doc_id="stale-requeue",
                    title="stale-requeue.md",
                    mime_type="text/markdown",
                    doc_sha256="a" * 64,
                    raw_object_key="raw/a.md",
                    ingest_status=DocumentIngestStatus.PROCESSING.value,
                    processing_epoch=2,
                    crash_count=1,
                    heartbeat_time=stale_ts,
                ),
            )
            db.add(
                KbDocBuild(
                    tenant_id="tenant-t3",
                    kb_id="kb-t3",
                    doc_uid=doc_requeue_uid,
                    doc_version=1,
                    generation=1,
                    build_uid=build_requeue_uid,
                    run_uid=run_requeue_uid,
                    run_epoch=2,
                    release_code="default@1",
                    build_status="STAGING",
                    raw_object_key="raw/a.md",
                ),
            )
            db.add(
                KbIngestRun(
                    run_uid=run_requeue_uid,
                    tenant_id="tenant-t3",
                    kb_id="kb-t3",
                    doc_uid=doc_requeue_uid,
                    doc_version=1,
                    generation=1,
                    release_code="default@1",
                    build_uid=build_requeue_uid,
                    run_epoch=2,
                    run_status=IngestRunStatus.RUNNING.value,
                    current_stage="executing_pipeline",
                    worker_owner="worker-dead-1",
                    heartbeat_time=stale_ts,
                    lease_expires_at=stale_ts,
                    crash_count=1,
                ),
            )
            db.add(
                KbDocument(
                    doc_uid=doc_poison_uid,
                    tenant_id="tenant-t3",
                    kb_id="kb-t3",
                    client_doc_id="stale-poison",
                    title="stale-poison.md",
                    mime_type="text/markdown",
                    doc_sha256="b" * 64,
                    raw_object_key="raw/b.md",
                    ingest_status=DocumentIngestStatus.PROCESSING.value,
                    processing_epoch=4,
                    crash_count=3,
                    heartbeat_time=stale_ts,
                ),
            )
            db.add(
                KbDocBuild(
                    tenant_id="tenant-t3",
                    kb_id="kb-t3",
                    doc_uid=doc_poison_uid,
                    doc_version=1,
                    generation=1,
                    build_uid=build_poison_uid,
                    run_uid=run_poison_uid,
                    run_epoch=4,
                    release_code="default@1",
                    build_status="STAGING",
                    raw_object_key="raw/b.md",
                ),
            )
            db.add(
                KbIngestRun(
                    run_uid=run_poison_uid,
                    tenant_id="tenant-t3",
                    kb_id="kb-t3",
                    doc_uid=doc_poison_uid,
                    doc_version=1,
                    generation=1,
                    release_code="default@1",
                    build_uid=build_poison_uid,
                    run_epoch=4,
                    run_status=IngestRunStatus.RUNNING.value,
                    current_stage="executing_pipeline",
                    worker_owner="worker-dead-2",
                    heartbeat_time=stale_ts,
                    lease_expires_at=stale_ts,
                    crash_count=3,
                ),
            )
            await db.commit()

        dispatched_calls: list[dict[str, Any]] = []

        async def _spy_dispatch_msg(msg: Any) -> str:
            async with db_session.AsyncSessionLocal() as consumer:
                status = await consumer.scalar(select(KbIngestRun.run_status).where(KbIngestRun.run_uid == msg.run_uid))
                assert status == IngestRunStatus.QUEUED.value
            dispatched_calls.append(msg.to_payload())
            return f"task-{msg.run_uid}"

        monkeypatch.setattr(ingest_tasks, "dispatch_ingest_message", _spy_dispatch_msg)
        reconcile_summary = await ingest_tasks.reconcile_stale_documents_async(
            stale_timeout_seconds=60,
        )
        assert reconcile_summary["requeued_doc_uids"] == [doc_requeue_uid]
        assert reconcile_summary["poisoned_doc_uids"] == [doc_poison_uid]
        # PR06-DOM-004: enqueue_due_retry 已写入 DISPATCH_INGEST 发件箱，对账器不重复直投；由 dispatch_ingest_outbox_async 单次投递
        assert reconcile_summary["dispatched_tasks"] == []

        dispatch_summary = await ingest_tasks.dispatch_ingest_outbox_async()
        assert dispatch_summary["dispatched"] == 1
        assert len(dispatched_calls) == 1
        assert dispatched_calls[0]["doc_uid"] == doc_requeue_uid
        assert dispatched_calls[0]["run_uid"] == run_requeue_uid
        assert dispatched_calls[0]["queue"] == celery_module.QUEUE_P2_BULK

        # 4. p2_bulk 在 QoSGovernor 冷却期必须干净延后而不认领执行
        cooled_governor = _build_test_governor()
        cooled_governor.aimd.record_throttle(status_code=429)
        deferred = await ingest_tasks.execute_ingest_job(
            "tenant-t3",
            "kb-t3",
            doc_requeue_uid,
            run_requeue_uid,
            qos_governor=cooled_governor,
            is_bulk=True,
        )
        assert deferred["status"] == "deferred_cooldown"
        assert deferred["retry_after_seconds"] >= 1

        # 5. 未捕获异常崩溃必须通过 reclaim_expired_attempt 递增 crash_count 并转入 RETRY_WAIT
        crash_doc_uid = generate_uuid7()
        crash_run_uid = generate_uuid7()
        crash_build_uid = generate_uuid7()
        async with db_session.AsyncSessionLocal() as db:
            db.add(
                KbDocument(
                    doc_uid=crash_doc_uid,
                    tenant_id="tenant-t3",
                    kb_id="kb-t3",
                    client_doc_id="crash-doc",
                    title="crash-doc.md",
                    mime_type="text/markdown",
                    doc_sha256="d" * 64,
                    raw_object_key="raw/d.md",
                    ingest_status=DocumentIngestStatus.PROCESSING.value,
                    processing_epoch=5,
                    crash_count=1,
                ),
            )
            db.add(
                KbDocBuild(
                    tenant_id="tenant-t3",
                    kb_id="kb-t3",
                    doc_uid=crash_doc_uid,
                    doc_version=1,
                    generation=1,
                    build_uid=crash_build_uid,
                    run_uid=crash_run_uid,
                    run_epoch=5,
                    release_code="default@1",
                    build_status="STAGING",
                    raw_object_key="raw/d.md",
                ),
            )
            db.add(
                KbIngestRun(
                    run_uid=crash_run_uid,
                    tenant_id="tenant-t3",
                    kb_id="kb-t3",
                    doc_uid=crash_doc_uid,
                    doc_version=1,
                    generation=1,
                    release_code="default@1",
                    build_uid=crash_build_uid,
                    run_epoch=5,
                    run_status=IngestRunStatus.RUNNING.value,
                    current_stage="executing_pipeline",
                    worker_owner="worker-crash",
                    heartbeat_time=now,
                    lease_expires_at=now + timedelta(seconds=60),
                    crash_count=1,
                ),
            )
            await db.commit()

        from app.services.ingestion import worker_runner

        async def _boom_hook(*args: Any, **kwargs: Any) -> Any:
            del args, kwargs
            raise RuntimeError("simulated worker segfault")

        with pytest.raises(RuntimeError, match="simulated worker segfault"):
            await worker_runner.run_ingest_worker_job(
                db_session.AsyncSessionLocal,
                tenant_id="tenant-t3",
                kb_id="kb-t3",
                doc_uid=crash_doc_uid,
                run_uid=crash_run_uid,
                worker_id="worker-crash",
                before_stage_hook=_boom_hook,
            )

        async with db_session.AsyncSessionLocal() as db:
            after_crash = (await db.execute(select(KbIngestRun).where(KbIngestRun.run_uid == crash_run_uid))).scalar_one()
            assert after_crash.crash_count == 2
            assert after_crash.run_status == IngestRunStatus.RETRY_WAIT.value

    asyncio.run(_verify_reconcile_and_crash_and_cooldown())


def test_outbox_partial_retry_only_resends_retryable_chunks_and_dead_letters(
    isolated_db: Path,
    isolated_rustfs_local_dir: Path,
) -> None:
    """验证 Outbox 局部失败仅重发 retryable_chunk_ids，以及永久失败与超过 MAX_OUTBOX_RETRIES 时死信终态。"""
    del isolated_db
    from tests.fakes import DeterministicEmbeddingGateway
    from tests.fakes.docpack_helper import write_test_docpack

    async def _run() -> None:
        tenant_id = "tenant-ob"
        kb_id = "kb-ob"
        doc_uid = generate_uuid7()
        build_uid = generate_uuid7()
        c1_uid = generate_uuid7()
        c2_uid = generate_uuid7()
        c3_uid = generate_uuid7()
        storage = RustFSClient(enabled=False, local_dir=isolated_rustfs_local_dir)
        fake_emb = DeterministicEmbeddingGateway()

        chunks = [
            ChunkRecord(
                chunk_uid=cid,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_uid,
                doc_version=1,
                build_uid=build_uid,
                chunk_index=idx,
                node_id=f"n{idx + 1}",
                parent_node_id=None,
                doc_title="partial-retry.md",
                heading_path="Section 1",
                chunk_text=f"chunk body {idx}",
                raw_text=f"chunk body {idx}",
                page_start=1,
                std_code=None,
                doc_year=None,
                tag_facets=[],
                prov_boxes=[],
                token_count=4,
            )
            for idx, cid in enumerate((c1_uid, c2_uid, c3_uid))
        ]
        docpack_key = await write_test_docpack(
            storage,
            tenant_id=tenant_id,
            kb_id=kb_id,
            doc_uid=doc_uid,
            doc_version=1,
            build_uid=build_uid,
            chunks=chunks,
        )

        async with db_session.AsyncSessionLocal() as db:
            db.add(
                KbDocBuild(
                    build_uid=build_uid,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    doc_uid=doc_uid,
                    doc_version=1,
                    generation=1,
                    release_code="rel-default-v1",
                    raw_object_key=f"raw/{doc_uid}.md",
                    docpack_object_key=docpack_key,
                    chunk_count=3,
                ),
            )
            ev_partial = await enqueue_outbox_event(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_uid,
                doc_version=1,
                build_uid=build_uid,
                dedup_key=deterministic_uuid5("ob-partial", doc_uid),
                event_type=OutboxEventType.UPSERT_INDEX,
                payload={"doc_uid": doc_uid, "build_uid": build_uid},
                auto_commit=False,
            )
            await db.commit()
            partial_event_id = int(ev_partial.id)

        from app.services.publication.indexer import build_chunk_doc_id

        d1_id = build_chunk_doc_id(build_uid, 0)
        d2_id = build_chunk_doc_id(build_uid, 1)
        d3_id = build_chunk_doc_id(build_uid, 2)
        sent_batches: list[list[str]] = []

        class _PartialRetryGateway(ExistingIndexGateway):
            """首次仅让 d2 返回 429 临时失败，第二次仅接收 d2 并返回 201。"""

            async def bulk_write(self, actions: list[dict[str, Any]]) -> dict[str, Any]:
                ids = [item["index"]["_id"] for item in actions if "index" in item]
                sent_batches.append(ids)
                if len(sent_batches) == 1:
                    return {
                        "errors": True,
                        "items": [
                            {"index": {"_id": d1_id, "status": 201}},
                            {
                                "index": {
                                    "_id": d2_id,
                                    "status": 429,
                                    "error": {"type": "es_rejected_execution_exception", "reason": "queue full"},
                                },
                            },
                            {"index": {"_id": d3_id, "status": 201}},
                        ],
                    }
                return {
                    "errors": False,
                    "items": [{"index": {"_id": cid, "status": 201}} for cid in ids],
                }

        partial_gw = _PartialRetryGateway()
        async with db_session.AsyncSessionLocal() as db:
            ev = (await db.execute(select(KbOutboxEvent).where(KbOutboxEvent.id == partial_event_id))).scalar_one()
            r1 = await dispatch_single_outbox_event(
                db,
                ev,
                opensearch_gateway=partial_gw,  # type: ignore[arg-type]
                storage_client=storage,
                model_gateway=fake_emb,  # type: ignore[arg-type]
            )
            assert r1["acked"] is False
            assert r1["dead_lettered"] is False
            assert r1["retryable_ids"] == [d2_id]
            await db.refresh(ev)
            assert ev.payload_json["retryable_chunk_ids"] == [d2_id]

            # 释放退避锁并重试：必须只发送 d2_id，不得重发已成功的 d1_id / d3_id
            ev.locked_until = None
            ev.next_retry_at = None
            await db.commit()
            r2 = await dispatch_single_outbox_event(
                db,
                ev,
                opensearch_gateway=partial_gw,  # type: ignore[arg-type]
                storage_client=storage,
                model_gateway=fake_emb,  # type: ignore[arg-type]
            )
            assert r2["acked"] is True
            assert sent_batches == [[d1_id, d2_id, d3_id], [d2_id]]

        # 场景 2：仅余 permanent_failures -> 立即标记终态 FAILED 死信，不再被认领
        async with db_session.AsyncSessionLocal() as db:
            ev_perm = await enqueue_outbox_event(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_uid,
                doc_version=1,
                build_uid=build_uid,
                dedup_key=deterministic_uuid5("ob-perm", doc_uid),
                event_type=OutboxEventType.UPSERT_INDEX,
                payload={"doc_uid": doc_uid, "build_uid": build_uid},
            )
            perm_event_id = int(ev_perm.id)

        class _PermanentFailureGateway(ExistingIndexGateway):
            """返回 400 mapper_parsing_exception 永久错误。"""

            async def bulk_write(self, actions: list[dict[str, Any]]) -> dict[str, Any]:
                ids = [item["index"]["_id"] for item in actions if "index" in item]
                return {
                    "errors": True,
                    "items": [
                        {
                            "index": {
                                "_id": cid,
                                "status": 400,
                                "error": {"type": "mapper_parsing_exception", "reason": "invalid field"},
                            },
                        }
                        for cid in ids
                    ],
                }

        async with db_session.AsyncSessionLocal() as db:
            ev = (await db.execute(select(KbOutboxEvent).where(KbOutboxEvent.id == perm_event_id))).scalar_one()
            r_perm = await dispatch_single_outbox_event(
                db,
                ev,
                opensearch_gateway=_PermanentFailureGateway(),  # type: ignore[arg-type]
                storage_client=storage,
                model_gateway=fake_emb,  # type: ignore[arg-type]
            )
            assert r_perm["acked"] is False
            assert r_perm["dead_lettered"] is True
            assert r_perm["status"] == OUTBOX_STATUS_FAILED
            await db.refresh(ev)
            assert ev.payload_json["status"] == OUTBOX_STATUS_FAILED
            assert ev.payload_json["dead_lettered"] is True
            assert ev.locked_until is None

        async with db_session.AsyncSessionLocal() as db:
            assert await claim_pending_outbox_batch(db, batch_size=20) == []

        # 场景 3：连续临时失败达到 MAX_OUTBOX_RETRIES=5 后死信终态，不再无限重试
        assert MAX_OUTBOX_RETRIES == 5
        async with db_session.AsyncSessionLocal() as db:
            ev_max = await enqueue_outbox_event(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                doc_uid=doc_uid,
                doc_version=1,
                build_uid=build_uid,
                dedup_key=deterministic_uuid5("ob-max-retry", doc_uid),
                event_type=OutboxEventType.UPSERT_INDEX,
                payload={"doc_uid": doc_uid, "build_uid": build_uid},
            )
            max_event_id = int(ev_max.id)

        class _Always503Gateway(ExistingIndexGateway):
            """持续返回 503 临时故障。"""

            async def bulk_write(self, actions: list[dict[str, Any]]) -> dict[str, Any]:
                ids = [item["index"]["_id"] for item in actions if "index" in item]
                return {
                    "errors": True,
                    "items": [
                        {
                            "index": {
                                "_id": cid,
                                "status": 503,
                                "error": {"type": "unavailable_shards_exception", "reason": "no primary"},
                            },
                        }
                        for cid in ids
                    ],
                }

        always_503 = _Always503Gateway()
        for attempt in range(1, MAX_OUTBOX_RETRIES + 1):
            async with db_session.AsyncSessionLocal() as db:
                claimed = await claim_pending_outbox_batch(db, batch_size=20)
                assert [int(item.id) for item in claimed] == [max_event_id]
                res = await dispatch_single_outbox_event(
                    db,
                    claimed[0],
                    opensearch_gateway=always_503,  # type: ignore[arg-type]
                    storage_client=storage,
                    model_gateway=fake_emb,  # type: ignore[arg-type]
                    backoff_seconds=0,
                )
                assert res["acked"] is False
                assert res["retry_count"] == attempt
                assert res["dead_lettered"] is (attempt >= MAX_OUTBOX_RETRIES)
                if attempt < MAX_OUTBOX_RETRIES:
                    await db.execute(
                        update(KbOutboxEvent).where(KbOutboxEvent.id == max_event_id).values(locked_until=None),
                    )
                    await db.commit()

        async with db_session.AsyncSessionLocal() as db:
            dead_row = (await db.execute(select(KbOutboxEvent).where(KbOutboxEvent.id == max_event_id))).scalar_one()
            assert dead_row.retry_count == MAX_OUTBOX_RETRIES
            assert dead_row.payload_json["status"] == OUTBOX_STATUS_FAILED
            assert dead_row.payload_json["dead_lettered"] is True
            assert await claim_pending_outbox_batch(db, batch_size=20) == []

    asyncio.run(_run())


def test_blue_green_staging_preserves_old_version_on_os_503_and_promotes_on_ack(
    isolated_db: Path,
    isolated_rustfs_local_dir: Path,
) -> None:
    """验证蓝绿发布在 OpenSearch 503 时保留旧版零黑窗，确认后提升新版并为旧构建入队 DELETE_VERSION。"""
    del isolated_db

    class _ToggleOpenSearchGateway(ExistingIndexGateway):
        """可切换成功与 503 故障的模拟 OpenSearch 网关。"""

        def __init__(self) -> None:
            self.fail_upsert = False
            self.deleted_ids: list[str] = []
            self.indexed_docs: dict[str, dict[str, Any]] = {}

        async def bulk_write(self, actions: list[dict[str, Any]], *, refresh: bool = False) -> dict[str, Any]:
            del refresh
            if any("delete" in item for item in actions):
                del_ids = [item["delete"]["_id"] for item in actions if "delete" in item]
                self.deleted_ids.extend(del_ids)
                for cid in del_ids:
                    self.indexed_docs.pop(cid, None)
                return {
                    "errors": False,
                    "items": [{"delete": {"_id": cid, "status": 200}} for cid in del_ids],
                }

            idx_ids = [item["index"]["_id"] for item in actions if "index" in item]
            if self.fail_upsert:
                return {
                    "errors": True,
                    "items": [
                        {
                            "index": {
                                "_id": cid,
                                "status": 503,
                                "error": {"type": "unavailable_shards_exception", "reason": "cluster red"},
                            },
                        }
                        for cid in idx_ids
                    ],
                }
            for i in range(0, len(actions), 2):
                meta = actions[i].get("index")
                if isinstance(meta, dict) and i + 1 < len(actions):
                    self.indexed_docs[str(meta["_id"])] = dict(actions[i + 1])
            return {
                "errors": False,
                "items": [{"index": {"_id": cid, "status": 201}} for cid in idx_ids],
            }

        async def refresh_index(self, *, index: str) -> dict[str, Any]:
            del index
            return {"_shards": {"total": 1, "successful": 1, "failed": 0}}

        async def search_documents(self, *, index: str, body: dict[str, Any]) -> dict[str, Any]:
            del index
            filters = body.get("query", {}).get("bool", {}).get("filter", [])
            want_build: str | None = None
            for flt in filters:
                if isinstance(flt, dict) and "term" in flt and "build_uid" in flt["term"]:
                    want_build = str(flt["term"]["build_uid"])
            matched = [{"_id": cid, "_source": doc} for cid, doc in self.indexed_docs.items() if want_build is None or doc.get("build_uid") == want_build]
            return {"hits": {"total": {"value": len(matched)}, "hits": matched}}

        async def delete_by_query(self, *, index: str, body: dict[str, Any], refresh: bool = False) -> dict[str, Any]:
            del index, refresh
            filters = body.get("query", {}).get("bool", {}).get("filter", [])
            want_build: str | None = None
            for flt in filters:
                if isinstance(flt, dict) and "term" in flt and "build_uid" in flt["term"]:
                    want_build = str(flt["term"]["build_uid"])
            to_del = [cid for cid, doc in self.indexed_docs.items() if want_build is None or doc.get("build_uid") == want_build]
            for cid in to_del:
                self.indexed_docs.pop(cid, None)
            return {"deleted": len(to_del)}

    async def _run() -> None:
        cfg = BaseConfig(ENV="test", RUSTFS_LOCAL_DIR=str(isolated_rustfs_local_dir))
        storage = RustFSClient(enabled=False, local_dir=isolated_rustfs_local_dir)
        gateway = _ToggleOpenSearchGateway()

        # 1. 提交 v1：OpenSearch 正常 -> 立即提升为 active_version=1
        async with db_session.AsyncSessionLocal() as db:
            v1_res = await submit_with_test_worker(
                db,
                tenant_id="tenant-bg",
                kb_id="kb-bg",
                title="blue-green-policy.md",
                client_doc_id="bg-doc-01",
                content="# 蓝绿发布规范\n## 1.1 第一版\n旧版生效词条 BLUE_GREEN_V1_LIVE。",
                settings=cfg,
                storage_client=storage,
                opensearch_gateway=gateway,  # type: ignore[arg-type]
            )
            assert v1_res["active_version"] == 1
            doc_uid = v1_res["doc_uid"]
            b1_uid = v1_res["build_uid"]

        # 2. 提交 v2：模拟 OpenSearch 503 -> PG 与 OpenSearch 索引必须维持 v1/b1 不变（零黑窗）
        gateway.fail_upsert = True
        async with db_session.AsyncSessionLocal() as db:
            v2_res = await submit_with_test_worker(
                db,
                tenant_id="tenant-bg",
                kb_id="kb-bg",
                title="blue-green-policy.md",
                client_doc_id="bg-doc-01",
                content="# 蓝绿发布规范\n## 1.1 第二版\n新版待提升词条 BLUE_GREEN_V2_NEXT。",
                settings=cfg,
                storage_client=storage,
                opensearch_gateway=gateway,  # type: ignore[arg-type]
            )
            assert v2_res["doc_version"] == 2
            assert v2_res["active_version"] == 1
            b2_uid = v2_res["build_uid"]
            assert b2_uid != b1_uid

        async with db_session.AsyncSessionLocal() as db:
            from app.models.document import KbActivePointer

            doc_during_outage = (await db.execute(select(KbDocument).where(KbDocument.doc_uid == doc_uid))).scalar_one()
            ptr_during_outage = (
                await db.execute(
                    select(KbActivePointer).where(
                        KbActivePointer.tenant_id == "tenant-bg",
                        KbActivePointer.kb_id == "kb-bg",
                        KbActivePointer.doc_uid == doc_uid,
                    ),
                )
            ).scalar_one()
            assert doc_during_outage.active_version == 1
            assert ptr_during_outage.active_build_uid == b1_uid

            # OpenSearch 索引依然完整服务 v1，零黑窗
            live_docs = [doc for doc in gateway.indexed_docs.values() if doc.get("doc_uid") == doc_uid]
            assert len(live_docs) >= 1
            assert all(doc.get("build_uid") == b1_uid for doc in live_docs)

        # 3. OpenSearch 恢复后完整提交新版 -> 正式切换生效版本并入队 DELETE_VERSION(b1)
        gateway.fail_upsert = False
        async with db_session.AsyncSessionLocal() as db:
            v3_res = await submit_with_test_worker(
                db,
                tenant_id="tenant-bg",
                kb_id="kb-bg",
                title="blue-green-policy.md",
                client_doc_id="bg-doc-01",
                content="# 蓝绿发布规范\n## 1.1 第三版\n恢复后完整提升词条 BLUE_GREEN_V3_RECOVERED。",
                settings=cfg,
                storage_client=storage,
                opensearch_gateway=gateway,  # type: ignore[arg-type]
            )
            assert v3_res["doc_version"] == 3
            assert v3_res["active_version"] == 3
            b3_uid = v3_res["build_uid"]

        async with db_session.AsyncSessionLocal() as db:
            doc_promoted = (await db.execute(select(KbDocument).where(KbDocument.doc_uid == doc_uid))).scalar_one()
            ptr_promoted = (
                await db.execute(
                    select(KbActivePointer).where(
                        KbActivePointer.tenant_id == "tenant-bg",
                        KbActivePointer.kb_id == "kb-bg",
                        KbActivePointer.doc_uid == doc_uid,
                    ),
                )
            ).scalar_one()
            assert doc_promoted.active_version == 3
            assert ptr_promoted.active_build_uid == b3_uid

            del_event = (
                await db.execute(
                    select(KbOutboxEvent).where(
                        KbOutboxEvent.doc_uid == doc_uid,
                        KbOutboxEvent.build_uid == b1_uid,
                        KbOutboxEvent.event_type == OutboxEventType.DELETE_VERSION.value,
                    ),
                )
            ).scalar_one()
            assert del_event.done_mask == 0
            assert (del_event.payload_json.get("previous_build_uid") or del_event.payload_json.get("old_build_uid") or del_event.build_uid) == b1_uid

            # 派发 DELETE_VERSION(b1) 后：OpenSearch 索引保留 b3 不被误清
            del_res = await dispatch_single_outbox_event(
                db,
                del_event,
                opensearch_gateway=gateway,  # type: ignore[arg-type]
                retention_seconds=0,
            )
            assert del_res["acked"] is True
            post_del_docs = [doc for doc in gateway.indexed_docs.values() if doc.get("doc_uid") == doc_uid]
            assert len(post_del_docs) >= 1
            assert all(doc.get("build_uid") == b3_uid for doc in post_del_docs)

    asyncio.run(_run())


def test_publish_kb_release_atomic_rollback_on_40911_does_not_burn_release_code(
    isolated_db: Path,
) -> None:
    """验证 publish_kb_release 在 40911 CAS 冲突时同事务回滚，绝不烧毁 release_code 且重试可成功。"""
    del isolated_db

    async def _run() -> None:
        tenant_id = "tenant-rel"
        kb_id = "kb-rel"
        custom_def = deepcopy(DEFAULT_RELEASE_DEFINITION)
        custom_def["policies"] = ["current-version@1", "source-required@1"]

        async with db_session.AsyncSessionLocal() as db:
            binding, _ = await ensure_default_binding(db, tenant_id, kb_id)
            assert int(binding.revision) == 1

        # 故意传入过期 expected_revision=99 触发 40911 CAS 冲突
        async with db_session.AsyncSessionLocal() as db:
            with pytest.raises(CustomException) as exc_info:
                await publish_kb_release(
                    db,
                    tenant_id=tenant_id,
                    kb_id=kb_id,
                    release_code="rel-atomic-v2",
                    definition=custom_def,
                    expected_revision=99,
                    creator="auditor",
                )
            assert exc_info.value.status_code == 409
            assert exc_info.value.custom_code == 40911

        # 冲突回滚后 rel-atomic-v2 绝对不能残留在 kb_releases 表中
        async with db_session.AsyncSessionLocal() as db:
            leaked = (
                await db.execute(
                    select(KbRelease).where(
                        KbRelease.tenant_id == tenant_id,
                        KbRelease.kb_id == kb_id,
                        KbRelease.release_code == "rel-atomic-v2",
                    ),
                )
            ).scalar_one_or_none()
            assert leaked is None

            binding_now = (
                await db.execute(
                    select(KbBinding).where(
                        KbBinding.tenant_id == tenant_id,
                        KbBinding.kb_id == kb_id,
                    ),
                )
            ).scalar_one()
            assert int(binding_now.revision) == 1

        # 使用相同 release_code 与正确 expected_revision=1 重试发布应一次成功
        async with db_session.AsyncSessionLocal() as db:
            published = await publish_kb_release(
                db,
                tenant_id=tenant_id,
                kb_id=kb_id,
                release_code="rel-atomic-v2",
                definition=custom_def,
                expected_revision=1,
                creator="auditor",
            )
            assert published["release_code"] == "rel-atomic-v2"
            assert published["active_release_code"] == "rel-atomic-v2"
            assert published["revision"] == 2

    asyncio.run(_run())
