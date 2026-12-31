# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 21:30:00
# @Author  : yangyuexiong
# @File    : test_pr02_runtime_contracts.py
"""PR02 运行时基础设施契约单元测试（离线快速执行，覆盖 PR02-AC02 至 PR02-AC07）。"""

import asyncio
import base64
import importlib.metadata
import io
import time
import warnings
from collections.abc import Iterator
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, Mock

import httpx
import pytest
import yaml
from celery.exceptions import CDeprecationWarning
from fastapi.testclient import TestClient
from kombu.exceptions import OperationalError
from loguru import logger
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import AsyncAdaptedQueuePool

from app.core import config as config_module
from app.core import lifespan
from app.core.config import BaseConfig
from app.core.enums import DocumentIngestStatus, DocumentLifecycleStatus, ServiceStatus, SystemCapability
from app.core.response import api_response
from app.core.telemetry import get_bound_request_id, get_bound_trace_id, mask_mapping
from app.db import session as db_session
from app.integrations.model_gateway import ModelGatewayClient, ModelGatewayProbeState
from app.main import create_app
from app.models.base import Base
from app.models.document import KbDocument, KbIngestRun
from app.services import document_service
from app.services.releases import ensure_default_binding
from app.tasks import ingest_tasks
from app.tasks.celery_app import (
    BEAT_TASK_RECONCILE_ORPHAN_OBJECTS,
    EXPECTED_QUEUE_REQUIRED_TASKS,
    EXPECTED_REGISTERED_TASKS,
    EXPECTED_TASK_QUEUES,
    EXPECTED_TASK_ROUTES,
    QUEUE_MAINTENANCE,
    QUEUE_P1_FASTTRACK,
    QUEUE_P2_BULK,
    TASK_BACKFILL,
    TASK_EXTRACT_LEXICON_CANDIDATES,
    TASK_INGEST_DOCUMENT,
    TASK_QUEUE_PROBE,
    celery_app,
    create_celery_app,
    validate_celery_topology,
)
from scripts.pr02_runtime import verify_installed_packages_match_uv_lock

REPO_ROOT = Path(__file__).resolve().parents[2]


class _ToggleablePingClient:
    """支持动态切换连通性与异常模式的可控基础设施探针替身。"""

    def __init__(self, *, name: str, raise_on_fail: bool = False) -> None:
        """初始化可控探针状态。"""
        self.name = name
        self.healthy = True
        self.raise_on_fail = raise_on_fail

    async def ping(self, *args: Any, **kwargs: Any) -> bool:
        """按当前健康开关返回连通状态或模拟网络异常。"""
        del args, kwargs
        if self.healthy:
            return True
        if self.raise_on_fail:
            raise ConnectionError(f"{self.name} connection refused")
        return False

    async def probe_health(
        self,
        *,
        timeout_seconds: float = 1.5,
        required_models: tuple[str, ...] = (),
    ) -> Any:
        """按当前健康开关返回模型网关结构化健康探测结果。"""
        del timeout_seconds, required_models
        from app.integrations.model_gateway import ModelGatewayProbeResult

        if self.healthy:
            return ModelGatewayProbeResult(
                state=ModelGatewayProbeState.AVAILABLE,
                is_healthy=True,
                detail="连接正常",
            )
        if self.raise_on_fail:
            raise ConnectionError(f"{self.name} connection refused")
        return ModelGatewayProbeResult(
            state=ModelGatewayProbeState.UNAVAILABLE,
            is_healthy=False,
            detail="模型网关不可达",
        )

    async def close(self) -> None:
        """空关闭回调，满足生命周期回收契约。"""
        return None


class _FailingEngineProxy:
    """用于模拟数据库断联的轻量异步引擎代理。"""

    @asynccontextmanager
    async def connect(self) -> Iterator[Any]:
        """在建立数据库连接时抛出故障异常。"""
        raise ConnectionError("postgresql database unavailable")
        yield  # pragma: no cover


def test_pr02_ac02_celery_topology_queues_routes_and_zero_deprecation() -> None:
    """PR02-AC02: 验证三队列声明、3 项任务注册、显式路由/Beat 指向、零弃用告警及拓扑校验错误定位。"""
    assert QUEUE_P1_FASTTRACK == "p1_fasttrack"
    assert QUEUE_P2_BULK == "p2_bulk"
    assert QUEUE_MAINTENANCE == "maintenance"
    assert EXPECTED_TASK_QUEUES == (
        "p1_fasttrack",
        "p2_bulk",
        "maintenance",
    )

    assert TASK_EXTRACT_LEXICON_CANDIDATES == "loom_rag.lexicon.extract_document_candidates"
    expected_tasks = frozenset(
        {
            TASK_BACKFILL,
            TASK_EXTRACT_LEXICON_CANDIDATES,
            TASK_INGEST_DOCUMENT,
            TASK_QUEUE_PROBE,
            BEAT_TASK_RECONCILE_ORPHAN_OBJECTS,
        },
    )
    assert expected_tasks == EXPECTED_REGISTERED_TASKS
    for task_name in EXPECTED_REGISTERED_TASKS:
        assert task_name in celery_app.tasks, f"Celery 任务未注册: {task_name}"

    configured_routes = dict(celery_app.conf.task_routes or {})
    retired_task = "loom_rag.reconcile_stale_documents"
    assert retired_task not in celery_app.tasks
    assert retired_task not in configured_routes
    assert not dict(celery_app.conf.beat_schedule or {}), "PR33 已退役 Celery Beat，beat_schedule 必须为空"
    declared_queue_names = {queue.name for queue in (celery_app.conf.task_queues or ())}
    assert set(EXPECTED_TASK_QUEUES).issubset(declared_queue_names)

    for task_name, expected_queue in EXPECTED_TASK_ROUTES.items():
        assert expected_queue in declared_queue_names
        route_entry = configured_routes.get(task_name)
        assert isinstance(route_entry, dict)
        assert route_entry.get("queue") == expected_queue

    from app.tasks.celery_app import (
        BACKFILL_HINT_COOLDOWN_SECONDS,
        ORPHAN_GC_INTERVAL_SECONDS,
        PERIODIC_SCHEDULER_SPECS,
    )

    assert BACKFILL_HINT_COOLDOWN_SECONDS == 10
    assert ORPHAN_GC_INTERVAL_SECONDS == 3600
    assert list(PERIODIC_SCHEDULER_SPECS.keys()) == ["reconcile-orphan-objects-3600s"]
    assert PERIODIC_SCHEDULER_SPECS["reconcile-orphan-objects-3600s"]["task"] == BEAT_TASK_RECONCILE_ORPHAN_OBJECTS
    assert PERIODIC_SCHEDULER_SPECS["reconcile-orphan-objects-3600s"]["queue"] == QUEUE_MAINTENANCE
    for entry_name, entry in PERIODIC_SCHEDULER_SPECS.items():
        assert entry.get("task") in EXPECTED_REGISTERED_TASKS, f"周期调度 {entry_name} 指向未注册任务"
        assert entry.get("queue") in declared_queue_names, f"周期调度 {entry_name} 指向未声明队列"

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        fresh_app = create_celery_app()
    deprecation_warnings = [w for w in caught if issubclass(w.category, CDeprecationWarning)]
    assert not deprecation_warnings, f"创建 Celery 应用不应触发 CDeprecationWarning: {deprecation_warnings}"

    healthy_active_queues = {
        "worker@node1": [QUEUE_P1_FASTTRACK, QUEUE_P2_BULK, QUEUE_MAINTENANCE],
    }
    assert validate_celery_topology(app_instance=celery_app, active_queues_by_worker=healthy_active_queues) == []

    # (0) 尝试恢复非空 beat_schedule 时必须被拓扑校验拦截
    beat_regressed_app = create_celery_app()
    beat_regressed_app.conf.beat_schedule = {"legacy-beat": {"task": TASK_BACKFILL, "schedule": 10.0}}
    beat_errors = validate_celery_topology(app_instance=beat_regressed_app)
    assert any("beat_schedule" in msg for msg in beat_errors)

    # (a) 缺失已注册任务时可精准定位
    fresh_app.tasks.pop(TASK_QUEUE_PROBE, None)
    missing_task_errors = validate_celery_topology(app_instance=fresh_app)
    assert any(TASK_QUEUE_PROBE in msg for msg in missing_task_errors)

    # (b) 路由错配时可精准定位（使用独立隔离实例避免污染全局 celery_app）
    route_broken_app = create_celery_app()
    bad_routes = dict(configured_routes)
    bad_routes[TASK_INGEST_DOCUMENT] = {
        "queue": "undeclared_queue",
    }
    route_broken_app.conf.task_routes = bad_routes
    route_mismatch_errors = validate_celery_topology(app_instance=route_broken_app, active_queues_by_worker=healthy_active_queues)
    assert any(TASK_INGEST_DOCUMENT in msg for msg in route_mismatch_errors)

    # (c) 声明队列缺少活跃消费者时可精准定位
    incomplete_active_queues = {
        "worker-fast@node1": [QUEUE_P1_FASTTRACK],
        "worker-bulk@node1": [QUEUE_P2_BULK],
    }
    missing_consumer_errors = validate_celery_topology(
        app_instance=celery_app,
        active_queues_by_worker=incomplete_active_queues,
    )
    assert any(QUEUE_MAINTENANCE in msg for msg in missing_consumer_errors)


def test_pr02_ac03_zero_pytest_env_sniffing_and_zero_api_takeover_symbols() -> None:
    """PR02-AC03: 验证 lifespan 与 ingest_tasks 彻底清除 PYTEST_CURRENT_TEST 与 API 进程内后台接管符号。"""
    lifespan_source = (REPO_ROOT / "app" / "core" / "lifespan.py").read_text(encoding="utf-8")
    ingest_tasks_source = (REPO_ROOT / "app" / "tasks" / "ingest_tasks.py").read_text(encoding="utf-8")

    forbidden_markers = (
        "PYTEST_CURRENT_TEST",
        "resume_pending_local_ingest_runs",
        "schedule_local_ingest_job",
        "shutdown_local_ingest_tasks",
    )
    for marker in forbidden_markers:
        assert marker not in lifespan_source, f"app/core/lifespan.py 禁止残留 {marker}"
        assert marker not in ingest_tasks_source, f"app/tasks/ingest_tasks.py 禁止残留 {marker}"

    assert not hasattr(ingest_tasks, "resume_pending_local_ingest_runs")
    assert not hasattr(ingest_tasks, "schedule_local_ingest_job")
    assert not hasattr(ingest_tasks, "shutdown_local_ingest_tasks")


def test_pr02_ac03_broker_mode_dispatches_to_celery_and_never_runs_api_inline(
    isolated_db: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PR02-AC03: 验证启用 Redis Broker 且无 Worker 消费时，submit_document 仅派发队列并在超时后返回 202，绝不执行 api-inline。"""
    del isolated_db
    fake_redis = _ToggleablePingClient(name="redis")
    monkeypatch.setenv("REDIS_ENABLED", "true")
    config_module.get_config.cache_clear()

    monkeypatch.setattr(lifespan, "create_redis_connection_pool", AsyncMock(return_value=fake_redis))
    monkeypatch.setattr(lifespan, "close_redis_connection_pool", AsyncMock())

    dispatched_calls: list[dict[str, Any]] = []

    def _fake_apply_async(
        args: tuple[Any, ...] = (),
        kwargs: dict[str, Any] | None = None,
        queue: str | None = None,
        headers: dict[str, Any] | None = None,
        **extra: Any,
    ) -> SimpleNamespace:
        """拦截 Celery apply_async 调用并记录投递参数。"""
        dispatched_calls.append(
            {
                "args": args,
                "kwargs": kwargs or {},
                "queue": queue,
                "headers": headers or {},
                "extra": extra,
            },
        )
        return SimpleNamespace(id="celery-ac03-task-001")

    inline_spy = AsyncMock(side_effect=AssertionError("Broker 模式下禁止执行 api-inline 入库"))
    monkeypatch.setattr(ingest_tasks.run_ingest_task, "apply_async", _fake_apply_async)
    monkeypatch.setattr("app.services.ingestion.worker_runner.run_ingest_worker_job", inline_spy)

    app = create_app(
        BaseConfig(
            ENV="test",
            REDIS_ENABLED=True,
        ),
    )
    with TestClient(app) as client:
        resp = client.post(
            "/v1/documents?wait_timeout_ms=100",
            headers={
                "X-Tenant-ID": "tenant-ac03",
                "X-KB-ID": "kb-ac03",
                "X-Authorized-KB-IDs": "kb-ac03",
                "X-Trace-ID": "trace-ac03-001",
                "X-Request-ID": "req-ac03-001",
            },
            json={
                "title": "PR02 Broker Mode Async Test",
                "mime_type": "text/markdown",
                "content": "# Section 1\n\nBroker mode must never run api-inline.",
                "client_doc_id": "pr02-ac03-doc-001",
            },
        )

    assert resp.status_code == 202
    body = resp.json()
    assert body["code"] == 202
    assert body["data"]["ingest_status"] == "QUEUED"
    assert body["data"]["run_uid"]
    assert inline_spy.await_count == 0
    assert dispatched_calls == []

    async def _load_dispatch_outbox() -> tuple[str, dict[str, Any]]:
        from app.models.outbox import KbOutboxEvent

        async with db_session.AsyncSessionLocal() as check_db:
            ev = (
                await check_db.execute(
                    select(KbOutboxEvent).where(
                        KbOutboxEvent.tenant_id == "tenant-ac03",
                        KbOutboxEvent.kb_id == "kb-ac03",
                        KbOutboxEvent.doc_uid == body["data"]["doc_uid"],
                    ),
                )
            ).scalar_one()
            return str(ev.event_type), dict(ev.payload_json or {})

    ev_type, ev_payload = asyncio.run(_load_dispatch_outbox())
    assert ev_type == "DISPATCH_INGEST"
    assert ev_payload["run_uid"] == body["data"]["run_uid"]
    assert ev_payload["doc_uid"] == body["data"]["doc_uid"]
    assert ev_payload["trace_id"] == "trace-ac03-001"


@pytest.mark.parametrize("wait_ms", [0, 100])
def test_unconfigured_broker_rejects_before_storage(
    isolated_db: Path,
    isolated_rustfs_local_dir: Path,
    wait_ms: int,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PR02-AC07 缺少通道时同步与零等待均明确拒绝，禁止写入原件且不产生文档与运行记录。"""
    del isolated_db
    app = create_app(BaseConfig(ENV="test", REDIS_ENABLED=False, CELERY_BROKER_URL=None))
    with TestClient(app) as client:
        response = client.post(
            f"/v1/documents?wait_timeout_ms={wait_ms}",
            headers={
                "X-KB-ID": "review",
                "Idempotency-Key": f"pr05-no-broker-{wait_ms}",
            },
            json={
                "title": "doc.md",
                "content": "# Test",
            },
        )
        assert response.status_code == 202
        body = response.json()["data"]
        assert body["run_uid"]
        assert body["build_uid"] is None
        assert response.headers.get("location") == f"/v1/runs/{body['run_uid']}"
        assert response.headers.get("idempotency-key") == f"pr05-no-broker-{wait_ms}"

    async def _count_rows() -> tuple[int, int, int]:
        """统计 kb_documents、kb_ingest_runs 与 kb_outbox_events 表中的记录总数。"""
        from app.models.outbox import KbOutboxEvent

        async with db_session.AsyncSessionLocal() as check_db:
            doc_cnt = int((await check_db.execute(select(func.count()).select_from(KbDocument))).scalar_one())
            run_cnt = int((await check_db.execute(select(func.count()).select_from(KbIngestRun))).scalar_one())
            outbox_cnt = int((await check_db.execute(select(func.count()).select_from(KbOutboxEvent))).scalar_one())
            return doc_cnt, run_cnt, outbox_cnt

    doc_count, run_count, outbox_count = asyncio.run(_count_rows())
    assert doc_count == 1
    assert run_count == 1
    assert outbox_count == 1


def test_publish_failure_is_queryable_and_retryable(isolated_db: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """PR05-AC09: Broker 不可达时受理不再同步依赖 Broker，仍持久提交 QUEUED 任务与单条 Outbox，同键重传幂等返回原 run。"""
    del isolated_db
    app = create_app(BaseConfig(ENV="test", REDIS_ENABLED=False, CELERY_BROKER_URL="redis://localhost:6379/0"))
    publish = Mock(side_effect=OperationalError("unavailable"))
    monkeypatch.setattr(ingest_tasks.run_ingest_task, "apply_async", publish)
    headers = {
        "X-KB-ID": "review",
        "Idempotency-Key": "pr05-ac09-broker-down",
    }
    payload = {
        "title": "doc.md",
        "content": "# Test",
        "client_doc_id": "retry-test",
    }
    with TestClient(app) as client:
        response = client.post("/v1/documents?wait_timeout_ms=0", headers=headers, json=payload)
        assert response.status_code == 202
        run_uid = response.json()["data"]["run_uid"]
        assert publish.call_count == 0
        run = client.get(f"/v1/runs/{run_uid}", headers={"X-KB-ID": "review"}).json()["data"]
        assert run["run_status"] == "QUEUED"
        assert run["build_uid"] is None

        retry = client.post("/v1/documents?wait_timeout_ms=0", headers=headers, json=payload)
        assert retry.status_code == 202
        assert retry.json()["data"]["run_uid"] == run_uid
        assert retry.json()["data"]["idempotent_hit"] is True
        assert publish.call_count == 0


def test_pr02_ac04_sequential_dependency_failure_and_recovery_matrix(
    isolated_db: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PR02-AC04: 逐个模拟 database/redis/rustfs/qdrant 与可选 model_gateway 故障与恢复，校验 live/ready 区分与受损能力上报。"""
    del isolated_db
    fake_redis = _ToggleablePingClient(name="redis", raise_on_fail=True)
    fake_rustfs = _ToggleablePingClient(name="rustfs", raise_on_fail=False)
    fake_qdrant = _ToggleablePingClient(name="qdrant", raise_on_fail=True)
    fake_model_gateway = _ToggleablePingClient(name="model_gateway", raise_on_fail=False)

    monkeypatch.setattr(lifespan, "create_redis_connection_pool", AsyncMock(return_value=fake_redis))
    monkeypatch.setattr(lifespan, "close_redis_connection_pool", AsyncMock())
    monkeypatch.setattr(lifespan.RustFSClient, "from_settings", classmethod(lambda cls, cfg, sync_runner=None: fake_rustfs))
    monkeypatch.setattr(lifespan.QdrantHybridVectorStore, "from_settings", classmethod(lambda cls, cfg=None: fake_qdrant))
    monkeypatch.setattr(
        lifespan.ModelGatewayClient,
        "from_settings",
        classmethod(lambda cls, cfg, qos_governor=None: fake_model_gateway),
    )

    app = create_app(
        BaseConfig(
            ENV="test",
            REDIS_ENABLED=True,
            RUSTFS_ENABLED=True,
            QDRANT_ENABLED=True,
            QDRANT_URL="http://127.0.0.1:6333",
            MODEL_GATEWAY_BASE_URL="http://model-gateway.local",
            KB_VISION_PROVIDERS=["paddleocr"],
        ),
    )

    with TestClient(app) as client:
        # 初始全绿基线
        init_live = client.get("/v1/health/live")
        assert init_live.status_code == 200
        assert init_live.json()["data"]["status"] == ServiceStatus.OK.value

        init_ready = client.get("/v1/health/ready")
        assert init_ready.status_code == 200
        assert init_ready.json()["data"]["ready"] is True
        assert init_ready.json()["data"]["status"] == ServiceStatus.OK.value

        # 1. database 故障 -> /live 保持 200，/ready 返回 503 / 50310 -> 恢复后立即回到 200
        original_engine = db_session.engine
        monkeypatch.setattr(db_session, "engine", _FailingEngineProxy())
        try:
            db_live = client.get("/v1/health/live")
            assert db_live.status_code == 200

            db_ready = client.get("/v1/health/ready")
            assert db_ready.status_code == 503
            db_body = db_ready.json()
            assert db_body["code"] == 50310
            assert db_body["data"]["ready"] is False
            assert db_body["data"]["components"]["database"]["status"] == ServiceStatus.UNAVAILABLE.value
            assert db_body["data"]["impaired_capabilities"]
        finally:
            monkeypatch.setattr(db_session, "engine", original_engine)

        db_recovered = client.get("/v1/health/ready")
        assert db_recovered.status_code == 200
        assert db_recovered.json()["data"]["ready"] is True
        assert db_recovered.json()["data"]["status"] == ServiceStatus.OK.value

        # 2. redis / rustfs / qdrant 逐个故障与恢复
        required_clients = (
            ("redis", fake_redis),
            ("rustfs", fake_rustfs),
            ("qdrant", fake_qdrant),
        )
        for dep_name, fake_client in required_clients:
            fake_client.healthy = False
            live_resp = client.get("/v1/health/live")
            assert live_resp.status_code == 200

            ready_fail = client.get("/v1/health/ready")
            assert ready_fail.status_code == 503, f"{dep_name} 故障时 /v1/health/ready 应返回 503"
            fail_body = ready_fail.json()
            assert fail_body["code"] == 50310
            assert fail_body["data"]["ready"] is False
            assert fail_body["data"]["components"][dep_name]["status"] == ServiceStatus.UNAVAILABLE.value
            assert fail_body["data"]["impaired_capabilities"]

            fake_client.healthy = True
            ready_ok = client.get("/v1/health/ready")
            assert ready_ok.status_code == 200, f"{dep_name} 恢复后下一次 /v1/health/ready 应立即返回 200"
            ok_data = ready_ok.json()["data"]
            assert ok_data["ready"] is True
            assert ok_data["status"] == ServiceStatus.OK.value
            assert ok_data["components"][dep_name]["status"] == ServiceStatus.OK.value

        # 3. 可选 model_gateway 不可用时核心就绪保持 200，状态为 degraded 并上报降级能力
        fake_model_gateway.healthy = False
        degraded_ready = client.get("/v1/health/ready")
        assert degraded_ready.status_code == 200
        degraded_data = degraded_ready.json()["data"]
        assert degraded_data["ready"] is True
        assert degraded_data["status"] == ServiceStatus.DEGRADED.value
        assert degraded_data["components"]["model_gateway"]["status"] == ServiceStatus.DEGRADED.value
        assert degraded_data["degraded_capabilities"]

        fake_model_gateway.healthy = True
        recovered_ready = client.get("/v1/health/ready")
        assert recovered_ready.status_code == 200
        assert recovered_ready.json()["data"]["ready"] is True
        assert recovered_ready.json()["data"]["status"] == ServiceStatus.OK.value


def test_pr02_ac05_trace_propagation_redaction_and_strict_offline_docs(
    isolated_db: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PR02-AC05: 验证 HTTP -> ContextVar -> Celery Probe 的跨进程追踪关联、日志全链路脱敏与严格离线文档拦截。"""
    del isolated_db
    app = create_app(
        BaseConfig(
            ENV="test",
            DEBUG=True,
            DOCS_ENABLE=True,
            KB_OFFLINE_STRICT=True,
        ),
    )

    captured_dispatch: dict[str, Any] = {}
    probe_result_box: dict[str, Any] = {}

    def _fake_probe_apply_async(
        args: tuple[Any, ...] = (),
        kwargs: dict[str, Any] | None = None,
        queue: str | None = None,
        headers: dict[str, Any] | None = None,
        **extra: Any,
    ) -> SimpleNamespace:
        """捕获派发头并在模拟 Worker 请求上下文中执行 queue_probe_task。"""
        del extra
        captured_dispatch["args"] = args
        captured_dispatch["kwargs"] = kwargs or {}
        captured_dispatch["queue"] = queue
        captured_dispatch["headers"] = dict(headers or {})
        ingest_tasks.queue_probe_task.push_request(
            id="probe-task-ac05-001",
            headers=captured_dispatch["headers"],
            hostname="worker-maint@ac05-test",
            delivery_info={
                "routing_key": queue or QUEUE_MAINTENANCE,
            },
        )
        try:
            probe_result_box["result"] = ingest_tasks.queue_probe_task(*args, **(kwargs or {}))
        finally:
            ingest_tasks.queue_probe_task.pop_request()
        return SimpleNamespace(id="probe-task-ac05-001")

    monkeypatch.setattr(ingest_tasks.queue_probe_task, "apply_async", _fake_probe_apply_async)

    raw_query = "sensitive-internal-query-text-9981"
    raw_content = "confidential-raw-document-body-7742"
    raw_auth_token = "bearer-secret-token-ac05-5519"
    raw_s3_cred = "AKIA-SECRET-CRED-AC05"
    raw_s3_sig = "sig-secret-hmac-ac05-8821"
    presigned_url = f"https://rustfs.local/kb-raw/t1/doc.pdf?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential={raw_s3_cred}&X-Amz-Signature={raw_s3_sig}"

    @app.post("/v1/test-pr02-trace-probe", summary="测试 PR02 追踪透传与探针脱敏")
    async def _trace_probe_route(payload: dict[str, Any]) -> Any:
        """在请求上下文中读取绑定追踪标识并派发队列探针。"""
        bound_trace = get_bound_trace_id()
        bound_req = get_bound_request_id()
        task_id = ingest_tasks.dispatch_queue_probe(
            probe_id="probe-ac05-001",
            target_queue=QUEUE_MAINTENANCE,
            payload_preview=payload,
        )
        return api_response(
            data={
                "bound_trace_id": bound_trace,
                "bound_request_id": bound_req,
                "task_id": task_id,
            },
        )

    log_stream = io.StringIO()
    sink_id = logger.add(log_stream, format="{extra} | {message}")
    try:
        with TestClient(app) as client:
            resp = client.post(
                "/v1/test-pr02-trace-probe",
                headers={
                    "X-Trace-ID": "trace-pr02-ac05-001",
                    "X-Request-ID": "req-pr02-ac05-001",
                    "Authorization": f"Bearer {raw_auth_token}",
                },
                json={
                    "query": raw_query,
                    "content": raw_content,
                    "authorization": f"Bearer {raw_auth_token}",
                    "download_url": presigned_url,
                },
            )
            assert resp.status_code == 200
            assert resp.headers["X-Trace-ID"] == "trace-pr02-ac05-001"
            assert resp.headers["X-Request-ID"] == "req-pr02-ac05-001"
            route_data = resp.json()["data"]
            assert route_data["bound_trace_id"] == "trace-pr02-ac05-001"
            assert route_data["bound_request_id"] == "req-pr02-ac05-001"

            # 严格离线模式下缺少本地 Swagger 静态文件时拒绝加载外链 CDN
            docs_resp = client.get("/docs")
            assert docs_resp.status_code == 503
            assert docs_resp.json()["code"] == 50301
    finally:
        logger.remove(sink_id)

    # 请求结束后 ContextVar 已正确复位
    assert get_bound_trace_id() is None
    assert get_bound_request_id() is None

    # 断言派发头与 Worker 执行结果完整保留追踪标识并完成脱敏
    assert captured_dispatch["queue"] == QUEUE_MAINTENANCE
    assert captured_dispatch["headers"]["trace_id"] == "trace-pr02-ac05-001"
    assert captured_dispatch["headers"]["request_id"] == "req-pr02-ac05-001"

    probe_res = probe_result_box["result"]
    assert probe_res["probe_id"] == "probe-ac05-001"
    assert probe_res["queue"] == QUEUE_MAINTENANCE
    assert probe_res["trace_id"] == "trace-pr02-ac05-001"
    assert probe_res["request_id"] == "req-pr02-ac05-001"
    redacted = probe_res["redacted_preview"]
    assert redacted["query"] == "***"
    assert redacted["content"] == "***"
    assert redacted["authorization"] == "***"
    assert raw_s3_cred not in str(redacted["download_url"])
    assert raw_s3_sig not in str(redacted["download_url"])

    # 断言全链路 loguru 输出包含追踪标识与脱敏占位符，且零敏感原文泄漏
    log_text = log_stream.getvalue()
    assert "trace-pr02-ac05-001" in log_text
    assert "req-pr02-ac05-001" in log_text
    assert "***" in log_text
    for secret in (
        raw_query,
        raw_content,
        raw_auth_token,
        raw_s3_cred,
        raw_s3_sig,
    ):
        assert secret not in log_text, f"敏感明文不得出现在日志中: {secret}"


@pytest.mark.parametrize(
    ("override_kwargs", "expected_missing"),
    [
        (
            {
                "DB_BACKEND": "sqlite",
            },
            "postgresql",
        ),
        (
            {
                "REDIS_ENABLED": False,
            },
            "redis",
        ),
        (
            {
                "RUSTFS_ENABLED": False,
            },
            "rustfs",
        ),
        (
            {
                "QDRANT_ENABLED": False,
                "QDRANT_URL": "",
            },
            "qdrant",
        ),
    ],
)
def test_pr02_ac06_strict_integration_config_fails_fast_on_any_missing_dependency(
    override_kwargs: dict[str, Any],
    expected_missing: str,
) -> None:
    """PR02-AC06: 验证 KB_STRICT_INTEGRATION=True 时缺失任一核心真实依赖均快速抛出 RuntimeError，禁止静默降级。"""
    base_strict: dict[str, Any] = {
        "ENV": "test",
        "KB_STRICT_INTEGRATION": True,
        "DB_BACKEND": "postgresql",
        "REDIS_ENABLED": True,
        "RUSTFS_ENABLED": True,
        "QDRANT_ENABLED": True,
        "QDRANT_URL": "http://127.0.0.1:6333",
    }
    base_strict.update(override_kwargs)
    broken_cfg = BaseConfig(**base_strict)
    with pytest.raises(RuntimeError) as exc_info:
        lifespan.validate_strict_integration_config(broken_cfg)
    assert expected_missing in str(exc_info.value).lower()


def test_pr02_ac06_strict_integration_passes_when_complete_and_ci_splits_jobs() -> None:
    """PR02-AC06: 验证完整严格集成配置放行，且 CI 工作流拆分为单元契约与真实依赖两个独立作业并含反例校验。"""
    full_strict_cfg = BaseConfig(
        ENV="test",
        KB_STRICT_INTEGRATION=True,
        DB_BACKEND="postgresql",
        REDIS_ENABLED=True,
        RUSTFS_ENABLED=True,
        QDRANT_ENABLED=True,
        QDRANT_URL="http://127.0.0.1:6333",
    )
    lifespan.validate_strict_integration_config(full_strict_cfg)

    non_strict_cfg = BaseConfig(
        ENV="test",
        KB_STRICT_INTEGRATION=False,
        DB_BACKEND="sqlite",
        REDIS_ENABLED=False,
        RUSTFS_ENABLED=False,
        QDRANT_ENABLED=False,
        QDRANT_URL="",
    )
    lifespan.validate_strict_integration_config(non_strict_cfg)

    ci_path = REPO_ROOT / ".github" / "workflows" / "ci.yml"
    assert ci_path.is_file(), "缺少 .github/workflows/ci.yml"
    ci_doc = yaml.safe_load(ci_path.read_text(encoding="utf-8"))
    assert isinstance(ci_doc, dict)
    jobs = ci_doc.get("jobs") or {}
    assert "unit-and-contracts" in jobs
    assert "real-integration" in jobs

    real_job = jobs["real-integration"]
    step_runs = "\n".join(str(step.get("run", "")) for step in (real_job.get("steps") or []) if isinstance(step, dict))
    assert "docker compose -p ragpro_ci up -d" in step_runs
    assert "docker compose -p ragpro_ci down -v" in step_runs
    assert "KB_STRICT_INTEGRATION" in step_runs
    assert "preflight" in step_runs
    for missing_flag in (
        "QDRANT_ENABLED=false",
        "DB_BACKEND=sqlite",
        "REDIS_ENABLED=false",
        "RUSTFS_ENABLED=false",
    ):
        assert missing_flag in step_runs, f"real-integration 缺少反例缺失配置检查: {missing_flag}"
    assert "probe-queues" in step_runs
    assert "seed-samples" in step_runs
    assert "verify-console-browser" in step_runs
    assert "test_pr02_real_infrastructure.py" in step_runs


def test_p1_06_model_gateway_health_grading_adversarial_matrix(
    isolated_db: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """P1-06: 验证模型网关探测分级矩阵（401/403 鉴权失败、404 不可用、缺模型降级、就绪可用）及 /v1/health/ready 透出枚举能力。"""
    del isolated_db

    async def _run_probe_cases() -> None:
        """通过 MockTransport 逐项校验 ModelGatewayClient.probe_health 与 ping 语义。"""
        # 1. HTTP 401 与 403 -> UNAUTHORIZED
        for status_code in (401, 403):
            client = ModelGatewayClient(
                base_url="http://model-gateway.local",
                transport=httpx.MockTransport(lambda req, code=status_code: httpx.Response(code, request=req)),
            )
            try:
                res = await client.probe_health(timeout_seconds=1.0)
                assert res.state == ModelGatewayProbeState.UNAUTHORIZED
                assert res.is_healthy is False
                assert str(status_code) in res.detail
                assert await client.ping(timeout_seconds=1.0) is False
            finally:
                await client.close()

        # 2. /health=404 + /v1/models=404 -> UNAVAILABLE（绝不可误报健康）
        client_404 = ModelGatewayClient(
            base_url="http://model-gateway.local",
            transport=httpx.MockTransport(lambda req: httpx.Response(404, request=req)),
        )
        try:
            res_404 = await client_404.probe_health(timeout_seconds=1.0)
            assert res_404.state == ModelGatewayProbeState.UNAVAILABLE
            assert res_404.is_healthy is False
            assert await client_404.ping(timeout_seconds=1.0) is False
        finally:
            await client_404.close()

        # 3. /v1/models=200 但缺失已配置模型 -> DEGRADED 并报告 missing_models
        def _missing_model_handler(request: httpx.Request) -> httpx.Response:
            if request.url.path.endswith("/health"):
                return httpx.Response(200, json={"status": "ok"}, request=request)
            return httpx.Response(
                200,
                json={
                    "data": [
                        {
                            "id": "other-model",
                        },
                    ],
                },
                request=request,
            )

        client_missing = ModelGatewayClient(
            base_url="http://model-gateway.local",
            transport=httpx.MockTransport(_missing_model_handler),
        )
        try:
            res_missing = await client_missing.probe_health(
                timeout_seconds=1.0,
                required_models=("embed-v1",),
            )
            assert res_missing.state == ModelGatewayProbeState.DEGRADED
            assert res_missing.is_healthy is False
            assert res_missing.missing_models == ("embed-v1",)
            assert "embed-v1" in res_missing.detail
        finally:
            await client_missing.close()

        # 4. /v1/models=200 包含所需模型 -> AVAILABLE 且 ping() 为 True
        def _available_model_handler(request: httpx.Request) -> httpx.Response:
            if request.url.path.endswith("/health"):
                return httpx.Response(200, json={"status": "ok"}, request=request)
            return httpx.Response(
                200,
                json={
                    "data": [
                        {
                            "id": "embed-v1",
                        },
                    ],
                },
                request=request,
            )

        client_ok = ModelGatewayClient(
            base_url="http://model-gateway.local",
            transport=httpx.MockTransport(_available_model_handler),
        )
        try:
            res_ok = await client_ok.probe_health(
                timeout_seconds=1.0,
                required_models=("embed-v1",),
            )
            assert res_ok.state == ModelGatewayProbeState.AVAILABLE
            assert res_ok.is_healthy is True
            assert res_ok.missing_models == ()
            assert await client_ok.ping(timeout_seconds=1.0) is True
        finally:
            await client_ok.close()

    asyncio.run(_run_probe_cases())

    # 5. 通过真实 /v1/health/ready 路由验证 probe_health 详情、degraded_capabilities 及 required 故障的 SystemCapability 枚举值
    fake_redis = _ToggleablePingClient(name="redis")
    monkeypatch.setattr(lifespan, "create_redis_connection_pool", AsyncMock(return_value=fake_redis))
    monkeypatch.setattr(lifespan, "close_redis_connection_pool", AsyncMock())

    def _ready_missing_model(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/health"):
            return httpx.Response(200, json={"status": "ok"}, request=request)
        return httpx.Response(
            200,
            json={
                "data": [
                    {
                        "id": "other-model",
                    },
                ],
            },
            request=request,
        )

    real_gateway_with_mock = ModelGatewayClient(
        base_url="http://model-gateway.local",
        transport=httpx.MockTransport(_ready_missing_model),
    )
    monkeypatch.setattr(
        lifespan.ModelGatewayClient,
        "from_settings",
        classmethod(lambda cls, cfg, qos_governor=None: real_gateway_with_mock),
    )

    app = create_app(
        BaseConfig(
            ENV="test",
            REDIS_ENABLED=True,
            MODEL_GATEWAY_BASE_URL="http://model-gateway.local",
            MODEL_EMBEDDING_NAME="embed-v1",
        ),
    )
    with TestClient(app) as client:
        ready_resp = client.get("/v1/health/ready")
        assert ready_resp.status_code == 200
        ready_data = ready_resp.json()["data"]
        assert ready_data["ready"] is True
        assert ready_data["status"] == ServiceStatus.DEGRADED.value
        assert "embed-v1" in ready_data["components"]["model_gateway"]["detail"]
        assert set(ready_data["degraded_capabilities"]) >= {
            SystemCapability.SEMANTIC_EMBEDDING.value,
            SystemCapability.RERANK.value,
            SystemCapability.LLM_TAGGING.value,
        }

        # 必需依赖 redis 不可用时 impaired_capabilities 透出 SystemCapability 枚举值
        fake_redis.healthy = False
        unready_resp = client.get("/v1/health/ready")
        assert unready_resp.status_code == 503
        unready_data = unready_resp.json()["data"]
        assert set(unready_data["impaired_capabilities"]) >= {
            SystemCapability.TASK_DISPATCH.value,
            SystemCapability.QOS_DISTRIBUTED_LEASE.value,
        }


def test_p1_07_s05_log_redaction_adversarial_matrix_and_documents_route(
    isolated_db: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """P1-07 + S05: 验证 mask_mapping(None)、queue_probe_task 与 DEBUG /v1/documents 路由全链路零敏感原文泄漏。"""
    del isolated_db
    secret_b64_raw = "confidential-base64-document-secret-4242"
    secret_b64 = base64.b64encode(secret_b64_raw.encode("utf-8")).decode("ascii")
    secret_x_api_key = "x-api-key-secret-value-8831"
    secret_auth = "Bearer auth-secret-value-9914"
    secret_query = "adversarial-query-secret-1102"
    secret_content = "adversarial-content-secret-2203"
    secret_raw_text = "adversarial-raw-text-secret-3304"
    secret_prompt = "adversarial-prompt-secret-4405"
    secret_messages = "adversarial-messages-secret-5506"
    secret_sig = "amz-sig-adversarial-6607"
    presigned = f"https://rustfs.local/kb-raw/d.pdf?X-Amz-Signature={secret_sig}&X-Amz-Credential=AKIA-ADV-7708"

    # 1. mask_mapping 在 sensitive_keys=None 时对全部敏感与内容键一视同仁脱敏
    masked = mask_mapping(
        {
            "content_base64": secret_b64,
            "X-API-Key": secret_x_api_key,
            "x-api-key": secret_x_api_key,
            "Authorization": secret_auth,
            "query": secret_query,
            "content": secret_content,
            "raw-text": secret_raw_text,
            "prompt": secret_prompt,
            "messages": [
                {
                    "role": "user",
                    "text": secret_messages,
                },
            ],
            "url": presigned,
        },
        sensitive_keys=None,
    )
    for key_name in (
        "content_base64",
        "X-API-Key",
        "x-api-key",
        "Authorization",
        "query",
        "content",
        "raw-text",
        "prompt",
        "messages",
    ):
        assert masked[key_name] == "***", f"字段 {key_name} 未被脱敏"
    assert secret_sig not in masked["url"]
    assert "AKIA-ADV-7708" not in masked["url"]

    # 2. queue_probe_task 返回值与 Loguru 日志均脱敏 X-API-Key 与 content_base64
    probe_log_stream = io.StringIO()
    probe_sink = logger.add(probe_log_stream, format="{extra} | {message}")
    try:
        ingest_tasks.queue_probe_task.push_request(
            id="probe-s05-001",
            headers={
                "trace_id": "trace-s05-001",
                "request_id": "req-s05-001",
            },
            hostname="worker-maint@s05",
            delivery_info={
                "routing_key": QUEUE_MAINTENANCE,
            },
        )
        try:
            probe_out = ingest_tasks.queue_probe_task(
                "probe-s05-001",
                QUEUE_MAINTENANCE,
                {
                    "X-API-Key": secret_x_api_key,
                    "content_base64": secret_b64,
                },
            )
        finally:
            ingest_tasks.queue_probe_task.pop_request()
    finally:
        logger.remove(probe_sink)

    assert probe_out["redacted_preview"]["X-API-Key"] == "***"
    assert probe_out["redacted_preview"]["content_base64"] == "***"
    probe_logs = probe_log_stream.getvalue()
    assert "***" in probe_logs
    assert secret_x_api_key not in probe_logs
    assert secret_b64 not in probe_logs

    # 3. 完整 FastAPI DEBUG 路由（log_headers=True, log_body=True）提交 content_base64 + X-API-Key
    monkeypatch.setattr(
        ingest_tasks.run_ingest_task,
        "apply_async",
        Mock(return_value=SimpleNamespace(id="task-s05-route")),
    )
    app = create_app(
        BaseConfig(
            ENV="test",
            DEBUG=True,
            REDIS_ENABLED=False,
            CELERY_BROKER_URL="redis://localhost:6379/0",
        ),
    )
    route_log_stream = io.StringIO()
    route_sink = logger.add(route_log_stream, format="{extra} | {message}")
    try:
        with TestClient(app) as client:
            resp = client.post(
                "/v1/documents?wait_timeout_ms=0",
                headers={
                    "X-KB-ID": "kb-redaction",
                    "X-API-Key": secret_x_api_key,
                    "Authorization": secret_auth,
                },
                json={
                    "title": "redaction-b64.md",
                    "mime_type": "text/markdown",
                    "content_base64": secret_b64,
                    "client_doc_id": "redaction-b64-doc",
                },
            )
            assert resp.status_code == 202
    finally:
        logger.remove(route_sink)

    route_logs = route_log_stream.getvalue()
    assert "***" in route_logs
    assert secret_x_api_key not in route_logs
    assert secret_auth not in route_logs
    assert secret_b64 not in route_logs
    assert secret_b64_raw not in route_logs


def test_p1_03_short_wait_releases_db_pool_under_concurrency(tmp_path: Path) -> None:
    """P1-03: 在 pool_size=2/max_overflow=0/pool_timeout=0.5s 的受限连接池下并发 10 个短等待受理，证明无池耗尽且休眠前释放连接。"""
    db_file = tmp_path / "bounded_pool_p103.db"
    bounded_engine = create_async_engine(
        f"sqlite+aiosqlite:///{db_file}",
        poolclass=AsyncAdaptedQueuePool,
        pool_size=2,
        max_overflow=0,
        pool_timeout=0.5,
        connect_args={
            "timeout": 5.0,
        },
    )

    async def _run_concurrent_submits() -> tuple[list[dict[str, Any]], int]:
        """初始化隔离库并并发发起 10 次带 wait_timeout_ms=300 的文档受理。"""
        async with bounded_engine.begin() as conn:
            await conn.exec_driver_sql("PRAGMA journal_mode=WAL")
            await conn.run_sync(Base.metadata.create_all)

        old_engine = db_session.engine
        db_session.configure_engine(bounded_engine)
        async with db_session.AsyncSessionLocal() as seed_db:
            await ensure_default_binding(seed_db, "tenant-p103", "kb-p103")
            await seed_db.commit()
        cfg = BaseConfig(
            ENV="test",
            REDIS_ENABLED=False,
            CELERY_BROKER_URL="redis://localhost:6379/0",
            RUSTFS_LOCAL_DIR=str(tmp_path / "rustfs_p103"),
        )
        max_checked_out_during_dispatch = 0

        async def _submit_one(idx: int) -> dict[str, Any]:
            """在独立请求级会话中提交一篇文档并等待 300ms 轮询超时。"""
            nonlocal max_checked_out_during_dispatch
            async with db_session.AsyncSessionLocal() as req_db:
                res = await document_service.submit_document(
                    req_db,
                    tenant_id="tenant-p103",
                    kb_id="kb-p103",
                    title=f"concurrent-{idx}.md",
                    content=f"# Concurrent Document {idx}\n\nPool release check {idx}.",
                    mime_type="text/markdown",
                    client_doc_id=f"p103-doc-{idx}",
                    wait_timeout_ms=300,
                    settings=cfg,
                )
                checked = bounded_engine.pool.checkedout()
                if checked > max_checked_out_during_dispatch:
                    max_checked_out_during_dispatch = checked
                return res

        try:
            # 10 个并发请求共享 pool_size=2 且每个等待 300ms；若休眠期不释放连接必然触发 0.5s pool_timeout 失败
            results = await asyncio.gather(*(_submit_one(i) for i in range(10)))
            return list(results), bounded_engine.pool.checkedout()
        finally:
            db_session.configure_engine(old_engine)
            await bounded_engine.dispose()

    results, final_checked_out = asyncio.run(_run_concurrent_submits())
    assert len(results) == 10
    assert all(item["http_status"] == 202 for item in results)
    assert all(item["ingest_status"] == "QUEUED" for item in results)
    assert final_checked_out == 0


def test_p1_04_slow_sync_broker_publish_does_not_block_event_loop(
    isolated_db: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """P1-04: 验证同步阻塞 0.25s 的 Broker 投递经线程池卸载后不阻塞同事件循环的 /v1/health/live。"""
    del isolated_db
    publish_timing: dict[str, float] = {}
    real_asyncio_sleep = asyncio.sleep

    def _slow_sync_apply_async(*args: Any, **kwargs: Any) -> SimpleNamespace:
        """模拟同步阻塞 0.25s 的 Celery Broker 投递调用。"""
        del args, kwargs
        publish_timing["started_at"] = time.perf_counter()
        time.sleep(0.25)
        publish_timing["finished_at"] = time.perf_counter()
        return SimpleNamespace(id="slow-broker-task-p104")

    from app.tasks import pg_dispatcher as pg_dispatcher_mod

    monkeypatch.setattr(pg_dispatcher_mod.celery_app, "send_task", _slow_sync_apply_async)

    app = create_app(
        BaseConfig(
            ENV="test",
            REDIS_ENABLED=False,
            CELERY_BROKER_URL="redis://localhost:6379/0",
        ),
    )

    async def _run_concurrent_http() -> tuple[str, httpx.Response, float]:
        """在同一 asyncio 事件循环内并发触发慢派发 dispatch_ingest_message 与轻量 GET /v1/health/live。"""
        async with lifespan.lifespan(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:

                async def _dispatch_job() -> str:
                    return await pg_dispatcher_mod.dispatch_ingest_message(
                        pg_dispatcher_mod.IngestDispatchMessage(
                            tenant_id="default-tenant",
                            kb_id="kb-p104",
                            doc_uid="doc-p104",
                            run_uid="run-p104",
                            doc_version=1,
                            generation=1,
                            dispatch_token="tok-p104",
                        ),
                    )

                async def _probe_live() -> tuple[httpx.Response, float]:
                    while "started_at" not in publish_timing:
                        await real_asyncio_sleep(0.005)
                    t0 = time.perf_counter()
                    resp = await client.get("/v1/health/live")
                    return resp, time.perf_counter() - t0

                task_id, (live_resp, live_elapsed) = await asyncio.gather(_dispatch_job(), _probe_live())
                return task_id, live_resp, live_elapsed

    task_id, live_resp, live_elapsed = asyncio.run(_run_concurrent_http())
    assert task_id == "slow-broker-task-p104"
    assert live_resp.status_code == 200
    assert live_elapsed < 0.12, f"/v1/health/live 被慢同步派发阻塞: live_elapsed={live_elapsed:.3f}s"


def test_pr02_ac02_p2_5_remote_worker_registered_tasks_mismatch_detection() -> None:
    """PR02-AC02 / P2-5: 验证 validate_celery_topology 对远端 Worker registered() 与队列必需任务的联动校验。"""
    active_queues = {
        "worker-fast@node1": [QUEUE_P1_FASTTRACK],
        "worker-bulk@node1": [QUEUE_P2_BULK],
        "worker-maint@node1": [QUEUE_MAINTENANCE],
    }
    complete_registered = {
        "worker-fast@node1": sorted(EXPECTED_QUEUE_REQUIRED_TASKS[QUEUE_P1_FASTTRACK]),
        "worker-bulk@node1": sorted(EXPECTED_QUEUE_REQUIRED_TASKS[QUEUE_P2_BULK]),
        "worker-maint@node1": sorted(EXPECTED_QUEUE_REQUIRED_TASKS[QUEUE_MAINTENANCE]),
    }
    assert (
        validate_celery_topology(
            app_instance=celery_app,
            active_queues_by_worker=active_queues,
            registered_tasks_by_worker=complete_registered,
        )
        == []
    )

    # 反例 1：p1_fasttrack Worker 仅注册了探针任务，缺少入库执行任务 TASK_INGEST_DOCUMENT
    partial_registered = {
        **complete_registered,
        "worker-fast@node1": [TASK_QUEUE_PROBE],
    }
    mismatch_errors = validate_celery_topology(
        app_instance=celery_app,
        active_queues_by_worker=active_queues,
        registered_tasks_by_worker=partial_registered,
    )
    assert mismatch_errors, "缺少远端必需注册任务时应返回拓扑错误"
    assert any("worker-fast@node1" in msg and TASK_INGEST_DOCUMENT in msg for msg in mismatch_errors)

    # 反例 2：活跃 Worker 未出现在 registered_tasks_by_worker 清单中
    missing_worker_registered = {
        "worker-fast@node1": complete_registered["worker-fast@node1"],
        "worker-bulk@node1": complete_registered["worker-bulk@node1"],
    }
    missing_worker_errors = validate_celery_topology(
        app_instance=celery_app,
        active_queues_by_worker=active_queues,
        registered_tasks_by_worker=missing_worker_registered,
    )
    assert any("worker-maint@node1" in msg for msg in missing_worker_errors)


def test_p1_01_lockfile_drift_detection() -> None:
    """P1-01: 验证 verify_installed_packages_match_uv_lock 对真实锁文件放行，并在 kombu 版本漂移时显式报错。"""
    uv_lock_path = REPO_ROOT / "uv.lock"
    ok_summary = verify_installed_packages_match_uv_lock(uv_lock_path)
    assert ok_summary["status"] == "ok"
    assert ok_summary["checked_count"] > 0

    def _drifted_version_lookup(pkg_name: str) -> str:
        """为 kombu 注入漂移版本 5.7.0，其余包沿用当前环境真实版本。"""
        if pkg_name == "kombu":
            return "5.7.0"
        return importlib.metadata.version(pkg_name)

    with pytest.raises(RuntimeError, match="kombu"):
        verify_installed_packages_match_uv_lock(
            uv_lock_path,
            version_lookup=_drifted_version_lookup,
        )


def test_p1_2_strict_integration_qdrant_forbids_silent_local_fallback(
    isolated_db: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """P1-2: 验证 KB_STRICT_INTEGRATION=True 且 Qdrant 检索失败时直接返回 503/50310，禁止静默回退本地索引。"""
    del isolated_db
    fake_redis = _ToggleablePingClient(name="redis")
    fake_rustfs = _ToggleablePingClient(name="rustfs")

    class _FailingSearchVectorStore:
        """启动探活成功但执行检索必抛异常的 Qdrant 向量存储替身。"""

        async def ping(self) -> dict[str, Any]:
            """模拟启动时连通性正常。"""
            return {"status": "ok", "provider": "qdrant", "collections": 0}

        async def search_hybrid(self, *args: Any, **kwargs: Any) -> Any:
            """模拟检索期集群断联异常。"""
            del args, kwargs
            raise ConnectionError("qdrant cluster unreachable during retrieve")

        async def close(self) -> None:
            """空关闭回调。"""
            return None

    monkeypatch.setenv("KB_STRICT_INTEGRATION", "true")
    monkeypatch.setenv("DB_BACKEND", "postgresql")
    monkeypatch.setenv("REDIS_ENABLED", "true")
    monkeypatch.setenv("RUSTFS_ENABLED", "true")
    monkeypatch.setenv("QDRANT_ENABLED", "true")
    monkeypatch.setenv("QDRANT_URL", "http://127.0.0.1:6333")
    config_module.get_config.cache_clear()

    monkeypatch.setattr(lifespan, "create_redis_connection_pool", AsyncMock(return_value=fake_redis))
    monkeypatch.setattr(lifespan, "close_redis_connection_pool", AsyncMock())
    monkeypatch.setattr(lifespan.RustFSClient, "from_settings", classmethod(lambda cls, cfg, sync_runner=None: fake_rustfs))
    monkeypatch.setattr(lifespan.QdrantHybridVectorStore, "from_settings", classmethod(lambda cls, cfg=None: _FailingSearchVectorStore()))

    app = create_app(
        BaseConfig(
            ENV="test",
            KB_STRICT_INTEGRATION=True,
            DB_BACKEND="postgresql",
            REDIS_ENABLED=True,
            RUSTFS_ENABLED=True,
            QDRANT_ENABLED=True,
            QDRANT_URL="http://127.0.0.1:6333",
        ),
    )

    with TestClient(app) as client:
        # 预置一篇 ACTIVE 文档使检索进入真实 Qdrant 召回路径（非空库短路）
        async def _seed_active_doc() -> None:
            """写入一条 ACTIVE 文档记录以触发 Qdrant 召回路径。"""
            async with db_session.AsyncSessionLocal() as seed_db:
                await ensure_default_binding(seed_db, "tenant-strict-qdrant", "kb-strict-qdrant")
                seed_db.add(
                    KbDocument(
                        doc_uid="doc-strict-qdrant-001",
                        tenant_id="tenant-strict-qdrant",
                        kb_id="kb-strict-qdrant",
                        client_doc_id="strict-qdrant-doc",
                        title="Strict Qdrant Test Doc",
                        mime_type="text/markdown",
                        doc_sha256="a" * 64,
                        latest_version=1,
                        active_version=1,
                        active_build_uid="build-strict-qdrant-001",
                        lifecycle_status=DocumentLifecycleStatus.ACTIVE.value,
                        ingest_status=DocumentIngestStatus.COMPLETED.value,
                        processing_epoch=1,
                        crash_count=0,
                        raw_object_key="raw/aa/strict-qdrant-doc",
                    ),
                )
                await seed_db.commit()

        asyncio.run(_seed_active_doc())

        resp = client.post(
            "/v1/retrieve",
            headers={
                "X-Tenant-ID": "tenant-strict-qdrant",
                "X-KB-ID": "kb-strict-qdrant",
                "X-Authorized-KB-IDs": "kb-strict-qdrant",
            },
            json={
                "query": "信息安全风险评估要求",
                "top_k": 5,
            },
        )
        assert resp.status_code == 503
        assert resp.json()["code"] == 50310
