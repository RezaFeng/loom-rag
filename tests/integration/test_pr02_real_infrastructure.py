# -*- coding: utf-8 -*-
# @Time    : 2026-12-26 21:30:00
# @Author  : yangyuexiong
# @File    : test_pr02_real_infrastructure.py
"""PR02 真实基础设施集成测试（仅在显式开启 KB_RUN_REAL_INTEGRATION=1 时运行）。"""

import asyncio
import os
import subprocess
import sys
import time
import uuid
from typing import Any

import httpx
import pytest
from celery.result import AsyncResult
from sqlalchemy import text

from app.core.config import get_config
from app.core.enums import ServiceStatus
from app.core.lifespan import validate_strict_integration_config
from app.db.session import build_async_engine
from app.models.base import CustomBaseModel
from app.retrieval.citations import index_citations_by_ref_id
from app.tasks.celery_app import (
    EXPECTED_TASK_QUEUES,
    celery_app,
    validate_celery_topology,
)
from app.tasks.ingest_tasks import dispatch_queue_probe
from tests.fixtures.pr01_baseline.samples import (
    BASELINE_MD_TITLE,
    BASELINE_PDF_TITLE,
    load_baseline_markdown_v1,
    load_baseline_native_chinese_pdf_bytes,
    load_expected_evidence,
)

pytestmark = pytest.mark.skipif(
    os.getenv("KB_RUN_REAL_INTEGRATION") != "1",
    reason="仅在显式开启 KB_RUN_REAL_INTEGRATION=1 的真实集成环境运行",
)


def _api_base_url() -> str:
    """解析真实集成测试目标 API 基础地址。"""
    return (os.getenv("RAGPRO_API_BASE") or "http://127.0.0.1:28080").rstrip("/")


def _assert_strict_real_config() -> Any:
    """清除配置缓存并强校验当前运行在 KB_STRICT_INTEGRATION=True 的真实依赖模式。"""
    get_config.cache_clear()
    cfg = get_config()
    assert cfg.KB_STRICT_INTEGRATION is True, "真实集成测试严禁静默降级，必须显式开启 KB_STRICT_INTEGRATION=true"
    validate_strict_integration_config(cfg)
    return cfg


def _poll_document_indexed(
    client: httpx.Client,
    *,
    headers: dict[str, str],
    doc_uid: str,
    timeout_seconds: float = 40.0,
) -> dict[str, Any]:
    """轮询文档详情直至入库任务到达完成终态。"""
    deadline = time.monotonic() + timeout_seconds
    last_payload: dict[str, Any] = {}
    while time.monotonic() < deadline:
        resp = client.get(f"/v1/documents/{doc_uid}", headers=headers)
        assert resp.status_code == 200, f"查询文档详情失败: status={resp.status_code}, body={resp.text}"
        last_payload = resp.json()["data"]
        status = str(last_payload.get("ingest_status") or "")
        if status in ("COMPLETED", "COMPLETED_WITH_DEGRADATION"):
            return last_payload
        if status in ("FAILED", "POISONED"):
            pytest.fail(f"文档入库失败: doc_uid={doc_uid}, payload={last_payload}")
        time.sleep(0.5)
    pytest.fail(f"等待文档入库超时: doc_uid={doc_uid}, last_payload={last_payload}")


def _poll_retrieve_phrase(
    client: httpx.Client,
    *,
    headers: dict[str, str],
    query: str,
    expected_phrase: str,
    expected_doc_uid: str,
    expected_version: int,
    expected_build_uid: str,
    timeout_seconds: float = 20.0,
) -> dict[str, Any]:
    """轮询在线混合检索接口，验证真实 Qdrant 召回目标短语及引用 doc_uid/doc_version/build_uid 精确匹配。"""
    deadline = time.monotonic() + timeout_seconds
    last_data: dict[str, Any] = {}
    while time.monotonic() < deadline:
        resp = client.post(
            "/v1/retrieve",
            headers=headers,
            json={
                "query": query,
                "top_k": 8,
            },
        )
        assert resp.status_code == 200, f"检索接口返回异常: status={resp.status_code}, body={resp.text}"
        last_data = resp.json()["data"]
        meta = last_data.get("_meta") or {}
        assert meta.get("retrieval_backend") == "qdrant", f"真实集成检索必须命中 Qdrant，禁止静默回退: _meta={meta}"
        evidences = last_data.get("evidences") or []
        citations_by_ref = index_citations_by_ref_id(meta.get("citations"), copy_items=False)
        matched_hits = [hit for hit in evidences if isinstance(hit, dict) and expected_phrase in str(hit.get("content") or hit.get("text") or "")]
        if matched_hits:
            for hit in matched_hits:
                ref_id = str(hit.get("ref_id") or "")
                assert ref_id in citations_by_ref, f"命中证据缺少引用条目: ref_id={ref_id!r}, citations={citations_by_ref}"
                citation = citations_by_ref[ref_id]
                assert citation["doc_uid"] == expected_doc_uid
                assert int(citation["doc_version"]) == expected_version
                assert citation["build_uid"] == expected_build_uid
            return last_data
        time.sleep(0.5)
    pytest.fail(f"真实检索未在超时内命中预期短语 {expected_phrase!r}: last_data={last_data}")


def test_pr02_real_pg_alembic_version_and_kb_tables() -> None:
    """验证真实 PostgreSQL 已迁移至 head 且全部 28 张 kb_* 表已就绪。"""
    cfg = _assert_strict_real_config()
    expected_kb_tables = {name for name in CustomBaseModel.metadata.tables if name.startswith("kb_")}
    assert len(expected_kb_tables) == 28

    async def _inspect_pg() -> tuple[str, set[str]]:
        """查询 alembic_version 与 public schema 下的 kb_* 业务表集合。"""
        engine = build_async_engine(cfg.pg_async_url, echo=False)
        try:
            async with engine.connect() as conn:
                assert await conn.scalar(text("SHOW server_version_num")) == "190000"
                version = (await conn.execute(text("SELECT version_num FROM alembic_version"))).scalar_one()
                rows = (
                    (
                        await conn.execute(
                            text(
                                "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public' AND table_name LIKE 'kb_%'",
                            ),
                        )
                    )
                    .scalars()
                    .all()
                )
                return str(version), {str(name) for name in rows}
        finally:
            await engine.dispose()

    alembic_version, actual_kb_tables = asyncio.run(_inspect_pg())
    assert alembic_version == "0016_pr25_ten_x_performance_indexes"
    assert "kb_chunk_evidences" in actual_kb_tables
    missing_tables = expected_kb_tables - actual_kb_tables
    assert not missing_tables, f"真实 PostgreSQL 缺少 kb_* 表: {sorted(missing_tables)}"


def test_pr02_real_api_liveness_and_readiness() -> None:
    """验证真实部署 API 的 /v1/health/live 与 /v1/health/ready 均返回 200 且四大依赖全部正常。"""
    _assert_strict_real_config()
    api_base = _api_base_url()

    with httpx.Client(base_url=api_base, timeout=15.0) as client:
        live_resp = client.get("/v1/health/live")
        assert live_resp.status_code == 200
        assert live_resp.json()["data"]["status"] == ServiceStatus.OK.value

        ready_resp = client.get("/v1/health/ready")
        assert ready_resp.status_code == 200
        ready_data = ready_resp.json()["data"]
        assert ready_data["ready"] is True
        components = ready_data["components"]
        for dep_name in (
            "database",
            "redis",
            "rustfs",
            "qdrant",
        ):
            assert components[dep_name]["enabled"] is True, f"依赖 {dep_name} 未启用"
            assert components[dep_name]["status"] == ServiceStatus.OK.value, f"依赖 {dep_name} 状态异常: {components[dep_name]}"


def test_pr02_real_celery_active_queues_and_per_queue_probes() -> None:
    """验证真实 Celery Worker 活动队列与远端注册任务通过拓扑校验，且三队列探针均由外部 Worker 执行并完成脱敏。"""
    _assert_strict_real_config()
    inspector = celery_app.control.inspect(timeout=5.0)
    raw_active = inspector.active_queues() or {}
    assert raw_active, "未探测到任何在线 Celery Worker"
    raw_registered = inspector.registered() or {}
    assert raw_registered, "未探测到任何远端 Celery Worker 已注册任务清单"

    normalized_active: dict[str, list[str]] = {
        worker_name: [str(item.get("name", "")) for item in queue_items if isinstance(item, dict) and item.get("name")]
        for worker_name, queue_items in raw_active.items()
    }
    normalized_registered: dict[str, list[str]] = {
        worker_name: [str(task_name) for task_name in task_items if task_name]
        for worker_name, task_items in raw_registered.items()
        if isinstance(task_items, list)
    }
    topology_errors = validate_celery_topology(
        app_instance=celery_app,
        active_queues_by_worker=normalized_active,
        registered_tasks_by_worker=normalized_registered,
    )
    assert topology_errors == [], f"真实 Celery 拓扑校验失败: {topology_errors}"

    current_pid = os.getpid()
    for target_queue in EXPECTED_TASK_QUEUES:
        probe_id = f"it-probe-{target_queue}-{uuid.uuid4().hex[:8]}"
        trace_id = f"trace-it-{target_queue}-{uuid.uuid4().hex[:8]}"
        request_id = f"req-it-{target_queue}-{uuid.uuid4().hex[:8]}"
        task_id = dispatch_queue_probe(
            probe_id=probe_id,
            target_queue=target_queue,
            trace_id=trace_id,
            request_id=request_id,
            payload_preview={
                "query": "real-integration-secret-query",
                "content": "real-integration-secret-content",
                "authorization": "Bearer real-integration-secret-token",
            },
        )
        result = AsyncResult(task_id, app=celery_app).get(timeout=20.0)
        assert result["probe_id"] == probe_id
        assert result["queue"] == target_queue
        assert int(result["worker_pid"]) != current_pid
        assert result["trace_id"] == trace_id
        assert result["request_id"] == request_id
        assert result["redacted_preview"]["query"] == "***"
        assert result["redacted_preview"]["content"] == "***"
        assert result["redacted_preview"]["authorization"] == "***"


def test_pr02_real_pg_dispatcher_once_cli() -> None:
    """验证独立 PG 派发与对账进程 python -m app.tasks.pg_dispatcher --once 正常执行并退出 0。"""
    _assert_strict_real_config()
    proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "app.tasks.pg_dispatcher",
            "--once",
        ],
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    assert proc.returncode == 0, f"pg_dispatcher --once 执行失败: stdout={proc.stdout}, stderr={proc.stderr}"


def test_pr02_real_baseline_markdown_and_chinese_pdf_seed_and_retrieve() -> None:
    """验证真实 API、Worker、PG、RustFS 与 Qdrant 链路下的 Markdown 与原生中文 PDF 上传入库与检索召回。"""
    _assert_strict_real_config()
    api_base = _api_base_url()
    evidence = load_expected_evidence()
    md_spec = evidence["markdown_sample"]
    pdf_spec = evidence["pdf_sample"]

    run_suffix = uuid.uuid4().hex[:8]
    tenant_id = f"tenant-pr02-it-{run_suffix}"
    kb_id = "kb-pr02-it"
    headers = {
        "X-Tenant-ID": tenant_id,
        "X-KB-ID": kb_id,
        "X-Authorized-KB-IDs": kb_id,
        "X-Trace-ID": f"trace-pr02-seed-{run_suffix}",
        "X-Request-ID": f"req-pr02-seed-{run_suffix}",
    }

    with httpx.Client(base_url=api_base, timeout=30.0) as client:
        # 1. 提交固定 Markdown v1 回归样本
        md_resp = client.post(
            "/v1/documents?wait_timeout_ms=15000",
            headers=headers,
            json={
                "title": BASELINE_MD_TITLE,
                "mime_type": md_spec["mime_type"],
                "content": load_baseline_markdown_v1(),
                "client_doc_id": f"{md_spec['client_doc_id']}-{run_suffix}",
            },
        )
        assert md_resp.status_code in (200, 202), f"Markdown 提交失败: {md_resp.status_code} {md_resp.text}"
        md_submit_data = md_resp.json()["data"]
        md_doc_uid = str(md_submit_data["doc_uid"])
        md_build_uid = str(md_submit_data["build_uid"])
        md_version = int(md_spec["v1_expected_version"])
        if md_resp.status_code == 202:
            md_detail = _poll_document_indexed(client, headers=headers, doc_uid=md_doc_uid)
            assert md_detail["active_build_uid"] == md_build_uid
            assert int(md_detail["active_version"]) == md_version

        # 2. 流式上传固定原生中文 PDF 回归样本
        pdf_bytes = load_baseline_native_chinese_pdf_bytes()
        pdf_resp = client.post(
            "/v1/documents/upload?wait_timeout_ms=15000",
            headers=headers,
            data={
                "title": BASELINE_PDF_TITLE,
                "mime_type": pdf_spec["mime_type"],
                "client_doc_id": f"{pdf_spec['client_doc_id']}-{run_suffix}",
            },
            files={
                "file": (
                    "native_chinese.pdf",
                    pdf_bytes,
                    "application/pdf",
                ),
            },
        )
        assert pdf_resp.status_code in (200, 202), f"原生中文 PDF 上传失败: {pdf_resp.status_code} {pdf_resp.text}"
        pdf_submit_data = pdf_resp.json()["data"]
        pdf_doc_uid = str(pdf_submit_data["doc_uid"])
        pdf_build_uid = str(pdf_submit_data["build_uid"])
        pdf_version = int(pdf_spec["expected_version"])
        if pdf_resp.status_code == 202:
            pdf_detail = _poll_document_indexed(client, headers=headers, doc_uid=pdf_doc_uid)
            assert pdf_detail["active_build_uid"] == pdf_build_uid
            assert int(pdf_detail["active_version"]) == pdf_version

        # 3. 校验真实 Qdrant 单引擎混合检索召回 Markdown 与双页原生中文 PDF 预期短语及引用元数据
        _poll_retrieve_phrase(
            client,
            headers=headers,
            query=md_spec["v1_query"],
            expected_phrase=md_spec["v1_expected_phrase"],
            expected_doc_uid=md_doc_uid,
            expected_version=md_version,
            expected_build_uid=md_build_uid,
        )
        _poll_retrieve_phrase(
            client,
            headers=headers,
            query=pdf_spec["page_1_query"],
            expected_phrase=pdf_spec["page_1_expected_phrase"],
            expected_doc_uid=pdf_doc_uid,
            expected_version=pdf_version,
            expected_build_uid=pdf_build_uid,
        )
        _poll_retrieve_phrase(
            client,
            headers=headers,
            query=pdf_spec["page_2_query"],
            expected_phrase=pdf_spec["page_2_expected_phrase"],
            expected_doc_uid=pdf_doc_uid,
            expected_version=pdf_version,
            expected_build_uid=pdf_build_uid,
        )
