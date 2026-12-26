# -*- coding: utf-8 -*-
# @Time    : 2026-12-24 23:30:00
# @Author  : yangyuexiong
# @File    : test_stage6_checkpoint_preview.py
"""Stage 6 Slice 1 测试：窗口断点续跑、协作取消、页预览与引用 preview_url、发布预演与 ADR。"""

import asyncio
import json
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import func, select, update

from app.components.parsing import build_ingest_handlers
from app.core.config import BaseConfig, get_config
from app.core.custom_exception import CustomException
from app.core.enums import BBoxPrecision, DocumentLifecycleStatus, IngestRunStatus, OutboxEventType
from app.db import session as db_session
from app.documents.decoders import DecodedDocument, DecodedPage, DocumentFormat
from app.documents.preview import PNG_MAGIC, render_page_preview, render_svg_page_preview
from app.documents.window_runner import (
    RunCancelledError,
    VisionResolvedPage,
    WindowBudgetConfig,
    WindowedPassRunner,
)
from app.integrations.storage import RustFSClient
from app.models.document import KbDocument, KbIngestRun
from app.models.outbox import KbOutboxEvent
from app.models.release import KbBinding, KbRelease
from app.pipelines.contracts import ChunkRecord, DocVisibilitySnapshot, RecallHit, SourceRef, UnitPage, UnitStream
from app.pipelines.templates import (
    DEFAULT_HYBRID_RETRIEVE_PIPELINE,
    DEFAULT_LEXICAL_RETRIEVE_PIPELINE,
    DEFAULT_PDF_INGEST_PIPELINE,
    DEFAULT_TEXT_INGEST_PIPELINE,
)
from app.retrieval.citations import pack_dual_citations, validate_and_pack_evidence
from app.services.document_service import (
    build_page_preview_key,
    build_window_checkpoint_key,
    cancel_ingest_run,
    execute_claimed_ingest_run,
    get_document_page_preview,
)
from tests.ingest_support import create_ingest_app, submit_with_test_worker

REPO_ROOT = Path(__file__).resolve().parents[2]
_TINY_VALID_PNG = PNG_MAGIC + b"\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01\x08\x02\x00\x00\x00\x90wS\xde"


def _make_multipage_decoded_doc() -> tuple[DecodedDocument, SourceRef]:
    """构造 6 页测试文档（含跨窗标题栈与跨窗续表）。"""
    pages = [
        DecodedPage(
            page_no=1,
            raw_text="# 第一章 总则\n本规范用于企业级文档解析测试。\n| 指标 | 阈值 |\n| --- | --- |\n| 延迟 | 200ms |",
            visible_char_count=48,
        ),
        DecodedPage(
            page_no=2,
            raw_text="| 指标 | 阈值 |\n| --- | --- |\n| 吞吐 | 1000rps |",
            visible_char_count=26,
        ),
        DecodedPage(
            page_no=3,
            raw_text="续表\n| 指标 | 阈值 |\n| --- | --- |\n| 可用性 | 99.99% |",
            visible_char_count=28,
        ),
        DecodedPage(
            page_no=4,
            raw_text="## 1.1 安全基线\n所有访问必须携带租户作用域头。",
            visible_char_count=26,
        ),
        DecodedPage(
            page_no=5,
            raw_text="",
            is_scan_page=True,
            visible_char_count=0,
        ),
        DecodedPage(
            page_no=6,
            raw_text="## 1.2 审计留痕\n所有关键操作均记录不可变审计日志。",
            visible_char_count=28,
        ),
    ]
    raw_bytes = b"\n---PAGE---\n".join(p.raw_text.encode("utf-8") for p in pages)
    decoded = DecodedDocument(
        doc_format=DocumentFormat.PDF,
        pages=pages,
        full_text="\n".join(p.raw_text for p in pages),
        page_count=len(pages),
    )
    source = SourceRef(
        filename="enterprise-spec.pdf",
        mime_type="application/pdf",
        sha256="a" * 64,
        size_bytes=len(raw_bytes),
        raw_bytes=raw_bytes,
        object_key="aa/aa/" + "a" * 64,
    )
    return decoded, source


def _make_chunk(
    *,
    doc_uid: str = "doc-001",
    page_start: int = 3,
    prov_boxes: list[dict[str, Any]] | None = None,
) -> ChunkRecord:
    """构造标准化测试切块记录。"""
    return ChunkRecord(
        chunk_uid=f"chunk-{doc_uid}-{page_start}",
        tenant_id="tenant-a",
        kb_id="kb-a",
        doc_uid=doc_uid,
        doc_version=1,
        build_uid="build-001",
        chunk_index=0,
        node_id="n1",
        parent_node_id=None,
        doc_title="企业安全管理规范",
        heading_path="企业安全管理规范 > 第一章 总则",
        chunk_text="核心系统必须启用双因素认证。",
        raw_text="核心系统必须启用双因素认证。",
        page_start=page_start,
        std_code="CORP-SEC_001",
        doc_year=2025,
        tag_facets=["org_domain:信息安全"],
        prov_boxes=prov_boxes if prov_boxes is not None else [],
        token_count=20,
    )


def test_window_runner_checkpoint_save_and_resume_skips_completed_windows() -> None:
    """验证窗口检查点保存与断点续跑：跳过已完成窗口且跨窗状态与最终 DOM 完全等价。"""
    decoded, source = _make_multipage_decoded_doc()
    budget = WindowBudgetConfig(max_window_pages=2)
    runner = WindowedPassRunner(budget=budget)

    async def _baseline_vision(page_no: int, _b: bytes, _m: str) -> VisionResolvedPage:
        return VisionResolvedPage(
            page_no=page_no,
            text="第5页扫描件识别文本：关键配置需经双人复核。",
            bbox_precision=BBoxPrecision.REGION_BAND,
        )

    baseline_dom, baseline_cps = asyncio.run(
        runner.run(decoded, source=source, doc_title="企业级解析规范", vision_resolver=_baseline_vision),
    )
    assert len(baseline_cps) == 3

    saved_store: dict[int, dict[str, Any]] = {}
    first_attempt_windows: list[int] = []

    async def _save_fail_on_window_2(window_idx: int, state_payload: dict[str, Any]) -> None:
        first_attempt_windows.append(window_idx)
        saved_store[window_idx] = json.loads(json.dumps(state_payload, ensure_ascii=False))
        if window_idx == 1:
            raise RuntimeError("模拟第 1 窗落盘后进程崩溃")

    async def _load_latest() -> dict[str, Any] | None:
        if not saved_store:
            return None
        latest_idx = max(saved_store.keys())
        return saved_store[latest_idx]

    with pytest.raises(RuntimeError, match="进程崩溃"):
        asyncio.run(
            runner.run(
                decoded,
                source=source,
                doc_title="企业级解析规范",
                vision_resolver=_baseline_vision,
                save_window_checkpoint=_save_fail_on_window_2,
                load_latest_window_checkpoint=_load_latest,
            ),
        )

    assert first_attempt_windows == [0, 1]
    assert set(saved_store.keys()) == {0, 1}
    cp1 = saved_store[1]
    assert cp1["window_idx"] == 1
    assert "cross_window_state" in cp1
    assert cp1["cross_window_state"]["active_heading_path"] == ["第一章 总则", "1.1 安全基线"]
    assert cp1["emitted_window_nodes"]
    assert [p["page_no"] for p in cp1["emitted_pages"]] == [3, 4]

    resumed_saved_windows: list[int] = []
    vision_called_pages: list[int] = []

    async def _save_resume(window_idx: int, state_payload: dict[str, Any]) -> None:
        resumed_saved_windows.append(window_idx)
        saved_store[window_idx] = json.loads(json.dumps(state_payload, ensure_ascii=False))

    async def _tracking_vision(page_no: int, _b: bytes, _m: str) -> VisionResolvedPage:
        vision_called_pages.append(page_no)
        return VisionResolvedPage(
            page_no=page_no,
            text="第5页扫描件识别文本：关键配置需经双人复核。",
            bbox_precision=BBoxPrecision.REGION_BAND,
        )

    resumed_dom, resumed_cps = asyncio.run(
        runner.run(
            decoded,
            source=source,
            doc_title="企业级解析规范",
            vision_resolver=_tracking_vision,
            save_window_checkpoint=_save_resume,
            load_latest_window_checkpoint=_load_latest,
        ),
    )

    assert resumed_saved_windows == [2]
    assert vision_called_pages == [5]
    assert len(resumed_cps) == 3
    assert [n.to_tree_dict() for n in resumed_dom.root_nodes] == [n.to_tree_dict() for n in baseline_dom.root_nodes]
    assert resumed_dom.total_tokens == baseline_dom.total_tokens
    assert [p.page_no for p in resumed_dom.page_probes] == [1, 2, 3, 4, 5, 6]


def test_execute_claimed_ingest_run_persists_rustfs_checkpoints_and_resumes_on_retry(
    isolated_db: Path,
    tmp_path: Path,
) -> None:
    """验证 document_service 使用 RustFS 持久化 checkpoints/{run_uid}/window_{idx}.json 并在重试时跳过已完成窗口。"""
    del isolated_db
    storage = RustFSClient(enabled=False, local_dir=tmp_path / "rustfs_cp")
    raw_pdf_text = (
        "%PDF-1.4\n"
        "BT (Chapter 1 Architecture Overview: Native typed async DAG engine for enterprise multimodal knowledge base) Tj ET\n"
        "---PAGE---\n"
        "BT (Section 1.1 Interface Specification: Precheck windowed parsing structure repair hybrid chunking and archival) Tj ET\n"
        "---PAGE---\n"
        "BT (Section 1.2 Security Policy: Per window checkpoint persisted to RustFS and resumed from next window on retry) Tj ET"
    )

    async def _run_scenario() -> None:
        async with db_session.AsyncSessionLocal() as session:
            queued = await submit_with_test_worker(
                session,
                tenant_id="tenant-cp",
                kb_id="kb-cp",
                title="checkpoint-resume.pdf",
                content=raw_pdf_text,
                mime_type="application/pdf",
                wait_timeout_ms=0,
                storage_client=storage,
            )
            doc_uid = queued["doc_uid"]
            run_uid = queued["run_uid"]

            # 首次执行：在写入 window_1.json 后模拟崩溃，确保 window_0.json 与 window_1.json 均已写入 RustFS。
            real_put = storage.put_object
            put_keys_attempt1: list[str] = []

            async def _failing_put(
                bucket: str,
                key: str,
                body: bytes,
                content_type: str = "application/octet-stream",
                metadata: dict[str, str] | None = None,
            ) -> dict[str, Any]:
                put_keys_attempt1.append(key)
                res = await real_put(bucket, key, body, content_type=content_type, metadata=metadata)
                if key == build_window_checkpoint_key(run_uid, 1):
                    raise RuntimeError("模拟窗口 1 保存后 Worker 意外中断")
                return res

            storage.put_object = _failing_put  # type: ignore[method-assign]
            with pytest.raises(CustomException, match="Worker 意外中断"):
                await execute_claimed_ingest_run(
                    session,
                    tenant_id="tenant-cp",
                    kb_id="kb-cp",
                    doc_uid=doc_uid,
                    run_uid=run_uid,
                    storage_client=storage,
                    window_budget=WindowBudgetConfig(max_window_pages=1),
                )

            storage.put_object = real_put  # type: ignore[method-assign]
            cp0_key = build_window_checkpoint_key(run_uid, 0)
            cp1_key = build_window_checkpoint_key(run_uid, 1)
            cp2_key = build_window_checkpoint_key(run_uid, 2)
            assert await storage.exists(storage.bucket_docpack, cp0_key)
            assert await storage.exists(storage.bucket_docpack, cp1_key)
            assert not await storage.exists(storage.bucket_docpack, cp2_key)

            cp1_payload = json.loads((await storage.get_object(storage.bucket_docpack, cp1_key)).decode("utf-8"))
            assert cp1_payload["window_idx"] == 1
            assert "cross_window_state" in cp1_payload
            assert cp1_payload["emitted_window_nodes"]
            assert cp1_payload["emitted_pages"]

            # 模拟对账器将中断任务重新入队为 QUEUED 后重试同一 run_uid：确认 window_0 与 window_1 不再重跑、仅从 window_2 续跑完成。
            await session.execute(
                update(KbIngestRun)
                .where(KbIngestRun.run_uid == run_uid)
                .values(run_status=IngestRunStatus.QUEUED.value, worker_owner=None, lease_expires_at=None),
            )
            await session.commit()
            put_keys_attempt2: list[str] = []

            async def _tracking_put(
                bucket: str,
                key: str,
                body: bytes,
                content_type: str = "application/octet-stream",
                metadata: dict[str, str] | None = None,
            ) -> dict[str, Any]:
                put_keys_attempt2.append(key)
                return await real_put(bucket, key, body, content_type=content_type, metadata=metadata)

            storage.put_object = _tracking_put  # type: ignore[method-assign]
            result = await execute_claimed_ingest_run(
                session,
                tenant_id="tenant-cp",
                kb_id="kb-cp",
                doc_uid=doc_uid,
                run_uid=run_uid,
                storage_client=storage,
                window_budget=WindowBudgetConfig(max_window_pages=1),
            )
            assert result is not None
            assert result["run_status"] == IngestRunStatus.SUCCEEDED.value
            assert result["active_version"] == 1
            assert result["chunk_count"] >= 1
            assert cp0_key not in put_keys_attempt2
            assert cp1_key not in put_keys_attempt2
            assert cp2_key in put_keys_attempt2

    asyncio.run(_run_scenario())


def test_cooperative_cancellation_in_window_runner_and_vision_resolve() -> None:
    """验证 WindowedPassRunner 与 vision.resolve 在窗口边界检测到 is_cancelled 后立即中止。"""
    decoded, source = _make_multipage_decoded_doc()
    budget = WindowBudgetConfig(max_window_pages=2)
    runner = WindowedPassRunner(budget=budget)

    processed_windows: list[int] = []
    cancel_state = {"flag": False}

    async def _on_cp(cp: dict[str, Any]) -> None:
        processed_windows.append(int(cp["window_index"]))
        if int(cp["window_index"]) == 0:
            cancel_state["flag"] = True

    async def _is_cancelled() -> bool:
        return cancel_state["flag"]

    with pytest.raises(RunCancelledError) as exc_info:
        asyncio.run(
            runner.run(
                decoded,
                source=source,
                on_window_checkpoint=_on_cp,
                is_cancelled=_is_cancelled,
            ),
        )
    assert isinstance(exc_info.value, CustomException)
    assert processed_windows == [0]

    # 验证 vision.resolve@1.0.0 在窗口边界同样响应 is_cancelled。
    scan_pages = [UnitPage(page_no=idx, raw_text="", is_scan_page=True) for idx in range(1, 5)]
    stream = UnitStream(
        source=source,
        input_family="pdf_ofd",
        doc_format="pdf",
        pages=scan_pages,
    )
    vision_calls: list[int] = []
    vision_cancel = {"flag": False}

    async def _vision_stub(page_no: int, _b: bytes, _m: str) -> VisionResolvedPage:
        vision_calls.append(page_no)
        if page_no == 2:
            vision_cancel["flag"] = True
        return VisionResolvedPage(page_no=page_no, text=f"第{page_no}页正文")

    handlers = build_ingest_handlers(
        doc_title="scan.pdf",
        tenant_id="t1",
        kb_id="k1",
        doc_uid="d1",
        doc_version=1,
        build_uid="b1",
        vision_resolver=_vision_stub,
        window_budget=WindowBudgetConfig(max_window_pages=2),
        is_cancelled=lambda: vision_cancel["flag"],
    )
    with pytest.raises(RunCancelledError):
        asyncio.run(handlers["vision.resolve@1.0.0"](stream, {"window_pages": 2}, {}))
    assert vision_calls == [1, 2]


def test_cooperative_cancel_endpoint_tenant_isolation_and_no_promotion(
    isolated_db: Path,
    isolated_rustfs_local_dir: Path,
    tmp_path: Path,
) -> None:
    """验证 POST /v1/runs/{run_uid}/cancel 租户隔离及运行中取消不翻转文档 active_version。"""
    del isolated_db
    storage = RustFSClient(enabled=False, local_dir=tmp_path / "rustfs_cancel")

    async def _scenario() -> None:
        async with db_session.AsyncSessionLocal() as session:
            # 1) 先完整发布 v1，确保 active_version == 1。
            v1_res = await submit_with_test_worker(
                session,
                tenant_id="tenant-c",
                kb_id="kb-c",
                title="policy-doc.pdf",
                content="%PDF-1.4\nBT (Chapter 1 Initial Version: Enterprise knowledge base blue green release standard) Tj ET",
                mime_type="application/pdf",
                client_doc_id="cancel-doc-1",
                wait_timeout_ms=8000,
                storage_client=storage,
            )
            assert v1_res["active_version"] == 1
            v1_build_uid = v1_res["build_uid"]
            doc_uid = v1_res["doc_uid"]

            # 2) 提交 v2 为异步排队任务（含 3 页分 3 窗）。
            v2_content = (
                "%PDF-1.4\n"
                "BT (Chapter 1 Version Two Page One: Cooperative cancellation check at every window boundary) Tj ET\n"
                "---PAGE---\n"
                "BT (Section 1.1 Version Two Page Two: Abort cleanly without promoting active version on cancel) Tj ET\n"
                "---PAGE---\n"
                "BT (Section 1.2 Version Two Page Three: No index outbox event emitted for cancelled ingest run) Tj ET"
            )
            v2_queued = await submit_with_test_worker(
                session,
                tenant_id="tenant-c",
                kb_id="kb-c",
                title="policy-doc.pdf",
                content=v2_content,
                mime_type="application/pdf",
                client_doc_id="cancel-doc-1",
                wait_timeout_ms=0,
                storage_client=storage,
            )
            run_uid_v2 = v2_queued["run_uid"]

            # 3) 在 window_0 落盘后通过独立会话触发 cancel_ingest_run（模拟并发调用 /v1/runs/{run_uid}/cancel）。
            real_put = storage.put_object

            async def _put_and_cancel_after_w0(
                bucket: str,
                key: str,
                body: bytes,
                content_type: str = "application/octet-stream",
                metadata: dict[str, str] | None = None,
            ) -> dict[str, Any]:
                res = await real_put(bucket, key, body, content_type=content_type, metadata=metadata)
                if key == build_window_checkpoint_key(run_uid_v2, 0):
                    async with db_session.AsyncSessionLocal() as cancel_session:
                        cancel_out = await cancel_ingest_run(
                            cancel_session,
                            tenant_id="tenant-c",
                            kb_id="kb-c",
                            run_uid=run_uid_v2,
                        )
                        assert cancel_out["run_status"] == IngestRunStatus.CANCELLED.value
                return res

            storage.put_object = _put_and_cancel_after_w0  # type: ignore[method-assign]
            cancelled_result = await execute_claimed_ingest_run(
                session,
                tenant_id="tenant-c",
                kb_id="kb-c",
                doc_uid=doc_uid,
                run_uid=run_uid_v2,
                storage_client=storage,
                window_budget=WindowBudgetConfig(max_window_pages=1),
            )
            assert cancelled_result is not None
            assert cancelled_result["run_status"] == IngestRunStatus.CANCELLED.value
            assert cancelled_result["cancelled"] is True
            assert cancelled_result["active_version"] == 1
            assert cancelled_result["active_build_uid"] == v1_build_uid
            assert cancelled_result["outbox_acked"] is False

            # 验证数据库中文档 active_version 未翻转，且 v2 未写入 UPSERT_INDEX 发件箱。
            doc_row = (await session.execute(select(KbDocument).where(KbDocument.doc_uid == doc_uid))).scalar_one()
            assert doc_row.active_version == 1
            assert doc_row.active_build_uid == v1_build_uid

            run_row = (await session.execute(select(KbIngestRun).where(KbIngestRun.run_uid == run_uid_v2))).scalar_one()
            assert run_row.run_status == IngestRunStatus.CANCELLED.value

            v2_outbox_count = (
                await session.execute(
                    select(func.count())
                    .select_from(KbOutboxEvent)
                    .where(
                        KbOutboxEvent.doc_uid == doc_uid,
                        KbOutboxEvent.doc_version == 2,
                        KbOutboxEvent.event_type == OutboxEventType.UPSERT_INDEX.value,
                    ),
                )
            ).scalar_one()
            assert v2_outbox_count == 0

    asyncio.run(_scenario())

    # HTTP 路由层验证：跨租户 404、PENDING 取消 200、幂等重复取消、终态 SUCCEEDED 拒绝 409。
    headers_a = {"X-Tenant-Id": "tenant-http-a", "X-Kb-Id": "kb-http-a"}
    headers_b = {"X-Tenant-Id": "tenant-http-b", "X-Kb-Id": "kb-http-a"}
    test_app = create_ingest_app(BaseConfig(ENV="test", RUSTFS_LOCAL_DIR=str(isolated_rustfs_local_dir)))

    with TestClient(test_app) as client:
        queued_resp = client.post(
            "/v1/documents?wait_timeout_ms=0",
            headers=headers_a,
            json={"title": "pending.md", "content": "# 标题\n正文内容", "mime_type": "text/markdown"},
        )
        assert queued_resp.status_code == 202
        pending_run_uid = queued_resp.json()["data"]["run_uid"]

        cross_tenant_resp = client.post(f"/v1/runs/{pending_run_uid}/cancel", headers=headers_b)
        assert cross_tenant_resp.status_code == 404

        cancel_resp = client.post(f"/v1/runs/{pending_run_uid}/cancel", headers=headers_a)
        assert cancel_resp.status_code == 200
        cancel_data = cancel_resp.json()["data"]
        assert cancel_data["run_status"] == IngestRunStatus.CANCELLED.value
        assert cancel_data["cancelled"] is True
        assert cancel_data["already_terminal"] is False

        idempotent_resp = client.post(f"/v1/runs/{pending_run_uid}/cancel", headers=headers_a)
        assert idempotent_resp.status_code == 200
        assert idempotent_resp.json()["data"]["already_terminal"] is True

        done_resp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=headers_a,
            json={"title": "done.md", "content": "# 标题\n已完成构建的文档正文", "mime_type": "text/markdown"},
        )
        assert done_resp.status_code == 200
        done_run_uid = done_resp.json()["data"]["run_uid"]

        conflict_resp = client.post(f"/v1/runs/{done_run_uid}/cancel", headers=headers_a)
        assert conflict_resp.status_code == 409


def test_page_preview_renderer_svg_png_and_endpoint_isolation(
    isolated_db: Path,
    isolated_rustfs_local_dir: Path,
) -> None:
    """验证离线 SVG、缓存/外部 PNG 渲染以及页预览路由的租户隔离与缓存头。"""
    del isolated_db

    # 1) 离线确定性 SVG 与 XML 转义
    svg_a = render_svg_page_preview(
        doc_title="安全规范 <v1 & test>",
        page_no=2,
        excerpt="第2页核心条款：<script>alert(1)</script>",
        total_pages=5,
    )
    svg_b = render_svg_page_preview(
        doc_title="安全规范 <v1 & test>",
        page_no=2,
        excerpt="第2页核心条款：<script>alert(1)</script>",
        total_pages=5,
    )
    assert svg_a == svg_b
    svg_text = svg_a.decode("utf-8")
    assert svg_text.startswith('<?xml version="1.0" encoding="UTF-8"?>')
    assert "Page 2 / 5" in svg_text
    assert "&lt;script&gt;alert(1)&lt;/script&gt;" in svg_text
    assert "<script>" not in svg_text

    # 2) 缓存 PNG 与可插拔外部适配器优先返回 image/png
    cached_out = render_page_preview(
        doc_title="doc",
        page_no=1,
        cached_png=_TINY_VALID_PNG,
        cached_source="rustfs_cache",
    )
    assert cached_out.media_type == "image/png"
    assert cached_out.renderer == "rustfs_cache"
    assert cached_out.content == _TINY_VALID_PNG

    ext_out = render_page_preview(
        doc_title="doc",
        page_no=1,
        raw_bytes=b"%PDF-1.7 mock",
        mime_type="application/pdf",
        enable_cli_renderer=False,
        external_renderer=lambda _b, _p, _dpi: _TINY_VALID_PNG,
    )
    assert ext_out.media_type == "image/png"
    assert ext_out.renderer == "external_renderer"

    # 3) HTTP 路由 GET /v1/documents/{doc_uid}/pages/{page_no}/preview
    headers_a = {"X-Tenant-Id": "tenant-prev-a", "X-Kb-Id": "kb-prev"}
    headers_b = {"X-Tenant-Id": "tenant-prev-b", "X-Kb-Id": "kb-prev"}
    test_app = create_ingest_app(BaseConfig(ENV="test", RUSTFS_LOCAL_DIR=str(isolated_rustfs_local_dir)))

    with TestClient(test_app) as client:
        submit_resp = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=headers_a,
            json={
                "title": "ISO/IEC 27001-2022 信息安全要求",
                "content": "# 第一章 访问控制\n所有特权账号必须启用多因素认证与操作留痕。",
                "mime_type": "text/markdown",
            },
        )
        assert submit_resp.status_code == 200
        doc_uid = submit_resp.json()["data"]["doc_uid"]

        # 离线 SVG 预览
        svg_resp = client.get(f"/v1/documents/{doc_uid}/pages/1/preview", headers=headers_a)
        assert svg_resp.status_code == 200
        assert svg_resp.headers["content-type"].startswith("image/svg+xml")
        assert "max-age=" in svg_resp.headers.get("cache-control", "")
        assert svg_resp.headers.get("etag")
        assert "Page 1" in svg_resp.text
        assert "多因素认证" in svg_resp.text

        # 非法页码 0 -> 400（应用全局参数校验处理器返回 400）
        bad_page_resp = client.get(f"/v1/documents/{doc_uid}/pages/0/preview", headers=headers_a)
        assert bad_page_resp.status_code == 400

        # 跨租户隔离 -> 404
        other_tenant_resp = client.get(f"/v1/documents/{doc_uid}/pages/1/preview", headers=headers_b)
        assert other_tenant_resp.status_code == 404

        # 预置 RustFS PNG 缓存 -> 返回 image/png
        storage = RustFSClient.from_settings(get_config())
        png_key = build_page_preview_key(doc_uid, 1, 1)
        asyncio.run(storage.put_object(storage.bucket_docpack, png_key, _TINY_VALID_PNG, content_type="image/png"))

        png_resp = client.get(f"/v1/documents/{doc_uid}/pages/1/preview", headers=headers_a)
        assert png_resp.status_code == 200
        assert png_resp.headers["content-type"].startswith("image/png")
        assert png_resp.content == _TINY_VALID_PNG


def test_citations_include_preview_url_unit_and_retrieve_api(
    isolated_db: Path,
    isolated_rustfs_local_dir: Path,
) -> None:
    """验证 pack_dual_citations、validate_and_pack_evidence 与 /v1/retrieve 返回标准 preview_url。"""
    del isolated_db
    chunk_p4 = _make_chunk(doc_uid="doc-xyz", page_start=4)
    chunk_no_page = _make_chunk(doc_uid="doc-fallback", page_start=0)

    hit_p4 = RecallHit(chunk=chunk_p4, score=0.95, channel="bm25")
    hit_no_page = RecallHit(chunk=chunk_no_page, score=0.80, channel="bm25")

    packed_dual = pack_dual_citations([hit_p4, hit_no_page], top_k=5)
    dual_cits = packed_dual["_meta"]["citations"]
    assert dual_cits[0]["preview_url"] == "/v1/documents/doc-xyz/pages/4/preview"
    assert dual_cits[1]["preview_url"] == "/v1/documents/doc-fallback/pages/1/preview"

    vis_map = {
        "doc-xyz": DocVisibilitySnapshot(
            doc_uid="doc-xyz",
            active_version=1,
            active_build_uid="build-001",
            lifecycle_status=DocumentLifecycleStatus.ACTIVE.value,
        ),
    }
    evidence_set = validate_and_pack_evidence([hit_p4], visibility_map=vis_map)
    assert evidence_set.citations[0]["preview_url"] == "/v1/documents/doc-xyz/pages/4/preview"
    assert evidence_set["_meta"]["citations"][0]["preview_url"] == "/v1/documents/doc-xyz/pages/4/preview"

    # 端到端检索 API 校验
    headers = {"X-Tenant-Id": "tenant-cit", "X-Kb-Id": "kb-cit"}
    test_app = create_ingest_app(BaseConfig(ENV="test", RUSTFS_LOCAL_DIR=str(isolated_rustfs_local_dir)))
    with TestClient(test_app) as client:
        sub = client.post(
            "/v1/documents?wait_timeout_ms=10000",
            headers=headers,
            json={
                "title": "审计规范",
                "content": "# 第一章 日志留存\n审计日志应当至少保留一百八十天并防止篡改。",
                "mime_type": "text/markdown",
            },
        )
        assert sub.status_code == 200
        doc_uid = sub.json()["data"]["doc_uid"]

        ret = client.post(
            "/v1/retrieve",
            headers=headers,
            json={"query": "审计日志保留天数", "top_k": 5},
        )
        assert ret.status_code == 200
        citations = ret.json()["data"]["_meta"]["citations"]
        assert citations
        preview_url = citations[0]["preview_url"]
        assert preview_url == f"/v1/documents/{doc_uid}/pages/1/preview"

        # 顺手使用 citation 中的 preview_url 直接拉取页预览确认闭环可用！
        preview_resp = client.get(preview_url, headers=headers)
        assert preview_resp.status_code == 200
        assert preview_resp.headers["content-type"].startswith("image/svg+xml")


def test_release_dry_run_preview_zero_mutation_and_diff(
    isolated_db: Path,
    isolated_rustfs_local_dir: Path,
) -> None:
    """验证 POST /v1/admin/releases/preview 编译、策略检查、差异对比且严格零写库。"""
    del isolated_db
    headers = {"X-Tenant-Id": "tenant-dry", "X-Kb-Id": "kb-dry"}

    candidate_v1 = {
        "ingest_routes": {
            "application/pdf": DEFAULT_PDF_INGEST_PIPELINE,
            "text/markdown": DEFAULT_TEXT_INGEST_PIPELINE,
        },
        "retrieve_profiles": {
            "default": DEFAULT_HYBRID_RETRIEVE_PIPELINE,
        },
        "policies": [
            "current-version@1",
            "source-required@1",
            "amends-co-recall@1",
        ],
        "index_contract": {"schema": "chunks/v1"},
    }

    async def _db_counts() -> tuple[int, int]:
        async with db_session.AsyncSessionLocal() as session:
            rel_cnt = (await session.execute(select(func.count()).select_from(KbRelease))).scalar_one()
            bind_cnt = (await session.execute(select(func.count()).select_from(KbBinding))).scalar_one()
            return int(rel_cnt), int(bind_cnt)

    test_app = create_ingest_app(BaseConfig(ENV="test", RUSTFS_LOCAL_DIR=str(isolated_rustfs_local_dir)))
    with TestClient(test_app) as client:
        # 1) 尚无生效绑定时预演：零落库
        preview_1 = client.post(
            "/v1/admin/releases/preview",
            headers=headers,
            json={"release_code": "candidate@1", "definition": candidate_v1},
        )
        assert preview_1.status_code == 200
        data_1 = preview_1.json()["data"]
        assert data_1["dry_run"] is True
        assert data_1["valid"] is True
        assert data_1["ingest_route_count"] == 2
        assert data_1["retrieve_profile_count"] == 1
        assert len(data_1["graphs"]) == 3
        assert all(g["node_count"] >= 1 and g["layer_count"] >= 1 for g in data_1["graphs"])
        assert data_1["diff"]["has_active_binding"] is False
        assert data_1["diff"]["added_routes"] == ["application/pdf", "text/markdown"]
        assert data_1["diff"]["added_profiles"] == ["default"]
        assert data_1["policy_checks"]["valid"] is True
        assert asyncio.run(_db_counts()) == (0, 0)

        # 2) 正式发布 candidate_v1
        pub_resp = client.post(
            "/v1/admin/kbs/kb-dry/releases",
            headers=headers,
            json={"release_code": "live@1", "definition": candidate_v1},
        )
        assert pub_resp.status_code == 200
        pub_data = pub_resp.json()["data"]
        assert asyncio.run(_db_counts()) == (1, 1)

        # 3) 预演相同定义 -> diff.changed == False 且仍零新增行
        same_preview = client.post(
            "/v1/admin/releases/preview",
            headers=headers,
            json={"definition": candidate_v1},
        )
        assert same_preview.status_code == 200
        same_diff = same_preview.json()["data"]["diff"]
        assert same_diff["has_active_binding"] is True
        assert same_diff["changed"] is False
        assert same_diff["active_release_code"] == "live@1"
        assert same_diff["unchanged_routes"] == ["application/pdf", "text/markdown"]
        assert same_diff["unchanged_profiles"] == ["default"]
        assert asyncio.run(_db_counts()) == (1, 1)

        # 4) 预演变更定义（修改 default、新增 fast、移除 text/markdown、变更策略与 index_contract）
        candidate_v2 = {
            "ingest_routes": {
                "application/pdf": DEFAULT_PDF_INGEST_PIPELINE,
                "text/plain": DEFAULT_TEXT_INGEST_PIPELINE,
            },
            "retrieve_profiles": {
                "default": DEFAULT_LEXICAL_RETRIEVE_PIPELINE,
                "fast": DEFAULT_LEXICAL_RETRIEVE_PIPELINE,
            },
            "policies": [
                "current-version@1",
                "source-required@1",
            ],
            "index_contract": {"schema": "chunks/v2"},
        }
        diff_preview = client.post(
            "/v1/admin/releases/preview",
            headers=headers,
            json={"kb_id": "kb-dry", "release_code": "candidate@2", "definition": candidate_v2},
        )
        assert diff_preview.status_code == 200
        diff_data = diff_preview.json()["data"]["diff"]
        assert diff_data["changed"] is True
        assert diff_data["added_routes"] == ["text/plain"]
        assert diff_data["removed_routes"] == ["text/markdown"]
        assert diff_data["unchanged_routes"] == ["application/pdf"]
        assert diff_data["added_profiles"] == ["fast"]
        assert diff_data["modified_profiles"] == ["default"]
        assert diff_data["removed_policies"] == ["amends-co-recall@1"]
        assert diff_data["index_contract_changed"] is True

        # 再次确认 DB 行数和当前生效绑定版本丝毫未动！
        assert asyncio.run(_db_counts()) == (1, 1)

        async def _assert_binding_unchanged() -> None:
            async with db_session.AsyncSessionLocal() as session:
                binding = (
                    await session.execute(
                        select(KbBinding).where(KbBinding.tenant_id == "tenant-dry", KbBinding.kb_id == "kb-dry"),
                    )
                ).scalar_one()
                assert binding.active_release_code == "live@1"
                assert int(binding.revision) == int(pub_data["revision"])

        asyncio.run(_assert_binding_unchanged())

        # 5) 未注册策略 -> fail-closed 返回 400 且零落库
        bad_policy_resp = client.post(
            "/v1/admin/releases/preview",
            headers=headers,
            json={
                "definition": {
                    **candidate_v1,
                    "policies": ["nonexistent-policy@9"],
                },
            },
        )
        assert bad_policy_resp.status_code == 400
        assert asyncio.run(_db_counts()) == (1, 1)

        # 6) 越权指定未授权 kb_id -> 返回 403 且零落库
        forbidden_kb_resp = client.post(
            "/v1/admin/releases/preview",
            headers=headers,
            json={
                "kb_id": "other-unauthorized-kb",
                "definition": candidate_v1,
            },
        )
        assert forbidden_kb_resp.status_code == 403
        assert asyncio.run(_db_counts()) == (1, 1)


def test_adr_0001_native_dag_engine_document_present() -> None:
    """验证 ADR-0001 架构决策记录存在且涵盖全部核心选型依据。"""
    adr_path = REPO_ROOT / "docs" / "ADR-0001-haystack-v2-runtime.md"
    assert adr_path.is_file()
    content = adr_path.read_text(encoding="utf-8")
    assert "Haystack 2.x" in content
    assert "fail-closed" in content.lower()
    assert "compiled_digest" in content
    assert "import-linter" in content


def test_post_pipeline_cancel_race_atomic_cas_blocks_promotion(
    isolated_db: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证流水线完成后的并发取消竞态被原子 SQL CAS 拦截，不覆盖 CANCELLED 且不翻转 active_version / 不入队 UPSERT_INDEX。"""
    del isolated_db
    storage = RustFSClient(enabled=False, local_dir=tmp_path / "rustfs_cas_cancel")

    async def _scenario() -> None:
        async with db_session.AsyncSessionLocal() as session:
            v1_res = await submit_with_test_worker(
                session,
                tenant_id="tenant-cas",
                kb_id="kb-cas",
                title="cas-policy.md",
                content="# 第一章 V1 基线\n初始生效版本正文。",
                mime_type="text/markdown",
                client_doc_id="doc-cas-001",
                wait_timeout_ms=8000,
                storage_client=storage,
            )
            assert v1_res["active_version"] == 1
            v1_build_uid = v1_res["build_uid"]
            doc_uid = v1_res["doc_uid"]

            v2_queued = await submit_with_test_worker(
                session,
                tenant_id="tenant-cas",
                kb_id="kb-cas",
                title="cas-policy.md",
                content="# 第一章 V2 变更\n在最终提交前发生并发取消。",
                mime_type="text/markdown",
                client_doc_id="doc-cas-001",
                wait_timeout_ms=0,
                storage_client=storage,
            )
            run_uid_v2 = v2_queued["run_uid"]

            # 场景 A：流水线完成后、DocPack 归档上传期间（尚未进入最终 DB 写事务）独立会话并发调用 cancel_ingest_run，
            # 验证最终落盘前重检与原子 CAS 阻止提交、不覆盖 CANCELLED、不翻转 active_version、不入队 UPSERT_INDEX。
            real_put = storage.put_object
            docpack_cancel_triggered = {"done": False}

            async def _put_docpack_with_concurrent_cancel(
                bucket: str,
                key: str,
                body: bytes,
                content_type: str = "application/octet-stream",
                metadata: dict[str, str] | None = None,
            ) -> dict[str, Any]:
                res = await real_put(bucket, key, body, content_type=content_type, metadata=metadata)
                if key.endswith(".zip") and not docpack_cancel_triggered["done"]:
                    docpack_cancel_triggered["done"] = True
                    async with db_session.AsyncSessionLocal() as cancel_session:
                        cancel_out = await cancel_ingest_run(
                            cancel_session,
                            tenant_id="tenant-cas",
                            kb_id="kb-cas",
                            run_uid=run_uid_v2,
                        )
                        assert cancel_out["run_status"] == IngestRunStatus.CANCELLED.value
                return res

            storage.put_object = _put_docpack_with_concurrent_cancel  # type: ignore[method-assign]
            cancelled_result = await execute_claimed_ingest_run(
                session,
                tenant_id="tenant-cas",
                kb_id="kb-cas",
                doc_uid=doc_uid,
                run_uid=run_uid_v2,
                storage_client=storage,
            )
            storage.put_object = real_put  # type: ignore[method-assign]
            assert docpack_cancel_triggered["done"] is True
            assert cancelled_result is not None
            assert cancelled_result["run_status"] == IngestRunStatus.CANCELLED.value
            assert cancelled_result["cancelled"] is True
            assert cancelled_result["active_version"] == 1
            assert cancelled_result["active_build_uid"] == v1_build_uid
            assert cancelled_result["outbox_acked"] is False

            # 场景 B：模拟 _is_cancelled() 已返回 False 后、紧邻最终 SQL CAS UPDATE 之前数据库行转为 CANCELLED，
            # 验证原子 SQL CAS (WHERE run_status != 'CANCELLED') 命中 rowcount == 0 并回滚、不入队 UPSERT_INDEX。
            v3_queued = await submit_with_test_worker(
                session,
                tenant_id="tenant-cas",
                kb_id="kb-cas",
                title="cas-policy.md",
                content="# 第一章 V3 原子 CAS 竞态\n在 _is_cancelled 通过后触发并发取消。",
                mime_type="text/markdown",
                client_doc_id="doc-cas-001",
                wait_timeout_ms=0,
                storage_client=storage,
            )
            run_uid_v3 = v3_queued["run_uid"]

            from sqlalchemy import update as sa_update

            from app.services import document_service as doc_svc_mod

            orig_fenced_update = doc_svc_mod.fenced_update_document
            cas_race_triggered = {"done": False}

            async def _racing_fenced_update(*args: Any, **kwargs: Any) -> bool:
                result = await orig_fenced_update(*args, **kwargs)
                values = kwargs.get("values") or {}
                if not cas_race_triggered["done"] and values.get("ingest_status") != "FAILED":
                    cas_race_triggered["done"] = True
                    # 在同一连接上模拟外部并发事务于 CAS UPDATE 前将 run_status 置为 CANCELLED
                    await session.execute(
                        sa_update(KbIngestRun).where(KbIngestRun.run_uid == run_uid_v3).values(run_status=IngestRunStatus.CANCELLED.value),
                    )
                return result

            monkeypatch.setattr(doc_svc_mod, "fenced_update_document", _racing_fenced_update)

            cas_cancelled_result = await execute_claimed_ingest_run(
                session,
                tenant_id="tenant-cas",
                kb_id="kb-cas",
                doc_uid=doc_uid,
                run_uid=run_uid_v3,
                storage_client=storage,
            )
            assert cas_race_triggered["done"] is True
            assert cas_cancelled_result is not None
            assert cas_cancelled_result["run_status"] == IngestRunStatus.CANCELLED.value
            assert cas_cancelled_result["cancelled"] is True
            assert cas_cancelled_result["active_version"] == 1
            assert cas_cancelled_result["active_build_uid"] == v1_build_uid
            assert cas_cancelled_result["outbox_acked"] is False

            run_row_v2 = (await session.execute(select(KbIngestRun).where(KbIngestRun.run_uid == run_uid_v2))).scalar_one()
            assert run_row_v2.run_status == IngestRunStatus.CANCELLED.value
            run_row_v3 = (await session.execute(select(KbIngestRun).where(KbIngestRun.run_uid == run_uid_v3))).scalar_one()
            assert run_row_v3.run_status == IngestRunStatus.CANCELLED.value

            doc_row = (await session.execute(select(KbDocument).where(KbDocument.doc_uid == doc_uid))).scalar_one()
            assert doc_row.active_version == 1
            assert doc_row.active_build_uid == v1_build_uid

            non_v1_outbox_count = (
                await session.execute(
                    select(func.count())
                    .select_from(KbOutboxEvent)
                    .where(
                        KbOutboxEvent.doc_uid == doc_uid,
                        KbOutboxEvent.doc_version > 1,
                        KbOutboxEvent.event_type == OutboxEventType.UPSERT_INDEX.value,
                    ),
                )
            ).scalar_one()
            assert non_v1_outbox_count == 0

    asyncio.run(_scenario())


def test_vision_resolve_page_based_checkpoint_resume_with_mismatched_window_sizes() -> None:
    """验证 vision.resolve 按 page_end 逐页跳过断点续跑：vision 窗=64 且 DOM 检查点 page_end=32 时仍解析第 33..40 页。"""
    total_pages = 40
    scan_pages = [UnitPage(page_no=idx, raw_text="", is_scan_page=True) for idx in range(1, total_pages + 1)]
    source = SourceRef(
        filename="scan-40p.pdf",
        mime_type="application/pdf",
        sha256="b" * 64,
        size_bytes=128,
        raw_bytes=b"%PDF-1.4\n%%EOF",
        object_key="bb/bb/" + "b" * 64,
    )
    stream = UnitStream(
        source=source,
        input_family="pdf_ofd",
        doc_format="pdf",
        pages=scan_pages,
    )

    vision_called_pages: list[int] = []

    async def _vision_stub(page_no: int, _b: bytes, _m: str) -> VisionResolvedPage:
        vision_called_pages.append(page_no)
        return VisionResolvedPage(page_no=page_no, text=f"第{page_no}页扫描文本")

    async def _load_dom_window0_cp() -> dict[str, Any]:
        return {
            "schema_version": "window_checkpoint/v1",
            "window_idx": 0,
            "page_start": 1,
            "page_end": 32,
            "page_nos": list(range(1, 33)),
        }

    handlers = build_ingest_handlers(
        doc_title="scan-40p.pdf",
        tenant_id="tenant-v",
        kb_id="kb-v",
        doc_uid="doc-v",
        doc_version=1,
        build_uid="build-v",
        vision_resolver=_vision_stub,
        load_latest_window_checkpoint=_load_dom_window0_cp,
    )

    ctx: dict[str, Any] = {}
    out_stream = asyncio.run(
        handlers["vision.resolve@1.0.0"](
            stream,
            {"window_pages": 64, "max_window_pixels": 1_000_000_000},
            ctx,
        ),
    )

    assert len(out_stream.window_plans) == 1
    assert vision_called_pages == list(range(33, 41))
    assert ctx["_vision_metrics"]["resolved_pages"] == 8
    assert ctx["_vision_metrics"]["resumed_skipped_pages"] == 32
    assert ctx["_vision_metrics"]["resumed_page_end"] == 32
    for page in out_stream.pages:
        if page.page_no <= 32:
            assert page.vision_text is None
        else:
            assert page.vision_text == f"第{page.page_no}页扫描文本"


def test_page_preview_uses_active_build_raw_key_xml10_sanitization_and_publish_policy_validation(
    isolated_db: Path,
    isolated_rustfs_local_dir: Path,
    tmp_path: Path,
) -> None:
    """验证 P2 修复：预览按 active_build_uid 读取原件、SVG 剥离 XML 1.0 非法控制字符、publish 与 preview 一致校验策略。"""
    del isolated_db

    # 1) SVG 剥离 XML 1.0 非法控制字符，保证生成严格合法 XML
    svg_bytes = render_svg_page_preview(
        doc_title="规范\x00标题\x08测试\x1f",
        page_no=1,
        excerpt="正文\x01包含\x0b非法\x0c控制\x1e字符\t保留制表与\n换行",
        total_pages=2,
    )
    root = ET.fromstring(svg_bytes)  # noqa: S314
    assert root.tag.endswith("svg")
    svg_text = svg_bytes.decode("utf-8")
    for illegal in ("\x00", "\x01", "\x08", "\x0b", "\x0c", "\x1e", "\x1f"):
        assert illegal not in svg_text

    # 2) 当 v2 排队覆盖 doc.raw_object_key 但尚未晋升时，预览仍读取 active_build_uid 对应的 v1 原件
    storage = RustFSClient(enabled=False, local_dir=tmp_path / "rustfs_active_raw")

    async def _active_build_raw_scenario() -> None:
        v1_bytes = b"%PDF-1.4\nBT (Chapter 1 V1 Active Raw Content) Tj ET"
        v2_bytes = b"%PDF-1.4\nBT (Chapter 1 V2 Pending Raw Content) Tj ET"
        async with db_session.AsyncSessionLocal() as session:
            v1_res = await submit_with_test_worker(
                session,
                tenant_id="tenant-raw",
                kb_id="kb-raw",
                title="versioned.pdf",
                raw_bytes=v1_bytes,
                mime_type="application/pdf",
                client_doc_id="doc-raw-001",
                wait_timeout_ms=8000,
                storage_client=storage,
            )
            doc_uid = v1_res["doc_uid"]
            assert v1_res["active_version"] == 1

            # 提交 v2 异步排队（更新了 doc.raw_object_key 为 v2，但 active_build_uid 仍指向 v1）
            v2_queued = await submit_with_test_worker(
                session,
                tenant_id="tenant-raw",
                kb_id="kb-raw",
                title="versioned.pdf",
                raw_bytes=v2_bytes,
                mime_type="application/pdf",
                client_doc_id="doc-raw-001",
                wait_timeout_ms=0,
                storage_client=storage,
            )
            assert v2_queued["http_status"] == 202

            seen_raw: list[bytes] = []

            def _capture_renderer(raw_data: bytes, _page_no: int, _dpi: int) -> bytes | None:
                seen_raw.append(raw_data)
                return _TINY_VALID_PNG

            preview = await get_document_page_preview(
                session,
                tenant_id="tenant-raw",
                kb_id="kb-raw",
                doc_uid=doc_uid,
                page_no=1,
                storage_client=storage,
                external_renderer=_capture_renderer,
                enable_cli_renderer=False,
            )
            assert preview["media_type"] == "image/png"
            assert seen_raw == [v1_bytes]

    asyncio.run(_active_build_raw_scenario())

    # 3) publish_kb_release 与 preview_kb_release 一致执行策略白名单校验
    headers = {"X-Tenant-Id": "tenant-pub-pol", "X-Kb-Id": "kb-pub-pol"}
    test_app = create_ingest_app(BaseConfig(ENV="test", RUSTFS_LOCAL_DIR=str(isolated_rustfs_local_dir)))
    with TestClient(test_app) as client:
        bad_publish_resp = client.post(
            "/v1/admin/kbs/kb-pub-pol/releases",
            headers=headers,
            json={
                "release_code": "bad-policy@1",
                "definition": {
                    "ingest_routes": {"text/markdown": DEFAULT_TEXT_INGEST_PIPELINE},
                    "retrieve_profiles": {"default": DEFAULT_HYBRID_RETRIEVE_PIPELINE},
                    "policies": ["unknown-policy@9"],
                },
            },
        )
        assert bad_publish_resp.status_code == 400
