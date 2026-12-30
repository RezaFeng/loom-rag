# -*- coding: utf-8 -*-
# @Time    : 2026-12-25 00:50:00
# @Author  : yangyuexiong
# @File    : test_stage4_audit_fixes.py
"""Stage 4 审计修复专项单元测试：视觉心跳与零字节污染、执行器并发/超时卸载、模板引用解析及架构守卫增强。"""

import asyncio
import base64
import hashlib
import io
import threading
import time
from pathlib import Path
from typing import Any

import pytest
import yaml
from PIL import Image

import app.db.session as db_session
from app.components.builtin import ensure_builtin_operators_registered
from app.components.parsing import build_ingest_handlers
from app.core.config import BaseConfig
from app.core.custom_exception import CustomException
from app.documents.window_runner import WindowBudgetConfig
from app.integrations.storage import RustFSClient
from app.integrations.vision_spi import (
    MinerUProvider,
    PaddleOCRProvider,
    VisionPageCache,
    VisionProviderRegistry,
)
from app.pipelines.compiler import compile_pipeline
from app.pipelines.contracts import DocumentPage, SourceRef, UnifiedDOM
from app.pipelines.executor import execute_pipeline
from app.pipelines.registry import OperatorRegistry, OperatorResourceBudget, OperatorSpec
from app.pipelines.templates import (
    DEFAULT_HYBRID_RETRIEVE_PIPELINE,
    DEFAULT_LEXICAL_RETRIEVE_PIPELINE,
    DEFAULT_PDF_INGEST_PIPELINE,
    DEFAULT_RELEASE_DEFINITION,
    INGEST_PIPELINE_TEMPLATES,
    RETRIEVE_PIPELINE_TEMPLATES,
    resolve_pipeline_reference,
)
from app.services.ingestion.worker_runner import run_ingest_worker_job
from app.services.releases import (
    publish_kb_release,
    validate_single_pipeline,
)
from tests.fakes import (
    DeterministicEmbeddingGateway,
    FakeMineruClient,
    InMemoryHybridVectorStore,
    build_scanned_pdf_bytes,
    decode_paddle_payload_page_count,
    paddle_block,
    paddle_layout_response,
    scanned_page_no_from_image,
)
from tests.ingest_support import submit_with_test_worker
from tests.unit.test_architecture_constraints import (
    API_ROOT,
    REPO_ROOT,
    build_import_graphs,
    find_api_persistence_violations,
    find_directed_cycles,
)

_PIPELINES_DIR = Path(__file__).resolve().parents[2] / "pipelines"


def _make_source(filename: str, raw_bytes: bytes, mime_type: str = "application/pdf") -> SourceRef:
    """构造测试用只读 SourceRef。"""
    return SourceRef(
        filename=filename,
        mime_type=mime_type,
        sha256=hashlib.sha256(raw_bytes).hexdigest(),
        size_bytes=len(raw_bytes),
        raw_bytes=raw_bytes,
        object_key=f"raw/{filename}",
    )


def _build_scanned_pdf(page_count: int = 4) -> bytes:
    """构造零可见文本的多页真实扫描 PDF，每页内嵌唯一纯色图像以便按页校验。"""
    return build_scanned_pdf_bytes(page_count=page_count)


def test_vision_resolve_renews_heartbeat_passes_unmodified_bytes_and_wires_prefer_layout(
    tmp_path: Path,
) -> None:
    """验证 vision.page_parse@1.0.0 按窗口触发心跳续期、透传未篡改页面字节及 page_no/model_ver/prefer_layout 路由。"""
    raw_pdf_bytes = _build_scanned_pdf(page_count=5)
    source = _make_source("multi_scan.pdf", raw_pdf_bytes, "application/pdf")

    paddle_payloads: list[dict[str, Any]] = []

    def _paddle_transport(payload: dict[str, Any]) -> dict[str, Any]:
        paddle_payloads.append(dict(payload))
        decoded_bytes = base64.b64decode(payload["file"])
        if int(payload.get("fileType", 0)) == 0:
            page_count = decode_paddle_payload_page_count(payload)
            return paddle_layout_response(
                [[paddle_block("text", f"paddle-batch-{idx + 1}", [20, 20, 400, 80])] for idx in range(page_count)],
            )
        with Image.open(io.BytesIO(decoded_bytes)) as img:
            pno = scanned_page_no_from_image(img)
        return paddle_layout_response([[paddle_block("text", f"paddle-p{pno}", [20, 20, 400, 80])]])

    mineru_pages: list[int] = []

    def _mineru_blocks(_call_idx: int, img: Image.Image) -> list[dict[str, Any]]:
        pno = scanned_page_no_from_image(img)
        mineru_pages.append(pno)
        return [
            {
                "type": "text",
                "bbox": [0.1, 0.1, 0.9, 0.2],
                "angle": 0,
                "content": f"mineru-p{pno}-layout=True",
            },
        ]

    mineru_client = FakeMineruClient(_mineru_blocks)
    storage = RustFSClient(
        enabled=False,
        local_dir=tmp_path / "rustfs",
    )
    registry = VisionProviderRegistry(
        providers=[
            PaddleOCRProvider(transport=_paddle_transport, model_ver="paddle-v2"),
            MinerUProvider(mineru_client=mineru_client, model_ver="mineru-v3"),
        ],
        cache=VisionPageCache(storage=storage, bucket=storage.bucket_raw),
    )

    heartbeat_events: list[dict[str, Any]] = []

    async def _on_heartbeat(checkpoint: dict[str, Any]) -> None:
        heartbeat_events.append(dict(checkpoint))

    handlers = build_ingest_handlers(
        doc_title="多页扫描规范",
        tenant_id="t-audit",
        kb_id="kb-audit",
        doc_uid="0194b1a0-0000-7000-8000-000000000101",
        doc_version=1,
        build_uid="0194b1a0-0000-7000-8000-000000000102",
        vision_registry=registry,
    )

    stream = UnifiedDOM(
        doc_title="多页扫描规范",
        std_series_key=None,
        std_year=None,
        is_draft=False,
        root_nodes=[],
        source=source,
        input_family="pdf_ofd",
        doc_format="pdf",
        pages=[DocumentPage(page_no=idx, raw_text="", is_scan_page=True) for idx in range(1, 6)],
    )
    ctx: dict[str, Any] = {
        "on_heartbeat": _on_heartbeat,
        "vision_model_ver": "layout-2026.1",
    }

    probed = handlers["page.probe@1.0.0"](stream, {}, ctx)
    resolved = asyncio.run(
        handlers["vision.page_parse@1.0.0"](
            probed,
            {
                "window_pages": 2,
                "prefer_layout": True,
                "mixed_missing": "strict",
            },
            ctx,
        ),
    )

    # 1. 5 页按 window_pages=2 分为 3 窗（1..2, 3..4, 5..5），每窗边界必须触发心跳续期
    assert len(heartbeat_events) == 3
    assert [(ev["page_start"], ev["page_end"]) for ev in heartbeat_events] == [(1, 2), (3, 4), (5, 5)]
    assert all(ev["stage"] == "vision.page_parse" for ev in heartbeat_events)

    # 2. prefer_layout=True 必须路由至 MinerU，逐页光栅化独立页面图像并按真实块级结果回写
    assert paddle_payloads == []
    assert mineru_pages == [1, 2, 3, 4, 5]
    assert len(mineru_client.calls) == 5
    assert len({size for _, size in mineru_client.calls}) == 1
    assert mineru_client.calls[0][1][0] >= 1000
    assert [page.vision_text for page in resolved.pages] == [f"mineru-p{i}-layout=True" for i in range(1, 6)]

    # 3. 同文档二次运行命中按 (provider_kind, model_ver, sha256, page_no) 隔离的缓存，不重复调用提供方且每页文本互不串页
    stream_repeat = UnifiedDOM(
        doc_title="多页扫描规范",
        std_series_key=None,
        std_year=None,
        is_draft=False,
        root_nodes=[],
        source=source,
        input_family="pdf_ofd",
        doc_format="pdf",
        pages=[DocumentPage(page_no=idx, raw_text="", is_scan_page=True) for idx in range(1, 6)],
    )
    ctx_repeat: dict[str, Any] = {
        "on_window_checkpoint": _on_heartbeat,
        "vision_model_ver": "layout-2026.1",
    }
    probed_repeat = handlers["page.probe@1.0.0"](stream_repeat, {}, ctx_repeat)
    resolved_repeat = asyncio.run(
        handlers["vision.page_parse@1.0.0"](
            probed_repeat,
            {
                "window_pages": 2,
                "prefer_layout": True,
                "mixed_missing": "strict",
            },
            ctx_repeat,
        ),
    )
    assert len(mineru_client.calls) == 5
    assert ctx_repeat["_vision_metrics"]["cache_hits"] == 5
    assert [page.vision_text for page in resolved_repeat.pages] == [f"mineru-p{i}-layout=True" for i in range(1, 6)]
    assert len(heartbeat_events) == 6

    # 4. prefer_layout=False 必须回落至默认 PaddleOCR 批解析路由，且请求体严格遵循 /layout-parsing 单轨契约
    stream_default = UnifiedDOM(
        doc_title="多页扫描规范",
        std_series_key=None,
        std_year=None,
        is_draft=False,
        root_nodes=[],
        source=source,
        input_family="pdf_ofd",
        doc_format="pdf",
        pages=[DocumentPage(page_no=1, raw_text="", is_scan_page=True)],
    )
    probed_default = handlers["page.probe@1.0.0"](stream_default, {}, {})
    resolved_default = asyncio.run(
        handlers["vision.page_parse@1.0.0"](
            probed_default,
            {
                "window_pages": 2,
                "prefer_layout": False,
                "mixed_missing": "strict",
            },
            {},
        ),
    )
    assert len(paddle_payloads) == 1
    paddle_payload = paddle_payloads[-1]
    assert paddle_payload["fileType"] == 0
    assert paddle_payload["visualize"] is False
    assert paddle_payload["restructurePages"] is False
    decoded_default = base64.b64decode(paddle_payload["file"])
    assert decoded_default.startswith(b"%PDF-")
    assert b"#page=" not in decoded_default
    assert decode_paddle_payload_page_count(paddle_payload) == 1
    assert resolved_default.pages[0].vision_text == "paddle-batch-1"


def test_document_service_wires_heartbeat_and_prefer_layout_into_claimed_ingest(
    isolated_db: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证 document_service 将心跳回调注入执行上下文，vision.resolve 与 dom.assemble 均触发租约续期且透传 prefer_layout。"""
    del isolated_db
    storage = RustFSClient(
        enabled=False,
        local_dir=tmp_path / "doc_svc_rustfs",
    )
    paddle_calls: list[dict[str, Any]] = []
    mineru_pages: list[int] = []

    def _mineru_blocks(_call_idx: int, img: Image.Image) -> list[dict[str, Any]]:
        pno = scanned_page_no_from_image(img)
        mineru_pages.append(pno)
        return [
            {
                "type": "title",
                "bbox": [0.05, 0.05, 0.9, 0.12],
                "angle": 0,
                "content": f"第{pno}页",
            },
            {
                "type": "text",
                "bbox": [0.05, 0.15, 0.9, 0.35],
                "angle": 0,
                "content": f"版面识别正文 LAYOUT-OK-P{pno}",
            },
        ]

    def _paddle_transport(payload: dict[str, Any]) -> dict[str, Any]:
        paddle_calls.append(dict(payload))
        return paddle_layout_response([[paddle_block("text", "unexpected-paddle")]])

    vision_registry = VisionProviderRegistry(
        providers=[
            PaddleOCRProvider(transport=_paddle_transport),
            MinerUProvider(mineru_client=FakeMineruClient(_mineru_blocks)),
        ],
        cache=VisionPageCache(storage=storage, bucket=storage.bucket_raw),
    )

    from app.services.ingestion import worker_runner as worker_runner_mod

    renew_calls = 0
    original_renew = worker_runner_mod.renew_lease_and_progress

    async def _counting_renew(*args: Any, **kwargs: Any) -> Any:
        nonlocal renew_calls
        renew_calls += 1
        return await original_renew(*args, **kwargs)

    monkeypatch.setattr(worker_runner_mod, "renew_lease_and_progress", _counting_renew)

    # 发布一条在 vision.page_parse@1.0.0 上开启 prefer_layout=True 的入库流水线
    layout_pdf_pipeline = {
        **DEFAULT_PDF_INGEST_PIPELINE,
        "name": "pdf-layout-prefer",
        "nodes": [
            (
                {
                    **node,
                    "with": {
                        **node.get("with", {}),
                        "window_pages": 2,
                        "prefer_layout": True,
                    },
                }
                if node["op"] == "vision.page_parse@1.0.0"
                else dict(node)
            )
            for node in DEFAULT_PDF_INGEST_PIPELINE["nodes"]
        ],
    }

    raw_pdf = _build_scanned_pdf(page_count=4)
    cfg = BaseConfig(
        ENV="test",
        KB_OFFLINE_STRICT=True,
        KB_VISION_PROVIDERS=["paddleocr", "mineru"],
    )

    async def _run_e2e() -> dict[str, Any] | None:
        async with db_session.AsyncSessionLocal() as db:
            await publish_kb_release(
                db,
                tenant_id="t-hb",
                kb_id="kb-hb",
                release_code="layout-hb@1",
                definition={
                    "kind": "release",
                    "name": "layout-hb",
                    "version": 1,
                    "ingest_routes": {
                        "application/pdf": layout_pdf_pipeline,
                    },
                    "retrieve_profiles": {
                        "default": "enterprise-hybrid@1",
                    },
                    "index_contract": dict(DEFAULT_RELEASE_DEFINITION["index_contract"]),
                },
            )
            submit_res = await submit_with_test_worker(
                db,
                tenant_id="t-hb",
                kb_id="kb-hb",
                title="scan_layout_4p.pdf",
                raw_bytes=raw_pdf,
                mime_type="application/pdf",
                wait_timeout_ms=0,
                storage_client=storage,
                settings=cfg,
            )
            return await run_ingest_worker_job(
                db_session.AsyncSessionLocal,
                tenant_id="t-hb",
                kb_id="kb-hb",
                doc_uid=submit_res["doc_uid"],
                run_uid=submit_res["run_uid"],
                storage_client=storage,
                vision_registry=vision_registry,
                vector_store=InMemoryHybridVectorStore(),
                model_gateway=DeterministicEmbeddingGateway(dimensions=cfg.MODEL_EMBEDDING_DIMENSIONS),
                window_budget=WindowBudgetConfig(max_window_pages=2),
                settings=cfg,
            )

    result = asyncio.run(_run_e2e())
    assert result is not None
    assert result["status"] == "completed"

    # 4 页按 2 页/窗分为 2 窗：vision.resolve 续期 2 次 + dom.assemble 续期 2 次 + 落盘前校验续期 1 次 = 至少 5 次
    assert renew_calls >= 5
    assert paddle_calls == []
    assert mineru_pages == [1, 2, 3, 4]


def test_executor_sync_handler_offloads_to_thread_enforces_timeout_and_max_concurrency() -> None:
    """验证执行器将同步算子卸载至工作线程，不阻塞事件循环，并统一强制 timeout_ms 与 max_concurrency。"""
    registry = OperatorRegistry()
    registry.register(
        OperatorSpec(
            op_id="test.sync_slow@1.0.0",
            kind="retrieve",
            input_types=("query/v1",),
            output_type="ranked_list/v1",
            description="同步耗时测试算子",
            resource_budget=OperatorResourceBudget(
                default_timeout_ms=5_000,
                max_timeout_ms=10_000,
                max_concurrency=2,
            ),
        ),
    )
    registry.register(
        OperatorSpec(
            op_id="test.async_limited@1.0.0",
            kind="retrieve",
            input_types=("query/v1",),
            output_type="ranked_list/v1",
            description="异步并发受限测试算子",
            resource_budget=OperatorResourceBudget(
                default_timeout_ms=5_000,
                max_timeout_ms=10_000,
                max_concurrency=2,
            ),
        ),
    )

    # 1. 同步算子超时强制生效且事件循环不被阻塞
    timeout_compiled = compile_pipeline(
        {
            "kind": "retrieve",
            "name": "sync-timeout-check",
            "version": 1,
            "input": "query/v1",
            "nodes": [
                {
                    "id": "slow",
                    "op": "test.sync_slow@1.0.0",
                    "from": "input",
                    "timeout_ms": 40,
                },
            ],
            "output": "slow",
        },
        registry=registry,
    )

    main_thread_id = threading.get_ident()
    handler_thread_ids: list[int] = []

    def _blocking_sync_handler(node_input: Any, params: dict[str, Any], context: dict[str, Any]) -> list[str]:
        del node_input, params, context
        handler_thread_ids.append(threading.get_ident())
        time.sleep(0.35)
        return ["late"]

    async def _run_timeout_and_tick() -> tuple[int, float]:
        ticks = 0
        stop_ticks = False

        async def _ticker() -> None:
            nonlocal ticks
            while not stop_ticks:
                ticks += 1
                await asyncio.sleep(0.01)

        ticker_task = asyncio.create_task(_ticker())
        started = time.perf_counter()
        try:
            with pytest.raises(CustomException) as exc_info:
                await execute_pipeline(
                    compiled=timeout_compiled,
                    initial_input="q",
                    handlers={"test.sync_slow@1.0.0": _blocking_sync_handler},
                )
            assert exc_info.value.status_code == 504
            assert exc_info.value.custom_code == 50401
        finally:
            elapsed = time.perf_counter() - started
            stop_ticks = True
            await ticker_task
        return ticks, elapsed

    tick_count, elapsed_sec = asyncio.run(_run_timeout_and_tick())
    assert handler_thread_ids
    assert handler_thread_ids[0] != main_thread_id
    assert elapsed_sec < 0.25, f"同步超时未及时中止，耗时 {elapsed_sec:.3f}s"
    assert tick_count >= 2, f"同步算子阻塞了事件循环（ticks={tick_count}）"

    # 2. 同步算子 max_concurrency=2 在多路并发下严格限流且不阻塞事件循环
    concurrency_compiled = compile_pipeline(
        {
            "kind": "retrieve",
            "name": "sync-concurrency-check",
            "version": 1,
            "input": "query/v1",
            "nodes": [
                {
                    "id": "work",
                    "op": "test.sync_slow@1.0.0",
                    "from": "input",
                    "timeout_ms": 5_000,
                },
            ],
            "output": "work",
        },
        registry=registry,
    )
    assert concurrency_compiled.nodes["work"].max_concurrency == 2

    lock = threading.Lock()
    active_sync = 0
    peak_sync = 0

    def _bounded_sync_handler(node_input: Any, params: dict[str, Any], context: dict[str, Any]) -> list[str]:
        nonlocal active_sync, peak_sync
        del params, context
        with lock:
            active_sync += 1
            peak_sync = max(peak_sync, active_sync)
        try:
            time.sleep(0.06)
            return [str(node_input)]
        finally:
            with lock:
                active_sync -= 1

    async def _run_parallel_sync() -> list[tuple[Any, list[Any]]]:
        return list(
            await asyncio.gather(
                *[
                    execute_pipeline(
                        compiled=concurrency_compiled,
                        initial_input=f"item-{i}",
                        handlers={"test.sync_slow@1.0.0": _bounded_sync_handler},
                    )
                    for i in range(6)
                ]
            ),
        )

    sync_results = asyncio.run(_run_parallel_sync())
    assert len(sync_results) == 6
    assert peak_sync == 2, f"同步算子 max_concurrency=2 违背，峰值并发={peak_sync}"

    # 3. 异步算子同样受 max_concurrency=2 信号量约束
    async_compiled = compile_pipeline(
        {
            "kind": "retrieve",
            "name": "async-concurrency-check",
            "version": 1,
            "input": "query/v1",
            "nodes": [
                {
                    "id": "work",
                    "op": "test.async_limited@1.0.0",
                    "from": "input",
                    "timeout_ms": 5_000,
                },
            ],
            "output": "work",
        },
        registry=registry,
    )

    active_async = 0
    peak_async = 0

    async def _bounded_async_handler(node_input: Any, params: dict[str, Any], context: dict[str, Any]) -> list[str]:
        nonlocal active_async, peak_async
        del params, context
        active_async += 1
        peak_async = max(peak_async, active_async)
        try:
            await asyncio.sleep(0.04)
            return [str(node_input)]
        finally:
            active_async -= 1

    async def _run_parallel_async() -> list[tuple[Any, list[Any]]]:
        return list(
            await asyncio.gather(
                *[
                    execute_pipeline(
                        compiled=async_compiled,
                        initial_input=f"async-{i}",
                        handlers={"test.async_limited@1.0.0": _bounded_async_handler},
                    )
                    for i in range(5)
                ]
            ),
        )

    async_results = asyncio.run(_run_parallel_async())
    assert len(async_results) == 5
    assert peak_async == 2, f"异步算子 max_concurrency=2 违背，峰值并发={peak_async}"


def test_resolve_pipeline_reference_and_native_pdf_yaml_parity() -> None:
    """验证模板引用字符串解析、完整字典透传、native-pdf.yaml 摘要一致与 default-release.yaml 校验通过。"""
    registry = ensure_builtin_operators_registered(OperatorRegistry())

    # 1. 所有入库与检索模板引用字符串均可正确解析并编译
    resolved_pdf = resolve_pipeline_reference("pdf-multimodal@1")
    resolved_native = resolve_pipeline_reference("native-pdf@1")
    resolved_hybrid = resolve_pipeline_reference("enterprise-hybrid@1")
    resolved_lexical = resolve_pipeline_reference("lexical-only@1")

    assert isinstance(resolved_pdf, dict)
    assert isinstance(resolved_native, dict)
    assert isinstance(resolved_hybrid, dict)
    assert isinstance(resolved_lexical, dict)
    assert resolved_pdf["name"] == "pdf-multimodal"
    assert resolved_native["name"] == "native-pdf"
    assert resolved_hybrid["name"] == DEFAULT_HYBRID_RETRIEVE_PIPELINE["name"]
    assert resolved_lexical["name"] == DEFAULT_LEXICAL_RETRIEVE_PIPELINE["name"]
    assert "enterprise-hybrid" in RETRIEVE_PIPELINE_TEMPLATES
    assert "lexical-only" in RETRIEVE_PIPELINE_TEMPLATES

    # 2. 完整字典与原始多行 YAML 字符串保持原样透传
    custom_dict = dict(DEFAULT_PDF_INGEST_PIPELINE)
    assert resolve_pipeline_reference(custom_dict) is custom_dict
    raw_yaml = (_PIPELINES_DIR / "native-pdf.yaml").read_text(encoding="utf-8")
    assert resolve_pipeline_reference(raw_yaml) == raw_yaml

    # 3. 未知模板名或错误版本号抛出 40020
    with pytest.raises(CustomException) as unknown_ref_exc:
        resolve_pipeline_reference("nonexistent-pipeline@1")
    assert unknown_ref_exc.value.status_code == 400
    assert unknown_ref_exc.value.custom_code == 40020

    with pytest.raises(CustomException) as bad_ver_exc:
        resolve_pipeline_reference("pdf-multimodal@99")
    assert bad_ver_exc.value.status_code == 400
    assert bad_ver_exc.value.custom_code == 40020

    # 4. pipelines/native-pdf.yaml 与 INGEST_PIPELINE_TEMPLATES["native-pdf"] 名称及编译摘要 100% 一致，且独立于 pdf-multimodal
    native_yaml_obj = yaml.safe_load(raw_yaml)
    assert native_yaml_obj["name"] == INGEST_PIPELINE_TEMPLATES["native-pdf"]["name"] == "native-pdf"
    compiled_native_yaml = compile_pipeline(raw_yaml, registry=registry)
    compiled_native_tpl = compile_pipeline(INGEST_PIPELINE_TEMPLATES["native-pdf"], registry=registry)
    compiled_native_ref = compile_pipeline(resolve_pipeline_reference("native-pdf@1"), registry=registry)
    compiled_pdf_tpl = compile_pipeline(DEFAULT_PDF_INGEST_PIPELINE, registry=registry)
    assert compiled_native_yaml.compiled_digest == compiled_native_tpl.compiled_digest
    assert compiled_native_ref.compiled_digest == compiled_native_tpl.compiled_digest
    assert compiled_native_tpl.compiled_digest != compiled_pdf_tpl.compiled_digest

    # 5. pipelines/default-release.yaml 含模板引用字符串，经 releases 域公开入口可直接完整编译校验
    default_release_yaml = yaml.safe_load((_PIPELINES_DIR / "default-release.yaml").read_text(encoding="utf-8"))
    assert validate_single_pipeline(default_release_yaml["ingest_routes"]["application/pdf"]).compiled_digest == compiled_pdf_tpl.compiled_digest
    assert (
        validate_single_pipeline(default_release_yaml["retrieve_profiles"]["default"]).compiled_digest
        == compile_pipeline(
            DEFAULT_HYBRID_RETRIEVE_PIPELINE,
            registry=registry,
        ).compiled_digest
    )
    assert (
        validate_single_pipeline(default_release_yaml["retrieve_profiles"]["fast"]).compiled_digest
        == compile_pipeline(
            DEFAULT_LEXICAL_RETRIEVE_PIPELINE,
            registry=registry,
        ).compiled_digest
    )
    assert validate_single_pipeline("pdf-multimodal@1").compiled_digest == compiled_pdf_tpl.compiled_digest
    assert validate_single_pipeline("enterprise-hybrid@1").kind == "retrieve"


def test_architecture_constraints_implicit_init_edges_and_full_api_scan() -> None:
    """验证架构测试包含隐式父包 __init__.py 依赖边及 app/api/** 全目录路由持久层边界扫描。"""
    # 1. 隐式父包 __init__.py 边必须被构建并捕获跨包闭环
    sources_with_init_cycle = {
        "app.pkg_a": "from app.pkg_b.worker import run\n",
        "app.pkg_a.types": "class Item:\n    pass\n",
        "app.pkg_b": "",
        "app.pkg_b.worker": "from app.pkg_a.types import Item\n",
    }
    module_graph, _ = build_import_graphs(sources_with_init_cycle)
    assert "app.pkg_a" in module_graph["app.pkg_b.worker"]
    assert "app.pkg_b" in module_graph["app.pkg_a"]
    assert find_directed_cycles(module_graph) == [["app.pkg_a", "app.pkg_b.worker"]]

    # 同包内部导入祖先兄弟不应误报为循环（Python 导入子模块时宿主包已在初始化栈中）
    intra_package_sources = {
        "app.pkg_a": "from app.pkg_a.child import fn\n",
        "app.pkg_a.base": "BASE = 1\n",
        "app.pkg_a.child": "from app.pkg_a.base import BASE\n",
    }
    intra_graph, _ = build_import_graphs(intra_package_sources)
    assert find_directed_cycles(intra_graph) == []

    # 2. API 扫描根必须覆盖整个 app/api/ 目录并拦截未来非 v1 路由（如 app/api/mcp/）
    assert API_ROOT == REPO_ROOT / "app" / "api"
    mcp_bad_source = "from app.models.document import KbDocument\nasync def handle(db):\n    await db.execute('SELECT 1')\n"
    mcp_violations = find_api_persistence_violations("app/api/mcp/handler.py", mcp_bad_source)
    assert any("app.models.document" in item for item in mcp_violations)
    assert any(".execute()" in item for item in mcp_violations)
